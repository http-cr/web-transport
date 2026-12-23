require "../spec_helper"

private class TestIncomingStreamReader(T) < WebTransport::IncomingStreamReader(T)
  def push_stream(stream : T) : Nil
    push(stream)
  end

  def close_reader : Nil
    close
  end
end

describe WebTransport::BidirectionalStream do
  it "supports standard Crystal IO read and write" do
    mem = IO::Memory.new
    stream = WebTransport::BidirectionalStream.new(mem, id: 4_u64)
    stream.id.should eq(4_u64)
    stream.print("hello world")
    mem.rewind

    buf = Bytes.new(32)
    n = stream.read(buf)
    String.new(buf[0, n]).should eq("hello world")
  end

  it "frames and deframes messages with 1-byte, 2-byte, and 4-byte QUIC VarInt lengths" do
    mem = IO::Memory.new
    stream = WebTransport::BidirectionalStream.new(mem)

    stream.send("")
    stream.send("short")
    medium_msg = "x" * 300   # Exercises 2-byte VarInt length prefix (64..16_383)
    large_msg = "y" * 16_384 # Exercises 4-byte VarInt length prefix (16_384..1_073_741_823)
    stream.send(medium_msg)
    stream.send(large_msg)

    mem.rewind
    stream.receive.should eq(Bytes.empty)
    stream.receive.should eq("short".to_slice)
    stream.receive.should eq(medium_msg.to_slice)
    stream.receive.should eq(large_msg.to_slice)
    stream.receive.should be_nil
  end

  it "encodes 4-byte VarInt header with 0x80 prefix and decodes 8-byte VarInt headers" do
    mem = IO::Memory.new
    send_stream = WebTransport::SendStream.new(mem)
    payload = Bytes.new(16_384, 0x41_u8)
    send_stream.send(payload)

    raw = mem.to_slice
    # 16_384 = 0x00004000 -> 4-byte QUIC VarInt: 0x80, 0x00, 0x40, 0x00
    raw[0].should eq(0x80_u8)
    raw[1].should eq(0x00_u8)
    raw[2].should eq(0x40_u8)
    raw[3].should eq(0x00_u8)
    raw.size.should eq(4 + 16_384)

    # Exercise 8-byte VarInt decoding path (0xc0 prefix) with a non-minimal 8-byte length = 5
    mem8 = IO::Memory.new
    mem8.write(Bytes[0xc0_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x00_u8, 0x05_u8])
    mem8.write("hello".to_slice)
    mem8.rewind

    recv8 = WebTransport::ReceiveStream.new(mem8)
    recv8.receive.should eq("hello".to_slice)
    recv8.receive.should be_nil
  end

  it "raises IO::Error when writing after close, finish, or abort" do
    stream = WebTransport::BidirectionalStream.new(IO::Memory.new)
    stream.finish
    stream.finished_writing?.should be_true
    expect_raises(IO::Error) do
      stream.write("nope".to_slice)
    end

    stream2 = WebTransport::BidirectionalStream.new(IO::Memory.new)
    stream2.abort(9_u32)
    stream2.closed?.should be_true
    stream2.finished_writing?.should be_true
    stream2.finished_reading?.should be_true
    expect_raises(IO::Error) do
      stream2.write("nope".to_slice)
    end
  end

  it "exposes send_order and max_message_size accessors" do
    stream = WebTransport::BidirectionalStream.new(IO::Memory.new, send_order: 10_i64, max_message_size: 2048)
    stream.send_order.should eq(10_i64)
    stream.max_message_size.should eq(2048)

    stream.send_order = -5_i64
    stream.max_message_size = 4096
    stream.send_order.should eq(-5_i64)
    stream.max_message_size.should eq(4096)
  end
end

describe WebTransport::UnidirectionalSendStream do
  it "writes data and rejects reads" do
    mem = IO::Memory.new
    send_stream = WebTransport::UnidirectionalSendStream.new(mem, id: 2_u64)
    send_stream.send("one-way")
    send_stream.close
    send_stream.closed?.should be_true

    expect_raises(IO::Error) do
      send_stream.read(Bytes.new(8))
    end

    mem.rewind
    recv_stream = WebTransport::UnidirectionalReceiveStream.new(mem, id: 2_u64)
    recv_stream.receive.should eq("one-way".to_slice)
    recv_stream.receive.should be_nil

    expect_raises(IO::Error) do
      recv_stream.write("nope".to_slice)
    end
  end

  it "raises IO::Error on write after close or reset" do
    s1 = WebTransport::SendStream.new(IO::Memory.new)
    s1.close
    expect_raises(IO::Error, /closed/) { s1.write("a".to_slice) }

    s2 = WebTransport::SendStream.new(IO::Memory.new)
    s2.reset(42_u32)
    s2.closed?.should be_true
    s2.finished_writing?.should be_true
    expect_raises(IO::Error, /closed/) { s2.write("a".to_slice) }
  end

  it "rejects framed messages exceeding max_message_size before allocating" do
    mem = IO::Memory.new
    # Write a 62-bit QUIC VarInt declaring a huge 1 GiB payload with zero actual body bytes
    HTTP3::VarInt.encode(mem, 1_073_741_824_u64)
    mem.rewind

    recv_stream = WebTransport::ReceiveStream.new(mem, max_message_size: 1024)
    expect_raises(WebTransport::StreamError, /exceeds maximum allowed size/) do
      recv_stream.receive
    end

    # Exact boundary succeeds while +1 byte fails
    mem2 = IO::Memory.new
    send_stream = WebTransport::SendStream.new(mem2)
    send_stream.send("a" * 16)
    send_stream.send("b" * 17)
    mem2.rewind

    bounded = WebTransport::ReceiveStream.new(mem2, max_message_size: 16)
    bounded.receive.should eq(("a" * 16).to_slice)
    expect_raises(WebTransport::StreamError, /exceeds maximum allowed size/) do
      bounded.receive
    end
  end

  it "raises IO::EOFError on truncated VarInt or truncated framed payload" do
    # Truncated 2-byte VarInt (only 1 byte present)
    trunc_varint = IO::Memory.new(Bytes[0x40_u8])
    expect_raises(IO::EOFError) do
      WebTransport::ReceiveStream.new(trunc_varint).receive
    end

    # Truncated 4-byte VarInt (only 2 bytes present)
    trunc_varint4 = IO::Memory.new(Bytes[0x80_u8, 0x00_u8])
    expect_raises(IO::EOFError) do
      WebTransport::ReceiveStream.new(trunc_varint4).receive
    end

    # Truncated 8-byte VarInt (only 3 bytes present)
    trunc_varint8 = IO::Memory.new(Bytes[0xc0_u8, 0x00_u8, 0x00_u8])
    expect_raises(IO::EOFError) do
      WebTransport::ReceiveStream.new(trunc_varint8).receive
    end

    # Declared 10-byte payload with only 3 bytes available
    trunc_body = IO::Memory.new
    trunc_body.write_byte(10_u8)
    trunc_body.write("abc".to_slice)
    trunc_body.rewind
    expect_raises(IO::EOFError) do
      WebTransport::ReceiveStream.new(trunc_body).receive
    end
  end

  it "returns 0 / nil on ReceiveStream after close, cancel, or stop_sending" do
    mem = IO::Memory.new("hello")
    r1 = WebTransport::ReceiveStream.new(mem)
    r1.close
    r1.closed?.should be_true
    r1.finished_reading?.should be_true
    r1.read(Bytes.new(8)).should eq(0)
    r1.receive.should be_nil

    r2 = WebTransport::ReceiveStream.new(IO::Memory.new("world"))
    r2.cancel(7_u32)
    r2.closed?.should be_true
    r2.read(Bytes.new(8)).should eq(0)

    r3 = WebTransport::ReceiveStream.new(IO::Memory.new("again"))
    r3.stop_sending(8_u32)
    r3.closed?.should be_true
  end
end

describe WebTransport::IncomingStreamReader do
  it "pushes and receives streams in FIFO order and returns nil after close" do
    reader = TestIncomingStreamReader(WebTransport::ReceiveStream).new
    s1 = WebTransport::ReceiveStream.new(IO::Memory.new, id: 1_u64)
    s2 = WebTransport::ReceiveStream.new(IO::Memory.new, id: 2_u64)

    reader.push_stream(s1)
    reader.push_stream(s2)

    reader.receive.try(&.id).should eq(1_u64)
    reader.receive.try(&.id).should eq(2_u64)

    reader.close_reader
    reader.receive.should be_nil
    # Pushing after close is safely ignored
    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 3_u64))
    reader.receive.should be_nil
  end

  it "supports receive(timeout:) returning nil on timeout and stream when available" do
    reader = TestIncomingStreamReader(WebTransport::ReceiveStream).new
    reader.receive(timeout: 15.milliseconds).should be_nil

    s = WebTransport::ReceiveStream.new(IO::Memory.new, id: 10_u64)
    reader.push_stream(s)
    got = reader.receive(timeout: 100.milliseconds)
    got.try(&.id).should eq(10_u64)
  end

  it "iterates over streams with #each until closed" do
    reader = TestIncomingStreamReader(WebTransport::ReceiveStream).new
    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 1_u64))
    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 2_u64))
    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 3_u64))
    reader.close_reader

    ids = [] of UInt64
    reader.each { |stream| ids << stream.id }
    ids.should eq([1_u64, 2_u64, 3_u64])
  end

  it "dispatches both buffered and subsequently pushed streams via #on_stream" do
    reader = TestIncomingStreamReader(WebTransport::ReceiveStream).new
    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 100_u64))

    received = Channel(UInt64).new(2)
    reader.on_stream do |stream|
      received.send(stream.id)
    end

    reader.push_stream(WebTransport::ReceiveStream.new(IO::Memory.new, id: 200_u64))

    ids = [received.receive, received.receive].sort
    ids.should eq([100_u64, 200_u64])
    reader.close_reader
  end
end

describe WebTransport::DatagramDuplexStream do
  it "exposes default watermarks, max ages, and max_datagram_size" do
    h3_wt, _quic_session, _quic_stream = build_mock_h3_wt_session
    session = WebTransport::Session.new(h3_wt, WebTransport::Session::State::Connected)
    dg = session.datagrams

    dg.incoming_max_age.should be_nil
    dg.outgoing_max_age.should be_nil
    dg.incoming_high_water_mark.should eq(64)
    dg.outgoing_high_water_mark.should eq(64)
    # Non-QUIC::Session fallback returns 1200 bytes
    dg.max_datagram_size.should eq(1200)

    dg.incoming_max_age = 5.seconds
    dg.outgoing_max_age = 2.seconds
    dg.incoming_high_water_mark = 128
    dg.outgoing_high_water_mark = 32

    dg.incoming_max_age.should eq(5.seconds)
    dg.outgoing_max_age.should eq(2.seconds)
    dg.incoming_high_water_mark.should eq(128)
    dg.outgoing_high_water_mark.should eq(32)

    dg.read_nonblock.should be_nil
    dg.read(timeout: 10.milliseconds).should be_nil

    session.close
  end
end
