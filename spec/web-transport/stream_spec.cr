require "../spec_helper"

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

  it "frames and deframes messages with QUIC VarInt lengths" do
    mem = IO::Memory.new
    stream = WebTransport::BidirectionalStream.new(mem)

    stream.send("")
    stream.send("short")
    long_msg = "x" * 300 # Exercises 2-byte VarInt length prefix
    stream.send(long_msg)

    mem.rewind
    stream.receive.should eq(Bytes.empty)
    stream.receive.should eq("short".to_slice)
    stream.receive.should eq(long_msg.to_slice)
    stream.receive.should be_nil
  end

  it "raises IO::Error when writing after close or finish" do
    stream = WebTransport::BidirectionalStream.new(IO::Memory.new)
    stream.finish
    expect_raises(IO::Error) do
      stream.write("nope".to_slice)
    end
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
end

describe WebTransport::CloseInfo do
  it "accepts close reasons up to 1024 UTF-8 bytes" do
    info = WebTransport::CloseInfo.new(42_u32, "a" * 1024)
    info.close_code.should eq(42_u32)
    info.reason.bytesize.should eq(1024)
  end

  it "rejects close reasons exceeding 1024 UTF-8 bytes" do
    expect_raises(ArgumentError, /exceeds 1024 bytes/) do
      WebTransport::CloseInfo.new(0_u32, "a" * 1025)
    end

    # Multi-byte UTF-8: 513 chars * 2 bytes = 1026 bytes > 1024
    expect_raises(ArgumentError, /exceeds 1024 bytes/) do
      WebTransport::CloseInfo.new(0_u32, "é" * 513)
    end
  end
end
