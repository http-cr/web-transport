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
    String.new(stream.receive.not_nil!).should eq("short")
    String.new(stream.receive.not_nil!).should eq(long_msg)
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
    String.new(recv_stream.receive.not_nil!).should eq("one-way")
    recv_stream.receive.should be_nil

    expect_raises(IO::Error) do
      recv_stream.write("nope".to_slice)
    end
  end
end
