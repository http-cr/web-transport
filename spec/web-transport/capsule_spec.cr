require "../spec_helper"

private MESSAGE_ERROR = HTTP3::ErrorCode::MessageError.value

# Runs the block with a raw client, its request stream, and the session of the server.
private def with_raw_client(&)
  sessions = Channel(WebTransport::Session).new(1)
  handler = handler do |request|
    sessions.send(request.accept)
    request.session.try(&.wait_closed)
  end
  with_server(handler) do |port|
    Raw::Client.open(port) do |client|
      yield client, client.connect, receive(sessions)
    end
  end
end

describe "capsules" do
  close = Raw.close_capsule(5_u32, "bye")

  # What is written, in pieces.
  {
    "in one frame"                       => [Raw.data(close)],
    "a byte per frame"                   => close.to_a.map { |byte| Raw.data(Bytes[byte]) },
    "a byte per packet"                  => Raw.data(close).to_a.map { |byte| Bytes[byte] },
    "behind another in the same frame"   => [Raw.data(Raw.join(Raw.frame(0x1234, "unknown"), close))],
    "behind unknown ones and frames"     => [Raw.frame(0x21, "frame"), Raw.data(Raw.frame(0x2b63, Bytes.new(200_000))), Raw.data(close)],
    "behind another across two frames"   => [Raw.data(Raw.join(Raw.frame(0x1234, "unknown"), close[0, 3])), Raw.data(close + 3)],
    "behind flow control of later draft" => [Raw.data(Raw.join(Raw.frame(0x190b4d3d, Bytes[1]), Raw.frame(0x190b4d3f, Bytes[1]), close))],
  }.each do |description, pieces|
    it "close the session #{description}" do
      with_raw_client do |_, connect, session|
        pieces.each do |piece|
          connect.write(piece)
          Fiber.yield
        end
        connect.close_write
        info = session.wait_closed(LIMIT)
        {info.code, info.reason, info.local?, info.error}.should eq({5_u32, "bye", false, nil})
        # The server confirms it.
        connect.read_timeout = LIMIT
        connect.gets_to_end.should eq ""
      end
    end
  end

  it "are not needed to close the session" do
    with_raw_client do |_, connect, session|
      connect.close_write
      info = session.wait_closed(LIMIT)
      {info.code, info.reason, info.local?, info.error}.should eq({0_u32, "", false, nil})
      connect.read_timeout = LIMIT
      connect.gets_to_end.should eq ""
    end
  end

  it "may have the longest reason" do
    with_raw_client do |_, connect, session|
      connect.write(Raw.data(Raw.close_capsule(5_u32, "x" * 1024)))
      session.wait_closed(LIMIT).reason.should eq "x" * 1024
    end
  end

  it "tell to end the session soon" do
    with_raw_client do |_, connect, session|
      connect.write(Raw.data(Raw.frame(Raw::DRAIN_SESSION)))
      session.wait_draining(LIMIT).should be_true
      session.closed?.should be_false
    end
  end

  {
    "without a code"                   => Raw.frame(Raw::CLOSE_SESSION, Bytes[0, 0, 0]),
    "with too long a reason"           => Raw.close_capsule(0_u32, "x" * 1025),
    "with a reason that is not UTF-8"  => Raw.close_capsule(0_u32, Bytes[0xc3, 0x28]),
    "that drain with a value"          => Raw.frame(Raw::DRAIN_SESSION, "x"),
    "followed by more after the close" => Raw.join(Raw.close_capsule(0_u32), Bytes[1]),
  }.each do |description, capsule|
    it "break the session #{description}" do
      with_raw_client do |client, connect, session|
        connect.write(Raw.data(capsule))
        Raw.reset_code(connect).should eq MESSAGE_ERROR
        Raw.stop_code(connect).should eq MESSAGE_ERROR
        unless description.starts_with?("followed")
          session.wait_closed(LIMIT).error.should(be_a(HTTP3::StreamError)).code.should eq MESSAGE_ERROR
        end
        # Others are not affected.
        client.connect
      end
    end
  end

  it "do not come after the frame that begins a stream" do
    with_raw_client do |client, connect, _|
      connect.write(Raw.join(Raw.varint(0x41), Raw.varint(0), "x".to_slice))
      client.close_code.should eq HTTP3::ErrorCode::FrameError.value
    end
  end

  it "break the session if they are incomplete" do
    with_raw_client do |_, connect, session|
      connect.write(Raw.data(close[0, 6]))
      connect.close_write
      session.wait_closed(LIMIT).error.should be_a HTTP3::StreamError
      Raw.reset_code(connect).should eq MESSAGE_ERROR
    end
  end

  it "break the session if they are too large for memory" do
    with_raw_client do |_, connect, session|
      connect.write(Raw.data(Raw.join(Raw.varint(Raw::CLOSE_SESSION), Raw.varint(1_u64 << 40))))
      session.wait_closed(LIMIT).error.should be_a HTTP3::StreamError
    end
  end

  it "end without the request stream" do
    with_raw_client do |_, connect, session|
      connect.reset(0x10c)
      session.wait_closed(LIMIT).error.should(be_a(QUIC::StreamReset)).code.should eq 0x10c
    end
  end

  it "are written for the peer" do
    with_raw_client do |_, connect, session|
      session.drain
      Raw.read_capsule(connect).should eq({Raw::DRAIN_SESSION, Bytes.empty})
      done = in_fiber { session.close(0x01020304_u32, "bye") }
      Raw.read_capsule(connect).should eq({Raw::CLOSE_SESSION, "\x01\x02\x03\x04bye".to_slice})
      connect.gets_to_end.should eq ""
      connect.close_write
      receive(done).should be_nil
    end
  end
end
