require "../spec_helper"

describe WebTransport::Stream do
  {BIDI, UNI}.each do |kind|
    it "carries data from either side in a #{kind.to_s.downcase} stream" do
      with_session do |client, server|
        { {client, server}, {server, client} }.each do |source, target|
          near, far = stream_pair(source, target, kind)
          near.id.should eq far.id
          {near.kind, far.kind}.should eq({kind, kind})
          {near.local?, far.local?}.should eq({true, false})
          {near.session, far.session}.should eq({source, target})
          {near.readable?, far.writable?}.should eq({kind.bidirectional?, kind.bidirectional?})
          near << "one "
          near << "two"
          near.close_write
          far.gets_to_end.should eq "one two"
          if kind.bidirectional?
            far << "three"
            far.close
            near.gets_to_end.should eq "three"
          end
          near.close
          far.close
        end
      end
    end
  end

  it "is noticed by the peer before anything is written" do
    with_session do |client, server|
      stream = client.open_stream
      accept(server).id.should eq stream.id
    end
  end

  it "delivers everything in order" do
    with_session do |client, server|
      { {client, server}, {server, client} }.each_with_index do |(source, target), index|
        near, far = stream_pair(source, target)
        data = random_bytes(5_000_000, index)
        spawn do
          IO.copy(far, far)
          far.close
        end
        spawn do
          near.write(data)
          near.close_write
        end
        reply = near.getb_to_end
        reply.size.should eq data.size
        reply.should eq data
      end
    end
  end

  it "makes room for more by ending" do
    server_config = config do |config|
      config.http3.quic.max_streams_bidi = 5
      config.http3.quic.max_streams_uni = 5
    end
    with_session(server_config) do |client, server|
      300.times do |index|
        kind = index.even? ? BIDI : UNI
        near, far = stream_pair(client, server, kind)
        near << index
        near.close
        far.gets_to_end.should eq index.to_s
        far.close
      end
      client.stats.streams_opened.should eq 300
    end
  end

  it "works many times at once" do
    with_server(echo_handler) do |port|
      WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: config) do |session|
        results = Channel(Bool).new(250)
        250.times do |index|
          spawn do
            data = random_bytes(1000 + index, index)
            results.send(session.open_stream do |stream|
              stream.write(data)
              stream.close_write
              stream.getb_to_end == data
            end)
          rescue
            results.send(false)
          end
        end
        250.times { receive(results).should be_true }
      end
    end
  end

  describe "#reset" do
    it "gives the code to the peer that reads, and does not affect the other direction" do
      with_session do |client, server|
        { {client, server}, {server, client} }.each do |source, target|
          near, far = stream_pair(source, target)
          near << "x"
          far.read_char.should eq 'x'
          near.reset(4_294_967_295_u32)
          error = expect_raises(WebTransport::StreamReset) { far.gets_to_end }
          error.code.should eq 4_294_967_295_u32
          error.http3_code.should eq 0x52e5ac983162
          far << "still open"
          far.close_write
          near.gets_to_end.should eq "still open"
          expect_raises(IO::Error) { near.write(Bytes[1]) }
        end
      end
    end

    it "uses the code 0 by default" do
      with_session do |client, server|
        near, far = stream_pair(client, server, UNI)
        near.reset
        expect_raises(WebTransport::StreamReset) { far.gets_to_end }.code.should eq 0
      end
    end
  end

  describe "#stop_sending" do
    it "gives the code to the peer that writes, and does not affect the other direction" do
      with_session do |client, server|
        { {client, server}, {server, client} }.each do |source, target|
          near, far = stream_pair(source, target)
          near.stop_sending(42_u32)
          error = expect_raises(WebTransport::StopSending) { loop { far.write(Bytes.new(10_000)) } }
          error.code.should eq 42
          near << "still open"
          near.close_write
          far.gets_to_end.should eq "still open"
        end
      end
    end
  end

  it "tells codes that are not from an application" do
    with_server(handler do |request|
      session = request.accept
      stream = accept(session)
      stream.read_char
      stream << '!'
      error = expect_raises(WebTransport::StreamReset) { stream.gets_to_end }
      stream << "#{error.code.inspect} #{error.http3_code}"
      stream.close
      session.wait_closed
    end) do |port|
      Raw::Client.open(port) do |client|
        client.connect
        stream = client.stream(0)
        stream.write(Bytes[1])
        stream.read_timeout = LIMIT
        stream.read_char.should eq '!'
        stream.reset(0x10c)
        stream.gets_to_end.should eq "nil 268"
      end
    end
  end

  describe "#close" do
    it "delivers what was written, and stops the peer" do
      with_session do |client, server|
        near, far = stream_pair(client, server)
        data = random_bytes(100_000)
        near.write(data)
        near.close
        near.close
        near.closed?.should be_true
        far.getb_to_end.should eq data
        expect_raises(WebTransport::StopSending) { loop { far.write(Bytes.new(10_000)) } }.code.should eq 0
      end
    end
  end

  describe "#wait_closed" do
    it "returns when both sides are done" do
      with_session do |client, server|
        near, far = stream_pair(client, server)
        near << "x"
        near.close_write
        far.gets_to_end.should eq "x"
        expect_raises(IO::TimeoutError) { near.wait_closed(5.milliseconds) }
        waiting = in_fiber { near.wait_closed }
        far.close
        near.gets_to_end
        receive(waiting).should be_nil
      end
    end

    it "raises when the peer gives up, or the session ends" do
      with_session do |client, server|
        near, far = stream_pair(client, server)
        far.reset(3_u32)
        expect_raises(WebTransport::StreamReset) { near.wait_closed(LIMIT) }.code.should eq 3
        near, far = stream_pair(client, server, UNI)
        far.stop_sending(4_u32)
        expect_raises(WebTransport::StopSending) { near.wait_closed(LIMIT) }.code.should eq 4
        near, _ = stream_pair(client, server)
        waiting = in_fiber { near.wait_closed }
        server.close(5_u32)
        receive(waiting).should(be_a(WebTransport::SessionClosed)).info.code.should eq 5
      end
    end
  end

  it "does not wait for longer than read_timeout for the reason of a reset" do
    results = Channel(Exception).new(1)
    handler = handler do |request|
      session = request.accept
      stream = accept(session)
      stream.read_byte
      stream.read_timeout = 20.milliseconds
      stream << "ready"
      error = nil
      until error.is_a?(WebTransport::Error)
        error = expect_raises(IO::Error) { stream.read_byte }
      end
      results.send(error)
      session.wait_closed
    end
    with_server(handler) do |port, server|
      Raw::Client.open(port) do |client|
        client.connect
        stream = client.stream(0, content: "x")
        stream.read_timeout = LIMIT
        stream.read_string(5)
        # As if the session was over, which it is not.
        start = Time.instant
        stream.reset(WebTransport::ErrorCode::SESSION_GONE)
        error = receive(results).should be_a WebTransport::StreamReset
        error.http3_code.should eq WebTransport::ErrorCode::SESSION_GONE
        (Time.instant - start).should be < LIMIT / 2
        server.sessions.size.should eq 1
      end
    end
  end

  it "resets the stream if the block of open_stream raises" do
    with_session do |client, server|
      far = nil
      expect_raises(ArgumentError, "oops") do
        client.open_stream(error_code: 5_u32) do |stream|
          stream << "x"
          far = accept(server).tap(&.read_char)
          raise ArgumentError.new("oops")
        end
      end
      expect_raises(WebTransport::StreamReset) { far.try(&.gets_to_end) }.code.should eq 5
      stream = client.open_stream { |open| open }
      stream.closed?.should be_true
      accept(server).gets_to_end.should eq ""
    end
  end

  it "makes the writer wait for a reader" do
    server_config = config do |config|
      config.http3.quic.stream_window = 50_000
      config.http3.quic.max_stream_window = 50_000
    end
    client_config = config(&.http3.quic.send_buffer_size=(50_000))
    with_session(server_config, client_config) do |client, server|
      near, far = stream_pair(client, server)
      near.write_timeout = 50.milliseconds
      written = 0
      expect_raises(IO::TimeoutError) do
        loop do
          near.write(Bytes.new(1000))
          written += 1000
        end
      end
      written.should be <= 101_000
      near.write_timeout = LIMIT
      far.skip(written)
      near.write(Bytes.new(10_000))
    end
  end

  it "times out while reading" do
    with_session do |client, _|
      stream = client.open_stream
      stream.read_timeout.should be_nil
      stream.read_timeout = 5.milliseconds
      stream.read_timeout.should eq 5.milliseconds
      expect_raises(IO::TimeoutError) { stream.read_byte }
      expect_raises(IO::TimeoutError) { stream.peek }
      client.closed?.should be_false
    end
  end

  it "can be peeked into" do
    with_session do |client, server|
      near, far = stream_pair(client, server)
      near << "line 1\nline 2"
      near.close_write
      far.peek.first.should eq 'l'.ord
      far.gets.should eq "line 1"
      far.gets.should eq "line 2"
      far.peek.should be_empty
      far.gets.should be_nil
    end
  end

  it "is sent according to its priority" do
    # This side may send no more than 20 KB before the other has read them.
    server_config = config do |config|
      config.http3.quic.connection_window = 20_000
      config.http3.quic.max_connection_window = 20_000
      config.http3.quic.memory_limit = 0
      config.session_window = 1_000_000
    end
    with_session(server_config) do |client, server|
      blocker, far = stream_pair(client, server)
      pairs = {6, 1, 4}.map { |urgency| {urgency, stream_pair(client, server)} }
      blocker.write(Bytes.new(100_000))
      streams = pairs.map do |urgency, (near, other)|
        near.priority = WebTransport::Priority.new(urgency)
        near.priority.urgency.should eq urgency
        near.write(Bytes.new(100_000))
        near.close_write
        {urgency, other}
      end
      waiting = streams.to_h
      # Makes room for the others.
      far.close
      {1, 4, 6}.each do |urgency|
        waiting.delete(urgency).should_not(be_nil).skip_to_end
        # Those that come after the next one have to wait until all of it was sent.
        waiting.keys.sort!.skip(1).each do |other|
          server.@connection.session.synchronize { waiting[other].@quic.@incoming.bytesize }.should eq 0
        end
      end
    end
  end

  describe "Session#open_stream" do
    it "waits until the peer allows another stream" do
      with_session(config(&.http3.quic.max_streams_uni=(4))) do |client, server|
        # HTTP/3 itself uses three.
        near, far = stream_pair(client, server, UNI)
        expect_raises(IO::TimeoutError) { client.open_stream(UNI, timeout: 5.milliseconds) }
        opened = in_fiber { client.open_stream(UNI) }
        near.close
        far.gets_to_end
        far.close
        receive(opened).should be_a WebTransport::Stream
      end
    end

    it "gives up when the session ends, although the connection does not" do
      with_server(idle_handler, config(&.http3.quic.max_streams_uni=(3))) do |port, server|
        client = new_client(port)
        session = client.connect
        other = client.connect
        opened = in_fiber { session.open_stream(UNI) }
        Fiber.yield
        server.sessions.find!(&.id.==(session.id)).close(8_u32)
        receive(opened).should(be_a(WebTransport::SessionClosed)).info.code.should eq 8
        other.closed?.should be_false
        client.close
      end
      expect_no_fibers
    end
  end

  it "waits in the peer until it is accepted" do
    with_session do |client, server|
      10.times { |index| client.open_stream(UNI, &.<<(index)) }
      Array.new(10) { accept(server, UNI).gets_to_end }.sort!.should eq Array.new(10, &.to_s)
    end
  end

  it "counts as open until it is accepted, even if the peer has given it up" do
    with_server(idle_handler, config(&.http3.quic.max_streams_uni=(4))) do |port, server|
      Raw::Client.open(port) do |client|
        client.connect
        # The client itself has one.
        streams = Array.new(3) { client.stream(0, UNI, "x") }
        session = server.sessions.first
        eventually { session.stats.streams_received == 3 }
        streams.each(&.reset(WebTransport::ErrorCode.to_http3(1_u32)))
        opened = in_fiber { client.stream(0, UNI, "wanted").tap(&.close) }
        3.times do
          expect_raises(WebTransport::StreamReset) { accept(session, UNI).gets_to_end }.code.should eq 1
        end
        receive(opened).should be_a QUIC::Stream
        accept(session, UNI).gets_to_end.should eq "wanted"
      end
    end
  end

  {BIDI, UNI}.each do |kind|
    it "is never lost, even if there are many #{kind.to_s.downcase} ones that have ended at once" do
      with_session do |client, server|
        opened = in_fiber do
          300.times { |index| client.open_stream(kind) { |stream| stream << index if index % 3 == 0 } }
        end
        # As many as may be open.
        eventually { server.stats.streams_received >= 125 }
        texts = Array.new(300) { accept(server, kind).tap { |stream| stream.close_write if stream.writable? }.gets_to_end }
        texts.sort!.should eq Array.new(300) { |index| index % 3 == 0 ? index.to_s : "" }.sort!
        receive(opened).should be_nil
        client.stats.streams_opened.should eq server.stats.streams_received
      end
    end
  end
end
