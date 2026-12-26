require "../spec_helper"

describe WebTransport::Session do
  it "is the same session on both sides" do
    with_session do |client, server|
      client.id.should eq server.id
      client.server?.should be_false
      server.server?.should be_true
      client.remote_address.port.should_not eq server.remote_address.port
      client.closed?.should be_false
      client.close_info.should be_nil
    end
  end

  describe "#close" do
    it "tells the server the code and reason" do
      with_session do |client, server|
        client.close(4_000_000_000_u32, "Grüße")
        info = server.wait_closed(LIMIT)
        {info.code, info.reason, info.local?, info.error}.should eq({4_000_000_000_u32, "Grüße", false, nil})
        info = client.close_info.should_not be_nil
        {info.code, info.reason, info.local?, info.error}.should eq({4_000_000_000_u32, "Grüße", true, nil})
      end
    end

    it "tells the client the code and reason" do
      with_session do |client, server|
        server.close(7_u32, "bye")
        info = client.wait_closed(LIMIT)
        {info.code, info.reason, info.local?, info.error}.should eq({7_u32, "bye", false, nil})
      end
    end

    it "uses the code 0 and no reason by default" do
      with_session do |client, server|
        client.close
        info = server.wait_closed(LIMIT)
        {info.code, info.reason, info.clean?}.should eq({0_u32, "", true})
      end
    end

    it "cuts off long reasons between characters" do
      with_session do |client, server|
        client.close(1_u32, "x" + "ü" * 1000)
        server.wait_closed(LIMIT).reason.should eq "x" + "ü" * 511
      end
    end

    it "does nothing the second time" do
      with_session do |client, server|
        client.close(1_u32, "first")
        client.close(2_u32, "second")
        server.wait_closed(LIMIT).reason.should eq "first"
        client.close_info.try(&.reason).should eq "first"
        server.close(3_u32, "third")
        server.close_info.try(&.reason).should eq "first"
      end
    end

    it "returns when the peer has confirmed it" do
      with_session do |client, server|
        client.close
        server.closed?.should be_true
      end
    end

    it "can be called by both sides at once" do
      with_session do |client, server|
        done = in_fiber { client.close(1_u32) }
        server.close(2_u32)
        receive(done).should be_nil
        {client, server}.each(&.close_info.try(&.clean?).should(be_true))
      end
    end

    it "does not wait for longer than close_timeout for a peer that does not react" do
      codes = Channel(UInt64).new(1)
      respond = ->(session : QUIC::Session) do
        stream, _ = Raw.accept_connect(session)
        stream.write(Raw.headers({ {":status", "200"} }))
        codes.send(Raw.stop_code(stream))
      end
      Raw.serve(respond) do |port|
        # Its connection outlives the session.
        client = new_client(port, config: config(&.close_timeout=(50.milliseconds)))
        session = client.connect
        session.close(5_u32)
        session.close_info.try(&.code).should eq 5
        receive(codes).should eq WebTransport::ErrorCode::SESSION_GONE
        client.close
      end
    end

    it "gives up what the peer has not taken after close_timeout" do
      # The peer cannot get the close info before it reads the headers.
      quic = QUIC::Config.new
      quic.stream_window = quic.max_stream_window = 200
      headers = HTTP::Headers{"X-Long" => Random.new(1).hex(400)}
      handler = handler { |request| request.accept(headers: headers).close(5_u32, "x" * 1000) }
      with_server(handler, config(&.close_timeout=(50.milliseconds))) do |port, server|
        Raw::Client.open(port, quic: quic) do |client|
          connect = client.open(BIDI, Raw.connect)
          Raw.stop_code(connect).should eq WebTransport::ErrorCode::SESSION_GONE
          Raw.reset_code(connect).should eq WebTransport::ErrorCode::SESSION_GONE
          eventually { server.sessions.empty? }
        end
      end
    end

    it "gives up after close_timeout if there is no room for the reason" do
      quic = QUIC::Config.new
      quic.stream_window = quic.max_stream_window = 100
      server_config = config do |config|
        config.close_timeout = 50.milliseconds
        config.http3.quic.send_buffer_size = 100
      end
      with_server(handler(&.accept.close(5_u32, "x" * 1000)), server_config) do |port, server|
        Raw::Client.open(port, quic: quic) do |client|
          connect = client.open(BIDI, Raw.connect)
          # Reading would make room.
          Raw.stop_code(connect).should eq WebTransport::ErrorCode::SESSION_GONE
          Raw.reset_code(connect).should eq WebTransport::ErrorCode::SESSION_GONE
          eventually { server.sessions.empty? }
        end
      end
    end

    it "resets streams that were closed, but whose data is still waiting" do
      quic = QUIC::Config.new
      quic.stream_window = quic.max_stream_window = 5000
      handler = handler do |request|
        session = request.accept
        session.open_stream(UNI, &.write(Bytes.new(100_000)))
        session.accept_stream
        session.close(5_u32)
      end
      with_server(handler) do |port, server|
        Raw::Client.open(port, quic: quic) do |client|
          connect = client.connect
          stream = client.accept(0x54)
          # Closes the session.
          client.stream(0)
          Raw.read_capsule(connect).first.should eq Raw::CLOSE_SESSION
          connect.close_write
          eventually { server.sessions.empty? }
          Raw.reset_code(stream).should eq WebTransport::ErrorCode::SESSION_GONE
        end
      end
    end

    it "wakes up all fibers that wait to send a datagram, although the connection goes on" do
      Network.open(0) do |network|
        with_server(idle_handler) do |port|
          network.server_port = port
          client = new_client(network.port)
          other, session = client.connect, client.connect
          network.drop = ->(_from_client : Bool, _data : Bytes) { true }
          # Some datagrams still leave, but ever fewer, so this many fibers have to wait.
          senders = Array.new(100) { in_fiber { loop { session.send_datagram(Bytes.new(1000)) } } }
          eventually { session.stats.datagrams_sent >= 64 }
          expect_raises(IO::TimeoutError) { loop { session.send_datagram(Bytes[1], timeout: 5.milliseconds) } }
          closing = in_fiber { session.close(6_u32) }
          senders.each { |sender| receive(sender).should(be_a(WebTransport::SessionClosed)).info.code.should eq 6 }
          other.closed?.should be_false
          # The server does not know it yet.
          select
          when closing.receive then fail "It did not wait for the server"
          else
          end
          network.drop = ->(_from_client : Bool, _data : Bytes) { false }
          client.close
        end
      end
      expect_no_fibers
    end
  end

  it "wakes up everything that waits when the peer closes it" do
    with_session do |client, server|
      stream, far = stream_pair(client, server)
      stream << "x"
      far.read_byte
      stream.write_timeout = nil
      stream.read_timeout = nil
      waiting = {
        in_fiber { client.accept_stream.nil? },
        in_fiber { client.accept_stream(UNI).nil? },
        in_fiber { client.receive_datagram.nil? },
        in_fiber { client.wait_closed.reason == "bye" },
        in_fiber { client.wait_draining },
      }
      reader = in_fiber { stream.read_byte }
      writer = in_fiber { loop { stream.write(Bytes.new(100_000)) } }
      Fiber.yield
      server.close(1_u32, "bye")
      waiting.each { |result| receive(result).should be_true }
      {reader, writer}.each do |result|
        error = receive(result).should be_a WebTransport::SessionClosed
        {error.info.code, error.info.reason}.should eq({1_u32, "bye"})
      end
    end
    expect_no_fibers
  end

  it "wakes up everything that waits when this side closes it" do
    with_session do |client, server|
      stream, _ = stream_pair(client, server)
      stream.read_timeout = nil
      waiting = {in_fiber { client.accept_stream.nil? }, in_fiber { client.receive_datagram.nil? }}
      reader = in_fiber { stream.read_byte }
      Fiber.yield
      client.close(3_u32)
      waiting.each { |result| receive(result).should be_true }
      receive(reader).should(be_a(WebTransport::SessionClosed)).info.code.should eq 3
    end
  end

  it "wakes up everything that waits when the connection is lost" do
    server_config = config(&.http3.quic.idle_timeout=(300.milliseconds))
    client_config = config(&.http3.quic.idle_timeout=(300.milliseconds))
    network = Network.new(0)
    with_session(server_config, client_config, network: network) do |client, server|
      results = {client, server}.map do |session|
        stream = session.open_stream
        {
          in_fiber { session.accept_stream(UNI).nil? },
          in_fiber { session.receive_datagram.nil? },
          in_fiber { session.wait_closed.clean? == false },
          in_fiber { stream.gets_to_end },
        }
      end
      network.drop = ->(_from_client : Bool, _data : Bytes) { true }
      results.each do |accepting, receiving, waiting, reading|
        {accepting, receiving, waiting}.each { |result| receive(result).should be_true }
        error = receive(reading).should be_a WebTransport::SessionClosed
        error.info.error.should be_a QUIC::ConnectionError
        error.cause.should be_a QUIC::ConnectionError
      end
      expect_raises(WebTransport::SessionClosed) { client.open_stream }
      expect_raises(WebTransport::SessionClosed) { client.send_datagram(Bytes[1]) }
    end
    network.close
    expect_no_fibers
  end

  it "ends when the peer closes the connection without a word" do
    sessions = Channel(WebTransport::Session).new(1)
    handler = handler do |request|
      sessions.send(request.accept)
      request.session.try(&.wait_closed)
    end
    with_server(handler) do |port, server|
      Raw::Client.open(port, &.connect)
      receive(sessions).wait_closed(LIMIT).error.should be_a QUIC::ConnectionError
      eventually { server.sessions.empty? }
    end
    expect_no_fibers
  end

  it "resets its streams when it is over, with a code that says so" do
    with_server(idle_handler) do |port, server|
      Raw::Client.open(port) do |client|
        connect = client.connect
        streams = {client.stream(0), client.stream(0, UNI)}
        eventually { server.sessions.first.stats.streams_received == 2 }
        connect.write(Raw.data(Raw.close_capsule(0_u32)))
        connect.close_write
        streams.each { |stream| Raw.stop_code(stream).should eq 0x170d7b68 }
        Raw.reset_code(streams[0]).should eq 0x170d7b68
        connect.gets_to_end.should eq ""
      end
    end
  end

  it "refuses to be used when it is over" do
    with_session do |client, server|
      stream = client.open_stream
      server.close(9_u32, "over")
      client.wait_closed(LIMIT)
      expect_raises(WebTransport::SessionClosed, "over") { client.open_stream }
      expect_raises(WebTransport::SessionClosed, "over") { client.send_datagram(Bytes[1]) }
      expect_raises(WebTransport::SessionClosed, "over") { client.send_datagram?(Bytes[1]) }
      expect_raises(WebTransport::SessionClosed, "over") { stream.write(Bytes[1]) }
      client.accept_stream.should be_nil
      client.receive_datagram.should be_nil
      client.max_datagram_size.should be_nil
      client.drain
    end
  end

  it "times out" do
    with_session do |client, _|
      expect_raises(IO::TimeoutError) { client.accept_stream(timeout: 5.milliseconds) }
      expect_raises(IO::TimeoutError) { client.receive_datagram(timeout: 5.milliseconds) }
      expect_raises(IO::TimeoutError) { client.wait_closed(5.milliseconds) }
      client.wait_draining(5.milliseconds).should be_false
    end
  end

  describe "#drain" do
    it "asks the peer to end the session, which can still be used" do
      with_session do |client, server|
        server.draining?.should be_false
        client.drain
        client.drain
        server.wait_draining(LIMIT).should be_true
        server.draining?.should be_true
        client.draining?.should be_false
        near, far = stream_pair(server, client)
        near << "still here"
        near.close_write
        far.gets_to_end.should eq "still here"
      end
    end
  end

  # A server that does not let the client send more than a little, unless it reads.
  narrow = config do |config|
    config.http3.quic.connection_window = 20_000
    config.http3.quic.max_connection_window = 20_000
    config.http3.quic.stream_window = 20_000
    config.http3.quic.max_stream_window = 20_000
    config.session_window = 1_000_000
  end

  it "tells the peer what is urgent before all data of streams" do
    # So that all of the data is waiting when the other is written.
    with_session(narrow, config(&.http3.quic.send_buffer_size=(600_000))) do |client, server|
      near, far = stream_pair(client, server)
      near.priority = WebTransport::Priority.new(1)
      near.write(Bytes.new(500_000))
      client.drain
      far.skip(100_000)
      server.draining?.should be_true
    end
  end

  it "can be closed although the peer does not read anything" do
    client_config = config do |config|
      config.http3.quic.send_buffer_size = 1000
      config.close_timeout = 50.milliseconds
    end
    with_session(narrow, client_config) do |client, server|
      near, _ = stream_pair(client, server)
      near.write_timeout = 50.milliseconds
      expect_raises(IO::TimeoutError) { near.write(Bytes.new(100_000)) }
      closed = in_fiber { client.close(1_u32, "x" * 1024) }
      receive(closed).should be_nil
      client.close_info.try(&.code).should eq 1
    end
  end

  it "leaves nothing behind when it ends while a stream is waited for" do
    quic = QUIC::Config.new
    quic.max_streams_bidi = 0
    results = Channel(WebTransport::SessionClosed | Exception).new(100)
    handler = handler do |request|
      session = request.accept
      results.send(expect_raises(WebTransport::SessionClosed) { session.open_stream })
    rescue error
      results.send(error)
    end
    with_server(handler) do |port, server|
      Raw::Client.open(port, quic: quic) do |client|
        client.connect
        eventually { server.sessions.size == 1 }
        before = stack_fibers.size
        100.times do
          connect = client.connect
          connect.write(Raw.data(Raw.close_capsule(3_u32)))
          connect.close_write
          receive(results).should(be_a(WebTransport::SessionClosed)).info.code.should eq 3
        end
        eventually { server.sessions.size == 1 }
        eventually { stack_fibers.size <= before }
      end
    end
  end

  describe "#each_stream" do
    it "yields one stream after the other until the session is over" do
      with_session do |client, server|
        # Nobody receives them at first.
        texts = Channel(String).new
        result = in_fiber { server.each_stream(UNI) { |stream| texts.send(stream.gets_to_end) } }
        # Those of the other kind stay where they are.
        client.open_stream
        3.times { |index| client.open_stream(UNI, &.<<(index)) }
        eventually { server.stats.streams_received == 4 }
        Array.new(3) { receive(texts) }.sort!.should eq ["0", "1", "2"]
        accept(server)
        client.close
        receive(result).should be_nil
      end
    end
  end

  describe "#handle_streams" do
    it "handles streams at the same time, and returns when all are done" do
      gate = Channel(Nil).new
      with_session do |client, server|
        inside = Channel(String).new(100)
        result = in_fiber do
          server.handle_streams do |stream|
            text = stream.gets_to_end
            inside.send(text)
            gate.receive?
            stream << text
          end
        end
        near = Array.new(100) do |index|
          client.open_stream.tap do |stream|
            stream << index
            stream.close_write
          end
        end
        Array.new(100) { receive(inside).to_i }.sort!.should eq (0...100).to_a
        gate.close
        near.each_with_index { |stream, index| stream.gets_to_end.should eq index.to_s }
        client.close
        receive(result).should be_nil
      end
    end

    it "resets a stream whose block raises, and goes on" do
      with_session do |client, server|
        Log.capture("web-transport") do |logs|
          spawn do
            server.handle_streams(error_code: 9_u32) do |stream|
              case stream.read_char
              when 'a' then raise ArgumentError.new("oops")
              when 'b' then raise IO::Error.new("oops")
              else          stream << "fine"
              end
            end
          end
          {'a', 'b'}.each do |text|
            stream = client.open_stream
            stream.read_timeout = LIMIT
            stream << text
            expect_raises(WebTransport::StreamReset) { stream.read_char }.code.should eq 9
            expect_raises(WebTransport::StopSending) { loop { stream.write(Bytes.new(10_000)) } }.code.should eq 9
          end
          exchange(client, "c").should eq "fine"
          logs.check(:error, /Unhandled exception in the handler of #<WebTransport::Stream/)
          logs.entry.exception.should be_a ArgumentError
          logs.check(:debug, /Giving up #<WebTransport::Stream/)
        end
      end
    end
  end

  it "shares a connection with other sessions" do
    with_server(echo_handler) do |port, server|
      client = new_client(port)
      sessions = Array.new(5) { client.connect }
      server.sessions.size.should eq 5
      sessions.map(&.id).uniq!.size.should eq 5
      sessions.map(&.remote_address).uniq!.size.should eq 1
      server.sessions.map(&.remote_address).uniq!.size.should eq 1

      sessions.each_with_index do |session, index|
        session.open_stream do |stream|
          stream << "stream #{index}"
          stream.close_write
          stream.gets_to_end.should eq "stream #{index}"
        end
        session.send_datagram("datagram #{index}".to_slice)
        session.receive_datagram(LIMIT).should eq "datagram #{index}".to_slice
      end

      # The others do not notice when one ends.
      sessions.shift.close
      client.sessions.size.should eq 4
      sessions.each do |session|
        session.open_stream do |stream|
          stream << "x"
          stream.close_write
          stream.gets_to_end.should eq "x"
        end
      end
      client.close
      sessions.all?(&.closed?).should be_true
      eventually { server.sessions.empty? }
    end
    expect_no_fibers
  end

  it "counts what happens" do
    with_session do |client, server|
      client.stats.streams_opened.should eq 0
      3.times { stream_pair(client, server) }
      2.times { stream_pair(server, client, UNI) }
      4.times { client.send_datagram("x".to_slice) }
      4.times { server.receive_datagram(LIMIT) }
      stats = client.stats
      {stats.streams_opened, stats.streams_received, stats.datagrams_sent, stats.datagrams_received}.should eq({3, 2, 4, 0})
      stats = server.stats
      {stats.streams_opened, stats.streams_received, stats.datagrams_sent, stats.datagrams_received}.should eq({2, 3, 0, 4})
      stats.connection.try(&.bytes_received).should_not be_nil
    end
  end
end
