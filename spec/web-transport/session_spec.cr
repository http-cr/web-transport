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
        config = config(&.close_timeout=(50.milliseconds))
        session = WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: config)
        session.close(5_u32)
        session.close_info.try(&.code).should eq 5
        receive(codes).should eq WebTransport::ErrorCode::SESSION_GONE
      end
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
  end

  it "tells the peer what is urgent before all data of streams" do
    with_session(narrow) do |client, server|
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
