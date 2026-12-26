require "../spec_helper"

private def url(port, host = "127.0.0.1") : String
  "https://#{host}:#{port}/"
end

describe WebTransport::Client do
  it "connects to names and addresses" do
    with_server(idle_handler, host: "localhost") do |port|
      WebTransport.connect(url(port, "localhost"), Fixtures.client_context, config: config, &.closed?.should(be_false))
    end
    with_server(idle_handler, host: "::1") do |port|
      WebTransport.connect(url(port, "[::1]"), Fixtures.client_context, config: config, &.closed?.should(be_false))
    end
  end

  {"http://localhost/", "/path", "https:///path", "https://localhost/#fragment", "https://user:pass@localhost/"}.each do |url|
    it "does not accept #{url}" do
      expect_raises(ArgumentError) { WebTransport::Client.new(url) }
      expect_raises(ArgumentError) { WebTransport.connect(url) }
    end
  end

  it "can connect again after it was closed, and after the connection was lost" do
    with_server(idle_handler) do |port, _|
      client = new_client(port)
      client.connect.id.should eq 0
      client.connect.id.should eq 4
      client.close
      client.sessions.should be_empty
      client.connect.id.should eq 0
      client.close
    end
    expect_no_fibers
  end

  it "ends the connection together with the only session" do
    with_server(idle_handler) do |port, _|
      session = WebTransport.connect(url(port), Fixtures.client_context, config: config)
      session.close
      eventually { stack_fibers.none?(&.starts_with?("QUIC::Session")) }
    end
    expect_no_fibers
  end

  it "returns what the block returns, and closes the session if it raises" do
    with_server(idle_handler) do |port, _|
      WebTransport.connect(url(port), Fixtures.client_context, config: config) { 42 }.should eq 42
      session = nil
      client = new_client(port)
      expect_raises(ArgumentError, "oops") do
        client.connect do |open|
          session = open
          raise ArgumentError.new("oops")
        end
      end
      session.try(&.closed?).should be_true
      client.close
    end
  end

  describe "trusting the server" do
    it "needs a certificate for the host" do
      with_server(idle_handler, context: Fixtures.server_context("other")) do |port|
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), Fixtures.client_context, config: config) }
      end
      expect_no_fibers
    end

    it "needs a certificate of a known authority" do
      with_server(idle_handler) do |port|
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), config: config) }
      end
    end

    it "can depend on certificate hashes instead" do
      context, hash = Fixtures.self_signed
      with_server(idle_handler, context: context) do |port|
        hashes = {Bytes.new(32), hash}
        WebTransport.connect(url(port), certificate_hashes: hashes, config: config, &.closed?.should(be_false))
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), config: config) }
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), certificate_hashes: {Bytes.new(32)}, config: config) }
      end
    end

    it "is not weakened by hashes of certificates that are valid for too long, or not now" do
      with_server(idle_handler) do |port|
        hash = Digest::SHA256.digest(Fixtures.der("server"))
        # Not even if the authority is trusted.
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), Fixtures.client_context, certificate_hashes: {hash}, config: config) }
      end
      with_server(idle_handler, context: Fixtures.server_context("pinned-good", "pinned")) do |port|
        hash = Digest::SHA256.digest(Fixtures.der("pinned-good"))
        expect_raises(QUIC::CertificateError) { WebTransport.connect(url(port), certificate_hashes: {hash}, config: config) }
      end
    end

    it "does not accept hashes of another size" do
      expect_raises(ArgumentError, "32 bytes") { WebTransport::Client.new("https://localhost", certificate_hashes: {Bytes.new(20)}) }
    end
  end

  describe "a server without WebTransport" do
    it "is noticed before the request" do
      requests = Channel(Nil).new(1)
      respond = ->(session : QUIC::Session) do
        while stream = session.accept_stream
          requests.send(nil) if stream.bidirectional?
        end
      end
      {0x2b603742, 0x33}.each do |missing|
        Raw.serve(respond, settings: Raw::SETTINGS.reject(missing)) do |port|
          expect_raises(WebTransport::Error, "does not support") { WebTransport.connect(url(port), Fixtures.client_context, config: config) }
        end
      end
      select
      when requests.receive then fail "There was a request"
      else
      end
      expect_no_fibers
    end
  end

  it "says which draft it speaks, depending on the server" do
    {
      Raw::SETTINGS                                            => "1",
      {0x08 => 1, 0x33 => 1, 0xc671706a => 1}                  => nil,
      {0x08 => 1, 0x33 => 1, 0x2b603742 => 1, 0xc671706a => 1} => nil,
    }.each do |settings, expected|
      requests = Channel(Hash(String, String)).new(1)
      respond = ->(session : QUIC::Session) do
        stream, headers = Raw.accept_connect(session)
        requests.send(headers)
        stream.write(Raw.headers({ {":status", "200"} }))
        stream.close_write
      end
      Raw.serve(respond, settings: settings) do |port|
        session = WebTransport.connect(url(port), Fixtures.client_context, config: config)
        headers = receive(requests)
        headers[":protocol"].should eq "webtransport"
        headers[":authority"].should eq "127.0.0.1:#{port}"
        headers["sec-webtransport-http3-draft02"]?.should eq expected
        session.close
      end
    end
  end

  it "does not exceed the number of sessions that the server allows" do
    with_server(idle_handler, config(&.max_sessions=(2))) do |port|
      client = new_client(port, config: old_config)
      first = client.connect
      client.connect
      expect_raises(WebTransport::Error, "only 2 sessions") { client.connect }
      first.close
      client.connect
      client.close
    end
  end

  it "tells sessions to end when the server shuts down" do
    respond = ->(session : QUIC::Session) do
      stream, _ = Raw.accept_connect(session)
      stream.write(Raw.headers({ {":status", "200"} }))
      stream.read_timeout = LIMIT
      stream.skip_to_end
      stream.close
    end
    leave = Channel(Nil).new
    Raw.serve(respond, leave: leave) do |port|
      WebTransport.connect(url(port), Fixtures.client_context, config: config) do |session|
        session.draining?.should be_false
        leave.close
        session.wait_draining(LIMIT).should be_true
        session.closed?.should be_false
      end
    end
  end

  it "gives up if the server takes too long" do
    config = config(&.connect_timeout=(100.milliseconds))
    gate = Channel(Nil).new
    with_server(handler { |_| gate.receive? }) do |port, _|
      expect_raises(IO::TimeoutError) { WebTransport.connect(url(port), Fixtures.client_context, config: config) }
      gate.close
    end
    expect_no_fibers
  end

  it "uses the connection again if only the application of the server takes too long" do
    gate = Channel(Nil).new
    handler = handler do |request|
      gate.receive? if request.path == "/slow"
      request.accept.wait_closed
    end
    with_server(handler) do |port, _|
      client = new_client(port, config: config(&.connect_timeout=(1.second)))
      client.connect.close
      expect_raises(IO::TimeoutError) { client.connect("/slow") }
      client.connect.id.should eq 8
      gate.close
      client.close
    end
  end

  it "needs the setting for extended CONNECT only from servers with a later draft" do
    respond = ->(session : QUIC::Session) do
      stream, _ = Raw.accept_connect(session)
      stream.write(Raw.headers({ {":status", "200"} }))
      stream.close_write
    end
    Raw.serve(respond, settings: {0x33 => 1, 0x2b603742 => 1}) do |port|
      WebTransport.connect(url(port), Fixtures.client_context, config: config, &.id.should(eq(0)))
    end
    Raw.serve(respond, settings: {0x33 => 1, 0xc671706a => 1}) do |port|
      expect_raises(WebTransport::Error, "extended CONNECT") { WebTransport.connect(url(port), Fixtures.client_context, config: config) }
    end
  end

  it "gives up if the server sends no settings" do
    config = config(&.connect_timeout=(100.milliseconds))
    server = QUIC::Server.new(Fixtures.server_context)
    server.handle("h3", &.wait_closed)
    port = server.bind("127.0.0.1", 0).port
    spawn { server.listen }
    expect_raises(IO::TimeoutError) { WebTransport.connect(url(port), Fixtures.client_context, config: config) }
    server.close
    expect_no_fibers
  end

  it "gives up if there is no server" do
    socket = UDPSocket.new
    socket.bind("127.0.0.1", 0)
    # The handshake alone could take longer.
    config = config(&.connect_timeout=(100.milliseconds))
    config.http3.quic.handshake_timeout = LIMIT
    expect_raises(IO::TimeoutError) { WebTransport.connect(url(socket.local_address.port), Fixtures.client_context, config: config) }
    socket.close
    expect_no_fibers
  end

  it "gives up if the server allows no other request" do
    server_config = config do |config|
      config.max_sessions = 2
      config.http3.quic.max_streams_bidi = 1
    end
    with_server(idle_handler, server_config) do |port|
      client = new_client(port, config: config(&.connect_timeout=(2.seconds)))
      session = client.connect
      start = Time.instant
      expect_raises(IO::TimeoutError) { client.connect }
      (Time.instant - start).should be < LIMIT / 2
      # The connection is not to blame.
      session.closed?.should be_false
      session.close
      client.connect.id.should eq 4
      client.close
    end
  end

  it "can be closed at once while it waits for a session" do
    gate = Channel(Nil).new
    requests = Channel(Nil).new(1)
    with_server(handler { |_| requests.send(nil); gate.receive? }) do |port, _|
      client = new_client(port)
      result = in_fiber { client.connect }
      receive(requests)
      client.sessions.should be_empty
      start = Time.instant
      client.close
      # Neither for the server nor for the timeout.
      (Time.instant - start).should be < LIMIT / 2
      receive(result).should(be_a(WebTransport::SessionClosed)).info.local?.should be_true
      gate.close
    end
    expect_no_fibers
  end

  it "does not use a connection again whose server has disappeared" do
    Network.open(0) do |network|
      # The old one does not wait long for the client in the end.
      with_server(idle_handler, config(&.close_timeout=(50.milliseconds))) do |old_port|
        network.server_port = old_port
        client = new_client(network.port, config: config { |config| config.connect_timeout = 2.seconds; config.close_timeout = 50.milliseconds })
        client.connect.close
        lost = client.connect
        # Another server takes its place, which knows nothing about the connection.
        with_server(idle_handler) do |new_port|
          # It answers with stateless resets that mean nothing to the client.
          network.server_port = new_port
          network.rebind
          expect_raises(IO::TimeoutError) { client.connect }
          session = begin
            client.connect
          rescue IO::TimeoutError
            # The last packets of the old one can have arrived during the first attempt.
            client.connect
          end
          session.id.should eq 0
          lost.closed?.should be_false
          client.close
        end
      end
    end
    expect_no_fibers
  end

  it "connects again at once if the server was restarted with the same secret" do
    secret = QUIC::TokenSecret.random
    server_config = config do |config|
      config.http3.quic.secret = secret
      config.close_timeout = 50.milliseconds
    end
    Network.open(0) do |network|
      with_server(idle_handler, server_config) do |old_port|
        network.server_port = old_port
        client = new_client(network.port)
        session = client.connect
        with_server(idle_handler, server_config) do |new_port|
          network.server_port = new_port
          network.rebind
          session.send_datagram(Bytes.new(100))
          session.wait_closed(LIMIT).error.should be_a QUIC::ConnectionError
          client.connect.id.should eq 0
          client.close
        end
      end
    end
    expect_no_fibers
  end

  { %("other"), %("mine", "mine"), "mine" }.each do |value|
    it "checks the protocol that the server selects: #{value}" do
      codes = Channel(UInt64).new(1)
      respond = ->(session : QUIC::Session) do
        stream, _ = Raw.accept_connect(session)
        stream.write(Raw.headers({ {":status", "200"}, {"wt-protocol", value} }))
        stream.read_timeout = LIMIT
        begin
          stream.skip_to_end
          stream.close
          codes.send(0_u64)
        rescue error : QUIC::StreamReset
          codes.send(error.code)
        end
      end
      Raw.serve(respond) do |port|
        client = new_client(port)
        if value == %("other")
          expect_raises(WebTransport::Error, "not offered") { client.connect(protocols: {"mine"}) }
          receive(codes).should eq WebTransport::ErrorCode::ALPN_ERROR
        else
          # Such headers have to be ignored.
          session = client.connect(protocols: {"mine"})
          session.protocol.should be_nil
          session.close
          receive(codes).should eq 0
        end
        client.close
      end
    end
  end

  it "does not send names of protocols that headers cannot have" do
    with_server(idle_handler) do |port|
      client = new_client(port)
      {"", "ü", "a\nb"}.each { |name| expect_raises(ArgumentError) { client.connect(protocols: {name}) } }
      client.close
    end
  end
end
