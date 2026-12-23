require "file_utils"
require "../spec_helper"

private def wt_test_cert_dir : String
  "/tmp/webtransport_spec_certs_#{Process.pid}"
end

private def wt_test_cert_and_key : {String, String}
  dir = wt_test_cert_dir
  Dir.mkdir_p(dir)
  cert = File.join(dir, "server.crt")
  key = File.join(dir, "server.key")
  unless File.exists?(cert) && File.exists?(key)
    Process.run("openssl", [
      "req", "-x509", "-newkey", "rsa:2048",
      "-keyout", key, "-out", cert,
      "-days", "1", "-nodes", "-subj", "/CN=localhost",
    ])
  end
  {cert, key}
end

private def start_test_server(
  policy : WebTransport::SecurityPolicy = WebTransport::SecurityPolicy.new,
  &on_session : WebTransport::ServerSession ->
) : {WebTransport::Server, Int32}
  cert, key = wt_test_cert_and_key
  ssl_ctx = OpenSSL::SSL::Context::Server.new
  ssl_ctx.certificate_chain = cert
  ssl_ctx.private_key = key

  server = WebTransport::Server.new("127.0.0.1", 0, ssl_ctx, security_policy: policy, &on_session)
  spawn { server.listen }

  50.times do
    Fiber.yield
    break if server.started?
    sleep 5.milliseconds
  end

  {server, server.bound_address.port}
end

describe "WebTransport Client <-> Server integration (W3C API)" do
  after_all do
    FileUtils.rm_rf(wt_test_cert_dir)
  end

  it "enforces Origin security policy and supports datagrams, bidi/uni streams, drain, and close" do
    policy = WebTransport::SecurityPolicy.new(
      allowed_origins: ["https://allowed.example"],
      allowed_paths: ["/chat"]
    )

    server_uni_received = Channel(String).new(1)
    server_close_received = Channel(WebTransport::CloseInfo).new(1)

    server, port = start_test_server(policy) do |session|
      session.origin.should eq("https://allowed.example")
      session.accept

      # Echo every incoming bidirectional stream via W3C readable/writable halves
      session.incoming_bidirectional_streams.on_stream do |stream|
        while msg = stream.readable.receive
          stream.writable.send("echo:#{String.new(msg)}")
        end
        stream.writable.finish
      end

      # Receive incoming unidirectional stream from client
      session.incoming_unidirectional_streams.on_stream do |stream|
        if msg = stream.receive
          server_uni_received.send(String.new(msg))
        end
      end

      # Echo incoming datagrams via W3C `datagrams` duplex stream
      session.datagrams.on_datagram do |dgram|
        session.datagrams.write("dg:#{String.new(dgram)}")
      end

      # Push a server-initiated unidirectional stream to the client
      spawn do
        sleep 20.milliseconds
        session.create_unidirectional_stream do |uni|
          uni.send("from-server")
        end
      end

      session.on_close do |info|
        server_close_received.send(info)
      end
    end

    begin
      # 1. Disallowed origin is rejected with 403 -> SessionError
      expect_raises(WebTransport::SessionError) do
        WebTransport.new(
          "https://127.0.0.1:#{port}/chat",
          origin: "https://evil.example",
          verify_mode: OpenSSL::SSL::VerifyMode::NONE,
          timeout: 5.seconds
        ) { |_| }
      end

      # 2. Allowed origin connects and exercises the W3C WebTransport API
      WebTransport.new(
        "https://127.0.0.1:#{port}/chat",
        origin: "https://allowed.example",
        verify_mode: OpenSSL::SSL::VerifyMode::NONE,
        timeout: 5.seconds
      ) do |client|
        client.ready?.should be_true
        client.datagrams.max_datagram_size.should be > 0

        sleep 30.milliseconds

        # 2a. Datagrams via `client.datagrams`
        client.datagrams.write("ping-1")
        dgram = client.datagrams.read(timeout: 3.seconds)
        dgram.should eq("dg:ping-1".to_slice)
        stats = client.stats
        stats.datagrams.sent.should eq(1_u64)
        stats.datagrams.received.should eq(1_u64)

        # 2b. 4 concurrent multiplexed bidirectional streams
        results = Channel(String).new(4)
        4.times do |i|
          spawn do
            s = client.create_bidirectional_stream(send_order: i.to_i64)
            s.send_order.should eq(i.to_i64)
            s.writable.send("msg-#{i}")
            s.writable.finish
            reply = s.readable.receive
            results.send(reply ? String.new(reply) : "")
          end
        end

        got = Array(String).new(4) { results.receive }.sort
        got.should eq(["echo:msg-0", "echo:msg-1", "echo:msg-2", "echo:msg-3"])

        # 2c. Client -> Server unidirectional stream
        client.create_unidirectional_stream do |uni|
          uni.send("from-client")
        end
        select
        when msg = server_uni_received.receive
          msg.should eq("from-client")
        when timeout(3.seconds)
          fail "Timed out waiting for client->server uni stream"
        end

        # 2d. Server -> Client unidirectional stream via `incoming_unidirectional_streams`
        srv_uni = client.incoming_unidirectional_streams.receive(timeout: 3.seconds)
        if srv_uni
          srv_uni.receive.should eq("from-server".to_slice)
        else
          fail "Timed out waiting for server->client uni stream"
        end

        # 2e. DRAIN_WEBTRANSPORT_SESSION capsule from server
        drained = Channel(Bool).new(1)
        client.on_drain { drained.send(true) }
        server.drain_all
        select
        when ok = drained.receive
          ok.should be_true
          client.draining?.should be_true
        when timeout(3.seconds)
          fail "Timed out waiting for DRAIN_WEBTRANSPORT_SESSION"
        end

        # 2f. CLOSE_WEBTRANSPORT_SESSION capsule via `client.close(close_code:, reason:)`
        client.close(close_code: 77_u32, reason: "done")
        client.closed?.should be_true
        client.close_info.should eq(WebTransport::CloseInfo.new(77_u32, "done"))
        select
        when info = server_close_received.receive
          info.close_code.should eq(77_u32)
          info.reason.should eq("done")
        when timeout(3.seconds)
          fail "Timed out waiting for CLOSE_WEBTRANSPORT_SESSION"
        end
      end
    ensure
      server.stop
    end
  end

  it "supports pooled WebTransport sessions over one shared HTTP/3 connection" do
    server, port = start_test_server do |session|
      session.accept
      session.incoming_bidirectional_streams.on_stream do |stream|
        if msg = stream.receive
          stream.send("#{session.path}:#{String.new(msg)}")
        end
        stream.finish
      end
    end

    begin
      WebTransport.new(
        "https://127.0.0.1:#{port}/room-a",
        allow_pooling: true,
        verify_mode: OpenSSL::SSL::VerifyMode::NONE,
        timeout: 5.seconds
      ) do |wt1|
        wt2 = wt1.open_session("/room-b")
        wt1.id.should_not eq(wt2.id)

        b1 = wt1.create_bidirectional_stream
        b1.send("hi-a")
        b1.finish

        b2 = wt2.create_bidirectional_stream
        b2.send("hi-b")
        b2.finish

        b1.receive.should eq("/room-a:hi-a".to_slice)
        b2.receive.should eq("/room-b:hi-b".to_slice)
        wt2.close
      end
    ensure
      server.stop
    end
  end

  it "tracks multiple concurrent clients without session ID collision" do
    accepted = Channel(UInt64).new(2)
    closed = Channel(Bool).new(2)

    server, port = start_test_server do |session|
      session.accept
      accepted.send(session.id)
      session.on_close { |_info| closed.send(true) }
    end

    begin
      client1 = WebTransport.new(
        "https://127.0.0.1:#{port}/c1",
        verify_mode: OpenSSL::SSL::VerifyMode::NONE,
        timeout: 5.seconds
      )
      client2 = WebTransport.new(
        "https://127.0.0.1:#{port}/c2",
        verify_mode: OpenSSL::SSL::VerifyMode::NONE,
        timeout: 5.seconds
      )

      begin
        # Both independent connections assign QUIC stream ID 0 to their first CONNECT stream
        id1 = accepted.receive
        id2 = accepted.receive
        id1.should eq(id2)
        server.active_sessions.size.should eq(2)
      ensure
        client1.close
        client2.close
      end

      2.times do
        select
        when closed.receive
        when timeout(3.seconds)
          fail "Timed out waiting for server sessions to close"
        end
      end

      server.active_sessions.size.should eq(0)
    ensure
      server.stop
    end
  end
end
