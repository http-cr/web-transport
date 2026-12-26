require "../spec_helper"

# Raises when somebody wants to know what it is.
private class Unspeakable < Exception
  def message : String?
    raise ArgumentError.new("The log failed")
  end
end

private URL = "https://127.0.0.1"

private def connect(port, resource = "/", **options) : WebTransport::Session
  WebTransport.connect("#{URL}:#{port}#{resource}", Fixtures.client_context, **options, config: config)
end

private def refusal(port, resource = "/", **options) : WebTransport::SessionRefused
  expect_raises(WebTransport::SessionRefused) { connect(port, resource, **options) }
end

private def error_of(&) : Exception
  yield
  RuntimeError.new("It worked")
rescue error
  error
end

describe WebTransport::Server do
  it "gives the handler the request" do
    requests = Channel(WebTransport::Request).new(1)
    handler = handler do |request|
      requests.send(request)
      request.accept.close
    end
    with_server(handler) do |port|
      headers = HTTP::Headers{"X-Token" => "secret"}
      session = connect(port, "/chat/1?room=a%20b&x=1", headers: headers, origin: "http://127.0.0.1:8080", protocols: {"b", "a"})
      request = receive(requests)
      request.resource.should eq "/chat/1?room=a%20b&x=1"
      request.path.should eq "/chat/1"
      request.query_params["room"].should eq "a b"
      request.authority.should eq "127.0.0.1:#{port}"
      request.headers["X-Token"].should eq "secret"
      request.origin.should eq "http://127.0.0.1:8080"
      request.protocols.should eq ["b", "a"]
      request.remote_address.address.should eq "127.0.0.1"
      request.answered?.should be_true
      headers.should eq HTTP::Headers{"X-Token" => "secret"}
      session.close
    end
  end

  {
    "//evil/admin"          => {"//evil/admin", nil},
    "//h:99999999999/x?a=1" => {"//h:99999999999/x", "1"},
    "//["                   => {"//[", nil},
    "/x:y?a=b?c"            => {"/x:y", "b?c"},
    "/?"                    => {"/", nil},
    "///x//y"               => {"///x//y", nil},
  }.each do |resource, (path, param)|
    it "does not take the path for a URL: #{resource}" do
      requests = Channel(WebTransport::Request).new(1)
      handler = handler do |request|
        requests.send(request)
        request.accept.wait_closed
      end
      with_server(handler) do |port|
        Raw::Client.open(port) do |client|
          client.connect(path: resource)
          request = receive(requests)
          {request.resource, request.path, request.query_params["a"]?}.should eq({resource, path, param})
        end
      end
    end
  end

  it "ends the session when the handler returns" do
    sessions = Channel(WebTransport::Session).new(1)
    handler = handler do |request|
      session = request.accept
      session.open_stream << "unfinished"
      sessions.send(session)
    end
    with_server(handler) do |port|
      session = connect(port)
      session.wait_closed(LIMIT).clean?.should be_true
      info = receive(sessions).wait_closed(LIMIT)
      {info.local?, info.error}.should eq({true, nil})
    end
  end

  it "refuses sessions with the status and headers of the handler" do
    with_server(handler(&.reject(:unauthorized, HTTP::Headers{"X-Reason" => "password"}))) do |port, server|
      error = refusal(port)
      error.status.should eq HTTP::Status::UNAUTHORIZED
      error.headers["X-Reason"].should eq "password"
      server.sessions.should be_empty
    end
    expect_no_fibers
  end

  it "refuses with status 403 by default" do
    with_server(handler(&.reject)) { |port| refusal(port).status.should eq HTTP::Status::FORBIDDEN }
  end

  it "refuses sessions that the handler does not answer" do
    with_server(handler { }) { |port| refusal(port).status.should eq HTTP::Status::METHOD_NOT_ALLOWED }
  end

  it "refuses to answer twice, or to reject with a success" do
    errors = Channel(Exception).new(3)
    handler = handler do |request|
      errors.send(error_of { request.reject(:ok) })
      session = request.accept
      errors.send(error_of { request.accept })
      errors.send(error_of { request.reject })
      session.wait_closed
    end
    with_server(handler) do |port|
      session = connect(port)
      receive(errors).should be_a ArgumentError
      2.times { receive(errors).should be_a HTTP3::Error }
      session.closed?.should be_false
      session.close
    end
  end

  it "survives handlers that raise" do
    handler = handler do |request|
      case request.path
      when "/before" then raise "before"
      when "/after"
        # The client knows that it was accepted when it opens a stream.
        request.accept.accept_stream
        raise "after"
      else request.accept.wait_closed
      end
    end
    with_server(handler) do |port, server|
      client = new_client(port)
      good = client.connect
      Log.capture("web-transport") do |logs|
        expect_raises(WebTransport::SessionRefused) { client.connect("/before") }.status.should eq HTTP::Status::INTERNAL_SERVER_ERROR
        logs.check(:error, /Unhandled/)
        broken = client.connect("/after")
        broken.open_stream
        broken.wait_closed(LIMIT).error.should(be_a(QUIC::StreamReset)).code.should eq HTTP3::ErrorCode::InternalError.value
        logs.next(:error, /Unhandled/)
      end
      good.closed?.should be_false
      server.sessions.size.should eq 1
      client.close
    end
    expect_no_fibers
  end

  it "breaks sessions and streams even if the error cannot be logged" do
    handler = handler do |request|
      raise Unspeakable.new if request.path == "/before"
      session = request.accept
      if request.path == "/session"
        # When the client knows the session.
        session.accept_stream.try(&.gets_to_end)
        raise Unspeakable.new
      end
      session.handle_streams(error_code: 5_u32) { |_| raise Unspeakable.new }
    end
    with_server(handler) do |port, _|
      client = new_client(port)
      Log.builder.bind("web-transport", :error, Log::IOBackend.new(IO::Memory.new, dispatcher: :sync))
      # The fibers say on standard error what has happened to them.
      expect_raises(WebTransport::SessionRefused) { client.connect("/before") }
      session = client.connect("/session")
      session.open_stream(&.<<("x"))
      session.wait_closed(LIMIT).error.should(be_a(QUIC::StreamReset)).code.should eq HTTP3::ErrorCode::InternalError.value
      session = client.connect
      expect_raises(WebTransport::StreamReset) { exchange(session, "x") }.code.should eq 5
      client.close
    ensure
      Log.setup(:none)
    end
  end

  it "allows a limited number of sessions per connection" do
    with_server(idle_handler, config(&.max_sessions=(2))) do |port, server|
      Raw::Client.open(port) do |client|
        first = client.connect
        client.connect
        third = client.open(BIDI, Raw.connect)
        Raw.reset_code(third).should eq HTTP3::ErrorCode::RequestRejected.value
        # Others have their own limit.
        connect(port).close
        # And there is room when one ends.
        first.close_write
        eventually { server.sessions.size == 1 }
        client.connect
      end
    end
  end

  it "refuses clients without support for WebTransport or datagrams" do
    with_server(idle_handler) do |port|
      {0x2b603742, 0x33}.each do |missing|
        Raw::Client.open(port, settings: Raw::SETTINGS.reject(missing)) do |client|
          Raw.reset_code(client.open(BIDI, Raw.connect)).should eq HTTP3::ErrorCode::MessageError.value
        end
      end
      # Drafts 7 to 9.
      Raw::Client.open(port, settings: {0x33 => 1, 0xc671706a => 1}, &.connect)
    end
  end

  it "offers all drafts that it can speak" do
    with_server(idle_handler, config(&.max_sessions=(3))) do |port|
      Raw::Client.open(port) do |client|
        while stream = client.session.accept_stream(LIMIT)
          break if HTTP3::Varint.read(stream) == 0
        end
        stream = stream.should_not be_nil
        HTTP3::Varint.read(stream).should eq 4
        payload = Bytes.new(HTTP3::Varint.read(stream))
        stream.read_fully(payload)
        io = IO::Memory.new(payload)
        settings = {} of UInt64 => UInt64
        while id = HTTP3::Varint.read?(io)
          settings[id] = HTTP3::Varint.read(io)
        end
        settings.select({0x08_u64, 0x33_u64, 0x2b603742_u64, 0xc671706a_u64}).should eq({0x08 => 1, 0x33 => 1, 0x2b603742 => 1, 0xc671706a => 3})
        newer = settings.select({0x20b8933b_u64, 0x2c7cf000_u64, 0x2b61_u64, 0x2b64_u64, 0x2b65_u64})
        if Ngtcp2.reset_stream_at?
          newer.should eq({0x20b8933b => 1, 0x2c7cf000 => 1, 0x2b61 => 16_777_216, 0x2b64 => 128, 0x2b65 => 128})
        else
          newer.should be_empty
        end
        # Those of drafts in between.
        settings.has_key?(0x14e9cd29_u64).should be_false
      end
    end
  end

  it "confirms draft 2 to those who ask" do
    with_server(idle_handler) do |port|
      Raw::Client.open(port) do |client|
        {"sec-webtransport-http3-draft02" => "draft02", "x-other" => nil}.each do |header, answer|
          connect = client.open(BIDI, Raw.connect({header, "1"}))
          Raw.read_headers(connect)["sec-webtransport-http3-draft"]?.should eq answer
        end
      end
    end
  end

  it "refuses pages of other hosts by default" do
    with_server(idle_handler) do |port|
      connect(port).close
      connect(port, origin: "http://127.0.0.1:1234").close
      refusal(port, origin: "https://evil.example").status.should eq HTTP::Status::FORBIDDEN
      refusal(port, origin: "null").status.should eq HTTP::Status::FORBIDDEN
      Raw::Client.open(port) do |client|
        connect = client.open(BIDI, Raw.connect({"origin", "https://localhost"}, {"origin", "https://localhost"}))
        Raw.read_headers(connect)[":status"].should eq "403"
      end
    end
  end

  it "allows the pages that it is told to" do
    with_server(idle_handler, origins: WebTransport::OriginPolicy.new({"https://good.example"})) do |port|
      connect(port, origin: "https://good.example").close
      refusal(port, origin: "https://127.0.0.1").status.should eq HTTP::Status::FORBIDDEN
    end
    with_server(idle_handler, origins: WebTransport::OriginPolicy.any) do |port|
      connect(port, origin: "https://evil.example").close
    end
  end

  describe "application protocols" do
    it "are chosen by the server" do
      protocol = Channel(String?).new(1)
      handler = handler do |request|
        session = request.accept(protocol: request.protocols.find(&.ends_with?("2\"")))
        protocol.send(session.protocol)
        session.wait_closed
      end
      with_server(handler) do |port|
        session = connect(port, protocols: {"chat 1", %(chat \\ "2")})
        session.protocol.should eq %(chat \\ "2")
        receive(protocol).should eq %(chat \\ "2")
        session.close
        connect(port, protocols: {"chat 1"}).tap(&.protocol.should(be_nil)).close
      end
    end

    it "have to be offered" do
      errors = Channel(Exception).new(1)
      handler = handler do |request|
        errors.send(error_of { request.accept(protocol: "other") })
      end
      with_server(handler) do |port|
        refusal(port, protocols: {"mine"})
        receive(errors).should be_a ArgumentError
      end
    end
  end

  it "handles other requests too" do
    http = ->(context : HTTP::Server::Context) { context.response.print("Hello #{context.request.path}") }
    with_server(idle_handler, http: http) do |port|
      client = HTTP3::Client.new("127.0.0.1", port, Fixtures.client_context)
      client.get("/x").body.should eq "Hello /x"
      client.close
    end
    with_server(idle_handler) do |port|
      client = HTTP3::Client.new("127.0.0.1", port, Fixtures.client_context)
      client.get("/x").status.should eq HTTP::Status::NOT_FOUND
      client.close
    end
  end

  it "can be bound to several addresses, also of IPv6" do
    server = WebTransport::Server.new(Fixtures.server_context, config: config, &idle_handler)
    {"127.0.0.1", "::1"}.each { |host| server.bind(host, 0) }
    server.addresses.map(&.address).should eq ["127.0.0.1", "::1"]
    listening = in_fiber { server.listen }
    connect(server.addresses[0].port).close
    WebTransport.connect("https://[::1]:#{server.addresses[1].port}/", Fixtures.client_context, &.closed?.should(be_false))
    server.closed?.should be_false
    server.close
    server.closed?.should be_true
    receive(listening).should be_nil
  end

  describe "#close" do
    it "tells clients to end, and lets them" do
      with_server(idle_handler) do |port, server|
        session = connect(port)
        closing = in_fiber { server.close(LIMIT) }
        session.wait_draining(LIMIT).should be_true
        session.closed?.should be_false
        session.close(1_u32, "as you wish")
        receive(closing).should be_nil
      end
      expect_no_fibers
    end

    it "tells clients with a capsule, too" do
      with_server(idle_handler) do |port, server|
        Raw::Client.open(port) do |client|
          connect = client.connect
          closing = in_fiber { server.close(LIMIT) }
          Raw.read_capsule(connect).should eq({Raw::DRAIN_SESSION, Bytes.empty})
          connect.close_write
          receive(closing).should be_nil
        end
      end
    end

    it "closes sessions that do not end in time, and tells them why" do
      with_server(idle_handler) do |port, server|
        sessions = Array.new(3) { connect(port) }
        server.close(Time::Span::ZERO, code: 99_u32, reason: "maintenance")
        sessions.each do |session|
          info = session.wait_closed(LIMIT)
          {info.code, info.reason, info.error}.should eq({99_u32, "maintenance", nil})
        end
        server.sessions.should be_empty
        server.close
      end
    end

    # Runs the block with a client and the server, whose handler has got its request, but
    # waits for the gate.
    with_request = ->(use : WebTransport::Request ->, block : Channel(WebTransport::Session | Exception), WebTransport::Server, Channel(Nil) ->) do
      requests, gate = Channel(Nil).new(1), Channel(Nil).new
      handler = handler do |request|
        requests.send(nil)
        gate.receive?
        use.call(request)
      end
      with_server(handler) do |port, server|
        result = in_fiber { connect(port) }
        receive(requests)
        block.call(result, server, gate)
      ensure
        gate.close
      end
      expect_no_fibers
    end

    it "lets requests be accepted that are waiting, and tells them to end" do
      with_request.call(->(request : WebTransport::Request) { request.accept.wait_closed; nil }, ->(result : Channel(WebTransport::Session | Exception), server : WebTransport::Server, gate : Channel(Nil)) do
        closing = in_fiber { server.close(LIMIT) }
        eventually { server.closed? }
        gate.close
        session = receive(result).should be_a WebTransport::Session
        session.wait_draining(LIMIT).should be_true
        session.closed?.should be_false
        session.close
        receive(closing).should be_nil
      end)
    end

    it "closes sessions that were accepted meanwhile in time, with the code and reason" do
      with_request.call(->(request : WebTransport::Request) { request.accept.wait_closed; nil }, ->(result : Channel(WebTransport::Session | Exception), server : WebTransport::Server, gate : Channel(Nil)) do
        closing = in_fiber { server.close(1.second, code: 99_u32, reason: "maintenance") }
        eventually { server.closed? }
        gate.close
        session = receive(result).should be_a WebTransport::Session
        info = session.wait_closed(LIMIT)
        {info.code, info.reason, info.error}.should eq({99_u32, "maintenance", nil})
        receive(closing).should be_nil
      end)
    end

    it "waits for requests that are rejected" do
      with_request.call(->(request : WebTransport::Request) { request.reject(:conflict) }, ->(result : Channel(WebTransport::Session | Exception), server : WebTransport::Server, gate : Channel(Nil)) do
        closing = in_fiber { server.close(LIMIT) }
        eventually { server.closed? }
        gate.close
        receive(result).should(be_a(WebTransport::SessionRefused)).status.should eq HTTP::Status::CONFLICT
        receive(closing).should be_nil
      end)
    end

    it "rejects requests that are not answered in time" do
      errors = Channel(Exception).new(1)
      with_request.call(->(request : WebTransport::Request) { errors.send(error_of { request.accept }) }, ->(result : Channel(WebTransport::Session | Exception), server : WebTransport::Server, gate : Channel(Nil)) do
        closing = in_fiber { server.close(Time::Span::ZERO) }
        receive(result).should(be_a(WebTransport::SessionRefused)).status.should eq HTTP::Status::SERVICE_UNAVAILABLE
        gate.close
        receive(errors).should be_a HTTP3::Error
        receive(closing).should be_nil
      end)
    end

    it "does not wait forever for handlers that do not return" do
      gate = Channel(Nil).new
      with_server(handler { |request| request.accept; gate.receive? }, config(&.close_timeout=(100.milliseconds))) do |port, server|
        session = connect(port)
        server.close(Time::Span::ZERO, code: 4_u32)
        session.wait_closed(LIMIT).code.should eq 4
        gate.close
      end
      expect_no_fibers
    end
  end

  it "rejects configurations that contradict themselves" do
    config = config(&.max_sessions=(128))
    expect_raises(ArgumentError, "max_sessions") { WebTransport::Server.new(Fixtures.server_context, config: config, &idle_handler) }
  end
end

describe WebTransport::Extension do
  it "adds sessions to an existing server" do
    sessions = WebTransport::Extension.new(config: config, &echo_handler)
    server = HTTP3::Server.new(Fixtures.server_context, config: sessions.config.http3, extensions: {sessions}, &.response.print("Hello"))
    port = server.bind("127.0.0.1", 0).port
    spawn { server.listen }
    session = connect(port)
    session.open_stream do |stream|
      stream << "x"
      stream.close_write
      stream.gets_to_end.should eq "x"
    end
    sessions.sessions.size.should eq 1
    sessions.close(Time::Span::ZERO, code: 3_u32)
    session.wait_closed(LIMIT).code.should eq 3
    refusal(port).status.should be_nil
    http = HTTP3::Client.new("127.0.0.1", port, Fixtures.client_context)
    http.get("/").body.should eq "Hello"
    http.close
    server.close
  end

  it "does not wait for requests whose client is gone" do
    requests, gate = Channel(Nil).new(1), Channel(Nil).new
    sessions = WebTransport::Extension.new(config: config) do |_|
      requests.send(nil)
      gate.receive?
    end
    server = HTTP3::Server.new(Fixtures.server_context, config: sessions.config.http3, extensions: {sessions}, &.response.print("Hello"))
    port = server.bind("127.0.0.1", 0).port
    spawn { server.listen }
    client = new_client(port)
    connecting = in_fiber { client.connect }
    receive(requests)
    start = Time.instant
    closing = in_fiber { sessions.close(LIMIT) }
    client.close
    receive(connecting).should be_a WebTransport::SessionClosed
    receive(closing).should be_nil
    (Time.instant - start).should be < LIMIT / 2
    gate.close
    server.close
  end
end
