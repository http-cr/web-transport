# How long anything in a spec may take. Only failing specs wait that long.
LIMIT = 20.seconds

BIDI = WebTransport::StreamKind::Bidirectional
UNI  = WebTransport::StreamKind::Unidirectional

# A configuration for the specs, changed by the block.
def config(& : WebTransport::Config ->) : WebTransport::Config
  config = config()
  yield config
  config
end

def config : WebTransport::Config
  config = WebTransport::Config.new
  config.connect_timeout = LIMIT
  config.close_timeout = LIMIT
  config.http3.header_timeout = LIMIT
  config
end

# One without draft 17.
def old_config : WebTransport::Config
  config(&.http3.quic.reliable_resets=(false))
end

# Runs the block with a server that calls *handler* for every request, and its port.
def with_server(handler : WebTransport::Request ->, config = config(), *, origins = WebTransport::OriginPolicy.same_host,
                context = Fixtures.server_context, http = nil, host = "127.0.0.1", &)
  server = WebTransport::Server.new(context, config: config, origins: origins, http: http, &handler)
  port = server.bind(host, 0).port
  listening = Channel(Nil).new
  spawn do
    server.listen
  rescue error : QUIC::Error
    # Some examples are over before it begins.
    raise error unless server.closed?
  ensure
    listening.close
  end
  begin
    yield port, server
  ensure
    server.close(Time::Span::ZERO)
    listening.receive?
  end
end

# A handler for `with_server` from a block.
def handler(&block : WebTransport::Request ->) : WebTransport::Request ->
  block
end

# Accepts everything, and does nothing until the end.
def idle_handler : WebTransport::Request ->
  handler(&.accept.wait_closed)
end

# Sends back streams, and datagrams.
def echo_handler : WebTransport::Request ->
  handler do |request|
    session = request.accept
    spawn do
      while datagram = session.receive_datagram
        session.send_datagram(datagram)
      end
    rescue WebTransport::SessionClosed
    end
    session.handle_streams { |stream| IO.copy(stream, stream) }
  end
end

def new_client(port, *, host = "127.0.0.1", config = config()) : WebTransport::Client
  WebTransport::Client.new("https://#{host}:#{port}", Fixtures.client_context, config: config)
end

# Runs the block with both sides of a session, the client's first.
def with_session(server_config = config(), client_config = config(), *, network : Network? = nil, &)
  sessions = Channel(WebTransport::Session).new(1)
  handler = handler do |request|
    session = request.accept
    sessions.send(session)
    session.wait_closed
  end
  with_server(handler, server_config) do |port|
    if network
      network.server_port = port
      port = network.port
    end
    WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: client_config) do |client|
      yield client, receive(sessions)
    end
  end
end

# The next stream that the peer opened.
def accept(session, kind = BIDI, file = __FILE__, line = __LINE__) : WebTransport::Stream
  session.accept_stream(kind, timeout: LIMIT) || fail("The session is closed", file, line)
end

# Sends *data* in a new stream, and returns the answer.
def exchange(session, data : String) : String
  session.open_stream do |stream|
    stream.read_timeout = LIMIT
    stream << data
    stream.close_write
    stream.gets_to_end
  end
end

# Opens a stream on one side, and returns both ends of it.
def stream_pair(from, to, kind = BIDI) : {WebTransport::Stream, WebTransport::Stream}
  near = from.open_stream(kind)
  far = accept(to, kind)
  {near, far}.each do |stream|
    stream.read_timeout = LIMIT
    stream.write_timeout = LIMIT
  end
  {near, far}
end

# Receives from *channel*, but not forever.
def receive(channel : Channel(T), file = __FILE__, line = __LINE__) : T forall T
  select
  when value = channel.receive
    value
  when timeout(LIMIT)
    fail "Nothing happened", file, line
  end
end

# Waits until *channel* is closed.
def wait(channel : Channel, file = __FILE__, line = __LINE__) : Nil
  select
  when channel.receive?
  when timeout(LIMIT)
    fail "Nothing happened", file, line
  end
end

# Runs the block in a fiber, and returns a channel with what it returns or raises.
def in_fiber(&block : -> T) forall T
  channel = Channel(T | Exception).new(1)
  spawn do
    channel.send(block.call)
  rescue error
    channel.send(error)
  end
  channel
end

# Waits for something that no event tells.
def eventually(limit = LIMIT, file = __FILE__, line = __LINE__, & : -> Bool) : Nil
  deadline = Time.instant + limit
  until yield
    fail("It did not happen", file, line) if Time.instant > deadline
    sleep 2.milliseconds
  end
end

# The names of the fibers that belong to sessions, connections, clients and servers.
def stack_fibers : Array(String)
  names = [] of String
  Fiber.each { |fiber| fiber.name.try { |name| names << name if name.starts_with?(/QUIC::|HTTP3|WebTransport/) } }
  names
end

# Waits until none of them is left.
def expect_no_fibers(file = __FILE__, line = __LINE__) : Nil
  deadline = Time.instant + LIMIT
  until (names = stack_fibers).empty?
    fail("Still running: #{names.tally}", file, line) if Time.instant > deadline
    sleep 2.milliseconds
  end
end

# Data that is different at every position.
def random_bytes(size : Int, seed = 1) : Bytes
  Random.new(seed).random_bytes(size)
end
