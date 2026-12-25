# Opens, uses and ends thousands of sessions in all kinds of ways, and fails if data is
# damaged, or memory, fibers or sockets are not returned:
#
#     soak [CONNECTIONS [THREADS [CONCURRENCY]]]
#
# With more than one thread this also looks for races.
require "wait_group"
require "./support/service"
require "./support/measure"

connections = (ARGV[0]? || 2000).to_i
threads = (ARGV[1]? || 4).to_i
concurrency = (ARGV[2]? || 50).to_i
unless connections >= 1000 && threads > 0 && concurrency > 0
  abort "usage: soak [CONNECTIONS [THREADS [CONCURRENCY]]]"
end

class Soak
  LARGE = 100_000_000_i64
  LIMIT = 1.minute
  KINDS = 8

  # How often each kind of use was completed.
  getter counts = Array(Int32).new(KINDS, 0)
  getter sessions = Atomic(Int32).new(0)
  @counts_mutex = Sync::Mutex.new
  @port : Int32

  def initialize
    @server = WebTransport::Server.new(Fixtures.server_context) { |request| Service.call(request) }
    @port = @server.bind("127.0.0.1", 0).port
    # For peers that violate the protocol.
    @quic = QUIC::Client.new(alpn: {HTTP3::ALPN}, tls: Fixtures.client_context)
    spawn { @server.listen }
  end

  private def client : WebTransport::Client
    config = WebTransport::Config.new
    config.connect_timeout = config.close_timeout = LIMIT
    WebTransport::Client.new("https://127.0.0.1:#{@port}", Fixtures.client_context, config: config)
  end

  # Clients that can connect any number of times.
  def clients(count : Int32) : Channel(WebTransport::Client)
    Channel(WebTransport::Client).new(count).tap { |clients| count.times { clients.send(client) } }
  end

  private def check(what, passed) : Nil
    raise "Wrong result: #{what}" unless passed
  end

  private def session(client, resource, & : WebTransport::Session ->) : Nil
    client.connect(resource) { |session| yield session }
    @sessions.add(1)
  end

  private def echo(session, data : String) : Nil
    session.open_stream do |stream|
      stream.read_timeout = stream.write_timeout = LIMIT
      stream << data
      stream.close_write
      check "echo", stream.gets_to_end == data
    end
  end

  # Uses a connection in a way that depends on *kind*.
  private def use(client, kind) : Nil
    case kind
    when 0 then 3.times { |index| session(client, "/echo") { |session| echo(session, "#{index}" * 10_000) } }
    when 1 then parallel(client)
    when 2
      session(client, "/greet") do |session|
        Service::GREETINGS.times do
          check "greeting", session.accept_stream(:unidirectional, timeout: LIMIT).try(&.gets_to_end.starts_with?("uni"))
          check "greeting", session.accept_stream(timeout: LIMIT).try(&.gets_to_end.starts_with?("bidi"))
        end
      end
    when 3 then session(client, "/bytes?size=10000000", &.accept_stream(:unidirectional, timeout: LIMIT).try(&.read_byte))
    when 4
      session(client, "/close?code=3&reason=x") do |session|
        session.open_stream
        check "close", session.wait_closed(LIMIT).code == 3
      end
    when 5 then give_up_streams(client)
    when 6 then abuse
    when 7 then close_early(client)
    end
    @counts_mutex.synchronize { @counts[kind] += 1 }
  end

  # Several sessions, with several streams and datagrams each.
  private def parallel(client) : Nil
    failures = Atomic(Int32).new(0)
    WaitGroup.wait do |group|
      5.times do |index|
        group.spawn do
          session(client, "/echo") do |session|
            WaitGroup.wait do |streams|
              5.times do |number|
                streams.spawn do
                  echo(session, "#{index} #{number}" * 1000)
                  session.send_datagram("x".to_slice)
                rescue
                  failures.add(1)
                end
              end
            end
          end
        rescue
          failures.add(1)
        end
      end
    end
    check "parallel sessions", failures.get == 0
  end

  private def give_up_streams(client) : Nil
    session(client, "/echo") do |session|
      30.times do |index|
        stream = session.open_stream(index.even? ? WebTransport::StreamKind::Bidirectional : WebTransport::StreamKind::Unidirectional, timeout: LIMIT)
        stream << "x" * 1000
        stream.reset(index.to_u32) if index % 3 == 0
        stream.stop_sending(index.to_u32) if index % 4 == 0 && stream.readable?
        # The others are left for the end of the session.
        stream.close if index % 5 == 0
      end
    end
  end

  # Closes the client while others are at work.
  private def close_early(client) : Nil
    session = client.connect("/echo")
    @sessions.add(1)
    WaitGroup.wait do |group|
      5.times do
        group.spawn do
          loop { echo(session, "x" * 100_000) }
        rescue WebTransport::SessionClosed
        end
      end
      group.spawn { check "no stream", session.accept_stream.nil? }
      group.spawn { check "no datagram", session.receive_datagram.nil? }
      Fiber.yield
      client.close
    end
  end

  # Streams for sessions that do not exist, sessions that end without a word, and
  # disappearing.
  private def abuse : Nil
    session = @quic.connect("127.0.0.1", @port)
    control = session.open_stream(:unidirectional)
    control.write(Bytes[0, 4, 9, 8, 1, 0x33, 1, 0xab, 0x60, 0x37, 0x42, 1])
    20.times do |index|
      stream = session.open_stream(timeout: LIMIT)
      stream.write(Bytes[0x40, 0x41, 0x41, 0x90])
      stream.reset(0x10c) if index.even?
      stream.close if index % 4 == 0
    rescue QUIC::StopSending
    end
    request = session.open_stream(timeout: LIMIT)
    request.write(CONNECT)
    request.read_timeout = LIMIT
    request.read_byte
    @sessions.add(1)
  ensure
    session.try(&.close)
  end

  # A request for a session at `/echo`, from an encoder that is never used again.
  CONNECT = begin
    fields = IO::Memory.new
    fields.write(Bytes[0, 0])
    { {":method", "CONNECT"}, {":scheme", "https"}, {":authority", "localhost"}, {":path", "/echo"}, {":protocol", "webtransport"} }.each do |name, value|
      # Lengths of 7 or more do not fit into the first byte.
      fields.write_byte(0x20_u8 | Math.min(name.bytesize, 7))
      fields.write_byte((name.bytesize - 7).to_u8) if name.bytesize >= 7
      fields << name
      fields.write_byte(value.bytesize.to_u8)
      fields << value
    end
    Bytes[1, 0x40, fields.size.to_u8] + fields.to_slice
  end

  # Makes *count* connections, *concurrency* at a time.
  def run(count : Int32, concurrency : Int32, clients : Channel(WebTransport::Client)) : Nil
    used = Atomic(Int32).new(0)
    errors = Channel(Exception).new(concurrency)
    WaitGroup.wait do |group|
      concurrency.times do
        group.spawn do
          while (index = used.add(1)) < count
            client = clients.receive
            use(client, index % KINDS)
            client.close
            clients.send(client)
          end
        rescue error
          errors.send(error)
        end
      end
    end
    select
    when error = errors.receive
      raise error
    else
    end
    settle
  end

  # Moves a lot of data in both directions, while others are never read, and returns how
  # much the resident memory grew meanwhile.
  def large : Int64
    before = most = Tools.resident
    finished = Channel(Nil).new
    client = self.client
    spawn do
      until finished.closed?
        most = Math.max(most, Tools.resident)
        sleep 20.milliseconds
      end
    end
    client.connect("/digest") do |session|
      session.open_stream do |stream|
        Service.content(LARGE) { |slice| stream.write(slice) }
        stream.close_write
        check "large upload", stream.gets_to_end == Service.digest(LARGE)
      end
    end
    client.connect("/bytes?size=#{LARGE}") do |session|
      check "large download", session.accept_stream(:unidirectional, timeout: LIMIT).try { |stream| Service.digest(stream) } == Service.digest(LARGE)
    end
    # In the same connection, which they must not hold up.
    10.times { client.connect("/bytes?size=#{LARGE}") }
    client.connect("/digest") do |session|
      session.open_stream do |stream|
        stream.read_timeout = stream.write_timeout = LIMIT
        Service.content(LARGE) { |slice| stream.write(slice) }
        stream.close_write
        check "large upload beside unread streams", stream.gets_to_end == Service.digest(LARGE)
      end
    end
    finished.close
    client.close
    settle
    most - before
  end

  # Waits until nothing is left of the connections.
  private def settle : Nil
    Tools.wait_until("sessions of the server end") { @server.sessions.empty? }
    Tools.wait_until("fibers end") { Tools.fibers == 1 }
  end

  def close : Nil
    @server.close
  end
end

Log.setup(:error)
Tools.use_threads(threads)
soak = Soak.new
growth = soak.large
puts "#{Soak::LARGE // 1_000_000} MB up and down: resident memory grew by #{growth // 1_000_000} MB"
abort "FAILED: large streams are held in memory" if growth > Soak::LARGE // 2

clients = soak.clients(concurrency)
# Fills caches, and lets the pools of fiber stacks grow.
soak.run(connections // 2, concurrency, clients)
native, collected = Tools.memory
resident, sockets = Tools.resident, Tools.sockets
sessions = soak.sessions.get
start = Time.instant
soak.run(connections, concurrency, clients)
elapsed = Time.instant - start
native_after, collected_after = Tools.memory
resident_after, sockets_after = Tools.resident, Tools.sockets
sessions = soak.sessions.get - sessions

native_growth = (native_after - native) // connections
collected_growth = (collected_after - collected) // connections
puts "#{connections} connections with #{sessions} sessions, #{concurrency} at a time in #{threads} threads, in #{elapsed.total_seconds.round(1)} s"
puts "uses of each kind: #{soak.counts.join(", ")}"
puts "growth per connection: #{native_growth} bytes of C heap, #{collected_growth} bytes of garbage collected heap"
puts "resident memory: #{resident // 1_000_000} MB before, #{resident_after // 1_000_000} MB after"
puts "sockets: #{sockets} before, #{sockets_after} after"

abort "FAILED: some uses never happened" if soak.counts.any?(&.zero?)
abort "FAILED: sockets are left open" if sockets_after > sockets
# A leaked connection is more than 50 KB of C heap and 50 KB of garbage collected
# heap. The latter also has pools of packet buffers, whose size varies.
abort "FAILED: memory grows" if native_growth > 1000 || collected_growth > 1000 + 5_000_000 // connections
soak.close
Tools.wait_until("all fibers end") { Tools.fibers == 0 }
puts "PASSED"
