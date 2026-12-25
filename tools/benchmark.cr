# Measures sessions and streams per second, latency, throughput, and what idle sessions
# cost, over the loopback interface:
#
#     crystal build --release tools/benchmark.cr && ./benchmark [--smoke]
#
# Client and server share one thread, so each does about half of the work. With
# --smoke, everything is done once and briefly, to see that it works.
#
# Fails if something needs several times as much CPU time or memory as it should, even on
# a slow machine.
require "wait_group"
require "./support/service"
require "./support/measure"

module Benchmark
  SMOKE = !ARGV.delete("--smoke").nil?

  @@failures = [] of String

  # Ends the program with an error if something was too slow or large.
  def self.finish : Nil
    abort "FAILED: #{@@failures.join("; ")}" unless @@failures.empty?
  end

  # *limit* is the most that *value* may be.
  private def self.limit(name, value, limit) : Nil
    @@failures << "#{name}: #{value.round(1)} instead of at most #{limit}" if value > limit
  end

  def self.report(name : String, value : String) : Nil
    puts "#{name.ljust(42)} #{value}"
  end

  # Runs the block three times, and returns the shortest time, and the CPU time in it.
  private def self.best(& : ->) : {Time::Span, Time::Span}
    results = Array.new(SMOKE ? 1 : 3) do
      cpu, start = Tools.cpu_time, Time.instant
      yield
      {Time.instant - start, Tools.cpu_time - cpu}
    end
    results.min_by(&.[0])
  end

  # *most* is how many microseconds of CPU time each may take.
  private def self.report_rate(name, count, most, &) : Nil
    elapsed, cpu = best { yield }
    report name, "#{(count / elapsed.total_seconds).round.to_i}/s, #{(cpu.total_microseconds / count).round.to_i} us of CPU time for both sides"
    limit(name, cpu.total_microseconds / count, most)
  end

  private def self.echo(session, data : Bytes) : Nil
    session.open_stream do |stream|
      stream.write(data)
      stream.close_write
      raise "Lost data" unless stream.getb_to_end == data
    end
  end

  def self.sessions(client) : Nil
    count = SMOKE ? 50 : 3000
    report_rate("sessions after each other", count, 4000) { count.times { client.connect("/echo", &.id) } }
  end

  # Opens *count* streams, *concurrency* at a time.
  def self.streams(client, concurrency, count = SMOKE ? 500 : 30_000) : Nil
    data = Bytes.new(100)
    client.connect("/echo") do |session|
      report_rate("streams, #{concurrency} at a time", count, 1000) do
        remaining = Atomic(Int32).new(count)
        WaitGroup.wait do |group|
          concurrency.times do
            group.spawn do
              while remaining.sub(1) > 0
                echo(session, data)
              end
            end
          end
        end
      end
    end
  end

  # Echoes after each other, some of which may be lost if the machine is busy.
  def self.datagrams(client) : Nil
    count = SMOKE ? 100 : 20_000
    client.connect("/echo") do |session|
      report_rate("datagrams there and back", count, 1000) do
        count.times do
          session.send_datagram(Bytes.new(100))
          session.receive_datagram(1.second)
        rescue IO::TimeoutError
        end
      end
    end
  end

  def self.latency(client, name) : Nil
    client.connect("/echo") do |session|
      data = Bytes.new(100)
      echo(session, data)
      times = Array.new(SMOKE ? 50 : 5000) { Time.measure { echo(session, data) } }
      times.sort!
      report "latency #{name}", "p50 #{times[times.size // 2].total_microseconds.round.to_i} us, p99 #{times[times.size * 99 // 100].total_microseconds.round.to_i} us"
    end
  end

  def self.throughput(client) : Nil
    total = SMOKE ? 20_000_000_i64 : 1_000_000_000_i64
    {"download", "upload"}.each do |direction|
      elapsed, cpu = best { direction == "download" ? download(client, total) : upload(client, total) }
      report direction, "#{(total / elapsed.total_seconds / 1_000_000).round.to_i} MB/s, #{(total / cpu.total_seconds / 1_000_000).round.to_i} MB per second of CPU time"
      limit("#{direction}, us of CPU time per MB", cpu.total_microseconds / (total / 1_000_000), 60_000)
    end
  end

  private def self.download(client, total) : Nil
    client.connect("/bytes?size=#{total}") do |session|
      stream = session.accept_stream(:unidirectional) || raise "No stream"
      raise "Lost data" unless size(stream) == total
    end
  end

  private def self.upload(client, total) : Nil
    client.connect("/size") do |session|
      session.open_stream do |stream|
        Service.content(total) { |slice| stream.write(slice) }
        stream.close_write
        raise "Lost data" unless stream.gets_to_end == total.to_s
      end
    end
  end

  # Reads *stream* to its end, without calculating anything.
  def self.size(stream) : Int64
    buffer = Bytes.new(65_536)
    size = 0_i64
    while (count = stream.read(buffer)) > 0
      size += count
    end
    size
  end

  # Both ends of idle sessions with a connection each, but not the TLS contexts of the
  # clients, which hold the certificates of all authorities that the system knows.
  def self.idle(port) : Nil
    Tools.wait_until("fibers end") { Tools.fibers == 1 }
    targets = SMOKE ? {1, 10} : {1, 100, 400}
    unconnected = Array.new(targets.last + 1) { Benchmark.client(port) }
    resident = Tools.resident
    native, collected = Tools.memory
    clients = [] of WebTransport::Client
    targets.each do |target|
      (target - clients.size).times { clients << unconnected.pop.tap(&.connect("/echo")) }
      sleep 1.second
      cpu = Tools.cpu_time
      seconds = SMOKE ? 1 : 5
      sleep seconds.seconds
      report "CPU time beside #{target} idle", "#{((Tools.cpu_time - cpu).total_seconds / seconds * 100).round(2)}%"
    end
    native_after, collected_after = Tools.memory
    fibers = Tools.fibers // clients.size
    report "fibers per idle session, both sides", fibers.to_s
    limit("fibers per idle session", fibers, 24)
    native_growth, collected_growth = {native_after - native, collected_after - collected}.map(&.// clients.size)
    limit("bytes per idle session", native_growth + collected_growth, 1_000_000)
    report "memory per idle session, both sides",
      "#{native_growth // 1000} KB of C heap, #{collected_growth // 1000} KB of garbage collected heap, " \
      "#{(Tools.resident - resident) // clients.size // 1000} KB resident"
    latency(unconnected.first, "beside #{targets.last} idle")
    unconnected.first.close
    clients.each(&.close)
  end

  def self.client(port) : WebTransport::Client
    WebTransport::Client.new("https://127.0.0.1:#{port}", Fixtures.client_context)
  end
end

Log.setup(:error)
server = WebTransport::Server.new(Fixtures.server_context) do |request|
  next Service.call(request) unless request.path == "/size"
  # Like `/digest`, but does not measure SHA-256.
  request.accept.accept_stream.try do |stream|
    stream << Benchmark.size(stream)
    stream.close_write
  end
  request.session.try(&.wait_closed)
end
port = server.bind("127.0.0.1", 0).port
spawn { server.listen }

puts "Crystal #{Crystal::VERSION}, ngtcp2 #{Ngtcp2.library_version}"
client = Benchmark.client(port)
Benchmark.sessions(client)
Benchmark.streams(client, 1)
Benchmark.streams(client, 50)
Benchmark.datagrams(client)
Benchmark.latency(client, "of an echo in a new stream")
Benchmark.throughput(client)
client.close
Benchmark.idle(port)
server.close
Benchmark.finish
