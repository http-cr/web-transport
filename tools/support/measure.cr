require "../../spec/support/fixtures"
require "../../spec/support/native_heap"

module Tools
  # Lets connections use *count* threads.
  def self.use_threads(count : Int32) : Nil
    Fiber::ExecutionContext.default.as(Fiber::ExecutionContext::Parallel).resize(count) if count > 1
  end

  # The CPU time this process has used.
  def self.cpu_time : Time::Span
    times = Process.times
    (times.utime + times.stime).seconds
  end

  # The memory in use on the C heap and on the garbage collected heap.
  def self.memory : {Int64, Int64}
    4.times { GC.collect }
    stats = GC.stats
    {NativeHeap.used, (stats.heap_size - stats.free_bytes).to_i64}
  end

  # The resident memory of this process.
  def self.resident : Int64
    `ps -o rss= -p #{Process.pid}`.strip.to_i64 * 1024
  end

  # How many sockets are open. These are the only file descriptors of this shard;
  # others belong to the runtime and the system, which open some when they need them.
  def self.sockets : Int32
    Dir.children("/dev/fd").count do |name|
      LibC.fstat(name.to_i, out stat) == 0 && stat.st_mode & LibC::S_IFMT == LibC::S_IFSOCK
    end
  end

  # The fibers of sessions, connections, clients and servers.
  def self.fibers : Int32
    count = 0
    Fiber.each { |fiber| count += 1 if fiber.name.try(&.starts_with?(/QUIC::|HTTP3|WebTransport|Service/)) }
    count
  end

  # Waits until the block is true, or fails.
  def self.wait_until(what : String, limit = 30.seconds, & : -> Bool) : Nil
    deadline = Time.instant + limit
    until yield
      abort "FAILED: #{what}" if Time.instant > deadline
      sleep 10.milliseconds
    end
  end
end
