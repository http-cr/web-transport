require "spec"
require "digest/sha256"
require "log/spec"
require "wait_group"
require "../src/web-transport"
require "./support/*"

# Failures that a spec provokes are not worth reading.
Log.setup(:none)

unless Ngtcp2.reset_stream_at?
  STDERR.puts "NOTE: ngtcp2 lacks RESET_STREAM_AT; skipping WebTransport draft 15-17 specs (run NGTCP2_BUNDLED=1 scripts/build-ngtcp2.sh in ngtcp2)."
end

# Specs also have to pass when everything runs in parallel.
if threads = ENV["SPEC_THREADS"]?.try(&.to_i)
  Fiber::ExecutionContext.default.as(Fiber::ExecutionContext::Parallel).resize(threads)
end

# An example that waits for something that never happens fails instead of hanging.
Spec.around_each do |example|
  finished = Channel(Nil).new
  spawn(name: "Watchdog") do
    select
    when finished.receive?
    when timeout(2.minutes)
      abort "\n#{example.example.file}:#{example.example.line} does not end: #{example.example.description}"
    end
  end
  example.run
ensure
  finished.try(&.close)
end
