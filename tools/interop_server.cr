#!/usr/bin/env crystal

# External WebTransport Interop Server (draft-ietf-webtrans-http3 / RFC 9297)
#
# Starts a `WebTransport::Server` using provided or ephemeral self-signed TLS
# certificates and exercises:
#   - Extended CONNECT handshake (`:protocol = webtransport`)
#   - Bidirectional stream echo (raw bytes)
#   - Unidirectional stream receive (raw bytes)
#   - HTTP/3 Datagram echo (RFC 9297)
#
# Environment variables:
#   WT_INTEROP_HOST       Bind address (default: 127.0.0.1)
#   WT_INTEROP_PORT       UDP port, 0 for ephemeral (default: 4433)
#   WT_INTEROP_CERT       Path to TLS certificate PEM (optional; generated if omitted)
#   WT_INTEROP_KEY        Path to TLS private key PEM (optional; generated if omitted)
#   WT_INTEROP_READY_FILE Optional file path where the bound port is written once listening

require "file_utils"
require "log"
require "../src/web-transport"

log_level = Log::Severity.parse(ENV.fetch("LOG_LEVEL", "WARN").upcase)
Log.setup(log_level)

host = ENV.fetch("WT_INTEROP_HOST", "127.0.0.1")
port = ENV.fetch("WT_INTEROP_PORT", "4433").to_i
cert_path = ENV["WT_INTEROP_CERT"]?
key_path = ENV["WT_INTEROP_KEY"]?
ready_file = ENV["WT_INTEROP_READY_FILE"]?

ephemeral_dir : String? = nil

if cert_path.nil? || key_path.nil? || !File.exists?(cert_path) || !File.exists?(key_path)
  gen_dir = "/tmp/wt_interop_certs_#{Process.pid}"
  Dir.mkdir_p(gen_dir)
  ephemeral_dir = gen_dir
  cert_path = File.join(gen_dir, "server.crt")
  key_path = File.join(gen_dir, "server.key")

  status = Process.run("openssl", [
    "req", "-x509", "-newkey", "rsa:2048",
    "-keyout", key_path, "-out", cert_path,
    "-days", "1", "-nodes", "-subj", "/CN=localhost",
  ])
  unless status.success?
    STDERR.puts "Failed to generate ephemeral TLS certificate via openssl"
    exit 1
  end
end

ssl_ctx = OpenSSL::SSL::Context::Server.new
ssl_ctx.certificate_chain = cert_path
ssl_ctx.private_key = key_path

server = WebTransport::Server.new(host, port, ssl_ctx) do |session|
  session.accept

  # Echo bidirectional streams (raw bytes)
  session.incoming_bidirectional_streams.on_stream do |stream|
    buf = Bytes.new(4096)
    loop do
      n = stream.read(buf)
      break if n == 0
      stream.write(buf[0, n])
    end
    stream.finish
  rescue ex
    Log.debug(exception: ex) { "Bidi stream echo ended on session #{session.id}" }
  end

  # Receive unidirectional streams (drain to EOF)
  session.incoming_unidirectional_streams.on_stream do |stream|
    data = stream.gets_to_end
    Log.info { "Received uni stream on session #{session.id}: #{data.bytesize} bytes" }
  rescue ex
    Log.debug(exception: ex) { "Uni stream receive ended on session #{session.id}" }
  end

  # Echo HTTP/3 datagrams
  session.datagrams.on_datagram do |dgram|
    session.datagrams.write(dgram)
  rescue ex
    Log.debug(exception: ex) { "Datagram echo ended on session #{session.id}" }
  end
end

cleanup = -> do
  server.stop
  if dir = ephemeral_dir
    FileUtils.rm_rf(dir)
  end
end

Signal::INT.trap do
  cleanup.call
  exit 0
end

Signal::TERM.trap do
  cleanup.call
  exit 0
end

spawn do
  50.times do
    Fiber.yield
    if server.started?
      bound_port = server.bound_address.port
      if path = ready_file
        File.write(path, bound_port.to_s)
      end
      STDOUT.puts "READY #{host}:#{bound_port}"
      STDOUT.flush
      break
    end
    sleep 10.milliseconds
  end
end

begin
  server.listen
ensure
  cleanup.call
end
