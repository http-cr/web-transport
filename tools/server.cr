# A server for tests with other implementations; see tools/support/service.cr.
#
#     server HOST PORT CERTIFICATE KEY
#
# Prints READY when it can be used.
require "./support/service"

abort "usage: server HOST PORT CERTIFICATE KEY" unless ARGV.size == 4
host, port, certificate, key = ARGV
Log.setup(:warn)
STDOUT.sync = true

context = OpenSSL::SSL::Context::Server.new
context.certificate_chain = certificate
context.private_key = key
config = WebTransport::Config.new
config.http3.quic.max_connections = 1000
# So small that tests reach them.
config.session_window = 60_000
config.session_streams_bidi = config.session_streams_uni = 10
server = WebTransport::Server.new(context, config: config) { |request| Service.call(request) }
server.bind(host, port.to_i)
Process.on_terminate { server.close(Time::Span::ZERO) }
puts "READY"
server.listen
