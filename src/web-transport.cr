require "http3"
require "quic"
require "string_scanner"
require "sync/mutex"
require "uri"
require "wait_group"

# WebTransport over HTTP/3 for Crystal: sessions between a browser, or any other
# client, and a server, with any number of streams and unreliable datagrams.
#
# ```
# server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
#   session = request.accept
#   while stream = session.accept_stream
#     spawn do
#       IO.copy(stream, stream)
#     ensure
#       stream.close
#     end
#   end
# end
# server.bind("localhost", 443)
# server.listen
# ```
#
# ```
# WebTransport.connect("https://localhost:4433/") do |session|
#   session.open_stream do |stream|
#     stream << "Hello"
#     stream.close_write
#     stream.gets_to_end # => "Hello"
#   end
# end
# ```
#
# Both sides have the same `Session`. All methods of all classes can be called from
# any fiber, also in parallel, unless they say otherwise.
module WebTransport
  VERSION = {{ read_file("#{__DIR__}/../shard.yml").lines.find(&.starts_with?("version:")).split(":")[1].strip }}

  Log = ::Log.for("web-transport")

  # Which direction the data of a `Stream` flows.
  alias StreamKind = QUIC::StreamKind

  # How a `Stream` shares the connection with others.
  alias Priority = QUIC::Priority
end

require "./web-transport/errors/*"
require "./web-transport/error_code"
require "./web-transport/protocol_list"
require "./web-transport/config"
require "./web-transport/origin_policy"
require "./web-transport/certificate_hashes"
require "./web-transport/stats"
require "./web-transport/close_info"
require "./web-transport/stream"
require "./web-transport/datagram_queue"
require "./web-transport/session"
require "./web-transport/request"
require "./web-transport/extension"
require "./web-transport/server"
require "./web-transport/client"
