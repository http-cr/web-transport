require "./web-transport/error"
require "./web-transport/security_policy"
require "./web-transport/close_info"
require "./web-transport/options"
require "./web-transport/stats"
require "./web-transport/streams/helpers"
require "./web-transport/streams/send_stream"
require "./web-transport/streams/receive_stream"
require "./web-transport/streams/bidirectional_stream"
require "./web-transport/streams/incoming_stream_reader"
require "./web-transport/datagram_duplex_stream"
require "./web-transport/session"
require "./web-transport/server_session"
require "./web-transport/client"
require "./web-transport/server"

# W3C-aligned WebTransport client and server over HTTP/3 (`draft-ietf-webtrans-http3`).
#
# `WebTransport` provides low-latency bidirectional streams, unidirectional streams,
# and unreliable QUIC datagrams multiplexed over a single HTTP/3 connection, with
# an API modeled after the W3C WebTransport specification and idiomatic Crystal `IO`
# and block conventions.
#
# ### Client example
#
# ```
# require "web-transport"
#
# WebTransport.new("https://localhost:4433/wt") do |client|
#   # Send an unreliable datagram
#   client.datagrams.write("ping")
#
#   # Open a bidirectional stream and exchange length-prefixed messages
#   client.create_bidirectional_stream do |stream|
#     stream.send("hello")
#     if reply = stream.receive
#       puts String.new(reply)
#     end
#   end
# end
# ```
#
# ### Server example
#
# ```
# require "web-transport"
#
# ssl = OpenSSL::SSL::Context::Server.new
# ssl.certificate_chain = "cert.pem"
# ssl.private_key = "key.pem"
#
# policy = WebTransport::SecurityPolicy.new(
#   allowed_origins: ["https://example.com"],
#   allowed_paths: ["/wt"],
# )
#
# server = WebTransport::Server.new("0.0.0.0", 4433, ssl, security_policy: policy) do |session|
#   session.accept
#   session.datagrams.on_datagram do |data|
#     session.datagrams.write(data)
#   end
# end
#
# server.listen
# ```
module WebTransport
  # Semantic version of the `web-transport` shard.
  VERSION = "1.0.0"
end
