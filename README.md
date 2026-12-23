# web-transport

Complete WebTransport over HTTP/3 (`draft-ietf-webtrans-http3` + RFC 9297 + RFC 9220) client and server shard for Crystal, aligned with the [W3C WebTransport API](https://www.w3.org/TR/webtransport/) and idiomatic Crystal `IO` / block patterns.

## Installation

Add this to your application's `shard.yml`:

```yaml
dependencies:
  web-transport:
    github: http-cr/web-transport
```

## Features

- **W3C-aligned Client API**: `WebTransport.new(url, ...)`, `datagrams` (`DatagramDuplexStream` with `max_datagram_size`, `write`, `read`, `on_datagram`), `create_bidirectional_stream` (`BidirectionalStream` with `.readable` / `.writable` + Crystal `IO`), `create_unidirectional_stream` (`SendStream`), `incoming_bidirectional_streams`, `incoming_unidirectional_streams`, `CloseInfo`, `Options`, `allow_pooling?` / `open_session`, `stats`, `wait_closed`.
- **Symmetric Server API**: `WebTransport::Server` + `WebTransport::ServerSession < WebTransport::Session` sharing the exact same stream/datagram/capsule interface plus explicit `accept` / `reject` and `SecurityPolicy` (Origin allowlist, wildcard subdomains, path allowlist, custom validators).
- **Full Wire Compliance**: `draft-ietf-webtrans-http3` §4.3 GREASE-skipping error code bijection (`WebTransport::ErrorCode`), `DRAIN_WEBTRANSPORT_SESSION` (`0x78ae`), and `CLOSE_WEBTRANSPORT_SESSION` (`0x2843`) capsules.

## Usage

### Client

```crystal
require "web-transport"

WebTransport.new("https://example.com:4433/chat", origin: "https://app.example.com") do |client|
  # Unreliable datagrams
  client.datagrams.write("ping")
  reply = client.datagrams.read(timeout: 2.seconds)

  # Bidirectional stream (W3C .readable/.writable or direct Crystal IO)
  client.create_bidirectional_stream do |stream|
    stream.writable.send("hello")
    stream.writable.finish
    if msg = stream.readable.receive
      puts String.new(msg)
    end
  end

  # Unidirectional stream
  client.create_unidirectional_stream do |uni|
    uni.send("fire-and-forget")
  end

  client.close(close_code: 0_u32, reason: "done")
end
```

### Server

```crystal
require "web-transport"

ssl_ctx = OpenSSL::SSL::Context::Server.new
ssl_ctx.certificate_chain = "server.crt"
ssl_ctx.private_key = "server.key"

policy = WebTransport::SecurityPolicy.new(
  allowed_origins: ["https://app.example.com", "https://*.example.com"],
  allowed_paths: ["/chat"]
)

server = WebTransport::Server.new("0.0.0.0", 4433, ssl_ctx, security_policy: policy) do |session|
  session.accept

  session.datagrams.on_datagram do |data|
    session.datagrams.write(data)
  end

  session.incoming_bidirectional_streams.on_stream do |stream|
    while msg = stream.readable.receive
      stream.writable.send(msg)
    end
    stream.writable.finish
  end
end

server.listen
```

## Development

```bash
crystal spec
crystal tool format --check
ameba
crystal run --release bench/webtransport_bench.cr
```

## Contributing

1. Fork it (<https://github.com/http-cr/web-transport/fork>)
2. Create your feature branch (`git checkout -b my-new-feature`)
3. Run tests (`crystal spec`), formatter (`crystal tool format`), and linter (`ameba`)
4. Commit your changes (`git commit -am 'Add some feature'`)
5. Push to the branch (`git push origin my-new-feature`)
6. Create a new Pull Request

## Contributors

- [Stephen Belanger](https://github.com/qard) - creator and maintainer

## License

MIT License - see [LICENSE](LICENSE) file for details.
