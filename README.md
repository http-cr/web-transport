# web-transport

[WebTransport](https://www.w3.org/TR/webtransport/) over HTTP/3 for [Crystal](https://crystal-lang.org):
servers for web pages and other clients, and a client. A session between them has any number of
streams, which are ordinary `IO`s, and unreliable datagrams.

Current versions of Chrome and Firefox work with it, and are part of its tests, as is aioquic. See
[Compatibility](#compatibility) for what that means, and [Limitations](#limitations) for what is
missing.

## Installation

Add this to `shard.yml`, and run `shards install`:

```yaml
dependencies:
  web-transport:
    github: http-cr/web-transport
    version: ~> 1.0.0
```

It needs Crystal 1.22 (1.22.1 to use several threads), OpenSSL and ngtcp2. How these are found or built is explained by
[ngtcp2](https://github.com/http-cr/ngtcp2#installation).

## Usage

```crystal
require "web-transport"

context = OpenSSL::SSL::Context::Server.new
context.certificate_chain = "server.crt"
context.private_key = "server.key"

# The block is called for every session that a client wants, on a fiber of its own.
server = WebTransport::Server.new(context) do |request|
  session = request.accept
  while stream = session.accept_stream
    spawn do
      IO.copy(stream, stream)
    ensure
      stream.close
    end
  end
end
port = server.bind("localhost", 0).port
spawn { server.listen }

WebTransport.connect("https://localhost:#{port}/echo") do |session|
  session.open_stream do |stream|
    stream << "Hello"
    stream.close_write
    puts stream.gets_to_end
  end
end
server.close
```

```text
Hello
```

The same in a web page:

```js
const session = new WebTransport("https://localhost:4433/echo");
await session.ready;
const {readable, writable} = await session.createBidirectionalStream();
```

### Sessions

Both sides have a `Session` with the same methods. They block the fiber, and return or raise when the
session is over, for whatever reason:

```crystal
WebTransport.connect("https://localhost:4433/") do |session|
  # Streams have one or both directions, and are opened by either side.
  session.open_stream(:unidirectional) { |stream| stream << "one way" }
  session.accept_stream(:unidirectional, timeout: 5.seconds).try(&.gets_to_end) # => "one way"

  # Datagrams may be lost, and have a largest size.
  session.send_datagram("ping".to_slice)
  session.receive_datagram(timeout: 5.seconds) # => "ping".to_slice

  # Ends all of it, and tells the peer why.
  session.close(code: 1_u32, reason: "bye")
  session.accept_stream # => nil
  session.close_info.try(&.code) # => 1_u32
end
```

**Closing a session ends its streams at once**, and what the other side has not read is lost. When it
matters, wait for an answer before closing.

### Streams

A `Stream` is an `IO`. Every stream has to be closed. Each side can also give up one direction with a
code, which raises an error in the other:

```crystal
session = WebTransport.connect("https://localhost:4433/")
stream = session.open_stream
stream.write_timeout = 5.seconds
stream.priority = WebTransport::Priority.new(1) # from 0, first, to 7, last
begin
  IO.copy(IO::Memory.new("a lot of data"), stream)
  stream.stop_sending(42_u32) # raises StopSending with code 42 in the peer that writes
  stream.reset(43_u32)        # raises StreamReset with code 43 in the peer that reads
rescue error : WebTransport::StopSending
  puts "The peer does not want it: #{error.code}"
ensure
  stream.close
end
session.close
```

### Servers

The handler decides about every request. When it returns, the session is closed; when it raises, the
session breaks, and nothing else does.

```crystal
context = OpenSSL::SSL::Context::Server.new
origins = WebTransport::OriginPolicy.new({"https://example.com", "https://*.example.com"})
server = WebTransport::Server.new(context, origins: origins) do |request|
  next request.reject(:not_found) unless request.path == "/chat"
  session = request.accept(protocol: request.protocols.find(&.==("chat-v1")))
  session.wait_closed
end
```

Browsers let every web page connect to every server. So by default **only pages of the server's own host
may use it**, and others get status 403, unless `origins` allows them. Clients that are not browsers send
no origin, and are allowed; to know who they are is up to the application.

`Server#close` asks clients to end their sessions (`Session#draining?`), and closes those that are left
after a while. To have sessions and ordinary requests in one server, pass a handler as `http`, or add a
`WebTransport::Extension` to an `HTTP3::Server`.

### Clients

`WebTransport.connect` makes a connection for one session. A `Client` shares one between several:

```crystal
client = WebTransport::Client.new("https://localhost:4433")
chat = client.connect("/chat", protocols: {"chat-v2", "chat-v1"})
game = client.connect("/game")
client.close
```

The certificate of the server has to be for the host, and trusted by the system or by an
`OpenSSL::SSL::Context::Client` of your own. With `certificate_hashes`, which are the
`serverCertificateHashes` of browsers, only a certificate with one of these SHA-256 hashes is trusted,
which must also be valid now, for no more than two weeks in total, and have an ECDSA key with P-256:

```sh
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:prime256v1 -nodes -days 14 \
  -subj "/CN=localhost" -keyout server.key -out server.crt
openssl x509 -in server.crt -outform der | openssl dgst -sha256
```

### Limits

`WebTransport::Config` has all limits and timeouts, including those of HTTP/3 and QUIC below. By default
a connection can have 16 sessions with 128 open streams of each kind in total. Streams that nobody reads
make the sender wait. Datagrams that nobody receives are dropped, the oldest first, and
`Session#stats` counts them.

All methods can be called from any fiber, also in parallel execution contexts.

## Compatibility

WebTransport over HTTP/3 is still a draft, whose versions do not understand each other. This shard
speaks these, and offers both at once:

| Draft | Setting | Used by |
| --- | --- | --- |
| [draft-ietf-webtrans-http3-02](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-02) | `0x2b603742` | Chrome, Firefox, aioquic |
| [07](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-07) to 09 | `0xc671706a` | |

In December 2026, Chrome 159 and Firefox 162 speak nothing but draft 2. The newest draft was 17.

**Drafts 10 and later are not supported**, and not offered. They require reliable resets
(`RESET_STREAM_AT`), which ngtcp2 1.27 does not have. Without them it is not possible either to count what
their flow control for sessions needs.

These parts of later drafts work with draft 2, too: application protocols
(`WT-Available-Protocols` and `WT-Protocol`), `WT_DRAIN_SESSION`, limited buffering of streams that arrive
before their session (`WT_BUFFERED_STREAM_REJECTED`), and resetting streams whose session is over
(`WT_SESSION_GONE`).

What we have found about browsers:

* Chrome limits the codes of streams that it sends to 255.
* Firefox does not tell the server when a page cancels the readable side of a stream.
* Both may drop datagrams that arrive together with the response of the server.
* Safari was not tested.

## Limitations

* If a stream is reset right after it was opened, the peer may never see it. That is what
  `RESET_STREAM_AT` is for.
* Sessions of a connection share its flow control. By default, four streams full of data that is not read
  are enough to hold up everything else that the peer sends, even its answers to requests for sessions.
  Read all streams or stop them, raise `QUIC::Config#connection_window`, or use a connection for each
  session.
* There is no time limit for datagrams that wait to be sent, but only for received ones. How many wait is
  limited by `QUIC::Config#datagram_send_queue`.
* Datagrams that are lost before they get to the session, on the way or in the queues below, are not
  counted.
* `sendOrder` of browsers has no equal; there are 8 levels of priority.
* There is no export of keying material, and no WebTransport over HTTP/2.

## Development

```sh
shards install
crystal spec
SPEC_THREADS=4 crystal spec
```

The specs need the `openssl` command. The tools test and measure more; CI runs all of them:

* `tools/browser.cr` uses a server in Chrome or Firefox in many ways: `browser chrome`
* `tools/interop.sh` tests both sides against aioquic, also with what has broken servers before
* `tools/soak.cr` looks for leaks and races while thousands of sessions come and go
* `tools/benchmark.cr` measures speed, and what idle sessions cost

## Contributing

1. Fork it (<https://github.com/http-cr/web-transport/fork>)
2. Create a branch for the change, with specs
3. Check it with `crystal spec`, `crystal tool format --check` and [Ameba](https://github.com/crystal-ameba/ameba)
4. Open a pull request

## License

[MIT](LICENSE)
