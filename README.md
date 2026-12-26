# web-transport

[WebTransport](https://www.w3.org/TR/webtransport/) over HTTP/3 for [Crystal](https://crystal-lang.org):
servers for web pages and other clients, and a client. A session between them has any number of
streams, which are ordinary `IO`s, and unreliable datagrams.

Current versions of Chrome and Firefox work with it, and are part of its tests, as are aioquic and
webtransport-go. See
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

It needs Crystal 1.22.1, OpenSSL and ngtcp2. How these are found or built is explained by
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
  # And this one for every stream that the client opens, also on a fiber of its own.
  session.handle_streams { |stream| IO.copy(stream, stream) }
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

**Closing a session ends its streams at once**, also those that were closed but whose data is still on its
way, and what the other side has not read is lost. When it matters, wait for an answer before closing.

### Streams

The other side gets the streams from `Session#accept_stream`, one by one. `#handle_streams` runs a block in
a fiber for each, closes the stream afterwards, and resets it if the block raises. `#each_stream` does not
start fibers; it is for streams that are handled one at a time. Those that arrive at
about the same time can come in any order:

```crystal
def log(session : WebTransport::Session, output : IO) : Nil
  session.each_stream(:unidirectional) do |stream|
    IO.copy(stream, output)
    stream.close
  end
end
```

Better do not write such a loop yourself. A fiber started in `while stream = session.accept_stream` uses the
variable `stream` of the loop, which has the next stream already when the fiber begins.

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

By default the server believes any name that the client uses for it. An attacker can make a name of their
own lead to your server (DNS rebinding), and serve a page there. The certificate prevents this, but not with
`serverCertificateHashes`, for which it need not be for that name. So if you use these, also tell the server
its names:

```crystal
origins = WebTransport::OriginPolicy.same_host({"example.com", "*.example.com"})
```

`Server#close` asks clients to end their sessions (`Session#draining?`), and closes those that are left
after a while. Requests that the handler has not answered by then are rejected. To have sessions and ordinary requests in one server, pass a handler as `http`, or add a
`WebTransport::Extension` to an `HTTP3::Server`.

### Clients

`WebTransport.connect` makes a connection for one session. A `Client` shares one between several:

```crystal
client = WebTransport::Client.new("https://localhost:4433")
chat = client.connect("/chat", protocols: {"chat-v2", "chat-v1"})
game = client.connect("/game")
client.close
```

If the connection ends, the next session gets a new one. A server that has disappeared without a word is
noticed when a session is not accepted within `connect_timeout`, or otherwise after the `idle_timeout` of
QUIC. A server that was restarted with the same `config.http3.quic.secret` as before tells its clients at
once that their connections are gone.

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
a connection can have 16 sessions with 128 open streams of each kind in total. A stream counts from the moment
it is opened until it is over and `#accept_stream` has returned it, so none is ever dropped: when there are
too many, the peer has to wait. Streams that nobody reads make their sender wait, but not others. Datagrams
that nobody receives are dropped, the oldest first, and `Session#stats` counts them.

Since draft 15, each session has limits of its own, too. By default they are as large as those of the
connection. With smaller ones, a session that does not read cannot hold up the others:

```crystal
config = WebTransport::Config.new
config.session_window = 1_000_000 # bytes in all streams that were not read yet
config.session_streams_bidi = 20
config.session_streams_uni = 20
```

All methods can be called from any fiber, also in parallel execution contexts.

### Keys

`Session#export_keying_material` derives secrets from the TLS handshake that only both sides know, and
that are different in every session:

```crystal
def key(session : WebTransport::Session) : Bytes
  session.export_keying_material("my application", size: 32)
end
```

## Compatibility

WebTransport over HTTP/3 is still a draft, whose versions do not understand each other. This shard
speaks these, offers all of them at once, and uses the newest that the other side knows (`Session#draft`):

| Draft | Setting | Used by |
| --- | --- | --- |
| [draft-ietf-webtrans-http3-17](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-17) | `0x20b8933b` = 1 | this shard |
| [16](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16), 15 | `0x2c7cf000` = 1 | [webtransport-go](https://github.com/quic-go/webtransport-go) |
| [07](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-07) to 09 | `0xc671706a` = `Config#max_sessions` | |
| [02](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-02) | `0x2b603742` = 1 | Chrome, Firefox, aioquic |

In December 2026, Chrome 159 and Firefox 162 speak nothing but draft 2. The newest draft was 17.

**Drafts 15 to 17 need an ngtcp2 with reliable resets**
([RESET_STREAM_AT](https://datatracker.ietf.org/doc/html/draft-ietf-quic-reliable-stream-reset-11)). No
released version has them, but the one that `shards install` builds does. It builds one if the system has
none; if yours has, run `NGTCP2_BUNDLED=1 shards install`. Otherwise only the older drafts are offered. So they
are if `config.http3.quic.reliable_resets` is false.

They bring these, which do not work with older drafts:

* Each session has limits of its own for streams and data, see [Limits](#limits).
* The peer learns of every stream, even if it is reset at once. `Stream#reset` can also promise that the
  first bytes arrive:

```crystal
def give_up(stream : WebTransport::Stream, header : String) : Nil
  stream.reset(1_u32, reliable_size: header.bytesize)
end
```

The settings of the older ones do not say exactly which draft it is, because others have the same:

* 03 to 06 use `0x2b603742`, too. Nothing was tested with these.
* 10 to 12 use `0xc671706a`, too. **They are not supported**, although their peers see an offer.
* 13 and 14 have a setting of their own, which is not sent.

Draft 16 is tested with webtransport-go, including resets and the limits of sessions. Draft 17 differs
from it in the setting and the code of one error. It is tested between both sides of this shard, and byte by
byte against the text, but not yet with another implementation.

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

* With the drafts before 15, a stream that is reset right after it was opened may never be seen by the peer.
* With these, sessions of a connection also share all of its limits. One that leaves many streams open keeps the peer from opening
  others, also in other sessions. And data that nobody reads holds up all others when it exceeds
  `QUIC::Config#memory_limit`. Close all streams, or use a connection for each session.
* There is no time limit for datagrams that wait to be sent, but only for received ones. How many wait is
  limited by `QUIC::Config#datagram_send_queue`.
* Datagrams that are lost on the way are not counted. Those that arrive, but are dropped before they get to
  a session, are counted for the whole connection (`Stats#connection_datagrams_dropped`).
* `sendOrder` of browsers has no equal; there are 8 levels of priority.
* Data counts for the limit of a session as soon as it is written, even if it waits because its stream is
  stuck.
* There is no WebTransport over HTTP/2.
* The garbage collector of Crystal 1.22 can get stuck in programs that have had thousands of
  fibers and allocate 8 megabytes or more in one piece. Set the environment
  variable `GC_MAXIMUM_HEAP_SIZE` for servers, for example to `4G`. See
  [quic](https://github.com/http-cr/quic#concurrency).

## Development

```sh
shards install
crystal spec
SPEC_THREADS=4 crystal spec
```

The specs need the `openssl` command. The tools test and measure more; CI runs all of them:

* `tools/browser.cr` uses a server in Chrome or Firefox in many ways: `browser chrome`
* `tools/interop.sh` tests both sides against aioquic and webtransport-go, also with what has broken servers
  before
* `tools/soak.cr` looks for leaks and races while thousands of sessions come and go
* `tools/benchmark.cr` measures speed, and what idle sessions cost, and fails if it is far off

## Contributing

1. Fork it (<https://github.com/http-cr/web-transport/fork>)
2. Create a branch for the change, with specs
3. Check it with `crystal spec`, `crystal tool format --check` and [Ameba](https://github.com/crystal-ameba/ameba)
4. Open a pull request

## License

[MIT](LICENSE)
