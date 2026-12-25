require "digest/sha256"
require "../../src/web-transport"

# What the servers of all tools do, depending on the path. The aioquic one in
# tools/interop_aioquic.py does the same for the first three.
#
# * `/echo` returns bidirectional streams, those of the other kind in new ones, and
#   datagrams. A stream that is reset is reset with the same code, and one that is stopped
#   is reported in a new unidirectional stream.
# * `/greet` opens 20 streams at once, and sends datagrams for a moment.
# * `/close?code=1&reason=x` closes the session with that when the client opens a stream.
# * `/patient?count=9` takes no unidirectional stream until there is a bidirectional one,
#   and tells in that one what is in the first *count* of the others.
# * `/digest` answers in every stream with the size and digest of what was in it.
# * `/bytes?size=1` opens a stream with that many bytes, see `.content`.
# * `/break?code=1` opens two streams. When the client has written a byte to them, one is
#   reset with that code, and the client is asked to stop writing the other one.
# * `/closed?of=x` tells in a stream how the session at `/echo?name=x` has ended.
module Service
  # A repeating block, whose size is odd so that nothing lines up with it.
  private BLOCK = Bytes.new(65_521) { |i| ((i &* 31) ^ (i >> 8)).to_u8! }

  GREETINGS = 10

  @@endings = {} of String => Channel(String)
  @@endings_mutex = Sync::Mutex.new

  # Yields the first *size* bytes of what `/bytes` sends.
  def self.content(size : Int64, & : Bytes ->) : Nil
    while size > 0
      count = Math.min(size, BLOCK.size)
      yield BLOCK[0, count]
      size -= count
    end
  end

  # The size and digest of the first *size* bytes.
  def self.digest(size : Int64) : String
    digest = Digest::SHA256.new
    content(size) { |slice| digest.update(slice) }
    "#{size} #{digest.hexfinal}"
  end

  # The same of what is left of *io*.
  def self.digest(io : IO) : String
    digest = Digest::SHA256.new
    size = 0_i64
    buffer = Bytes.new(65_536)
    while (count = io.read(buffer)) > 0
      digest.update(buffer[0, count])
      size += count
    end
    "#{size} #{digest.hexfinal}"
  end

  def self.call(request : WebTransport::Request) : Nil
    params = request.query_params
    case request.path
    when "/echo"    then echo(accept(request), params["name"]?)
    when "/greet"   then greet(accept(request))
    when "/digest"  then accept(request).handle_streams { |stream| stream << digest(stream) }
    when "/patient" then wait_patiently(accept(request), params["count"].to_i)
    when "/bytes"
      session = accept(request)
      session.open_stream(:unidirectional) { |stream| content(params["size"].to_i64) { |slice| stream.write(slice) } }
      session.wait_closed
    when "/close"
      session = accept(request)
      session.accept_stream
      session.close(params["code"].to_u32, params["reason"])
    when "/break" then break_streams(accept(request), params["code"].to_u32)
    when "/closed"
      session = accept(request)
      session.open_stream(:unidirectional, &.<<(ending(params["of"]).receive))
      session.wait_closed
    else request.reject(:not_found)
    end
  end

  private def self.accept(request) : WebTransport::Session
    # The last one, to show that this is a choice.
    request.accept(protocol: request.protocols.last?)
  end

  private def self.ending(name) : Channel(String)
    @@endings_mutex.synchronize { @@endings[name] ||= Channel(String).new(1) }
  end

  private def self.wait_patiently(session, count) : Nil
    return unless answer = session.accept_stream
    texts = [] of String
    session.each_stream(:unidirectional) do |stream|
      texts << stream.gets_to_end
      stream.close
      break if texts.size == count
    end
    answer << texts.sort!.join(' ')
    answer.close_write
    session.wait_closed
  end

  private def self.echo(session, name) : Nil
    spawn(name: "Service datagrams") do
      while datagram = session.receive_datagram
        session.send_datagram(datagram)
      end
    rescue WebTransport::SessionClosed
    end
    spawn(name: "Service streams") do
      session.handle_streams(:unidirectional) { |stream| session.open_stream(:unidirectional) { |reply| IO.copy(stream, reply) } }
    end
    session.handle_streams do |stream|
      IO.copy(stream, stream)
    rescue error : WebTransport::StreamReset
      stream.reset(error.code || 0_u32)
    rescue error : WebTransport::StopSending
      session.open_stream(:unidirectional, &.<<("stopped with #{error.code}"))
    end
    ending(name).send("#{session.close_info.try(&.code)} #{session.close_info.try(&.reason)}") if name
  end

  private def self.greet(session) : Nil
    GREETINGS.times do |index|
      session.open_stream(:unidirectional, &.<<("uni #{index}"))
      stream = session.open_stream
      stream << "bidi " << index
      stream.close_write
    end
    # Browsers drop those that arrive before they have told the page of the session.
    20.times do
      session.send_datagram("datagram".to_slice)
      sleep 10.milliseconds
    end
    session.wait_closed
  rescue WebTransport::SessionClosed
  end

  private def self.break_streams(session, code) : Nil
    {true, false}.each do |reset|
      stream = session.open_stream
      stream << (reset ? "reset" : "stop")
      stream.read_byte
      reset ? stream.reset(code) : stream.stop_sending(code)
    end
    session.wait_closed
  end
end
