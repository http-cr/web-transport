# The client half of the interoperability test: uses the first three paths of
# tools/support/service.cr at *HOST*, and fails at the first thing that goes wrong. That
# can also be the DRAFT that is spoken, which is a number or "newest".
#
#     interop_client HOST PORT CA_CERTIFICATE DRAFT
require "./support/service"

abort "usage: interop_client HOST PORT CA_CERTIFICATE DRAFT" unless ARGV.size == 4

class InteropClient
  LIMIT = 30.seconds

  @client : WebTransport::Client

  @draft : WebTransport::Draft

  def initialize(host, port, authority, draft)
    newest = Ngtcp2.reset_stream_at? ? WebTransport::Draft::V17 : WebTransport::Draft::V7
    @draft = draft == "newest" ? newest : WebTransport::Draft.new(draft.to_i)
    tls = OpenSSL::SSL::Context::Client.new
    tls.ca_certificates = authority
    @client = WebTransport::Client.new("https://#{host}:#{port}", tls)
  end

  private def check(what : String, passed : Bool) : Nil
    abort "FAILED: #{what}" unless passed
    puts "ok: #{what}"
  end

  private def accept(session, kind) : WebTransport::Stream
    session.accept_stream(kind, timeout: LIMIT) || abort "FAILED: the session has ended"
  end

  private def echo(session, data : Bytes) : Bool
    session.open_stream do |stream|
      stream.read_timeout = stream.write_timeout = LIMIT
      # Both at the same time, because not all of it fits into buffers.
      spawn do
        stream.write(data)
        stream.close_write
      end
      stream.getb_to_end == data
    end
  end

  def run : Nil
    @client.connect("/echo", protocols: {"one", "two"}) do |session|
      check "draft #{@draft.value}", session.draft == @draft
      check "application protocol", session.protocol == "two"
      use(session)
    end
    @client.connect("/greet") do |session|
      texts = {WebTransport::StreamKind::Unidirectional, WebTransport::StreamKind::Bidirectional}.flat_map do |kind|
        Array.new(Service::GREETINGS) { accept(session, kind).gets_to_end }
      end
      expected = {"uni", "bidi"}.flat_map { |kind| Array.new(Service::GREETINGS) { |index| "#{kind} #{index}" } }
      check "streams of the server right after accepting", texts.sort == expected.sort
    end
    @client.connect("/close?code=7&reason=bye") do |session|
      session.open_stream(&.<<("x"))
      info = session.wait_closed(LIMIT)
      check "close by the server", {info.code, info.reason, info.clean?} == {7, "bye", true}
    end
    check "refusal", status("/missing") == HTTP::Status::NOT_FOUND
    @client.close
  end

  private def status(resource) : HTTP::Status?
    @client.connect(resource, &.id)
    nil
  rescue error : WebTransport::SessionRefused
    error.status
  end

  private def use(session) : Nil
    check "bidirectional stream", echo(session, "hello".to_slice)
    session.open_stream(:unidirectional, &.<<("one way"))
    check "unidirectional stream", accept(session, WebTransport::StreamKind::Unidirectional).gets_to_end == "one way"
    session.send_datagram("datagram".to_slice)
    check "datagram", session.receive_datagram(LIMIT) == "datagram".to_slice
    check "300 streams after each other", (0...300).all? { |index| echo(session, index.to_s.to_slice) }
    results = Channel(Bool).new(100)
    100.times { |index| spawn { results.send(echo(session, Random.new(index).random_bytes(5000))) } }
    check "100 streams at a time", Array.new(100) { results.receive }.all?
    check "5 MB", echo(session, Random.new(1).random_bytes(5_000_000))
    stream = session.open_stream
    stream << "x"
    stream.read_byte
    stream.reset(1234_u32)
    check "reset", code_of(stream) == 1234
  end

  private def code_of(stream) : UInt32?
    stream.read_timeout = LIMIT
    stream.skip_to_end
    nil
  rescue error : WebTransport::StreamReset
    error.code
  end
end

STDOUT.sync = true
InteropClient.new(ARGV[0], ARGV[1], ARGV[2], ARGV[3]).run
puts "PASSED"
