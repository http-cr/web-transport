# The other side of a connection that knows nothing about WebTransport: everything is
# written byte by byte.
module Raw
  # The settings of a peer with draft 2: extended CONNECT, datagrams, and WebTransport.
  SETTINGS = {0x08 => 1, 0x33 => 1, 0x2b603742 => 1}

  # Those of draft 17, without limits for sessions.
  SETTINGS_V17 = {0x08 => 1, 0x33 => 1, 0x20b8933b => 1}

  # Those of draft 17, with generous limits.
  LIMITED = {0x08 => 1, 0x33 => 1, 0x20b8933b => 1, 0x2b61 => 1_000_000, 0x2b64 => 100, 0x2b65 => 100}

  MAX_DATA             = 0x190b4d3d
  MAX_STREAMS_BIDI     = 0x190b4d3f
  MAX_STREAMS_UNI      = 0x190b4d40
  DATA_BLOCKED         = 0x190b4d41
  STREAMS_BLOCKED_BIDI = 0x190b4d43
  STREAMS_BLOCKED_UNI  = 0x190b4d44

  CLOSE_SESSION = 0x2843
  DRAIN_SESSION = 0x78ae

  def self.varint(value : Int) : Bytes
    IO::Memory.new.tap { |io| HTTP3::Varint.write(io, value) }.to_slice
  end

  def self.join(*parts : Bytes) : Bytes
    IO::Memory.new.tap { |io| parts.each { |part| io.write(part) } }.to_slice
  end

  # A frame, and a capsule has the same format.
  def self.frame(type : Int, payload : Bytes | String = "") : Bytes
    join(varint(type), varint(payload.bytesize), payload.to_slice)
  end

  def self.data(content : Bytes) : Bytes
    frame(0, content)
  end

  def self.close_capsule(code : UInt32, reason : Bytes | String = "") : Bytes
    value = IO::Memory.new
    value.write_bytes(code, IO::ByteFormat::BigEndian)
    value.write(reason.to_slice)
    frame(CLOSE_SESSION, value.to_slice)
  end

  # What draft 17 needs of QUIC.
  def self.reliable : QUIC::Config
    QUIC::Config.new.tap(&.reliable_resets=(true))
  end

  # A capsule with a number, in a frame.
  def self.limit(type : Int, value : Int) : Bytes
    data(frame(type, varint(value)))
  end

  # Without the dynamic table, and without checking anything.
  def self.headers(fields : Enumerable({String, String})) : Bytes
    io = IO::Memory.new
    io.write(Bytes[0, 0])
    fields.each do |name, value|
      QPACK::Wire.write_string(io, name, 3, 0x20_u8, false)
      QPACK::Wire.write_string(io, value, 7, 0x00_u8, false)
    end
    frame(1, io.to_slice)
  end

  # The request for a session.
  def self.connect(*added, path = "/", protocol = "webtransport") : Bytes
    fields = [{":method", "CONNECT"}, {":scheme", "https"}, {":authority", "localhost"}, {":path", path}, {":protocol", protocol}]
    added.each { |field| fields << field }
    headers(fields)
  end

  # The settings frame.
  def self.settings(pairs) : Bytes
    frame(4, IO::Memory.new.tap { |io| pairs.each { |pair| pair.each { |number| HTTP3::Varint.write(io, number) } } }.to_slice)
  end

  # Reads a frame of the headers type.
  def self.read_headers(stream : QUIC::Stream) : Hash(String, String)
    stream.read_timeout = LIMIT
    HTTP3::Varint.read(stream).should eq 1
    payload = Bytes.new(HTTP3::Varint.read(stream))
    stream.read_fully(payload)
    QPACK::Decoder.new.decode(0, payload).as(QPACK::Headers).to_a.to_h
  end

  # The type and value of the next capsule, each of which has its own DATA frame here.
  def self.read_capsule(stream : QUIC::Stream) : {UInt64, Bytes}
    stream.read_timeout = LIMIT
    HTTP3::Varint.read(stream).should eq 0
    content = Bytes.new(HTTP3::Varint.read(stream))
    stream.read_fully(content)
    io = IO::Memory.new(content)
    type, size = HTTP3::Varint.read(io), HTTP3::Varint.read(io)
    value = io.getb_to_end
    value.size.should eq size
    {type, value}
  end

  # Waits until the peer resets *stream*, and returns the code.
  def self.reset_code(stream : QUIC::Stream) : UInt64
    stream.read_timeout = LIMIT
    stream.skip_to_end
    fail "The stream ended without an error"
  rescue error : QUIC::StreamReset
    error.code
  end

  # Waits until the peer stops reading *stream*, and returns the code.
  def self.stop_code(stream : QUIC::Stream) : UInt64
    deadline = Time.instant + LIMIT
    until code = stream.stop_code
      fail "The peer goes on reading" if Time.instant > deadline
      sleep 2.milliseconds
    end
    code
  end

  # A client of a server under test.
  class Client
    getter session : QUIC::Session

    def self.open(port, *, settings = SETTINGS, quic = QUIC::Config.new, &)
      client = new(port, settings, quic)
      begin
        yield client
      ensure
        client.session.close(0x100)
      end
    end

    def initialize(port, settings = SETTINGS, quic = QUIC::Config.new)
      @session = QUIC::Client.new(alpn: {"h3"}, tls: Fixtures.client_context, config: quic).connect("127.0.0.1", port)
      control = @session.open_stream(:unidirectional)
      control.write(Raw.join(Raw.varint(0), Raw.settings(settings)))
    end

    # Requests a session, and returns its stream after the server has accepted it.
    def connect(*headers, path = "/", protocol = "webtransport") : QUIC::Stream
      stream = open(BIDI, Raw.connect(*headers, path: path, protocol: protocol))
      Raw.read_headers(stream)[":status"].should eq "200"
      stream
    end

    def open(kind, content : Bytes) : QUIC::Stream
      stream = @session.open_stream(kind, timeout: LIMIT)
      stream.write_timeout = LIMIT
      stream.write(content)
      stream
    end

    # A stream of a session.
    def stream(id, kind = BIDI, content = "") : QUIC::Stream
      open(kind, Raw.join(Raw.varint(kind.bidirectional? ? 0x41 : 0x54), Raw.varint(id), content.to_slice))
    end

    # The next unidirectional stream of the server that has this *type*, after the ID.
    def accept(type) : QUIC::Stream
      while stream = @session.accept_stream(LIMIT)
        stream.read_timeout = LIMIT
        next if stream.bidirectional? || HTTP3::Varint.read(stream) != type
        HTTP3::Varint.read(stream)
        return stream
      end
      fail "The connection is closed"
    end

    def datagram(id, content : String) : Nil
      @session.send_datagram(Raw.join(Raw.varint(id // 4), content.to_slice))
    end

    # The code with which the server closes the connection.
    def close_code : UInt64?
      @session.wait_closed(LIMIT).code
    end
  end

  # Runs the block with the port of a server that has *settings*, and calls *handler* with
  # the connection. It tells the client that it goes away when *leave* is closed.
  def self.serve(handler : QUIC::Session ->, *, settings = SETTINGS, leave : Channel(Nil)? = nil, quic = QUIC::Config.new, &)
    server = QUIC::Server.new(Fixtures.server_context, config: quic)
    server.handle("h3") do |session|
      control = session.open_stream(:unidirectional)
      control.write(join(varint(0), self.settings(settings)))
      if leave
        spawn do
          leave.receive?
          control.write(frame(7, varint(4)))
        end
      end
      handler.call(session)
      session.wait_closed
    end
    port = server.bind("127.0.0.1", 0).port
    spawn { server.listen }
    begin
      yield port
    ensure
      server.close
    end
  end

  # The request stream that the client has opened, after its headers.
  def self.accept_connect(session : QUIC::Session) : {QUIC::Stream, Hash(String, String)}
    while stream = session.accept_stream(LIMIT)
      return {stream, read_headers(stream)} if stream.bidirectional?
    end
    raise "No request"
  end
end
