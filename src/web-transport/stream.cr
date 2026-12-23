require "http3"
require "./error"

module WebTransport
  # W3C `WebTransportCloseInfo` (https://www.w3.org/TR/webtransport/#dictdef-webtransportcloseinfo).
  struct CloseInfo
    # Maximum UTF-8 byte length for the close reason per draft-ietf-webtrans-http3 Section 5.
    MAX_REASON_BYTES = 1024

    getter close_code : UInt32
    getter reason : String

    def initialize(@close_code : UInt32 = 0_u32, @reason : String = "")
      if @reason.bytesize > MAX_REASON_BYTES
        raise ArgumentError.new("WebTransport close reason exceeds #{MAX_REASON_BYTES} bytes (got #{@reason.bytesize})")
      end
    end
  end

  # W3C `WebTransportSendStreamOptions` (https://www.w3.org/TR/webtransport/#dictdef-webtransportsendstreamoptions).
  struct SendStreamOptions
    getter send_order : Int64?

    def initialize(@send_order : Int64? = nil)
    end
  end

  # Shared low-level helpers for WebTransport streams wrapping QUIC streams (or any IO in tests).
  module StreamHelpers
    protected def read_from_underlying(underlying : IO, slice : Bytes) : Int32
      return 0 if slice.empty?

      if underlying.is_a?(QUIC::Stream)
        loop do
          n = underlying.read(slice)
          return n if n > 0
          return 0 if underlying.finished_reading? || underlying.closed?
          sleep 1.millisecond
        end
      else
        underlying.read(slice)
      end
    end

    protected def read_exact_into(underlying : IO, buf : Bytes) : Nil
      offset = 0
      count = buf.size
      while offset < count
        n = read_from_underlying(underlying, buf[offset, count - offset])
        raise IO::EOFError.new("Unexpected EOF on WebTransport stream") if n == 0
        offset += n
      end
    end

    protected def read_exact_from_underlying(underlying : IO, count : Int32) : Bytes
      buf = Bytes.new(count)
      read_exact_into(underlying, buf)
      buf
    end

    protected def read_varint_from_underlying(underlying : IO) : UInt64?
      buf = uninitialized StaticArray(UInt8, 8)
      n = read_from_underlying(underlying, buf.to_slice[0, 1])
      return nil if n == 0

      first = buf[0]
      prefix = (first >> 6) & 0x03_u8

      case prefix
      when 0_u8
        (first & 0x3f_u8).to_u64
      when 1_u8
        read_exact_into(underlying, buf.to_slice[1, 1])
        ((first.to_u64 & 0x3f_u64) << 8) | buf[1].to_u64
      when 2_u8
        read_exact_into(underlying, buf.to_slice[1, 3])
        ((first.to_u64 & 0x3f_u64) << 24) |
          (buf[1].to_u64 << 16) |
          (buf[2].to_u64 << 8) |
          buf[3].to_u64
      else
        read_exact_into(underlying, buf.to_slice[1, 7])
        ((first.to_u64 & 0x3f_u64) << 56) |
          (buf[1].to_u64 << 48) |
          (buf[2].to_u64 << 40) |
          (buf[3].to_u64 << 32) |
          (buf[4].to_u64 << 24) |
          (buf[5].to_u64 << 16) |
          (buf[6].to_u64 << 8) |
          buf[7].to_u64
      end
    end
  end

  # W3C `WebTransportSendStream` (writable half of a bidirectional stream or a send-only unidirectional stream).
  #
  # Implements Crystal's `IO` for idiomatic writes (`write`, `print`, `puts`, `<<`) alongside
  # W3C-aligned `abort(error_code)` / `send_order` and VarInt-framed `send`.
  class SendStream < IO
    getter id : UInt64
    property send_order : Int64?

    @underlying : IO
    @closed : Bool = false
    @fin_sent : Bool = false

    def initialize(@underlying : IO, @id : UInt64 = 0_u64, @send_order : Int64? = nil)
      if qs = @underlying.as?(QUIC::Stream)
        @id = qs.id
      end
    end

    def read(slice : Bytes) : Int32
      raise IO::Error.new("Cannot read from a WebTransport::SendStream")
    end

    def write(slice : Bytes) : Nil
      raise IO::Error.new("WebTransport send stream is closed") if @closed || @fin_sent
      @underlying.write(slice) unless slice.empty?
    end

    # Half-close the send side (transmits QUIC FIN).
    def finish : Nil
      return if @fin_sent || @closed
      @fin_sent = true
      if qs = @underlying.as?(QUIC::Stream)
        qs.finish
      end
    end

    # W3C `WritableStream.abort(reason)` — resets the stream with a 32-bit WebTransport
    # application error code mapped to HTTP/3 error space (draft-ietf-webtrans-http3 §4.3).
    def abort(error_code : UInt32 = 0_u32) : Nil
      return if @closed
      @closed = true
      @fin_sent = true
      if qs = @underlying.as?(QUIC::Stream)
        qs.close(error_code: ErrorCode.to_http3(error_code))
      else
        @underlying.close
      end
    end

    # Alias for `#abort`.
    def reset(error_code : UInt32 = 0_u32) : Nil
      abort(error_code)
    end

    def close : Nil
      return if @closed
      finish
      @closed = true
    end

    def closed? : Bool
      @closed
    end

    def finished_writing? : Bool
      @fin_sent || @closed
    end

    # Send a QUIC VarInt length-prefixed message.
    def send(message : String | Bytes) : Nil
      payload = message.is_a?(String) ? message.to_slice : message
      value = payload.size.to_u64
      buf = uninitialized StaticArray(UInt8, 8)
      len = if value <= 63_u64
              buf[0] = value.to_u8
              1
            elsif value <= 16_383_u64
              buf[0] = 0x40_u8 | ((value >> 8) & 0x3f_u64).to_u8
              buf[1] = (value & 0xff_u64).to_u8
              2
            elsif value <= 1_073_741_823_u64
              buf[0] = 0x80_u8 | ((value >> 24) & 0x3f_u64).to_u8
              buf[1] = ((value >> 16) & 0xff_u64).to_u8
              buf[2] = ((value >> 8) & 0xff_u64).to_u8
              buf[3] = (value & 0xff_u64).to_u8
              4
            else
              buf[0] = 0xc0_u8 | ((value >> 56) & 0x3f_u64).to_u8
              buf[1] = ((value >> 48) & 0xff_u64).to_u8
              buf[2] = ((value >> 40) & 0xff_u64).to_u8
              buf[3] = ((value >> 32) & 0xff_u64).to_u8
              buf[4] = ((value >> 24) & 0xff_u64).to_u8
              buf[5] = ((value >> 16) & 0xff_u64).to_u8
              buf[6] = ((value >> 8) & 0xff_u64).to_u8
              buf[7] = (value & 0xff_u64).to_u8
              8
            end
      write(buf.to_slice[0, len])
      write(payload) unless payload.empty?
    end
  end

  # W3C `WebTransportReceiveStream` (readable half of a bidirectional stream or an incoming unidirectional stream).
  #
  # Implements Crystal's `IO` for idiomatic reads (`read`, `gets`, `gets_to_end`) alongside
  # W3C-aligned `cancel(error_code)` and VarInt-framed `receive`.
  class ReceiveStream < IO
    include StreamHelpers

    DEFAULT_MAX_MESSAGE_SIZE = 16 * 1024 * 1024

    getter id : UInt64
    property max_message_size : Int32

    @underlying : IO
    @closed : Bool = false

    def initialize(@underlying : IO, @id : UInt64 = 0_u64, @max_message_size : Int32 = DEFAULT_MAX_MESSAGE_SIZE)
      if qs = @underlying.as?(QUIC::Stream)
        @id = qs.id
      end
    end

    def read(slice : Bytes) : Int32
      return 0 if @closed
      read_from_underlying(@underlying, slice)
    end

    def write(slice : Bytes) : Nil
      raise IO::Error.new("Cannot write to a WebTransport::ReceiveStream")
    end

    # W3C `ReadableStream.cancel(reason)` — sends STOP_SENDING with mapped WebTransport application error code.
    def cancel(error_code : UInt32 = 0_u32) : Nil
      return if @closed
      @closed = true
      if qs = @underlying.as?(QUIC::Stream)
        qs.close(error_code: ErrorCode.to_http3(error_code))
      else
        @underlying.close
      end
    end

    # Alias for `#cancel`.
    def stop_sending(error_code : UInt32 = 0_u32) : Nil
      cancel(error_code)
    end

    def close : Nil
      @closed = true
    end

    def closed? : Bool
      @closed
    end

    def finished_reading? : Bool
      if qs = @underlying.as?(QUIC::Stream)
        qs.finished_reading?
      else
        @closed
      end
    end

    # Receive the next QUIC VarInt length-prefixed message, or `nil` on clean EOF.
    # Raises `StreamError` before allocating if the declared length exceeds `max_size`.
    def receive(max_size : Int32 = @max_message_size) : Bytes?
      return nil if @closed
      length = read_varint_from_underlying(@underlying)
      return nil unless length
      return Bytes.empty if length == 0
      if max_size < 0 || length > max_size.to_u64
        raise StreamError.new("WebTransport message size #{length} exceeds maximum allowed size #{max_size}")
      end
      read_exact_from_underlying(@underlying, length.to_i32)
    end
  end

  # W3C `WebTransportBidirectionalStream` (https://www.w3.org/TR/webtransport/#bidirectional-stream).
  #
  # Exposes both the W3C `.readable` (`ReceiveStream`) and `.writable` (`SendStream`) halves
  # AND directly implements Crystal's `IO` (`read`, `write`, `close`, `finish`, `send`, `receive`).
  class BidirectionalStream < IO
    getter id : UInt64
    getter readable : ReceiveStream
    getter writable : SendStream

    def initialize(
      underlying : IO,
      id : UInt64 = 0_u64,
      send_order : Int64? = nil,
      max_message_size : Int32 = ReceiveStream::DEFAULT_MAX_MESSAGE_SIZE,
    )
      resolved_id = underlying.is_a?(QUIC::Stream) ? underlying.id : id
      @id = resolved_id
      @readable = ReceiveStream.new(underlying, resolved_id, max_message_size: max_message_size)
      @writable = SendStream.new(underlying, resolved_id, send_order: send_order)
    end

    def max_message_size : Int32
      @readable.max_message_size
    end

    def max_message_size=(value : Int32)
      @readable.max_message_size = value
    end

    def send_order : Int64?
      @writable.send_order
    end

    def send_order=(value : Int64?)
      @writable.send_order = value
    end

    def read(slice : Bytes) : Int32
      @readable.read(slice)
    end

    def write(slice : Bytes) : Nil
      @writable.write(slice)
    end

    def finish : Nil
      @writable.finish
    end

    def abort(error_code : UInt32 = 0_u32) : Nil
      @writable.abort(error_code)
      @readable.close
    end

    def reset(error_code : UInt32 = 0_u32) : Nil
      abort(error_code)
    end

    def close : Nil
      @writable.close
      @readable.close
    end

    def closed? : Bool
      @writable.closed? && @readable.closed?
    end

    def finished_reading? : Bool
      @readable.finished_reading?
    end

    def finished_writing? : Bool
      @writable.finished_writing?
    end

    def send(message : String | Bytes) : Nil
      @writable.send(message)
    end

    def receive(max_size : Int32 = @readable.max_message_size) : Bytes?
      @readable.receive(max_size: max_size)
    end
  end

  # Backwards-compatible aliases for unidirectional streams.
  alias UnidirectionalSendStream = SendStream
  alias UnidirectionalReceiveStream = ReceiveStream

  # Idiomatic Crystal reader for W3C `incomingBidirectionalStreams` and `incomingUnidirectionalStreams`.
  #
  # Supports both pull-based iteration (`#receive`, `#each`) and push-based callbacks (`#on_stream`).
  class IncomingStreamReader(T)
    include Enumerable(T)

    @channel : Channel(T)
    @on_stream : Proc(T, Nil)?

    def initialize(capacity : Int32 = 64)
      @channel = Channel(T).new(capacity)
    end

    # Pull the next incoming stream, optionally bounded by `timeout`. Returns `nil` when closed or timed out.
    def receive(timeout : Time::Span? = nil) : T?
      if timeout
        select
        when stream = @channel.receive?
          stream
        when timeout(timeout)
          nil
        end
      else
        @channel.receive?
      end
    end

    # Iterate over all incoming streams until the session closes.
    def each(& : T ->) : Nil
      while stream = @channel.receive?
        yield stream
      end
    end

    # Attach an asynchronous callback invoked in its own fiber for each incoming stream.
    def on_stream(&block : T ->) : self
      @on_stream = block
      while stream = try_receive
        dispatch_stream(block, stream)
      end
      self
    end

    private def dispatch_stream(block : Proc(T, Nil), stream : T) : Nil
      spawn { block.call(stream) }
    end

    # :nodoc:
    protected def push(stream : T) : Nil
      if cb = @on_stream
        cb.call(stream)
      else
        begin
          @channel.send(stream)
        rescue Channel::ClosedError
        end
      end
    end

    # :nodoc:
    protected def close : Nil
      @channel.close
    end

    private def try_receive : T?
      select
      when s = @channel.receive?
        s
      else
        nil
      end
    end
  end

  # W3C `WebTransportDatagramDuplexStream` (https://www.w3.org/TR/webtransport/#datagram-duplex-stream).
  #
  # Exposes `max_datagram_size`, `readable` / `writable` semantics, watermarks/max-age properties,
  # plus Crystal-idiomatic `write`, `read`, `receive`, `each`, and `on_datagram`.
  class DatagramDuplexStream
    property incoming_max_age : Time::Span? = nil
    property outgoing_max_age : Time::Span? = nil
    property incoming_high_water_mark : Int32 = 64
    property outgoing_high_water_mark : Int32 = 64

    @session : Session
    @on_datagram : Proc(Bytes, Nil)?
    @dispatch_started : Bool = false

    def initialize(@session : Session)
    end

    # W3C `maxDatagramSize` — maximum payload size in bytes for a single outgoing datagram.
    def max_datagram_size : Int32
      qs = @session.http3_session.connection.quic_session
      if qs.is_a?(QUIC::Session)
        raw = qs.max_datagram_size.to_i32
        overhead = HTTP3::VarInt.size(@session.id // 4_u64)
        Math.max(0, raw - overhead)
      else
        1200
      end
    end

    # Send an unreliable datagram (W3C `datagrams.writable.getWriter().write(chunk)`).
    def write(data : Bytes | String) : Nil
      @session.send_datagram_internal(data)
    end

    # Alias for `#write`.
    def send(data : Bytes | String) : Nil
      write(data)
    end

    # Non-blocking read of the next queued datagram, or `nil`.
    def read_nonblock : Bytes?
      @session.read_datagram_internal
    end

    # Blocking read of the next datagram (W3C `datagrams.readable.getReader().read()`),
    # optionally bounded by `timeout`.
    def read(timeout : Time::Span? = nil) : Bytes?
      deadline = timeout ? Time.instant + timeout : nil
      loop do
        if data = read_nonblock
          return data
        end
        return nil if @session.closed?
        if deadline && Time.instant >= deadline
          return nil
        end
        sleep 1.millisecond
      end
    end

    # Alias for `#read`.
    def receive(timeout : Time::Span? = nil) : Bytes?
      read(timeout)
    end

    # Iterate over incoming datagrams until the session closes.
    def each(& : Bytes ->) : Nil
      while data = read
        yield data
      end
    end

    # Register an asynchronous callback for each incoming datagram.
    def on_datagram(&block : Bytes ->) : self
      @on_datagram = block
      unless @dispatch_started
        @dispatch_started = true
        spawn(name: "WebTransport Datagram Reader #{@session.id}") do
          loop do
            break if @session.closed?
            if data = read_nonblock
              @on_datagram.try(&.call(data))
            else
              sleep 1.millisecond
            end
          end
        end
      end
      self
    end
  end
end
