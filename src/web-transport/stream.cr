require "http3"
require "./error"

module WebTransport
  # W3C `WebTransportCloseInfo` (https://www.w3.org/TR/webtransport/#dictdef-webtransportcloseinfo).
  struct CloseInfo
    getter close_code : UInt32
    getter reason : String

    def initialize(@close_code : UInt32 = 0_u32, @reason : String = "")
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

    protected def read_exact_from_underlying(underlying : IO, count : Int32) : Bytes
      buf = Bytes.new(count)
      offset = 0
      while offset < count
        n = read_from_underlying(underlying, buf[offset, count - offset])
        raise IO::EOFError.new("Unexpected EOF on WebTransport stream") if n == 0
        offset += n
      end
      buf
    end

    protected def read_varint_from_underlying(underlying : IO) : UInt64?
      first = Bytes.new(1)
      n = read_from_underlying(underlying, first)
      return nil if n == 0

      prefix = (first[0] >> 6) & 0x03_u8
      total_len = case prefix
                  when 0 then 1
                  when 1 then 2
                  when 2 then 4
                  else        8
                  end

      if total_len == 1
        (first[0] & 0x3f_u8).to_u64
      else
        raw = Bytes.new(total_len)
        raw[0] = first[0]
        rem = read_exact_from_underlying(underlying, total_len - 1)
        rem.copy_to(raw[1, total_len - 1])
        HTTP3::VarInt.decode(raw)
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
      write(HTTP3::VarInt.encode(payload.size.to_u64))
      write(payload) unless payload.empty?
    end
  end

  # W3C `WebTransportReceiveStream` (readable half of a bidirectional stream or an incoming unidirectional stream).
  #
  # Implements Crystal's `IO` for idiomatic reads (`read`, `gets`, `gets_to_end`) alongside
  # W3C-aligned `cancel(error_code)` and VarInt-framed `receive`.
  class ReceiveStream < IO
    include StreamHelpers

    getter id : UInt64

    @underlying : IO
    @closed : Bool = false

    def initialize(@underlying : IO, @id : UInt64 = 0_u64)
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
    def receive : Bytes?
      return nil if @closed
      length = read_varint_from_underlying(@underlying)
      return nil unless length
      return Bytes.empty if length == 0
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

    def initialize(underlying : IO, id : UInt64 = 0_u64, send_order : Int64? = nil)
      resolved_id = underlying.is_a?(QUIC::Stream) ? underlying.id : id
      @id = resolved_id
      @readable = ReceiveStream.new(underlying, resolved_id)
      @writable = SendStream.new(underlying, resolved_id, send_order: send_order)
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

    def receive : Bytes?
      @readable.receive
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
        spawn { block.call(stream) }
      end
      self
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
        overhead = HTTP3::VarInt.encode(@session.id // 4_u64).size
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
