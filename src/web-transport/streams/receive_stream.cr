require "http3"
require "../error"
require "./helpers"

module WebTransport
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

  # Backwards-compatible alias for unidirectional receive streams.
  alias UnidirectionalReceiveStream = ReceiveStream
end
