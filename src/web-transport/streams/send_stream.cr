require "http3"
require "../error"

module WebTransport
  # W3C `WebTransportSendStream` — the writable half of a `BidirectionalStream` or a
  # send-only unidirectional stream opened via `Session#create_unidirectional_stream`.
  #
  # Implements Crystal's `IO` for idiomatic writes (`write`, `print`, `puts`, `<<`)
  # alongside W3C-aligned `#abort`, `#send_order`, and QUIC VarInt length-prefixed `#send`.
  #
  # ```
  # session.create_unidirectional_stream do |stream|
  #   stream.send("structured message")
  #   stream.write("raw bytes".to_slice)
  # end
  # ```
  class SendStream < IO
    # QUIC stream ID of this send stream.
    getter id : UInt64

    # Optional send-order priority value (`Int64`); higher values indicate higher priority.
    property send_order : Int64?

    @underlying : IO
    @closed : Bool = false
    @fin_sent : Bool = false

    # Creates a new `SendStream` wrapping `underlying` (a `QUIC::Stream` or any `IO`)
    # with optional stream `id` and `send_order`.
    #
    # When `underlying` is a `QUIC::Stream`, `#id` is automatically populated from it.
    #
    # ```
    # io = IO::Memory.new
    # stream = WebTransport::SendStream.new(io, send_order: 1_i64)
    # stream.send("hello")
    # ```
    def initialize(@underlying : IO, @id : UInt64 = 0_u64, @send_order : Int64? = nil)
      if qs = @underlying.as?(QUIC::Stream)
        @id = qs.id
      end
    end

    # Always raises `IO::Error` because `SendStream` is write-only.
    #
    # ```
    # begin
    #   send_stream.read(Bytes.new(16))
    # rescue ex : IO::Error
    #   puts ex.message
    # end
    # ```
    def read(slice : Bytes) : Int32
      raise IO::Error.new("Cannot read from a WebTransport::SendStream")
    end

    # Writes raw bytes from `slice` to the underlying stream.
    #
    # Raises `IO::Error` if the stream has already been closed or finished via `#finish`.
    #
    # ```
    # send_stream.write("hello".to_slice)
    # ```
    def write(slice : Bytes) : Nil
      raise IO::Error.new("WebTransport send stream is closed") if @closed || @fin_sent
      @underlying.write(slice) unless slice.empty?
    end

    # Half-closes the send side by transmitting a QUIC `FIN`, signaling a clean end
    # of stream to the peer.
    #
    # ```
    # send_stream.send("final message")
    # send_stream.finish
    # ```
    def finish : Nil
      return if @fin_sent || @closed
      @fin_sent = true
      if qs = @underlying.as?(QUIC::Stream)
        qs.finish
      end
    end

    # Abruptly resets the send stream (W3C `WritableStream.abort(reason)`) with a
    # 32-bit WebTransport application `error_code` mapped to HTTP/3 error space
    # (`draft-ietf-webtrans-http3` §4.3).
    #
    # ```
    # send_stream.abort(error_code: 42_u32)
    # ```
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

    # Alias for `#abort`. Resets the send stream with `error_code`.
    #
    # ```
    # send_stream.reset(error_code: 1_u32)
    # ```
    def reset(error_code : UInt32 = 0_u32) : Nil
      abort(error_code)
    end

    # Gracefully finishes writing (sending QUIC `FIN`) and marks the stream closed.
    #
    # ```
    # send_stream.close
    # ```
    def close : Nil
      return if @closed
      finish
      @closed = true
    end

    # Returns `true` if `#close` or `#abort` has been called on this stream.
    #
    # ```
    # send_stream.close
    # send_stream.closed? # => true
    # ```
    def closed? : Bool
      @closed
    end

    # Returns `true` if `#finish`, `#close`, or `#abort` has been called on this stream.
    #
    # ```
    # send_stream.finish
    # send_stream.finished_writing? # => true
    # ```
    def finished_writing? : Bool
      @fin_sent || @closed
    end

    # Sends a QUIC VarInt length-prefixed `message` (`String` or `Bytes`) that can be
    # read on the peer with `ReceiveStream#receive`.
    #
    # ```
    # send_stream.send("hello world")
    # send_stream.send(Bytes[0x01, 0x02, 0x03])
    # ```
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

  # Backwards-compatible alias for `SendStream` representing unidirectional send streams.
  #
  # ```
  # stream : WebTransport::UnidirectionalSendStream = session.create_unidirectional_stream
  # stream.send("hello")
  # ```
  alias UnidirectionalSendStream = SendStream
end
