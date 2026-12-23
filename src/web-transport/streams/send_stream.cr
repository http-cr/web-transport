require "http3"
require "../error"

module WebTransport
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

  # Backwards-compatible alias for unidirectional send streams.
  alias UnidirectionalSendStream = SendStream
end
