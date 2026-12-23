require "http3"

module WebTransport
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
end
