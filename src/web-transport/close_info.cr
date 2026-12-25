module WebTransport
  # Why a `Session` is over.
  struct CloseInfo
    # The longest reason, in bytes.
    MAX_REASON_SIZE = 1024

    # What the application gave to `Session#close`, on whichever side it was. 0 if it
    # gave nothing, or if there is an `#error`.
    getter code : UInt32
    # An explanation, from the same source. Peers can send anything.
    getter reason : String
    # Whether it was this side that closed the session.
    getter? local : Bool
    # What broke the session. Nil if either side closed it properly.
    getter error : Exception?

    # Longer reasons are cut off.
    #
    # :nodoc:
    def initialize(@code : UInt32 = 0_u32, reason : String = "", *, @local : Bool = false, @error : Exception? = nil)
      @reason = CloseInfo.truncate(reason.scrub)
    end

    # The longest prefix of *text* that is short enough, and has no partial
    # characters.
    protected def self.truncate(text : String) : String
      return text if text.bytesize <= MAX_REASON_SIZE
      size = MAX_REASON_SIZE
      # Not in front of a continuation byte.
      while text.byte_at(size) & 0xc0 == 0x80
        size -= 1
      end
      text.byte_slice(0, size)
    end

    # Parses the capsule with which the peer closes a session. Raises
    # `HTTP3::StreamError` if it is invalid.
    #
    # :nodoc:
    def self.parse(value : Bytes) : CloseInfo
      raise invalid("a size of #{value.size} bytes") unless 4 <= value.size <= 4 + MAX_REASON_SIZE
      reason = String.new(value + 4)
      raise invalid("a reason that is not UTF-8") unless reason.valid_encoding?
      new(IO::ByteFormat::BigEndian.decode(UInt32, value), reason)
    end

    private def self.invalid(problem) : HTTP3::StreamError
      HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "WT_CLOSE_SESSION with #{problem}")
    end

    # The value of the capsule for the peer.
    #
    # :nodoc:
    def to_slice : Bytes
      value = Bytes.new(4 + @reason.bytesize)
      IO::ByteFormat::BigEndian.encode(@code, value)
      @reason.to_slice.copy_to(value + 4)
      value
    end

    # Whether the session was closed, by either side, and did not break.
    def clean? : Bool
      @error.nil?
    end

    def to_s(io : IO) : Nil
      if error = @error
        return io << "The session broke: " << error.message
      end
      io << (local? ? "The session was closed" : "The peer closed the session") << " with code " << @code
      io << ": " << @reason unless @reason.empty?
    end
  end
end
