require "log"

module WebTransport
  Log = ::Log.for(self)

  # Base exception for all WebTransport errors.
  class Error < Exception
  end

  # Raised when a WebTransport session is rejected, fails to connect, or is closed with an error.
  class SessionError < Error
    getter error_code : UInt32
    getter reason : String
    getter status_code : Int32?

    def initialize(message : String, @error_code : UInt32 = 0_u32, @reason : String = "", @status_code : Int32? = nil)
      super(message)
    end
  end

  # Raised when a WebTransport stream is reset or stopped with an application error code.
  class StreamError < Error
    getter application_error_code : UInt32

    def initialize(message : String, @application_error_code : UInt32 = 0_u32)
      super(message)
    end
  end

  # Raised when a WebTransport request fails origin, path, or security validation.
  class SecurityError < Error
  end

  # HTTP/3 error code mappings defined by draft-ietf-webtrans-http3 Section 4.3.
  module ErrorCode
    # WT_BUFFERED_STREAM_REJECTED: stream arrived before its session and buffer limit was exceeded.
    BUFFERED_STREAM_REJECTED = 0x3994bd84_u64

    # WT_SESSION_GONE: stream or datagram references a session that no longer exists.
    SESSION_GONE = 0x170d7b68_u64

    # Base HTTP/3 error code for WebTransport application error codes (draft-ietf-webtrans-http3 §4.3).
    APPLICATION_ERROR_FIRST = 0x52e4a40fa8db_u64
    APPLICATION_ERROR_LAST  = 0x52e5ac983162_u64

    # Maps a 32-bit WebTransport application error code into the HTTP/3 error code space,
    # skipping reserved GREASE codepoints of the form `0x1f * N + 0x21`.
    def self.to_http3(app_error_code : UInt32) : UInt64
      code = app_error_code.to_u64
      APPLICATION_ERROR_FIRST + code + (code // 0x1e_u64)
    end

    # Maps an HTTP/3 error code back to a 32-bit WebTransport application error code.
    # Returns `nil` if the code is outside the WebTransport application error range or is a GREASE codepoint.
    def self.from_http3(http3_error_code : UInt64) : UInt32?
      return nil if http3_error_code < APPLICATION_ERROR_FIRST || http3_error_code > APPLICATION_ERROR_LAST
      return nil if (http3_error_code - 0x21_u64) % 0x1f_u64 == 0_u64

      shifted = http3_error_code - APPLICATION_ERROR_FIRST
      (shifted - (shifted // 0x1f_u64)).to_u32
    end
  end
end
