require "log"

module WebTransport
  # Structured logger for the `WebTransport` shard.
  Log = ::Log.for(self)

  # Base exception class for all WebTransport errors.
  #
  # Rescue `WebTransport::Error` to handle session, stream, and security failures
  # uniformly.
  #
  # ```
  # begin
  #   WebTransport.new("https://localhost:4433/wt") do |client|
  #     client.datagrams.write("hello")
  #   end
  # rescue ex : WebTransport::Error
  #   STDERR.puts "WebTransport failed: #{ex.message}"
  # end
  # ```
  class Error < Exception
  end

  # Raised when a WebTransport session is rejected, fails to connect, or is closed
  # with an error.
  #
  # ```
  # begin
  #   WebTransport.new("https://localhost:4433/forbidden")
  # rescue ex : WebTransport::SessionError
  #   puts "Session error (code=#{ex.error_code}, status=#{ex.status_code}): #{ex.message}"
  # end
  # ```
  class SessionError < Error
    # Application-level 32-bit WebTransport error code associated with the failure.
    getter error_code : UInt32

    # Human-readable close or rejection reason, if provided.
    getter reason : String

    # HTTP status code returned by the Extended CONNECT handshake, if applicable.
    getter status_code : Int32?

    # Creates a new `SessionError` with `message` and optional `error_code`,
    # `reason`, and HTTP `status_code`.
    #
    # ```
    # err = WebTransport::SessionError.new(
    #   "Session rejected",
    #   error_code: 42_u32,
    #   reason: "maintenance",
    #   status_code: 503,
    # )
    # err.error_code  # => 42_u32
    # err.status_code # => 503
    # ```
    def initialize(message : String, @error_code : UInt32 = 0_u32, @reason : String = "", @status_code : Int32? = nil)
      super(message)
    end
  end

  # Raised when a WebTransport stream is reset, stopped, or violates a framing limit
  # such as `ReceiveStream#max_message_size`.
  #
  # ```
  # begin
  #   stream.receive(max_size: 1024)
  # rescue ex : WebTransport::StreamError
  #   puts "Stream error #{ex.application_error_code}: #{ex.message}"
  # end
  # ```
  class StreamError < Error
    # Application-level 32-bit WebTransport stream error code.
    getter application_error_code : UInt32

    # Creates a new `StreamError` with `message` and an optional 32-bit
    # `application_error_code`.
    #
    # ```
    # err = WebTransport::StreamError.new("Stream reset by peer", application_error_code: 7_u32)
    # err.application_error_code # => 7_u32
    # ```
    def initialize(message : String, @application_error_code : UInt32 = 0_u32)
      super(message)
    end
  end

  # Raised when an incoming WebTransport Extended CONNECT request fails origin,
  # path, or custom validator checks in `SecurityPolicy`.
  #
  # ```
  # policy = WebTransport::SecurityPolicy.new(allowed_origins: ["https://example.com"])
  # begin
  #   policy.validate!("/wt", HTTP::Headers{"origin" => "https://evil.example"})
  # rescue ex : WebTransport::SecurityError
  #   puts "Blocked request: #{ex.message}"
  # end
  # ```
  class SecurityError < Error
  end

  # HTTP/3 error code mappings defined by `draft-ietf-webtrans-http3` Section 4.3.
  #
  # WebTransport application error codes are 32-bit unsigned integers (`0..0xffffffff`)
  # mapped bijectively into a dedicated range of the 62-bit HTTP/3 error code space,
  # skipping reserved GREASE codepoints (`0x1f * N + 0x21`).
  #
  # ```
  # h3_code = WebTransport::ErrorCode.to_http3(42_u32)
  # WebTransport::ErrorCode.from_http3(h3_code) # => 42_u32
  # ```
  module ErrorCode
    # `WT_BUFFERED_STREAM_REJECTED`: stream arrived before its session and the buffer limit was exceeded.
    BUFFERED_STREAM_REJECTED = 0x3994bd84_u64

    # `WT_SESSION_GONE`: stream or datagram references a session that no longer exists.
    SESSION_GONE = 0x170d7b68_u64

    # First HTTP/3 error code reserved for WebTransport application error codes (`draft-ietf-webtrans-http3` §4.3).
    APPLICATION_ERROR_FIRST = 0x52e4a40fa8db_u64

    # Last HTTP/3 error code reserved for WebTransport application error codes (`draft-ietf-webtrans-http3` §4.3).
    APPLICATION_ERROR_LAST = 0x52e5ac983162_u64

    # Maps a 32-bit WebTransport application error code into the HTTP/3 error code space,
    # skipping reserved GREASE codepoints of the form `0x1f * N + 0x21`.
    #
    # ```
    # WebTransport::ErrorCode.to_http3(0_u32)  # => 0x52e4a40fa8db_u64
    # WebTransport::ErrorCode.to_http3(42_u32) # => 0x52e4a40fa906_u64
    # ```
    def self.to_http3(app_error_code : UInt32) : UInt64
      code = app_error_code.to_u64
      APPLICATION_ERROR_FIRST + code + (code // 0x1e_u64)
    end

    # Maps an HTTP/3 error code back to a 32-bit WebTransport application error code.
    #
    # Returns `nil` if `http3_error_code` is outside the WebTransport application error
    # range (`APPLICATION_ERROR_FIRST..APPLICATION_ERROR_LAST`) or is a reserved GREASE codepoint.
    #
    # ```
    # h3_code = WebTransport::ErrorCode.to_http3(100_u32)
    # WebTransport::ErrorCode.from_http3(h3_code) # => 100_u32
    # WebTransport::ErrorCode.from_http3(0_u64)   # => nil
    # ```
    def self.from_http3(http3_error_code : UInt64) : UInt32?
      return nil if http3_error_code < APPLICATION_ERROR_FIRST || http3_error_code > APPLICATION_ERROR_LAST
      return nil if (http3_error_code - 0x21_u64) % 0x1f_u64 == 0_u64

      shifted = http3_error_code - APPLICATION_ERROR_FIRST
      (shifted - (shifted // 0x1f_u64)).to_u32
    end
  end
end
