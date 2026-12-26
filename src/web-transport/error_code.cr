module WebTransport
  # Error codes on the wire. Those that applications give to `Stream#reset` and
  # `Stream#stop_sending` have 32 bits, and are mapped to a range of the codes of
  # HTTP/3 (draft-ietf-webtrans-http3 section 4.4).
  #
  # ```
  # WebTransport::ErrorCode.to_http3(42_u32)               # => 0x52e4a40fa906_u64
  # WebTransport::ErrorCode.from_http3(0x52e4a40fa906_u64) # => 42_u32
  # WebTransport::ErrorCode.from_http3(0x100_u64)          # => nil
  # ```
  module ErrorCode
    # There is no session that the stream could belong to.
    BUFFERED_STREAM_REJECTED = 0x3994bd84_u64
    # The session of the stream is over.
    SESSION_GONE = 0x170d7b68_u64
    # The server chose an application protocol that the client did not offer.
    ALPN_ERROR = 0x0817b3dd_u64
    # The peer has exceeded a limit of the session, or set an impossible one.
    FLOW_CONTROL_ERROR = 0x045d4487_u64
    # The peer offers WebTransport, but not all that it needs.
    REQUIREMENTS_NOT_MET = 0x212c0d48_u64

    private FIRST = 0x52e4a40fa8db_u64
    private LAST  = 0x52e5ac983162_u64

    # The code of HTTP/3 for *code* of an application.
    def self.to_http3(code : UInt32) : UInt64
      # One in 31 codes is reserved by HTTP/3.
      FIRST + code + code // 0x1e
    end

    # The code of an application for *code* of HTTP/3. Nil if it is not one of an
    # application.
    def self.from_http3(code : UInt64) : UInt32?
      return unless FIRST <= code <= LAST
      return if (code - 0x21) % 0x1f == 0
      shifted = code - FIRST
      (shifted - shifted // 0x1f).to_u32
    end

    # :nodoc:
    def self.describe(code : UInt64) : String
      case code
      when BUFFERED_STREAM_REJECTED then "WT_BUFFERED_STREAM_REJECTED"
      when SESSION_GONE             then "WT_SESSION_GONE"
      when ALPN_ERROR               then "WT_ALPN_ERROR"
      when FLOW_CONTROL_ERROR       then "WT_FLOW_CONTROL_ERROR"
      when REQUIREMENTS_NOT_MET     then "WT_REQUIREMENTS_NOT_MET"
      else                               from_http3(code).try(&.to_s) || HTTP3::ErrorCode.from_value?(code).try(&.to_s) || "0x#{code.to_s(16)}"
      end
    end
  end
end
