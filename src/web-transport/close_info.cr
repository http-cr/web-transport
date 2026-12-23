module WebTransport
  # W3C `WebTransportCloseInfo` ([spec](https://www.w3.org/TR/webtransport/#dictdef-webtransportcloseinfo)).
  #
  # Carries the 32-bit application `close_code` and UTF-8 `reason` transmitted in a
  # `CLOSE_WEBTRANSPORT_SESSION` capsule (`0x2843`).
  #
  # ```
  # info = WebTransport::CloseInfo.new(close_code: 1000_u32, reason: "normal shutdown")
  # session.close(info)
  # ```
  struct CloseInfo
    # Maximum UTF-8 byte length for the close reason per `draft-ietf-webtrans-http3` Section 5.
    MAX_REASON_BYTES = 1024

    # Application-defined 32-bit close code (defaults to `0_u32`).
    getter close_code : UInt32

    # Human-readable UTF-8 close reason (at most `MAX_REASON_BYTES` bytes).
    getter reason : String

    # Creates a new `CloseInfo` with `close_code` and `reason`.
    #
    # Raises `ArgumentError` if `reason.bytesize` exceeds `MAX_REASON_BYTES` (1024 bytes).
    #
    # ```
    # info = WebTransport::CloseInfo.new(close_code: 0_u32, reason: "done")
    # info.close_code # => 0_u32
    # info.reason     # => "done"
    # ```
    def initialize(@close_code : UInt32 = 0_u32, @reason : String = "")
      if @reason.bytesize > MAX_REASON_BYTES
        raise ArgumentError.new("WebTransport close reason exceeds #{MAX_REASON_BYTES} bytes (got #{@reason.bytesize})")
      end
    end
  end
end
