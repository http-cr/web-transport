module WebTransport
  # W3C `WebTransportCloseInfo` (https://www.w3.org/TR/webtransport/#dictdef-webtransportcloseinfo).
  struct CloseInfo
    # Maximum UTF-8 byte length for the close reason per draft-ietf-webtrans-http3 Section 5.
    MAX_REASON_BYTES = 1024

    getter close_code : UInt32
    getter reason : String

    def initialize(@close_code : UInt32 = 0_u32, @reason : String = "")
      if @reason.bytesize > MAX_REASON_BYTES
        raise ArgumentError.new("WebTransport close reason exceeds #{MAX_REASON_BYTES} bytes (got #{@reason.bytesize})")
      end
    end
  end
end
