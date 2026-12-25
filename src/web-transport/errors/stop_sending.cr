require "./error"

module WebTransport
  # The peer does not want to receive any more of the stream
  # (`Stream#stop_sending`).
  class StopSending < Error
    # The code that the application of the peer gave. Nil if it was not the
    # application that gave up.
    getter code : UInt32?

    # The code on the wire, which is an error of HTTP/3 or WebTransport if there is
    # no `#code`.
    getter http3_code : UInt64

    def initialize(@http3_code : UInt64)
      @code = ErrorCode.from_http3(@http3_code)
      super("The peer stopped reading the stream with code #{ErrorCode.describe(@http3_code)}")
    end
  end
end
