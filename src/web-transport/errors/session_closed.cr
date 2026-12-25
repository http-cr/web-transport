require "./error"

module WebTransport
  # The session is over, and everything that belongs to it.
  class SessionClosed < Error
    # Why it is over.
    getter info : CloseInfo

    def initialize(@info : CloseInfo)
      super(@info.to_s, cause: @info.error)
    end
  end
end
