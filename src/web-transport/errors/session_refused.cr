require "./error"

module WebTransport
  # The server does not want the session.
  class SessionRefused < Error
    # The status of the response, like 403 or 404. Nil if there was no response,
    # because the server has too many sessions, or something went wrong there.
    getter status : HTTP::Status?

    # The headers of the response. A redirection, which is never followed, has
    # a `Location`.
    getter headers : HTTP::Headers

    # :nodoc:
    def initialize(@status : HTTP::Status? = nil, @headers : HTTP::Headers = HTTP::Headers.new, cause : Exception? = nil)
      super("The server refused the session#{" with status #{@status.try(&.code)}" if @status}", cause: cause)
    end
  end
end
