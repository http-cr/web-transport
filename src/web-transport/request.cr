module WebTransport
  # A client wants to have a session. Given to the handler of a `Server`, which has
  # to answer with `#accept` or `#reject`.
  #
  # ```
  # server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
  #   next request.reject(:not_found) unless request.path == "/chat"
  #   next request.reject(:unauthorized) unless request.query_params["token"]? == "secret"
  #   session = request.accept
  #   session.send_datagram("welcome".to_slice)
  #   session.wait_closed
  # end
  # ```
  class Request
    # What the client offers to speak in the session, best first.
    getter protocols : Array(String)

    # The path, without the query.
    getter path : String
    @query : String
    # Set by whoever may answer.
    @answered = Atomic(Bool).new(false)

    # Closed when it is a session, or will never be one.
    #
    # :nodoc:
    getter settled = Channel(Nil).new

    # :nodoc:
    getter draft : Draft

    # :nodoc:
    def initialize(@handler : Extension::Handler, @connect : HTTP3::ConnectRequest, @draft)
      # This is not a URI: `//host` is a path like any other.
      @path, _, @query = resource.partition('?')
      @protocols = ProtocolList.parse(headers.get?(ProtocolList::AVAILABLE).try(&.join(", ")) || "")
    end

    # The path and query.
    def resource : String
      @connect.head.path || "/"
    end

    def query_params : URI::Params
      URI::Params.parse(@query)
    end

    # The host and port that the client wants to talk to.
    def authority : String
      @connect.head.authority
    end

    def headers : HTTP::Headers
      @connect.headers
    end

    # Where the web page is from that uses the session. Nil if the client is not a
    # browser. The `OriginPolicy` has allowed it.
    def origin : String?
      headers["Origin"]?
    end

    def remote_address : Socket::IPAddress
      @connect.remote_address
    end

    # Whether the request was accepted or rejected.
    def answered? : Bool
      @answered.get
    end

    # :nodoc:
    def id : UInt64
      @connect.id
    end

    private def answer : Nil
      raise HTTP3::Error.new("The request was answered already") if @answered.swap(true)
    end

    # The session, if the request was accepted.
    #
    # :nodoc:
    getter session : Session?

    # Accepts the session. It ends at the latest when the handler returns.
    #
    # *protocol* is one of `#protocols`, if any suits:
    #
    # ```
    # server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
    #   session = request.accept(protocol: (request.protocols & {"chat-v2", "chat-v1"}.to_a).first?)
    #   session.wait_closed
    # end
    # ```
    #
    # Raises `ArgumentError` if it is not, and `HTTP3::Error` if the request was answered
    # already, also by the server because it is closing.
    def accept(*, protocol : String? = nil, headers : HTTP::Headers = HTTP::Headers.new) : Session
      headers = headers.dup
      if protocol
        raise ArgumentError.new("The client does not offer #{protocol.inspect}") unless @protocols.includes?(protocol)
        headers[ProtocolList::SELECTED] = ProtocolList.format({protocol})
      end
      answer
      headers["Sec-Webtransport-Http3-Draft"] = "draft02" if self.headers["Sec-Webtransport-Http3-Draft02"]?
      @session = @handler.start(@connect.accept(headers), protocol, @draft)
    end

    # Rejects the session. Browsers do not tell the page why.
    #
    # Raises `ArgumentError` if *status* is a successful one, and `HTTP3::Error` if the
    # request was answered already.
    def reject(status : HTTP::Status = HTTP::Status::FORBIDDEN, headers : HTTP::Headers = HTTP::Headers.new) : Nil
      raise ArgumentError.new("Neither an error nor a redirection: #{status}") if status.success? || status.informational?
      answer
      @connect.refuse(status, headers)
    end

    # Same, but does nothing if the request was answered.
    #
    # :nodoc:
    def reject?(status : HTTP::Status) : Nil
      @connect.refuse(status) unless @answered.swap(true)
    end

    # Rejects the request instead of the handler, which has not answered in time. If it is
    # doing so now, waits for that.
    #
    # :nodoc:
    def expire : Nil
      if @answered.swap(true)
        settled.receive?
      else
        begin
          @connect.refuse(:service_unavailable)
        ensure
          @handler.release(id)
        end
      end
    rescue error : IO::Error
      Log.debug(exception: error) { "Cannot tell a client that the server is closing" }
    end
  end
end
