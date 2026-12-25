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

    @uri : URI

    # :nodoc:
    def initialize(@handler : Extension::Handler, @connect : HTTP3::ConnectRequest)
      @uri = URI.parse(@connect.head.path || "/")
      @protocols = ProtocolList.parse(headers.get?(ProtocolList::AVAILABLE).try(&.join(", ")) || "")
    end

    # The path and query.
    def resource : String
      @connect.head.path || "/"
    end

    def path : String
      @uri.path
    end

    def query_params : URI::Params
      @uri.query_params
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
      !@connect.response.nil?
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
    # already.
    def accept(*, protocol : String? = nil, headers : HTTP::Headers = HTTP::Headers.new) : Session
      headers = headers.dup
      if protocol
        raise ArgumentError.new("The client does not offer #{protocol.inspect}") unless @protocols.includes?(protocol)
        headers[ProtocolList::SELECTED] = ProtocolList.format({protocol})
      end
      headers["Sec-Webtransport-Http3-Draft"] = "draft02" if self.headers["Sec-Webtransport-Http3-Draft02"]?
      @session = @handler.start(@connect.accept(headers), protocol)
    end

    # Rejects the session. Browsers do not tell the page why.
    #
    # Raises `ArgumentError` if *status* is a successful one, and `HTTP3::Error` if the
    # request was answered already.
    def reject(status : HTTP::Status = HTTP::Status::FORBIDDEN, headers : HTTP::Headers = HTTP::Headers.new) : Nil
      @connect.refuse(status, headers)
    end
  end
end
