require "http3"
require "./session"

module WebTransport
  # Server-side WebTransport session sharing the exact same W3C-aligned `Session` interface
  # (`#datagrams`, `#create_bidirectional_stream`, `#incoming_bidirectional_streams`, etc.)
  # plus explicit `#accept` and `#reject` handshake control.
  #
  # Instances are yielded to the `Server` session handler in `Session::State::Connecting`.
  #
  # ```
  # server.on_session do |session|
  #   if session.headers["x-api-key"]? == "secret"
  #     session.accept
  #     session.datagrams.on_datagram { |data| session.datagrams.write(data) }
  #   else
  #     session.reject(HTTP::Status::UNAUTHORIZED, "Invalid API key")
  #   end
  # end
  # ```
  class ServerSession < Session
    # Returns `true` if `#accept` has been called on this session.
    getter? accepted : Bool = false

    # Returns `true` if `#reject` has been called on this session.
    getter? rejected : Bool = false

    # Wraps an incoming `HTTP3::WebTransportSession` in `State::Connecting`.
    #
    # Normally created internally by `WebTransport::Server`.
    #
    # ```
    # session = WebTransport::ServerSession.new(http3_wt_session)
    # session.accept
    # ```
    def initialize(http3_session : HTTP3::WebTransportSession)
      super(http3_session, State::Connecting)
    end

    # Accepts the incoming WebTransport Extended CONNECT request (sending `200 OK`
    # with optional response `headers`), transitions to `State::Connected`, and starts
    # capsule processing.
    #
    # Has no effect if the session was already accepted or rejected.
    #
    # ```
    # session.accept(HTTP::Headers{"sec-webtransport-http3-draft" => "draft02"})
    # ```
    def accept(headers : HTTP::Headers? = nil) : Nil
      return if @accepted || @rejected
      @accepted = true
      @state = State::Connected
      @http3_session.accept(headers)
      start_capsule_loop
    end

    # Rejects the incoming WebTransport Extended CONNECT request with an HTTP error
    # `status` (defaulting to `HTTP::Status::FORBIDDEN`) and an optional `reason` body,
    # transitioning the session to `State::Closed`.
    #
    # Has no effect if the session was already accepted or rejected.
    #
    # ```
    # session.reject(HTTP::Status::UNAUTHORIZED, "Missing credentials")
    # ```
    def reject(status : Int32 | HTTP::Status = HTTP::Status::FORBIDDEN, reason : String? = nil) : Nil
      return if @accepted || @rejected
      @rejected = true
      @state = State::Closed
      code = status.is_a?(HTTP::Status) ? status.code : status
      @http3_session.reject(code, reason)
    end
  end
end
