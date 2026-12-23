require "http3"
require "./session"

module WebTransport
  # Server-side WebTransport session sharing the exact same W3C-aligned `Session` interface
  # (`datagrams`, `create_bidirectional_stream`, `incoming_bidirectional_streams`, etc.)
  # plus explicit `accept` / `reject` handshake control.
  class ServerSession < Session
    getter? accepted : Bool = false
    getter? rejected : Bool = false

    def initialize(http3_session : HTTP3::WebTransportSession)
      super(http3_session, State::Connecting)
    end

    # Accept the WebTransport CONNECT request (sends 200 OK) and begin capsule processing.
    def accept(headers : HTTP::Headers? = nil) : Nil
      return if @accepted || @rejected
      @accepted = true
      @state = State::Connected
      @http3_session.accept(headers)
      start_capsule_loop
    end

    # Reject the WebTransport CONNECT request with an HTTP error status (default 403 Forbidden).
    def reject(status : Int32 | HTTP::Status = HTTP::Status::FORBIDDEN, reason : String? = nil) : Nil
      return if @accepted || @rejected
      @rejected = true
      @state = State::Closed
      code = status.is_a?(HTTP::Status) ? status.code : status
      @http3_session.reject(code, reason)
    end
  end
end
