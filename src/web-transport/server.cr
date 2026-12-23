require "http3"
require "http3/multi_session_server"
require "./error"
require "./security_policy"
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

  # Multi-session WebTransport Server over HTTP/3 (`draft-ietf-webtrans-http3`).
  #
  # Accepts either a block in `.new` (like Crystal's `HTTP::Server.new { |ctx| ... }`)
  # or `#on_session { |session| ... }`, enforces `SecurityPolicy` before dispatching,
  # and tracks active sessions for graceful `drain_all` / `stop`.
  class Server
    getter host : String
    getter port : Int32
    getter security_policy : SecurityPolicy
    getter active_sessions : Hash(UInt64, ServerSession)

    @http3_server : HTTP3::MultiSessionServer
    @on_session : Proc(ServerSession, Nil)?
    @next_session_key : UInt64 = 0_u64

    def initialize(
      @host : String,
      @port : Int32,
      ssl_context : OpenSSL::SSL::Context::Server,
      @security_policy : SecurityPolicy = SecurityPolicy.new,
      fallback_handler : (HTTP::Server::Context ->)? = nil,
      session_timeout : Time::Span = 30.seconds,
      cleanup_interval : Time::Span = 60.seconds,
      &on_session : ServerSession ->
    )
      @on_session = on_session
      @active_sessions = {} of UInt64 => ServerSession
      @http3_server = build_http3_server(ssl_context, fallback_handler, session_timeout, cleanup_interval)
    end

    def initialize(
      @host : String,
      @port : Int32,
      ssl_context : OpenSSL::SSL::Context::Server,
      @security_policy : SecurityPolicy = SecurityPolicy.new,
      fallback_handler : (HTTP::Server::Context ->)? = nil,
      session_timeout : Time::Span = 30.seconds,
      cleanup_interval : Time::Span = 60.seconds,
    )
      @active_sessions = {} of UInt64 => ServerSession
      @http3_server = build_http3_server(ssl_context, fallback_handler, session_timeout, cleanup_interval)
    end

    # Register a handler invoked for each incoming WebTransport session that passes `security_policy`.
    #
    # If the handler does not explicitly call `session.accept` or `session.reject`, the server
    # automatically accepts the session before returning.
    def on_session(&block : ServerSession ->) : self
      @on_session = block
      self
    end

    def listen : Nil
      @http3_server.listen
    end

    def stop : Nil
      @active_sessions.each_value do |session|
        session.close unless session.closed?
      end
      @active_sessions.clear
      @http3_server.stop
    end

    def started? : Bool
      @http3_server.endpoint.started?
    end

    def bound_address : Socket::IPAddress
      @http3_server.endpoint.bound_address
    end

    # Gracefully drain all active WebTransport sessions by sending `DRAIN_WEBTRANSPORT_SESSION`.
    def drain_all : Nil
      @active_sessions.each_value do |session|
        session.drain if session.ready?
      end
    end

    private def build_http3_server(
      ssl_context : OpenSSL::SSL::Context::Server,
      fallback_handler : (HTTP::Server::Context ->)?,
      session_timeout : Time::Span,
      cleanup_interval : Time::Span,
    ) : HTTP3::MultiSessionServer
      http_handler = fallback_handler || ->(ctx : HTTP::Server::Context) do
        ctx.response.status_code = 404
        ctx.response.content_type = "text/plain"
        ctx.response.print "WebTransport endpoint"
      end

      srv = HTTP3::MultiSessionServer.new(
        host: @host,
        port: @port,
        ssl_context: ssl_context,
        handler: http_handler,
        session_timeout: session_timeout,
        cleanup_interval: cleanup_interval
      )

      srv.on_webtransport = ->(h3_wt : HTTP3::WebTransportSession) do
        handle_incoming_session(h3_wt)
        nil
      end

      srv
    end

    private def handle_incoming_session(h3_wt : HTTP3::WebTransportSession) : Nil
      session = ServerSession.new(h3_wt)

      begin
        @security_policy.validate!(session.path, session.headers)
      rescue ex : SecurityError
        session.reject(HTTP::Status::FORBIDDEN, ex.message)
        return
      end

      session_key = (@next_session_key += 1_u64)
      @active_sessions[session_key] = session
      session.on_close do |_info|
        @active_sessions.delete(session_key)
      end

      if handler = @on_session
        handler.call(session)
        if session.rejected?
          @active_sessions.delete(session_key)
        elsif !session.accepted?
          session.accept
        end
      else
        session.accept
      end
    end
  end
end
