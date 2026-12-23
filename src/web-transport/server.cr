require "http3"
require "http3/multi_session_server"
require "./error"
require "./security_policy"
require "./server_session"

module WebTransport
  # Multi-session WebTransport server over HTTP/3 (`draft-ietf-webtrans-http3`).
  #
  # Accepts either a block in `.new` (like Crystal's `HTTP::Server.new { |ctx| ... }`)
  # or `#on_session { |session| ... }`, enforces `SecurityPolicy` before dispatching,
  # and tracks active sessions for graceful `#drain_all` and `#stop`.
  #
  # ```
  # ssl = OpenSSL::SSL::Context::Server.new
  # ssl.certificate_chain = "cert.pem"
  # ssl.private_key = "key.pem"
  #
  # server = WebTransport::Server.new("0.0.0.0", 4433, ssl) do |session|
  #   session.accept
  #   session.datagrams.on_datagram do |data|
  #     session.datagrams.write(data)
  #   end
  # end
  #
  # server.listen
  # ```
  class Server
    # Hostname or IP address the server binds to.
    getter host : String

    # Configured UDP port the server binds to (`0` requests an ephemeral port).
    getter port : Int32

    # `SecurityPolicy` enforced against every incoming Extended CONNECT request.
    getter security_policy : SecurityPolicy

    # Map of currently active `ServerSession` instances keyed by internal server session ID.
    getter active_sessions : Hash(UInt64, ServerSession)

    @http3_server : HTTP3::MultiSessionServer
    @on_session : Proc(ServerSession, Nil)?
    @next_session_key : UInt64 = 0_u64

    # Creates a new `Server` bound to `host` and `port` using `ssl_context`, registering
    # `on_session` as the handler for incoming WebTransport sessions that pass `security_policy`.
    #
    # Regular non-WebTransport HTTP/3 requests are forwarded to `fallback_handler` if provided
    # (otherwise they receive a `404 Not Found` response).
    #
    # ```
    # server = WebTransport::Server.new("127.0.0.1", 4433, ssl_context) do |session|
    #   session.accept
    #   session.incoming_bidirectional_streams.on_stream do |stream|
    #     if msg = stream.receive
    #       stream.send(msg)
    #     end
    #     stream.finish
    #   end
    # end
    # ```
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

    # Creates a new `Server` bound to `host` and `port` using `ssl_context` without an
    # inline session block. Register a handler via `#on_session` before calling `#listen`,
    # or omit it to auto-accept all sessions permitted by `security_policy`.
    #
    # ```
    # server = WebTransport::Server.new("127.0.0.1", 4433, ssl_context)
    # server.on_session do |session|
    #   session.accept
    # end
    # ```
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

    # Registers a handler invoked for each incoming `ServerSession` that passes
    # `#security_policy`, returning `self`.
    #
    # If the handler does not explicitly call `ServerSession#accept` or
    # `ServerSession#reject`, the server automatically accepts the session when the
    # handler returns.
    #
    # ```
    # server.on_session do |session|
    #   if session.path == "/wt"
    #     session.accept
    #   else
    #     session.reject(HTTP::Status::NOT_FOUND)
    #   end
    # end
    # ```
    def on_session(&block : ServerSession ->) : self
      @on_session = block
      self
    end

    # Starts listening for incoming QUIC/HTTP/3 connections and blocks until `#stop` is called.
    #
    # ```
    # spawn { server.listen }
    # ```
    def listen : Nil
      @http3_server.listen
    end

    # Closes all active WebTransport sessions and stops the underlying HTTP/3 server.
    #
    # ```
    # server.drain_all
    # sleep 1.second
    # server.stop
    # ```
    def stop : Nil
      @active_sessions.each_value do |session|
        session.close unless session.closed?
      end
      @active_sessions.clear
      @http3_server.stop
    end

    # Returns `true` once the underlying QUIC endpoint has bound its socket and started listening.
    #
    # ```
    # spawn { server.listen }
    # until server.started?
    #   sleep 5.milliseconds
    # end
    # ```
    def started? : Bool
      @http3_server.endpoint.started?
    end

    # Returns the local `Socket::IPAddress` the server is bound to (useful when binding to port `0`).
    #
    # ```
    # actual_port = server.bound_address.port
    # puts "Listening on port #{actual_port}"
    # ```
    def bound_address : Socket::IPAddress
      @http3_server.endpoint.bound_address
    end

    # Gracefully drains all ready `active_sessions` by sending a
    # `DRAIN_WEBTRANSPORT_SESSION` capsule (`0x78ae`) to each connected peer.
    #
    # ```
    # server.drain_all
    # ```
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
