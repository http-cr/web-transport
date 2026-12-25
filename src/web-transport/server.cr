module WebTransport
  # A server for WebTransport sessions, and other requests of HTTP/3 if wanted.
  #
  # ```
  # context = OpenSSL::SSL::Context::Server.new
  # context.certificate_chain = "server.crt"
  # context.private_key = "server.key"
  #
  # server = WebTransport::Server.new(context, origins: WebTransport::OriginPolicy.new({"https://example.com"})) do |request|
  #   session = request.accept
  #   while datagram = session.receive_datagram
  #     session.send_datagram(datagram)
  #   end
  # end
  # server.bind("0.0.0.0", 443)
  # server.listen
  # ```
  #
  # The block is called for every `Request`, on a fiber of its own. When it returns, the
  # session is closed, and when it raises, the session breaks; others are not affected.
  #
  # Only web pages from the server's own host can use it, unless *origins* allows more.
  # See `OriginPolicy`.
  class Server
    @extension : Extension
    @http3 : HTTP3::Server

    # *context* has the certificate. It is changed for HTTP/3, so do not use it for
    # anything else, like HTTPS over TCP.
    #
    # *http* handles ordinary requests. By default they are answered with status 404.
    #
    # Raises `ArgumentError` if *config* contradicts itself.
    def initialize(context : OpenSSL::SSL::Context::Server, *, config : Config = Config.new, origins : OriginPolicy = OriginPolicy.same_host,
                   http : HTTP::Handler | HTTP::Handler::HandlerProc | Nil = nil, &handler : Request ->)
      @extension = Extension.new(config: config, origins: origins, &handler)
      http ||= ->(exchange : HTTP::Server::Context) { exchange.response.respond_with_status(:not_found) }
      @http3 = HTTP3::Server.new(context, http, config: @extension.config.http3, extensions: {@extension})
    end

    def config : Config
      @extension.config
    end

    # Receives connections at the UDP *port* of *host*, a name or an address, or at any
    # port if it is 0. Returns the address. Can be called several times.
    #
    # `"0.0.0.0"` stands for all IPv4 addresses, and `"::"` for all IPv6 addresses.
    def bind(host : String, port : Int32) : Socket::IPAddress
      @http3.bind(host, port)
    end

    # The addresses the server is bound to.
    def addresses : Array(Socket::IPAddress)
      @http3.addresses
    end

    # Handles requests until `#close` is called.
    def listen : Nil
      @http3.listen
    end

    # Whether `#close` was called.
    def closed? : Bool
      @http3.closed?
    end

    # The sessions that are not over.
    def sessions : Array(Session)
      @extension.sessions
    end

    # Stops the server. New sessions are refused. The others are told to end
    # (`Session#draining?`), and closed after *timeout*, by default
    # `HTTP3::Config#drain_timeout`, with *code* and *reason*. Returns when that is done,
    # and the sockets are closed; so do not call it in a handler. Handlers that are still
    # running then are not waited for, but for up to `Config#close_timeout` twice.
    def close(timeout : Time::Span = config.http3.drain_timeout, *, code : UInt32 = 0_u32, reason : String = "") : Nil
      return if closed?
      deadline = Time.instant + timeout
      group = WaitGroup.new(1)
      spawn(name: "WebTransport shutdown") do
        # Has to begin first, so that no new connections come.
        @http3.close(timeout + config.close_timeout * 2)
      ensure
        group.done
      end
      @extension.close(timeout, code: code, reason: reason)
      # Nothing is left of the sessions, but maybe handlers that do not return. Other
      # requests have the same time.
      @http3.close(Math.max(deadline - Time.instant, config.close_timeout))
      group.wait
    end
  end
end
