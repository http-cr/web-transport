require "uri"
require "http3"
require "http3/client"
require "./error"
require "./options"
require "./session"

module WebTransport
  # Browser-aligned `WebTransport` client (`new WebTransport(url, options)`).
  #
  # Inherits the full `WebTransport::Session` interface (`#datagrams`,
  # `#create_bidirectional_stream`, `#create_unidirectional_stream`,
  # `#incoming_bidirectional_streams`, `#incoming_unidirectional_streams`,
  # `#ready?`, `#closed?`, `#draining?`, `#wait_closed`, `#close`, `#stats`).
  #
  # ```
  # WebTransport::Client.new("https://localhost:4433/wt") do |client|
  #   client.datagrams.write("hello")
  #   client.create_bidirectional_stream do |stream|
  #     stream.send("ping")
  #     puts String.new(stream.receive.not_nil!)
  #   end
  # end
  # ```
  class Client < Session
    # Parsed `https://` target `URI` for this WebTransport session.
    getter url : URI

    # Configuration `Options` used to establish this client session.
    getter options : Options

    @http3_client : HTTP3::Client
    @owns_http3_client : Bool

    # Connects to `url` with `options`, yields the `Client` to the block, and
    # guarantees `#close` is called when the block exits.
    #
    # ```
    # opts = WebTransport::Options.new(origin: "https://example.com")
    # WebTransport::Client.new("https://localhost:4433/wt", opts) do |client|
    #   client.datagrams.write("hello")
    # end
    # ```
    def self.new(url : String | URI, options : Options = Options.new, &)
      client = new(url, options)
      begin
        yield client
      ensure
        client.close
      end
    end

    # Connects to `url` using keyword options, yields the `Client` to the block,
    # and guarantees `#close` is called when the block exits.
    #
    # ```
    # WebTransport::Client.new(
    #   "https://localhost:4433/wt",
    #   origin: "https://example.com",
    #   timeout: 10.seconds,
    # ) do |client|
    #   client.datagrams.write("hello")
    # end
    # ```
    def self.new(
      url : String | URI,
      *,
      allow_pooling : Bool = false,
      require_unreliable : Bool = false,
      congestion_control : CongestionControl = CongestionControl::Default,
      origin : String? = nil,
      headers : HTTP::Headers? = nil,
      verify_mode : OpenSSL::SSL::VerifyMode = OpenSSL::SSL::VerifyMode::PEER,
      ssl_context : OpenSSL::SSL::Context::Client? = nil,
      timeout : Time::Span = 30.seconds,
      &
    )
      opts = Options.new(
        allow_pooling: allow_pooling,
        require_unreliable: require_unreliable,
        congestion_control: congestion_control,
        origin: origin,
        headers: headers,
        verify_mode: verify_mode,
        ssl_context: ssl_context,
        timeout: timeout
      )
      client = new(url, opts)
      begin
        yield client
      ensure
        client.close
      end
    end

    # Connects a new WebTransport client session to `url` using `options`.
    #
    # Optionally reuses an existing `http3_client` connection (used internally by
    # `#open_session` for pooled sessions). Raises `ArgumentError` if `url` does
    # not use the `https` scheme or is missing a host, and `SessionError` if the
    # Extended CONNECT handshake fails.
    #
    # ```
    # client = WebTransport::Client.new("https://localhost:4433/wt")
    # begin
    #   client.datagrams.write("ping")
    # ensure
    #   client.close
    # end
    # ```
    def initialize(
      url : String | URI,
      @options : Options = Options.new,
      http3_client : HTTP3::Client? = nil,
    )
      @url = url.is_a?(URI) ? url : URI.parse(url)
      unless @url.scheme == "https"
        raise ArgumentError.new("WebTransport URL must use https scheme: #{url}")
      end
      host = @url.host.try(&.presence) || raise ArgumentError.new("WebTransport URL missing host: #{url}")
      port = @url.port || 443

      if existing = http3_client
        @http3_client = existing
        @owns_http3_client = false
      else
        @http3_client = HTTP3::Client.new(
          host: host,
          port: port,
          tls: true,
          verify_mode: @options.verify_mode,
          ssl_context: @options.ssl_context,
          timeout: @options.timeout
        )
        @owns_http3_client = true
      end

      req_headers = HTTP::Headers.new
      if hdrs = @options.headers
        hdrs.each do |name, values|
          values.each { |v| req_headers.add(name.downcase, v) }
        end
      end
      if origin = @options.origin
        req_headers["origin"] = origin unless req_headers.has_key?("origin")
      end

      begin
        h3_wt = @http3_client.connect_webtransport(@url.request_target, req_headers)
      rescue ex : HTTP3::Exception
        @http3_client.close if @owns_http3_client
        raise SessionError.new(ex.message || "WebTransport CONNECT failed")
      end

      super(h3_wt, State::Connected)
    end

    # Opens an additional pooled WebTransport session sharing this client's underlying
    # HTTP/3 connection (equivalent to `new WebTransport(url, { allowPooling: true })`
    # to the same origin).
    #
    # Closing a pooled session does not close the shared HTTP/3 connection owned by
    # the parent `Client`.
    #
    # ```
    # WebTransport.new("https://localhost:4433/control") do |control|
    #   media = control.open_session("/media")
    #   media.datagrams.write("frame-1")
    #   media.close
    # end
    # ```
    def open_session(path : String, origin : String? = @options.origin, headers : HTTP::Headers? = nil) : Client
      pooled_uri = URI.new(
        scheme: @url.scheme,
        host: @url.host,
        port: @url.port,
        path: path
      )
      pooled_opts = Options.new(
        allow_pooling: true,
        origin: origin,
        headers: headers,
        verify_mode: @options.verify_mode,
        ssl_context: @options.ssl_context,
        timeout: @options.timeout
      )
      Client.new(pooled_uri, pooled_opts, http3_client: @http3_client)
    end

    # Closes the WebTransport session with `close_code` and `reason` by sending a
    # `CLOSE_WEBTRANSPORT_SESSION` capsule, and tears down the underlying HTTP/3
    # client if owned by this instance.
    #
    # ```
    # client.close(close_code: 0_u32, reason: "goodbye")
    # ```
    def close(close_code : UInt32 = 0_u32, reason : String = "") : Nil
      was_closed = closed?
      super(close_code: close_code, reason: reason)
      if @owns_http3_client
        # Allow the QUIC transport loop to flush the CLOSE_WEBTRANSPORT_SESSION capsule
        # before sending CONNECTION_CLOSE and tearing down the underlying socket.
        sleep 10.milliseconds unless was_closed
        @http3_client.close
      end
    end
  end

  # Browser-aligned constructor: connects a `Client` to `url` with `options`.
  #
  # ```
  # client = WebTransport.new("https://localhost:4433/wt")
  # client.datagrams.write("hello")
  # client.close
  # ```
  def self.new(url : String | URI, options : Options = Options.new) : Client
    Client.new(url, options)
  end

  # Connects a `Client` to `url` with `options`, yields it to the block, and
  # automatically closes the session when the block exits.
  #
  # ```
  # opts = WebTransport::Options.new(timeout: 15.seconds)
  # WebTransport.new("https://localhost:4433/wt", opts) do |client|
  #   client.datagrams.write("hello")
  # end
  # ```
  def self.new(url : String | URI, options : Options = Options.new, &)
    Client.new(url, options) { |client| yield client }
  end

  # Connects a `Client` to `url` using keyword options.
  #
  # ```
  # client = WebTransport.new(
  #   "https://localhost:4433/wt",
  #   origin: "https://example.com",
  #   congestion_control: WebTransport::CongestionControl::LowLatency,
  # )
  # client.close
  # ```
  def self.new(
    url : String | URI,
    *,
    allow_pooling : Bool = false,
    require_unreliable : Bool = false,
    congestion_control : CongestionControl = CongestionControl::Default,
    origin : String? = nil,
    headers : HTTP::Headers? = nil,
    verify_mode : OpenSSL::SSL::VerifyMode = OpenSSL::SSL::VerifyMode::PEER,
    ssl_context : OpenSSL::SSL::Context::Client? = nil,
    timeout : Time::Span = 30.seconds,
  ) : Client
    opts = Options.new(
      allow_pooling: allow_pooling,
      require_unreliable: require_unreliable,
      congestion_control: congestion_control,
      origin: origin,
      headers: headers,
      verify_mode: verify_mode,
      ssl_context: ssl_context,
      timeout: timeout
    )
    Client.new(url, opts)
  end

  # Connects a `Client` to `url` using keyword options, yields it to the block,
  # and automatically closes the session when the block exits.
  #
  # ```
  # WebTransport.new(
  #   "https://localhost:4433/wt",
  #   origin: "https://example.com",
  #   verify_mode: OpenSSL::SSL::VerifyMode::NONE,
  # ) do |client|
  #   client.datagrams.write("hello")
  # end
  # ```
  def self.new(
    url : String | URI,
    *,
    allow_pooling : Bool = false,
    require_unreliable : Bool = false,
    congestion_control : CongestionControl = CongestionControl::Default,
    origin : String? = nil,
    headers : HTTP::Headers? = nil,
    verify_mode : OpenSSL::SSL::VerifyMode = OpenSSL::SSL::VerifyMode::PEER,
    ssl_context : OpenSSL::SSL::Context::Client? = nil,
    timeout : Time::Span = 30.seconds,
    &
  )
    Client.new(
      url,
      allow_pooling: allow_pooling,
      require_unreliable: require_unreliable,
      congestion_control: congestion_control,
      origin: origin,
      headers: headers,
      verify_mode: verify_mode,
      ssl_context: ssl_context,
      timeout: timeout
    ) { |client| yield client }
  end
end
