require "uri"
require "http3"
require "http3/client"
require "./error"
require "./session"

module WebTransport
  # W3C `WebTransportCongestionControl` (https://www.w3.org/TR/webtransport/#enumdef-webtransportcongestioncontrol).
  enum CongestionControl
    Default
    Throughput
    LowLatency
  end

  # W3C `WebTransportHash` (https://www.w3.org/TR/webtransport/#dictdef-webtransporthash).
  struct CertificateHash
    getter algorithm : String
    getter value : Bytes

    def initialize(@algorithm : String, @value : Bytes)
    end
  end

  # W3C `WebTransportOptions` (https://www.w3.org/TR/webtransport/#dictdef-webtransportoptions),
  # extended with Crystal TLS and header options.
  struct Options
    property? allow_pooling : Bool
    property? require_unreliable : Bool
    property congestion_control : CongestionControl
    property server_certificate_hashes : Array(CertificateHash)?
    property origin : String?
    property headers : HTTP::Headers?
    property verify_mode : OpenSSL::SSL::VerifyMode
    property ssl_context : OpenSSL::SSL::Context::Client?
    property timeout : Time::Span

    def initialize(
      @allow_pooling : Bool = false,
      @require_unreliable : Bool = false,
      @congestion_control : CongestionControl = CongestionControl::Default,
      @server_certificate_hashes : Array(CertificateHash)? = nil,
      @origin : String? = nil,
      @headers : HTTP::Headers? = nil,
      @verify_mode : OpenSSL::SSL::VerifyMode = OpenSSL::SSL::VerifyMode::PEER,
      @ssl_context : OpenSSL::SSL::Context::Client? = nil,
      @timeout : Time::Span = 30.seconds,
    )
    end
  end

  # Browser-aligned `WebTransport` client (`new WebTransport(url, options)`).
  #
  # Inherits the full `WebTransport::Session` interface (`datagrams`, `create_bidirectional_stream`,
  # `create_unidirectional_stream`, `incoming_bidirectional_streams`, `incoming_unidirectional_streams`,
  # `ready?`, `closed?`, `draining?`, `wait_closed`, `close`, `stats`).
  class Client < Session
    getter url : URI
    getter options : Options

    @http3_client : HTTP3::Client
    @owns_http3_client : Bool

    def self.new(url : String | URI, options : Options = Options.new, &)
      client = new(url, options)
      begin
        yield client
      ensure
        client.close
      end
    end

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

    # Open an additional pooled WebTransport session sharing this client's HTTP/3 connection
    # (equivalent to `new WebTransport(url, { allowPooling: true })` to the same origin).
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

  # Browser-aligned constructor: `WebTransport.new("https://host:port/path", ...)`
  def self.new(url : String | URI, options : Options = Options.new) : Client
    Client.new(url, options)
  end

  def self.new(url : String | URI, options : Options = Options.new, &)
    Client.new(url, options) { |client| yield client }
  end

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
