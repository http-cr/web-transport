require "http/headers"
require "openssl"

module WebTransport
  # W3C `WebTransportCongestionControl` ([spec](https://www.w3.org/TR/webtransport/#enumdef-webtransportcongestioncontrol)).
  #
  # Hints the desired congestion control optimization strategy for a `Client` session.
  #
  # ```
  # opts = WebTransport::Options.new(
  #   congestion_control: WebTransport::CongestionControl::LowLatency,
  # )
  # ```
  enum CongestionControl
    # Use the transport's default congestion control strategy.
    Default

    # Optimize for maximum bulk transfer throughput.
    Throughput

    # Optimize for minimal end-to-end latency (e.g., interactive audio/video or gaming).
    LowLatency
  end

  # W3C `WebTransportHash` ([spec](https://www.w3.org/TR/webtransport/#dictdef-webtransporthash)).
  #
  # Represents a cryptographic digest of a server certificate used for certificate
  # pinning via `Options#server_certificate_hashes`.
  #
  # ```
  # digest = Bytes[0xde, 0xad, 0xbe, 0xef]
  # hash = WebTransport::CertificateHash.new(algorithm: "sha-256", value: digest)
  # hash.algorithm # => "sha-256"
  # ```
  struct CertificateHash
    # Hash algorithm name (for example, `"sha-256"`).
    getter algorithm : String

    # Raw digest bytes of the DER-encoded server certificate.
    getter value : Bytes

    # Creates a new `CertificateHash` for `algorithm` and raw digest `value`.
    #
    # ```
    # hash = WebTransport::CertificateHash.new("sha-256", Bytes.new(32, 0_u8))
    # hash.value.size # => 32
    # ```
    def initialize(@algorithm : String, @value : Bytes)
    end
  end

  # W3C `WebTransportOptions` ([spec](https://www.w3.org/TR/webtransport/#dictdef-webtransportoptions)),
  # extended with Crystal TLS and HTTP header configuration.
  #
  # ```
  # opts = WebTransport::Options.new(
  #   allow_pooling: true,
  #   congestion_control: WebTransport::CongestionControl::LowLatency,
  #   origin: "https://app.example.com",
  #   headers: HTTP::Headers{"authorization" => "Bearer token"},
  #   timeout: 15.seconds,
  # )
  # client = WebTransport::Client.new("https://localhost:4433/wt", opts)
  # ```
  struct Options
    # Whether the session may share an underlying HTTP/3 connection with other sessions
    # (`allowPooling` in the W3C specification).
    property? allow_pooling : Bool

    # Whether establishing the session requires unreliable datagram support
    # (`requireUnreliable` in the W3C specification).
    property? require_unreliable : Bool

    # Desired congestion control tuning hint (`congestionControl` in the W3C specification).
    property congestion_control : CongestionControl

    # Optional list of pinned server certificate hashes (`serverCertificateHashes` in the W3C specification).
    property server_certificate_hashes : Array(CertificateHash)?

    # Optional `Origin` header sent with the Extended CONNECT request.
    property origin : String?

    # Optional additional HTTP headers sent with the Extended CONNECT request.
    property headers : HTTP::Headers?

    # OpenSSL peer certificate verification mode (defaults to `OpenSSL::SSL::VerifyMode::PEER`).
    property verify_mode : OpenSSL::SSL::VerifyMode

    # Optional custom `OpenSSL::SSL::Context::Client` for TLS configuration.
    property ssl_context : OpenSSL::SSL::Context::Client?

    # Connection and handshake timeout (defaults to `30.seconds`).
    property timeout : Time::Span

    # Creates a new `Options` struct with the specified WebTransport and TLS settings.
    #
    # ```
    # opts = WebTransport::Options.new(
    #   origin: "https://example.com",
    #   verify_mode: OpenSSL::SSL::VerifyMode::NONE,
    #   timeout: 10.seconds,
    # )
    # opts.timeout # => 10.seconds
    # ```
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
end
