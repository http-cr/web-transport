require "http/headers"
require "openssl"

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
end
