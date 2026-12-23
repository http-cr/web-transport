require "http/headers"
require "uri"
require "./error"

module WebTransport
  # Enforces `Origin`, path, and custom authentication policies on incoming WebTransport
  # Extended CONNECT requests (`draft-ietf-webtrans-http3` Section 3.3 / RFC 6454).
  #
  # Supports exact origin matching, wildcard subdomain patterns (such as
  # `"https://*.example.com"`), allowed request paths, mandatory `Origin` enforcement,
  # and an arbitrary validator proc for token or cookie checks.
  #
  # ```
  # policy = WebTransport::SecurityPolicy.new(
  #   allowed_origins: ["https://example.com", "https://*.example.com"],
  #   allowed_paths: ["/wt", "/chat"],
  #   require_origin: true,
  #   validator: ->(_path : String, headers : HTTP::Headers) {
  #     headers["authorization"]?.try(&.starts_with?("Bearer ")) || false
  #   },
  # )
  #
  # policy.allowed?("/wt", HTTP::Headers{
  #   "origin"        => "https://app.example.com",
  #   "authorization" => "Bearer secret",
  # }) # => true
  # ```
  class SecurityPolicy
    # Normalized set of allowed origins (e.g. `"https://example.com"` or `"https://*.example.com"`).
    #
    # When empty, any origin is permitted unless `#require_origin?` is `true`.
    getter allowed_origins : Set(String)

    # Set of allowed request paths (e.g. `"/wt"`, `"/chat"`).
    #
    # When empty, any path is permitted.
    getter allowed_paths : Set(String)

    # When `true`, incoming requests without a non-empty `Origin` header are rejected.
    property? require_origin : Bool

    # Optional custom validator callback `(path, headers) -> Bool` for token, cookie,
    # or custom authorization checks.
    property validator : Proc(String, HTTP::Headers, Bool)?

    # Creates a new `SecurityPolicy` with optional origin allowlist, path allowlist,
    # mandatory `Origin` requirement, and custom `validator` callback.
    #
    # ```
    # policy = WebTransport::SecurityPolicy.new(
    #   allowed_origins: ["https://example.com"],
    #   allowed_paths: ["/wt"],
    #   require_origin: true,
    # )
    # ```
    def initialize(
      allowed_origins : Enumerable(String) = [] of String,
      allowed_paths : Enumerable(String) = [] of String,
      @require_origin : Bool = false,
      @validator : Proc(String, HTTP::Headers, Bool)? = nil,
    )
      @allowed_origins = Set(String).new
      allowed_origins.each { |origin| @allowed_origins.add(normalize_origin(origin)) }
      @allowed_paths = Set(String).new
      allowed_paths.each { |path| @allowed_paths.add(path) }
    end

    # Adds an allowed `origin` (exact or wildcard subdomain such as `"https://*.example.com"`)
    # to the policy and returns `self` for chaining.
    #
    # ```
    # policy = WebTransport::SecurityPolicy.new
    # policy.allow_origin("https://example.com").allow_origin("https://*.example.com")
    # ```
    def allow_origin(origin : String) : self
      @allowed_origins.add(normalize_origin(origin))
      self
    end

    # Adds an allowed request `path` (e.g. `"/wt"`) to the policy and returns `self`
    # for chaining.
    #
    # ```
    # policy = WebTransport::SecurityPolicy.new
    # policy.allow_path("/wt").allow_path("/events")
    # ```
    def allow_path(path : String) : self
      @allowed_paths.add(path)
      self
    end

    # Returns `true` if the incoming CONNECT request for `path` and `headers`
    # satisfies this policy, or `false` otherwise.
    #
    # ```
    # policy = WebTransport::SecurityPolicy.new(allowed_paths: ["/wt"])
    # policy.allowed?("/wt", HTTP::Headers.new)    # => true
    # policy.allowed?("/admin", HTTP::Headers.new) # => false
    # ```
    def allowed?(path : String, headers : HTTP::Headers) : Bool
      validate!(path, headers)
      true
    rescue SecurityError
      false
    end

    # Validates the incoming CONNECT request for `path` and `headers`, raising
    # `WebTransport::SecurityError` if any rule is violated.
    #
    # ```
    # policy = WebTransport::SecurityPolicy.new(require_origin: true)
    # policy.validate!("/wt", HTTP::Headers{"origin" => "https://example.com"})
    # ```
    def validate!(path : String, headers : HTTP::Headers) : Nil
      validate_origin!(headers)
      validate_path!(path)

      if cb = @validator
        unless cb.call(path, headers)
          raise SecurityError.new("Rejected by custom security validator")
        end
      end
    end

    private def validate_origin!(headers : HTTP::Headers) : Nil
      origin = headers["origin"]?

      if @require_origin && (origin.nil? || origin.empty?)
        raise SecurityError.new("Missing Origin header")
      end

      return if @allowed_origins.empty?

      if origin.nil? || origin.empty?
        raise SecurityError.new("Missing Origin header")
      end

      normalized = normalize_origin(origin)
      unless origin_matches?(normalized)
        raise SecurityError.new("Origin not allowed: #{origin}")
      end
    end

    private def validate_path!(path : String) : Nil
      return if @allowed_paths.empty?

      clean_path = path.split('?', 2).first
      unless @allowed_paths.includes?(clean_path) || @allowed_paths.includes?(path)
        raise SecurityError.new("Path not allowed: #{path}")
      end
    end

    private def origin_matches?(normalized : String) : Bool
      origin_uri = parse_origin_uri(normalized)
      return false unless origin_uri

      return true if @allowed_origins.includes?(normalized)

      # Support wildcard subdomain patterns like "https://*.example.com" or "https://*.example.com:8443"
      @allowed_origins.any? do |pattern|
        wildcard_origin_match?(origin_uri, pattern)
      end
    end

    private def parse_origin_uri(origin : String) : URI?
      uri = URI.parse(origin)
      scheme = uri.scheme
      host = uri.host
      return if scheme.nil? || scheme.empty? || host.nil? || host.empty?
      return if uri.user || uri.password || uri.query || uri.fragment
      return unless uri.path.empty?
      uri
    rescue URI::Error
      nil
    end

    private def wildcard_origin_match?(origin_uri : URI, pattern : String) : Bool
      return false unless pattern.includes?("*.")

      # Replace the leading "*." host wildcard with a placeholder label so URI.parse can validate structure
      placeholder = "__wt_wildcard__"
      substituted = pattern.sub("*.", "#{placeholder}.")
      pattern_uri = parse_origin_uri(substituted)
      return false unless pattern_uri

      pattern_host = pattern_uri.host
      return false unless pattern_host && pattern_host.starts_with?("#{placeholder}.")
      return false unless same_scheme_and_port?(origin_uri, pattern_uri)

      origin_host = origin_uri.host
      return false unless origin_host

      suffix = pattern_host.lchop("#{placeholder}.")
      dot_suffix = ".#{suffix}"
      return false unless origin_host.ends_with?(dot_suffix)

      valid_subdomain?(origin_host.rchop(dot_suffix))
    end

    private def same_scheme_and_port?(origin_uri : URI, pattern_uri : URI) : Bool
      origin_scheme = origin_uri.scheme
      pattern_scheme = pattern_uri.scheme
      return false unless origin_scheme && pattern_scheme && origin_scheme == pattern_scheme

      effective_port(origin_uri) == effective_port(pattern_uri)
    end

    private def valid_subdomain?(subdomain : String) : Bool
      return false if subdomain.empty?

      # Validate every subdomain label is a non-empty valid DNS label
      subdomain.split('.').all? do |label|
        !label.empty? && label.matches?(/\A[a-z0-9](?:[a-z0-9-]*[a-z0-9])?\z/)
      end
    end

    private def effective_port(uri : URI) : Int32?
      return uri.port if uri.port
      case uri.scheme
      when "https" then 443
      when "http"  then 80
      end
    end

    private def normalize_origin(origin : String) : String
      origin.strip.downcase.rstrip('/')
    end
  end
end
