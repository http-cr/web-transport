require "http/headers"
require "uri"
require "./error"

module WebTransport
  # Enforces Origin, path, and custom authentication policies on incoming WebTransport
  # Extended CONNECT requests (draft-ietf-webtrans-http3 Section 3.3 / RFC 6454).
  class SecurityPolicy
    # Allowed origins (e.g. `"https://example.com"`). Empty means any origin is permitted
    # unless `require_origin` is set.
    getter allowed_origins : Set(String)

    # Allowed request paths (e.g. `"/wt"`, `"/chat"`). Empty means any path is permitted.
    getter allowed_paths : Set(String)

    # When true, requests without an `Origin` header are rejected.
    property? require_origin : Bool

    # Optional custom validator callback for token/cookie/origin checks.
    property validator : Proc(String, HTTP::Headers, Bool)?

    def initialize(
      allowed_origins : Enumerable(String) = [] of String,
      allowed_paths : Enumerable(String) = [] of String,
      @require_origin : Bool = false,
      @validator : Proc(String, HTTP::Headers, Bool)? = nil,
    )
      @allowed_origins = Set(String).new
      allowed_origins.each { |o| @allowed_origins.add(normalize_origin(o)) }
      @allowed_paths = Set(String).new
      allowed_paths.each { |p| @allowed_paths.add(p) }
    end

    def allow_origin(origin : String) : self
      @allowed_origins.add(normalize_origin(origin))
      self
    end

    def allow_path(path : String) : self
      @allowed_paths.add(path)
      self
    end

    # Returns `true` if the incoming CONNECT request satisfies this policy.
    def allowed?(path : String, headers : HTTP::Headers) : Bool
      validate!(path, headers)
      true
    rescue SecurityError
      false
    end

    # Raises `WebTransport::SecurityError` if the incoming CONNECT request violates this policy.
    def validate!(path : String, headers : HTTP::Headers) : Nil
      origin = headers["origin"]?

      if @require_origin && (origin.nil? || origin.empty?)
        raise SecurityError.new("Missing Origin header")
      end

      unless @allowed_origins.empty?
        if origin.nil? || origin.empty?
          raise SecurityError.new("Missing Origin header")
        end

        normalized = normalize_origin(origin)
        unless origin_matches?(normalized)
          raise SecurityError.new("Origin not allowed: #{origin}")
        end
      end

      unless @allowed_paths.empty?
        clean_path = path.split('?', 2).first
        unless @allowed_paths.includes?(clean_path) || @allowed_paths.includes?(path)
          raise SecurityError.new("Path not allowed: #{path}")
        end
      end

      if cb = @validator
        unless cb.call(path, headers)
          raise SecurityError.new("Rejected by custom security validator")
        end
      end
    end

    private def origin_matches?(normalized : String) : Bool
      return true if @allowed_origins.includes?(normalized)

      # Support simple wildcard subdomain patterns like "https://*.example.com"
      @allowed_origins.any? do |pattern|
        if pattern.includes?("*.")
          prefix, suffix = pattern.split("*.", 2)
          normalized.starts_with?(prefix) && normalized.ends_with?(".#{suffix}")
        else
          false
        end
      end
    end

    private def normalize_origin(origin : String) : String
      origin.strip.downcase.rstrip('/')
    end
  end
end
