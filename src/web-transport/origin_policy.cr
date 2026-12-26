module WebTransport
  # Decides which web pages may use a `Server`.
  #
  # Browsers let every page connect to every server, and send along where the page is
  # from, in the `Origin` header. It is up to the server to refuse others. Clients
  # that are not browsers need no such protection, because nobody can use them
  # against their will, and need not send an origin. So requests without one are
  # always allowed; **this is no authentication**.
  #
  # ```
  # policy = WebTransport::OriginPolicy.new({"https://example.com", "https://*.example.com"})
  # policy.allows?("https://app.example.com", "api.example.com:4433") # => true
  # policy.allows?("https://evil.example", "api.example.com:4433")    # => false
  # policy.allows?(nil, "api.example.com:4433")                       # => true
  # ```
  #
  # By default, a server allows the pages of its own host:
  #
  # ```
  # policy = WebTransport::OriginPolicy.same_host
  # policy.allows?("https://example.com", "example.com:4433") # => true
  # policy.allows?("https://example.org", "example.com:4433") # => false
  # policy.allows?("http://localhost:8000", "localhost:4433") # => true
  # ```
  #
  # **Without a list of its host names, a server believes any name that the client uses for
  # it.** An attacker can make a name of their own lead to the address of a server, even
  # one in the network of the user that they cannot reach themselves (DNS rebinding), and
  # serve a page at that name. The certificate prevents this, because it is not for that
  # name, but not if the page trusts the certificate by its hash, which is no secret
  # (`serverCertificateHashes`). So with such certificates, or if the certificate is for
  # more names than the server, tell which names it has:
  #
  # ```
  # policy = WebTransport::OriginPolicy.same_host({"example.com", "*.example.com"})
  # policy.allows?("https://www.example.com", "www.example.com:4433")  # => true
  # policy.allows?("https://evil.example", "evil.example:4433")        # => false
  # policy.allows?("https://www.example.com", "shop.example.com:4433") # => false
  # ```
  class OriginPolicy
    # A scheme, a host in lower case, and a port.
    private record Origin, scheme : String, host : String, port : Int32 do
      # Nil if *text* is not the serialization of an origin.
      def self.parse?(text : String) : Origin?
        return unless text.valid_encoding?
        return unless match = text.match(/\A([a-z][a-z0-9+.\-]*):\/\/([a-z0-9_*](?:[a-z0-9_.\-]*[a-z0-9_])?|\[[0-9a-f:.]+\])(?::([0-9]{1,5}))?\z/i)
        scheme = match[1].downcase
        port = match[3]?.try(&.to_i) || URI.default_port(scheme)
        return unless port && port <= 65_535
        new(scheme, match[2].downcase, port)
      end

      # Whether the system of the user serves it, so that nobody on the network can
      # interfere.
      def loopback? : Bool
        host == "localhost" || host.ends_with?(".localhost") || host == "[::1]" || host.matches?(/\A127(?:\.[0-9]{1,3}){3}\z/)
      end

      # Whether this, which can have a wildcard, stands for *other*.
      def covers?(other : Origin) : Bool
        scheme == other.scheme && port == other.port && OriginPolicy.covers?(host, other.host)
      end
    end

    private enum Mode
      SameHost
      Listed
      Everything
    end

    @origins : Array(Origin)
    # The names of the server itself, in lower case. Nil if it does not know them.
    @hosts : Array(String)?

    # Allows pages from *origins*, like `"https://example.com"`, or
    # `"https://*.example.com"` for all subdomains of any depth, but not
    # `example.com` itself. Ports other than the default have to be given.
    #
    # Raises `ArgumentError` if one of them is not an origin.
    def initialize(origins : Enumerable(String))
      @mode = Mode::Listed
      @origins = origins.map { |text| parse(text) }.to_a
    end

    private def initialize(@mode : Mode, @hosts = nil)
      @origins = [] of Origin
    end

    # Allows pages from the host that the client wants to talk to, from any port. The
    # scheme has to be `https`, unless the host is the user's own system.
    #
    # *hosts* are the names and addresses under which the server can be reached, like
    # `"example.com"`, `"*.example.com"` for all subdomains, or `"[::1]"`. Pages of other
    # hosts are not allowed, whatever the client says. Without it, see above.
    #
    # Raises `ArgumentError` if one of *hosts* is something else, like a URL, or if there are
    # none.
    def self.same_host(hosts : Enumerable(String)? = nil) : self
      return new(Mode::SameHost) unless hosts
      hosts = hosts.map { |host| parse_host(host) }.to_a
      raise ArgumentError.new("No hosts") if hosts.empty?
      new(Mode::SameHost, hosts)
    end

    private def self.parse_host(text) : String
      # Has the same syntax as that of an origin.
      origin = Origin.parse?("https://#{text}")
      return origin.host if origin && origin.host == text.downcase && !origin.host.lchop("*.").includes?('*')
      raise ArgumentError.new("Not a host: #{text.inspect}")
    end

    # Allows all pages of all sites. Any of them can then do in the name of a user what
    # the server allows because of where the user's browser is, or because of its
    # cookies.
    def self.any : self
      new(Mode::Everything)
    end

    private def parse(text) : Origin
      origin = Origin.parse?(text)
      return origin if origin && !origin.host.lchop("*.").includes?('*')
      raise ArgumentError.new("Not an origin: #{text.inspect}")
    end

    # Whether *origin*, which is nil if the client sent none, may use the server that
    # it calls *authority*.
    def allows?(origin : String?, authority : String) : Bool
      return true if origin.nil? || @mode.everything?
      return false unless candidate = Origin.parse?(origin)
      return false if candidate.host.includes?('*')
      return @origins.any?(&.covers?(candidate)) if @mode.listed?
      return false unless candidate.scheme == "https" || (candidate.scheme == "http" && candidate.loopback?)
      candidate.host == authority.downcase.sub(/:[0-9]*\z/, "") && own_host?(candidate.host)
    end

    private def own_host?(host) : Bool
      hosts = @hosts
      hosts.nil? || hosts.any? { |own| OriginPolicy.covers?(own, host) }
    end

    # Whether *pattern*, which can have a wildcard, stands for *host*.
    #
    # :nodoc:
    def self.covers?(pattern : String, host : String) : Bool
      pattern.starts_with?("*.") ? host.ends_with?(pattern.lchop('*')) : host == pattern
    end
  end
end
