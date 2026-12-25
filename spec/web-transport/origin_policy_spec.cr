require "../spec_helper"

describe WebTransport::OriginPolicy do
  it "always allows clients that are not browsers" do
    {WebTransport::OriginPolicy.same_host, WebTransport::OriginPolicy.any, WebTransport::OriginPolicy.new([] of String)}.each do |policy|
      policy.allows?(nil, "example.com").should be_true
    end
  end

  describe ".same_host" do
    policy = WebTransport::OriginPolicy.same_host

    {
      {"https://example.com", "example.com"},
      {"https://example.com:8443", "example.com:4433"},
      {"https://EXAMPLE.com", "example.COM:4433"},
      {"http://localhost:3000", "localhost:4433"},
      {"http://app.localhost", "app.localhost:4433"},
      {"http://127.0.0.1:3000", "127.0.0.1:4433"},
      {"http://[::1]:3000", "[::1]:4433"},
      {"https://[2001:db8::1]", "[2001:db8::1]:4433"},
    }.each do |origin, authority|
      it("allows #{origin} at #{authority}") { policy.allows?(origin, authority).should be_true }
    end

    {
      {"https://example.org", "example.com"},
      {"https://www.example.com", "example.com"},
      {"https://example.com", "www.example.com"},
      {"https://example.com.evil.example", "example.com"},
      {"https://evilexample.com", "example.com"},
      {"http://example.com", "example.com"},
      {"http://127.0.0.1.evil.example", "127.0.0.1.evil.example"},
      {"ftp://example.com", "example.com"},
      {"null", "null"},
      {"", ""},
      {"https://", ""},
      {"https://example.com/", "example.com"},
      {"https://example.com/path", "example.com"},
      {"https://user@example.com", "example.com"},
      {"https://example.com, https://evil.example", "example.com"},
      {"https://example.com https://example.com", "example.com"},
      {"https://example.com\n", "example.com"},
      {"https://example.com\\evil.example", "example.com"},
      {"https://example.com:99999", "example.com"},
      {"https://example.com:99999999999999999999", "example.com"},
      {"https://example.com:-1", "example.com"},
      {"https://*", "*"},
      {"https://*.example.com", "*.example.com"},
      {"chrome-extension://example.com", "example.com"},
    }.each do |origin, authority|
      it("does not allow #{origin.inspect} at #{authority}") { policy.allows?(origin, authority).should be_false }
    end
  end

  describe ".same_host with the hosts of the server" do
    policy = WebTransport::OriginPolicy.same_host({"Example.com", "*.example.org", "[::1]", "127.0.0.1"})

    {
      {"https://example.com", "example.com:4433"},
      {"https://EXAMPLE.com:8443", "example.COM"},
      {"https://a.b.example.org", "a.b.example.org"},
      {"http://[::1]:3000", "[::1]:4433"},
      {"http://127.0.0.1:3000", "127.0.0.1:4433"},
    }.each do |origin, authority|
      it("allows #{origin} at #{authority}") { policy.allows?(origin, authority).should be_true }
    end

    {
      # DNS rebinding: the name of the attacker leads to this server.
      {"https://evil.example", "evil.example:4433"},
      {"http://localhost", "localhost:4433"},
      # Its own names, but not the same one.
      {"https://a.example.org", "example.com"},
      {"https://a.example.org", "b.example.org"},
      {"https://example.org", "example.org"},
      {"https://.example.org", ".example.org"},
      {"http://example.com", "example.com"},
      {"https://www.example.com", "www.example.com"},
    }.each do |origin, authority|
      it("does not allow #{origin} at #{authority}") { policy.allows?(origin, authority).should be_false }
    end

    it("allows clients that are not browsers") { policy.allows?(nil, "evil.example").should be_true }

    {"https://example.com", "example.com:4433", "example.com:443", "example.com/", "*", "a.*.example.com", "", "user@example.com", "*.*.example.com"}.each do |host|
      it("does not accept #{host.inspect}") { expect_raises(ArgumentError, "Not a host") { WebTransport::OriginPolicy.same_host({host}) } }
    end

    it "does not accept an empty list" do
      expect_raises(ArgumentError, "No hosts") { WebTransport::OriginPolicy.same_host([] of String) }
    end
  end

  describe ".new" do
    policy = WebTransport::OriginPolicy.new({"https://Example.com:443", "https://*.example.org", "http://dev.example:8080", "https://*.port.example:8443"})

    {"https://example.com", "https://example.com:443", "HTTPS://EXAMPLE.COM", "https://a.example.org", "https://a.b.example.org", "http://dev.example:8080",
     "https://a.port.example:8443"}.each do |origin|
      it("allows #{origin}") { policy.allows?(origin, "server.example").should be_true }
    end

    {"https://example.com:8443", "http://example.com", "https://www.example.com", "https://example.org", "https://.example.org", "https://evilexample.org",
     "https://example.org.evil.example", "https://*.example.org", "http://dev.example", "https://dev.example:8080", "https://a.port.example",
     "https://server.example", "null", "https://example.com:0443x"}.each do |origin|
      it("does not allow #{origin}") { policy.allows?(origin, "server.example").should be_false }
    end

    it "allows nobody by an empty list" do
      WebTransport::OriginPolicy.new([] of String).allows?("https://example.com", "example.com").should be_false
    end

    {"example.com", "https://example.com/", "*", "https://*", "https://a.*.example.com", "https://*example.com", "null", "", "https://example.com:70000"}.each do |origin|
      it("does not accept #{origin.inspect}") { expect_raises(ArgumentError) { WebTransport::OriginPolicy.new({origin}) } }
    end
  end

  it "allows everybody on request" do
    {"https://evil.example", "null", "nonsense"}.each { |origin| WebTransport::OriginPolicy.any.allows?(origin, "example.com").should be_true }
  end
end
