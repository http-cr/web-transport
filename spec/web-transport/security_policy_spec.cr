require "../spec_helper"

describe WebTransport::SecurityPolicy do
  it "allows any request by default" do
    policy = WebTransport::SecurityPolicy.new
    policy.allowed?("/wt", HTTP::Headers.new).should be_true
  end

  it "enforces require_origin when enabled" do
    policy = WebTransport::SecurityPolicy.new(require_origin: true)
    policy.allowed?("/wt", HTTP::Headers.new).should be_false

    headers = HTTP::Headers{"origin" => "https://app.example.com"}
    policy.allowed?("/wt", headers).should be_true
  end

  it "enforces exact and wildcard origin allowlists with case/slash normalization" do
    policy = WebTransport::SecurityPolicy.new
    policy.allow_origin("https://Example.com/")
    policy.allow_origin("https://*.trusted.dev")

    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://example.com"}).should be_true
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://api.trusted.dev"}).should be_true
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://sub.api.trusted.dev"}).should be_true
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://evil.com"}).should be_false
    policy.allowed?("/wt", HTTP::Headers.new).should be_false
  end

  it "rejects wildcard origin bypass attempts" do
    policy = WebTransport::SecurityPolicy.new(
      allowed_origins: ["https://*.trusted.dev"]
    )

    # Query, path, and fragment smuggling
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://evil.com/?x=.trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://evil.com/.trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://evil.com#.trusted.dev"}).should be_false

    # Missing or malformed subdomain labels
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://.trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://..trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://a..trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://eviltrusted.dev"}).should be_false

    # Scheme and port mismatches
    policy.allowed?("/wt", HTTP::Headers{"origin" => "http://api.trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://api.trusted.dev:8443"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://user@.trusted.dev"}).should be_false
  end

  it "validates explicit ports on wildcard origins" do
    policy = WebTransport::SecurityPolicy.new(
      allowed_origins: ["https://*.trusted.dev:8443"]
    )

    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://api.trusted.dev:8443"}).should be_true
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://api.trusted.dev"}).should be_false
    policy.allowed?("/wt", HTTP::Headers{"origin" => "https://api.trusted.dev:9443"}).should be_false
  end

  it "enforces path allowlists ignoring query parameters" do
    policy = WebTransport::SecurityPolicy.new(allowed_paths: ["/chat", "/game"])
    policy.allowed?("/chat", HTTP::Headers.new).should be_true
    policy.allowed?("/chat?room=42", HTTP::Headers.new).should be_true
    policy.allowed?("/admin", HTTP::Headers.new).should be_false
  end

  it "supports custom header validators" do
    policy = WebTransport::SecurityPolicy.new(
      validator: ->(_path : String, headers : HTTP::Headers) { headers["x-auth"]? == "secret" }
    )
    policy.allowed?("/wt", HTTP::Headers{"x-auth" => "secret"}).should be_true
    policy.allowed?("/wt", HTTP::Headers{"x-auth" => "wrong"}).should be_false
  end
end
