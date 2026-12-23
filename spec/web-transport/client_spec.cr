require "../spec_helper"

describe WebTransport::Options do
  it "initializes with W3C-aligned defaults" do
    opts = WebTransport::Options.new
    opts.allow_pooling?.should be_false
    opts.require_unreliable?.should be_false
    opts.congestion_control.should eq(WebTransport::CongestionControl::Default)
    opts.server_certificate_hashes.should be_nil
    opts.origin.should be_nil
    opts.headers.should be_nil
    opts.verify_mode.should eq(OpenSSL::SSL::VerifyMode::PEER)
    opts.ssl_context.should be_nil
    opts.timeout.should eq(30.seconds)
  end

  it "supports configuring all properties via constructor and setters" do
    headers = HTTP::Headers{"x-token" => "abc"}
    hash = WebTransport::CertificateHash.new("sha-256", Bytes[1_u8, 2_u8, 3_u8])
    ssl_ctx = OpenSSL::SSL::Context::Client.new

    opts = WebTransport::Options.new(
      allow_pooling: true,
      require_unreliable: true,
      congestion_control: WebTransport::CongestionControl::LowLatency,
      server_certificate_hashes: [hash],
      origin: "https://app.example.com",
      headers: headers,
      verify_mode: OpenSSL::SSL::VerifyMode::NONE,
      ssl_context: ssl_ctx,
      timeout: 10.seconds
    )

    opts.allow_pooling?.should be_true
    opts.require_unreliable?.should be_true
    opts.congestion_control.should eq(WebTransport::CongestionControl::LowLatency)
    opts.server_certificate_hashes.try(&.size).should eq(1)
    opts.server_certificate_hashes.try(&.first.algorithm).should eq("sha-256")
    opts.server_certificate_hashes.try(&.first.value).should eq(Bytes[1_u8, 2_u8, 3_u8])
    opts.origin.should eq("https://app.example.com")
    opts.headers.should eq(headers)
    opts.verify_mode.should eq(OpenSSL::SSL::VerifyMode::NONE)
    opts.ssl_context.should eq(ssl_ctx)
    opts.timeout.should eq(10.seconds)

    opts.congestion_control = WebTransport::CongestionControl::Throughput
    opts.allow_pooling = false
    opts.timeout = 5.seconds
    opts.congestion_control.should eq(WebTransport::CongestionControl::Throughput)
    opts.allow_pooling?.should be_false
    opts.timeout.should eq(5.seconds)
  end
end

describe WebTransport::Client do
  it "rejects non-https URL schemes" do
    [
      "http://example.com/wt",
      "ws://example.com/wt",
      "wss://example.com/wt",
      "ftp://example.com/wt",
      "/relative/path",
    ].each do |bad_url|
      expect_raises(ArgumentError, /must use https scheme/) do
        WebTransport::Client.new(bad_url)
      end
    end

    expect_raises(ArgumentError, /must use https scheme/) do
      WebTransport.new("http://example.com/wt")
    end
  end

  it "rejects https URLs missing a host" do
    expect_raises(ArgumentError, /missing host/) do
      WebTransport::Client.new("https:///wt")
    end

    expect_raises(ArgumentError, /missing host/) do
      WebTransport::Client.new(URI.new(scheme: "https", path: "/wt"))
    end
  end
end
