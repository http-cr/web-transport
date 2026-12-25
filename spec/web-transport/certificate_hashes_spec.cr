require "../spec_helper"

private def objection(name, now = Time.utc(2026, 1, 10)) : String?
  der = Fixtures.der(name)
  WebTransport::CertificateHashes.new({Digest::SHA256.digest(der)}).objection(QUIC::Certificate.new(der), now)
end

# The certificates are valid from the beginning of 2026 for two weeks.
describe WebTransport::CertificateHashes do
  it "trusts certificates that satisfy all conditions" do
    objection("pinned-good").should be_nil
    objection("pinned-good", Time.utc(2026, 1, 1)).should be_nil
    objection("pinned-good", Time.utc(2026, 1, 15)).should be_nil
  end

  it "needs the hash" do
    der = Fixtures.der("pinned-good")
    hashes = WebTransport::CertificateHashes.new({Digest::SHA256.digest(der[1..]), Bytes.new(32)})
    hashes.objection(QUIC::Certificate.new(der), Time.utc(2026, 1, 10)).to_s.should contain "none of the hashes"
  end

  {
    "a certificate for more than two weeks" => {"pinned-long", "two weeks"},
    "an RSA key"                            => {"pinned-rsa", "P-256"},
    "another curve"                         => {"pinned-p384", "P-256"},
    "an old version"                        => {"pinned-v1", "version 3"},
  }.each do |description, (name, message)|
    it("does not trust #{description}") { objection(name).to_s.should contain message }
  end

  it "does not trust certificates that are not valid now" do
    objection("pinned-good", Time.utc(2025, 12, 31, 23, 59, 59)).to_s.should contain "not valid now"
    objection("pinned-good", Time.utc(2026, 1, 15, 0, 0, 1)).to_s.should contain "not valid now"
  end

  it "says in the log what is wrong" do
    der = Fixtures.der("pinned-rsa")
    hashes = WebTransport::CertificateHashes.new({Digest::SHA256.digest(der)})
    Log.capture("web-transport") do |logs|
      hashes.trust?(QUIC::Certificate.new(der)).should be_false
      logs.check(:warn, /P-256/)
    end
  end
end
