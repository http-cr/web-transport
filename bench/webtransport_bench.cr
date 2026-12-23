require "benchmark"
require "../src/web-transport"

policy = WebTransport::SecurityPolicy.new(
  allowed_origins: ["https://app.example.com", "https://*.trusted.dev"],
  allowed_paths: ["/wt", "/chat"]
)
headers = HTTP::Headers{"origin" => "https://api.trusted.dev"}

payload = Bytes.new(1024, 0x42_u8)
mem = IO::Memory.new(2048)
stream = WebTransport::BidirectionalStream.new(mem)

Benchmark.ips do |x|
  x.report("ErrorCode.to_http3 + from_http3") do
    h3 = WebTransport::ErrorCode.to_http3(12345_u32)
    WebTransport::ErrorCode.from_http3(h3)
  end

  x.report("SecurityPolicy#allowed? (wildcard)") do
    policy.allowed?("/chat?room=1", headers)
  end

  x.report("BidirectionalStream 1KB send+receive") do
    mem.clear
    stream.send(payload)
    mem.rewind
    stream.receive
  end
end
