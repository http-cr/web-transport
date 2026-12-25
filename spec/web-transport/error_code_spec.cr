require "../spec_helper"

describe WebTransport::ErrorCode do
  # From the draft: 0x52e4a40fa8db is the first, and 0x52e5ac983162 the last.
  {0_u32 => 0x52e4a40fa8db_u64, 29_u32 => 0x52e4a40fa8f8_u64, 30_u32 => 0x52e4a40fa8fa_u64, 255_u32 => 0x52e4a40fa9e2_u64,
   UInt32::MAX => 0x52e5ac983162_u64}.each do |code, http3|
    it "maps #{code} in both directions" do
      WebTransport::ErrorCode.to_http3(code).should eq http3
      WebTransport::ErrorCode.from_http3(http3).should eq code
    end
  end

  it "maps all codes to different ones that are not reserved" do
    previous = 0_u64
    {0_u32..1000_u32, (UInt32::MAX - 1000)..UInt32::MAX}.each do |codes|
      codes.each do |code|
        http3 = WebTransport::ErrorCode.to_http3(code)
        http3.should be > previous
        ((http3 - 0x21) % 0x1f).should_not eq 0
        WebTransport::ErrorCode.from_http3(http3).should eq code
        previous = http3
      end
    end
  end

  it "does not map others" do
    {0_u64, 0x10c_u64, 0x52e4a40fa8da_u64, 0x52e4a40fa8f9_u64, 0x52e5ac983163_u64, UInt64::MAX}.each do |code|
      WebTransport::ErrorCode.from_http3(code).should be_nil
    end
  end

  it "has a name in messages" do
    {
          0x3994bd84_u64 => "WT_BUFFERED_STREAM_REJECTED",
          0x170d7b68_u64 => "WT_SESSION_GONE",
          0x0817b3dd_u64 => "WT_ALPN_ERROR",
               0x10c_u64 => "RequestCancelled",
      0x52e4a40fa906_u64 => "42",
            0xabcdef_u64 => "0xabcdef",
    }.each { |code, name| WebTransport::StreamReset.new(code).message.to_s.should end_with "code #{name}" }
  end
end
