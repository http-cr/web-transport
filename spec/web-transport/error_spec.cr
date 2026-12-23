require "../spec_helper"

describe WebTransport::ErrorCode do
  it "defines draft-ietf-webtrans-http3 protocol error constants" do
    WebTransport::ErrorCode::BUFFERED_STREAM_REJECTED.should eq(0x3994bd84_u64)
    WebTransport::ErrorCode::SESSION_GONE.should eq(0x170d7b68_u64)
    WebTransport::ErrorCode::APPLICATION_ERROR_FIRST.should eq(0x52e4a40fa8db_u64)
    WebTransport::ErrorCode::APPLICATION_ERROR_LAST.should eq(0x52e5ac983162_u64)
  end

  it "maps 32-bit application error codes bijectively and never lands on GREASE codepoints" do
    samples = [
      0_u32, 1_u32, 0x1d_u32, 0x1e_u32, 0x1f_u32, 42_u32,
      1000_u32, 65535_u32, 0x12345678_u32, UInt32::MAX - 1, UInt32::MAX,
    ]

    samples.each do |code|
      h3 = WebTransport::ErrorCode.to_http3(code)
      h3.should be >= WebTransport::ErrorCode::APPLICATION_ERROR_FIRST
      h3.should be <= WebTransport::ErrorCode::APPLICATION_ERROR_LAST
      # Must never equal 0x1f * N + 0x21 (HTTP/3 GREASE error code)
      ((h3 - 0x21_u64) % 0x1f_u64).should_not eq(0_u64)

      WebTransport::ErrorCode.from_http3(h3).should eq(code)
    end
  end

  it "returns nil for out-of-range or GREASE HTTP/3 error codes" do
    WebTransport::ErrorCode.from_http3(0x0100_u64).should be_nil
    WebTransport::ErrorCode.from_http3(WebTransport::ErrorCode::APPLICATION_ERROR_FIRST - 1).should be_nil
    WebTransport::ErrorCode.from_http3(WebTransport::ErrorCode::APPLICATION_ERROR_LAST + 1).should be_nil

    # First GREASE value inside the application error range:
    # 0x52e4a40fa8db + 0x1e = 0x52e4a40fa8f9 -> (0x52e4a40fa8f9 - 0x21) % 0x1f == 0
    grease = WebTransport::ErrorCode::APPLICATION_ERROR_FIRST + 0x1e_u64
    ((grease - 0x21_u64) % 0x1f_u64).should eq(0_u64)
    WebTransport::ErrorCode.from_http3(grease).should be_nil
  end
end
