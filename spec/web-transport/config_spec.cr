require "../spec_helper"

describe WebTransport::Config do
  it "does not accept values out of range" do
    config = WebTransport::Config.new
    expect_raises(ArgumentError, "max_sessions") { config.max_sessions = 0 }
    expect_raises(ArgumentError, "early_streams") { config.early_streams = -1 }
    expect_raises(ArgumentError, "datagram_queue") { config.datagram_queue = 0 }
    expect_raises(ArgumentError, "datagram_max_age") { config.datagram_max_age = Time::Span::ZERO }
    expect_raises(ArgumentError, "connect_timeout") { config.connect_timeout = Time::Span::ZERO }
    expect_raises(ArgumentError, "close_timeout") { config.close_timeout = -1.seconds }
    config.early_streams = 0
    config.datagram_max_age = nil
  end

  it "is copied by those who use it" do
    config = WebTransport::Config.new
    config.http3.quic.max_streams_bidi = 5
    client = WebTransport::Client.new("https://localhost", config: config)
    server = WebTransport::Server.new(Fixtures.server_context, config: config, &idle_handler)
    config.max_sessions = 3
    config.http3.header_timeout = 1.second
    config.http3.quic.max_streams_bidi = 6
    {client.config, server.config}.each do |copy|
      copy.max_sessions.should eq 16
      copy.http3.header_timeout.should eq 10.seconds
      copy.http3.quic.max_streams_bidi.should eq 5
    end
  end
end

describe WebTransport::CloseInfo do
  it "explains itself" do
    WebTransport::CloseInfo.new(5_u32, "bye").to_s.should eq "The peer closed the session with code 5: bye"
    WebTransport::CloseInfo.new(local: true).to_s.should eq "The session was closed with code 0"
    WebTransport::CloseInfo.new(error: IO::Error.new("oops")).to_s.should eq "The session broke: oops"
  end

  it "replaces what is not UTF-8" do
    WebTransport::CloseInfo.new(0_u32, String.new(Bytes[0x61, 0xff])).to_slice.should eq "\0\0\0\0a\u{fffd}".to_slice
  end
end
