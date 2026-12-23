require "../spec_helper"

describe WebTransport::CloseInfo do
  it "defaults to code 0 and empty reason" do
    info = WebTransport::CloseInfo.new
    info.close_code.should eq(0_u32)
    info.reason.should eq("")
  end

  it "accepts close reasons up to 1024 UTF-8 bytes including multi-byte characters" do
    ascii = WebTransport::CloseInfo.new(42_u32, "a" * 1024)
    ascii.close_code.should eq(42_u32)
    ascii.reason.bytesize.should eq(1024)

    utf8 = WebTransport::CloseInfo.new(7_u32, "é" * 512)
    utf8.close_code.should eq(7_u32)
    utf8.reason.bytesize.should eq(1024)
  end

  it "rejects close reasons exceeding 1024 UTF-8 bytes" do
    expect_raises(ArgumentError, /exceeds 1024 bytes/) do
      WebTransport::CloseInfo.new(0_u32, "a" * 1025)
    end

    # 513 * 2 = 1026 bytes > 1024
    expect_raises(ArgumentError, /exceeds 1024 bytes/) do
      WebTransport::CloseInfo.new(0_u32, "é" * 513)
    end
  end
end

describe WebTransport::Stats do
  it "initializes all counters and nested DatagramStats to zero" do
    stats = WebTransport::Stats.new
    stats.bidi_streams_opened.should eq(0_u64)
    stats.bidi_streams_accepted.should eq(0_u64)
    stats.uni_streams_opened.should eq(0_u64)
    stats.uni_streams_accepted.should eq(0_u64)

    dg = stats.datagrams
    dg.dropped_incoming.should eq(0_u64)
    dg.expired_outgoing.should eq(0_u64)
    dg.lost_outgoing.should eq(0_u64)
    dg.sent.should eq(0_u64)
    dg.received.should eq(0_u64)
  end
end

describe WebTransport::Session do
  it "exposes metadata and transitions cleanly through Connected -> Draining -> Closed" do
    headers = HTTP::Headers{"origin" => "https://app.example"}
    h3_wt, _qs, _stream = build_mock_h3_wt_session(stream_id: 4_u64, path: "/chat", headers: headers)
    session = WebTransport::Session.new(h3_wt, WebTransport::Session::State::Connected)

    session.id.should eq(4_u64)
    session.path.should eq("/chat")
    session.headers.should eq(headers)
    session.origin.should eq("https://app.example")
    session.ready?.should be_true
    session.connected?.should be_true
    session.draining?.should be_false
    session.closed?.should be_false
    session.close_info.should be_nil

    # wait_closed times out while open
    session.wait_closed(timeout: 15.milliseconds).should be_nil

    # Drain transitions Connected -> Draining (idempotent)
    session.drain
    session.draining?.should be_true
    session.ready?.should be_false
    session.drain
    session.draining?.should be_true

    # Close transitions to Closed, records CloseInfo, notifies callbacks, and is idempotent
    closed_cb = Channel(WebTransport::CloseInfo).new(1)
    session.on_close { |info| closed_cb.send(info) }

    session.close(WebTransport::CloseInfo.new(99_u32, "bye"))
    session.closed?.should be_true
    session.ready?.should be_false
    session.draining?.should be_false
    session.close_info.should eq(WebTransport::CloseInfo.new(99_u32, "bye"))

    # Second close is a no-op and preserves original CloseInfo
    session.close(close_code: 1_u32, reason: "ignored")
    session.close_info.should eq(WebTransport::CloseInfo.new(99_u32, "bye"))

    # Drain after close is a no-op
    session.drain
    session.closed?.should be_true

    # wait_closed returns immediately once closed
    session.wait_closed(timeout: 15.milliseconds).should eq(WebTransport::CloseInfo.new(99_u32, "bye"))
    closed_cb.receive.should eq(WebTransport::CloseInfo.new(99_u32, "bye"))

    # on_close registered after close fires asynchronously with the recorded CloseInfo
    late_cb = Channel(WebTransport::CloseInfo).new(1)
    session.on_close { |info| late_cb.send(info) }
    late_cb.receive.should eq(WebTransport::CloseInfo.new(99_u32, "bye"))
  end

  it "raises SessionError when opening streams or sending datagrams on non-open sessions" do
    h3_wt, _qs, _stream = build_mock_h3_wt_session
    connecting = WebTransport::Session.new(h3_wt, WebTransport::Session::State::Connecting)

    expect_raises(WebTransport::SessionError, /not connected/) do
      connecting.create_bidirectional_stream
    end
    expect_raises(WebTransport::SessionError, /not connected/) do
      connecting.create_unidirectional_stream
    end

    connecting.close(close_code: 5_u32, reason: "aborted")
    expect_raises(WebTransport::SessionError, /not connected/) do
      connecting.create_bidirectional_stream
    end
    expect_raises(WebTransport::SessionError, /not connected/) do
      connecting.create_unidirectional_stream
    end
    expect_raises(WebTransport::SessionError, /closed/) do
      connecting.datagrams.write("nope")
    end
  end
end

describe WebTransport::ServerSession do
  it "handles accept and reject idempotently" do
    h3_wt1, _qs1, _s1 = build_mock_h3_wt_session(role: HTTP3::Connection::Role::Server)
    s1 = WebTransport::ServerSession.new(h3_wt1)
    s1.accepted?.should be_false
    s1.rejected?.should be_false
    s1.state.should eq(WebTransport::Session::State::Connecting)

    s1.accept
    s1.accepted?.should be_true
    s1.rejected?.should be_false
    s1.ready?.should be_true

    # Reject after accept is ignored
    s1.reject(HTTP::Status::FORBIDDEN, "too late")
    s1.accepted?.should be_true
    s1.rejected?.should be_false
    s1.close

    h3_wt2, _qs2, _s2 = build_mock_h3_wt_session(role: HTTP3::Connection::Role::Server)
    s2 = WebTransport::ServerSession.new(h3_wt2)
    s2.reject(HTTP::Status::FORBIDDEN, "denied")
    s2.rejected?.should be_true
    s2.accepted?.should be_false
    s2.closed?.should be_true

    # Accept after reject is ignored
    s2.accept
    s2.accepted?.should be_false
    s2.closed?.should be_true
  end
end
