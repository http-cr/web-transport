require "../spec_helper"

private H3 = "webtransport-h3"

# Runs the block with a client that writes everything itself, connected to a server.
private def with_raw_client(handler = idle_handler, config = config(), *, settings = Raw::LIMITED, quic = Raw.reliable, &)
  with_server(handler, config) do |port|
    Raw::Client.open(port, settings: settings, quic: quic) { |client| yield client }
  end
end

# The code with which the server ends a session after these *capsules*.
private def end_code(*capsules, settings = Raw::LIMITED) : UInt64
  with_raw_client(settings: settings) do |client|
    session = client.connect(protocol: H3)
    capsules.each { |capsule| session.write(capsule) }
    return Raw.reset_code(session)
  end
end

# Answers the first request for a session, and sends its headers to *requests*.
private def answer(requests) : QUIC::Session ->
  ->(session : QUIC::Session) do
    stream, headers = Raw.accept_connect(session)
    requests.send(headers)
    stream.write(Raw.headers({ {":status", "200"} }))
    stream.skip_to_end
ensure
  stream.try(&.close_write)
  end
end

private def url(port) : String
  "https://127.0.0.1:#{port}/"
end

private FLOW_ERROR = WebTransport::ErrorCode::FLOW_CONTROL_ERROR

describe WebTransport::Draft do
  it "is the newest that both sides speak" do
    newest = Ngtcp2.reset_stream_at? ? WebTransport::Draft::V17 : WebTransport::Draft::V7
    { {config, config, newest}, {old_config, config, WebTransport::Draft::V7}, {config, old_config, WebTransport::Draft::V7} }.each do |server_config, client_config, draft|
      with_session(server_config, client_config) do |client, server|
        client.draft.should eq draft
        server.draft.should eq draft
      end
    end
  end

  it "is what an old client asks for" do
    sessions = Channel(WebTransport::Session).new(2)
    accept = handler do |request|
      session = request.accept
      sessions.send(session)
      session.wait_closed
    end
    with_server(accept) do |port|
      Raw::Client.open(port) do |client|
        client.connect
        receive(sessions).draft.should eq WebTransport::Draft::V2
      end
      Raw::Client.open(port, settings: {0x33 => 1, 0xc671706a => 1, 0x2b603742 => 1}) do |client|
        client.connect({"sec-webtransport-http3-draft02", "1"})
        receive(sessions).draft.should eq WebTransport::Draft::V2
      end
    end
  end
end

if Ngtcp2.reset_stream_at?
  describe "draft 17" do
    describe "of a server" do
      it "does not need the setting that is only for drafts" do
        with_raw_client(settings: {0x33 => 1}, &.connect(protocol: H3))
      end

      it "is 16 if the client announces that" do
        drafts = Channel(WebTransport::Draft).new(1)
        accept = handler do |request|
          session = request.accept
          drafts.send(session.draft)
          session.wait_closed
        end
        settings = {0x33 => 1, 0x2c7cf000 => 1, 0x2b61 => 1}
        { {settings, WebTransport::Draft::V16}, {settings.merge({0x20b8933b => 1}), WebTransport::Draft::V17} }.each do |announced, draft|
          with_raw_client(accept, settings: announced) do |client|
            session = client.connect(protocol: H3)
            receive(drafts).should eq draft
            # With the same limits.
            session.write(Raw.limit(Raw::MAX_DATA, 1))
            Raw.reset_code(session).should eq FLOW_ERROR
          end
        end
      end

      it "needs reliable resets, and datagrams" do
        { {Raw::SETTINGS_V17, QUIC::Config.new}, { {0x20b8933b => 1}, Raw.reliable } }.each do |settings, quic|
          with_raw_client(settings: settings, quic: quic) do |client|
            Raw.reset_code(client.open(BIDI, Raw.connect(protocol: H3))).should eq HTTP3::ErrorCode::MessageError.value
          end
        end
      end

      it "allows a single session without flow control" do
        with_raw_client(settings: Raw::SETTINGS_V17) do |client|
          session = client.connect(protocol: H3)
          Raw.reset_code(client.open(BIDI, Raw.connect(protocol: H3))).should eq HTTP3::ErrorCode::RequestRejected.value
          # What would be wrong otherwise.
          session.write(Raw.limit(Raw::MAX_DATA, 0))
          session.write(Raw.limit(Raw::MAX_STREAMS_UNI, 1_u64 << 61))
          session.close_write
          session.getb_to_end.should be_empty
          # The next one.
          eventually do
            Raw.read_headers(client.open(BIDI, Raw.connect(protocol: H3)))[":status"] == "200"
          rescue QUIC::StreamReset
            false
          end
        end
      end

      it "closes the connection if a stream begins in the middle of another" do
        { {Raw::LIMITED, HTTP3::ErrorCode::FrameUnexpected}, {Raw::SETTINGS, HTTP3::ErrorCode::FrameError}, { {0x33 => 1, 0x2c7cf000 => 1}, HTTP3::ErrorCode::FrameError } }.each do |settings, code|
          with_raw_client(settings: settings) do |client|
            client.open(BIDI, Raw.join(Raw.frame(0x21), Raw.varint(0x41), Raw.varint(0)))
            client.close_code.should eq code.value
          end
        end
      end

      it "ends sessions that exceed their limits" do
        limits = config do |config|
          config.session_window = 10
          config.session_streams_uni = 2
          config.session_streams_bidi = 1
        end
        excesses = {
          ->(client : Raw::Client) { client.stream(0, content: "12345678901") },
          ->(client : Raw::Client) { 2.times { client.stream(0, UNI, "123456") } },
          ->(client : Raw::Client) { 3.times { client.stream(0, UNI) } },
          ->(client : Raw::Client) { 2.times { client.stream(0) } },
          # What was sent counts, even if nobody can read it.
          ->(client : Raw::Client) do
            2.times do
              stream = client.stream(0, UNI, "123456")
              eventually { client.session.synchronize { stream.@acknowledged == 9 } }
              stream.reset(0, reliable_size: 3)
            end
          end,
        }
        excesses.each do |excess|
          with_raw_client(config: limits) do |client|
            session = client.connect(protocol: H3)
            session.id.should eq 0
            excess.call(client)
            Raw.reset_code(session).should eq FLOW_ERROR
          end
        end
      end

      it "keeps to limits while they last" do
        limits = config do |config|
          config.session_window = 10
          config.session_streams_uni = 2
        end
        with_raw_client(config: limits) do |client|
          session = client.connect(protocol: H3)
          2.times { client.stream(0, UNI, "12345") }
          client.datagram(0, "x" * 100)
          session.close_write
          session.getb_to_end.should be_empty
        end
      end

      it "ends sessions with invalid limits" do
        end_code(Raw.limit(Raw::MAX_DATA, 1_000_000)).should eq FLOW_ERROR
        end_code(Raw.limit(Raw::MAX_DATA, 1_000_001), Raw.limit(Raw::MAX_DATA, 1_000_001)).should eq FLOW_ERROR
        end_code(Raw.limit(Raw::MAX_STREAMS_BIDI, 100)).should eq FLOW_ERROR
        {Raw::MAX_STREAMS_BIDI, Raw::MAX_STREAMS_UNI, Raw::STREAMS_BLOCKED_BIDI, Raw::STREAMS_BLOCKED_UNI}.each do |type|
          end_code(Raw.limit(type, 1_u64 << 60), Raw.limit(type, (1_u64 << 60) + 1)).should eq FLOW_ERROR
        end
      end

      it "ends sessions with invalid capsules" do
        {"", "\0\0", "\x40"}.each do |value|
          end_code(Raw.data(Raw.frame(Raw::MAX_DATA, value))).should eq HTTP3::ErrorCode::MessageError.value
        end
        # Those of WebTransport over HTTP/2, also without flow control.
        {0x190b4d3e, 0x190b4d42}.each do |type|
          {Raw::LIMITED, Raw::SETTINGS_V17}.each do |settings|
            end_code(Raw.limit(type, 1), settings: settings).should eq HTTP3::ErrorCode::MessageError.value
          end
        end
      end

      it "waits until the client allows more, and tells it" do
        writer = handler do |request|
          session = request.accept
          session.open_stream(:unidirectional) { |stream| stream << "0123456789" }
          session.wait_closed
        end
        with_raw_client(writer, settings: {0x33 => 1, 0x2b61 => 5}) do |client|
          session = client.connect(protocol: H3)
          Raw.read_capsule(session).should eq({Raw::STREAMS_BLOCKED_UNI, Raw.varint(0)})
          session.write(Raw.limit(Raw::MAX_STREAMS_UNI, 1))
          stream = client.accept(0x54)
          stream.read_string(5).should eq "01234"
          Raw.read_capsule(session).should eq({Raw::DATA_BLOCKED, Raw.varint(5)})
          session.write(Raw.limit(Raw::MAX_DATA, 7))
          stream.read_string(2).should eq "56"
          Raw.read_capsule(session).should eq({Raw::DATA_BLOCKED, Raw.varint(7)})
          session.write(Raw.limit(Raw::MAX_DATA, 10))
          stream.gets_to_end.should eq "789"
        end
      end

      it "allows more as soon as there is room" do
        limits = config do |config|
          config.session_window = 10
          config.session_streams_uni = 2
        end
        reader = handler do |request|
          request.accept.each_stream(:unidirectional) do |stream|
            stream.skip_to_end
            stream.close
          end
        end
        with_raw_client(reader, limits) do |client|
          session = client.connect(protocol: H3)
          client.stream(0, UNI, "1234567890").close_write
          capsules = Array.new(2) { Raw.read_capsule(session) }
          capsules.sort_by!(&.first).should eq [{Raw::MAX_DATA, Raw.varint(20)}, {Raw::MAX_STREAMS_UNI, Raw.varint(3)}]
        end
      end
    end

    describe "of a client" do
      it "is what it asks for if the server supports it" do
        requests = Channel(Hash(String, String)).new(1)
        Raw.serve(answer(requests), settings: Raw::LIMITED.merge(Raw::SETTINGS), quic: Raw.reliable) do |port|
          WebTransport.connect(url(port), Fixtures.client_context, config: config) do |session|
            session.draft.should eq WebTransport::Draft::V17
          end
          headers = receive(requests)
          headers[":protocol"].should eq H3
          headers.has_key?("sec-webtransport-http3-draft02").should be_false
        end
      end

      it "is 16 if the server supports only that" do
        requests = Channel(Hash(String, String)).new(1)
        Raw.serve(answer(requests), settings: {0x08 => 1, 0x33 => 1, 0x2c7cf000 => 1}, quic: Raw.reliable) do |port|
          WebTransport.connect(url(port), Fixtures.client_context, config: config, &.draft.should(eq(WebTransport::Draft::V16)))
          receive(requests)[":protocol"].should eq H3
        end
      end

      it "asks for an older one if the server lacks what it needs" do
        requests = Channel(Hash(String, String)).new(1)
        # No reliable resets.
        Raw.serve(answer(requests), settings: Raw::LIMITED.merge(Raw::SETTINGS)) do |port|
          WebTransport.connect(url(port), Fixtures.client_context, config: config, &.draft.should(eq(WebTransport::Draft::V2)))
          receive(requests)[":protocol"].should eq "webtransport"
        end
      end

      it "closes the connection if the server lacks what it needs" do
        { {Raw::LIMITED, QUIC::Config.new}, { {0x33 => 1, 0x20b8933b => 1}, Raw.reliable } }.each do |settings, quic|
          reasons = Channel(UInt64?).new(1)
          Raw.serve(->(session : QUIC::Session) { reasons.send(session.wait_closed(LIMIT).code) }, settings: settings, quic: quic) do |port|
            expect_raises(WebTransport::Error, "not all that it needs") do
              WebTransport.connect(url(port), Fixtures.client_context, config: config)
            end
            receive(reasons).should eq WebTransport::ErrorCode::REQUIREMENTS_NOT_MET
          end
        end
      end

      it "closes the connection if the setting is invalid" do
        reasons = Channel(UInt64?).new(1)
        settings = {0x08 => 1, 0x33 => 1, 0x20b8933b => 2, 0x2b603742 => 1}
        Raw.serve(->(session : QUIC::Session) { reasons.send(session.wait_closed(LIMIT).code) }, settings: settings, quic: Raw.reliable) do |port|
          expect_raises(WebTransport::Error, "SETTINGS_WT_ENABLED = 2") do
            WebTransport.connect(url(port), Fixtures.client_context, config: config)
          end
          receive(reasons).should eq HTTP3::ErrorCode::SettingsError.value
        end
      end

      it "asks for a single session if there is no flow control" do
        requests = Channel(Hash(String, String)).new(1)
        Raw.serve(answer(requests), settings: Raw::SETTINGS_V17, quic: Raw.reliable) do |port|
          client = new_client(port)
          client.connect
          expect_raises(WebTransport::Error, "only 1 sessions") { client.connect }
          client.close
        end
      end
    end
  end
end
