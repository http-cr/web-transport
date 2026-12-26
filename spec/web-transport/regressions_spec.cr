require "../spec_helper"

describe "WebTransport review regressions" do
  describe "FlowControl give_back after close (C1)" do
    it "does not underflow on give_back_data or give_back_stream after close" do
      settings = HTTP3::Settings.new(WebTransport::FlowControl.settings(config))
      fc = WebTransport::FlowControl.new(config, settings) { }
      fc.close
      taken, ch = fc.take_data(1024)
      taken.should eq 1024
      ch.should be_nil
      fc.give_back_data(1024)
      fc.take_stream(BIDI).should be_nil
      fc.give_back_stream(BIDI)
    end

    if Ngtcp2.reset_stream_at?
      it "does not kill an unrelated session when closing a session with blocked writers" do
        server_config = config do |cfg|
          cfg.session_window = 1000
          cfg.max_sessions = 4
        end
        accept = handler do |request|
          session = request.accept
          if request.path == "/busy"
            session.handle_streams { |stream| IO.copy(stream, stream) }
          else
            session.wait_closed
          end
        end

        with_server(accept, server_config) do |port|
          client = new_client(port)
          begin
            other = client.connect("/busy")
            exchange(other, "alive-before").should eq "alive-before"

            25.times do
              doomed = client.connect("/doomed")
              writers = Array.new(12) do
                in_fiber do
                  stream = doomed.open_stream
                  stream.write(Bytes.new(4096, 1_u8))
                rescue IO::Error
                end
              end
              sleep 5.milliseconds
              doomed.close
              writers.each { |channel| receive(channel) }
            end

            # The unrelated session on the same connection must still be alive.
            exchange(other, "alive-after").should eq "alive-after"
            other.close
          ensure
            client.close
          end
        end
      end
    end
  end

  describe "graceful shutdown with GOAWAY (H1)" do
    {true, false}.each do |reliable|
      next if reliable && !Ngtcp2.reset_stream_at?

      it "allows new bidirectional and unidirectional streams on live sessions while draining (reliable=#{reliable})" do
        cfg = reliable ? config : old_config
        draining = Channel(Nil).new
        app = handler do |request|
          session = request.accept
          spawn do
            session.wait_draining(LIMIT)
            draining.close
          end
          spawn do
            session.handle_streams(UNI, &.gets_to_end)
          end
          session.handle_streams(BIDI) { |stream| IO.copy(stream, stream) }
        end

        with_server(app, cfg) do |port, server|
          client = new_client(port, config: cfg)
          begin
            session = client.connect("/")
            exchange(session, "before").should eq "before"
            closing = in_fiber { server.close(5.seconds) }
            wait(draining)
            # Wait until final GOAWAY is also sent.
            sleep 50.milliseconds

            3.times { |idx| exchange(session, "during-#{idx}").should eq "during-#{idx}" }
            session.open_stream(UNI) { |stream| stream << "uni-during" }
            session.close
            receive(closing)
          ensure
            client.close
          end
        end
      end
    end
  end

  if Ngtcp2.reset_stream_at?
    it "returns stream credit for early streams rejected before CONNECT arrives (M1)" do
      server_config = config do |cfg|
        cfg.early_streams = 0
        cfg.session_streams_uni = 2
      end

      with_server(idle_handler, server_config) do |port|
        Raw::Client.open(port, settings: Raw::LIMITED, quic: Raw.reliable) do |raw|
          # Open 2 early uni streams for session 0 BEFORE sending CONNECT (keep open so STOP_SENDING arrives).
          streams = Array.new(2) { raw.stream(0, UNI) }
          streams.each { |stream| Raw.stop_code(stream).should eq WebTransport::ErrorCode::BUFFERED_STREAM_REJECTED }
          streams.each(&.close)

          # Now send CONNECT (draft 17) on stream 0.
          connect = raw.connect(protocol: WebTransport::Extension::PROTOCOL_V15)
          # Server must send WT_MAX_STREAMS_UNI raising the limit past 2.
          type, value = Raw.read_capsule(connect)
          type.should eq Raw::MAX_STREAMS_UNI
          HTTP3::Varint.read(IO::Memory.new(value, writable: false)).should eq 4_u64
        end
      end
    end

    it "counts lost bytes of an early stream reset before CONNECT arrives (M2)" do
      server_config = config do |cfg|
        cfg.session_window = 1000
      end
      flow = WebTransport::FlowControl.new(server_config, HTTP3::Settings.new(WebTransport::FlowControl.settings(server_config))) { }
      # Verify Meter accounts for rx_header_size when stream arrives already reset with lost bytes.
      meter = WebTransport::FlowControl::Meter.new(flow, UNI, 0_i64, 2_i64)
      meter.received(1002_i64, 1002_i64)
      capsule = flow.next_capsule.should_not be_nil
      capsule.type.should eq WebTransport::FlowControl::MAX_DATA
      io = IO::Memory.new(capsule.value, writable: false)
      HTTP3::Varint.read(io).should eq 2000_u64
    end
  end

  it "bounds concurrent handle_streams handlers against rapid resets" do
    server_config = config do |cfg|
      # 1 for the CONNECT tunnel + 4 data streams.
      cfg.http3.quic.max_streams_bidi = 5
      cfg.session_streams_bidi = 4
    end
    active = Atomic(Int32).new(0)
    peak = Atomic(Int32).new(0)
    gate = Channel(Nil).new

    app = handler do |request|
      request.accept.handle_streams do |_|
        now = active.add(1) + 1
        loop do
          prev = peak.get
          break if now <= prev || peak.compare_and_set(prev, now)[1]
        end
        gate.receive?
        active.sub(1)
      end
    end

    with_server(app, server_config) do |port|
      client = new_client(port)
      begin
        session = client.connect("/")
        4.times do
          s = session.open_stream(timeout: LIMIT)
          s.reset(1_u32)
          s.stop_sending(1_u32)
          s.close
        end
        eventually { active.get == 4 }
        sleep 20.milliseconds
        expect_raises(IO::TimeoutError) { session.open_stream(timeout: 30.milliseconds) }
        peak.get.should eq 4
        gate.close
        eventually { active.get == 0 }
        session.close
      ensure
        gate.close
        client.close
      end
    end
  end

  it "enforces the single-session limit under concurrent connect calls (M3)" do
    server_config = old_config
    server_config.max_sessions = 1
    with_server(idle_handler, server_config) do |port|
      client = new_client(port, config: old_config)
      begin
        # Warm up the shared connection so all 6 connects race on the same Handler.
        first = client.connect("/")
        first.close
        sleep 20.milliseconds

        results = Array.new(6) do
          in_fiber do
            client.connect("/")
          end
        end
        outcomes = results.map { |channel| receive(channel) }
        succeeded = outcomes.select(WebTransport::Session)
        succeeded.size.should eq 1
        succeeded.each(&.close)
      ensure
        client.close
      end
    end
  end

  it "handles invalid UTF-8 in Origin and WT-Available-Protocols without raising (L1)" do
    bad_utf8 = String.new(Bytes[0xff, 0xfe, 0x61])
    WebTransport::OriginPolicy.same_host.allows?(bad_utf8, "example.com").should be_false
    WebTransport::OriginPolicy.new({"https://example.com"}).allows?(bad_utf8, "example.com").should be_false
    WebTransport::ProtocolList.parse(bad_utf8).should eq([] of String)
    WebTransport::ProtocolList.parse_item(bad_utf8).should be_nil
  end
end
