require "../spec_helper"

describe "WebTransport review regressions" do
  describe "FlowControl give_back after close (C1 & Round 2 M1)" do
    it "rejects take and ignores give_back after close" do
      settings = HTTP3::Settings.new(WebTransport::FlowControl.settings(config))
      fc = WebTransport::FlowControl.new(config, settings) { }
      fc.close
      expect_raises(IO::Error, "Closed") { fc.take_data(1024) }
      fc.give_back_data(1024)
      expect_raises(IO::Error, "Closed") { fc.take_stream(BIDI) }
      fc.give_back_stream(BIDI)
    end

    it "preserves a pending DATA_BLOCKED capsule across a zero-byte give_back_data" do
      peer = config(&.session_window=(100))
      settings = HTTP3::Settings.new(WebTransport::FlowControl.settings(peer))
      fc = WebTransport::FlowControl.new(config, settings) { }
      fc.take_data(100).first.should eq 100
      fc.take_data(10).first.should eq 0
      fc.give_back_data(0)
      capsule = fc.next_capsule.should_not be_nil
      capsule.type.should eq WebTransport::FlowControl::DATA_BLOCKED
    end

    it "grants remaining room below min_step once the peer reaches the current limit" do
      server_config = config do |cfg|
        cfg.session_window = 5000
      end
      flow = WebTransport::FlowControl.new(server_config, HTTP3::Settings.new(WebTransport::FlowControl.settings(server_config))) { }
      # Peer sends and we read 40 bytes (< min_step = 78); no grant yet.
      flow.data_received(40_i64, 40_i64)
      flow.next_capsule.should be_nil
      # Peer now uses the rest of the initial 5000-byte limit without us reading it yet.
      flow.data_received(4960_i64, 0_i64)
      capsule = flow.next_capsule.should_not be_nil
      capsule.type.should eq WebTransport::FlowControl::MAX_DATA
      HTTP3::Varint.read(IO::Memory.new(capsule.value, writable: false)).should eq 5040_u64
    end

    if Ngtcp2.reset_stream_at?
      it "does not let blocked writers exceed the peer's session_window on close (Round 2 M1)" do
        server_config = config do |cfg|
          cfg.session_window = 1000
        end
        total_received = Atomic(Int64).new(0)
        app = handler do |request|
          session = request.accept
          session.handle_streams do |stream|
            # Wait until close before reading so client writers stay blocked on the 1000-byte window.
            session.wait_closed(LIMIT)
            begin
              buf = Bytes.new(4096)
              while (n = stream.read(buf)) > 0
                total_received.add(n)
              end
            rescue IO::Error
            end
          end
        end

        with_server(app, server_config) do |port|
          client = new_client(port)
          begin
            session = client.connect("/")
            writers = Array.new(8) do
              in_fiber do
                s = session.open_stream
                s.write(Bytes.new(8192, 0x77_u8))
              rescue IO::Error
              end
            end
            sleep 30.milliseconds
            session.close
            writers.each { |channel| receive(channel) }
            total_received.get.should be <= 1000_i64
          ensure
            client.close
          end
        end
      end

      it "accepts non-minimal varint stream headers without violating session flow control (Round 2 M2)" do
        server_config = config do |cfg|
          cfg.session_window = 1000
        end
        received = Channel(Int32).new(1)
        app = handler do |request|
          session = request.accept
          stream = session.accept_stream(UNI, timeout: LIMIT).should_not be_nil
          received.send(stream.gets_to_end.bytesize)
          stream.close
          session.wait_closed(LIMIT)
        end

        with_server(app, server_config) do |port|
          Raw::Client.open(port, settings: Raw::LIMITED, quic: Raw.reliable) do |raw|
            connect = raw.connect(protocol: WebTransport::Extension::PROTOCOL_V15)
            # Send a uni stream whose type (0x54) and session ID (0) are encoded
            # as non-minimal 8-byte QUIC varints (16 header bytes total), plus
            # exactly 1000 payload bytes matching session_window.
            s = raw.session.open_stream(:unidirectional)
            header = Bytes[
              0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x54,
              0xc0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            ]
            s.write(header)
            s.write(Bytes.new(1000, 0x33_u8))
            s.close_write
            receive(received).should eq 1000
            # Session must still be open and grant more data room (no WT_FLOW_CONTROL_ERROR).
            type, value = Raw.read_capsule(connect)
            type.should eq Raw::MAX_DATA
            HTTP3::Varint.read(IO::Memory.new(value, writable: false)).should eq 2000_u64
            s.close
          end
        end
      end

      it "honors WT_DATA_BLOCKED so an actively read stream does not stall behind unread streams (Round 3 M1)" do
        server_config = config do |cfg|
          cfg.session_window = 100_000
          cfg.http3.quic.stream_window = 16_384
          cfg.http3.quic.max_stream_window = 16_384
        end
        app = handler do |request|
          session = request.accept
          session.handle_streams do |stream|
            tag = stream.read_byte
            if tag == 1_u8
              # Actively read this live stream to completion.
              stream.skip_to_end
              stream << "done"
              stream.close_write
            else
              # Stalled streams stay unread until the session closes.
              session.wait_closed(LIMIT)
            end
          end
        end

        with_server(app, server_config) do |port|
          client = new_client(port)
          begin
            session = client.connect("/")
            # Open 2 unread streams that fill their QUIC stream buffers + hold buffered session credit.
            stalled = Array.new(2) do
              stream = session.open_stream
              stream.write_byte(0_u8)
              stream.write_timeout = 50.milliseconds
              stream.write(Bytes.new(60_000, 0xaa_u8)) rescue nil
              stream
            end
            # Now send 250 KB on a live stream; WT_DATA_BLOCKED must keep room flowing.
            live = session.open_stream
            live.write_timeout = LIMIT
            live.read_timeout = LIMIT
            live.write_byte(1_u8)
            live.write(Bytes.new(250_000, 0xbb_u8))
            live.close_write
            live.gets_to_end.should eq "done"
            live.close
            stalled.each(&.close)
            session.close
          ensure
            client.close
          end
        end
      end

      it "returns session credit for unsent bytes on a QUIC-blocked stream and delivers them once unblocked (M6)" do
        server_config = config do |cfg|
          cfg.session_window = 50_000
          cfg.http3.quic.stream_window = 16_384
          cfg.http3.quic.max_stream_window = 16_384
        end
        read_stalled = Channel(Nil).new
        stalled_size = Channel(Int32).new(1)
        app = handler do |request|
          session = request.accept
          session.handle_streams do |stream|
            tag = stream.read_byte
            if tag == 1_u8
              stream.skip_to_end
              stream << "live-ok"
              stream.close_write
            else
              # Stay unread until the live stream has finished, then drain all 50,000 bytes.
              read_stalled.receive?
              stalled_size.send(stream.getb_to_end.size)
            end
          end
        end

        with_server(app, server_config) do |port|
          client = new_client(port)
          begin
            session = client.connect("/")
            # Write the ENTIRE 50,000-byte session_window to one unread stream whose
            # QUIC stream window is only 16 KB. Unsent bytes must return session credit.
            stalled = session.open_stream
            stalled.write_timeout = LIMIT
            stalled.write_byte(0_u8)
            stalled.write(Bytes.new(50_000, 0xaa_u8))
            stalled.close_write

            # Live stream sends 200 KB (4x session_window) while stalled is completely unread.
            live = session.open_stream
            live.write_timeout = LIMIT
            live.read_timeout = LIMIT
            live.write_byte(1_u8)
            live.write(Bytes.new(200_000, 0xbb_u8))
            live.close_write
            live.gets_to_end.should eq "live-ok"
            live.close

            # Now read the stalled stream: its remaining unsent bytes must claim credit and arrive intact.
            read_stalled.close
            receive(stalled_size).should eq 50_000
            stalled.close
            session.close
          ensure
            read_stalled.close
            client.close
          end
        end
      end

      it "wakes a writer waiting for session credit on local reset and peer stop_sending" do
        server_config = config(&.session_window=(4096))
        release = Channel(Nil).new
        stop_second = Channel(WebTransport::Stream).new(2)
        app = handler do |request|
          session = request.accept
          session.handle_streams do |stream|
            tag = stream.read_byte
            if tag == 1_u8
              stop_second.send(stream)
            end
            release.receive?
          end
        end

        with_server(app, server_config) do |port|
          client = new_client(port)
          begin
            session = client.connect("/")
            # Exhaust the entire session_window with an unread stream.
            holder = session.open_stream
            holder.write(Bytes.new(4096, 0xaa_u8))

            # 1. Local reset wakes a blocked writer immediately.
            s1 = session.open_stream
            err1 = Channel(Exception?).new(1)
            spawn do
              begin
                s1.write(Bytes.new(64, 0xbb_u8))
                err1.send(nil)
              rescue ex
                err1.send(ex)
              end
            end
            sleep 30.milliseconds
            s1.reset(3_u32)
            receive(err1).should be_a(IO::Error)
            s1.close

            # 2. Peer STOP_SENDING wakes a blocked writer immediately.
            s2 = session.open_stream
            # Ensure the server receives the stream open (header + tag) without consuming credit
            # after holder already filled it: open s2 before holder fills the last byte instead.
            s2.close
            holder.close
            session.close

            # Fresh session for peer STOP_SENDING case: let s2 send 1 tag byte, then holder fills the rest.
            session2 = client.connect("/")
            s2 = session2.open_stream
            s2.write_byte(1_u8)
            peer_s2 = receive(stop_second)
            holder2 = session2.open_stream
            holder2.write(Bytes.new(4095, 0xaa_u8))
            err2 = Channel(Exception?).new(1)
            spawn do
              begin
                s2.write(Bytes.new(64, 0xcc_u8))
                err2.send(nil)
              rescue ex
                err2.send(ex)
              end
            end
            sleep 30.milliseconds
            peer_s2.stop_sending(9_u32)
            receive(err2).should be_a(WebTransport::StopSending)
            s2.close
            holder2.close
            session2.close
          ensure
            release.close
            client.close
          end
        end
      end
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
        opened = Array.new(4) do
          s = session.open_stream(timeout: LIMIT)
          s.write_byte(0_u8) unless Ngtcp2.reset_stream_at?
          s
        end
        # Without RESET_STREAM_AT, wait until the stream headers reach the server
        # before resetting so the reset doesn't drop the header itself.
        eventually { active.get == 4 } unless Ngtcp2.reset_stream_at?
        opened.each do |stream|
          stream.reset(1_u32)
          stream.stop_sending(1_u32)
          stream.close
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
