require "../spec_helper"

# With small limits for what the peer may do in a session.
private def limited(window = 10_000, bidi = 100, uni = 100) : WebTransport::Config
  config do |config|
    config.session_window = window
    config.session_streams_bidi = bidi
    config.session_streams_uni = uni
  end
end

if Ngtcp2.reset_stream_at?
  describe "flow control of a session" do
    it "lets through any amount of data that is read" do
      with_session(limited, limited(window: 1)) do |client, server|
        near, far = stream_pair(client, server)
        data = random_bytes(500_000)
        received = in_fiber { far.getb_to_end }
        near.write(data)
        near.close_write
        receive(received).should eq data
        answer = in_fiber { near.getb_to_end }
        far.write(data[0, 300])
        far.close_write
        receive(answer).should eq data[0, 300]
      end
    end

    it "limits the data of all streams together" do
      with_session(limited) do |client, server|
        streams = Array.new(3) { stream_pair(client, server) }
        streams[0][0].write(Bytes.new(4000))
        streams[1][0].write(Bytes.new(4000))
        near, far = streams[2]
        near.write_timeout = 50.milliseconds
        expect_raises(IO::TimeoutError) { near.write(Bytes.new(4000)) }
        near.bytes_written.should eq 2000
        near.write_timeout = LIMIT
        rest = in_fiber { near.write(Bytes.new(2000)) }
        # What another one reads helps.
        streams[0][1].read_fully(Bytes.new(4000))
        receive(rest).should be_nil
        far.read_fully(Bytes.new(4000))
      end
    end

    it "leaves room for other sessions" do
      config = limited(window: 100_000)
      config.http3.quic.connection_window = config.http3.quic.max_connection_window = 200_000
      config.http3.quic.memory_limit = 0
      sessions = Channel(WebTransport::Session).new(2)
      accept = handler do |request|
        session = request.accept
        next session.handle_streams { |stream| IO.copy(stream, stream) } if request.path == "/busy"
        session.wait_closed
      end
      with_server(accept, config) do |port|
        client = new_client(port)
        idle, busy = client.connect("/idle"), client.connect("/busy")
        5.times do
          stream = idle.open_stream
          stream.write_timeout = 20.milliseconds
          stream.write(Bytes.new(300_000)) rescue nil
        end
        5.times { exchange(busy, "x" * 100_000).bytesize.should eq 100_000 }
        client.close
      end
      sessions.close
    end

    it "limits the number of streams that are open" do
      with_session(limited(bidi: 2, uni: 1)) do |client, server|
        first, second = Array.new(2) { client.open_stream }
        expect_raises(IO::TimeoutError) { client.open_stream(timeout: 20.milliseconds) }
        client.open_stream(:unidirectional).close
        expect_raises(IO::TimeoutError) { client.open_stream(:unidirectional, timeout: 20.milliseconds) }
        third = in_fiber { client.open_stream(timeout: LIMIT).id }
        second.close
        first.close
        2.times { accept(server).close }
        receive(third).should eq 12
        accept(server, UNI).close
        client.open_stream(:unidirectional, timeout: LIMIT).close
      end
    end

    it "allows any number of streams after each other" do
      with_session(limited(bidi: 1, uni: 3), limited(bidi: 1, uni: 3)) do |client, server|
        spawn { server.handle_streams { |stream| IO.copy(stream, stream) } }
        200.times { |index| exchange(client, index.to_s).should eq index.to_s }
        WaitGroup.wait do |group|
          group.spawn { 100.times { |index| server.open_stream(:unidirectional, timeout: LIMIT, &.<<(index)) } }
          100.times { accept(client, UNI).tap(&.skip_to_end).close }
        end
      end
    end

    it "loses no room, whatever happens to streams" do
      window = 5000
      seed = 1
      with_session(limited(window, bidi: 10), limited(window, bidi: 10)) do |client, server|
        2.times do
          WaitGroup.wait do |group|
            { {client, server}, {server, client} }.each do |near, far|
              random = Random.new(seed += 1)
              group.spawn do
                100.times do
                  stream = accept(far)
                  stream.read_timeout = stream.write_timeout = LIMIT
                  mode = stream.read_byte rescue nil
                  stream.skip(500) rescue nil
                  case mode
                  when 0 then stream.skip_to_end rescue nil
                  when 1 then stream.stop_sending(1)
                  end
                  stream.write(Bytes.new(300)) rescue nil
                  stream.reset(2) if mode == 2
                  stream.close
                end
              end
              group.spawn do
                100.times do
                  stream = near.open_stream(timeout: LIMIT)
                  stream.write_timeout = LIMIT
                  stream.write_byte(random.rand(4).to_u8)
                  stream.write(Bytes.new(random.rand(2000))) rescue nil
                  case random.rand(4)
                  when 0 then stream.reset(3)
                  when 1 then stream.reset(3, reliable_size: 1)
                  when 2 then stream.stop_sending(4)
                  end
                  stream.close
                end
              end
            end
          end
        end
        # Everything is as in the beginning.
        { {client, server}, {server, client} }.each do |near, far|
          streams = Array.new(10) { near.open_stream(timeout: LIMIT) }
          streams.first.write_timeout = LIMIT
          streams.first.write(Bytes.new(window))
          accepted = Array.new(10) { accept(far) }
          accepted.each(&.close)
          streams.each(&.close)
        end
      end
    end

    it "wakes those who wait when there is no more hope" do
      with_session(limited(window: 10, bidi: 4)) do |client, server|
        blocked = Array.new(4) do
          near, far = stream_pair(client, server)
          {near, far, in_fiber { near.write(Bytes.new(100)) }}
        end
        opening = in_fiber { client.open_stream.id }
        sleep 20.milliseconds
        blocked[0][1].stop_sending(7)
        receive(blocked[0][2]).as(WebTransport::StopSending).code.should eq 7
        blocked[1][0].reset
        receive(blocked[1][2]).should be_a(IO::Error)
        blocked[2][0].close
        receive(blocked[2][2]).should be_a(IO::Error)
        client.close
        receive(blocked[3][2]).should be_a(WebTransport::SessionClosed)
        receive(opening).should be_a(WebTransport::SessionClosed)
      end
      expect_no_fibers
    end

    it "gives up opening a stream if the connection does not allow it" do
      config = limited
      config.http3.quic.max_streams_uni = 5
      with_session(config) do |client, server|
        # HTTP/3 has some of its own.
        expect_raises(IO::TimeoutError) { 6.times { client.open_stream(:unidirectional, timeout: 50.milliseconds) } }
        client.@flow_control.should_not be_nil
        server.closed?.should be_false
      end
    end
  end

  describe "WebTransport::Stream#reset" do
    it "lets the peer know of every stream" do
      network = Network.new(0, seed: 3)
      network.loss = 0.1
      with_session(network: network) do |client, server|
        50.times do |index|
          stream = client.open_stream(:unidirectional, timeout: LIMIT)
          stream << "0123456789"
          stream.reset(index.to_u32, reliable_size: 4)
          stream.close
        end
        codes = Array.new(50) do
          stream = accept(server, UNI)
          stream.read_timeout = LIMIT
          stream.read_string(4).should eq "0123"
          code = expect_raises(WebTransport::StreamReset) { stream.skip_to_end }.code
          stream.close
          code
        end
        codes.compact.sort!.should eq (0_u32...50_u32).to_a
      end
      network.close
    end

    it "promises only what was written" do
      with_session do |client, _|
        stream = client.open_stream
        stream << "abc"
        stream.bytes_written.should eq 3
        expect_raises(ArgumentError) { stream.reset(0_u32, reliable_size: 4) }
        expect_raises(ArgumentError) { stream.reset(0_u32, reliable_size: -1) }
        stream.reset(0_u32, reliable_size: 3)
      end
    end
  end
end

describe "WebTransport::Session#export_keying_material" do
  it "returns the same on both sides, and something else in other sessions" do
    sessions = Channel(WebTransport::Session).new(2)
    accept = handler do |request|
      session = request.accept
      sessions.send(session)
      session.wait_closed
    end
    with_server(accept) do |port|
      client = new_client(port)
      results = Array.new(2) do
        near, far = client.connect, receive(sessions)
        near.export_keying_material("label", "context".to_slice, size: 40).should eq far.export_keying_material("label", "context".to_slice, size: 40)
        near.export_keying_material("label", size: 32)
      end
      results[0].size.should eq 32
      results[0].should_not eq results[1]

      session = client.connect
      full = Raw.join(Bytes[0, 0, 0, 0, 0, 0, 0, session.id.to_u8, 5], "label".to_slice, Bytes[2], "ab".to_slice)
      session.export_keying_material("label", "ab".to_slice, size: 32)
        .should eq session.@connection.session.export_keying_material("EXPORTER-WebTransport", full, size: 32)
      {"", "x" * 256}.each do |label|
        expect_raises(ArgumentError, "Label") { session.export_keying_material(label, size: 32) }
      end
      expect_raises(ArgumentError, "Context") { session.export_keying_material("label", Bytes.new(256), size: 32) }
      session.close
      expect_raises(WebTransport::SessionClosed) { session.export_keying_material("label", size: 32) }
      client.close
    end
  end
end
