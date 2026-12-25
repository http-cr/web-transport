require "../spec_helper"

# How much memory of both heaps is in use.
private def memory : Int64
  4.times { GC.collect }
  stats = GC.stats
  (stats.heap_size - stats.free_bytes).to_i64 + NativeHeap.used
end

describe "robustness" do
  it "loses, repeats and reorders nothing on bad networks" do
    network = Network.new(0, seed: 7)
    network.loss = 0.05
    network.duplication = 0.02
    network.reordering = 0.05
    with_server(echo_handler) do |port|
      network.server_port = port
      WebTransport.connect("https://127.0.0.1:#{network.port}/", Fixtures.client_context, config: config) do |session|
        results = Channel(Bool).new(20)
        20.times do |index|
          spawn do
            data = random_bytes(20_000, index)
            stream = session.open_stream
            stream.write(data)
            stream.close_write
            results.send(stream.getb_to_end == data)
          rescue
            results.send(false)
          end
        end
        20.times { receive(results).should be_true }
      end
    end
    network.dropped.should be > 10
    network.close
    expect_no_fibers
  end

  it "holds a limited amount of streams that nobody reads" do
    # The least that a connection can have is its window.
    server_config = config do |config|
      config.http3.quic.memory_limit = 0
      config.http3.quic.connection_window = 500_000
      config.http3.quic.max_connection_window = 500_000
    end
    client_config = config(&.http3.quic.send_buffer_size=(100_000))
    with_session(server_config, client_config) do |client, server|
      before = memory
      total = 0
      20.times do
        stream = client.open_stream
        stream.write_timeout = 20.milliseconds
        begin
          100.times do
            stream.write(Bytes.new(50_000))
            total += 50_000
          end
        rescue IO::TimeoutError
        end
      end
      # Both sides are in this process.
      total.should be < 500_000 + 20 * 100_000 + 1
      (memory - before).should be < 8_000_000
      server.closed?.should be_false
    end
  end

  it "lets others go on beside any number of streams that nobody reads" do
    server_config = config(&.http3.quic.connection_window=(500_000))
    sessions = Channel(WebTransport::Session).new(1)
    handler = handler do |request|
      session = request.accept
      next session.handle_streams { |stream| IO.copy(stream, stream) } unless request.path == "/idle"
      sessions.send(session)
      session.wait_closed
    end
    with_server(handler, server_config) do |port|
      client = new_client(port)
      idle, busy = client.connect("/idle"), client.connect("/busy")
      # Many times the window of the connection.
      20.times do
        idle.open_stream do |stream|
          stream.write_timeout = LIMIT
          stream.write(Bytes.new(200_000))
        end
      end
      exchange(busy, "x" * 100_000).bytesize.should eq 100_000
      session = receive(sessions)
      20.times { accept(session).getb_to_end.size.should eq 200_000 }
      client.close
    end
  end

  it "keeps all streams of a peer that may open many" do
    server_config = config(&.http3.quic.max_streams_bidi=(2000))
    with_session(server_config) do |client, server|
      WaitGroup.wait do |group|
        1500.times { |index| group.spawn { client.open_stream(timeout: LIMIT, &.<<(index)) } }
      end
      Array.new(1500) { accept(server).gets_to_end.to_i }.sort!.should eq (0...1500).to_a
    end
  end

  it "holds a limited amount of datagrams that nobody receives" do
    with_session do |client, server|
      before = memory
      20_000.times { client.send_datagram(Bytes.new(1000)) }
      (memory - before).should be < 3_000_000
      # The rest was lost on the way.
      eventually { server.stats.datagrams_dropped > 1000 }
      count = 0
      client.close
      while server.receive_datagram
        count += 1
      end
      count.should be <= 128
    end
  end

  it "does not reserve memory because of what a header says" do
    with_server(echo_handler) do |port|
      Raw::Client.open(port) do |client|
        before = memory
        16.times do
          # A frame of 1 GB, with a capsule of 1 GB.
          client.connect.write(Raw.join(Raw.varint(0), Raw.varint(1 << 30), Raw.varint(0x1234), Raw.varint(1 << 30)))
        end
        (memory - before).should be < 5_000_000
        # Others are served meanwhile.
        WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: config) do |session|
          session.open_stream do |stream|
            stream << "x"
            stream.close_write
            stream.gets_to_end.should eq "x"
          end
        end
      end
    end
  end

  it "serves others while a client sends incomplete requests and streams" do
    with_server(echo_handler) do |port|
      Raw::Client.open(port) do |client|
        {Bytes[1], Bytes[1, 0x40], Bytes[0x40], Bytes[0x40, 0x41], Bytes[1, 100, 0, 0]}.each { |start| client.open(BIDI, start) }
        {Bytes[0x40], Bytes[0x40, 0x54]}.each { |start| client.open(UNI, start) }
        # A client that is not hostile, although its headers do not fit into a packet.
        WebTransport.connect("https://127.0.0.1:#{port}/#{"x" * 6000}", Fixtures.client_context, config: config) do |session|
          session.send_datagram("x".to_slice)
          session.receive_datagram(LIMIT).should eq "x".to_slice
        end
        client.session.closed?.should be_false
      end
    end
  end

  it "survives resets with any code" do
    with_server(echo_handler) do |port|
      Raw::Client.open(port) do |client|
        client.connect
        {0_u64, 0x10c_u64, 0x52e4a40fa8db_u64, 0x3fffffffffffffff_u64}.each do |code|
          stream = client.stream(0, content: "x")
          stream.read_timeout = LIMIT
          stream.read_char.should eq 'x'
          stream.stop_sending(code)
          stream.reset(code)
        end
        stream = client.stream(0, content: "alive")
        stream.close_write
        stream.read_timeout = LIMIT
        stream.gets_to_end.should eq "alive"
      end
    end
  end

  it "keeps nothing of streams that are over while the session goes on" do
    with_session do |client, server|
      # The first time also shows what others have left behind.
      growth = Array.new(4) do
        before = memory
        3000.times do
          near, far = stream_pair(client, server)
          {near, far}.each(&.close_write)
          {near, far}.each(&.skip_to_end)
        end
        memory - before
      end.skip(1)
      growth.min.should be < 3000 * 200
    end
  end

  it "keeps nothing of connections that are over" do
    with_server(idle_handler) do |port|
      client = new_client(port)
      use = -> do
        200.times do
          client.connect(&.id)
          client.close
        end
        eventually { stack_fibers.none?(&.starts_with?("QUIC::Session")) }
      end
      use.call
      growth = Array.new(3) do
        before = memory
        use.call
        memory - before
      end
      growth.min.should be < 200 * 10_000
    end
  end

  it "keeps nothing of sessions and connections that are over" do
    with_server(echo_handler) do |port, server|
      client = new_client(port)
      use = -> do
        10.times do |_|
          client.connect do |session|
            session.open_stream { |stream| stream << "x" }
            session.open_stream(UNI)
            session.send_datagram("x".to_slice)
          end
        end
        client.close
        Raw::Client.open(port) do |raw|
          raw.connect
          raw.stream(0)
          raw.stream(400)
        end
        # Connections last a little longer than their sessions.
        eventually { server.sessions.empty? && stack_fibers.none?(&.starts_with?("QUIC::Session")) }
        nil
      end
      20.times { use.call }
      # Pools of buffers can grow once, but a leak shows every time.
      growth = Array.new(3) do
        before = memory
        20.times { use.call }
        memory - before
      end
      growth.min.should be < 200 * 10_000
    end
    expect_no_fibers
  end
end
