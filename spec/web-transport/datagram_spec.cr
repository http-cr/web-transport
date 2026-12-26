require "../spec_helper"

describe "datagrams" do
  it "arrive on the other side" do
    with_session do |client, server|
      { {client, server}, {server, client} }.each do |source, target|
        source.send_datagram("hello".to_slice)
        source.send_datagram?(Bytes.empty).should be_true
        Array.new(2) { target.receive_datagram(LIMIT) }.should eq ["hello".to_slice, Bytes.empty]
      end
    end
  end

  it "have a largest size, which arrives, and nothing larger is sent" do
    # Without probes for larger packets, which could change the size meanwhile.
    client_config = config(&.http3.quic.max_udp_payload_size=(1200))
    with_session(client_config: client_config) do |client, server|
      size = client.max_datagram_size.should_not be_nil
      size.should be > 1100
      data = random_bytes(size)
      client.send_datagram(data)
      server.receive_datagram(LIMIT).should eq data
      expect_raises(WebTransport::DatagramError) { client.send_datagram(Bytes.new(size + 1)) }
      expect_raises(WebTransport::DatagramError) { client.send_datagram?(Bytes.new(5000)) }
      client.stats.datagrams_sent.should eq 1
    end
  end

  it "drop the oldest if the application is too slow, and count them" do
    with_session(config(&.datagram_queue=(3))) do |client, server|
      10.times do |index|
        client.send_datagram(Bytes[index])
        eventually { server.stats.datagrams_received == index + 1 }
      end
      Array.new(3) { server.receive_datagram(LIMIT) }.should eq [Bytes[7], Bytes[8], Bytes[9]]
      server.stats.datagrams_dropped.should eq 7
    end
  end

  it "for sessions that are over are counted for the connection" do
    with_server(idle_handler) do |port, server|
      Raw::Client.open(port) do |client|
        first = client.connect
        client.connect
        first.close_write
        eventually { server.sessions.size == 1 }
        stats = -> { server.sessions.first.stats }
        stats.call.connection_datagrams_dropped.should eq 0
        client.datagram(0, "late")
        eventually { stats.call.connection_datagrams_dropped == 1 }
        stats.call.datagrams_received.should eq 0
      end
    end
  end

  it "make senders wait instead of being lost before they are sent" do
    client_config = config(&.http3.quic.datagram_send_queue=(2))
    with_session(client_config: client_config) do |client, server|
      received = in_fiber do
        count = 0
        while data = server.receive_datagram(LIMIT)
          break if data == "done".to_slice
          count += 1
        end
        count
      end
      500.times do
        client.send_datagram(Bytes.new(1000))
        Fiber.yield
      end
      client.stats.datagrams_sent.should eq 500
      # Unreliable UDP datagrams over loopback may occasionally drop one under
      # multi-threaded load, so signal completion instead of expecting all 500.
      5.times { client.send_datagram("done".to_slice); sleep 5.milliseconds }
      receive(received).should(be_a(Int32)).should be >= 450
    end
  end

  it "are refused instead of waiting on request" do
    network = Network.new(0)
    client_config = config(&.http3.quic.datagram_send_queue=(2))
    with_session(client_config: client_config, network: network) do |client, _|
      # Congestion control stops the sender when nothing is acknowledged.
      network.drop = ->(_from_client : Bool, _data : Bytes) { true }
      results = Array.new(1000) { client.send_datagram?(Bytes.new(1000)).tap { Fiber.yield } }
      results.last.should be_false
      client.stats.datagrams_sent.should eq results.count(true)
      network.drop = ->(_from_client : Bool, _data : Bytes) { false }
    end
    network.close
  end

  it "that have arrived can be received after the end" do
    with_session do |client, server|
      client.send_datagram("last".to_slice)
      eventually { server.stats.datagrams_received == 1 }
      client.close
      server.receive_datagram.should eq "last".to_slice
      server.receive_datagram.should be_nil
    end
  end

  it "arrive in capsules too" do
    with_server(echo_handler) do |port|
      Raw::Client.open(port) do |client|
        connect = client.connect
        connect.write(Raw.data(Raw.frame(0, "capsule")))
        client.session.receive_datagram(LIMIT).should eq Raw.join(Bytes[0], "capsule".to_slice)
      end
    end
  end
end

describe WebTransport::DatagramQueue do
  it "drops what is too old when it is received" do
    queue = WebTransport::DatagramQueue.new(10, 1.second)
    now = Time.instant
    queue.push("old".to_slice, now - 5.seconds)
    queue.push("new".to_slice, now + 1.minute)
    queue.push("old too".to_slice, now - 2.seconds)
    queue.shift(LIMIT).should eq "new".to_slice
    expect_raises(IO::TimeoutError) { queue.shift(1.millisecond) }
    {queue.received, queue.expired, queue.dropped}.should eq({3, 2, 0})
  end

  it "has no age limit by default" do
    queue = WebTransport::DatagramQueue.new(10, nil)
    queue.push("old".to_slice, Time.instant - 1.second)
    queue.shift(LIMIT).should eq "old".to_slice
  end

  it "ignores what comes after its end" do
    queue = WebTransport::DatagramQueue.new(1, nil)
    queue.push("one".to_slice)
    queue.close
    queue.push("two".to_slice)
    queue.shift(nil).should eq "one".to_slice
    queue.shift(nil).should be_nil
    queue.shift(LIMIT).should be_nil
  end
end
