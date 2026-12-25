require "../spec_helper"

private REJECTED = 0x3994bd84_u64
private GONE     = 0x170d7b68_u64

# Accepts when told to.
private def gated(gate : Channel(Nil), sessions : Channel(WebTransport::Session)) : WebTransport::Request ->
  handler do |request|
    gate.receive?
    sessions.send(request.accept)
    request.session.try(&.wait_closed)
  end
end

describe "streams and datagrams that arrive early" do
  it "reach the client although the server sends them right after accepting" do
    handler = handler do |request|
      session = request.accept
      session.open_stream(UNI, &.<<("uni"))
      bidi = session.open_stream
      bidi << "bidi"
      bidi.close
      session.send_datagram("datagram".to_slice)
      session.wait_closed
    end
    with_server(handler) do |port|
      50.times do
        WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: config) do |session|
          accept(session, UNI).gets_to_end.should eq "uni"
          accept(session).gets_to_end.should eq "bidi"
          session.receive_datagram(LIMIT).should eq "datagram".to_slice
        end
      end
    end
  end

  it "reach the client although they overtake the response" do
    respond = ->(session : QUIC::Session) do
      connect, _ = Raw.accept_connect(session)
      session.open_stream(:unidirectional).write("\x40\x54\x00uni".to_slice)
      session.open_stream.write("\x40\x41\x00bidi".to_slice)
      session.send_datagram("\0datagram".to_slice)
      # The client reads them all while it waits.
      session.open_stream(:unidirectional).tap(&.write("\x21".to_slice)).close
      eventually { session.stats.try(&.bytes_in_flight) == 0 }
      connect.write(Raw.headers({ {":status", "200"} }))
    end
    Raw.serve(respond) do |port|
      # They need not wait, because the client knows the session already.
      config = config(&.early_streams=(0))
      config.close_timeout = 1.millisecond
      WebTransport.connect("https://127.0.0.1:#{port}/", Fixtures.client_context, config: config) do |session|
        accept(session, UNI).read_string(3).should eq "uni"
        accept(session).read_string(4).should eq "bidi"
        session.receive_datagram(LIMIT).should eq "datagram".to_slice
      end
    end
  end

  it "wait for the request and the decision of the server" do
    gate, sessions = Channel(Nil).new, Channel(WebTransport::Session).new(1)
    with_server(gated(gate, sessions)) do |port|
      Raw::Client.open(port) do |client|
        connect = client.session.open_stream
        client.datagram(0, "datagram")
        eventually { client.session.stats.try(&.bytes_in_flight) == 0 }
        streams = {client.stream(0, content: "bidi"), client.stream(0, UNI, "uni")}
        eventually { client.session.stats.try(&.bytes_in_flight) == 0 }
        connect.write(Raw.connect)
        gate.close
        session = receive(sessions)
        accept(session).read_string(4).should eq "bidi"
        accept(session, UNI).read_string(3).should eq "uni"
        session.receive_datagram(LIMIT).should eq "datagram".to_slice
        streams.each(&.stop_code.should(be_nil))
      end
    end
  end

  it "are rejected if there are too many" do
    gate, sessions = Channel(Nil).new, Channel(WebTransport::Session).new(1)
    with_server(gated(gate, sessions), config(&.early_streams=(3))) do |port|
      Raw::Client.open(port) do |client|
        connect = client.session.open_stream
        streams = Array.new(5) { client.stream(0, content: "x").tap { eventually { client.session.stats.try(&.bytes_in_flight) == 0 } } }
        streams.last(2).each do |stream|
          Raw.stop_code(stream).should eq REJECTED
          Raw.reset_code(stream).should eq REJECTED
        end
        connect.write(Raw.connect)
        gate.close
        session = receive(sessions)
        3.times { accept(session).read_string(1).should eq "x" }
        expect_raises(IO::TimeoutError) { session.accept_stream(timeout: 5.milliseconds) }
      end
    end
  end

  it "are rejected if there is no request in time" do
    with_server(idle_handler, config(&.http3.header_timeout=(50.milliseconds))) do |port|
      Raw::Client.open(port) do |client|
        stream = client.stream(40)
        Raw.stop_code(stream).should eq REJECTED
        # The connection goes on.
        client.connect
      end
    end
  end

  it "are forgotten when the connection ends" do
    with_server(idle_handler, config(&.http3.header_timeout=(1.hour))) do |port|
      Raw::Client.open(port) do |client|
        client.stream(40)
        eventually { client.session.stats.try(&.bytes_in_flight) == 0 }
      end
      eventually { !stack_fibers.includes?("WebTransport early stream") }
    end
  end

  it "are not rejected if the application takes longer to decide" do
    gate, sessions = Channel(Nil).new, Channel(WebTransport::Session).new(1)
    # The timeout for streams that wait for a request, which is there.
    with_server(gated(gate, sessions), config(&.http3.header_timeout=(100.milliseconds))) do |port|
      Raw::Client.open(port) do |client|
        client.open(BIDI, Raw.connect)
        client.stream(0, content: "x")
        sleep 200.milliseconds
        gate.close
        accept(receive(sessions)).read_string(1).should eq "x"
      end
    end
  end

  it "are refused if the session is" do
    with_server(handler { |request| request.reject(:forbidden) if request.path == "/" }) do |port|
      Raw::Client.open(port) do |client|
        connect = client.session.open_stream
        stream = client.stream(0)
        eventually { client.session.stats.try(&.bytes_in_flight) == 0 }
        connect.write(Raw.connect)
        Raw.read_headers(connect)[":status"].should eq "403"
        Raw.stop_code(stream).should eq GONE
      end
    end
  end

  it "are refused if the session is over" do
    with_server(idle_handler) do |port, server|
      Raw::Client.open(port) do |client|
        connect = client.connect
        connect.close_write
        eventually { server.sessions.empty? }
        {client.stream(0), client.stream(0, UNI)}.each { |stream| Raw.stop_code(stream).should eq GONE }
      end
    end
  end

  it "break the connection if there can never be such a session" do
    {1, 2, 3}.each do |id|
      with_server(idle_handler) do |port|
        Raw::Client.open(port) do |client|
          client.stream(id)
          client.close_code.should eq HTTP3::ErrorCode::IdError.value
        end
      end
    end
  end

  it "may come in pieces" do
    with_server(echo_handler) do |port|
      Raw::Client.open(port) do |client|
        client.connect
        stream = client.session.open_stream
        "\x40\x41\x40\x00x".each_byte do |byte|
          stream.write(Bytes[byte])
          eventually { client.session.stats.try(&.bytes_in_flight) == 0 }
        end
        stream.close_write
        stream.read_timeout = LIMIT
        stream.gets_to_end.should eq "x"
      end
    end
  end

  it "are given up if they do not say which session they are for" do
    with_server(idle_handler, config(&.http3.header_timeout=(50.milliseconds))) do |port|
      Raw::Client.open(port) do |client|
        client.connect
        incomplete = client.open(UNI, Bytes[0x40, 0x54, 0x40])
        Raw.stop_code(incomplete).should eq REJECTED
        ended = client.open(UNI, Bytes[0x40, 0x54])
        ended.close_write
        client.connect
      end
    end
  end
end
