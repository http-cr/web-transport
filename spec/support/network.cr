# Forwards datagrams between clients and a server, like a bad network with a NAT.
#
# What it does to packets is random, but the same for the same *seed* and order of
# packets.
class Network
  # Return true to drop a packet. The arguments are whether it is from the client,
  # and its content.
  property drop : (Bool, Bytes) -> Bool = ->(_from_client : Bool, _data : Bytes) { false }
  # The probabilities that something happens to a packet.
  property loss = 0.0
  property duplication = 0.0
  property reordering = 0.0
  # If set, packets of all other clients are dropped.
  property only_client : Socket::IPAddress?
  getter dropped = 0
  getter forwarded = 0
  getter port : Int32

  @front : UDPSocket
  @clients = {} of Socket::IPAddress => UDPSocket
  @clients_mutex = Mutex.new

  # Where packets of clients go that were not heard of before, or after `#rebind`.
  property server_port : Int32

  def initialize(@server_port, seed = 1, address = Socket::IPAddress.new("127.0.0.1", 0))
    @random = Random.new(seed)
    @front = bind(address)
    @port = @front.local_address.port
    spawn(name: "Network") do
      forward(@front) do |data, client|
        next if (only = @only_client) && only != client
        socket = @clients_mutex.synchronize { @clients[client] ||= connect(client) }
        pass(true, data) { |packet| socket.send(packet) }
      end
    end
  end

  def self.open(server_port : Int32, seed = 1, &)
    network = new(server_port, seed)
    begin
      yield network
    ensure
      network.close
    end
  end

  # Gives all clients another port, as seen by the server.
  def rebind : Nil
    @clients_mutex.synchronize do
      @clients.each_value(&.close)
      @clients.clear
    end
  end

  def close : Nil
    @front.close
    rebind
  end

  # Where clients connect to.
  def address : Socket::IPAddress
    @front.local_address
  end

  private def bind(address = Socket::IPAddress.new("127.0.0.1", 0)) : UDPSocket
    socket = UDPSocket.new
    socket.recv_buffer_size = 4_194_304
    socket.bind(address)
    socket
  end

  private def connect(client : Socket::IPAddress) : UDPSocket
    socket = bind
    socket.connect("127.0.0.1", @server_port)
    spawn(name: "Network") do
      forward(socket) { |data| pass(false, data) { |packet| @front.send(packet, client) } }
    end
    socket
  end

  private def forward(socket, & : Bytes, Socket::IPAddress ->) : Nil
    buffer = Bytes.new(65_536)
    loop do
      size, address = socket.receive(buffer)
      yield buffer[0, size].dup, address
    rescue IO::Error
      return if socket.closed?
    end
  end

  private def pass(from_client : Bool, data : Bytes, &send : Bytes ->) : Nil
    if @random.rand < @loss || @drop.call(from_client, data)
      @dropped += 1
      return
    end
    @forwarded += 1
    if @random.rand < @reordering
      # Others overtake it meanwhile.
      spawn do
        sleep 5.milliseconds
        attempt(data, send)
      end
    else
      attempt(data, send)
    end
    attempt(data, send) if @random.rand < @duplication
  end

  private def attempt(data, send) : Nil
    send.call(data)
  rescue IO::Error
    # The other side is gone.
  end
end
