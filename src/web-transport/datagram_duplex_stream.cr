require "http3"

module WebTransport
  # W3C `WebTransportDatagramDuplexStream` (https://www.w3.org/TR/webtransport/#datagram-duplex-stream).
  #
  # Exposes `max_datagram_size`, `readable` / `writable` semantics, watermarks/max-age properties,
  # plus Crystal-idiomatic `write`, `read`, `receive`, `each`, and `on_datagram`.
  class DatagramDuplexStream
    property incoming_max_age : Time::Span? = nil
    property outgoing_max_age : Time::Span? = nil
    property incoming_high_water_mark : Int32 = 64
    property outgoing_high_water_mark : Int32 = 64

    @session : Session
    @on_datagram : Proc(Bytes, Nil)?
    @dispatch_started : Bool = false

    def initialize(@session : Session)
    end

    # W3C `maxDatagramSize` — maximum payload size in bytes for a single outgoing datagram.
    def max_datagram_size : Int32
      qs = @session.http3_session.connection.quic_session
      if qs.is_a?(QUIC::Session)
        raw = qs.max_datagram_size.to_i32
        overhead = HTTP3::VarInt.size(@session.id // 4_u64)
        Math.max(0, raw - overhead)
      else
        1200
      end
    end

    # Send an unreliable datagram (W3C `datagrams.writable.getWriter().write(chunk)`).
    def write(data : Bytes | String) : Nil
      @session.send_datagram_internal(data)
    end

    # Alias for `#write`.
    def send(data : Bytes | String) : Nil
      write(data)
    end

    # Non-blocking read of the next queued datagram, or `nil`.
    def read_nonblock : Bytes?
      @session.read_datagram_internal
    end

    # Blocking read of the next datagram (W3C `datagrams.readable.getReader().read()`),
    # optionally bounded by `timeout`.
    def read(timeout : Time::Span? = nil) : Bytes?
      deadline = timeout ? Time.instant + timeout : nil
      loop do
        if data = read_nonblock
          return data
        end
        return nil if @session.closed?
        if deadline && Time.instant >= deadline
          return nil
        end
        sleep 1.millisecond
      end
    end

    # Alias for `#read`.
    def receive(timeout : Time::Span? = nil) : Bytes?
      read(timeout)
    end

    # Iterate over incoming datagrams until the session closes.
    def each(& : Bytes ->) : Nil
      while data = read
        yield data
      end
    end

    # Register an asynchronous callback for each incoming datagram.
    def on_datagram(&block : Bytes ->) : self
      @on_datagram = block
      unless @dispatch_started
        @dispatch_started = true
        spawn(name: "WebTransport Datagram Reader #{@session.id}") do
          loop do
            break if @session.closed?
            if data = read_nonblock
              @on_datagram.try(&.call(data))
            else
              sleep 1.millisecond
            end
          end
        end
      end
      self
    end
  end
end
