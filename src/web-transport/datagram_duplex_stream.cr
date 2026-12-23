require "http3"

module WebTransport
  # W3C `WebTransportDatagramDuplexStream` ([spec](https://www.w3.org/TR/webtransport/#datagram-duplex-stream)).
  #
  # Provides unreliable, unordered QUIC datagram transmission and reception for a
  # `Session`, exposing `max_datagram_size`, queue watermark and max-age properties,
  # and Crystal-idiomatic `#write`, `#read`, `#receive`, `#each`, and `#on_datagram` methods.
  #
  # ```
  # # Send a datagram
  # session.datagrams.write("ping")
  #
  # # Receive a single datagram with a timeout
  # if payload = session.datagrams.read(timeout: 2.seconds)
  #   puts String.new(payload)
  # end
  #
  # # Or subscribe asynchronously
  # session.datagrams.on_datagram do |data|
  #   puts "Received #{data.size} bytes"
  # end
  # ```
  class DatagramDuplexStream
    # Maximum age for buffered incoming datagrams before they may be dropped (`incomingMaxAge`).
    property incoming_max_age : Time::Span? = nil

    # Maximum age for queued outgoing datagrams before they expire (`outgoingMaxAge`).
    property outgoing_max_age : Time::Span? = nil

    # High-water mark (in datagrams) for the incoming datagram queue (`incomingHighWaterMark`).
    property incoming_high_water_mark : Int32 = 64

    # High-water mark (in datagrams) for the outgoing datagram queue (`outgoingHighWaterMark`).
    property outgoing_high_water_mark : Int32 = 64

    @session : Session
    @on_datagram : Proc(Bytes, Nil)?
    @dispatch_started : Bool = false

    # Creates a new `DatagramDuplexStream` bound to `session`.
    #
    # Normally accessed via `Session#datagrams` rather than constructed directly.
    #
    # ```
    # datagrams = WebTransport::DatagramDuplexStream.new(session)
    # datagrams.max_datagram_size
    # ```
    def initialize(@session : Session)
    end

    # Returns the maximum payload size in bytes for a single outgoing datagram
    # (W3C `maxDatagramSize`), accounting for the HTTP/3 Quarter Stream ID VarInt prefix.
    #
    # ```
    # limit = session.datagrams.max_datagram_size
    # puts "Max datagram payload: #{limit} bytes"
    # ```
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

    # Sends an unreliable datagram payload (`Bytes` or `String`), corresponding to
    # W3C `datagrams.writable.getWriter().write(chunk)`.
    #
    # Raises `SessionError` if the session is already closed.
    #
    # ```
    # session.datagrams.write("heartbeat")
    # session.datagrams.write(Bytes[1, 2, 3, 4])
    # ```
    def write(data : Bytes | String) : Nil
      @session.send_datagram_internal(data)
    end

    # Alias for `#write`. Sends an unreliable datagram payload (`Bytes` or `String`).
    #
    # ```
    # session.datagrams.send("heartbeat")
    # ```
    def send(data : Bytes | String) : Nil
      write(data)
    end

    # Performs a non-blocking read of the next queued incoming datagram.
    #
    # Returns `nil` immediately if no datagram is currently buffered.
    #
    # ```
    # if data = session.datagrams.read_nonblock
    #   puts "Got datagram: #{String.new(data)}"
    # end
    # ```
    def read_nonblock : Bytes?
      @session.read_datagram_internal
    end

    # Performs a blocking read of the next incoming datagram (W3C
    # `datagrams.readable.getReader().read()`), optionally bounded by `timeout`.
    #
    # Returns `nil` when the session closes or `timeout` elapses without a datagram.
    #
    # ```
    # if data = session.datagrams.read(timeout: 5.seconds)
    #   puts "Got datagram: #{String.new(data)}"
    # end
    # ```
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

    # Alias for `#read`. Blocks until the next datagram arrives, the session closes,
    # or `timeout` elapses.
    #
    # ```
    # if data = session.datagrams.receive(timeout: 1.second)
    #   puts "Received #{data.size} bytes"
    # end
    # ```
    def receive(timeout : Time::Span? = nil) : Bytes?
      read(timeout)
    end

    # Yields each incoming datagram until the session closes.
    #
    # ```
    # session.datagrams.each do |data|
    #   puts "Datagram: #{String.new(data)}"
    # end
    # ```
    def each(& : Bytes ->) : Nil
      while data = read
        yield data
      end
    end

    # Registers an asynchronous callback invoked in a background fiber for each
    # incoming datagram, returning `self`.
    #
    # ```
    # session.datagrams.on_datagram do |data|
    #   session.datagrams.write(data) # echo back
    # end
    # ```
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
