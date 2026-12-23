require "http3"
require "./error"
require "./close_info"
require "./stats"
require "./streams/helpers"
require "./streams/send_stream"
require "./streams/receive_stream"
require "./streams/bidirectional_stream"
require "./streams/incoming_stream_reader"
require "./datagram_duplex_stream"

module WebTransport
  # Base WebTransport session shared by both `Client` and `ServerSession`.
  #
  # Aligns with the W3C `WebTransport` interface (`#datagrams`,
  # `#create_bidirectional_stream`, `#create_unidirectional_stream`,
  # `#incoming_bidirectional_streams`, `#incoming_unidirectional_streams`,
  # `#ready?`, `#closed?`, `#draining?`, `#wait_closed`, `#close`, `#stats`)
  # while embracing idiomatic Crystal blocks and `IO`.
  #
  # ```
  # session.on_drain do
  #   puts "Peer requested graceful drain"
  # end
  #
  # session.create_bidirectional_stream do |stream|
  #   stream.send("hello")
  #   if reply = stream.receive
  #     puts String.new(reply)
  #   end
  # end
  # ```
  class Session
    # Lifecycle state of a WebTransport `Session`.
    #
    # ```
    # case session.state
    # when WebTransport::Session::State::Connected
    #   puts "Session is active"
    # when WebTransport::Session::State::Draining
    #   puts "Session is draining"
    # when WebTransport::Session::State::Closed
    #   puts "Session is closed"
    # end
    # ```
    enum State
      # Handshake is in progress and the session has not yet been accepted.
      Connecting

      # Session is open and ready for streams and datagrams.
      Connected

      # Peer or local endpoint initiated a graceful drain (`DRAIN_WEBTRANSPORT_SESSION`).
      Draining

      # Session has been closed and can no longer open streams or send datagrams.
      Closed
    end

    # Underlying low-level `HTTP3::WebTransportSession`.
    getter http3_session : HTTP3::WebTransportSession

    # Current lifecycle `State` of the session.
    getter state : State

    # `CloseInfo` recorded when the session closed, or `nil` while still open.
    getter close_info : CloseInfo?

    # Reader for peer-initiated bidirectional streams (W3C `incomingBidirectionalStreams`).
    getter incoming_bidirectional_streams : IncomingStreamReader(BidirectionalStream)

    # Reader for peer-initiated unidirectional receive streams (W3C `incomingUnidirectionalStreams`).
    getter incoming_unidirectional_streams : IncomingStreamReader(ReceiveStream)

    # Unreliable datagram duplex stream (W3C `datagrams` / `WebTransportDatagramDuplexStream`).
    getter datagrams : DatagramDuplexStream

    @stats : Stats
    @on_drain : Proc(Nil)?
    @on_close_callbacks : Array(Proc(CloseInfo, Nil))
    @closed_channel : Channel(CloseInfo)
    @capsule_loop_started : Bool = false

    # Creates a new `Session` wrapping `http3_session` in the given initial `state`.
    #
    # Normally constructed via `Client.new` or `ServerSession.new`.
    #
    # ```
    # session = WebTransport::Session.new(http3_wt_session)
    # session.ready? # => true
    # ```
    def initialize(@http3_session : HTTP3::WebTransportSession, @state : State = State::Connected)
      @stats = Stats.new
      @on_close_callbacks = [] of Proc(CloseInfo, Nil)
      @incoming_bidirectional_streams = IncomingStreamReader(BidirectionalStream).new
      @incoming_unidirectional_streams = IncomingStreamReader(ReceiveStream).new
      @closed_channel = Channel(CloseInfo).new(1)
      @datagrams = uninitialized DatagramDuplexStream
      @datagrams = DatagramDuplexStream.new(self)

      wire_stream_callbacks
      start_capsule_loop if @state == State::Connected
    end

    # Returns the QUIC stream ID of the Extended CONNECT stream (the WebTransport Session ID).
    #
    # ```
    # puts "Session ID: #{session.id}"
    # ```
    def id : UInt64
      @http3_session.session_id
    end

    # Returns the HTTP request target path from the Extended CONNECT handshake.
    #
    # ```
    # puts "Connected to path: #{session.path}"
    # ```
    def path : String
      @http3_session.path
    end

    # Returns the HTTP headers from the Extended CONNECT handshake request.
    #
    # ```
    # auth = session.headers["authorization"]?
    # ```
    def headers : HTTP::Headers
      @http3_session.request_headers
    end

    # Returns the `Origin` header from the Extended CONNECT request, or `nil` if absent.
    #
    # ```
    # puts "Origin: #{session.origin}"
    # ```
    def origin : String?
      @http3_session.request_headers["origin"]?
    end

    # Returns `true` if the session is in `State::Connected` (W3C `ready` state).
    #
    # ```
    # if session.ready?
    #   session.datagrams.write("hello")
    # end
    # ```
    def ready? : Bool
      @state == State::Connected
    end

    # Alias for `#ready?`. Returns `true` when the session is connected.
    #
    # ```
    # puts "Connected!" if session.connected?
    # ```
    def connected? : Bool
      ready?
    end

    # Returns `true` if the session is in `State::Draining` (W3C `draining` state).
    #
    # ```
    # if session.draining?
    #   puts "Stop opening new streams; session is draining"
    # end
    # ```
    def draining? : Bool
      @state == State::Draining
    end

    # Returns `true` if the session is in `State::Closed` (W3C `closed` state).
    #
    # ```
    # break if session.closed?
    # ```
    def closed? : Bool
      @state == State::Closed
    end

    # Blocks until the session closes and returns its `CloseInfo` (W3C `await wt.closed`),
    # or returns `nil` if `timeout` elapses first.
    #
    # ```
    # if info = session.wait_closed(timeout: 10.seconds)
    #   puts "Closed with code #{info.close_code}: #{info.reason}"
    # end
    # ```
    def wait_closed(timeout : Time::Span? = nil) : CloseInfo?
      if info = @close_info
        return info
      end
      if timeout
        select
        when info = @closed_channel.receive?
          info || @close_info
        when timeout(timeout)
          nil
        end
      else
        @closed_channel.receive? || @close_info
      end
    end

    # Returns a snapshot of session stream and datagram statistics (W3C `getStats()`).
    #
    # ```
    # stats = session.stats
    # puts "Opened #{stats.bidi_streams_opened} bidi streams, sent #{stats.datagrams.sent} datagrams"
    # ```
    def stats : Stats
      @stats
    end

    # Opens a new bidirectional stream (W3C `createBidirectionalStream(options)`).
    #
    # Raises `SessionError` if the session is not connected or draining.
    #
    # ```
    # opts = WebTransport::SendStreamOptions.new(send_order: 10_i64)
    # stream = session.create_bidirectional_stream(opts)
    # stream.send("request")
    # stream.finish
    # ```
    def create_bidirectional_stream(options : SendStreamOptions = SendStreamOptions.new) : BidirectionalStream
      ensure_open_for_streams!
      qs = @http3_session.open_bidi_stream
      @stats.bidi_streams_opened += 1
      BidirectionalStream.new(qs, send_order: options.send_order)
    end

    # Opens a new bidirectional stream with a keyword `send_order` priority hint.
    #
    # ```
    # stream = session.create_bidirectional_stream(send_order: 100_i64)
    # stream.send("high-priority")
    # stream.finish
    # ```
    def create_bidirectional_stream(*, send_order : Int64?) : BidirectionalStream
      create_bidirectional_stream(SendStreamOptions.new(send_order: send_order))
    end

    # Opens a new bidirectional stream, yields it to the block, and automatically
    # half-closes the write side (`BidirectionalStream#finish`) when the block exits.
    #
    # ```
    # session.create_bidirectional_stream do |stream|
    #   stream.send("ping")
    #   if reply = stream.receive
    #     puts String.new(reply)
    #   end
    # end
    # ```
    def create_bidirectional_stream(options : SendStreamOptions = SendStreamOptions.new, & : BidirectionalStream ->)
      stream = create_bidirectional_stream(options)
      begin
        yield stream
      ensure
        stream.finish unless stream.finished_writing?
      end
    end

    # Opens a new send-only unidirectional stream (W3C `createUnidirectionalStream(options)`).
    #
    # Raises `SessionError` if the session is not connected or draining.
    #
    # ```
    # stream = session.create_unidirectional_stream
    # stream.send("one-way notification")
    # stream.finish
    # ```
    def create_unidirectional_stream(options : SendStreamOptions = SendStreamOptions.new) : SendStream
      ensure_open_for_streams!
      qs = @http3_session.open_uni_stream
      @stats.uni_streams_opened += 1
      SendStream.new(qs, send_order: options.send_order)
    end

    # Opens a new send-only unidirectional stream with a keyword `send_order` priority hint.
    #
    # ```
    # stream = session.create_unidirectional_stream(send_order: 50_i64)
    # stream.send("telemetry")
    # stream.finish
    # ```
    def create_unidirectional_stream(*, send_order : Int64?) : SendStream
      create_unidirectional_stream(SendStreamOptions.new(send_order: send_order))
    end

    # Opens a new send-only unidirectional stream, yields it to the block, and
    # automatically finishes writing (`SendStream#finish`) when the block exits.
    #
    # ```
    # session.create_unidirectional_stream do |stream|
    #   stream.send("event-payload")
    # end
    # ```
    def create_unidirectional_stream(options : SendStreamOptions = SendStreamOptions.new, & : SendStream ->)
      stream = create_unidirectional_stream(options)
      begin
        yield stream
      ensure
        stream.finish unless stream.closed?
      end
    end

    # Signals a graceful drain to the peer by sending a `DRAIN_WEBTRANSPORT_SESSION`
    # capsule (`0x78ae`) and transitioning to `State::Draining`.
    #
    # Has no effect if the session is already draining or closed.
    #
    # ```
    # session.drain
    # ```
    def drain : Nil
      return if closed? || draining?
      @state = State::Draining
      @http3_session.drain
    end

    # Closes the session using a `CloseInfo` struct (W3C `close(closeInfo)`),
    # transmitting a `CLOSE_WEBTRANSPORT_SESSION` capsule (`0x2843`).
    #
    # ```
    # session.close(WebTransport::CloseInfo.new(close_code: 1000_u32, reason: "done"))
    # ```
    def close(close_info : CloseInfo) : Nil
      close(close_code: close_info.close_code, reason: close_info.reason)
    end

    # Closes the session with `close_code` and `reason` (W3C `close({ closeCode, reason })`),
    # transmitting a `CLOSE_WEBTRANSPORT_SESSION` capsule (`0x2843`).
    #
    # Raises `ArgumentError` if `reason.bytesize` exceeds `CloseInfo::MAX_REASON_BYTES`.
    #
    # ```
    # session.close(close_code: 0_u32, reason: "shutdown")
    # ```
    def close(close_code : UInt32 = 0_u32, reason : String = "") : Nil
      return if closed?
      info = CloseInfo.new(close_code, reason)
      @state = State::Closed
      @close_info = info
      begin
        @http3_session.close(close_code, reason)
      rescue ex
        Log.debug(exception: ex) { "Error closing underlying HTTP/3 WebTransport session #{id}" }
      end
      finalize_closed(info)
    end

    # Registers a callback invoked when the peer sends a `DRAIN_WEBTRANSPORT_SESSION`
    # capsule, returning `self`.
    #
    # ```
    # session.on_drain do
    #   puts "Server is draining; migrate to a new session"
    # end
    # ```
    def on_drain(&block : ->) : self
      @on_drain = block
      self
    end

    # Registers a callback invoked with `CloseInfo` when the session closes (either
    # locally or via a peer `CLOSE_WEBTRANSPORT_SESSION` capsule), returning `self`.
    #
    # If the session is already closed, the callback is spawned immediately.
    #
    # ```
    # session.on_close do |info|
    #   puts "Session closed (#{info.close_code}): #{info.reason}"
    # end
    # ```
    def on_close(&block : CloseInfo ->) : self
      if info = @close_info
        spawn { block.call(info) }
      else
        @on_close_callbacks << block
      end
      self
    end

    # :nodoc:
    protected def send_datagram_internal(data : Bytes | String) : Nil
      raise SessionError.new("WebTransport session is closed") if closed?
      payload = data.is_a?(String) ? data.to_slice : data
      @http3_session.send_datagram(payload)
      dg = @stats.datagrams
      dg.sent += 1
      @stats.datagrams = dg
    end

    # :nodoc:
    protected def read_datagram_internal : Bytes?
      if data = @http3_session.read_datagram
        dg = @stats.datagrams
        dg.received += 1
        @stats.datagrams = dg
        data
      end
    end

    protected def ensure_open_for_streams! : Nil
      unless @state == State::Connected || @state == State::Draining
        raise SessionError.new("WebTransport session is not connected (state=#{@state})")
      end
    end

    protected def start_capsule_loop : Nil
      return if @capsule_loop_started
      @capsule_loop_started = true

      spawn(name: "WebTransport Capsule Reader #{id}") do
        loop do
          break if @state == State::Closed
          capsule = begin
            @http3_session.read_capsule
          rescue ex
            Log.debug(exception: ex) { "Error reading WebTransport capsule on session #{id}" }
            nil
          end

          case capsule
          when HTTP3::Capsule::DrainWebTransportSessionCapsule
            @state = State::Draining unless @state == State::Closed
            @on_drain.try(&.call)
          when HTTP3::Capsule::CloseWebTransportSessionCapsule
            reason = truncate_close_reason(capsule.error_message)
            info = CloseInfo.new(capsule.error_code, reason)
            @state = State::Closed
            @close_info = info
            finalize_closed(info)
            break
          when nil
            break if @http3_session.stream.quic_stream.finished_reading?
            sleep 2.milliseconds
          end
        end
      end
    end

    private def truncate_close_reason(reason : String) : String
      return reason if reason.bytesize <= CloseInfo::MAX_REASON_BYTES

      bytes = reason.to_slice
      limit = CloseInfo::MAX_REASON_BYTES
      # Back off any trailing UTF-8 continuation bytes so we don't split a codepoint
      while limit > 0 && (bytes[limit] & 0xc0_u8) == 0x80_u8
        limit -= 1
      end
      String.new(bytes[0, limit])
    end

    private def finalize_closed(info : CloseInfo) : Nil
      @incoming_bidirectional_streams.close
      @incoming_unidirectional_streams.close
      begin
        @closed_channel.send(info)
      rescue Channel::ClosedError
      end
      @closed_channel.close
      callbacks = @on_close_callbacks.dup
      @on_close_callbacks.clear
      callbacks.each(&.call(info))
    end

    private def wire_stream_callbacks : Nil
      @http3_session.on_bidi_stream = ->(qs : QUIC::Stream) do
        @stats.bidi_streams_accepted += 1
        @incoming_bidirectional_streams.push(BidirectionalStream.new(qs))
        nil
      end

      @http3_session.on_uni_stream = ->(qs : QUIC::Stream) do
        @stats.uni_streams_accepted += 1
        @incoming_unidirectional_streams.push(ReceiveStream.new(qs))
        nil
      end
    end
  end
end
