require "http3"
require "./error"
require "./stream"

module WebTransport
  # W3C `WebTransportDatagramStats` (https://www.w3.org/TR/webtransport/#dictdef-webtransportdatagramstats).
  struct DatagramStats
    property dropped_incoming : UInt64 = 0_u64
    property expired_outgoing : UInt64 = 0_u64
    property lost_outgoing : UInt64 = 0_u64
    property sent : UInt64 = 0_u64
    property received : UInt64 = 0_u64
  end

  # W3C `WebTransportConnectionStats` (https://www.w3.org/TR/webtransport/#dictdef-webtransportconnectionstats).
  struct Stats
    property datagrams : DatagramStats = DatagramStats.new
    property bidi_streams_opened : UInt64 = 0_u64
    property bidi_streams_accepted : UInt64 = 0_u64
    property uni_streams_opened : UInt64 = 0_u64
    property uni_streams_accepted : UInt64 = 0_u64
  end

  # Base WebTransport session shared by both Client (`WebTransport::Client`) and Server (`WebTransport::ServerSession`).
  #
  # Aligns with the W3C `WebTransport` interface (`datagrams`, `create_bidirectional_stream`,
  # `create_unidirectional_stream`, `incoming_bidirectional_streams`, `incoming_unidirectional_streams`,
  # `ready?`, `closed?`, `draining?`, `close`, `stats`) while embracing idiomatic Crystal blocks and `IO`.
  class Session
    enum State
      Connecting
      Connected
      Draining
      Closed
    end

    getter http3_session : HTTP3::WebTransportSession
    getter state : State
    getter close_info : CloseInfo?

    # W3C `incomingBidirectionalStreams`
    getter incoming_bidirectional_streams : IncomingStreamReader(BidirectionalStream)

    # W3C `incomingUnidirectionalStreams`
    getter incoming_unidirectional_streams : IncomingStreamReader(ReceiveStream)

    # W3C `datagrams` (`WebTransportDatagramDuplexStream`)
    getter datagrams : DatagramDuplexStream

    @stats : Stats
    @on_drain : Proc(Nil)?
    @on_close_callbacks : Array(Proc(CloseInfo, Nil))
    @closed_channel : Channel(CloseInfo)
    @capsule_loop_started : Bool = false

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

    # The QUIC stream ID of the Extended CONNECT stream (WebTransport Session ID).
    def id : UInt64
      @http3_session.session_id
    end

    def path : String
      @http3_session.path
    end

    def headers : HTTP::Headers
      @http3_session.request_headers
    end

    def origin : String?
      @http3_session.request_headers["origin"]?
    end

    # W3C `ready` state check.
    def ready? : Bool
      @state == State::Connected
    end

    def connected? : Bool
      ready?
    end

    # W3C `draining` state check.
    def draining? : Bool
      @state == State::Draining
    end

    # W3C `closed` state check.
    def closed? : Bool
      @state == State::Closed
    end

    # Block until the session closes and return its `CloseInfo` (W3C `await wt.closed`).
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

    # W3C `getStats()` — returns a snapshot of session stream & datagram statistics.
    def stats : Stats
      @stats
    end

    # W3C `createBidirectionalStream(options)` — opens a new bidirectional stream.
    def create_bidirectional_stream(options : SendStreamOptions = SendStreamOptions.new) : BidirectionalStream
      ensure_open_for_streams!
      qs = @http3_session.open_bidi_stream
      @stats.bidi_streams_opened += 1
      BidirectionalStream.new(qs, send_order: options.send_order)
    end

    # Idiomatic Crystal overload with keyword `send_order`.
    def create_bidirectional_stream(*, send_order : Int64?) : BidirectionalStream
      create_bidirectional_stream(SendStreamOptions.new(send_order: send_order))
    end

    # Block form: yields the stream and half-closes the write side when the block exits.
    def create_bidirectional_stream(options : SendStreamOptions = SendStreamOptions.new, & : BidirectionalStream ->)
      stream = create_bidirectional_stream(options)
      begin
        yield stream
      ensure
        stream.finish unless stream.finished_writing?
      end
    end

    # W3C `createUnidirectionalStream(options)` — opens a new send-only unidirectional stream.
    def create_unidirectional_stream(options : SendStreamOptions = SendStreamOptions.new) : SendStream
      ensure_open_for_streams!
      qs = @http3_session.open_uni_stream
      @stats.uni_streams_opened += 1
      SendStream.new(qs, send_order: options.send_order)
    end

    # Idiomatic Crystal overload with keyword `send_order`.
    def create_unidirectional_stream(*, send_order : Int64?) : SendStream
      create_unidirectional_stream(SendStreamOptions.new(send_order: send_order))
    end

    # Block form: yields the send stream and finishes writing when the block exits.
    def create_unidirectional_stream(options : SendStreamOptions = SendStreamOptions.new, & : SendStream ->)
      stream = create_unidirectional_stream(options)
      begin
        yield stream
      ensure
        stream.finish unless stream.closed?
      end
    end

    # Signal graceful drain to the peer via `DRAIN_WEBTRANSPORT_SESSION` capsule (0x78ae).
    def drain : Nil
      return if closed? || draining?
      @state = State::Draining
      @http3_session.drain
    end

    # W3C `close(closeInfo)` — sends `CLOSE_WEBTRANSPORT_SESSION` capsule (0x2843).
    def close(close_info : CloseInfo) : Nil
      close(close_code: close_info.close_code, reason: close_info.reason)
    end

    # W3C `close({ closeCode, reason })` — sends `CLOSE_WEBTRANSPORT_SESSION` capsule (0x2843).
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

    # Callback invoked when the peer sends `DRAIN_WEBTRANSPORT_SESSION`.
    def on_drain(&block : ->) : self
      @on_drain = block
      self
    end

    # Callback invoked when the session closes (locally or via peer `CLOSE_WEBTRANSPORT_SESSION`).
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
