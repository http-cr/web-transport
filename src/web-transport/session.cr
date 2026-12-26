module WebTransport
  # A WebTransport session, from either side. From `Request#accept`, or
  # `Client#connect`.
  #
  # ```
  # WebTransport.connect("https://localhost:4433/") do |session|
  #   session.send_datagram("ping".to_slice)
  #   session.receive_datagram(timeout: 5.seconds) # => "ping".to_slice
  # end
  # ```
  #
  # Nothing that the peer does before the application looks is missed. Streams wait for
  # `#accept_stream`; when there are as many as the peer may have open, it has to wait.
  # Datagrams wait for `#receive_datagram`, but if there are too many, the oldest are
  # dropped.
  #
  # When the session is over, for whatever reason, all fibers waiting for something of
  # it wake up: `#accept_stream` and `#receive_datagram` return nil, and everything
  # else raises `SessionClosed`, whose `SessionClosed#info` is `#close_info`.
  #
  # **Closing a session ends its streams at once**, on both sides, also those that were
  # closed but still have data to send. What the other application has not read is lost,
  # even if it has arrived. So when it matters, let the last word be an answer of the
  # peer, and close after that.
  class Session
    private CLOSE_SESSION = 0x2843_u64
    private DRAIN_SESSION = 0x78ae_u64
    private CAPSULES      = {HTTP3::Capsule::DATAGRAM, CLOSE_SESSION, DRAIN_SESSION}
    # WT_MAX_STREAM_DATA and WT_STREAM_DATA_BLOCKED of WebTransport over HTTP/2, which must
    # not be used here.
    private PROHIBITED  = {0x190b4d3e_u64, 0x190b4d42_u64}
    private MIN_CLEANUP = 32

    # What the server has selected of the application protocols that the client
    # offers. Nil if it did not.
    getter protocol : String?

    # Which version of the protocol both sides speak.
    getter draft : Draft

    # :nodoc:
    getter config : Config

    # Nil if the peer has none, or the draft.
    #
    # :nodoc:
    getter flow_control : FlowControl?

    # Guards the streams, the close info and *begun*, and is never held while waiting.
    @mutex = Sync::Mutex.new
    # Those that QUIC is not done with, even if the application is. Some others are left
    # until there are *cleanup_size*.
    @streams = {} of Int64 => Stream
    @cleanup_size = MIN_CLEANUP
    @close_info : CloseInfo?
    # Whether both sides know that there is a session.
    @begun : Bool
    # Closed as soon as there is close info.
    @over = Channel(Nil).new
    # Closed when the peer was told, and nothing is left to do.
    @done = Channel(Nil).new
    @draining = Channel(Nil).new
    # Streams count against the limit of the peer until they are taken from here, so they
    # always fit.
    @incoming : {bidirectional: Channel(Stream), unidirectional: Channel(Stream)}
    @datagrams : DatagramQueue

    @streams_opened = Atomic(UInt64).new(0)
    @streams_received = Atomic(UInt64).new(0)
    @datagrams_sent = Atomic(UInt64).new(0)

    # *on_done* is called when the session has ended. Unless it has *begun*, which means
    # that the server has accepted, it does so with `#start`.
    #
    # :nodoc:
    def initialize(@connection : HTTP3::Connection, @tunnel : HTTP3::Tunnel, @config, *, @draft : Draft, @begun : Bool, &@on_done : Session ->)
      quic = @config.http3.quic
      @incoming = {
        bidirectional:  Channel(Stream).new(Math.max(quic.max_streams_bidi, 1)),
        unidirectional: Channel(Stream).new(Math.max(quic.max_streams_uni, 1)),
      }
      @datagrams = DatagramQueue.new(@config.datagram_queue, @config.datagram_max_age)
      # Only capsules are written to it, which are few, small and urgent.
      @tunnel.write_timeout = @config.close_timeout
      @tunnel.priority = HTTP3::Priority.new(0, incremental: true)
      settings = @connection.peer_settings
      if @draft.reliable? && FlowControl.enabled?(settings)
        @flow_control = FlowControl.new(@config, settings) { send_limits }
      end
    end

    # Handles what the peer does until the session is over. Raises `SessionClosed` if it
    # was closed before it has begun.
    #
    # :nodoc:
    def start(@protocol : String?) : Nil
      @mutex.synchronize do
        if (info = @close_info) && !@begun
          raise SessionClosed.new(info)
        end
        @begun = true
      end
      @tunnel.on_datagram { |data| @datagrams.push(data) }
      spawn(name: "WebTransport session") { receive_capsules }
    end

    # Whether both sides know that there is a session.
    #
    # :nodoc:
    def begun? : Bool
      @mutex.synchronize { @begun }
    end

    # The ID, which is unique among the sessions of the connection, and the same for
    # both sides.
    def id : UInt64
      @tunnel.id
    end

    # Whether this is the side of the server.
    def server? : Bool
      @connection.server?
    end

    # The address of the peer. It can change at any time.
    def remote_address : Socket::IPAddress
      @connection.session.remote_address
    end

    # Streams

    # Opens a stream. The peer notices at once. Waits while it does not allow another
    # one.
    #
    # Raises `SessionClosed` if the session is over, and `IO::TimeoutError` if there is
    # no stream within *timeout*.
    def open_stream(kind : StreamKind = StreamKind::Bidirectional, *, timeout : Time::Span? = nil) : Stream
      deadline = Time.instant + timeout if timeout
      wait_allowed(kind, deadline)
      quic = begin
        @connection.session.open_stream(kind, timeout: WebTransport.left(deadline), cancel: @over)
      rescue error
        @flow_control.try(&.give_back_stream(kind))
        raise SessionClosed.new(wait_closed) if error.is_a?(QUIC::ConnectionError | QUIC::Cancelled)
        raise error
      end
      stream = Stream.new(self, quic, header(kind))
      unless register(stream)
        stream.close
        raise SessionClosed.new(wait_closed)
      end
      @streams_opened.add(1)
      stream.begin
      stream
    end

    # Waits until the peer allows another stream in this session.
    private def wait_allowed(kind, deadline) : Nil
      loop do
        check_open
        change = begin
          @flow_control.try(&.take_stream(kind))
        rescue IO::Error
          raise SessionClosed.new(wait_closed)
        end
        return unless change
        next if WebTransport.wait(change, deadline)
        raise IO::TimeoutError.new("The peer allows no further stream in this session")
      end
    end

    # What a stream begins with.
    private def header(kind) : Bytes
      header = IO::Memory.new(16)
      HTTP3::Varint.write(header, kind.bidirectional? ? Extension::FRAME_TYPE : Extension::STREAM_TYPE)
      HTTP3::Varint.write(header, id)
      header.to_slice
    end

    # Opens a stream like `#open_stream`, passes it to the block, and closes it at the
    # end. If the block raises, the stream is reset, with *error_code*.
    def open_stream(kind : StreamKind = StreamKind::Bidirectional, *, timeout : Time::Span? = nil, error_code : UInt32 = 0_u32, & : Stream -> T) : T forall T
      stream = open_stream(kind, timeout: timeout)
      begin
        yield stream
      rescue ex
        stream.reset(error_code)
        raise ex
      ensure
        stream.close
      end
    end

    # Waits until the peer opens a stream of this *kind*, and returns it. Returns nil
    # when the session is over.
    #
    # Those that arrive at about the same time can come in any order.
    #
    # Streams that are not accepted count as open, even if the peer has closed or reset
    # them, so it has to wait when there are too many.
    #
    # Raises `IO::TimeoutError` if nothing happens within *timeout*.
    #
    # ```
    # WebTransport.connect("https://localhost:4433/") do |session|
    #   session.open_stream(:unidirectional) { |stream| stream << "one way" }
    #   stream = session.accept_stream(:unidirectional, timeout: 5.seconds)
    #   stream.try(&.gets_to_end) # => "one way"
    #   stream.try(&.close)
    # end
    # ```
    #
    # To handle all streams, use `#each_stream` or `#handle_streams` instead of a loop: a
    # variable that is assigned in a loop is the same one every time, so if a fiber
    # started there uses it, it may get the stream of a later round.
    #
    # If *hold* is true, the stream continues to count against the peer's stream
    # limit even if it was already reset, until the caller closes or releases it.
    def accept_stream(kind : StreamKind = StreamKind::Bidirectional, *, timeout : Time::Span? = nil, hold : Bool = false) : Stream?
      queue = incoming(kind)
      stream = if timeout
                 select
                 when accepted = queue.receive?
                   accepted
                 when timeout(timeout)
                   raise IO::TimeoutError.new("The peer opened no stream")
                 end
               else
                 queue.receive?
               end
      # The others were closed.
      return if stream.nil? || closed?
      stream.release unless hold
      stream
    end

    # Calls the block with every stream of this *kind* that the peer opens, until the
    # session is over. The next one has to wait until the block returns.
    #
    # If *hold* is true, each stream continues to count against the peer's stream
    # limit until the caller closes or releases it.
    #
    # ```
    # server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
    #   request.accept.each_stream(:unidirectional) do |stream|
    #     puts stream.gets_to_end
    #     stream.close
    #   end
    # end
    # ```
    def each_stream(kind : StreamKind = StreamKind::Bidirectional, *, hold : Bool = false, & : Stream ->) : Nil
      while stream = accept_stream(kind, hold: hold)
        yield stream
      end
    end

    # Calls the block with every stream of this *kind* that the peer opens, each in a
    # fiber of its own, and closes the stream afterwards. Returns when the session is over
    # and all blocks have returned.
    #
    # If the block raises, the stream is reset, and the peer asked to stop, with
    # *error_code*. That is all that happens after an `IO::Error`, because peers can give
    # up streams at any time; other errors are logged.
    #
    # ```
    # server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
    #   request.accept.handle_streams do |stream|
    #     IO.copy(stream, stream)
    #   end
    # end
    # ```
    def handle_streams(kind : StreamKind = StreamKind::Bidirectional, *, error_code : UInt32 = 0_u32, &block : Stream ->) : Nil
      WaitGroup.wait do |group|
        each_stream(kind, hold: true) do |stream|
          group.spawn(name: "WebTransport stream") { handle(stream, error_code, block) }
        end
      end
    end

    private def handle(stream, error_code, block) : Nil
      block.call(stream)
    rescue error
      begin
        report(stream, error)
      ensure
        # Even if that fails: the end must not look like a good one.
        stream.reset(error_code) if stream.writable?
        stream.stop_sending(error_code) if stream.readable?
      end
    ensure
      stream.close
    end

    private def report(stream, error) : Nil
      if error.is_a?(IO::Error)
        Log.debug(exception: error) { "Giving up #{stream.inspect}" }
      else
        Log.error(exception: error) { "Unhandled exception in the handler of #{stream.inspect}" }
      end
    end

    private def incoming(kind) : Channel(Stream)
      kind.bidirectional? ? @incoming[:bidirectional] : @incoming[:unidirectional]
    end

    # Takes a stream that the peer has opened for this session. Returns false if the
    # session is over.
    #
    # :nodoc:
    def deliver(quic : QUIC::Stream, rx_header_size : Int64 = 0_i64) : Bool
      stream = Stream.new(self, quic, rx_header_size: rx_header_size)
      return false unless register(stream)
      @flow_control.try(&.stream_received(quic.kind))
      @streams_received.add(1)
      incoming(quic.kind).send(stream)
      true
    rescue Channel::ClosedError
      # Ended together with all others.
      true
    end

    # Returns false if the session is over.
    private def register(stream) : Bool
      @mutex.synchronize do
        next false if @close_info
        forget_finished if @streams.size >= @cleanup_size
        @streams[stream.id] = stream
        true
      end
    end

    # Looking at all of them is worth it only after their number has doubled.
    private def forget_finished : Nil
      @streams.reject! { |_, stream| stream.finished? }
      @cleanup_size = Math.max(@streams.size * 2, MIN_CLEANUP)
    end

    # Datagrams

    # The size of the largest datagram that can be sent. It changes with the path. Nil if
    # the session is over.
    def max_datagram_size : Int32?
      @tunnel.max_datagram_size unless closed?
    end

    # Queues a datagram, which may arrive or not, and in any order. Waits while many
    # others were not sent yet, see `Config#http3`.
    #
    # Raises `DatagramError` if *data* is larger than `#max_datagram_size`,
    # `SessionClosed` if the session is over, and `IO::TimeoutError` if it has to wait for
    # longer than *timeout*.
    def send_datagram(data : Bytes, *, timeout : Time::Span? = nil) : Nil
      send(data) do
        @tunnel.send_datagram(data, timeout: timeout)
        true
      end
    end

    # Same as `#send_datagram`, but returns false instead of waiting.
    def send_datagram?(data : Bytes) : Bool
      send(data) { @tunnel.send_datagram?(data) }
    end

    private def send(data, & : -> Bool) : Bool
      check_open
      sent = begin
        yield
      rescue error : QUIC::DatagramError
        raise DatagramError.new(error.message, cause: error)
      rescue error : QUIC::ConnectionError
        raise SessionClosed.new(wait_closed)
      rescue error : IO::Error
        # The tunnel was closed meanwhile.
        check_open
        raise error
      end
      @datagrams_sent.add(1) if sent
      sent
    end

    # Waits for a datagram. Returns nil when the session is over, after those that arrived
    # before.
    #
    # If the application is too slow, the oldest are dropped, see
    # `Config#datagram_queue` and `Config#datagram_max_age`.
    #
    # Raises `IO::TimeoutError` if nothing arrives within *timeout*.
    def receive_datagram(timeout : Time::Span? = nil) : Bytes?
      @datagrams.shift(timeout)
    end

    # Keys

    # Derives *size* bytes of secret keying material from the TLS handshake (RFC 8446
    # section 7.5). Both sides get the same for the same arguments, and other sessions
    # something else. To use it as a key, for example.
    #
    # *label* tells what it is for, and has 1 to 255 bytes; *context* has no more than 255.
    # Otherwise this raises `ArgumentError`. Raises `SessionClosed` if the session is over.
    def export_keying_material(label : String, context : Bytes = Bytes.empty, *, size : Int32) : Bytes
      raise ArgumentError.new("Label of #{label.bytesize} bytes") unless 1 <= label.bytesize <= 255
      raise ArgumentError.new("Context of #{context.size} bytes") if context.size > 255
      check_open
      full = IO::Memory.new
      full.write_bytes(id, IO::ByteFormat::BigEndian)
      {label.to_slice, context}.each do |part|
        full.write_byte(part.size.to_u8)
        full.write(part)
      end
      @connection.session.export_keying_material("EXPORTER-WebTransport", full.to_slice, size: size)
    rescue QUIC::ConnectionError
      raise SessionClosed.new(wait_closed)
    end

    # The end

    # Whether the session is over.
    def closed? : Bool
      @over.closed?
    end

    # Why the session is over. Nil if it is not.
    def close_info : CloseInfo?
      @mutex.synchronize { @close_info }
    end

    # Waits until the session is over, and returns why. Raises `IO::TimeoutError` if it is
    # not within *timeout*.
    def wait_closed(timeout : Time::Span? = nil) : CloseInfo
      WebTransport.wait(@over, timeout) || raise IO::TimeoutError.new("The session is not closed")
      close_info || raise "BUG: no close info"
    end

    # Tells the peer that this side wants to end the session soon (`#draining?`). Both
    # sides can go on using it. Does nothing if the session is over.
    #
    # A server also tells this to all clients in `Server#close`.
    def drain : Nil
      write_capsule(HTTP3::Capsule.new(DRAIN_SESSION, Bytes.empty)) unless closed?
    rescue IO::Error
      # Then there is no need any more.
    end

    # Whether the peer wants to end the session soon, or the server is shutting down.
    # The application should finish what it is doing, and close the session.
    def draining? : Bool
      @draining.closed?
    end

    # Waits until the session is `#draining?`, or over. Returns false if it does not
    # happen within *timeout*.
    def wait_draining(timeout : Time::Span? = nil) : Bool
      WebTransport.wait(@draining, timeout)
    end

    # :nodoc:
    def begin_draining : Nil
      @draining.close
    end

    # Ends the session, and all of its streams. The peer gets *code* and *reason*, which
    # is cut off after 1024 bytes. Does nothing if the session is over; the first reason
    # counts.
    #
    # Returns when the peer has confirmed this, or after `Config#close_timeout`.
    def close(code : UInt32 = 0_u32, reason : String = "") : Nil
      deadline = Time.instant + @config.close_timeout
      info = CloseInfo.new(code, reason, local: true)
      finish(info) do |begun|
        next cancel(HTTP3::ErrorCode::RequestCancelled) unless begun
        # Whoever writes to the tunnel, or waits for that, gives up at the deadline.
        spawn(name: "WebTransport close") do
          @tunnel.reset(ErrorCode::SESSION_GONE) unless WebTransport.wait(@done, @config.close_timeout)
        end
        @tunnel_mutex.synchronize do
          remaining = deadline - Time.instant
          if remaining <= Time::Span::ZERO
            @tunnel.reset(ErrorCode::SESSION_GONE)
          else
            @tunnel.write_timeout = remaining
            HTTP3::Capsule.new(CLOSE_SESSION, info.to_slice).to_io(@tunnel)
            @tunnel.close_write
          end
        end
      rescue IO::Error
        # It does not read, or is gone.
        @tunnel.reset(ErrorCode::SESSION_GONE)
      end
      wait_done(deadline)
    end

    # Ends the session because of *error*. The peer gets *code* of HTTP/3.
    #
    # :nodoc:
    def fail(error : Exception, code : HTTP3::ErrorCode | UInt64) : Nil
      finish(CloseInfo.new(local: true, error: error)) do
        @tunnel.reset(code)
        @tunnel.stop_sending(code)
      end
      wait_done
    end

    # Ends a session that has not begun.
    private def cancel(code) : Nil
      @tunnel.reset(code)
      @tunnel.stop_sending(code)
      conclude
    end

    # Ends a session that never began.
    #
    # :nodoc:
    def discard(error : Exception, code : HTTP3::ErrorCode | UInt64) : Nil
      finish(CloseInfo.new(local: true, error: error)) do
        @tunnel.reset(code)
        @tunnel.stop_sending(code)
      end
      conclude
    end

    # Waits until the peer has ended its side too.
    private def wait_done(deadline : Time::Instant = Time.instant + @config.close_timeout) : Nil
      remaining = deadline - Time.instant
      return if remaining.positive? && WebTransport.wait(@done, remaining)
      @tunnel.reset(ErrorCode::SESSION_GONE)
      @tunnel.stop_sending(ErrorCode::SESSION_GONE)
      @done.receive?
    end

    # Makes the application see that the session is over, and runs the block, which
    # tells the peer. It gets whether the session had begun. Only the first call has an
    # effect.
    private def finish(info : CloseInfo, & : Bool ->) : Nil
      begun = false
      streams = @mutex.synchronize do
        return if @close_info
        @close_info = info
        begun = @begun
        @streams.values.tap { @streams.clear }
      end
      @over.close
      @tunnel.close_datagrams
      @incoming.each_value(&.close)
      @datagrams.close
      @draining.close
      @flow_control.try(&.close)
      yield begun
    ensure
      streams.try(&.each(&.abandon(ErrorCode::SESSION_GONE)))
    end

    private def receive_capsules : Nil
      reader = HTTP3::Capsule::Reader.new(@tunnel, types: known_capsules)
      reader.each do |capsule|
        case capsule.type
        when HTTP3::Capsule::DATAGRAM then @datagrams.push(capsule.value) unless closed?
        when CLOSE_SESSION            then return receive_close(capsule.value)
        when DRAIN_SESSION
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "WT_DRAIN_SESSION with a value") unless capsule.value.empty?
          @draining.close
        when .in?(PROHIBITED)
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "Capsule 0x#{capsule.type.to_s(16)} is of HTTP/2")
        else
          @flow_control.try(&.receive(capsule))
          @connection.session.resume_streams if capsule.type == FlowControl::MAX_DATA
        end
      end
      # This means the same as the code 0.
      finish(CloseInfo.new) { }
    rescue error : HTTP3::StreamError
      Log.debug(exception: error) { "The peer violated the protocol" }
      finish(CloseInfo.new(local: true, error: error)) { }
      code = error.code == ErrorCode::FLOW_CONTROL_ERROR ? error.code : HTTP3::ErrorCode::MessageError
      @tunnel.reset(code)
      @tunnel.stop_sending(code)
    rescue error : IO::Error
      finish(CloseInfo.new(error: error)) { }
    ensure
      conclude
    end

    private def known_capsules : Array(UInt64)
      known = CAPSULES.to_a
      known.concat(PROHIBITED) if @draft.reliable?
      known.concat(FlowControl::CAPSULES) if @flow_control
      known
    end

    # Tells the peer about limits, until there is nothing new.
    private def send_limits : Nil
      while flow_control = @flow_control
        # So that slow readers do not cause a packet for every few bytes.
        sleep 2.milliseconds if flow_control.small_step?
        break unless capsule = flow_control.next_capsule
        write_capsule(capsule)
      end
    rescue error : HTTP3::StreamError
      # The peer has not kept to them.
      fail(error, error.code)
    rescue error : IO::TimeoutError
      # Without that the session would get stuck.
      fail(error, ErrorCode::SESSION_GONE)
    rescue IO::Error
      # The session is over.
    end

    private def receive_close(value) : Nil
      info = CloseInfo.parse(value)
      finish(info) { }
      @tunnel.read_timeout = @config.close_timeout
      return unless @tunnel.read_byte
      raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "Data after WT_CLOSE_SESSION")
    end

    private def conclude : Nil
      @tunnel.close
      @on_done.call(self)
    ensure
      @done.close
    end

    private def write_capsule(capsule) : Nil
      @tunnel_mutex.synchronize { capsule.to_io(@tunnel) }
    end

    # Keeps capsules apart from each other.
    @tunnel_mutex = Sync::Mutex.new

    private def check_open : Nil
      close_info.try { |info| raise SessionClosed.new(info) }
    end

    # What happened so far.
    def stats : Stats
      Stats.new(
        streams_opened: @streams_opened.get,
        streams_received: @streams_received.get,
        datagrams_sent: @datagrams_sent.get,
        datagrams_received: @datagrams.received,
        datagrams_dropped: @datagrams.dropped,
        datagrams_expired: @datagrams.expired,
        connection_datagrams_dropped: @connection.dropped_datagrams,
        connection: @connection.session.stats)
    end

    def inspect(io : IO) : Nil
      io << "#<WebTransport::Session " << id << ' ' << remote_address << '>'
    end
  end
end
