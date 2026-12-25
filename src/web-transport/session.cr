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
    private MIN_CLEANUP   = 32

    # What the server has selected of the application protocols that the client
    # offers. Nil if it did not.
    getter protocol : String?

    # :nodoc:
    getter config : Config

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
    def initialize(@connection : HTTP3::Connection, @tunnel : HTTP3::Tunnel, @config, *, @begun : Bool, &@on_done : Session ->)
      quic = @config.http3.quic
      @incoming = {
        bidirectional:  Channel(Stream).new(Math.max(quic.max_streams_bidi, 1)),
        unidirectional: Channel(Stream).new(Math.max(quic.max_streams_uni, 1)),
      }
      @datagrams = DatagramQueue.new(@config.datagram_queue, @config.datagram_max_age)
      # Only capsules are written to it, which are few, small and urgent.
      @tunnel.write_timeout = @config.close_timeout
      @tunnel.priority = HTTP3::Priority.new(0, incremental: true)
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
      check_open
      quic = begin
        @connection.session.open_stream(kind, timeout: timeout, cancel: @over)
      rescue QUIC::ConnectionError | QUIC::Cancelled
        raise SessionClosed.new(wait_closed)
      end
      stream = Stream.new(self, quic)
      unless register(stream)
        stream.close
        raise SessionClosed.new(wait_closed)
      end
      @streams_opened.add(1)
      header = IO::Memory.new(16)
      HTTP3::Varint.write(header, kind.bidirectional? ? Extension::FRAME_TYPE : Extension::STREAM_TYPE)
      HTTP3::Varint.write(header, id)
      stream.write(header.to_slice)
      stream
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
    def accept_stream(kind : StreamKind = StreamKind::Bidirectional, *, timeout : Time::Span? = nil) : Stream?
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
      stream.release
      stream
    end

    # Calls the block with every stream of this *kind* that the peer opens, until the
    # session is over. The next one has to wait until the block returns.
    #
    # ```
    # server = WebTransport::Server.new(OpenSSL::SSL::Context::Server.new) do |request|
    #   request.accept.each_stream(:unidirectional) do |stream|
    #     puts stream.gets_to_end
    #     stream.close
    #   end
    # end
    # ```
    def each_stream(kind : StreamKind = StreamKind::Bidirectional, & : Stream ->) : Nil
      while stream = accept_stream(kind)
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
        each_stream(kind) do |stream|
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
    def deliver(quic : QUIC::Stream) : Bool
      stream = Stream.new(self, quic)
      return false unless register(stream)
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
      wait(@over, timeout) || raise IO::TimeoutError.new("The session is not closed")
      close_info || raise "BUG: no close info"
    end

    # Tells the peer that this side wants to end the session soon (`#draining?`). Both
    # sides can go on using it. Does nothing if the session is over.
    #
    # A server also tells this to all clients in `Server#close`.
    def drain : Nil
      write_capsule(DRAIN_SESSION, Bytes.empty) unless closed?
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
      wait(@draining, timeout)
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
      info = CloseInfo.new(code, reason, local: true)
      finish(info) do |begun|
        next cancel(HTTP3::ErrorCode::RequestCancelled) unless begun
        write_capsule(CLOSE_SESSION, info.to_slice)
        @tunnel.close_write
      rescue IO::Error
        # It does not read, or is gone.
        @tunnel.reset(ErrorCode::SESSION_GONE)
      end
      wait_done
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
    private def wait_done : Nil
      return if wait(@done, @config.close_timeout)
      @tunnel.reset(ErrorCode::SESSION_GONE)
      @tunnel.stop_sending(ErrorCode::SESSION_GONE)
      @done.receive?
    end

    # Waits until *event*, which is a channel that is closed.
    private def wait(event : Channel(Nil), timeout : Time::Span?) : Bool
      unless timeout
        event.receive?
        return true
      end
      select
      when event.receive?
        true
      when timeout(timeout)
        false
      end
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
      yield begun
    ensure
      if streams
        @incoming.each_value(&.close)
        @datagrams.close
        @draining.close
        streams.each(&.abandon(ErrorCode::SESSION_GONE))
      end
    end

    private def receive_capsules : Nil
      reader = HTTP3::Capsule::Reader.new(@tunnel, types: CAPSULES)
      reader.each do |capsule|
        case capsule.type
        when HTTP3::Capsule::DATAGRAM then @datagrams.push(capsule.value) unless closed?
        when CLOSE_SESSION            then return receive_close(capsule.value)
        when DRAIN_SESSION
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "WT_DRAIN_SESSION with a value") unless capsule.value.empty?
          @draining.close
        end
      end
      # This means the same as the code 0.
      finish(CloseInfo.new) { }
    rescue error : HTTP3::StreamError
      Log.debug(exception: error) { "The peer violated the protocol" }
      finish(CloseInfo.new(local: true, error: error)) { }
      @tunnel.reset(HTTP3::ErrorCode::MessageError)
      @tunnel.stop_sending(HTTP3::ErrorCode::MessageError)
    rescue error : IO::Error
      finish(CloseInfo.new(error: error)) { }
    ensure
      conclude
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

    private def write_capsule(type, value) : Nil
      @tunnel_mutex.synchronize { HTTP3::Capsule.new(type, value).to_io(@tunnel) }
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
