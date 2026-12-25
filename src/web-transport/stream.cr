module WebTransport
  # A stream of a `Session`: an ordered, reliable sequence of bytes in one or both
  # directions. From `Session#open_stream` and `Session#accept_stream`.
  #
  # ```
  # session = WebTransport.connect("https://localhost:4433/")
  # stream = session.open_stream
  # stream << "Hello"
  # stream.close_write
  # stream.gets_to_end # => "Hello"
  # stream.close
  # session.close
  # ```
  #
  # Written data is sent as soon as possible, without `#flush`. Both directions are
  # independent, so one fiber can read while another writes.
  #
  # **Every stream has to be closed**, or else read to its end and, if it can be
  # written, ended with `#close_write` or `#reset`. Until then it counts against the
  # number of streams that the peer may open.
  #
  # Reading raises `StreamReset` if the peer gave up, and writing raises `StopSending`
  # if it does not want to know any more. Both raise `SessionClosed` when the session is
  # over; data that was not read before is lost then. And both raise
  # `IO::TimeoutError` after `#read_timeout` or `#write_timeout`.
  class Stream < IO
    getter session : Session
    @quic : QUIC::Stream

    # :nodoc:
    def initialize(@session, @quic)
    end

    # The ID, which is unique in the connection, and the same for both sides.
    def id : Int64
      @quic.id
    end

    delegate local?, bidirectional?, kind, readable?, writable?, closed?, read_timeout, write_timeout, priority, to: @quic

    # How long to wait for data. Nil, the default, means forever.
    def read_timeout=(timeout : Time::Span?) : Time::Span?
      @quic.read_timeout = timeout
    end

    # How long to wait until some of the data to write fits into the buffer. Nil, the
    # default, means forever.
    def write_timeout=(timeout : Time::Span?) : Time::Span?
      @quic.write_timeout = timeout
    end

    # Changes how this stream shares the connection with others, including those of
    # other sessions. Takes effect with the next packet.
    def priority=(priority : Priority) : Priority
      @quic.priority = priority
    end

    # Waits for data, and reads as much as there is and fits into *slice*. Returns 0 at
    # the end of the stream.
    def read(slice : Bytes) : Int32
      translate(read_timeout) { @quic.read(slice) }
    end

    # Waits for data, and returns some of it without removing it from the stream. Empty
    # at the end of the stream.
    def peek : Bytes
      translate(read_timeout) { @quic.peek }
    end

    # Copies *slice*, to be sent as soon as possible. Waits while
    # `QUIC::Config#send_buffer_size` bytes could not be sent yet.
    def write(slice : Bytes) : Nil
      translate(write_timeout) { @quic.write(slice) }
    end

    # Does nothing: written data is sent without it.
    def flush : Nil
    end

    # Ends this side of the stream after the data written so far. The other side can
    # still be read. Does nothing if this side has ended already.
    def close_write : Nil
      @quic.close_write
    end

    # Gives up sending, and forgets data that was not sent yet. The application of the
    # peer gets *code*. Does not affect the other direction, and nothing at all if the
    # peer has received everything, or asked to stop.
    #
    # If the peer has not received the beginning of the stream yet, it may never learn
    # that there was one.
    def reset(code : UInt32 = 0_u32) : Nil
      @quic.reset(ErrorCode.to_http3(code))
    end

    # Asks the peer to stop sending, and forgets data that was not read yet. The
    # application of the peer gets *code*. Does not affect the other direction, and
    # nothing at all if everything was received already.
    def stop_sending(code : UInt32 = 0_u32) : Nil
      @quic.stop_sending(ErrorCode.to_http3(code))
    end

    # Closes the stream in both directions. Data written before is still delivered,
    # unless the session ends. If the peer has not sent everything yet, it is asked to
    # stop, with the code 0; to use another, call `#stop_sending` before.
    #
    # Never blocks nor raises, and does nothing the second time.
    def close : Nil
      @quic.stop_sending(ErrorCode.to_http3(0_u32)) if @quic.readable? && !@quic.closed?
      @quic.close
    end

    # Waits until the stream is over in both directions: until the peer has received
    # everything that was written, including the end, and this side everything of the peer.
    # After `#close`, it returns when the peer has what was written, although maybe not its
    # application.
    #
    # This also tells when there is no point in going on. Raises `StreamReset` if the peer
    # gives up sending, `StopSending` if it does not want to receive any more,
    # `SessionClosed` if the session ends before, and `IO::TimeoutError` if nothing of
    # this happens within *timeout*.
    def wait_closed(timeout : Time::Span? = nil) : Nil
      translate(timeout) { @quic.wait_closed(timeout, cancel: @session.over) }
    end

    def inspect(io : IO) : Nil
      io << "#<WebTransport::Stream " << id << '>'
    end

    # Ends it without the application's consent.
    #
    # :nodoc:
    def abandon(code : UInt64) : Nil
      Stream.refuse(@quic, code)
    end

    # :nodoc:
    def self.refuse(stream : QUIC::Stream, code : UInt64) : Nil
      stream.reset(code) if stream.writable?
      stream.stop_sending(code) if stream.readable?
      stream.close
    end

    # Lets the peer open another stream when this one is over.
    #
    # :nodoc:
    def release : Nil
      @quic.release
    end

    # Whether there is nothing left that the end of the session could change.
    #
    # :nodoc:
    def finished? : Bool
      @quic.finished?
    end

    # *timeout* is how long the block may wait, if it is limited.
    private def translate(timeout, &)
      deadline = Time.instant + timeout if timeout
      yield
    rescue error : QUIC::StreamReset
      check_session(error.code, deadline)
      raise StreamReset.new(error.code)
    rescue error : QUIC::StopSending
      check_session(error.code, deadline)
      raise StopSending.new(error.code)
    rescue error : QUIC::ConnectionError
      # The session knows whether the peer had closed it before.
      raise SessionClosed.new(@session.wait_closed)
    rescue error : IO::TimeoutError
      raise error
    rescue error : IO::Error
      @session.close_info.try { |info| raise SessionClosed.new(info) }
      raise error
    end

    # The peer ends all streams when it closes the session. That can arrive before the
    # reason does, for which this waits a little, but not beyond *deadline*.
    private def check_session(code, deadline) : Nil
      return unless code == ErrorCode::SESSION_GONE
      timeout = @session.config.close_timeout
      timeout = Math.min(timeout, Math.max(deadline - Time.instant, Time::Span::ZERO)) if deadline
      raise SessionClosed.new(@session.wait_closed(timeout))
    rescue IO::TimeoutError
    end
  end
end
