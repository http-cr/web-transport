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
    # How much of the stream is not from the application, if this side has opened it.
    @header_size : Int32

    # *header* is what the stream has to begin with. `#begin` sends it.
    # *rx_header_size* is the size of the header the peer sent on a remote stream.
    #
    # :nodoc:
    def initialize(@session, @quic, @header : Bytes = Bytes.empty, *, rx_header_size : Int64 = 0_i64)
      @header_size = @header.size
      if flow_control = @session.flow_control
        @quic.meter = FlowControl::Meter.new(flow_control, @quic.kind, @header_size.to_i64, rx_header_size)
      end
    end

    # :nodoc:
    def begin : Nil
      translate(write_timeout) { @quic.write(@header) }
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
    # `QUIC::Config#send_buffer_size` bytes could not be sent yet, or the peer allows no more
    # data in the session.
    def write(slice : Bytes) : Nil
      flow_control = @session.flow_control
      return translate(write_timeout) { @quic.write(slice) } unless flow_control
      loop do
        slice += translate(write_timeout) { write_some(slice, flow_control) }
        break if slice.empty?
      end
    end

    # Writes some of *slice*, if it is not empty, and returns how much.
    private def write_some(slice, flow_control) : Int32
      deadline = nil
      loop do
        change = nil
        size = @quic.write_some(slice) do |room|
          taken, change = flow_control.take_data(room)
          taken
        end
        return size unless change
        deadline ||= write_timeout.try { |timeout| Time.instant + timeout }
        next if WebTransport.wait(change, deadline)
        raise IO::TimeoutError.new("Write timed out")
      end
    end

    # How many bytes `#write` has taken so far. If it raises, for example after
    # `#write_timeout`, this tells how much of the data was written nevertheless. After the
    # stream was reset, by either side, only what was sent counts.
    def bytes_written : Int64
      Math.max(@quic.bytes_written - @header_size, 0_i64)
    end

    # Does nothing: written data is sent without it.
    def flush : Nil
    end

    # Ends this side of the stream after the data written so far. The other side can
    # still be read. Does nothing if this side has ended already.
    def close_write : Nil
      @quic.close_write
      wake_writers
    end

    # Those who wait until more data is allowed do not notice otherwise.
    private def wake_writers : Nil
      @session.flow_control.try(&.wake_writers)
    end

    # Gives up sending, and forgets data that was not sent yet. The application of the
    # peer gets *code*. Does not affect the other direction, and nothing at all if the
    # peer has received everything, or asked to stop.
    #
    # Since draft 15, the first *reliable_size* bytes that were written still arrive, and the
    # peer always learns that there was a stream, unless it asks to stop. With older ones
    # there is no such promise. Raises `ArgumentError` if less was written.
    def reset(code : UInt32 = 0_u32, *, reliable_size : Int = 0) : Nil
      raise ArgumentError.new("Negative reliable_size") if reliable_size < 0
      @quic.reset(ErrorCode.to_http3(code), reliable_size: @header_size + reliable_size)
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
      wake_writers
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
      translate(timeout) { @quic.wait_closed(timeout) }
    end

    def inspect(io : IO) : Nil
      io << "#<WebTransport::Stream " << id << '>'
    end

    # Ends it without the application's consent.
    #
    # :nodoc:
    def abandon(code : UInt64) : Nil
      # `#begin` may not have written it yet.
      @quic.reset(code, reliable_size: Math.min(@quic.bytes_written, @header_size)) if @quic.writable?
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
