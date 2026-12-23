module WebTransport
  # Idiomatic Crystal reader for W3C `incomingBidirectionalStreams` and
  # `incomingUnidirectionalStreams`.
  #
  # Supports both pull-based consumption (`#receive`, `#each`, and `Enumerable` methods)
  # and push-based asynchronous callbacks (`#on_stream`).
  #
  # ```
  # # Push-based handling
  # session.incoming_bidirectional_streams.on_stream do |stream|
  #   if msg = stream.receive
  #     stream.send(msg)
  #   end
  #   stream.finish
  # end
  #
  # # Or pull-based handling with timeout
  # if stream = session.incoming_unidirectional_streams.receive(timeout: 5.seconds)
  #   puts stream.gets_to_end
  # end
  # ```
  class IncomingStreamReader(T)
    include Enumerable(T)

    @channel : Channel(T)
    @on_stream : Proc(T, Nil)?

    # Creates a new `IncomingStreamReader` backed by a buffered `Channel(T)` of `capacity`.
    #
    # ```
    # reader = WebTransport::IncomingStreamReader(WebTransport::BidirectionalStream).new(capacity: 128)
    # ```
    def initialize(capacity : Int32 = 64)
      @channel = Channel(T).new(capacity)
    end

    # Pulls the next incoming stream, optionally bounded by `timeout`.
    #
    # Returns `nil` when the session closes or `timeout` elapses before a stream arrives.
    #
    # ```
    # if stream = session.incoming_bidirectional_streams.receive(timeout: 5.seconds)
    #   puts "Accepted stream #{stream.id}"
    # end
    # ```
    def receive(timeout : Time::Span? = nil) : T?
      if timeout
        select
        when stream = @channel.receive?
          stream
        when timeout(timeout)
          nil
        end
      else
        @channel.receive?
      end
    end

    # Yields each incoming stream until the session closes.
    #
    # ```
    # session.incoming_unidirectional_streams.each do |stream|
    #   puts "Stream #{stream.id}: #{stream.gets_to_end}"
    # end
    # ```
    def each(& : T ->) : Nil
      while stream = @channel.receive?
        yield stream
      end
    end

    # Attaches an asynchronous callback invoked in its own fiber for each incoming
    # stream (including any streams already buffered), returning `self`.
    #
    # ```
    # session.incoming_bidirectional_streams.on_stream do |stream|
    #   while msg = stream.receive
    #     stream.send(msg)
    #   end
    #   stream.finish
    # end
    # ```
    def on_stream(&block : T ->) : self
      @on_stream = block
      while stream = try_receive
        dispatch_stream(block, stream)
      end
      self
    end

    private def dispatch_stream(block : Proc(T, Nil), stream : T) : Nil
      spawn { block.call(stream) }
    end

    # :nodoc:
    protected def push(stream : T) : Nil
      if cb = @on_stream
        cb.call(stream)
      else
        begin
          @channel.send(stream)
        rescue Channel::ClosedError
        end
      end
    end

    # :nodoc:
    protected def close : Nil
      @channel.close
    end

    private def try_receive : T?
      select
      when s = @channel.receive?
        s
      else
        nil
      end
    end
  end
end
