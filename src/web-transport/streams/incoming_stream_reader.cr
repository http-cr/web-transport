module WebTransport
  # Idiomatic Crystal reader for W3C `incomingBidirectionalStreams` and `incomingUnidirectionalStreams`.
  #
  # Supports both pull-based iteration (`#receive`, `#each`) and push-based callbacks (`#on_stream`).
  class IncomingStreamReader(T)
    include Enumerable(T)

    @channel : Channel(T)
    @on_stream : Proc(T, Nil)?

    def initialize(capacity : Int32 = 64)
      @channel = Channel(T).new(capacity)
    end

    # Pull the next incoming stream, optionally bounded by `timeout`. Returns `nil` when closed or timed out.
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

    # Iterate over all incoming streams until the session closes.
    def each(& : T ->) : Nil
      while stream = @channel.receive?
        yield stream
      end
    end

    # Attach an asynchronous callback invoked in its own fiber for each incoming stream.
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
