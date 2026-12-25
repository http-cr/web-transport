module WebTransport
  # :nodoc:
  #
  # Datagrams that the application did not receive yet.
  class DatagramQueue
    @entries : Channel({Time::Instant, Bytes})
    # Only one fiber may add something at a time.
    @mutex = Sync::Mutex.new
    @received = Atomic(UInt64).new(0)
    @dropped = Atomic(UInt64).new(0)
    @expired = Atomic(UInt64).new(0)

    def initialize(capacity : Int32, @max_age : Time::Span?)
      @entries = Channel({Time::Instant, Bytes}).new(capacity)
    end

    {% for name in %w(received dropped expired) %}
      def {{ name.id }} : UInt64
        @{{ name.id }}.get
      end
    {% end %}

    # Adds a datagram, and drops the oldest if there are too many.
    def push(data : Bytes, now : Time::Instant = Time.instant) : Nil
      @received.add(1)
      @mutex.synchronize do
        loop do
          select
          when @entries.send({now, data})
            return
          else
          end
          select
          when dropped = @entries.receive?
            @dropped.add(1) if dropped
          else
          end
        end
      end
    rescue Channel::ClosedError
      # Nobody is interested any more.
    end

    # Waits for a datagram. Returns nil after the last one if the queue is closed.
    # Raises `IO::TimeoutError` if none comes within *timeout*.
    def shift(timeout : Time::Span?) : Bytes?
      deadline = Time.instant + timeout if timeout
      while entry = receive(deadline)
        arrived, data = entry
        max_age = @max_age
        return data unless max_age && Time.instant - arrived > max_age
        @expired.add(1)
      end
    end

    private def receive(deadline)
      return @entries.receive? unless deadline
      select
      when entry = @entries.receive?
        entry
      when timeout(Math.max(deadline - Time.instant, Time::Span::ZERO))
        raise IO::TimeoutError.new("No datagram arrived")
      end
    end

    def close : Nil
      @entries.close
    end
  end
end
