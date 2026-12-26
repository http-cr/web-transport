module WebTransport
  class FlowControl
    protected def self.capsule(type : UInt64, value : UInt64) : HTTP3::Capsule
      HTTP3::Capsule.new(type, IO::Memory.new(8).tap { |io| HTTP3::Varint.write(io, value) }.to_slice)
    end

    # How much of something this side allows: up to *size* more than what it is done with.
    # Not synchronized.
    private class Window
      # What the peer knows of, in total since the session began.
      getter granted : UInt64

      @arrived = 0_u64
      @taken = 0_u64

      # *min_step* is how much more is worth telling at least.
      def initialize(size : Int32, @type : UInt64, @min_step : UInt64 = 1_u64)
        @size = @granted = size.to_u64
      end

      # The peer has used *arrived* more, and this side is done with *taken* more.
      def count(arrived : Int, taken : Int) : Nil
        @arrived += arrived
        @taken += taken
      end

      # Whether the peer has not kept to the limit.
      def exceeded? : Bool
        @arrived > @granted
      end

      # Whether to tell the peer that it can have more. The less it has left, the smaller
      # the steps. If the peer has reached the current limit, grant any remaining room
      # immediately so it can never deadlock below *min_step*.
      def due? : Bool
        return false if exceeded?
        step = @taken + @size - @granted
        return step > 0 if @arrived == @granted
        step >= Math.max(Math.min(@granted - @arrived, @size // 2), @min_step)
      end

      # The capsule that does, if there is need.
      def grant : HTTP3::Capsule?
        return unless due?
        @granted = @taken + @size
        FlowControl.capsule(@type, @granted)
      end
    end
  end
end
