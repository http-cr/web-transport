module WebTransport
  class FlowControl
    # How much of something the peer allows, in total since the session began. Not
    # synchronized.
    private class Allowance
      # The capsules that raise the limit, and that tell that it is reached.
      getter limit_type : UInt64
      getter blocked_type : UInt64

      @used = 0_u64
      # Whether somebody waits for more.
      @wanted = false
      # The last limit that the peer was told to be too low.
      @reported : UInt64?
      @change : Channel(Nil)?

      # *max* is the highest possible limit.
      def initialize(@limit : UInt64, @limit_type, @blocked_type, @max : UInt64 = UInt64::MAX)
      end

      # Takes up to *size*, and returns how much that is.
      def take(size : Int32) : Int32
        taken = Math.min(size.to_u64, @limit - @used).to_i32
        @used += taken
        @wanted = true if taken == 0
        taken
      end

      def give_back(size : Int) : Nil
        @used -= size
        wake(keep_wanted: size == 0)
      end

      # Raises `HTTP3::StreamError` if *limit* is not higher than before.
      def increase(limit : UInt64) : Nil
        check(limit)
        raise FlowControl.error("The peer has changed a limit from #{@limit} to #{limit}") unless limit > @limit
        @limit = limit
        wake
      end

      # Raises `HTTP3::StreamError` if there cannot be such a *limit*.
      def check(limit : UInt64) : Nil
        raise FlowControl.error("The peer has sent the impossible limit #{limit}") if limit > @max
      end

      # A channel that is closed with the next change.
      def change : Channel(Nil)
        @change ||= Channel(Nil).new
      end

      # Makes everybody who waits try again.
      def wake(*, keep_wanted : Bool = false) : Nil
        @wanted = false unless keep_wanted
        @change.try(&.close)
        @change = nil
      end

      # Whether the peer does not know yet that the limit is too low.
      def unreported? : Bool
        @wanted && @reported != @limit
      end

      # The capsule that tells the peer, if there is need.
      def report : HTTP3::Capsule?
        return unless unreported?
        @reported = @limit
        FlowControl.capsule(blocked_type, @limit)
      end
    end
  end
end
