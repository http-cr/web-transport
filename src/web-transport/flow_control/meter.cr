module WebTransport
  class FlowControl
    # Counts what goes through a stream of a session, without its header.
    class Meter
      include QUIC::Stream::Meter

      @arrived : Int64?
      @taken = 0_i64

      # *header_size* is that of the header which this side sends, 0 if the peer has opened
      # the stream.
      def initialize(@flow_control : FlowControl, @kind : StreamKind, @header_size : Int64)
      end

      def received(arrived : Int64, taken : Int64) : Nil
        # What was read before is the header.
        before = @arrived || (@taken = taken)
        @flow_control.data_received(arrived - before, taken - @taken)
        @arrived = arrived
        @taken = taken
      end

      def discarded(from : Int64, to : Int64) : Nil
        @flow_control.give_back_data(body(from) - body(to))
      end

      private def body(size) : Int64
        Math.max(size - @header_size, 0_i64)
      end

      def released : Nil
        @flow_control.stream_released(@kind)
      end
    end
  end
end
