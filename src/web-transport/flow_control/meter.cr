module WebTransport
  class FlowControl
    # Counts what goes through a stream of a session, without its header.
    class Meter
      include QUIC::Stream::Meter

      @arrived : Int64
      @taken : Int64

      # *header_size* is that of the header which this side sends, 0 if the peer has opened
      # the stream. *rx_header_size* is that of the header which the peer sent on a stream it
      # opened, 0 if this side opened the stream.
      def initialize(@flow_control : FlowControl, @kind : StreamKind, @header_size : Int64, @rx_header_size : Int64 = 0_i64)
        @arrived = @rx_header_size
        @taken = @rx_header_size
      end

      def received(arrived : Int64, taken : Int64) : Nil
        new_arrived = Math.max(arrived, @rx_header_size)
        new_taken = Math.max(taken, @rx_header_size)
        @flow_control.data_received(new_arrived - @arrived, new_taken - @taken)
        @arrived = new_arrived
        @taken = new_taken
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
