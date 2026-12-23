require "http3"
require "./receive_stream"
require "./send_stream"

module WebTransport
  # W3C `WebTransportBidirectionalStream` (https://www.w3.org/TR/webtransport/#bidirectional-stream).
  #
  # Exposes both the W3C `.readable` (`ReceiveStream`) and `.writable` (`SendStream`) halves
  # AND directly implements Crystal's `IO` (`read`, `write`, `close`, `finish`, `send`, `receive`).
  class BidirectionalStream < IO
    getter id : UInt64
    getter readable : ReceiveStream
    getter writable : SendStream

    def initialize(
      underlying : IO,
      id : UInt64 = 0_u64,
      send_order : Int64? = nil,
      max_message_size : Int32 = ReceiveStream::DEFAULT_MAX_MESSAGE_SIZE,
    )
      resolved_id = underlying.is_a?(QUIC::Stream) ? underlying.id : id
      @id = resolved_id
      @readable = ReceiveStream.new(underlying, resolved_id, max_message_size: max_message_size)
      @writable = SendStream.new(underlying, resolved_id, send_order: send_order)
    end

    def max_message_size : Int32
      @readable.max_message_size
    end

    def max_message_size=(value : Int32)
      @readable.max_message_size = value
    end

    def send_order : Int64?
      @writable.send_order
    end

    def send_order=(value : Int64?)
      @writable.send_order = value
    end

    def read(slice : Bytes) : Int32
      @readable.read(slice)
    end

    def write(slice : Bytes) : Nil
      @writable.write(slice)
    end

    def finish : Nil
      @writable.finish
    end

    def abort(error_code : UInt32 = 0_u32) : Nil
      @writable.abort(error_code)
      @readable.close
    end

    def reset(error_code : UInt32 = 0_u32) : Nil
      abort(error_code)
    end

    def close : Nil
      @writable.close
      @readable.close
    end

    def closed? : Bool
      @writable.closed? && @readable.closed?
    end

    def finished_reading? : Bool
      @readable.finished_reading?
    end

    def finished_writing? : Bool
      @writable.finished_writing?
    end

    def send(message : String | Bytes) : Nil
      @writable.send(message)
    end

    def receive(max_size : Int32 = @readable.max_message_size) : Bytes?
      @readable.receive(max_size: max_size)
    end
  end
end
