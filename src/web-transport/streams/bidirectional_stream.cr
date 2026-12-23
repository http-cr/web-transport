require "http3"
require "./receive_stream"
require "./send_stream"

module WebTransport
  # W3C `WebTransportBidirectionalStream` ([spec](https://www.w3.org/TR/webtransport/#bidirectional-stream)).
  #
  # Exposes both the W3C `#readable` (`ReceiveStream`) and `#writable` (`SendStream`) halves
  # and directly implements Crystal's `IO` (`#read`, `#write`, `#close`, `#finish`,
  # `#send`, `#receive`).
  #
  # ```
  # session.create_bidirectional_stream do |stream|
  #   stream.send("request")
  #   if response = stream.receive
  #     puts String.new(response)
  #   end
  # end
  # ```
  class BidirectionalStream < IO
    # QUIC stream ID of this bidirectional stream.
    getter id : UInt64

    # Readable half of the bidirectional stream (`ReceiveStream`).
    getter readable : ReceiveStream

    # Writable half of the bidirectional stream (`SendStream`).
    getter writable : SendStream

    # Creates a new `BidirectionalStream` wrapping `underlying` (a `QUIC::Stream` or any `IO`)
    # with optional stream `id`, `send_order`, and `max_message_size`.
    #
    # ```
    # io = IO::Memory.new
    # stream = WebTransport::BidirectionalStream.new(io, send_order: 5_i64)
    # ```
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

    # Returns the maximum message size (in bytes) permitted by `#receive`.
    #
    # ```
    # stream.max_message_size # => 16777216
    # ```
    def max_message_size : Int32
      @readable.max_message_size
    end

    # Sets the maximum message size (in bytes) permitted by `#receive`.
    #
    # ```
    # stream.max_message_size = 1024 * 1024
    # ```
    def max_message_size=(value : Int32)
      @readable.max_message_size = value
    end

    # Returns the current send-order priority hint for the writable half.
    #
    # ```
    # stream.send_order
    # ```
    def send_order : Int64?
      @writable.send_order
    end

    # Updates the send-order priority hint for the writable half.
    #
    # ```
    # stream.send_order = 100_i64
    # ```
    def send_order=(value : Int64?)
      @writable.send_order = value
    end

    # Reads up to `slice.size` bytes from `#readable`, returning the number of bytes read
    # (`0` on EOF).
    #
    # ```
    # buf = Bytes.new(1024)
    # n = stream.read(buf)
    # ```
    def read(slice : Bytes) : Int32
      @readable.read(slice)
    end

    # Writes raw bytes from `slice` to `#writable`.
    #
    # ```
    # stream.write("hello".to_slice)
    # ```
    def write(slice : Bytes) : Nil
      @writable.write(slice)
    end

    # Half-closes the write side (`#writable.finish`), sending a QUIC `FIN` while
    # keeping `#readable` open for incoming data from the peer.
    #
    # ```
    # stream.send("request")
    # stream.finish
    # reply = stream.receive
    # ```
    def finish : Nil
      @writable.finish
    end

    # Aborts the stream with a 32-bit WebTransport application `error_code`, resetting
    # `#writable` and closing `#readable`.
    #
    # ```
    # stream.abort(error_code: 42_u32)
    # ```
    def abort(error_code : UInt32 = 0_u32) : Nil
      @writable.abort(error_code)
      @readable.close
    end

    # Alias for `#abort`. Resets the stream with `error_code`.
    #
    # ```
    # stream.reset(error_code: 1_u32)
    # ```
    def reset(error_code : UInt32 = 0_u32) : Nil
      abort(error_code)
    end

    # Closes both `#writable` (sending QUIC `FIN`) and `#readable`.
    #
    # ```
    # stream.close
    # ```
    def close : Nil
      @writable.close
      @readable.close
    end

    # Returns `true` when both `#writable` and `#readable` have been closed.
    #
    # ```
    # stream.close
    # stream.closed? # => true
    # ```
    def closed? : Bool
      @writable.closed? && @readable.closed?
    end

    # Returns `true` if the peer has finished writing to `#readable` (QUIC `FIN` received)
    # or `#readable` is closed.
    #
    # ```
    # puts "Peer done sending" if stream.finished_reading?
    # ```
    def finished_reading? : Bool
      @readable.finished_reading?
    end

    # Returns `true` if `#finish`, `#close`, or `#abort` has been called on `#writable`.
    #
    # ```
    # stream.finish
    # stream.finished_writing? # => true
    # ```
    def finished_writing? : Bool
      @writable.finished_writing?
    end

    # Sends a QUIC VarInt length-prefixed `message` (`String` or `Bytes`) over `#writable`.
    #
    # ```
    # stream.send("hello")
    # ```
    def send(message : String | Bytes) : Nil
      @writable.send(message)
    end

    # Receives the next QUIC VarInt length-prefixed message from `#readable`, or returns
    # `nil` on clean EOF. Raises `StreamError` if the declared length exceeds `max_size`.
    #
    # ```
    # if msg = stream.receive
    #   puts String.new(msg)
    # end
    # ```
    def receive(max_size : Int32 = @readable.max_message_size) : Bytes?
      @readable.receive(max_size: max_size)
    end
  end
end
