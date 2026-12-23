require "http3"
require "../error"
require "./helpers"

module WebTransport
  # W3C `WebTransportReceiveStream` — the readable half of a `BidirectionalStream` or
  # an incoming unidirectional stream from `Session#incoming_unidirectional_streams`.
  #
  # Implements Crystal's `IO` for idiomatic reads (`read`, `gets`, `gets_to_end`)
  # alongside W3C-aligned `#cancel` (`STOP_SENDING`) and QUIC VarInt length-prefixed `#receive`.
  #
  # ```
  # session.incoming_unidirectional_streams.on_stream do |stream|
  #   while msg = stream.receive
  #     puts "Received: #{String.new(msg)}"
  #   end
  # end
  # ```
  class ReceiveStream < IO
    include StreamHelpers

    # Default maximum message size (16 MiB) enforced by `#receive` to guard against
    # unbounded memory allocation from untrusted length prefixes.
    DEFAULT_MAX_MESSAGE_SIZE = 16 * 1024 * 1024

    # QUIC stream ID of this receive stream.
    getter id : UInt64

    # Maximum byte length accepted by `#receive` before raising `StreamError`.
    property max_message_size : Int32

    @underlying : IO
    @closed : Bool = false

    # Creates a new `ReceiveStream` wrapping `underlying` (a `QUIC::Stream` or any `IO`)
    # with optional stream `id` and `max_message_size`.
    #
    # When `underlying` is a `QUIC::Stream`, `#id` is automatically populated from it.
    #
    # ```
    # io = IO::Memory.new
    # stream = WebTransport::ReceiveStream.new(io, max_message_size: 1024 * 1024)
    # ```
    def initialize(@underlying : IO, @id : UInt64 = 0_u64, @max_message_size : Int32 = DEFAULT_MAX_MESSAGE_SIZE)
      if qs = @underlying.as?(QUIC::Stream)
        @id = qs.id
      end
    end

    # Reads up to `slice.size` bytes from the underlying stream, returning the number
    # of bytes read (`0` on EOF or once closed).
    #
    # ```
    # buf = Bytes.new(1024)
    # n = receive_stream.read(buf)
    # puts String.new(buf[0, n]) if n > 0
    # ```
    def read(slice : Bytes) : Int32
      return 0 if @closed
      read_from_underlying(@underlying, slice)
    end

    # Always raises `IO::Error` because `ReceiveStream` is read-only.
    #
    # ```
    # begin
    #   receive_stream.write("nope".to_slice)
    # rescue ex : IO::Error
    #   puts ex.message
    # end
    # ```
    def write(slice : Bytes) : Nil
      raise IO::Error.new("Cannot write to a WebTransport::ReceiveStream")
    end

    # Cancels reading from the stream (W3C `ReadableStream.cancel(reason)`), sending
    # `STOP_SENDING` with a 32-bit WebTransport application `error_code` mapped into
    # HTTP/3 error space (`draft-ietf-webtrans-http3` §4.3).
    #
    # ```
    # receive_stream.cancel(error_code: 99_u32)
    # ```
    def cancel(error_code : UInt32 = 0_u32) : Nil
      return if @closed
      @closed = true
      if qs = @underlying.as?(QUIC::Stream)
        qs.close(error_code: ErrorCode.to_http3(error_code))
      else
        @underlying.close
      end
    end

    # Alias for `#cancel`. Sends `STOP_SENDING` with `error_code`.
    #
    # ```
    # receive_stream.stop_sending(error_code: 1_u32)
    # ```
    def stop_sending(error_code : UInt32 = 0_u32) : Nil
      cancel(error_code)
    end

    # Marks this receive stream locally closed so subsequent reads return EOF (`0` / `nil`).
    #
    # ```
    # receive_stream.close
    # ```
    def close : Nil
      @closed = true
    end

    # Returns `true` if `#close` or `#cancel` has been called on this stream.
    #
    # ```
    # receive_stream.close
    # receive_stream.closed? # => true
    # ```
    def closed? : Bool
      @closed
    end

    # Returns `true` if the peer has finished sending (QUIC `FIN` received) or this
    # stream has been closed.
    #
    # ```
    # puts "EOF reached" if receive_stream.finished_reading?
    # ```
    def finished_reading? : Bool
      if qs = @underlying.as?(QUIC::Stream)
        qs.finished_reading?
      else
        @closed
      end
    end

    # Receives the next QUIC VarInt length-prefixed message, or returns `nil` on clean EOF.
    #
    # Raises `StreamError` before allocating if the declared payload length exceeds `max_size`
    # (defaults to `#max_message_size`), and `IO::EOFError` if the stream ends mid-message.
    #
    # ```
    # if msg = receive_stream.receive(max_size: 65_536)
    #   puts "Message: #{String.new(msg)}"
    # end
    # ```
    def receive(max_size : Int32 = @max_message_size) : Bytes?
      return nil if @closed
      length = read_varint_from_underlying(@underlying)
      return nil unless length
      return Bytes.empty if length == 0
      if max_size < 0 || length > max_size.to_u64
        raise StreamError.new("WebTransport message size #{length} exceeds maximum allowed size #{max_size}")
      end
      read_exact_from_underlying(@underlying, length.to_i32)
    end
  end

  # Backwards-compatible alias for `ReceiveStream` representing unidirectional receive streams.
  #
  # ```
  # session.incoming_unidirectional_streams.on_stream do |stream : WebTransport::UnidirectionalReceiveStream|
  #   puts stream.gets_to_end
  # end
  # ```
  alias UnidirectionalReceiveStream = ReceiveStream
end
