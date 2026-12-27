module WebTransport
  # The flow control of a `Session` (section 5 of draft 17): limits for how many streams
  # each side may open in it, and for how much data all of them may carry. QUIC has the same
  # for the whole connection, and data has to respect both.
  #
  # The methods can be called while a QUIC session is locked, so none of them waits, or uses
  # the session. What is to be sent comes from `#next_capsule`, on a fiber that is started
  # when there is something.
  #
  # :nodoc:
  class FlowControl
    MAX_DATA             = 0x190b4d3d_u64
    MAX_STREAMS_BIDI     = 0x190b4d3f_u64
    MAX_STREAMS_UNI      = 0x190b4d40_u64
    DATA_BLOCKED         = 0x190b4d41_u64
    STREAMS_BLOCKED_BIDI = 0x190b4d43_u64
    STREAMS_BLOCKED_UNI  = 0x190b4d44_u64

    # The capsules that `#receive` understands.
    CAPSULES = {MAX_DATA, MAX_STREAMS_BIDI, MAX_STREAMS_UNI, DATA_BLOCKED, STREAMS_BLOCKED_BIDI, STREAMS_BLOCKED_UNI}

    INITIAL_MAX_DATA         = 0x2b61_u64
    INITIAL_MAX_STREAMS_UNI  = 0x2b64_u64
    INITIAL_MAX_STREAMS_BIDI = 0x2b65_u64

    # Otherwise there would be no IDs for all of them.
    private MAX_STREAMS = 1_u64 << 60

    # The settings that announce the first limits of every session.
    def self.settings(config : Config) : Hash(UInt64, UInt64)
      {
        INITIAL_MAX_DATA         => config.session_window.to_u64,
        INITIAL_MAX_STREAMS_BIDI => config.session_streams_bidi.to_u64,
        INITIAL_MAX_STREAMS_UNI  => config.session_streams_uni.to_u64,
      }
    end

    # Whether a peer with these *settings* takes part.
    def self.enabled?(settings : HTTP3::Settings) : Bool
      {INITIAL_MAX_DATA, INITIAL_MAX_STREAMS_BIDI, INITIAL_MAX_STREAMS_UNI}.any? { |id| settings[id]?.try(&.positive?) }
    end

    @mutex = Sync::Mutex.new
    @violation : HTTP3::StreamError?
    # Whether somebody calls `#next_capsule` until there is none.
    @sending = false
    @closed = false

    # *settings* are those of the peer. The block is called on a fiber of its own when there
    # is something to send.
    def initialize(config : Config, settings : HTTP3::Settings, &@send : ->)
      # What the peer allows, and what this side does.
      @data = Allowance.new(settings[INITIAL_MAX_DATA]? || 0_u64, MAX_DATA, DATA_BLOCKED)
      @streams_bidi = Allowance.new(settings[INITIAL_MAX_STREAMS_BIDI]? || 0_u64, MAX_STREAMS_BIDI, STREAMS_BLOCKED_BIDI, MAX_STREAMS)
      @streams_uni = Allowance.new(settings[INITIAL_MAX_STREAMS_UNI]? || 0_u64, MAX_STREAMS_UNI, STREAMS_BLOCKED_UNI, MAX_STREAMS)
      # Smaller steps would make the peer send tiny pieces.
      @data_window = Window.new(config.session_window, MAX_DATA, min_step: Math.max(config.session_window // 64, 1).to_u64)
      @streams_bidi_window = Window.new(config.session_streams_bidi, MAX_STREAMS_BIDI)
      @streams_uni_window = Window.new(config.session_streams_uni, MAX_STREAMS_UNI)
    end

    # What this side sends

    # Takes the right to send up to *size* bytes. Returns how many these are, and if there
    # are none, a channel that is closed when it is worth trying again.
    def take_data(size : Int32) : {Int32, Channel(Nil)?}
      take(@data, size)
    end

    # Takes the right to open a stream. Returns nil if this is possible, and otherwise a
    # channel that is closed when it is worth trying again.
    def take_stream(kind : StreamKind) : Channel(Nil)?
      take(allowance(kind), 1).last
    end

    private def take(allowance, size) : {Int32, Channel(Nil)?}
      @mutex.synchronize do
        raise IO::Error.new("Closed stream") if @closed
        taken = allowance.take(size)
        next {taken, nil} if taken > 0
        send_later
        {0, allowance.change}
      end
    end

    # Gives back the right to send *size* bytes, which were not sent. Those who wait try
    # again, even if it is 0.
    def give_back_data(size : Int64) : Nil
      @mutex.synchronize do
        return if @closed
        @data.give_back(size)
      end
    end

    # Gives back the right to open a stream.
    def give_back_stream(kind : StreamKind) : Nil
      @mutex.synchronize do
        return if @closed
        allowance(kind).give_back(1)
      end
    end

    private def allowance(kind) : Allowance
      kind.bidirectional? ? @streams_bidi : @streams_uni
    end

    # What the peer sends

    # *arrived* more bytes were sent by the peer, and *taken* more were read or dropped.
    def data_received(arrived : Int64, taken : Int64) : Nil
      count(@data_window, arrived, taken, "bytes of data")
    end

    # The peer has opened a stream.
    def stream_received(kind : StreamKind) : Nil
      count(window(kind), 1, 0, "streams")
    end

    # A stream of the peer is over.
    def stream_released(kind : StreamKind) : Nil
      count(window(kind), 0, 1, "streams")
    end

    # *rejected* streams of the peer were refused before the session existed.
    def streams_rejected(kind : StreamKind, rejected : Int32) : Nil
      return unless rejected > 0
      count(window(kind), rejected.to_i64, rejected.to_i64, "streams")
    end

    private def window(kind) : Window
      kind.bidirectional? ? @streams_bidi_window : @streams_uni_window
    end

    private def count(window, arrived, taken, what) : Nil
      @mutex.synchronize do
        next if @closed
        window.count(arrived, taken)
        if window.exceeded?
          @violation ||= FlowControl.error("The peer has sent more than #{window.granted} #{what}")
        end
        send_later
      end
    end

    # Takes note of a capsule of the peer. Raises `HTTP3::StreamError` if it is invalid.
    def receive(capsule : HTTP3::Capsule) : Nil
      value = parse(capsule)
      @mutex.synchronize do
        {@data, @streams_bidi, @streams_uni}.each do |allowance|
          case capsule.type
          when allowance.limit_type
            allowance.increase(value)
          when allowance.blocked_type
            allowance.check(value)
            windows.each { |window| window.blocked(value) if window.type == allowance.limit_type }
            send_later
          end
        end
      end
    end

    private def parse(capsule) : UInt64
      io = IO::Memory.new(capsule.value, writable: false)
      value = HTTP3::Varint.read(io)
      return value if io.pos == io.size
      raise IO::EOFError.new
    rescue error : IO::EOFError
      raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "Capsule 0x#{capsule.type.to_s(16)} with a value that is no number", cause: error)
    end

    def self.error(message : String) : HTTP3::StreamError
      HTTP3::StreamError.new(ErrorCode::FLOW_CONTROL_ERROR, message)
    end

    # What to tell the peer

    # Called with the lock held.
    private def send_later : Nil
      return if @sending || @closed
      return unless @violation || {@data, @streams_bidi, @streams_uni}.any?(&.unreported?) || windows.any?(&.due?)
      @sending = true
      spawn(name: "WebTransport flow control") { @send.call }
    end

    # Whether all there is to tell is that the peer, which is stuck, can have a little more.
    def small_step? : Bool
      @mutex.synchronize do
        next false if @closed || @violation || {@data, @streams_bidi, @streams_uni}.any?(&.unreported?)
        windows.any?(&.due?) && windows.none?(&.large_step?)
      end
    end

    private def windows
      {@data_window, @streams_bidi_window, @streams_uni_window}
    end

    # The next capsule for the peer. After nil, the block of `#initialize` will be called
    # again. Raises `HTTP3::StreamError` if the peer has exceeded a limit.
    def next_capsule : HTTP3::Capsule?
      @mutex.synchronize do
        @violation.try { |error| raise error }
        unless @closed
          windows.each { |window| window.grant.try { |capsule| return capsule } }
          {@data, @streams_bidi, @streams_uni}.each { |allowance| allowance.report.try { |capsule| return capsule } }
        end
        @sending = false
        nil
      end
    end

    # Makes those who wait for data to be allowed try again. Preserves `@wanted`
    # so a pending `DATA_BLOCKED` for credit-blocked streams is not dropped.
    def wake_writers : Nil
      @mutex.synchronize { @data.wake(keep_wanted: true) }
    end

    # The session is over, and nothing counts any more. Wakes all who wait.
    def close : Nil
      @mutex.synchronize do
        @closed = true
        {@data, @streams_bidi, @streams_uni}.each(&.wake)
      end
    end
  end
end

require "./flow_control/*"
