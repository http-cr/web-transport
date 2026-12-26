module WebTransport
  # What WebTransport adds to HTTP/3. A `Server` and a `Client` have one of their own;
  # this is for adding it to an existing `HTTP3::Server`:
  #
  # ```
  # sessions = WebTransport::Extension.new do |request|
  #   request.accept.wait_closed
  # end
  # server = HTTP3::Server.new(OpenSSL::SSL::Context::Server.new, config: sessions.config.http3, extensions: {sessions}) do |context|
  #   context.response.print "Hello"
  # end
  # ```
  #
  # Unlike `Server#close`, `HTTP3::Server#close` breaks the sessions that have not ended
  # in time; call `#close` before.
  class Extension < HTTP3::Extension
    # The setting of draft 2, which is what browsers use.
    #
    # :nodoc:
    ENABLED = 0x2b603742_u64
    # The setting of drafts 7 to 12, of which 10 and later need more than that.
    #
    # :nodoc:
    MAX_SESSIONS = 0xc671706a_u64
    # The setting of drafts 15 and 16.
    #
    # :nodoc:
    ENABLED_V16 = 0x2c7cf000_u64
    # The setting of draft 17.
    #
    # :nodoc:
    ENABLED_V17 = 0x20b8933b_u64
    # :nodoc:
    PROTOCOL = "webtransport"
    # The same since draft 15.
    #
    # :nodoc:
    PROTOCOL_V15 = "webtransport-h3"
    # :nodoc:
    STREAM_TYPE = 0x54_u64
    # :nodoc:
    FRAME_TYPE = 0x41_u64

    getter config : Config

    # :nodoc:
    getter origins : OriginPolicy
    # :nodoc:
    getter handler : (Request ->)?

    @handlers = Set(Handler).new
    # Guards the handlers, and whether new sessions are refused.
    @mutex = Sync::Mutex.new
    @closing = false

    # For servers. The block is called for every request of a client for a session, on a
    # fiber of its own. When it returns, the session ends.
    #
    # Raises `ArgumentError` if `Config#max_sessions` is too large.
    def initialize(*, config : Config = Config.new, @origins : OriginPolicy = OriginPolicy.same_host, &handler : Request ->)
      @config = config.dup
      @handler = handler
      unless @config.max_sessions < @config.http3.max_concurrent_requests
        raise ArgumentError.new("max_sessions has to be less than max_concurrent_requests")
      end
    end

    # For clients.
    #
    # :nodoc:
    def initialize(@config : Config)
      @origins = OriginPolicy.same_host
    end

    def settings : Hash(UInt64, UInt64)
      # For clients the number has no meaning.
      settings = {ENABLED => 1_u64, MAX_SESSIONS => @config.max_sessions.to_u64}
      settings.merge!({ENABLED_V16 => 1_u64, ENABLED_V17 => 1_u64}).merge!(FlowControl.settings(@config)) if reliable?
      settings
    end

    # Whether this side can speak drafts 15 to 17, which depends on the library for QUIC.
    #
    # :nodoc:
    def reliable? : Bool
      @config.http3.quic.reliable_resets?
    end

    def datagrams? : Bool
      true
    end

    def protocols : Enumerable(String)
      return [] of String unless @handler
      reliable? ? [PROTOCOL, PROTOCOL_V15] : [PROTOCOL]
    end

    def stream_types : Enumerable(UInt64)
      {STREAM_TYPE}
    end

    def frame_types : Enumerable(UInt64)
      {FRAME_TYPE}
    end

    # They wait for `Session#accept_stream`, and before that maybe for their session.
    def hold_streams? : Bool
      true
    end

    # The sessions that are not over, of all connections.
    def sessions : Array(Session)
      handlers.flat_map(&.sessions)
    end

    # Also those that the server has not accepted yet.
    #
    # :nodoc:
    def all_sessions : Array(Session)
      handlers.flat_map(&.entries).compact_map(&.as?(Session))
    end

    private def handlers : Array(Handler)
      @mutex.synchronize { @handlers.to_a }
    end

    # Refuses new sessions, asks the clients to end theirs, and closes those that are not
    # over after *timeout*, with *code* and *reason*. Returns when that is done.
    #
    # Requests that wait for the answer of a handler have until then, too. If one is
    # accepted meanwhile, its session is told to end at once. Those that are not answered
    # after *timeout* are rejected with status 503.
    def close(timeout : Time::Span = config.http3.drain_timeout, *, code : UInt32 = 0_u32, reason : String = "") : Nil
      deadline = Time.instant + timeout
      @mutex.synchronize { @closing = true }
      # Requests can become sessions.
      until (entries = handlers.flat_map(&.entries)).empty?
        WaitGroup.wait do |group|
          entries.each { |entry| group.spawn { finish(entry, deadline, code, reason) } }
        end
      end
    end

    private def finish(request : Request, deadline, code, reason) : Nil
      select
      when request.settled.receive?
      when timeout(Math.max(deadline - Time.instant, Time::Span::ZERO))
        request.expire
      end
    end

    private def finish(session : Session, deadline, code, reason) : Nil
      session.begin_draining
      session.drain
      session.wait_closed(Math.max(deadline - Time.instant, Time::Span::ZERO))
      # Until the peer has confirmed it.
      session.close
    rescue IO::TimeoutError
      session.close(code, reason)
    end

    # :nodoc:
    def closing? : Bool
      @mutex.synchronize { @closing }
    end

    # :nodoc:
    def attach(connection : HTTP3::Connection) : HTTP3::Extension::Handler
      handler = Handler.new(self, connection)
      @mutex.synchronize { @handlers << handler }
      handler
    end

    # :nodoc:
    def detach(handler : Handler) : Nil
      @mutex.synchronize { @handlers.delete(handler) }
    end
  end
end

require "./extension/handler"
