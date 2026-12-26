module WebTransport
  class Extension < HTTP3::Extension
    # :nodoc:
    #
    # The sessions of one connection.
    class Handler < HTTP3::Extension::Handler
      # A stream that waits for its session.
      private class EarlyStream
        getter id : UInt64
        getter stream : QUIC::Stream
        getter header_size : Int64
        # Closed when it is clear what becomes of it.
        getter decided = Channel(Nil).new

        def initialize(@id, @stream, @header_size)
        end
      end

      # Counts early streams (and their payload bytes) that were rejected before
      # their session registered, so their flow-control credit is still returned
      # once the session starts (draft 17 §5).
      private class RejectedTally
        @mutex = Sync::Mutex.new
        @bidi = 0
        @uni = 0
        @bytes = 0_i64
        @flow_control : FlowControl?

        def record_stream(kind : StreamKind) : Nil
          flow = @mutex.synchronize do
            if attached = @flow_control
              attached
            else
              kind.bidirectional? ? (@bidi += 1) : (@uni += 1)
              nil
            end
          end
          if flow
            flow.stream_received(kind)
            flow.stream_released(kind)
          end
        end

        def record_bytes(delta : Int64) : Nil
          return unless delta > 0
          flow = @mutex.synchronize do
            if attached = @flow_control
              attached
            else
              @bytes += delta
              nil
            end
          end
          flow.data_received(delta, delta) if flow
        end

        def attach(flow_control : FlowControl) : Nil
          bidi, uni, bytes = @mutex.synchronize do
            @flow_control = flow_control
            counts = {@bidi, @uni, @bytes}
            @bidi = @uni = 0
            @bytes = 0_i64
            counts
          end
          flow_control.streams_rejected(StreamKind::Bidirectional, bidi)
          flow_control.streams_rejected(StreamKind::Unidirectional, uni)
          flow_control.data_received(bytes, bytes) if bytes > 0
        end
      end

      private class RejectedMeter
        include QUIC::Stream::Meter

        def initialize(@tally : RejectedTally, @header_size : Int64)
          @arrived = @header_size
        end

        def received(arrived : Int64, taken : Int64) : Nil
          new_arrived = Math.max(arrived, @header_size)
          delta = new_arrived - @arrived
          @arrived = new_arrived
          @tally.record_bytes(delta)
        end
      end

      # How many sessions to remember after their end.
      private MAX_ENDED = 256
      # How many sessions with rejected early streams to track before CONNECT.
      private MAX_REJECTED_SESSIONS = 128

      # What requests have become: sessions, or for servers, requests that the application
      # has not decided about.
      @entries = {} of UInt64 => Session | Request
      @ended = Deque(UInt64).new
      @early = [] of EarlyStream
      @rejected_early = {} of UInt64 => RejectedTally
      # Client-side CONNECT requests currently in flight before registration.
      @pending_connects = 0
      # Guards all of the above, and is never held while waiting.
      @mutex = Sync::Mutex.new

      def initialize(@extension : Extension, @connection : HTTP3::Connection)
      end

      def config : Config
        @extension.config
      end

      # The sessions that are not over.
      def sessions : Array(Session)
        entries.compact_map { |entry| entry if entry.is_a?(Session) && entry.begun? }
      end

      # The sessions, and the requests that may become one.
      def entries : Array(Session | Request)
        @mutex.synchronize { @entries.values }
      end

      # What the peer announced. Raises `Error` if it does not support datagrams.
      private def peer_settings(timeout : Time::Span) : HTTP3::Settings
        settings = @connection.peer_settings(timeout)
        size = @connection.session.peer_transport_params.try(&.max_datagram_frame_size)
        raise Error.new("The peer does not support datagrams") unless settings.datagrams? && size && size > 0
        settings
      end

      # Which of the drafts before 15 a peer with these *settings* speaks.
      private def old_draft(settings) : Draft?
        if settings[MAX_SESSIONS]?.try(&.positive?)
          Draft::V7
        elsif settings[ENABLED]? == 1
          Draft::V2
        end
      end

      # The newest draft that the peer has announced. If there is none, it speaks the final
      # version, whose clients announce nothing, and for which 17 has to do.
      private def announced_draft(settings) : Draft
        return Draft::V17 if settings[ENABLED_V17]? == 1
        return Draft::V16 if settings[ENABLED_V16]?.try(&.positive?)
        old_draft(settings) || Draft::V17
      end

      # Draft 17 has changed this.
      def misplaced_frame_error : HTTP3::ErrorCode | UInt64
        settings = @connection.peer_settings?
        newest = @extension.reliable? && (settings.nil? || announced_draft(settings).v17?)
        newest ? HTTP3::ErrorCode::FrameUnexpected : HTTP3::ErrorCode::FrameError
      end

      # Servers

      def accept_connect(request : HTTP3::ConnectRequest) : Nil
        draft = begin
          requested_draft(request)
        rescue error : Error | IO::TimeoutError
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "Request without WebTransport", cause: error)
        end
        origins = request.headers.get?("Origin") || [] of String
        allowed = origins.size <= 1 && @extension.origins.allows?(origins.first?, request.head.authority)
        question = Request.new(self, request, draft)
        reserve(question)
        begin
          allowed ? handle(question) : question.reject(:forbidden)
        ensure
          # Unless there was a session, which does this itself.
          release(request.id)
        end
      end

      # Raises `Error` if the client has not announced what it needs for its request.
      private def requested_draft(request) : Draft
        settings = peer_settings(config.http3.header_timeout)
        unless request.protocol == PROTOCOL_V15
          draft = old_draft(settings) || raise Error.new("The client has not announced WebTransport")
          return request.headers.has_key?("Sec-Webtransport-Http3-Draft02") ? Draft::V2 : draft
        end
        raise Error.new("The client does not support reliable resets") unless @connection.session.reliable_resets?
        announced_draft(settings).v16? ? Draft::V16 : Draft::V17
      end

      # How many sessions the connection can have at a time, if the next one is of *draft*.
      private def max_sessions(draft) : Int32
        # Without that a session could take everything from the others.
        return 1 if draft.reliable? && !FlowControl.enabled?(@connection.peer_settings)
        config.max_sessions
      end

      private def reserve(request : Request) : Nil
        limit = max_sessions(request.draft)
        early = nil
        reserved = @mutex.synchronize do
          if @extension.closing? || @entries.size >= limit
            @ended.shift if @ended.size >= MAX_ENDED
            @ended.push(request.id)
            @rejected_early.delete(request.id)
            early = take_early(request.id)
            next false
          end
          @entries[request.id] = request
          true
        end
        unless reserved
          early.try &.each do |entry|
            entry.decided.close
            Stream.refuse(entry.stream, ErrorCode::SESSION_GONE)
          end
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::RequestRejected, "Too many sessions")
        end
      end

      private def handle(request : Request) : Nil
        @extension.handler.try(&.call(request))
        if session = request.session
          session.close
        else
          # There is nothing for WebTransport at this path.
          request.reject?(:method_not_allowed)
        end
      rescue error
        begin
          report(error)
        ensure
          # Even if that fails: the end must not look like a good one.
          if session = request.session
            session.fail(error, HTTP3::ErrorCode::InternalError)
          else
            request.reject?(:internal_server_error)
          end
        end
      end

      private def report(error) : Nil
        if error.is_a?(IO::Error)
          Log.debug(exception: error) { "A session failed" }
        else
          Log.error(exception: error) { "Unhandled exception in the handler of a session" }
        end
      end

      # Both

      # Makes *tunnel* a session that has begun.
      def start(tunnel : HTTP3::Tunnel, protocol : String?, draft : Draft) : Session
        session = Session.new(@connection, tunnel, config, draft: draft, begun: true) { |ended| release(ended.id) }
        register(session)
        session.start(protocol)
        session
      end

      # Gives *session* the streams that have waited for it, and all others to come.
      def register(session : Session, & : ->) : Nil
        early, tally = @mutex.synchronize do
          @pending_connects -= 1
          yield
          settle(@entries[session.id]?)
          @entries[session.id] = session
          {take_early(session.id), @rejected_early.delete(session.id)}
        end
        finish_register(session, early, tally)
      end

      # :ditto:
      def register(session : Session) : Nil
        early, tally = @mutex.synchronize do
          settle(@entries[session.id]?)
          @entries[session.id] = session
          {take_early(session.id), @rejected_early.delete(session.id)}
        end
        finish_register(session, early, tally)
      end

      private def finish_register(session, early, tally) : Nil
        if tally && (flow_control = session.flow_control)
          tally.attach(flow_control)
        end
        early.each do |entry|
          entry.decided.close
          deliver(session, entry.stream, entry.header_size)
        end
      end

      # Forgets a session.
      def release(id : UInt64) : Nil
        early = @mutex.synchronize do
          @rejected_early.delete(id)
          return unless entry = @entries.delete(id)
          settle(entry)
          @ended.shift if @ended.size >= MAX_ENDED
          @ended.push(id)
          take_early(id)
        end
        early.each do |entry|
          entry.decided.close
          Stream.refuse(entry.stream, ErrorCode::SESSION_GONE)
        end
      end

      private def settle(entry) : Nil
        entry.settled.close if entry.is_a?(Request)
      end

      # Called with the lock held.
      private def take_early(id) : Array(EarlyStream)
        taken, @early = @early.partition { |entry| entry.id == id }
        taken
      end

      # Called with the lock held.
      private def rejected_tally(id : UInt64) : RejectedTally
        @rejected_early[id] ||= begin
          @rejected_early.shift if @rejected_early.size >= MAX_REJECTED_SESSIONS
          RejectedTally.new
        end
      end

      private def deliver(session, stream, header_size : Int64) : Nil
        Stream.refuse(stream, ErrorCode::SESSION_GONE) unless session.deliver(stream, header_size)
      end

      def accept_stream(type : UInt64, stream : QUIC::Stream) : Nil
        return unless id = session_id(stream)
        # Sessions are requests, which are bidirectional streams of the client.
        raise HTTP3::ConnectionError.new(HTTP3::ErrorCode::IdError, "Stream for the impossible session #{id}") unless id % 4 == 0
        # Exact wire length of the stream type + session ID, even for non-minimal
        # varint encodings, without counting bytes lost before a reset.
        header_size = stream.read_offset

        early = nil
        tally = nil
        session, code = @mutex.synchronize do
          known = @entries[id]?
          next {known, nil} if known.is_a?(Session)
          next {nil, ErrorCode::SESSION_GONE} if @ended.includes?(id)
          if @early.size >= config.early_streams || @connection.closed?
            tally = rejected_tally(id) unless @connection.closed?
            next {nil, ErrorCode::BUFFERED_STREAM_REJECTED}
          end
          early = EarlyStream.new(id, stream, header_size).tap { |entry| @early << entry }
          {nil, nil}
        end
        return deliver(session, stream, header_size) if session
        if code
          if tally
            tally.record_stream(stream.kind)
            stream.meter = RejectedMeter.new(tally, header_size)
          end
          return Stream.refuse(stream, code)
        end
        early.try { |entry| spawn(name: "WebTransport early stream") { await_session(entry) } }
      end

      # Reads which session a stream is for. Nil if it does not say so.
      private def session_id(stream) : UInt64?
        stream.read_timeout = config.http3.header_timeout
        id = HTTP3::Varint.read(stream)
        stream.read_timeout = nil
        id
      rescue IO::EOFError | IO::TimeoutError | QUIC::StreamReset
        Stream.refuse(stream, ErrorCode::BUFFERED_STREAM_REJECTED)
        nil
      end

      private def await_session(entry) : Nil
        select
        when entry.decided.receive?
          return
        when timeout(config.http3.header_timeout)
        end
        tally = @mutex.synchronize do
          # The request is there, but the application needs time to decide.
          next if @entries.has_key?(entry.id)
          next unless @early.delete(entry)
          rejected_tally(entry.id)
        end
        if tally
          tally.record_stream(entry.stream.kind)
          entry.stream.meter = RejectedMeter.new(tally, entry.header_size)
          Stream.refuse(entry.stream, ErrorCode::BUFFERED_STREAM_REJECTED)
        end
      end

      def going_away : Nil
        sessions.each(&.begin_draining)
      end

      def connection_closed(reason : QUIC::CloseReason) : Nil
        # Before anything is settled, so that nobody looks at it again.
        @extension.detach(self)
        early = @mutex.synchronize do
          @entries.each_value { |entry| settle(entry) }
          @early.tap { @early = [] of EarlyStream }
        end
        early.each(&.decided.close)
      end

      # Clients

      # Requests a session, and waits until the server has accepted it. If *dedicated*, the
      # connection ends together with it.
      def connect(authority : String, resource : String, headers : HTTP::Headers, protocols : Enumerable(String), deadline : Time::Instant,
                  dedicated : Bool) : Session
        connection = @connection.as(HTTP3::ClientConnection)
        draft = giving_up_silent(connection) { choose_draft(connection, peer_settings(left(deadline))) }
        pending = true
        begin
          headers["Sec-Webtransport-Http3-Draft02"] = "1" if draft.v2?
          token = draft.reliable? ? PROTOCOL_V15 : PROTOCOL
          tunnel = connection.connect(token, authority: authority, path: resource, headers: headers, check_settings: false, timeout: left(deadline))
          session = Session.new(connection, tunnel, config, draft: draft, begun: false) do |ended|
            release(ended.id)
            connection.close if dedicated
          end
          # The server can open streams before its answer arrives.
          register(session) { pending = false }
        ensure
          @mutex.synchronize { @pending_connects -= 1 } if pending
        end
        begin
          session.start(giving_up_silent(connection) { await_answer(tunnel, protocols, deadline) })
        rescue error
          # Unless somebody has closed the client meanwhile.
          info = session.close_info
          session.discard(error, error.is_a?(UnknownProtocol) ? ErrorCode::ALPN_ERROR : HTTP3::ErrorCode::RequestCancelled.value)
          raise info ? SessionClosed.new(info) : error
        end
        session
      end

      # The newest that the server supports. Raises `Error` if there is none, or the server
      # allows no further session. Reserves a pending slot atomically under `@mutex`.
      private def choose_draft(connection, settings) : Draft
        offered = reliable_offered?(connection, settings)
        draft = offered && reliable_possible?(connection, settings) ? announced_draft(settings) : usable_old_draft(settings)
        unless draft
          raise Error.new(missing(settings)) unless offered
          connection.close(ErrorCode::REQUIREMENTS_NOT_MET, "No extended CONNECT, or no reliable resets")
          raise Error.new("The server offers WebTransport, but not all that it needs")
        end
        limit = allowed_sessions(draft, settings)
        @mutex.synchronize do
          # Also counts those that the server has not accepted yet or are being opened.
          if limit && (@entries.size + @pending_connects) >= limit
            raise Error.new("The server allows only #{limit} sessions at a time")
          end
          @pending_connects += 1
        end
        draft
      end

      private def reliable_offered?(connection, settings) : Bool
        value = settings[ENABLED_V17]? || 0_u64
        if value > 1
          connection.close(HTTP3::ErrorCode::SettingsError, "SETTINGS_WT_ENABLED is #{value}")
          raise Error.new("The server has the invalid setting SETTINGS_WT_ENABLED = #{value}")
        end
        @extension.reliable? && (value == 1 || settings[ENABLED_V16]?.try(&.positive?) || false)
      end

      private def reliable_possible?(connection, settings) : Bool
        settings.connect_protocol? && connection.session.reliable_resets?
      end

      private def usable_old_draft(settings) : Draft?
        return old_draft(settings) if settings.connect_protocol?
        # Draft 2 has no setting beside its own for that.
        Draft::V2 if settings[ENABLED]? == 1
      end

      private def missing(settings) : String
        return "The server does not support extended CONNECT" if old_draft(settings)
        "The server does not support WebTransport, or not a common version"
      end

      # How many sessions the server allows. Nil if it does not say.
      private def allowed_sessions(draft, settings) : UInt64?
        case draft
        in .v2? then nil
        in .v7? then settings[MAX_SESSIONS]?
        in .v16?, .v17?
          FlowControl.enabled?(settings) ? nil : 1_u64
        end
      end

      # Runs the block, which waits for the server. If it takes too long, and nothing at all
      # was heard of the server meanwhile, the next session gets another connection.
      private def giving_up_silent(connection, &)
        start = Time.instant
        begin
          yield
        rescue error : IO::TimeoutError
          connection.retire if connection.session.silent_since?(start)
          raise error
        end
      end

      private class UnknownProtocol < Error
      end

      # Returns the application protocol that the server has selected.
      private def await_answer(tunnel, protocols, deadline) : String?
        response = tunnel.wait_accepted(left(deadline))
        protocol = response.headers.get?(ProtocolList::SELECTED).try { |values| ProtocolList.parse_item(values.join(", ")) }
        return protocol if protocol.nil? || protocols.includes?(protocol)
        raise UnknownProtocol.new("The server selected the protocol #{protocol.inspect}, which was not offered")
      rescue error : HTTP3::TunnelRefusedError
        raise SessionRefused.new(error.response.status, error.response.headers)
      rescue error : QUIC::StreamReset
        raise SessionRefused.new(cause: error)
      end

      private def left(deadline) : Time::Span
        left = deadline - Time.instant
        raise IO::TimeoutError.new("The server did not accept the session in time") unless left.positive?
        left
      end
    end
  end
end
