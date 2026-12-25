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
        # Closed when it is clear what becomes of it.
        getter decided = Channel(Nil).new

        def initialize(@id, @stream)
        end
      end

      # How many sessions to remember after their end.
      private MAX_ENDED = 256

      # What requests have become: sessions, or for servers, requests that the application
      # has not decided about.
      @entries = {} of UInt64 => Session | Request
      @ended = Deque(UInt64).new
      @early = [] of EarlyStream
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

      # Checks that the peer supports WebTransport. Raises `Error` if not.
      def check_peer(timeout : Time::Span) : Nil
        settings = @connection.peer_settings(timeout)
        unless settings[ENABLED]? == 1 || settings[MAX_SESSIONS]?.try(&.positive?)
          raise Error.new("The peer does not support WebTransport, or not a common version")
        end
        size = @connection.session.peer_transport_params.try(&.max_datagram_frame_size)
        raise Error.new("The peer does not support datagrams") unless settings.datagrams? && size && size > 0
      end

      # Servers

      def accept_connect(request : HTTP3::ConnectRequest) : Nil
        begin
          check_peer(config.http3.header_timeout)
        rescue error : Error | IO::TimeoutError
          raise HTTP3::StreamError.new(HTTP3::ErrorCode::MessageError, "Request without WebTransport", cause: error)
        end
        origins = request.headers.get?("Origin") || [] of String
        allowed = origins.size <= 1 && @extension.origins.allows?(origins.first?, request.head.authority)
        question = Request.new(self, request)
        reserve(question)
        begin
          allowed ? handle(question) : question.reject(:forbidden)
        ensure
          # Unless there was a session, which does this itself.
          release(request.id)
        end
      end

      private def reserve(request : Request) : Nil
        reserved = @mutex.synchronize do
          next false if @extension.closing? || @entries.size >= config.max_sessions
          @entries[request.id] = request
          true
        end
        raise HTTP3::StreamError.new(HTTP3::ErrorCode::RequestRejected, "Too many sessions") unless reserved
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
      def start(tunnel : HTTP3::Tunnel, protocol : String?) : Session
        session = Session.new(@connection, tunnel, config, begun: true) { |ended| release(ended.id) }
        register(session)
        session.start(protocol)
        session
      end

      # Gives *session* the streams that have waited for it, and all others to come.
      def register(session : Session) : Nil
        early = @mutex.synchronize do
          settle(@entries[session.id]?)
          @entries[session.id] = session
          take_early(session.id)
        end
        early.each do |entry|
          entry.decided.close
          deliver(session, entry.stream)
        end
      end

      # Forgets a session.
      def release(id : UInt64) : Nil
        early = @mutex.synchronize do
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

      private def deliver(session, stream) : Nil
        Stream.refuse(stream, ErrorCode::SESSION_GONE) unless session.deliver(stream)
      end

      def accept_stream(type : UInt64, stream : QUIC::Stream) : Nil
        return unless id = session_id(stream)
        # Sessions are requests, which are bidirectional streams of the client.
        raise HTTP3::ConnectionError.new(HTTP3::ErrorCode::IdError, "Stream for the impossible session #{id}") unless id % 4 == 0

        early = nil
        session, code = @mutex.synchronize do
          known = @entries[id]?
          next {known, nil} if known.is_a?(Session)
          next {nil, ErrorCode::SESSION_GONE} if @ended.includes?(id)
          next {nil, ErrorCode::BUFFERED_STREAM_REJECTED} if @early.size >= config.early_streams || @connection.closed?
          early = EarlyStream.new(id, stream).tap { |entry| @early << entry }
          {nil, nil}
        end
        return deliver(session, stream) if session
        return Stream.refuse(stream, code) if code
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
        rejected = @mutex.synchronize do
          # The request is there, but the application needs time to decide.
          next false if @entries.has_key?(entry.id)
          !@early.delete(entry).nil?
        end
        Stream.refuse(entry.stream, ErrorCode::BUFFERED_STREAM_REJECTED) if rejected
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
        giving_up_silent(connection) do
          check_peer(left(deadline))
          settings = connection.peer_settings
          # Draft 2 has no setting beside its own for that.
          unless settings[ENABLED]? == 1 || settings.connect_protocol?
            raise Error.new("The server does not support extended CONNECT")
          end
          limit = settings[MAX_SESSIONS]?
          if limit && limit > 0
            # Also counts those that the server has not accepted yet.
            raise Error.new("The server allows only #{limit} sessions at a time") if entries.size >= limit
          else
            headers["Sec-Webtransport-Http3-Draft02"] = "1"
          end
        end
        tunnel = connection.connect(PROTOCOL, authority: authority, path: resource, headers: headers, check_settings: false, timeout: left(deadline))
        session = Session.new(connection, tunnel, config, begun: false) do |ended|
          release(ended.id)
          connection.close if dedicated
        end
        # The server can open streams before its answer arrives.
        register(session)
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
