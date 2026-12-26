module WebTransport
  # The limits and timeouts of a `Client` or `Server`, which copies them when it is
  # created.
  #
  # ```
  # config = WebTransport::Config.new
  # config.datagram_max_age = 100.milliseconds
  # config.http3.quic.max_streams_bidi = 1000
  # ```
  #
  # Values out of range raise `ArgumentError`.
  class Config
    private macro setting(name, type, default, condition)
      getter {{ name }} : {{ type }} = {{ default }}

      def {{ name }}=(value : {{ type }})
        raise ArgumentError.new("{{ name }} out of range: #{value}") unless {{ condition }}
        @{{ name }} = value
      end
    end

    # Same, for one whose default follows from others.
    private macro derived(name, default, condition)
      @{{ name }} : Int32?

      def {{ name }} : Int32
        @{{ name }} || {{ default }}
      end

      def {{ name }}=(value : Int32)
        raise ArgumentError.new("{{ name }} out of range: #{value}") unless {{ condition }}
        @{{ name }} = value
      end
    end

    # The settings of HTTP/3, and of QUIC below it. What peers can make this side
    # hold is mostly limited there:
    #
    # * `QUIC::Config#max_streams_bidi` and `#max_streams_uni` are how many streams
    #   the peer may have open, in all sessions of a connection.
    # * `QUIC::Config#stream_window` is how much of a stream it may send before the
    #   application reads.
    # * `QUIC::Config#memory_limit` is how much all connections together may use for data
    #   of streams.
    # * `QUIC::Config#datagram_send_queue` is how many datagrams can wait to be sent
    #   before `Session#send_datagram` does.
    #
    # `QUIC::Config#reliable_resets?` is on if the ngtcp2 library can do it. Drafts
    # 15 to 17 need that, so they are not offered without.
    getter http3 : HTTP3::Config

    # How many sessions a client may have at a time on one connection. More are
    # refused. Has to be less than `HTTP3::Config#max_concurrent_requests`, because
    # each session is a request.
    setting max_sessions, Int32, 16, value.positive?

    # How many streams of a connection wait for the session that they belong to,
    # because they have overtaken the request for it. More are rejected, and so are
    # those whose session does not come within `HTTP3::Config#header_timeout`.
    setting early_streams, Int32, 32, !value.negative?

    # Since draft 15: how much data of all streams of a session the peer may send before the
    # application reads some. With less than `QUIC::Config#max_connection_window`, which is
    # the default, a session that does not read leaves something for the others.
    derived session_window, http3.quic.max_connection_window, value.positive?

    # Since draft 15: how many bidirectional streams the peer may have open in a session. By
    # default that is `QUIC::Config#max_streams_bidi`, which limits all sessions together.
    derived session_streams_bidi, http3.quic.max_streams_bidi, !value.negative?

    # Same, for unidirectional streams, and `QUIC::Config#max_streams_uni`.
    derived session_streams_uni, http3.quic.max_streams_uni, !value.negative?

    # How many datagrams of a session wait for `Session#receive_datagram`, before
    # the oldest are dropped.
    setting datagram_queue, Int32, 128, value.positive?

    # How old a datagram can be when it is received by the application. Older ones
    # are dropped. Nil, the default, means that age does not matter.
    setting datagram_max_age, Time::Span?, nil, value.nil? || value.positive?

    # For clients: how long it may take until the server has accepted a session,
    # including the time to connect.
    setting connect_timeout, Time::Span, 10.seconds, value.positive?

    # How long to wait for the peer to confirm the end of a session.
    setting close_timeout, Time::Span, 5.seconds, value.positive?

    def initialize
      @http3 = HTTP3::Config.new
      # What browsers offer too.
      @http3.quic.max_streams_uni = 128
      # Without support for it this does nothing.
      @http3.quic.reliable_resets = true
    end

    # Copies the configuration, including that of HTTP/3.
    def dup : self
      copy = super
      copy.http3 = @http3.dup
      copy
    end

    protected setter http3
  end
end
