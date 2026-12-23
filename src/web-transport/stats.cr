module WebTransport
  # W3C `WebTransportDatagramStats` ([spec](https://www.w3.org/TR/webtransport/#dictdef-webtransportdatagramstats)).
  #
  # Tracks datagram counters for a `Session`, exposed via `Session#stats` (`stats.datagrams`).
  #
  # ```
  # dg_stats = session.stats.datagrams
  # puts "sent=#{dg_stats.sent} received=#{dg_stats.received} dropped=#{dg_stats.dropped_incoming}"
  # ```
  struct DatagramStats
    # Number of incoming datagrams dropped due to queue overflow or max-age expiration.
    getter dropped_incoming : UInt64
    # :nodoc:
    setter dropped_incoming : UInt64

    # Number of outgoing datagrams dropped before transmission because their max-age expired.
    getter expired_outgoing : UInt64
    # :nodoc:
    setter expired_outgoing : UInt64

    # Number of transmitted datagrams declared lost by the QUIC transport.
    getter lost_outgoing : UInt64
    # :nodoc:
    setter lost_outgoing : UInt64

    # Total number of datagrams sent on this session.
    getter sent : UInt64
    # :nodoc:
    setter sent : UInt64

    # Total number of datagrams received on this session.
    getter received : UInt64
    # :nodoc:
    setter received : UInt64

    # Creates a new `DatagramStats` snapshot with all counters initialized to zero by default.
    #
    # ```
    # stats = WebTransport::DatagramStats.new
    # stats.sent # => 0_u64
    # ```
    def initialize(
      @dropped_incoming : UInt64 = 0_u64,
      @expired_outgoing : UInt64 = 0_u64,
      @lost_outgoing : UInt64 = 0_u64,
      @sent : UInt64 = 0_u64,
      @received : UInt64 = 0_u64,
    )
    end
  end

  # W3C `WebTransportConnectionStats` ([spec](https://www.w3.org/TR/webtransport/#dictdef-webtransportconnectionstats)).
  #
  # Snapshot of stream and datagram counters returned by `Session#stats`.
  #
  # ```
  # stats = session.stats
  # puts "bidi opened=#{stats.bidi_streams_opened}, datagrams sent=#{stats.datagrams.sent}"
  # ```
  struct Stats
    # Datagram statistics for the session.
    getter datagrams : DatagramStats
    # :nodoc:
    setter datagrams : DatagramStats

    # Number of locally initiated bidirectional streams opened on this session.
    getter bidi_streams_opened : UInt64
    # :nodoc:
    setter bidi_streams_opened : UInt64

    # Number of peer-initiated bidirectional streams accepted on this session.
    getter bidi_streams_accepted : UInt64
    # :nodoc:
    setter bidi_streams_accepted : UInt64

    # Number of locally initiated unidirectional streams opened on this session.
    getter uni_streams_opened : UInt64
    # :nodoc:
    setter uni_streams_opened : UInt64

    # Number of peer-initiated unidirectional streams accepted on this session.
    getter uni_streams_accepted : UInt64
    # :nodoc:
    setter uni_streams_accepted : UInt64

    # Creates a new `Stats` snapshot with all counters initialized to zero by default.
    #
    # ```
    # stats = WebTransport::Stats.new
    # stats.bidi_streams_opened # => 0_u64
    # ```
    def initialize(
      @datagrams : DatagramStats = DatagramStats.new,
      @bidi_streams_opened : UInt64 = 0_u64,
      @bidi_streams_accepted : UInt64 = 0_u64,
      @uni_streams_opened : UInt64 = 0_u64,
      @uni_streams_accepted : UInt64 = 0_u64,
    )
    end
  end
end
