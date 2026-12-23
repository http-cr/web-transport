module WebTransport
  # W3C `WebTransportDatagramStats` (https://www.w3.org/TR/webtransport/#dictdef-webtransportdatagramstats).
  struct DatagramStats
    property dropped_incoming : UInt64 = 0_u64
    property expired_outgoing : UInt64 = 0_u64
    property lost_outgoing : UInt64 = 0_u64
    property sent : UInt64 = 0_u64
    property received : UInt64 = 0_u64
  end

  # W3C `WebTransportConnectionStats` (https://www.w3.org/TR/webtransport/#dictdef-webtransportconnectionstats).
  struct Stats
    property datagrams : DatagramStats = DatagramStats.new
    property bidi_streams_opened : UInt64 = 0_u64
    property bidi_streams_accepted : UInt64 = 0_u64
    property uni_streams_opened : UInt64 = 0_u64
    property uni_streams_accepted : UInt64 = 0_u64
  end
end
