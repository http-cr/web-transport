module WebTransport
  # A snapshot of what happened in a `Session`. See `Session#stats`.
  record Stats,
    # How many streams this side has opened.
    streams_opened : UInt64,
    # How many streams of the peer arrived, whether they were accepted or not.
    streams_received : UInt64,
    # How many datagrams were queued to be sent. Some of them may be lost.
    datagrams_sent : UInt64,
    # How many datagrams arrived at the session.
    datagrams_received : UInt64,
    # How many of those were dropped because there were more than
    # `Config#datagram_queue` that the application had not received.
    datagrams_dropped : UInt64,
    # How many of those were older than `Config#datagram_max_age` when it was their
    # turn.
    datagrams_expired : UInt64,
    # How many datagrams arrived, but were dropped before they got to a session, because
    # this side was busy, or because they were for none. Of all sessions of the
    # connection.
    connection_datagrams_dropped : UInt64,
    # Round-trip times and counters of the connection, which other sessions and
    # requests may use too. Nil if it never began.
    connection : QUIC::Stats?
end
