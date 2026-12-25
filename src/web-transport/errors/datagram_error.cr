require "./error"

module WebTransport
  # A datagram is too large. See `Session#max_datagram_size`.
  class DatagramError < Error
  end
end
