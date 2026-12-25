module WebTransport
  # Base class of the errors of this shard. They are `IO::Error`s, because a
  # `Stream` is an `IO`.
  #
  # Wrong arguments raise `ArgumentError`, and timeouts `IO::TimeoutError`. When
  # there is no connection to begin with, `Client#connect` raises a
  # `QUIC::ConnectionError`, or `QUIC::CertificateError` if the server is not
  # trusted.
  class Error < IO::Error
  end
end
