module WebTransport
  # Connects to a server, for any number of sessions that share one connection.
  #
  # ```
  # client = WebTransport::Client.new("https://localhost:4433")
  # chat = client.connect("/chat")
  # game = client.connect("/game", protocols: {"v2", "v1"})
  # client.close
  # ```
  #
  # For a single session, `WebTransport.connect` is simpler.
  #
  # Sessions that share a connection also share its limits. How many streams the peer may
  # open is one of them, so a session that does not take or end its streams can hold up the
  # others, unless `Config#session_streams_bidi`, `Config#session_streams_uni` and
  # `Config#session_window` are smaller.
  #
  # If the connection ends, the next session gets a new one. That a server has disappeared
  # without a word, because its machine was restarted, for example, is noticed when a
  # session is not accepted within `Config#connect_timeout`, or otherwise after
  # `QUIC::Config#idle_timeout`. A server that has the same `QUIC::Config#secret` as before
  # tells its clients at once.
  #
  # ### Which servers are trusted
  #
  # By default the certificate of the server has to be for the host, and issued by an
  # authority that the system trusts. To trust another one, pass a TLS context, which
  # can have other uses too, but must not be changed while it is in use.
  #
  # To trust particular certificates instead, whatever their name and issuer, pass their
  # *certificate_hashes*. This is `serverCertificateHashes` of browsers: SHA-256 hashes of
  # the DER encoding. As with browsers, the certificate must be valid now, for no more
  # than two weeks in total, and have a key of ECDSA with P-256.
  #
  # ```
  # hash = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08".hexbytes
  # client = WebTransport::Client.new("https://localhost:4433", certificate_hashes: {hash})
  # ```
  class Client
    getter config : Config

    @authority : String
    @extension : Extension
    @http3 : HTTP3::Client

    # Only the host and port of *url* matter.
    #
    # Raises `ArgumentError` if *url* is not one of `https`, or has a fragment, or a hash
    # has the wrong size.
    def initialize(url : String | URI, tls : OpenSSL::SSL::Context::Client? = nil, *, certificate_hashes : Enumerable(Bytes) = [] of Bytes,
                   config : Config = Config.new)
      uri = Client.parse(url)
      @config = config.dup
      @authority = uri.authority || ""
      @extension = Extension.new(@config)
      hashes = CertificateHashes.new(certificate_hashes)
      verifier = ->(certificate : QUIC::Certificate) { hashes.trust?(certificate) } unless hashes.empty?
      @http3 = HTTP3::Client.new(uri, tls || true, config: @config.http3, extensions: {@extension}, verify_certificate: verifier)
      @http3.connect_timeout = @config.connect_timeout
    end

    # :nodoc:
    def self.parse(url : String | URI) : URI
      uri = url.is_a?(URI) ? url : URI.parse(url)
      raise ArgumentError.new("Not an https URL: #{url}") unless uri.scheme == "https" && uri.host.presence
      raise ArgumentError.new("URL with a fragment: #{url}") if uri.fragment
      raise ArgumentError.new("URL with a user: #{url}") if uri.user || uri.password
      uri
    end

    # Requests a session for *resource*, which is a path and maybe a query, and returns
    # it when the server has accepted. Connects if there is no connection yet. The session
    # has to be closed.
    #
    # *origin* is what a browser would send, and *headers* are any others. *protocols* are
    # those of the application that the server can choose from, best first; see
    # `Session#protocol`, which is nil if it did not.
    #
    # Raises `SessionRefused` if the server does not want the session, `Error` if it does
    # not support WebTransport or allows no further session, `IO::TimeoutError` if it takes
    # longer than `Config#connect_timeout`, `QUIC::CertificateError` if the server is not
    # trusted, another `QUIC::ConnectionError` if there is no connection, and
    # `Socket::Error` if the host has no address. If the client is closed meanwhile, it
    # raises `SessionClosed`, or another error if there was no request yet. All of them are
    # `IO::Error`s.
    def connect(resource : String = "/", *, origin : String? = nil, headers : HTTP::Headers = HTTP::Headers.new,
                protocols : Enumerable(String) = [] of String) : Session
      request(resource, origin, headers, protocols, dedicated: false)
    end

    # If *dedicated*, the connection ends together with the session.
    #
    # :nodoc:
    def request(resource, origin, headers, protocols, *, dedicated : Bool) : Session
      deadline = Time.instant + config.connect_timeout
      headers = headers.dup
      headers["Origin"] = origin if origin
      headers[ProtocolList::AVAILABLE] = ProtocolList.format(protocols) unless protocols.empty?
      @http3.connection.extension(Extension::Handler).connect(@authority, resource, headers, protocols, deadline, dedicated)
    end

    # Same, but passes the session to the block, and closes it at the end.
    def connect(resource : String = "/", *, origin : String? = nil, headers : HTTP::Headers = HTTP::Headers.new,
                protocols : Enumerable(String) = [] of String, & : Session -> T) : T forall T
      session = connect(resource, origin: origin, headers: headers, protocols: protocols)
      begin
        yield session
      ensure
        session.close
      end
    end

    # The sessions that are not over.
    def sessions : Array(Session)
      @extension.sessions
    end

    # Closes all sessions, and then the connection. Whoever waits for a session gets
    # an error. The client can be used again after that.
    def close : Nil
      WaitGroup.wait do |group|
        @extension.all_sessions.each { |session| group.spawn { session.close } }
      end
      @http3.close
    end
  end

  # Requests a session at *url*, on a connection of its own, which ends together with the
  # session. The session has to be closed. See `Client.new` and `Client#connect` for the
  # arguments and errors.
  #
  # ```
  # session = WebTransport.connect("https://localhost:4433/chat?room=1")
  # session.close(code: 1_u32, reason: "bye")
  # ```
  def self.connect(url : String | URI, tls : OpenSSL::SSL::Context::Client? = nil, *, certificate_hashes : Enumerable(Bytes) = [] of Bytes,
                   config : Config = Config.new, origin : String? = nil, headers : HTTP::Headers = HTTP::Headers.new,
                   protocols : Enumerable(String) = [] of String) : Session
    client = Client.new(url, tls, certificate_hashes: certificate_hashes, config: config)
    client.request(Client.parse(url).request_target, origin, headers, protocols, dedicated: true)
  rescue error
    client.try(&.close)
    raise error
  end

  # Same, but passes the session to the block, and closes it at the end.
  def self.connect(url : String | URI, tls : OpenSSL::SSL::Context::Client? = nil, *, certificate_hashes : Enumerable(Bytes) = [] of Bytes,
                   config : Config = Config.new, origin : String? = nil, headers : HTTP::Headers = HTTP::Headers.new,
                   protocols : Enumerable(String) = [] of String, & : Session -> T) : T forall T
    session = connect(url, tls, certificate_hashes: certificate_hashes, config: config, origin: origin, headers: headers, protocols: protocols)
    begin
      yield session
    ensure
      session.close
    end
  end
end
