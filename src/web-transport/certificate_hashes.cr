module WebTransport
  # :nodoc:
  #
  # Trusts certificates because of their SHA-256 hash, whatever their name and
  # issuer, under the conditions of the W3C for `serverCertificateHashes`. They are
  # what makes this safe although there is no way to revoke anything.
  class CertificateHashes
    # The longest time for which a certificate may be valid.
    MAX_VALIDITY = 14.days

    @hashes : Array(Bytes)

    # Raises `ArgumentError` if one of *hashes* has the wrong size.
    def initialize(hashes : Enumerable(Bytes))
      @hashes = hashes.map(&.dup).to_a
      @hashes.each do |hash|
        raise ArgumentError.new("A SHA-256 hash has 32 bytes, not #{hash.size}") unless hash.size == 32
      end
    end

    def empty? : Bool
      @hashes.empty?
    end

    # What is wrong with *certificate*, or nil if it is trusted.
    def objection(certificate : QUIC::Certificate, now : Time = Time.utc) : String?
      if !@hashes.includes?(certificate.fingerprint)
        "it has none of the hashes"
      elsif !version_3?(certificate.der)
        "it is not of version 3"
      elsif !(certificate.public_key_algorithm == "EC" && certificate.public_key_group == "prime256v1")
        "its key is not one of ECDSA with P-256"
      elsif certificate.not_after - certificate.not_before > MAX_VALIDITY
        "it is valid for more than two weeks"
      elsif !(certificate.not_before <= now <= certificate.not_after)
        "it is not valid now"
      end
    end

    def trust?(certificate : QUIC::Certificate) : Bool
      return true unless problem = objection(certificate)
      Log.warn { "The certificate of the server is not trusted: #{problem}" }
      false
    end

    # Whether the certificate says so in its first field: a sequence in a sequence,
    # beginning with an explicitly tagged 2.
    private def version_3?(der : Bytes) : Bool
      content(content(der)).try(&.[0, 5]?) == Bytes[0xa0, 3, 2, 1, 2]
    end

    # What is in the DER sequence at the beginning of *data*.
    private def content(data : Bytes?) : Bytes?
      return unless data && data.size > 1 && data[0] == 0x30
      # Lengths of 128 or more are preceded by their own size.
      data[(data[1] < 0x80 ? 2 : 2 + (data[1] & 0x7f))..]?
    end
  end
end
