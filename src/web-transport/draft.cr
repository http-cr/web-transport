module WebTransport
  # The versions of the protocol that are spoken, all of which are drafts. See
  # `Session#draft`.
  enum Draft
    # [draft-ietf-webtrans-http3-02](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-02),
    # which is what browsers use.
    V2 = 2
    # [draft-ietf-webtrans-http3-07](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-07).
    V7 = 7
    # [draft-ietf-webtrans-http3-16](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-16),
    # and 15, which are almost the same as 17.
    V16 = 16
    # [draft-ietf-webtrans-http3-17](https://datatracker.ietf.org/doc/html/draft-ietf-webtrans-http3-17).
    V17 = 17

    # Whether streams are reset reliably, and sessions can have limits of their own.
    #
    # :nodoc:
    def reliable? : Bool
      self >= V16
    end
  end
end
