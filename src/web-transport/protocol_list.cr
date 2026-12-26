module WebTransport
  # :nodoc:
  #
  # The headers with which client and server agree on an application protocol. They
  # are structured fields (RFC 9651): a list of strings, and one string.
  module ProtocolList
    AVAILABLE = "WT-Available-Protocols"
    SELECTED  = "WT-Protocol"

    private STRING    = /"((?:[ !#-\[\]-~]|\\["\\])*)"/
    private BARE_ITEM = /#{STRING}|:[A-Za-z0-9+\/=]*:|\?[01]|@?-?[0-9]+(?:\.[0-9]+)?|[A-Za-z*][!#$%&'*+\-.^_`|~0-9A-Za-z:\/]*/
    private PARAMETER = /; *[a-z*][a-z0-9_\-.*]*(?:=(?:#{BARE_ITEM}))?/
    private MEMBER    = /#{STRING}(?:#{PARAMETER})*/

    # The strings of a list. Empty if there is anything else in it, since then the
    # header has to be ignored.
    def self.parse(value : String) : Array(String)
      return [] of String unless value.valid_encoding?
      scanner = StringScanner.new(value.strip(' '))
      protocols = [] of String
      return protocols if scanner.eos?
      loop do
        return [] of String unless scanner.scan(MEMBER)
        protocols << scanner[1].gsub(/\\(.)/, "\\1")
        return protocols if scanner.eos?
        return [] of String unless scanner.scan(/[ \t]*,[ \t]*/)
      end
    end

    # The string, or nil if the header has to be ignored.
    def self.parse_item(value : String) : String?
      protocols = parse(value)
      protocols.first if protocols.size == 1
    end

    # Raises `ArgumentError` if a header cannot have one of *protocols*.
    def self.format(protocols : Enumerable(String)) : String
      protocols.join(", ") do |protocol|
        if protocol.empty? || protocol.each_char.any? { |char| !(' ' <= char <= '~') }
          raise ArgumentError.new("Not the name of a protocol: #{protocol.inspect}")
        end
        %("#{protocol.gsub(/["\\]/) { |char| "\\#{char}" }}")
      end
    end
  end
end
