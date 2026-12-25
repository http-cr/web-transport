require "../spec_helper"

describe WebTransport::ProtocolList do
  {
    %("a")                       => ["a"],
    %("a", "b")                  => ["a", "b"],
    %(  "a"  ,\t"b"  )           => ["a", "b"],
    %("a b,c")                   => ["a b,c"],
    %("\\"\\\\")                 => [%("\\)],
    %("a";q=1;x;y="z";w=?1, "b") => ["a", "b"],
    %("a"; q=1.5)                => ["a"],
    %("a", "a")                  => ["a", "a"],
    %("")                        => [""],
    ""                           => [] of String,
    # The header has to be ignored if there is anything wrong.
    %(a)         => [] of String,
    %("a", b)    => [] of String,
    %("a",)      => [] of String,
    %("a" "b")   => [] of String,
    %("a)        => [] of String,
    %("\\a")     => [] of String,
    %("ü")       => [] of String,
    %(("a" "b")) => [] of String,
    %("a", 1)    => [] of String,
    %("a";)      => [] of String,
    %("a";Q=1)   => [] of String,
  }.each do |value, protocols|
    it("parses #{value.inspect}") { WebTransport::ProtocolList.parse(value).should eq protocols }
  end

  it "parses a single one" do
    WebTransport::ProtocolList.parse_item(%("a";x=1)).should eq "a"
    { %("a", "b"), "a", "" }.each { |value| WebTransport::ProtocolList.parse_item(value).should be_nil }
  end

  it "formats what it can parse" do
    protocols = {"a", "b c", %("quoted\\"), "~,;"}
    WebTransport::ProtocolList.format({"a", %(b"\\)}).should eq %("a", "b\\"\\\\")
    WebTransport::ProtocolList.parse(WebTransport::ProtocolList.format(protocols)).should eq protocols.to_a
  end

  it "does not take forever for hostile headers" do
    value = %("a";) + "a=" * 50_000
    WebTransport::ProtocolList.parse(value).should be_empty
    WebTransport::ProtocolList.parse(%("#{"\\" * 60_000})).should be_empty
    WebTransport::ProtocolList.parse(Array.new(10_000, %("a")).join(",")).size.should eq 10_000
  end
end
