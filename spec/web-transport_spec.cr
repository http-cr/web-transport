require "./spec_helper"

describe WebTransport do
  it "defines a semantic version" do
    WebTransport::VERSION.should match(/^\d+\.\d+\.\d+$/)
  end
end
