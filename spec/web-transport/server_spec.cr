require "../spec_helper"

describe WebTransport::Server do
  it "initializes with default SecurityPolicy, empty active_sessions, and started? false" do
    ssl_ctx = OpenSSL::SSL::Context::Server.new
    server = WebTransport::Server.new("127.0.0.1", 0, ssl_ctx)

    server.host.should eq("127.0.0.1")
    server.port.should eq(0)
    server.started?.should be_false
    server.active_sessions.should be_empty
    server.security_policy.allowed_origins.should be_empty
    server.security_policy.allowed_paths.should be_empty
    server.security_policy.require_origin?.should be_false
  end

  it "wires a custom SecurityPolicy and supports both block and #on_session registration" do
    ssl_ctx = OpenSSL::SSL::Context::Server.new
    policy = WebTransport::SecurityPolicy.new(
      allowed_origins: ["https://allowed.example"],
      allowed_paths: ["/wt"],
      require_origin: true
    )

    block_server = WebTransport::Server.new("127.0.0.1", 4433, ssl_ctx, security_policy: policy) do |session|
      session.accept
    end
    block_server.security_policy.should eq(policy)
    block_server.security_policy.require_origin?.should be_true
    block_server.security_policy.allowed_origins.should contain("https://allowed.example")
    block_server.security_policy.allowed_paths.should contain("/wt")
    block_server.active_sessions.should be_empty

    chained_server = WebTransport::Server.new("127.0.0.1", 4434, ssl_ctx, security_policy: policy)
    ret = chained_server.on_session(&.accept)
    ret.should eq(chained_server)
    chained_server.active_sessions.should be_empty
  end

  it "allows idempotent stop and drain_all before listening" do
    ssl_ctx = OpenSSL::SSL::Context::Server.new
    server = WebTransport::Server.new("127.0.0.1", 0, ssl_ctx)

    server.drain_all
    server.stop
    server.stop
    server.active_sessions.should be_empty
    server.started?.should be_false
  end
end
