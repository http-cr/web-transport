require "spec"
require "../src/web-transport"

class SpecMockQUICStream
  include HTTP3::StreamProtocol

  getter id : UInt64
  getter written : IO::Memory
  getter? finished_writing : Bool = false
  getter? finished_reading : Bool = true
  getter closed_error_code : UInt64? = nil

  def initialize(@id : UInt64 = 0_u64, @finished_reading : Bool = true)
    @written = IO::Memory.new
  end

  def write(data : Bytes)
    @written.write(data)
  end

  def write(data : Bytes, fin : Bool)
    @written.write(data)
    @finished_writing = true if fin
  end

  def read(buffer : Bytes) : Int32
    0
  end

  def finish
    @finished_writing = true
  end

  def close(error_code : UInt64)
    @closed_error_code = error_code
    @finished_writing = true
    @finished_reading = true
  end
end

class SpecMockQUICSession
  include HTTP3::SessionProtocol

  getter sent_datagrams : Array(Bytes) = [] of Bytes
  getter? closed : Bool = false
  @next_stream_id : UInt64 = 4_u64

  def open_stream(kind : Symbol)
    id = @next_stream_id
    @next_stream_id += 4_u64
    SpecMockQUICStream.new(id)
  end

  def close(error_code : UInt64 = 0_u64)
    @closed = true
  end

  def send_datagram(data : Bytes)
    @sent_datagrams << data.dup
  end

  def handshake_completed? : Bool
    false
  end

  def shutdown_gracefully(drain_timeout : Time::Span = 5.seconds, &) : Nil
    yield
    @closed = true
  end

  def shutdown_gracefully(drain_timeout : Time::Span = 5.seconds) : Nil
    @closed = true
  end
end

def build_mock_h3_wt_session(
  stream_id : UInt64 = 0_u64,
  path : String = "/wt",
  headers : HTTP::Headers = HTTP::Headers.new,
  role : HTTP3::Connection::Role = HTTP3::Connection::Role::Client,
) : {HTTP3::WebTransportSession, SpecMockQUICSession, SpecMockQUICStream}
  mock_quic_session = SpecMockQUICSession.new
  mock_quic_stream = SpecMockQUICStream.new(stream_id, finished_reading: true)
  h3_conn = HTTP3::Connection.new(mock_quic_session, role)
  h3_stream = HTTP3::Stream.new(h3_conn, mock_quic_stream)
  h3_wt = HTTP3::WebTransportSession.new(h3_stream, path, headers)
  {h3_wt, mock_quic_session, mock_quic_stream}
end
