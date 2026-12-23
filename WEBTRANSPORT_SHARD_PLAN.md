# WebTransport Shard Implementation Plan

## Overview

The WebTransport shard implements the WebTransport protocol, providing bidirectional communication and unreliable datagrams over HTTP/3. This shard offers a WebSocket-like API while leveraging HTTP/3's multiplexing and QUIC's datagram capabilities, with built-in security through the HTTP/3 connection establishment process.

## Core Responsibilities

- WebTransport session establishment over HTTP/3
- Bidirectional stream management with multiplexing
- Unreliable datagram transport
- Origin-based security policy enforcement
- WebSocket-compatible API for easy migration
- Connection lifecycle and error handling

## Dependencies

### Crystal Shards
- **http3**: HTTP/3 protocol for session establishment
- **quic**: Direct access for datagram and stream optimization (optional)

### Crystal Standard Library
- **http**: For request/response handling during session establishment
- **websocket**: For API compatibility patterns

## Architecture

### Layer Structure

```
┌─────────────────────────────────────┐
│    WebTransport Public API         │  (session.cr, stream.cr, datagram.cr)
├─────────────────────────────────────┤
│    Session Management              │  (session_manager.cr, security.cr)
├─────────────────────────────────────┤
│    Stream Multiplexing             │  (bidirectional_stream.cr, stream_pool.cr)
├─────────────────────────────────────┤
│    Datagram Transport              │  (datagram_transport.cr, reliability.cr)
├─────────────────────────────────────┤
│    HTTP/3 Integration              │  (connect_handler.cr, session_negotiation.cr)
├─────────────────────────────────────┤
│      HTTP/3 Shard                  │
└─────────────────────────────────────┘
```

## Interface Design

### Public API (WebSocket-like + Datagrams)

```crystal
require "http3"

module WebTransport
  # WebTransport Session (similar to WebSocket)
  class Session
    include IO
    
    def initialize(uri : URI, headers : HTTP::Headers? = nil)
      @uri = uri
      @headers = headers || HTTP::Headers.new
      @state = State::Connecting
      @streams = {} of UInt64 => BidirectionalStream
      @datagram_handler : (Bytes ->) ? = nil
    end
    
    # Session establishment
    def self.connect(uri : String | URI, headers : HTTP::Headers? = nil) : Session
      session = new(uri, headers)
      session.connect
      session
    end
    
    def connect : Nil
      # Establish HTTP/3 connection if needed
      @http3_client = HTTP3::Client.new(@uri.host.not_nil!, @uri.port || 443)
      
      # Send CONNECT request to establish WebTransport session
      response = @http3_client.request(
        method: "CONNECT",
        path: @uri.path || "/",
        headers: build_connect_headers
      )
      
      if response.status.success?
        @state = State::Connected
        @session_id = extract_session_id(response)
        start_session_handling
      else
        raise WebTransportError.new("Session establishment failed: #{response.status}")
      end
    end
    
    # Stream management (WebSocket-like but with multiplexing)
    def create_bidirectional_stream : BidirectionalStream
      raise WebTransportError.new("Session not connected") unless connected?
      
      # Use underlying QUIC connection to create stream
      quic_stream = @http3_client.connection.open_bidirectional_stream
      wt_stream = BidirectionalStream.new(quic_stream, self)
      @streams[wt_stream.id] = wt_stream
      wt_stream
    end
    
    # Message handling (WebSocket compatibility)
    def send(message : String | Bytes) : Nil
      # Send over default stream or create new stream
      default_stream.send(message)
    end
    
    def on_message(&block : String | Bytes ->)
      @on_message = block
      # Apply to all streams
    end
    
    # Datagram support (WebTransport-specific)
    def send_datagram(data : Bytes) : Nil
      raise WebTransportError.new("Session not connected") unless connected?
      @http3_client.connection.send_datagram(wrap_datagram(data))
    end
    
    def on_datagram(&block : Bytes ->)
      @datagram_handler = block
    end
    
    # State management
    def connected? : Bool
      @state == State::Connected
    end
    
    def close(reason : String? = nil) : Nil
      @streams.each_value(&.close)
      @http3_client.close
      @state = State::Closed
    end
    
    def on_close(&block : String? ->)
      @on_close = block
    end
    
    # Session properties
    getter session_id : String?
    getter origin : String
    
    private enum State
      Connecting
      Connected  
      Closing
      Closed
    end
  end

  # Bidirectional stream with WebTransport framing
  class BidirectionalStream
    include IO
    
    getter id : UInt64
    getter session : Session
    
    def initialize(@quic_stream : QUIC::BidirectionalStream, @session : Session)
      @id = @quic_stream.id.to_u64
      @closed = false
      setup_stream_handling
    end
    
    # Standard IO operations
    def read(slice : Bytes) : Int32
      return 0 if @closed
      @quic_stream.read(slice)
    end
    
    def write(slice : Bytes) : Nil
      raise IO::Error.new("Stream closed") if @closed
      @quic_stream.write(slice)
    end
    
    # Message-based interface (WebSocket-like)
    def send(message : String | Bytes) : Nil
      data = case message
             when String
               message.to_slice
             when Bytes
               message
             end
      
      # Frame the message (WebTransport framing)
      framed_data = frame_message(data)
      write(framed_data)
    end
    
    def receive : String | Bytes | Nil
      return nil if @closed
      
      # Read and deframe message
      if framed_data = read_frame
        deframe_message(framed_data)
      end
    end
    
    def on_message(&block : String | Bytes ->)
      @on_message = block
    end
    
    def close : Nil
      return if @closed
      @closed = true
      @quic_stream.close
    end
    
    def closed? : Bool
      @closed || @quic_stream.finished?
    end
    
    # Stream properties
    def readable? : Bool
      !@closed && @quic_stream.readable?
    end
    
    def writable? : Bool
      !@closed && @quic_stream.writable?
    end
  end

  # Server-side WebTransport handling
  class Server
    def initialize(@http3_server : HTTP3::Server)
      @sessions = {} of String => ServerSession
      setup_connect_handler
    end
    
    # Handle WebTransport CONNECT requests
    def on_session(&block : ServerSession ->)
      @on_session = block
    end
    
    def listen(port : Int32) : Nil
      @http3_server.listen(port)
    end
    
    private def setup_connect_handler
      @http3_server.handler = WebTransportConnectHandler.new do |session|
        @sessions[session.id] = session
        @on_session.try(&.call(session))
      end
    end
  end

  class ServerSession < Session
    getter client_origin : String
    getter request : HTTP3::Request
    
    def initialize(@http3_connection : HTTP3::Connection, @request : HTTP3::Request)
      @client_origin = extract_origin(@request.headers)
      @session_id = generate_session_id
      @state = State::Connected
      @streams = {} of UInt64 => BidirectionalStream
    end
    
    # Server can accept or reject session
    def accept(headers : HTTP::Headers? = nil) : Nil
      response_headers = HTTP::Headers.new
      response_headers["Sec-WebTransport-Http3-Draft"] = "draft02"
      if headers
        headers.each { |key, values| response_headers[key] = values }
      end
      
      @request.response.status = HTTP::Status::OK
      @request.response.headers = response_headers
    end
    
    def reject(status : HTTP::Status = HTTP::Status::FORBIDDEN) : Nil
      @request.response.status = status
    end
  end
end
```

### Advanced Features

```crystal
module WebTransport
  # Datagram transport with reliability options
  class DatagramTransport
    def initialize(@session : Session)
      @sequence_number = 0_u64
      @reliability_layer = ReliabilityLayer.new
    end
    
    def send_reliable_datagram(data : Bytes, max_retries : Int32 = 3) : Nil
      @reliability_layer.send_reliable(@session, data, max_retries)
    end
    
    def send_unreliable_datagram(data : Bytes) : Nil
      @session.send_datagram(data)
    end
    
    def on_reliable_datagram(&block : Bytes ->)
      @reliability_layer.on_reliable_message = block
    end
  end

  # Stream pool for efficient stream management
  class StreamPool
    def initialize(@session : Session, @initial_size : Int32 = 4)
      @available_streams = Channel(BidirectionalStream).new(@initial_size)
      @active_streams = Set(BidirectionalStream).new
      create_initial_streams
    end
    
    def acquire_stream : BidirectionalStream
      select
      when stream = @available_streams.receive
        @active_streams.add(stream)
        stream
      else
        # Create new stream if pool is empty
        new_stream = @session.create_bidirectional_stream
        @active_streams.add(new_stream)
        new_stream
      end
    end
    
    def release_stream(stream : BidirectionalStream) : Nil
      @active_streams.delete(stream)
      if stream.readable? && stream.writable?
        # Reset stream for reuse
        stream.reset_for_reuse
        @available_streams.send(stream)
      else
        stream.close
      end
    end
  end

  # Security policy enforcement
  class SecurityPolicy
    def initialize
      @allowed_origins = Set(String).new
      @allowed_protocols = Set(String).new
    end
    
    def allow_origin(origin : String) : Nil
      @allowed_origins.add(origin)
    end
    
    def allow_protocol(protocol : String) : Nil
      @allowed_protocols.add(protocol)  
    end
    
    def validate_session(request : HTTP3::Request) : Bool
      origin = extract_origin(request.headers)
      protocol = extract_protocol(request.headers)
      
      (@allowed_origins.empty? || @allowed_origins.includes?(origin)) &&
        (@allowed_protocols.empty? || @allowed_protocols.includes?(protocol))
    end
  end
end
```

## Implementation Phases

### Phase 1: Core Session Management (Week 1-2)

**Goal**: Basic WebTransport session establishment

**Tasks**:
1. Implement HTTP/3 CONNECT request handling
2. Create session negotiation protocol
3. Implement basic session lifecycle management
4. Add security policy framework
5. Create basic error handling

**Dependencies**:
- HTTP/3 shard must support CONNECT method properly
- HTTP/3 must expose underlying QUIC connection

**Deliverables**:
- Working session establishment
- Basic security validation
- Session lifecycle management

### Phase 2: Bidirectional Streams (Week 3-4)

**Goal**: Complete stream multiplexing functionality

**Tasks**:
1. Implement BidirectionalStream wrapper around QUIC streams
2. Create stream framing protocol
3. Add message-based API
4. Implement stream pool management
5. Create stream event handling

**Deliverables**:
- Multiple concurrent streams working
- Message-based communication
- Stream lifecycle management

### Phase 3: Datagram Support (Week 5-6)

**Goal**: Unreliable datagram transport

**Tasks**:
1. Implement datagram framing over QUIC datagrams
2. Create datagram routing by session
3. Add reliability layer (optional)
4. Implement datagram flow control
5. Create monitoring and statistics

**Critical Dependencies**:
- QUIC shard must expose datagram functionality
- HTTP/3 must support datagram routing

**Deliverables**:
- Unreliable datagram transport working
- Optional reliability layer
- Datagram performance optimization

### Phase 4: Client API (Week 7-8)

**Goal**: Complete client-side WebTransport API

**Tasks**:
1. Implement high-level client session API
2. Add connection pooling and reuse
3. Create WebSocket migration helpers
4. Add automatic reconnection logic
5. Implement comprehensive error handling

**Deliverables**:
- Client API compatible with WebSocket patterns
- Connection pooling working
- Migration utilities from WebSocket

### Phase 5: Server Implementation (Week 9-10)

**Goal**: Complete server-side WebTransport support

**Tasks**:
1. Implement server session handling
2. Create origin policy enforcement
3. Add load balancing support
4. Implement server-side stream management
5. Create server monitoring APIs

**Deliverables**:
- Server accepting WebTransport sessions
- Security policy enforcement
- Multi-session handling

### Phase 6: Production Features (Week 11-12)

**Goal**: Production-ready implementation

**Tasks**:
1. Performance optimization and profiling
2. Comprehensive security hardening
3. Extensive error handling and recovery
4. Load testing and scalability
5. Documentation and examples

**Deliverables**:
- Production-ready performance
- Security audit passed
- Comprehensive documentation

## Critical Design Decisions

### Session Establishment Protocol

**Challenge**: Secure session establishment over HTTP/3

**Solution**:
```crystal
private def build_connect_headers : HTTP::Headers
  headers = HTTP::Headers.new
  headers["Host"] = @uri.host.not_nil!
  headers[":method"] = "CONNECT"
  headers[":protocol"] = "webtransport"  
  headers[":scheme"] = "https"
  headers[":path"] = @uri.path || "/"
  headers["Origin"] = @uri.origin
  headers["Sec-WebTransport-Http3-Draft"] = "draft02"
  headers.merge!(@headers) if @headers
  headers
end
```

### Stream vs Datagram Routing

**Challenge**: Route streams and datagrams to correct sessions

**Solution**:
```crystal
class SessionManager
  def initialize(@http3_connection : HTTP3::Connection)
    @sessions = {} of String => Session
    setup_routing
  end
  
  private def setup_routing
    @http3_connection.on_stream do |stream|
      if session_id = extract_session_id_from_stream(stream)
        if session = @sessions[session_id]?
          session.handle_new_stream(stream)
        end
      end
    end
    
    @http3_connection.on_datagram do |datagram|
      if session_id = extract_session_id_from_datagram(datagram)
        if session = @sessions[session_id]?
          session.handle_datagram(datagram)
        end
      end
    end
  end
end
```

### Security Model Integration

**Challenge**: Enforce origin policy and authentication

**Solution**:
```crystal
class SecurityValidator
  def validate_connect_request(request : HTTP3::Request) : ValidationResult
    origin = request.headers["Origin"]?
    return ValidationResult.new(false, "Missing origin") unless origin
    
    # Validate origin against policy
    unless allowed_origin?(origin)
      return ValidationResult.new(false, "Origin not allowed")
    end
    
    # Validate protocol version
    protocol_version = request.headers["Sec-WebTransport-Http3-Draft"]?
    unless supported_protocol?(protocol_version)
      return ValidationResult.new(false, "Unsupported protocol version")
    end
    
    ValidationResult.new(true, nil)
  end
end
```

### Stream Multiplexing Strategy

**Challenge**: Efficient stream management with proper cleanup

**Solution**:
- Use stream pools for common use cases
- Implement automatic stream cleanup
- Provide both message-based and streaming APIs
- Handle backpressure at session level

## Testing Strategy

### Unit Tests
- Session establishment protocol
- Stream framing and deframing
- Datagram routing
- Security policy validation
- Error handling scenarios

### Integration Tests
- End-to-end session establishment
- Multiple concurrent streams
- Datagram reliability
- Connection migration scenarios
- Server load handling

### Compatibility Tests
- WebSocket migration scenarios
- Browser compatibility (via test server)
- HTTP/3 server compatibility
- Real-time application performance

### Security Tests
- Origin policy enforcement
- Session hijacking prevention
- DOS attack resistance
- Certificate validation

## Success Criteria

1. **WebSocket Compatibility**: Easy migration path from WebSocket
2. **Performance**: <5% overhead vs raw QUIC streams for streams
3. **Reliability**: Datagram delivery rates match QUIC expectations
4. **Security**: Pass security audit for origin policy enforcement
5. **Scalability**: Handle 1000+ concurrent sessions per server
6. **Standards Compliance**: Compatible with WebTransport draft specifications

## Risk Mitigation

### Risk: WebTransport Standards Evolution
**Mitigation**: Implement behind feature flags, version negotiation support

### Risk: Security Policy Complexity
**Mitigation**: Conservative defaults, extensive security testing

### Risk: Performance Overhead
**Mitigation**: Direct QUIC access where needed, optimization profiling

### Risk: HTTP/3 Integration Issues
**Mitigation**: Close coordination with HTTP/3 shard development

## Dependencies from Other Shards

### From HTTP/3 Shard:
- CONNECT method support for session establishment
- Access to underlying QUIC connection for direct stream/datagram access
- Request/response handling during handshake
- Connection lifecycle notifications
- Security context (TLS certificates, origin validation)

### From QUIC Shard (Indirect via HTTP/3):
- Bidirectional stream creation and management
- Datagram frame support
- Connection properties (migration, etc.)
- Stream event notifications
- Connection error handling

### Integration Pattern:

```crystal
# WebTransport uses HTTP/3 for establishment, then direct QUIC access

# 1. Session establishment via HTTP/3
http3_client = HTTP3::Client.new("example.com", 443)
connect_response = http3_client.request("CONNECT", "/webtransport", headers)

# 2. Extract underlying QUIC connection
quic_connection = http3_client.connection

# 3. Create WebTransport session using both layers  
session = WebTransport::Session.new(
  http3_connection: http3_client,
  quic_connection: quic_connection,
  session_id: extract_session_id(connect_response)
)

# 4. Use QUIC directly for performance-critical operations
stream = quic_connection.open_bidirectional_stream
datagram = quic_connection.create_datagram(session.datagram_context)
```

This design provides the security benefits of HTTP/3 establishment while enabling direct QUIC access for optimal performance in data transfer scenarios.