// The webtransport-go half of the interoperability test, for the newer drafts; see
// tools/support/service.cr.
//
//	interop_go server HOST PORT CERTIFICATE KEY
//	interop_go client HOST PORT CA_CERTIFICATE
//
// The client ends with an error at the first check that fails.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"github.com/quic-go/webtransport-go"
)

// Small enough to be reached all the time.
var limits = &webtransport.Config{MaxIncomingStreams: 8, MaxIncomingUniStreams: 8, MaxIncomingData: 50_000}

func quicConfig() *quic.Config {
	return &quic.Config{EnableDatagrams: true, EnableStreamResetPartialDelivery: true, RequireStreamCreditRelease: true}
}

// The server

func serve(address, certificate, key string) error {
	pair, err := tls.LoadX509KeyPair(certificate, key)
	if err != nil {
		return err
	}
	mux := http.NewServeMux()
	h3 := &http3.Server{
		TLSConfig:  http3.ConfigureTLSConfig(&tls.Config{Certificates: []tls.Certificate{pair}}),
		QUICConfig: quicConfig(),
		Handler:    mux,
	}
	server := &webtransport.Server{H3: h3, Config: limits, ApplicationProtocols: []string{"two"}}
	handle := func(path string, use func(*http.Request, *webtransport.Session)) {
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			session, err := server.Upgrade(w, r)
			if err != nil {
				log.Print(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			go use(r, session)
		})
	}
	handle("/echo", echo)
	handle("/greet", greet)
	handle("/close", func(_ *http.Request, session *webtransport.Session) {
		if _, err := session.AcceptStream(context.Background()); err == nil {
			session.CloseWithError(7, "bye")
		}
	})
	conn, err := net.ListenPacket("udp", address)
	if err != nil {
		return err
	}
	fmt.Println("READY")
	return server.Serve(conn)
}

func echo(_ *http.Request, session *webtransport.Session) {
	ctx := session.Context()
	go func() {
		for {
			datagram, err := session.ReceiveDatagram(ctx)
			if err != nil {
				return
			}
			session.SendDatagram(datagram)
		}
	}()
	go func() {
		for {
			stream, err := session.AcceptUniStream(ctx)
			if err != nil {
				return
			}
			go func() {
				data, err := io.ReadAll(stream)
				if err != nil {
					return
				}
				if reply, err := session.OpenUniStreamSync(ctx); err == nil {
					reply.Write(data)
					reply.Close()
				}
			}()
		}
	}()
	for {
		stream, err := session.AcceptStream(ctx)
		if err != nil {
			return
		}
		go func() {
			_, err := io.Copy(stream, stream)
			if reset, ok := errors.AsType[*webtransport.StreamError](err); ok {
				stream.CancelWrite(reset.ErrorCode)
				stream.CancelRead(reset.ErrorCode)
			}
			stream.Close()
		}()
	}
}

func greet(_ *http.Request, session *webtransport.Session) {
	ctx := session.Context()
	for index := range 10 {
		if stream, err := session.OpenUniStreamSync(ctx); err == nil {
			fmt.Fprintf(stream, "uni %d", index)
			stream.Close()
		}
		if stream, err := session.OpenStreamSync(ctx); err == nil {
			fmt.Fprintf(stream, "bidi %d", index)
			stream.Close()
			go io.Copy(io.Discard, stream)
		}
	}
}

// The client

func check(what string, passed bool) {
	if !passed {
		log.Fatalf("FAILED: %s", what)
	}
	fmt.Println("ok: " + what)
}

func must[T any](value T, err error) T {
	if err != nil {
		log.Fatal(err)
	}
	return value
}

type client struct {
	url  string
	conn *webtransport.ClientConn
	ctx  context.Context
}

func (c *client) connect(path string) *webtransport.Session {
	_, session, err := c.conn.Dial(c.ctx, c.url+path, nil)
	return must(session, err)
}

// Whether a stream returns what is written to it.
func (c *client) echo(session *webtransport.Session, data []byte) bool {
	stream := must(session.OpenStreamSync(c.ctx))
	go func() {
		stream.Write(data)
		stream.Close()
	}()
	return bytes.Equal(must(io.ReadAll(stream)), data)
}

func (c *client) readUni(session *webtransport.Session) (string, error) {
	data, err := io.ReadAll(must(session.AcceptUniStream(c.ctx)))
	return string(data), err
}

func random(size int) []byte {
	data := make([]byte, size)
	rand.Read(data)
	return data
}

func hasCode(err error, code webtransport.StreamErrorCode) bool {
	reset, ok := errors.AsType[*webtransport.StreamError](err)
	return ok && reset.Remote && reset.ErrorCode == code
}

func (c *client) use() {
	session := c.connect("/echo?name=go")
	check("application protocol", session.SessionState().ApplicationProtocol == "two")
	check("bidirectional stream", c.echo(session, []byte("hello")))
	one := must(session.OpenUniStreamSync(c.ctx))
	one.Write([]byte("one way"))
	one.Close()
	check("unidirectional stream", must(c.readUni(session)) == "one way")
	session.SendDatagram([]byte("datagram"))
	check("datagram", string(must(session.ReceiveDatagram(c.ctx))) == "datagram")

	passed := true
	for index := range 300 {
		passed = passed && c.echo(session, fmt.Append(nil, index))
	}
	check("300 streams after each other", passed)
	results := make(chan bool)
	for range 100 {
		go func() { results <- c.echo(session, random(5000)) }()
	}
	for range 100 {
		passed = <-results && passed
	}
	check("100 streams at a time", passed)
	check("5 MB", c.echo(session, random(5_000_000)))

	stream := must(session.OpenStreamSync(c.ctx))
	stream.Write([]byte("x"))
	io.ReadFull(stream, make([]byte, 1))
	stream.CancelWrite(1234)
	_, err := io.ReadAll(stream)
	check("reset", hasCode(err, 1234))

	stream = must(session.OpenStreamSync(c.ctx))
	stream.Write([]byte("x"))
	io.ReadFull(stream, make([]byte, 1))
	stream.CancelRead(99)
	for err = nil; err == nil; time.Sleep(time.Millisecond) {
		// Until the server stops reading, too.
		_, err = stream.Write([]byte("y"))
	}
	check("stop sending", must(c.readUni(session)) == "stopped with 99")

	// The server answers each with a stream that it resets. None may get lost, in either
	// direction, and all that was sent before counts.
	go func() {
		for index := range 200 {
			stream := must(session.OpenUniStreamSync(c.ctx))
			if index%2 == 0 {
				stream.Write(random(index * 10))
			}
			stream.CancelWrite(5)
		}
	}()
	for range 200 {
		_, err := c.readUni(session)
		passed = hasCode(err, 0) && passed
	}
	check("200 streams that are reset at once", passed)
	check("1 MB after that", c.echo(session, random(1_000_000)))

	session.CloseWithError(4_000_000_000, "tschüß")
	other := c.connect("/closed?of=go")
	check("close by the client", must(c.readUni(other)) == "4000000000 tschüß")
	other.CloseWithError(0, "")

	session = c.connect("/close?code=7&reason=bye")
	must(must(session.OpenStreamSync(c.ctx)).Write([]byte("x")))
	_, err = session.AcceptStream(c.ctx)
	closed, ok := errors.AsType[*webtransport.SessionError](err)
	check("close by the server", ok && closed.Remote && closed.ErrorCode == 7 && closed.Message == "bye")
}

func (c *client) useSeveral() {
	session := c.connect("/greet")
	var texts []string
	for range 10 {
		texts = append(texts, must(c.readUni(session)))
		stream := must(session.AcceptStream(c.ctx))
		texts = append(texts, string(must(io.ReadAll(stream))))
		stream.Close()
	}
	var expected []string
	for index := range 10 {
		expected = append(expected, fmt.Sprintf("uni %d", index), fmt.Sprintf("bidi %d", index))
	}
	slices.Sort(texts)
	slices.Sort(expected)
	check("streams of the server right after accepting", slices.Equal(texts, expected))
	session.CloseWithError(0, "")

	// One takes nothing, and must not hold up the others.
	stuck := c.connect("/bytes?size=10000000")
	var group sync.WaitGroup
	passed := make(chan bool, 10)
	for range 10 {
		group.Go(func() { passed <- c.echo(c.connect("/echo"), random(100_000)) })
	}
	group.Wait()
	close(passed)
	all := true
	for result := range passed {
		all = result && all
	}
	check("10 sessions beside one that is stuck", all)
	data := must(c.readUni(stuck))
	check("the rest of that", len(data) == 10_000_000)
}

func run(address, authority string) {
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(must(os.ReadFile(authority))) {
		log.Fatal("no certificate in " + authority)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	config := &tls.Config{RootCAs: pool, NextProtos: []string{http3.NextProtoH3}}
	conn := must(quic.DialAddr(ctx, address, config, quicConfig()))
	transport := &webtransport.Transport{Config: limits, ApplicationProtocols: []string{"one", "two"}}
	c := &client{"https://" + address, must(transport.NewClientConn(conn)), ctx}
	c.use()
	c.useSeveral()
	conn.CloseWithError(0x100, "")
	fmt.Println("PASSED")
}

func main() {
	log.SetFlags(0)
	switch {
	case len(os.Args) == 6 && os.Args[1] == "server":
		log.Fatal(serve(net.JoinHostPort(os.Args[2], os.Args[3]), os.Args[4], os.Args[5]))
	case len(os.Args) == 5 && os.Args[1] == "client":
		run(net.JoinHostPort(os.Args[2], os.Args[3]), os.Args[4])
	default:
		log.Fatal("usage: interop_go server HOST PORT CERTIFICATE KEY\n       interop_go client HOST PORT CA_CERTIFICATE")
	}
}
