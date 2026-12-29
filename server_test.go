package moor

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/trans/ws"
)

func TestTCPRequestsAndPushes(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{
		Observe: ev.observe,
		Handler: func(ctx context.Context, req *Request) error {
			switch req.Command {
			case 1:
				return req.Reply(append([]byte("echo:"), req.Payload...))
			case 2:
				return errs.New("nope", errs.Code.Attr("NOT_FRIENDS"))
			case 3:
				panic("boom")
			case 4:
				return req.Fail([]byte("custom"))
			case 5:
				if req.Conn.Identity().User != "alice" || req.Conn.Transport() != "tcp" || req.Conn.RemoteAddr() == nil || req.Conn.Since().IsZero() {
					return errors.New("bad conn")
				}
				return req.Reply(nil)
			}
			return errors.New("plain")
		},
	})
	c := connect(t, s, "alice/phone/ios")
	if c.welcome.IdleTimeout != 90000 || c.welcome.Session == "" || c.welcome.Time == 0 {
		t.Fatalf("welcome %+v", c.welcome)
	}
	if e := ev.wait(t, Connected); e.Identity.User != "alice" || e.Identity.Session != c.welcome.Session {
		t.Fatalf("connected event %+v", e)
	}

	c.send(Frame{Kind: KindPing, ID: 9})
	if f := c.recv(); f.Kind != KindPong || f.ID != 9 {
		t.Fatalf("got %+v", f)
	}
	c.send(Frame{Kind: KindRequest, Command: 1, ID: 1, Payload: []byte("hi")})
	if f := c.recv(); f.Kind != KindResponse || f.ID != 1 || f.Command != 1 || string(f.Payload) != "echo:hi" || f.Flags != 0 {
		t.Fatalf("got %+v", f)
	}
	for _, tc := range []struct {
		cmd  uint32
		want string
	}{{2, "NOT_FRIENDS"}, {3, "INTERNAL"}, {4, "custom"}, {6, "INTERNAL"}} {
		c.send(Frame{Kind: KindRequest, Command: tc.cmd, ID: 2})
		if f := c.recv(); f.Kind != KindResponse || f.Flags != FlagError || string(f.Payload) != tc.want {
			t.Fatalf("command %d: got %+v", tc.cmd, f)
		}
	}
	c.send(Frame{Kind: KindRequest, Command: 5, ID: 3})
	if f := c.recv(); f.Flags != 0 || f.ID != 3 {
		t.Fatalf("got %+v", f)
	}
	// A failing request without an ID gets no answer.
	c.send(Frame{Kind: KindRequest, Command: 2})

	if n := s.Push(Frame{Kind: KindPush, Command: 42, Payload: []byte("msg")}, Target{User: "alice"}, Target{User: "alice", Platforms: []string{"ios"}}); n != 1 {
		t.Fatalf("pushed to %d", n)
	}
	if f := c.recv(); f.Kind != KindPush || f.Command != 42 || string(f.Payload) != "msg" {
		t.Fatalf("got %+v", f)
	}
	if n := s.Push(Frame{Kind: KindPush}, Target{User: "alice", Platforms: []string{"android"}}, Target{User: "bob"}); n != 0 {
		t.Fatalf("pushed to %d", n)
	}
	if st := s.Stats(); st.Connections != 1 || st.Pending != 0 {
		t.Fatalf("stats %+v", st)
	}

	c.send(Frame{Kind: KindClose})
	c.expectClose(ReasonNormal)
	if e := ev.wait(t, Disconnected); e.Reason != ReasonNormal || e.Duration <= 0 {
		t.Fatalf("disconnected %+v", e)
	}
	eventually(t, func() bool { return s.Stats().Connections == 0 })
}

func TestUnimplementedAndKick(t *testing.T) {
	s := start(t, &Server{})
	c := connect(t, s, "alice/phone")
	c.send(Frame{Kind: KindRequest, Command: 1, ID: 5})
	if f := c.recv(); f.Flags != FlagError || string(f.Payload) != "UNIMPLEMENTED" {
		t.Fatalf("got %+v", f)
	}
	c.send(Frame{Kind: KindRequest, Command: 1}) // no answer
	if n := s.Kick(150, "banned", Target{User: "alice"}); n != 1 {
		t.Fatalf("kicked %d", n)
	}
	if text := c.expectClose(150); text != "banned" {
		t.Fatalf("text %q", text)
	}
	if n := (&Server{}).Push(Frame{}, Target{User: "x"}); n != 0 {
		t.Fatal("push before start")
	}
}

func TestErrorPayload(t *testing.T) {
	s := start(t, &Server{
		Handler:      func(context.Context, *Request) error { return errors.New("x") },
		ErrorPayload: func(err error) []byte { return []byte("E:" + err.Error()) },
	})
	c := connect(t, s, "alice/phone")
	c.send(Frame{Kind: KindRequest, ID: 1})
	if f := c.recv(); string(f.Payload) != "E:x" {
		t.Fatalf("got %q", f.Payload)
	}
}

func TestAuthRefusals(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{Observe: ev.observe, AuthTimeout: 200 * time.Millisecond, MaxFrameBytes: 64})

	c := dial(t, s)
	c.send(Frame{Kind: KindAuth, Payload: []byte("bad")})
	c.expectClose(ReasonUnauthorized)
	if e := ev.wait(t, Refused); e.Reason != ReasonUnauthorized || e.Err == nil {
		t.Fatalf("refused %+v", e)
	}

	c = dial(t, s)
	c.send(Frame{Kind: KindAuth, Payload: []byte("nodevice")})
	c.expectClose(ReasonUnauthorized)

	c = dial(t, s)
	c.send(Frame{Kind: KindPing})
	c.expectClose(ReasonProtocol)

	c = dial(t, s)
	c.write([]byte{2, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0})
	c.expectClose(ReasonProtocol)

	c = dial(t, s)
	c.send(Frame{Kind: KindAuth, Payload: make([]byte, 65)})
	c.expectClose(ReasonProtocol)

	// Silence until the auth timeout.
	c = dial(t, s)
	if _, err := c.read(5 * time.Second); !errors.Is(err, io.EOF) {
		t.Fatalf("got %v", err)
	}
}

func TestAuthenticatorPanic(t *testing.T) {
	s := start(t, &Server{Auth: AuthFunc(func(context.Context, Handshake) (Identity, error) { panic("auth") })})
	c := dial(t, s)
	c.send(Frame{Kind: KindAuth})
	c.expectClose(ReasonUnauthorized)
}

func TestProtocolErrorsAfterAuth(t *testing.T) {
	s := start(t, &Server{MaxFrameBytes: 16})
	c := connect(t, s, "alice/phone")
	c.send(Frame{Kind: KindRequest, Payload: make([]byte, 17)})
	c.expectClose(ReasonProtocol)

	c = connect(t, s, "bob/phone")
	c.send(Frame{Kind: KindPush})
	c.send(Frame{Kind: KindRequest, ID: 1}) // ignored while closing
	if text := c.expectClose(ReasonProtocol); text != "unexpected push frame" {
		t.Fatalf("text %q", text)
	}
}

func TestPayloadsAcrossReads(t *testing.T) {
	s := start(t, &Server{Handler: func(_ context.Context, req *Request) error { return req.Reply(req.Payload) }})
	c := connect(t, s, "alice/phone")
	// Many frames in one write, then a frame split over several writes.
	var b []byte
	for i := range 50 {
		b = AppendFrame(b, Frame{Kind: KindRequest, ID: uint32(i + 1), Payload: bytes.Repeat([]byte{byte(i)}, i*100)})
	}
	big := AppendFrame(nil, Frame{Kind: KindRequest, ID: 100, Payload: bytes.Repeat([]byte("z"), 40000)})
	go func() {
		c.write(b)
		for i := 0; i < len(big); i += 1000 {
			c.write(big[i:min(i+1000, len(big))])
			time.Sleep(time.Millisecond)
		}
		// A header split in two.
		h := AppendFrame(nil, Frame{Kind: KindRequest, ID: 101, Payload: []byte("end")})
		c.write(h[:5])
		time.Sleep(10 * time.Millisecond)
		c.write(h[5:])
	}()
	for i := range 50 {
		f := c.recv()
		if f.ID != uint32(i+1) || !bytes.Equal(f.Payload, bytes.Repeat([]byte{byte(i)}, i*100)) {
			t.Fatalf("frame %d: id %d len %d", i, f.ID, len(f.Payload))
		}
	}
	if f := c.recv(); f.ID != 100 || len(f.Payload) != 40000 {
		t.Fatalf("big frame: %d %d", f.ID, len(f.Payload))
	}
	if f := c.recv(); f.ID != 101 || string(f.Payload) != "end" {
		t.Fatalf("last frame: %+v", f)
	}
}

func TestWebSocket(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{ListenWS: "127.0.0.1:0", Observe: ev.observe,
		Handler: func(_ context.Context, req *Request) error { return req.Reply(req.Payload) }})
	url := "ws://" + s.WSAddr().String() + "/connect"

	// Credentials in the upgrade request.
	c, _, err := dialWS(t, url, http.Header{"Authorization": {"Bearer alice/desk/macos"}})
	if err != nil {
		t.Fatal(err)
	}
	if f := c.recv(); f.Kind != KindAuthOK || f.ID != 0 {
		t.Fatalf("got %+v", f)
	}
	if e := ev.wait(t, Connected); e.Transport != "ws" || e.Identity.Platform != "macos" {
		t.Fatalf("event %+v", e)
	}
	c.send(Frame{Kind: KindRequest, ID: 3, Payload: []byte("ws")})
	if f := c.recv(); string(f.Payload) != "ws" {
		t.Fatalf("got %+v", f)
	}

	// Credentials in an Auth frame.
	c2, _, err := dialWS(t, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	c2.auth("bob/phone/android")
	s.Kick(ReasonKicked, "bye", Target{User: "bob"})
	c2.expectClose(ReasonKicked)
	var ce *ws.CloseError
	if _, err := c2.read(time.Second); !errors.As(err, &ce) || ce.Code != 4004 || ce.Reason != "bye" {
		t.Fatalf("got %v", err)
	}

	// Refused credentials.
	if _, resp, err := dialWS(t, url, http.Header{"Authorization": {"Bearer bad/x"}}); err == nil || resp == nil || resp.StatusCode != 401 {
		t.Fatalf("got %v %v", resp, err)
	}
	if e := ev.wait(t, Refused); e.Reason != ReasonUnauthorized {
		t.Fatalf("event %+v", e)
	}

	// Text messages break the format.
	c3, _, err := dialWS(t, url+"?token=carol/x", nil)
	if err != nil {
		t.Fatal(err)
	}
	c3.recvKind(KindAuthOK)
	c3.wsc.WriteMessage(ws.Text, []byte("hello"))
	c3.expectClose(ReasonProtocol)
}

type statusErr struct{}

func (statusErr) Error() string   { return "keys unavailable" }
func (statusErr) HTTPStatus() int { return 503 }

func TestWebSocketMounted(t *testing.T) {
	s := start(t, &Server{Auth: AuthFunc(func(ctx context.Context, h Handshake) (Identity, error) {
		if h.Request.URL.Query().Get("down") != "" {
			return Identity{}, statusErr{}
		}
		return tokenAuth(ctx, h)
	})})
	hs := httptest.NewServer(s)
	defer hs.Close()
	url := "ws" + strings.TrimPrefix(hs.URL, "http")
	if _, resp, err := dialWS(t, url+"?down=1", nil); err == nil || resp.StatusCode != 503 {
		t.Fatalf("got %v %v", resp, err)
	}
	// A plain GET is not an upgrade.
	resp, err := http.Get(hs.URL + "?token=a/b")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != 400 {
		t.Fatalf("status %d", resp.StatusCode)
	}
	s.SetReady(false)
	if _, resp, err := dialWS(t, url+"?token=a/b", nil); err == nil || resp.StatusCode != 503 {
		t.Fatalf("got %v %v", resp, err)
	}
	s.SetReady(true)
	c, _, err := dialWS(t, url+"?token=a/b", nil)
	if err != nil {
		t.Fatal(err)
	}
	c.recvKind(KindAuthOK)
}

func TestNotReadyRefusesTCP(t *testing.T) {
	s := start(t, &Server{DrainHint: "10.0.0.2:7000"})
	s.SetReady(false)
	c := dial(t, s)
	c.send(Frame{Kind: KindAuth, Payload: []byte("a/b")})
	if text := c.expectClose(ReasonReconnect); text != "10.0.0.2:7000" {
		t.Fatalf("hint %q", text)
	}
}

func selfSigned(t testing.TB) *tls.Config {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "moor"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)}}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
}

func TestTLS(t *testing.T) {
	var sawTLS atomic.Bool
	s := start(t, &Server{TLSConfig: selfSigned(t), ListenWS: "127.0.0.1:0", Auth: AuthFunc(func(ctx context.Context, h Handshake) (Identity, error) {
		sawTLS.Store(h.TLS != nil)
		return tokenAuth(ctx, h)
	})})
	conn, err := tls.Dial("tcp", s.TCPAddr().String(), &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := &client{t: t, conn: conn, r: bufioReader(conn)}
	c.auth("alice/phone")
	if !sawTLS.Load() {
		t.Fatal("no TLS state")
	}
	c.send(Frame{Kind: KindClose})
	c.expectClose(ReasonNormal)

	d := ws.Dialer{TLSConfig: &tls.Config{InsecureSkipVerify: true}}
	wc, _, err := d.Dial(t.Context(), "wss://"+s.WSAddr().String()+"/?token=bob/x")
	if err != nil {
		t.Fatal(err)
	}
	defer wc.Close()
	w := &client{t: t, wsc: wc}
	w.recvKind(KindAuthOK)

	// A failed TLS handshake.
	raw, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	raw.Write([]byte("not tls at all, not tls at all"))
	raw.SetReadDeadline(time.Now().Add(5 * time.Second))
	io.Copy(io.Discard, raw)
	raw.Close()
}

func TestStartErrors(t *testing.T) {
	ctx := t.Context()
	if err := (&Server{}).Start(ctx); err == nil {
		t.Fatal("started without Auth")
	}
	if err := (&Server{Auth: tokenAuth, Locator: &MemoryLocator{}}).Start(ctx); err == nil {
		t.Fatal("started without Node")
	}
	if err := (&Server{Auth: tokenAuth, TLSConfig: &tls.Config{}}).Start(ctx); err == nil {
		t.Fatal("started TLS without a certificate")
	}
	if err := (&Server{}).Wait(); err == nil {
		t.Fatal("Wait before Start")
	}
	if err := (&Server{}).Shutdown(ctx); err != nil || (&Server{}).Close() != nil {
		t.Fatal("stop before Start")
	}
	s := start(t, &Server{ListenWS: "127.0.0.1:0"})
	if err := s.Start(ctx); err == nil {
		t.Fatal("started twice")
	}
	for _, bad := range []*Server{
		{Auth: tokenAuth, ListenTCP: s.TCPAddr().String()},
		{Auth: tokenAuth, ListenWS: s.WSAddr().String()},
		{Auth: tokenAuth, ListenTCP: "127.0.0.1:0", ListenWS: s.WSAddr().String()},
	} {
		if err := bad.Start(ctx); err == nil {
			t.Fatal("listened on a busy port")
		}
	}
	if err := (&Server{Auth: tokenAuth, Node: "n", Broker: failingBroker{}}).Start(ctx); err == nil {
		t.Fatal("started with a failing broker")
	}
}

func TestServeListener(t *testing.T) {
	s := &Server{Auth: tokenAuth}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Serve(ln); err == nil {
		t.Fatal("served before Start")
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ln, _ = net.Listen("tcp", "127.0.0.1:0")
	served := make(chan error, 1)
	go func() { served <- s.Serve(ln) }()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	c := &client{t: t, conn: conn, r: bufioReader(conn)}
	c.auth("alice/phone")
	if err := s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := <-served; err != nil {
		t.Fatal(err)
	}
	if err := s.Wait(); err != nil {
		t.Fatal(err)
	}
}

// brokenListener fails Accept with a temporary error, then a fatal one.
type brokenListener struct {
	net.Listener
	n atomic.Int32
}

type tempErr struct{}

func (tempErr) Error() string   { return "temporary" }
func (tempErr) Temporary() bool { return true }
func (tempErr) Timeout() bool   { return false }

func (l *brokenListener) Accept() (net.Conn, error) {
	if l.n.Add(1) == 1 {
		return nil, tempErr{}
	}
	return nil, errors.New("listener broke")
}

func TestListenerFailure(t *testing.T) {
	s := &Server{Auth: tokenAuth, Logger: slog.New(slog.DiscardHandler)}
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	defer ln.Close()
	go s.fail(s.Serve(&brokenListener{Listener: ln}))
	if err := s.Wait(); err == nil || err.Error() != "listener broke" {
		t.Fatalf("Wait: %v", err)
	}
	s.Close()
}

func TestIdleAndExpiry(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{IdleTimeout: 300 * time.Millisecond, Observe: ev.observe})
	idle := connect(t, s, "alice/phone")
	if idle.welcome.IdleTimeout != 300 {
		t.Fatalf("welcome %+v", idle.welcome)
	}
	alive := connect(t, s, "bob/phone")
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
				alive.send(Frame{Kind: KindPing})
			}
		}
	})
	idle.expectClose(ReasonIdle)
	expiring := connect(t, s, "carol/phone/ios/100ms")
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(50 * time.Millisecond):
				expiring.write(AppendFrame(nil, Frame{Kind: KindPing}))
			}
		}
	})
	expiring.expectClose(ReasonExpired)
	close(stop)
	wg.Wait()
	eventually(t, func() bool { return s.Stats().Connections == 1 })
}

func TestShutdownDrains(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{DrainRate: 1000, DrainHint: "elsewhere", Observe: ev.observe, ListenWS: "127.0.0.1:0"})
	var clients []*client
	for i := range 20 {
		clients = append(clients, connect(t, s, "user"+string(rune('a'+i))+"/phone"))
	}
	var wg sync.WaitGroup
	for _, c := range clients {
		wg.Go(func() {
			f := c.recvKind(KindClose)
			if reason, text := ParseClose(f.Payload); reason != ReasonReconnect || text != "elsewhere" {
				t.Errorf("closed with %v %q", reason, text)
			}
			c.close()
		})
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	wg.Wait()
	if err := s.Wait(); err != nil {
		t.Fatal(err)
	}
	if n := ev.count(Disconnected); n != 20 {
		t.Fatalf("%d disconnected", n)
	}
	if _, err := net.Dial("tcp", s.TCPAddr().String()); err == nil {
		t.Fatal("still accepting")
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestShutdownDeadlineForcesClose(t *testing.T) {
	s := start(t, &Server{DrainRate: 2})
	var clients []*client
	for i := range 5 {
		clients = append(clients, connect(t, s, "u"+string(rune('a'+i))+"/phone"))
	}
	pending := dial(t, s) // never authenticates
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := s.Wait(); err != nil {
		t.Fatal(err)
	}
	for _, c := range append(clients, pending) {
		for {
			if _, err := c.read(5 * time.Second); err != nil {
				break
			}
		}
	}
}

func TestCloseRemovesRoutes(t *testing.T) {
	loc := &MemoryLocator{}
	s := start(t, &Server{Node: "a", Locator: loc})
	connect(t, s, "alice/phone")
	connect(t, s, "bob/phone")
	if routes, err := loc.Lookup(t.Context(), "alice", "bob"); err != nil || len(routes) != 2 {
		t.Fatalf("routes %+v %v", routes, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	if err := s.Wait(); err != nil {
		t.Fatal(err)
	}
	if routes, err := loc.Lookup(t.Context(), "alice", "bob"); err != nil || len(routes) != 0 {
		t.Fatalf("routes left %+v %v", routes, err)
	}
}

func TestShutdownWaitsForClients(t *testing.T) {
	s := start(t, &Server{})
	c := connect(t, s, "alice/phone")
	c.r = nil // the client ignores the Close frame and keeps the connection
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	if err := s.Shutdown(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown: %v", err)
	}
}

func TestDrainRate(t *testing.T) {
	s := &Server{}
	if r := s.drainRate(context.Background(), 10); r != 1000 {
		t.Fatal(r)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if r := s.drainRate(ctx, 100000); r < 12000 || r > 13000 {
		t.Fatal(r)
	}
	if r := s.drainRate(ctx, 10); r != 100 {
		t.Fatal(r)
	}
	s.DrainRate = 5
	if r := s.drainRate(ctx, 10); r != 5 {
		t.Fatal(r)
	}
}

func TestObservePanic(t *testing.T) {
	s := start(t, &Server{Observe: func(Event) { panic("observer") }, Logger: slog.New(slog.DiscardHandler)})
	c := connect(t, s, "alice/phone")
	c.send(Frame{Kind: KindPing})
	c.recvKind(KindPong)
}

// failingBroker refuses to listen and to publish.
type failingBroker struct{}

func (failingBroker) Publish(context.Context, ...dove.Message) error {
	return errors.New("publish failed")
}
func (failingBroker) Listen(string, string) (dove.Receiver, error) {
	return nil, errors.New("listen failed")
}
func (failingBroker) Close() error { return nil }

func bufioReader(conn net.Conn) *bufio.Reader { return bufio.NewReader(conn) }

func TestAbortCancelsHandler(t *testing.T) {
	started := make(chan *Conn, 1)
	stopped := make(chan error, 1)
	s := start(t, &Server{Handler: func(ctx context.Context, r *Request) error {
		started <- r.Conn
		<-ctx.Done()
		stopped <- ctx.Err()
		return ctx.Err()
	}})
	client := connect(t, s, "bob/phone")
	client.send(Frame{Kind: KindRequest, ID: 1})
	c := <-started
	c.abort(ReasonNormal)
	select {
	case err := <-stopped:
		if err != context.Canceled {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("handler outlived connection")
	}
}

func TestShutdownCancelsBase(t *testing.T) {
	s := start(t, &Server{})
	if err := s.Shutdown(t.Context()); err != nil || s.base.Err() != context.Canceled {
		t.Fatal(err, s.base.Err())
	}
}

func TestStopInterruptsAcceptRetry(t *testing.T) {
	s := &Server{logger: slog.New(slog.DiscardHandler), done: make(chan struct{})}
	close(s.done)
	if err := s.accept(&brokenListener{}); err != nil {
		t.Fatal(err)
	}
}

func TestKickConnectionDoesNotFollowReconnect(t *testing.T) {
	ev := newEvents()
	id := Identity{User: "alice", Device: "phone", Session: "same"}
	s := start(t, &Server{Observe: ev.observe, Auth: AuthFunc(func(context.Context, Handshake) (Identity, error) {
		return id, nil
	})})
	first := connect(t, s, "token")
	old := ev.wait(t, Connected)
	first.send(Frame{Kind: KindClose})
	first.expectClose(ReasonNormal)
	if gone := ev.wait(t, Disconnected); old.Since.IsZero() || !gone.Since.Equal(old.Since) {
		t.Fatal("missing or mismatched connection time")
	}
	next := connect(t, s, "token")
	current := ev.wait(t, Connected)
	if s.KickConnection(ReasonKicked, "stale", old.Identity, old.Since) ||
		s.KickConnection(ReasonKicked, "missing time", id, time.Time{}) ||
		s.KickConnection(ReasonKicked, "missing device", Identity{User: id.User, Session: id.Session}, current.Since) {
		t.Fatal("stale or incomplete selector kicked a new connection")
	}
	next.send(Frame{Kind: KindPing, ID: 2})
	if f := next.recv(); f.Kind != KindPong {
		t.Fatalf("ping: %+v", f)
	}
	if !s.KickConnection(ReasonKicked, "confirmed", current.Identity, current.Since) {
		t.Fatal("current connection not found")
	}
	next.expectClose(ReasonKicked)
}
