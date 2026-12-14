package moor

import (
	"bufio"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/trans/ws"
)

// tokenAuth accepts "user/device/platform" credentials, from an Auth frame
// or a WebSocket Authorization header. "bad" fails.
var tokenAuth = AuthFunc(func(_ context.Context, h Handshake) (Identity, error) {
	token := string(h.Credentials)
	if h.Request != nil && h.Credentials == nil {
		token = strings.TrimPrefix(h.Request.Header.Get("Authorization"), "Bearer ")
		if token == "" {
			token = h.Request.URL.Query().Get("token")
		}
		if token == "" {
			return Identity{}, ErrNoCredentials
		}
	}
	parts := strings.Split(token, "/")
	if len(parts) < 2 || parts[0] == "bad" {
		return Identity{}, errors.New("bad token")
	}
	id := Identity{User: parts[0], Device: parts[1]}
	if len(parts) > 2 {
		id.Platform = parts[2]
	}
	if len(parts) > 3 {
		d, err := time.ParseDuration(parts[3])
		if err != nil {
			return Identity{}, err
		}
		id.Expires = time.Now().Add(d)
	}
	return id, nil
})

// events records Observe events.
type events struct {
	mu   sync.Mutex
	list []Event
	ch   chan Event
}

func newEvents() *events { return &events{ch: make(chan Event, 100000)} }

func (e *events) observe(ev Event) {
	e.mu.Lock()
	e.list = append(e.list, ev)
	e.mu.Unlock()
	e.ch <- ev
}

// wait returns the next event of kind.
func (e *events) wait(t testing.TB, kind EventKind) Event {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev := <-e.ch:
			if ev.Kind == kind {
				return ev
			}
		case <-timeout:
			t.Fatalf("no %v event", kind)
		}
	}
}

func (e *events) count(kind EventKind) int {
	e.mu.Lock()
	defer e.mu.Unlock()
	n := 0
	for _, ev := range e.list {
		if ev.Kind == kind {
			n++
		}
	}
	return n
}

// start starts s with a TCP listener on loopback and stops it at cleanup.
func start(t testing.TB, s *Server) *Server {
	t.Helper()
	if s.Auth == nil {
		s.Auth = tokenAuth
	}
	if s.Logger == nil {
		s.Logger = slog.New(slog.DiscardHandler)
	}
	if s.ListenTCP == "" {
		s.ListenTCP = "127.0.0.1:0"
	}
	if err := s.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close(); s.Wait() })
	return s
}

// client is a test client over TCP or WebSocket.
type client struct {
	t       testing.TB
	conn    net.Conn
	r       *bufio.Reader
	wsc     *ws.Conn
	welcome Welcome
}

func dial(t testing.TB, s *Server) *client {
	t.Helper()
	conn, err := net.Dial("tcp", s.TCPAddr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	return &client{t: t, conn: conn, r: bufio.NewReader(conn)}
}

// connect dials s and authenticates with token.
func connect(t testing.TB, s *Server, token string) *client {
	t.Helper()
	c := dial(t, s)
	c.auth(token)
	return c
}

func (c *client) auth(token string) {
	c.t.Helper()
	c.send(Frame{Kind: KindAuth, ID: 7, Payload: []byte(token)})
	f := c.recv()
	if f.Kind != KindAuthOK || f.ID != 7 {
		c.t.Fatalf("got %v %d %q, want auth-ok", f.Kind, f.ID, f.Payload)
	}
	w, err := ParseWelcome(f.Payload)
	if err != nil {
		c.t.Fatal(err)
	}
	c.welcome = w
}

func dialWS(t testing.TB, url string, header http.Header) (*client, *http.Response, error) {
	d := ws.Dialer{Header: header}
	conn, resp, err := d.Dial(t.Context(), url)
	if err != nil {
		return nil, resp, err
	}
	t.Cleanup(func() { conn.Close() })
	return &client{t: t, wsc: conn}, resp, nil
}

func (c *client) send(f Frame) {
	c.t.Helper()
	if err := c.write(AppendFrame(nil, f)); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) write(b []byte) error {
	if c.wsc != nil {
		return c.wsc.WriteMessage(ws.Binary, b)
	}
	_, err := c.conn.Write(b)
	return err
}

// read returns the next frame or an error.
func (c *client) read(timeout time.Duration) (Frame, error) {
	if c.wsc != nil {
		c.wsc.SetReadDeadline(time.Now().Add(timeout))
		_, b, err := c.wsc.ReadMessage()
		if err != nil {
			return Frame{}, err
		}
		return ParseFrame(b)
	}
	c.conn.SetReadDeadline(time.Now().Add(timeout))
	return ReadFrame(c.r, 1<<20)
}

func (c *client) recv() Frame {
	c.t.Helper()
	f, err := c.read(5 * time.Second)
	if err != nil {
		c.t.Fatal(err)
	}
	return f
}

// recvKind skips frames until one of kind.
func (c *client) recvKind(kind Kind) Frame {
	c.t.Helper()
	for {
		if f := c.recv(); f.Kind == kind {
			return f
		}
	}
}

// expectClose reads until a Close frame and checks its reason, then the end
// of the stream.
func (c *client) expectClose(want Reason) string {
	c.t.Helper()
	f := c.recvKind(KindClose)
	reason, text := ParseClose(f.Payload)
	if reason != want {
		c.t.Fatalf("closed with %v %q, want %v", reason, text, want)
	}
	for {
		if _, err := c.read(5 * time.Second); err != nil {
			if c.wsc == nil && !errors.Is(err, io.EOF) {
				c.t.Fatalf("after close: %v", err)
			}
			c.close()
			return text
		}
	}
}

func (c *client) close() {
	if c.wsc != nil {
		c.wsc.Close()
	} else {
		c.conn.Close()
	}
}

// eventually polls cond until it holds.
func eventually(t testing.TB, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// fakeTransport records writes for tests of the write path.
type fakeTransport struct {
	mu       sync.Mutex
	frames   [][]byte
	batches  int
	block    chan struct{} // writes wait on it when set
	writeErr error
	closed   bool
	finished bool
	done     chan struct{}
}

func newFake() *fakeTransport { return &fakeTransport{done: make(chan struct{})} }

func (f *fakeTransport) read(int) (Frame, error) { <-f.done; return Frame{}, net.ErrClosed }
func (f *fakeTransport) discard()                {}
func (f *fakeTransport) write(frames [][]byte, _ time.Time) error {
	if f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.frames = append(f.frames, frames...)
	f.batches++
	return f.writeErr
}
func (f *fakeTransport) finish(Reason, string, time.Time) error {
	f.mu.Lock()
	f.finished = true
	f.mu.Unlock()
	return nil
}
func (f *fakeTransport) setReadDeadline(time.Time) error { return nil }
func (f *fakeTransport) close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.closed {
		f.closed = true
		close(f.done)
	}
	return nil
}
func (f *fakeTransport) release() {}

func (f *fakeTransport) written() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.frames)
}

func (f *fakeTransport) isClosed() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.closed
}
