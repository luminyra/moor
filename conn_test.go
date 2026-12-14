package moor

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer returns a started-looking server for connections on fakes.
func fakeServer(queue int) *Server {
	s := &Server{QueueSize: queue, Logger: slog.New(slog.DiscardHandler)}
	s.resolve()
	return s
}

func fakeConn(s *Server, user, device string) (*Conn, *fakeTransport) {
	t := newFake()
	c := &Conn{s: s, t: t, id: Identity{User: user, Device: device, Session: user + "/" + device}, since: time.Now()}
	return c, t
}

func TestWriterBatchesAndExits(t *testing.T) {
	s := fakeServer(1000)
	c, ft := fakeConn(s, "u", "d")
	ft.block = make(chan struct{})
	for i := range 100 {
		if err := c.Send(Frame{Kind: KindPush, ID: uint32(i)}); err != nil {
			t.Fatal(err)
		}
	}
	close(ft.block)
	eventually(t, func() bool { return ft.written() == 100 })
	ft.mu.Lock()
	batches := ft.batches
	ft.mu.Unlock()
	if batches > 3 {
		t.Fatalf("%d batches for 100 frames", batches)
	}
	eventually(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return !c.writing && c.queue == nil })
	c.Close(ReasonKicked, "x")
	eventually(t, func() bool { ft.mu.Lock(); defer ft.mu.Unlock(); return ft.finished })
	if err := c.Send(Frame{}); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	c.Close(ReasonKicked, "again") // no effect
}

func TestOverflowClosesSlowConnection(t *testing.T) {
	ev := newEvents()
	s := fakeServer(4)
	s.Observe = ev.observe
	c, ft := fakeConn(s, "u", "d")
	ft.block = make(chan struct{})
	defer close(ft.block)
	var err error
	for range 10 {
		if err = c.Send(Frame{Kind: KindPush}); err != nil {
			break
		}
	}
	if !errors.Is(err, ErrOverflow) {
		t.Fatal(err)
	}
	if !ft.isClosed() {
		t.Fatal("not closed")
	}
	if e := ev.wait(t, Overflow); e.Reason != ReasonOverloaded || e.Identity.User != "u" {
		t.Fatalf("event %+v", e)
	}
	if c.reason != ReasonOverloaded {
		t.Fatal(c.reason)
	}
}

func TestWriteFailureAborts(t *testing.T) {
	s := fakeServer(10)
	c, ft := fakeConn(s, "u", "d")
	ft.writeErr = errors.New("broken pipe")
	c.Send(Frame{})
	eventually(t, ft.isClosed)
}

func TestFinishFailureAborts(t *testing.T) {
	s := fakeServer(10)
	c, _ := fakeConn(s, "u", "d")
	pt := &pipeTransport{}
	c.t = pt
	c.Close(ReasonKicked, "")
	eventually(t, func() bool { c.mu.Lock(); defer c.mu.Unlock(); return c.state == stateClosed })
}

type pipeTransport struct{ fakeTransport }

func (*pipeTransport) finish(Reason, string, time.Time) error { return net.ErrClosed }
func (*pipeTransport) write([][]byte, time.Time) error        { return nil }
func (*pipeTransport) close() error                           { return nil }

// recorder is a net.Conn that records writes.
type recorder struct {
	net.Conn
	mu     sync.Mutex
	writes [][]byte
	fail   bool
}

func (r *recorder) Write(b []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.fail {
		return 0, net.ErrClosed
	}
	r.writes = append(r.writes, bytes.Clone(b))
	return len(b), nil
}
func (r *recorder) SetWriteDeadline(time.Time) error { return nil }

func TestTCPWriteBatching(t *testing.T) {
	rec := &recorder{}
	tt := &tcpTransport{conn: rec}
	small := bytes.Repeat([]byte("s"), 100)
	big := bytes.Repeat([]byte("b"), writeBatch+1)
	frames := [][]byte{small, small, big, small}
	for range 200 {
		frames = append(frames, small)
	}
	if err := tt.write(frames, time.Time{}); err != nil {
		t.Fatal(err)
	}
	var total int
	for _, w := range rec.writes {
		total += len(w)
	}
	if total != 203*100+len(big) || len(rec.writes) != 4 {
		t.Fatalf("%d writes, %d bytes", len(rec.writes), total)
	}
	if err := tt.write([][]byte{small}, time.Time{}); err != nil || len(rec.writes) != 5 {
		t.Fatal(err)
	}
	rec.fail = true
	for _, fs := range [][][]byte{{small}, {small, big}, {big, small}, {small, small}} {
		if err := tt.write(fs, time.Time{}); err == nil {
			t.Fatal("write error ignored")
		}
	}
	if err := (&tcpTransport{conn: deadlineFails{}}).write(nil, time.Time{}); err == nil {
		t.Fatal("deadline error ignored")
	}
	if err := (&tcpTransport{conn: deadlineFails{}}).finish(0, "", time.Time{}); err != nil {
		t.Fatal(err)
	}
	if err := tt.write(nil, time.Time{}); err != nil {
		t.Fatal(err)
	}
}

type deadlineFails struct{ net.Conn }

func (deadlineFails) SetWriteDeadline(time.Time) error { return net.ErrClosed }

func TestTCPReadErrors(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	tt := &tcpTransport{conn: a}
	go func() {
		f := AppendFrame(nil, Frame{Kind: KindPing, Payload: []byte("abc")})
		b.Write(f[:HeaderSize+1])
		b.Close()
	}()
	if _, err := tt.read(100); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
		t.Fatal(err)
	}
	tt.release()

	a, b = net.Pipe()
	tt = &tcpTransport{conn: a}
	go func() {
		two := AppendFrame(AppendFrame(nil, Frame{Kind: KindPing, Payload: []byte("abc")}), Frame{Kind: KindPing})
		b.Write(two[:HeaderSize+3+4]) // the first frame and part of a header
		b.Close()
	}()
	if f, err := tt.read(100); err != nil || string(f.Payload) != "abc" {
		t.Fatal(f, err)
	}
	if _, err := tt.read(100); err == nil || !strings.Contains(err.Error(), "unexpected EOF") {
		t.Fatal(err)
	}
	tt.release()
}

func TestManyConcurrentConnections(t *testing.T) {
	ev := newEvents()
	s := start(t, &Server{Observe: ev.observe, Policies: []Policy{{Max: 2}}})
	const users = 50
	var wg sync.WaitGroup
	clients := make([]*client, users*2)
	for i := range users {
		for d := range 2 {
			wg.Go(func() {
				clients[i*2+d] = connect(t, s, fmt.Sprintf("u%d/d%d", i, d))
			})
		}
	}
	wg.Wait()
	eventually(t, func() bool { return s.Stats().Connections == users*2 })
	// Readers count pushes until their connection closes.
	got := make([]int, len(clients))
	var readers sync.WaitGroup
	for i, c := range clients {
		readers.Go(func() {
			for {
				f, err := c.read(10 * time.Second)
				if err != nil || f.Kind == KindClose {
					return
				}
				got[i]++
			}
		})
	}
	// Concurrent pushes, kicks and new connections.
	var work sync.WaitGroup
	for p := range 8 {
		work.Go(func() {
			for i := range 200 {
				u := (p*200 + i) % users
				s.Push(Frame{Kind: KindPush, Payload: []byte("x")}, Target{User: fmt.Sprintf("u%d", u)})
			}
		})
	}
	work.Go(func() {
		for i := range 10 {
			s.Kick(ReasonKicked, "", Target{User: fmt.Sprintf("u%d", i), Device: "d0"})
		}
	})
	work.Go(func() {
		for i := range 10 {
			c := connect(t, s, fmt.Sprintf("u%d/d9", 40+i)) // closes the oldest device
			c.close()
		}
	})
	work.Wait()
	for _, c := range clients {
		c.close()
	}
	readers.Wait()
	eventually(t, func() bool { return s.Stats().Connections == 0 })
	total := 0
	for _, n := range got {
		total += n
	}
	if total == 0 {
		t.Fatal("no pushes arrived")
	}
}
