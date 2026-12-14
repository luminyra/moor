package moor

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/luminyra/dove"
)

// discard is a transport that drops what it writes.
type discard struct{ fakeTransport }

func (*discard) write([][]byte, time.Time) error { return nil }

// filled returns a server whose registry holds n connections on discarding
// transports, users u0 to u(n-1).
func filled(b *testing.B, n int) *Server {
	s := fakeServer(1 << 20)
	reg := s.reg.Load()
	for i := range n {
		c := &Conn{s: s, t: &discard{}, id: Identity{User: fmt.Sprintf("u%d", i), Device: "d", Platform: "ios", Session: fmt.Sprint(i)}}
		c.touch()
		if _, _, rejected := reg.add(c, nil, nil, func() {}); rejected {
			b.Fatal("rejected")
		}
	}
	return s
}

func targets(n int) []Target {
	ts := make([]Target, n)
	for i := range ts {
		ts[i] = Target{User: fmt.Sprintf("u%d", i)}
	}
	return ts
}

// BenchmarkPushFanout pushes one frame to n users, as for a group message:
// the frame is encoded once and its bytes shared by every queue.
func BenchmarkPushFanout(b *testing.B) {
	for _, n := range []int{1, 100, 1000, 10000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			s := filled(b, n)
			ts := targets(n)
			f := Frame{Kind: KindPush, Command: 1, Payload: make([]byte, 200)}
			b.ReportAllocs()
			for b.Loop() {
				if s.Push(f, ts...) != n {
					b.Fatal("missed")
				}
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/conn")
		})
	}
}

// BenchmarkPushOne pushes to one user among 100,000 connections.
func BenchmarkPushOne(b *testing.B) {
	s := filled(b, 100000)
	t := Target{User: "u4242"}
	f := Frame{Kind: KindPush, Payload: make([]byte, 200)}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			s.Push(f, t)
		}
	})
}

// BenchmarkDeliver delivers to 100 users on another node through a Router,
// a MemoryLocator and an in-process broker, without the receiving side.
func BenchmarkDeliver(b *testing.B) {
	loc := &MemoryLocator{}
	ctx := context.Background()
	for i := range 100 {
		loc.Register(ctx, time.Hour, Route{User: fmt.Sprintf("u%d", i), Device: "d", Session: fmt.Sprint(i), Node: "b"})
	}
	r := &Router{Locator: loc, Publisher: dove.NewDirect(dove.DirectConfig{})}
	ts := targets(100)
	f := Frame{Kind: KindPush, Payload: make([]byte, 200)}
	b.ReportAllocs()
	for b.Loop() {
		if err := r.Deliver(ctx, f, ts...); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkSweep checks 100,000 idle connections once, as the janitor does
// over one round, and reports the cost per connection.
func BenchmarkSweep(b *testing.B) {
	const n = 100000
	s := filled(b, n)
	now := time.Now()
	for b.Loop() {
		for i := range shardCount {
			s.sweep(i, now)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*n), "ns/conn")
}

// BenchmarkTouch is what the reader does per frame to stay alive, compared
// with BenchmarkSetReadDeadline, what a deadline per connection would cost.
func BenchmarkTouch(b *testing.B) {
	c := &Conn{}
	for b.Loop() {
		c.touch()
	}
}

func BenchmarkSetReadDeadline(b *testing.B) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatal(err)
	}
	defer ln.Close()
	conn, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		b.Fatal(err)
	}
	defer conn.Close()
	for b.Loop() {
		conn.SetReadDeadline(time.Now().Add(time.Minute))
	}
}

// BenchmarkRoundTrip sends a request and reads the reply over loopback TCP.
func BenchmarkRoundTrip(b *testing.B) {
	s := start(b, &Server{Handler: func(_ context.Context, req *Request) error { return req.Reply(req.Payload) }})
	c := connect(b, s, "alice/phone")
	req := AppendFrame(nil, Frame{Kind: KindRequest, ID: 1, Payload: make([]byte, 200)})
	b.ReportAllocs()
	for b.Loop() {
		c.conn.Write(req)
		if _, err := ReadFrame(c.r, 1024); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkAppendFrame(b *testing.B) {
	f := Frame{Kind: KindPush, Payload: make([]byte, 200)}
	buf := make([]byte, 0, 512)
	for b.Loop() {
		buf = AppendFrame(buf[:0], f)
	}
}

// BenchmarkPushBurst pushes 32 frames of 200 bytes to one user and reads
// them on a loopback client: the writer sends what has queued in batches.
func BenchmarkPushBurst(b *testing.B) {
	for _, transport := range []string{"tcp", "ws"} {
		b.Run(transport, func(b *testing.B) {
			s := start(b, &Server{ListenWS: "127.0.0.1:0"})
			var c *client
			if transport == "ws" {
				var err error
				c, _, err = dialWS(b, "ws://"+s.WSAddr().String()+"/?token=alice/phone/ios", nil)
				if err != nil {
					b.Fatal(err)
				}
				c.recvKind(KindAuthOK)
			} else {
				c = connect(b, s, "alice/phone/ios")
			}
			f := Frame{Kind: KindPush, Command: 1, Payload: make([]byte, 200)}
			alice := Target{User: "alice"}
			b.SetBytes(32 * int64(HeaderSize+len(f.Payload)))
			b.ReportAllocs()
			for b.Loop() {
				for range 32 {
					if s.Push(f, alice) != 1 {
						b.Fatal("missed")
					}
				}
				for range 32 {
					if _, err := c.read(time.Second); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}
