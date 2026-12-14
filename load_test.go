package moor

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"net"
	"os"
	"os/exec"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/luminyra/trans/ws"
)

// loadConns is the number of loopback connections of TestLoad: 10,000, or
// 2,000 under the race detector, which multiplies goroutine memory.
func loadConns() int {
	if n, err := strconv.Atoi(os.Getenv("MOOR_LOAD_CONNS")); err == nil {
		return n
	}
	if raceEnabled {
		return 2000
	}
	return 10000
}

// TestLoad connects many clients over loopback, pushes a frame to each and
// to all of them at once, and closes them.
func TestLoad(t *testing.T) {
	n := loadConns()
	s := start(t, &Server{QueueSize: 16})
	addr := s.TCPAddr().String()
	conns := make([]net.Conn, n)
	readers := make([]*bufio.Reader, n)
	var failed atomic.Value
	var wg sync.WaitGroup
	next := atomic.Int64{}
	began := time.Now()
	for range 64 {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= n {
					return
				}
				conn, err := net.Dial("tcp", addr)
				if err != nil {
					failed.Store(err)
					return
				}
				conn.(*net.TCPConn).SetLinger(0) // no TIME_WAIT
				conn.Write(AppendFrame(nil, Frame{Kind: KindAuth, Payload: fmt.Appendf(nil, "user%d/phone/ios", i)}))
				r := bufio.NewReaderSize(conn, 256)
				conn.SetReadDeadline(time.Now().Add(30 * time.Second))
				if f, err := ReadFrame(r, 1024); err != nil || f.Kind != KindAuthOK {
					failed.Store(fmt.Errorf("conn %d: %v %v", i, f.Kind, err))
					conn.Close()
					return
				}
				conns[i], readers[i] = conn, r
			}
		})
	}
	wg.Wait()
	t.Cleanup(func() {
		for _, c := range conns {
			if c != nil {
				c.Close()
			}
		}
	})
	if err := failed.Load(); err != nil {
		t.Fatal(err)
	}
	t.Logf("%d connections in %v", n, time.Since(began).Round(time.Millisecond))
	eventually(t, func() bool { return s.Stats().Connections == n })

	targets := make([]Target, n)
	for i := range targets {
		targets[i] = Target{User: fmt.Sprintf("user%d", i)}
	}
	began = time.Now()
	if got := s.Push(Frame{Kind: KindPush, Command: 1, Payload: []byte("broadcast")}, targets...); got != n {
		t.Fatalf("pushed to %d of %d", got, n)
	}
	for i := range n {
		s.Push(Frame{Kind: KindPush, Command: 2, Payload: []byte("direct")}, targets[i])
	}
	t.Logf("%d pushes queued in %v", 2*n, time.Since(began).Round(time.Millisecond))
	for i, r := range readers {
		for _, want := range []uint32{1, 2} {
			conns[i].SetReadDeadline(time.Now().Add(30 * time.Second))
			if f, err := ReadFrame(r, 1024); err != nil || f.Command != want {
				t.Fatalf("conn %d: %+v %v", i, f, err)
			}
		}
	}
	t.Logf("all frames received after %v", time.Since(began).Round(time.Millisecond))
	for _, c := range conns {
		c.Close()
	}
	eventually(t, func() bool { return s.Stats().Connections == 0 })
}

// TestIdleMemory measures the server's memory per idle connection with the
// clients in a child process, so that their memory does not count. Run
// with -v to see the numbers and MOOR_IDLE_CONNS to change the count.
func TestIdleMemory(t *testing.T) {
	n := 1000
	if v, err := strconv.Atoi(os.Getenv("MOOR_IDLE_CONNS")); err == nil {
		n = v
	}
	for _, kind := range []string{"tcp", "tls", "ws"} {
		t.Run(kind, func(t *testing.T) {
			s := &Server{ListenWS: "127.0.0.1:0"}
			if kind == "tls" {
				s.TLSConfig = selfSigned(t)
			}
			start(t, s)
			addr := s.TCPAddr().String()
			if kind == "ws" {
				addr = "ws://" + s.WSAddr().String() + "/"
			}
			heap0, stack0 := memInUse()
			cmd := exec.Command(os.Args[0], "-test.run=^TestHelperIdleClients$")
			cmd.Env = append(os.Environ(), "MOOR_CLIENT="+kind, "MOOR_ADDR="+addr, "MOOR_N="+strconv.Itoa(n))
			stdin, _ := cmd.StdinPipe()
			stdout, _ := cmd.StdoutPipe()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() {
				// Closing on the server first leaves TIME_WAIT on its side,
				// where it does not hold up the client's ephemeral ports.
				s.Close()
				s.Wait()
				stdin.Close()
				cmd.Wait()
			}()
			line, err := bufio.NewReader(stdout).ReadString('\n')
			if err != nil || line != "ready\n" {
				t.Fatalf("client: %q %v", line, err)
			}
			eventually(t, func() bool { return s.Stats().Connections == n })
			time.Sleep(100 * time.Millisecond) // writers exit
			heap1, stack1 := memInUse()
			if path := os.Getenv("MOOR_MEMPROFILE"); path != "" {
				f, _ := os.Create(path + "." + kind)
				pprof.WriteHeapProfile(f)
				f.Close()
			}
			heap, stack := (heap1-heap0)/uint64(n), (stack1-stack0)/uint64(n)
			per := heap + stack
			t.Logf("%s: about %d bytes per idle connection (heap %d, stack %d) over %d connections", kind, per, heap, stack, n)
			if per > 64<<10 {
				t.Errorf("%d bytes per idle connection", per)
			}
		})
	}
}

// memInUse returns the heap and stack memory in use after garbage
// collection.
func memInUse() (heap, stack uint64) {
	var m runtime.MemStats
	for range 3 {
		runtime.GC()
	}
	runtime.ReadMemStats(&m)
	return m.HeapInuse, m.StackInuse
}

// TestHelperIdleClients is the client process of TestIdleMemory.
func TestHelperIdleClients(t *testing.T) {
	kind := os.Getenv("MOOR_CLIENT")
	if kind == "" {
		t.Skip("client process of TestIdleMemory")
	}
	addr := os.Getenv("MOOR_ADDR")
	n, _ := strconv.Atoi(os.Getenv("MOOR_N"))
	var keep []any
	for i := range n {
		token := fmt.Sprintf("user%d/phone/ios", i)
		var c *client
		switch kind {
		case "ws":
			d := ws.Dialer{}
			conn, _, err := d.Dial(t.Context(), addr+"?token="+token)
			if err != nil {
				t.Fatal(err)
			}
			c = &client{t: t, wsc: conn}
			c.recvKind(KindAuthOK)
		default:
			var conn net.Conn
			var err error
			if kind == "tls" {
				conn, err = tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true})
			} else {
				conn, err = net.Dial("tcp", addr)
			}
			if err != nil {
				t.Fatal(err)
			}
			c = &client{t: t, conn: conn, r: bufio.NewReaderSize(conn, 64)}
			c.auth(token)
		}
		keep = append(keep, c)
	}
	fmt.Println("ready")
	var b [1]byte
	os.Stdin.Read(b[:]) // until the parent closes stdin
	runtime.KeepAlive(keep)
}
