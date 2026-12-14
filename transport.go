package moor

import (
	"io"
	"net"
	"time"

	"github.com/luminyra/conc"
	"github.com/luminyra/trans/ws"
)

// buffers lends read and write buffers to connections only while they read
// or write, so that an idle connection holds none.
var buffers conc.BufferPool

const (
	// readAhead is how many bytes beyond a payload a TCP read asks for, so
	// that frames arriving together cost one system call.
	readAhead = 2 << 10
	// writeBatch is the size of the buffer that combines queued frames
	// into one write.
	writeBatch = 16 << 10
)

// transport carries frames over one network connection. read, discard and
// release run on the connection's reading goroutine; write and finish on its
// writer, one at a time; close and setReadDeadline anywhere.
type transport interface {
	// read returns the next frame. Its payload is valid until the next call.
	read(max int) (Frame, error)
	// discard reads and drops bytes until the connection fails.
	discard()
	// write sends whole encoded frames, in order.
	write(frames [][]byte, deadline time.Time) error
	// finish ends the outbound stream after a Close frame.
	finish(reason Reason, text string, deadline time.Time) error
	setReadDeadline(t time.Time) error
	close() error
	// release returns the read buffer after the last read.
	release()
}

// tcpTransport carries frames back to back over a byte stream. It reads a
// header into a field of its own while waiting, and borrows a buffer from
// the pool only for the payload and any frames that arrived with it.
type tcpTransport struct {
	conn net.Conn
	head [HeaderSize]byte
	buf  *[]byte // borrowed, nil while empty
	r, w int     // unread bytes of buf
}

func (t *tcpTransport) read(max int) (Frame, error) {
	if t.buf != nil && t.r == t.w {
		t.release()
	}
	var h []byte
	if t.w-t.r >= HeaderSize {
		h = (*t.buf)[t.r : t.r+HeaderSize]
		t.r += HeaderSize
	} else {
		n := 0
		if t.buf != nil {
			n = copy(t.head[:], (*t.buf)[t.r:t.w])
			t.release()
		}
		if _, err := io.ReadFull(t.conn, t.head[n:]); err != nil {
			if n > 0 && err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return Frame{}, err
		}
		h = t.head[:]
	}
	f, n, err := parseHeader(h)
	if err != nil {
		return Frame{}, err
	}
	if n > max {
		return Frame{}, ErrFrameTooLarge
	}
	if n == 0 {
		return f, nil
	}
	if avail := t.w - t.r; avail < n {
		if t.buf == nil || len(*t.buf)-t.r < n {
			b := buffers.Get(n + readAhead)
			*b = (*b)[:cap(*b)]
			if t.buf != nil {
				copy(*b, (*t.buf)[t.r:t.w])
				buffers.Put(t.buf)
			}
			t.buf, t.r, t.w = b, 0, avail
		}
		m, err := io.ReadAtLeast(t.conn, (*t.buf)[t.w:], n-avail)
		t.w += m
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return Frame{}, err
		}
	}
	f.Payload = (*t.buf)[t.r : t.r+n : t.r+n]
	t.r += n
	return f, nil
}

func (t *tcpTransport) discard() {
	t.release()
	var b [512]byte
	for {
		if _, err := t.conn.Read(b[:]); err != nil {
			return
		}
	}
}

func (t *tcpTransport) release() {
	if t.buf != nil {
		buffers.Put(t.buf)
		t.buf, t.r, t.w = nil, 0, 0
	}
}

func (t *tcpTransport) write(frames [][]byte, deadline time.Time) error {
	if err := t.conn.SetWriteDeadline(deadline); err != nil {
		return err
	}
	if len(frames) == 1 {
		_, err := t.conn.Write(frames[0])
		return err
	}
	bp := buffers.Get(writeBatch)
	defer buffers.Put(bp)
	b := (*bp)[:0]
	for _, f := range frames {
		if len(b) > 0 && len(b)+len(f) > cap(b) {
			if _, err := t.conn.Write(b); err != nil {
				return err
			}
			b = b[:0]
		}
		if len(f) > cap(b) {
			if _, err := t.conn.Write(f); err != nil {
				return err
			}
			continue
		}
		b = append(b, f...)
	}
	if len(b) == 0 {
		return nil
	}
	_, err := t.conn.Write(b)
	return err
}

func (t *tcpTransport) finish(_ Reason, _ string, deadline time.Time) error {
	if c, ok := t.conn.(interface{ CloseWrite() error }); ok {
		_ = t.conn.SetWriteDeadline(deadline)
		return c.CloseWrite()
	}
	return nil
}

func (t *tcpTransport) setReadDeadline(d time.Time) error { return t.conn.SetReadDeadline(d) }
func (t *tcpTransport) close() error                      { return t.conn.Close() }

// wsTransport carries one frame in each binary WebSocket message.
type wsTransport struct {
	conn *ws.Conn
}

func (t *wsTransport) read(max int) (Frame, error) {
	kind, data, err := t.conn.ReadMessage()
	if err != nil {
		return Frame{}, err
	}
	if kind != ws.Binary {
		return Frame{}, ErrMalformed
	}
	if len(data)-HeaderSize > max {
		return Frame{}, ErrFrameTooLarge
	}
	return ParseFrame(data)
}

func (t *wsTransport) discard() {
	for {
		if _, _, err := t.conn.ReadMessage(); err != nil {
			return
		}
	}
}

// write sends the frames as binary messages in one batch, with one system
// call where they fit the batch buffers of trans/ws.
func (t *wsTransport) write(frames [][]byte, deadline time.Time) error {
	_ = t.conn.SetWriteDeadline(deadline)
	return t.conn.WriteMessages(ws.Binary, frames)
}

// finish sends a WebSocket close frame with code 4000 plus the reason, so
// that a client that sees only the WebSocket close still learns why.
func (t *wsTransport) finish(reason Reason, text string, deadline time.Time) error {
	_ = t.conn.SetWriteDeadline(deadline)
	return t.conn.WriteClose(wsCloseCode(reason), truncate(text, MaxCloseText))
}

func wsCloseCode(r Reason) int { return 4000 + int(min(r, 999)) }

func (t *wsTransport) setReadDeadline(d time.Time) error { return t.conn.SetReadDeadline(d) }
func (t *wsTransport) close() error                      { return t.conn.Close() }
func (t *wsTransport) release()                          {}
