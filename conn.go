package moor

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

var (
	// ErrClosed reports a send on a connection that is closing or closed.
	ErrClosed = errors.New("moor: connection closed")
	// ErrOverflow reports a send that found the connection's queue full.
	// The connection is closed with ReasonOverloaded.
	ErrOverflow = errors.New("moor: outbound queue full")
)

// linger is how long a connection waits for the client to close after the
// server's Close frame.
const linger = 2 * time.Second

// Connection states.
const (
	stateOpen    = iota
	stateClosing // a Close frame is queued
	stateClosed
)

// Conn is an authenticated client connection. Its methods are safe for
// concurrent use.
type Conn struct {
	ctx    context.Context
	cancel context.CancelFunc
	s      *Server
	t      transport
	// id is the identity at admission. Its User, Device, Platform and
	// Session never change; a refresh stores the whole new identity in
	// refreshed.
	id         Identity
	refreshed  atomic.Pointer[Identity]
	transport  string
	remote     net.Addr
	since      time.Time
	seen       atomic.Int64 // Unix nanoseconds of the last frame received
	leased     atomic.Int64 // Unix nanoseconds of the last route registration
	background atomic.Bool

	mu        sync.Mutex
	queue     [][]byte
	writing   bool
	state     uint8
	reason    Reason
	hasReason bool
	text      string
}

// Identity returns who holds the connection, with the Expires and Attrs of
// its latest refresh. Do not modify its Attrs.
func (c *Conn) Identity() Identity {
	if id := c.refreshed.Load(); id != nil {
		return *id
	}
	return c.id
}

// expires returns when the connection's identity expires.
func (c *Conn) expires() time.Time {
	if id := c.refreshed.Load(); id != nil {
		return id.Expires
	}
	return c.id.Expires
}

// Background reports whether the client said that its app is in the
// background; see SetBackground.
func (c *Conn) Background() bool { return c.background.Load() }

// SetBackground records whether the client's app runs in the background,
// such as an iOS or Android app that keeps its socket while the user is
// elsewhere, and re-registers the connection's route with the Locator at
// once, so that Lookup reports Route.Background to services that decide on
// offline push notifications. Frames are still delivered to the
// connection. A new connection starts in the foreground.
//
// It returns ErrClosed for a connection that is closing, or the Locator's
// error, in which case the flag is set and the next route refresh carries
// it.
func (c *Conn) SetBackground(ctx context.Context, background bool) error {
	if !c.open() {
		return ErrClosed
	}
	c.background.Store(background)
	l := c.s.Locator
	if l == nil {
		return nil
	}
	if err := l.Register(ctx, c.s.routeTTL, c.route()); err != nil {
		return err
	}
	c.leased.Store(time.Now().UnixNano())
	if !c.open() {
		// The connection ended meanwhile and may have removed its route
		// before this registration.
		_ = l.Unregister(context.WithoutCancel(ctx), c.route())
		return ErrClosed
	}
	return nil
}

// Transport returns "ws" or "tcp".
func (c *Conn) Transport() string { return c.transport }

// RemoteAddr returns the client's address.
func (c *Conn) RemoteAddr() net.Addr { return c.remote }

// Since returns when the connection was accepted.
func (c *Conn) Since() time.Time { return c.since }

// Send queues a frame for the client. It never blocks: when the queue is
// full it closes the connection and returns ErrOverflow.
func (c *Conn) Send(f Frame) error { return c.enqueue(encode(f)) }

// Close sends a Close frame with reason and text after the frames already
// queued, then closes the connection. Further sends fail with ErrClosed.
func (c *Conn) Close(reason Reason, text string) {
	c.mu.Lock()
	if c.state != stateOpen {
		c.mu.Unlock()
		return
	}
	c.state = stateClosing
	c.setReason(reason, text)
	c.queue = append(c.queue, encode(CloseFrame(reason, text)))
	c.startWriter()
	c.mu.Unlock()
	// The writer shortens this once the Close frame is out.
	_ = c.t.setReadDeadline(time.Now().Add(c.s.writeTimeout + linger))
}

// setReason records the first reason the server closes for. c.mu is held.
func (c *Conn) setReason(reason Reason, text string) {
	if !c.hasReason {
		if c.cancel != nil {
			c.cancel()
		}
		c.reason, c.text, c.hasReason = reason, text, true
	}
}

// enqueue queues an encoded frame, which must not change afterwards.
func (c *Conn) enqueue(b []byte) error {
	c.mu.Lock()
	if c.state != stateOpen {
		c.mu.Unlock()
		return ErrClosed
	}
	if len(c.queue) >= c.s.queueSize {
		c.state = stateClosed
		c.setReason(ReasonOverloaded, "outbound queue full")
		c.queue = nil
		c.mu.Unlock()
		_ = c.t.close()
		c.s.observe(Event{Kind: Overflow, Identity: c.Identity(), Transport: c.transport, RemoteAddr: c.remote, Reason: ReasonOverloaded})
		c.s.logger.Warn("moor: outbound queue full", "user", c.id.User, "device", c.id.Device, "session", c.id.Session)
		return ErrOverflow
	}
	c.queue = append(c.queue, b)
	c.startWriter()
	c.mu.Unlock()
	return nil
}

// startWriter starts a writer unless one is running. c.mu is held. The
// writer exits when the queue is empty, so an idle connection has none.
func (c *Conn) startWriter() {
	if !c.writing {
		c.writing = true
		go c.flush()
	}
}

// flush writes queued frames in batches until the queue is empty.
func (c *Conn) flush() {
	for {
		c.mu.Lock()
		batch := c.queue
		c.queue = nil
		if len(batch) == 0 {
			c.writing = false
			finish := c.state == stateClosing
			reason, text := c.reason, c.text
			c.mu.Unlock()
			if finish {
				now := time.Now()
				if err := c.t.finish(reason, text, now.Add(c.s.writeTimeout)); err != nil {
					c.abort(reason)
					return
				}
				_ = c.t.setReadDeadline(now.Add(linger))
			}
			return
		}
		c.mu.Unlock()
		if err := c.t.write(batch, time.Now().Add(c.s.writeTimeout)); err != nil {
			c.abort(ReasonNormal)
			return
		}
	}
}

// abort closes the network connection without a Close frame.
func (c *Conn) abort(reason Reason) {
	c.mu.Lock()
	if c.state == stateClosed {
		c.mu.Unlock()
		return
	}
	c.state = stateClosed
	c.setReason(reason, "")
	c.queue = nil
	c.mu.Unlock()
	_ = c.t.close()
}

// open reports whether the connection still accepts frames.
func (c *Conn) open() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state == stateOpen
}

// route returns the connection's route.
func (c *Conn) route() Route {
	return Route{User: c.id.User, Device: c.id.Device, Platform: c.id.Platform, Session: c.id.Session, Node: c.s.Node, Since: c.since,
		Background: c.background.Load()}
}

func (c *Conn) touch() { c.seen.Store(time.Now().UnixNano()) }

// Request is a frame of kind Request from a client, passed to a Handler.
// It must not be used after the handler returns: the payload is reused.
type Request struct {
	Frame
	// Conn is the connection the request came from.
	Conn    *Conn
	replied bool
}

// Reply sends a Response with payload, the request's command and its ID.
func (r *Request) Reply(payload []byte) error {
	r.replied = true
	return r.Conn.Send(Frame{Kind: KindResponse, Command: r.Command, ID: r.ID, Payload: payload})
}

// Fail sends a Response marked with FlagError, whose payload describes the
// failure.
func (r *Request) Fail(payload []byte) error {
	r.replied = true
	return r.Conn.Send(Frame{Kind: KindResponse, Flags: FlagError, Command: r.Command, ID: r.ID, Payload: payload})
}

// Handler processes a client's Request frames. The frames of one connection
// arrive one at a time, in order; frames of different connections run
// concurrently, up to Server.MaxConcurrency.
//
// A handler answers with Reply or Fail, or later with Conn.Send and a
// Response frame of the same command and ID. When it returns an error
// without answering a request that has an ID, the server answers with Fail
// and the payload of Server.ErrorPayload.
type Handler func(ctx context.Context, req *Request) error
