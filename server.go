package moor

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/errs"
	"github.com/luminyra/trans/ws"
)

// Server is a moor node: it terminates client connections over WebSocket
// and TCP, authenticates them, indexes them by user and device, passes
// their requests to a Handler and pushes frames to them, also from other
// nodes. Its zero value, given an Auth, is ready to use. Configure it
// before Start, which reads the fields; a Server must not be copied after
// first use.
//
// Server has the methods of github.com/luminyra/srv's Endpoint, with Close
// and SetReady, so an srv.App runs it with srv.Serve.
type Server struct {
	// Auth establishes the identity of each connection. Required.
	Auth Authenticator
	// Handler processes Request frames. Nil answers requests that have an
	// ID with Fail and the payload "UNIMPLEMENTED".
	Handler Handler

	// ListenTCP is the address on which Start accepts TCP connections,
	// such as ":7000". Empty accepts none; Serve takes a listener instead.
	ListenTCP string
	// ListenWS is the address on which Start serves WebSocket upgrades on
	// every path, such as ":7001". Empty serves none; mount the Server,
	// an http.Handler, on a mux instead.
	ListenWS string
	// TLSConfig, when set, makes both listeners serve TLS. It needs
	// Certificates, GetCertificate or GetConfigForClient, such as from
	// github.com/luminyra/mint.
	TLSConfig *tls.Config
	// CheckOrigin authorizes the Origin header of a WebSocket upgrade.
	// Nil accepts requests without one, as native apps send, and browsers
	// on the same origin.
	CheckOrigin func(*http.Request) bool

	// Policies limit the devices of a user; see Policy.
	Policies []Policy

	// Node identifies this node in routes and is the inbox on which it
	// receives frames from other nodes. Required with Locator or Broker.
	Node string
	// Locator records the routes of this node's connections for the
	// cluster. Nil keeps routes local.
	Locator Locator
	// Broker carries frames between nodes; see Router. The server listens
	// on the inbox named by Node. Nil delivers only locally.
	Broker dove.DirectBroker
	// RouteTTL is the lease of a route. The server refreshes it every
	// third of the TTL. Zero selects 2 minutes.
	RouteTTL time.Duration

	// IdleTimeout closes a connection that sends no frame for this long,
	// with ReasonIdle. Zero selects 90 seconds.
	IdleTimeout time.Duration
	// AuthTimeout bounds the TLS handshake, the Auth frame and the
	// Authenticator. Zero selects 10 seconds.
	AuthTimeout time.Duration
	// WriteTimeout bounds each write to a client. Zero selects 10 seconds.
	WriteTimeout time.Duration
	// HandlerTimeout bounds the context of each Handler call. Zero
	// selects 30 seconds.
	HandlerTimeout time.Duration
	// MaxFrameBytes limits the payload of client frames. Zero selects
	// 64 KiB.
	MaxFrameBytes int
	// QueueSize is the number of frames that may wait for a slow client
	// before its connection closes with ReasonOverloaded. Zero selects 256.
	QueueSize int
	// MaxConcurrency limits the Handler calls running at once. A reader
	// waiting for a slot stops reading, which slows its client down.
	// Zero selects 128 per CPU.
	MaxConcurrency int

	// DrainRate is how many connections per second Shutdown asks to
	// reconnect. Zero spreads them over 80% of the time left before the
	// shutdown deadline, at least 100 per second, or 1000 per second
	// without a deadline.
	DrainRate int
	// DrainHint is the text of the Close frames that Shutdown sends, such
	// as another address.
	DrainHint string

	// ErrorPayload is the payload of the Fail answer to a handler error.
	// Nil sends the error's errs.Code, or "INTERNAL".
	ErrorPayload func(err error) []byte
	// Observe receives events for metrics and presence. It runs on the
	// connection's goroutine: keep it quick, and safe for concurrent use.
	Observe func(Event)
	// Logger records failures. Nil uses slog.Default.
	Logger *slog.Logger

	// Settings resolved by Start.
	logger         *slog.Logger
	idleTimeout    time.Duration
	authTimeout    time.Duration
	writeTimeout   time.Duration
	handlerTimeout time.Duration
	routeTTL       time.Duration
	maxFrame       int
	queueSize      int
	sem            chan struct{}
	reg            atomic.Pointer[registry]
	router         *Router
	ws             ws.Server
	base           context.Context
	cancel         context.CancelFunc

	mu        sync.Mutex
	started   bool
	draining  bool
	listeners map[net.Listener]struct{}
	pending   map[transport]struct{}
	http      *http.Server
	tcpAddr   net.Addr
	wsAddr    net.Addr
	inbox     *dove.Inbox
	done      chan struct{} // closed when Shutdown or Close begins
	failed    chan error
	janitorOn chan struct{}
	stopOnce  sync.Once

	conns    sync.WaitGroup // connection goroutines
	loops    sync.WaitGroup // accept loops and the janitor
	notReady atomic.Bool
	count    atomic.Int64
	waiting  atomic.Int64
}

// Start validates the configuration, opens the configured listeners, joins
// the cluster's inbox and starts serving in the background.
func (s *Server) Start(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch {
	case s.started:
		return errors.New("moor: server already started")
	case s.Auth == nil:
		return errors.New("moor: Auth is required")
	case (s.Locator != nil || s.Broker != nil) && s.Node == "":
		return errors.New("moor: Node is required with a Locator or Broker")
	case s.TLSConfig != nil && len(s.TLSConfig.Certificates) == 0 && s.TLSConfig.GetCertificate == nil && s.TLSConfig.GetConfigForClient == nil:
		return errors.New("moor: TLSConfig requires Certificates, GetCertificate or GetConfigForClient")
	}
	s.resolve()
	s.base, s.cancel = context.WithCancel(context.WithoutCancel(ctx))
	var opened []net.Listener
	fail := func(err error) error {
		for _, ln := range opened {
			ln.Close()
		}
		s.cancel()
		return err
	}
	var lc net.ListenConfig
	var tcp, web net.Listener
	if s.ListenTCP != "" {
		ln, err := lc.Listen(ctx, "tcp", s.ListenTCP)
		if err != nil {
			return fail(err)
		}
		opened = append(opened, ln)
		s.tcpAddr = ln.Addr()
		if s.TLSConfig != nil {
			ln = tls.NewListener(ln, s.TLSConfig)
		}
		tcp = ln
	}
	if s.ListenWS != "" {
		ln, err := lc.Listen(ctx, "tcp", s.ListenWS)
		if err != nil {
			return fail(err)
		}
		opened = append(opened, ln)
		s.wsAddr = ln.Addr()
		web = ln
	}
	if s.Broker != nil {
		rcv, err := s.Broker.Listen(s.Node, "")
		if err != nil {
			return fail(err)
		}
		// One handler keeps the publication order; each message only
		// queues frames.
		s.inbox = dove.NewInbox(rcv, s.receive, dove.InboxConfig{
			Logger: s.logger,
			OnDrop: func(_ context.Context, n int) {
				s.observe(Event{Kind: Dropped, Count: n})
			},
		})
		if err := s.inbox.Start(ctx); err != nil {
			rcv.Close()
			return fail(err)
		}
	}
	s.started = true
	s.done = make(chan struct{})
	s.failed = make(chan error, 1)
	s.janitorOn = make(chan struct{})
	s.listeners = make(map[net.Listener]struct{})
	s.pending = make(map[transport]struct{})
	if tcp != nil {
		s.listeners[tcp] = struct{}{}
		s.loops.Go(func() { s.fail(s.accept(tcp)) })
	}
	if web != nil {
		s.http = &http.Server{Handler: s, ReadHeaderTimeout: s.authTimeout, TLSConfig: s.TLSConfig,
			ErrorLog: slog.NewLogLogger(s.logger.Handler(), slog.LevelDebug)}
		s.loops.Go(func() {
			var err error
			if s.TLSConfig != nil {
				err = s.http.ServeTLS(web, "", "")
			} else {
				err = s.http.Serve(web)
			}
			if !errors.Is(err, http.ErrServerClosed) {
				s.fail(err)
			}
		})
	}
	s.loops.Go(s.janitor)
	return nil
}

// resolve fills the settings from the configuration. s.mu is held.
func (s *Server) resolve() {
	s.logger = s.Logger
	if s.logger == nil {
		s.logger = slog.Default()
	}
	s.idleTimeout = positive(s.IdleTimeout, 90*time.Second)
	s.authTimeout = positive(s.AuthTimeout, 10*time.Second)
	s.writeTimeout = positive(s.WriteTimeout, 10*time.Second)
	s.handlerTimeout = positive(s.HandlerTimeout, 30*time.Second)
	s.routeTTL = positive(s.RouteTTL, 2*time.Minute)
	s.maxFrame = positive(s.MaxFrameBytes, 64<<10)
	s.queueSize = positive(s.QueueSize, 256)
	s.sem = make(chan struct{}, positive(s.MaxConcurrency, 128*runtime.GOMAXPROCS(0)))
	s.reg.Store(newRegistry())
	s.router = &Router{Locator: s.Locator, local: s}
	if s.Broker != nil {
		s.router.Publisher = s.Broker
	}
	s.ws.CheckOrigin = s.CheckOrigin
	s.ws.MaxMessageBytes = int64(HeaderSize + s.maxFrame)
	s.ws.WriteTimeout = s.writeTimeout
	s.ws.PingInterval = -1 // Heartbeats are moor frames.
	s.ws.Logger = slog.New(slog.DiscardHandler)
}

func positive[T int | time.Duration](v, def T) T {
	if v > 0 {
		return v
	}
	return def
}

// TCPAddr returns the address of the ListenTCP listener after Start, or nil.
func (s *Server) TCPAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.tcpAddr
}

// WSAddr returns the address of the ListenWS listener after Start, or nil.
func (s *Server) WSAddr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wsAddr
}

// Router returns the server's router after Start: it delivers to the
// cluster and to this node's connections directly.
func (s *Server) Router() *Router {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.router
}

// Stats returns the current connection counts.
func (s *Server) Stats() Stats {
	return Stats{Connections: int(s.count.Load()), Pending: int(s.waiting.Load())}
}

// SetReady sets whether the server admits new connections. Connections
// arriving while it is not ready are asked to reconnect elsewhere. A server
// starts ready; srv withdraws readiness when shutdown begins.
func (s *Server) SetReady(ready bool) { s.notReady.Store(!ready) }

// Serve accepts TCP connections on ln until Shutdown or Close, which close
// it. Call it after Start. It returns nil when the server stops it.
func (s *Server) Serve(ln net.Listener) error {
	s.mu.Lock()
	if !s.started || s.draining {
		s.mu.Unlock()
		ln.Close()
		return errors.New("moor: server is not running")
	}
	s.listeners[ln] = struct{}{}
	s.mu.Unlock()
	return s.accept(ln)
}

func (s *Server) accept(ln net.Listener) error {
	var delay time.Duration
	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.stopping() {
				return nil
			}
			if ne, ok := err.(interface{ Temporary() bool }); ok && ne.Temporary() {
				delay = min(max(2*delay, 5*time.Millisecond), time.Second)
				s.logger.Warn("moor: accept failed", "err", err, "retry", delay)
				select {
				case <-s.done:
					return nil
				case <-time.After(delay):
				}
				continue
			}
			return err
		}
		delay = 0
		if !s.track() {
			conn.Close()
			continue
		}
		go s.serveTCP(conn)
	}
}

// fail reports a listener failure to Wait.
func (s *Server) fail(err error) {
	if err != nil {
		select {
		case s.failed <- err:
		default:
		}
	}
}

func (s *Server) stopping() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.draining
}

// track counts a new connection goroutine unless the server is stopping.
func (s *Server) track() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.started || s.draining {
		return false
	}
	s.conns.Add(1)
	return true
}

// ServeHTTP upgrades a WebSocket request. It authenticates the request
// first: an error other than ErrNoCredentials refuses it with 401, or the
// status of an error that has an HTTPStatus() int method.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.notReady.Load() || !s.track() {
		writeProblem(w, http.StatusServiceUnavailable)
		return
	}
	h := Handshake{Transport: "ws", Request: r, TLS: r.TLS}
	if ap, err := netip.ParseAddrPort(r.RemoteAddr); err == nil {
		h.RemoteAddr = net.TCPAddrFromAddrPort(ap)
	}
	id, err := s.authenticate(h)
	var pre *Identity
	switch {
	case err == nil:
		pre = &id
	case !errors.Is(err, ErrNoCredentials):
		s.observe(Event{Kind: Refused, Transport: "ws", RemoteAddr: h.RemoteAddr, Reason: ReasonUnauthorized, Err: err})
		status := http.StatusUnauthorized
		if se, ok := errors.AsType[interface {
			error
			HTTPStatus() int
		}](err); ok {
			status = se.HTTPStatus()
		}
		writeProblem(w, status)
		s.conns.Done()
		return
	}
	conn, err := s.ws.Upgrade(w, r)
	if err != nil {
		s.conns.Done()
		return
	}
	// The socket's own address, which needs no parsing and works for any
	// network.
	h.RemoteAddr = conn.RemoteAddr()
	// A goroutine of its own lets net/http release the request's buffers.
	go s.serve(&wsTransport{conn: conn}, h, pre)
}

func writeProblem(w http.ResponseWriter, status int) {
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(status)
	fmt.Fprintf(w, `{"type":"about:blank","title":%q,"status":%d}`, http.StatusText(status), status)
}

func (s *Server) serveTCP(conn net.Conn) {
	h := Handshake{Transport: "tcp", RemoteAddr: conn.RemoteAddr()}
	t := &tcpTransport{conn: conn}
	if tc, ok := conn.(*tls.Conn); ok {
		s.addPending(t)
		ctx, cancel := context.WithTimeout(s.base, s.authTimeout)
		err := tc.HandshakeContext(ctx)
		cancel()
		s.removePending(t)
		if err != nil {
			s.observe(Event{Kind: Refused, Transport: "tcp", RemoteAddr: h.RemoteAddr, Reason: ReasonProtocol, Err: err})
			conn.Close()
			s.conns.Done()
			return
		}
		state := tc.ConnectionState()
		h.TLS = &state
	}
	s.serve(t, h, nil)
}

// authenticate runs the Authenticator within AuthTimeout and checks the identity.
func (s *Server) authenticate(h Handshake) (Identity, error) {
	ctx, cancel := context.WithTimeout(s.base, s.authTimeout)
	defer cancel()
	var id Identity
	var err error
	if p := errs.Recover(func() { id, err = s.Auth.Authenticate(ctx, h) }); p != nil {
		s.logger.Error("moor: authenticator panicked", "err", p)
		return Identity{}, p
	}
	if err == nil && (id.User == "" || id.Device == "") {
		err = errors.New("moor: identity needs a user and a device")
	}
	return id, err
}

func (s *Server) addPending(t transport) {
	s.mu.Lock()
	s.pending[t] = struct{}{}
	s.mu.Unlock()
	s.waiting.Add(1)
}

func (s *Server) removePending(t transport) {
	s.mu.Lock()
	delete(s.pending, t)
	s.mu.Unlock()
	s.waiting.Add(-1)
}

// serve runs one connection: authentication, admission, then its frames.
func (s *Server) serve(t transport, h Handshake, pre *Identity) {
	defer s.conns.Done()
	defer t.release()
	s.addPending(t)
	c, authID, ok := s.open(t, h, pre)
	s.removePending(t)
	if !ok {
		t.close()
		return
	}
	c.ctx, c.cancel = context.WithCancel(s.base)
	defer c.cancel()
	if !s.admit(c, authID) {
		t.close()
		return
	}
	s.loop(c)
	s.end(c)
}

// open authenticates a connection and returns it, not yet admitted.
func (s *Server) open(t transport, h Handshake, pre *Identity) (*Conn, uint32, bool) {
	var id Identity
	var authID uint32
	if pre != nil {
		id = *pre
	} else {
		_ = t.setReadDeadline(time.Now().Add(s.authTimeout))
		f, err := t.read(s.maxFrame)
		switch {
		case err != nil:
			if frameError(err) {
				s.refuse(t, h, ReasonProtocol, err.Error(), err)
			} else {
				s.observe(Event{Kind: Refused, Transport: h.Transport, RemoteAddr: h.RemoteAddr, Reason: ReasonProtocol, Err: err})
			}
			return nil, 0, false
		case f.Kind != KindAuth:
			s.refuse(t, h, ReasonProtocol, "expected an auth frame", nil)
			return nil, 0, false
		}
		authID = f.ID
		h.Credentials = bytes.Clone(f.Payload)
		if id, err = s.authenticate(h); err != nil {
			s.logger.Debug("moor: authentication failed", "transport", h.Transport, "remote", h.RemoteAddr, "err", err)
			s.refuse(t, h, ReasonUnauthorized, "unauthorized", err)
			return nil, 0, false
		}
	}
	_ = t.setReadDeadline(time.Time{})
	if id.Session == "" {
		id.Session = rand.Text()
	}
	now := time.Now()
	c := &Conn{s: s, t: t, id: id, transport: h.Transport, remote: h.RemoteAddr, since: now}
	c.touch()
	return c, authID, true
}

// refuse sends a Close frame to a connection that was not admitted and
// waits briefly for the client to close.
func (s *Server) refuse(t transport, h Handshake, reason Reason, text string, err error) {
	s.observe(Event{Kind: Refused, Transport: h.Transport, RemoteAddr: h.RemoteAddr, Reason: reason, Err: err})
	now := time.Now()
	deadline := now.Add(s.writeTimeout)
	if t.write([][]byte{encode(CloseFrame(reason, text))}, deadline) == nil && t.finish(reason, text, deadline) == nil {
		_ = t.setReadDeadline(now.Add(linger))
		t.discard()
	}
}

// frameError reports an error about the client's bytes, which closes with
// ReasonProtocol.
func frameError(err error) bool {
	return errors.Is(err, ErrMalformed) || errors.Is(err, ErrVersion) || errors.Is(err, ErrFrameTooLarge)
}

// admit applies the policies, indexes the connection, sends AuthOK and
// registers its route. It reports false for a connection it refused.
func (s *Server) admit(c *Conn, authID uint32) bool {
	id := &c.id
	var remote []Route
	if s.Locator != nil {
		ctx, cancel := context.WithTimeout(s.base, s.writeTimeout)
		routes, err := s.Locator.Lookup(ctx, id.User)
		cancel()
		if err != nil {
			s.logger.Warn("moor: route lookup failed", "user", id.User, "err", err)
		}
		for _, r := range routes {
			if r.Node != s.Node {
				remote = append(remote, r)
			}
		}
	}
	welcome := encode(Frame{Kind: KindAuthOK, ID: authID, Payload: AppendWelcome(nil, Welcome{
		IdleTimeout: uint32(s.idleTimeout.Milliseconds()),
		Time:        uint64(time.Now().UnixMilli()),
		Session:     id.Session,
	})})
	h := Handshake{Transport: c.transport, RemoteAddr: c.remote}
	if s.notReady.Load() || s.stopping() {
		s.refuse(c.t, h, ReasonReconnect, s.DrainHint, nil)
		return false
	}
	local, others, rejected := s.reg.Load().add(c, s.Policies, remote, func() { _ = c.enqueue(welcome) })
	if rejected {
		s.refuse(c.t, h, ReasonDeviceLimit, "device limit reached", nil)
		return false
	}
	s.count.Add(1 - int64(len(local))) // displaced connections left the index
	if s.stopping() {
		// Shutdown may have passed this shard already.
		c.Close(ReasonReconnect, s.DrainHint)
	}
	for _, v := range local {
		v.c.Close(v.reason, victimText(v.reason))
	}
	if len(others) > 0 {
		ctx, cancel := context.WithTimeout(s.base, s.writeTimeout)
		if err := s.router.evict(ctx, others); err != nil {
			s.logger.Warn("moor: closing devices on other nodes failed", "user", id.User, "err", err)
		}
		cancel()
	}
	if s.Locator != nil {
		ctx, cancel := context.WithTimeout(s.base, s.writeTimeout)
		if err := s.Locator.Register(ctx, s.routeTTL, c.route()); err != nil {
			s.logger.Warn("moor: route registration failed", "user", id.User, "err", err)
		} else {
			c.leased.Store(time.Now().UnixNano())
		}
		cancel()
	}
	s.observe(Event{Kind: Connected, Since: c.since, Identity: c.id, Transport: c.transport, RemoteAddr: c.remote})
	return true
}

func victimText(r Reason) string {
	if r == ReasonReplaced {
		return "signed in again"
	}
	return "another device signed in"
}

// loop reads the frames of an admitted connection until it fails.
func (s *Server) loop(c *Conn) {
	for {
		f, err := c.t.read(s.maxFrame)
		if err != nil {
			if frameError(err) && c.open() {
				c.Close(ReasonProtocol, err.Error())
				c.t.discard()
			}
			return
		}
		c.touch()
		if !c.open() {
			continue // Closing: wait for the client to go.
		}
		switch f.Kind {
		case KindPing:
			_ = c.enqueue(encode(Frame{Kind: KindPong, ID: f.ID}))
		case KindRequest:
			s.handle(c, f)
		case KindRefresh:
			s.refresh(c, f)
		case KindClose:
			c.Close(ReasonNormal, "")
		default:
			c.Close(ReasonProtocol, "unexpected "+f.Kind.String()+" frame")
		}
	}
}

// refresh runs the Authenticator for a Refresh frame and, when it names the
// same connection, takes the new expiry and attributes.
func (s *Server) refresh(c *Conn, f Frame) {
	cur := c.Identity()
	id, err := s.authenticate(Handshake{Transport: c.transport, Credentials: bytes.Clone(f.Payload), RemoteAddr: c.remote, Current: &cur})
	if err == nil && (id.User != cur.User || id.Device != cur.Device ||
		id.Platform != "" && id.Platform != cur.Platform || id.Session != "" && id.Session != cur.Session) {
		err = ErrIdentityChanged
	}
	c.touch()
	if err != nil {
		s.logger.Debug("moor: refresh failed", "user", cur.User, "device", cur.Device, "err", err)
		s.observe(Event{Kind: RefreshFailed, Identity: cur, Transport: c.transport, RemoteAddr: c.remote, Err: err})
		_ = c.Send(Frame{Kind: KindResponse, Flags: FlagError, Command: f.Command, ID: f.ID, Payload: s.errorPayload(err)})
		return
	}
	id.Platform, id.Session = cur.Platform, cur.Session
	c.refreshed.Store(&id)
	_ = c.Send(Frame{Kind: KindResponse, Command: f.Command, ID: f.ID, Payload: AppendExpiry(nil, id.Expires)})
}

// handle runs the Handler for a request within the concurrency limit.
func (s *Server) handle(c *Conn, f Frame) {
	if s.Handler == nil {
		if f.ID != 0 {
			_ = c.Send(Frame{Kind: KindResponse, Flags: FlagError, Command: f.Command, ID: f.ID, Payload: []byte("UNIMPLEMENTED")})
		}
		return
	}
	select {
	case s.sem <- struct{}{}:
	case <-c.ctx.Done():
		return
	}
	defer func() { <-s.sem }()
	c.touch()
	req := &Request{Frame: f, Conn: c}
	ctx, cancel := context.WithTimeout(c.ctx, s.handlerTimeout)
	var err error
	returned := false
	p := errs.Recover(func() { err = s.Handler(ctx, req); returned = true })
	cancel()
	c.touch()
	switch {
	case !returned:
		err = p
		s.logger.Error("moor: handler panicked", "user", c.id.User, "command", f.Command, "err", p)
	case err != nil:
		s.logger.Debug("moor: handler failed", "user", c.id.User, "command", f.Command, "err", err)
	}
	if err != nil && f.ID != 0 && !req.replied {
		_ = req.Fail(s.errorPayload(err))
	}
}

func (s *Server) errorPayload(err error) []byte {
	if s.ErrorPayload != nil {
		return s.ErrorPayload(err)
	}
	if code, ok := errs.Code.From(err); ok && code != "" {
		return []byte(code)
	}
	return []byte("INTERNAL")
}

// end releases an admitted connection.
func (s *Server) end(c *Conn) {
	c.abort(ReasonNormal)
	if s.reg.Load().remove(c) {
		s.count.Add(-1)
	}
	if s.Locator != nil {
		// Close cancels s.base before the connections end; their routes are
		// removed all the same, so that they do not point at a stopped node
		// until they lapse.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(s.base), s.writeTimeout)
		if err := s.Locator.Unregister(ctx, c.route()); err != nil {
			s.logger.Warn("moor: route removal failed", "user", c.id.User, "err", err)
		}
		cancel()
	}
	c.mu.Lock()
	reason := c.reason
	c.mu.Unlock()
	s.observe(Event{Kind: Disconnected, Since: c.since, Identity: c.Identity(), Transport: c.transport, RemoteAddr: c.remote,
		Reason: reason, Duration: time.Since(c.since)})
}

func (s *Server) observe(e Event) {
	if s.Observe == nil {
		return
	}
	if p := errs.Recover(func() { s.Observe(e) }); p != nil {
		s.logger.Error("moor: Observe panicked", "event", e.Kind.String(), "err", p)
	}
}

// Push queues f for the local connections that the targets select and
// returns how many accepted it. A connection that more than one target
// selects receives f once. Use Router.Deliver to reach other nodes too.
func (s *Server) Push(f Frame, targets ...Target) int {
	return s.push(encode(f), targets)
}

func (s *Server) push(b []byte, targets []Target) int {
	n := 0
	for _, c := range s.collect(targets) {
		if c.enqueue(b) == nil {
			n++
		}
	}
	return n
}

// Kick closes the local connections that the targets select with reason
// and text, and returns how many it closed. Use Router.Kick to reach other
// nodes too.
func (s *Server) Kick(reason Reason, text string, targets ...Target) int {
	conns := s.collect(targets)
	for _, c := range conns {
		c.Close(reason, text)
	}
	return len(conns)
}

// KickConnection closes only the local connection recorded by a Connected
// event. It returns false for an incomplete selector or a stale connection.
// Pass the event's Identity and Since unchanged to guard against reconnects
// with the same user, device and session.
func (s *Server) KickConnection(reason Reason, text string, id Identity, since time.Time) bool {
	if id.User == "" || id.Device == "" || id.Session == "" || since.IsZero() {
		return false
	}
	for _, c := range s.collect([]Target{{User: id.User, Device: id.Device, Session: id.Session}}) {
		if c.Since().Equal(since) {
			c.Close(reason, text)
			return true
		}
	}
	return false
}

// collect returns the connections that targets select, each once.
func (s *Server) collect(targets []Target) []*Conn {
	reg := s.reg.Load()
	if reg == nil {
		return nil
	}
	var conns []*Conn
	for i := range targets {
		conns = reg.collect(&targets[i], conns)
	}
	if len(targets) > 1 && len(conns) > 1 {
		seen := make(map[*Conn]struct{}, len(conns))
		kept := conns[:0]
		for _, c := range conns {
			if _, dup := seen[c]; !dup {
				seen[c] = struct{}{}
				kept = append(kept, c)
			}
		}
		conns = kept
	}
	return conns
}
