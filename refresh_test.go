package moor

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestRefresh(t *testing.T) {
	ev := newEvents()
	var refreshes atomic.Int32
	auth := AuthFunc(func(ctx context.Context, h Handshake) (Identity, error) {
		if h.Current == nil {
			return tokenAuth(ctx, h)
		}
		if h.Current.User != "alice" || h.Current.Session == "" || h.Request != nil || h.Transport != "tcp" {
			return Identity{}, errors.New("unexpected handshake")
		}
		n := refreshes.Add(1)
		token := string(h.Credentials)
		if rest, ok := strings.CutPrefix(token, "session:"); ok {
			// The same identity, naming the session itself or another.
			if rest == "" {
				rest = h.Current.Session
			}
			return Identity{User: "alice", Device: "phone", Platform: "ios", Session: rest, Expires: time.Now().Add(2 * time.Hour)}, nil
		}
		id, err := tokenAuth(ctx, h)
		id.Attrs = map[string]string{"n": string(rune('0' + n))}
		return id, err
	})
	// A long idle timeout keeps the sweeps below from closing for idleness.
	s := start(t, &Server{Auth: auth, Observe: ev.observe, IdleTimeout: 24 * time.Hour})
	c := connect(t, s, "alice/phone/ios/5m")
	conn := s.collect([]Target{{User: "alice"}})[0]
	first := conn.Identity()
	refresh := func(id uint32, token string) Frame {
		t.Helper()
		c.send(Frame{Kind: KindRefresh, Command: 3, ID: id, Payload: []byte(token)})
		f := c.recv()
		if f.Kind != KindResponse || f.ID != id || f.Command != 3 {
			t.Fatalf("got %+v", f)
		}
		return f
	}

	// A fresh token moves the expiry and replaces the attributes.
	f := refresh(5, "alice/phone/ios/1h")
	exp, err := ParseExpiry(f.Payload)
	if f.Flags != 0 || err != nil || time.Until(exp) < 59*time.Minute || time.Until(exp) > time.Hour {
		t.Fatalf("got %+v %v %v", f, exp, err)
	}
	id := conn.Identity()
	if id.Expires.UnixMilli() != exp.UnixMilli() || id.Attrs["n"] != "1" || id.Session != first.Session || id.Platform != "ios" {
		t.Fatalf("identity %+v", id)
	}
	// An empty platform keeps the connection's.
	if f := refresh(6, "alice/phone//1h"); f.Flags != 0 || conn.Identity().Platform != "ios" {
		t.Fatalf("got %+v %+v", f, conn.Identity())
	}

	// Failures leave the identity alone.
	for _, token := range []string{"bob/phone/ios/1h", "alice/tablet/ios/1h", "alice/phone/android/1h", "session:other"} {
		f := refresh(7, token)
		if f.Flags != FlagError || string(f.Payload) != "MOOR_IDENTITY_CHANGED" {
			t.Fatalf("%s: got %+v", token, f)
		}
		if e := ev.wait(t, RefreshFailed); !errors.Is(e.Err, ErrIdentityChanged) || e.Identity.User != "alice" {
			t.Fatalf("event %+v", e)
		}
	}
	if f := refresh(8, "bad/phone"); f.Flags != FlagError || string(f.Payload) != "INTERNAL" {
		t.Fatalf("got %+v", f)
	}
	if conn.Identity().Attrs["n"] != "2" {
		t.Fatalf("identity %+v", conn.Identity())
	}

	// The same session, named, succeeds; the janitor honors the new expiry.
	if f := refresh(9, "session:"); f.Flags != 0 {
		t.Fatalf("got %+v", f)
	}
	for i := range shardCount {
		s.sweep(i, time.Now().Add(90*time.Minute))
	}
	c.send(Frame{Kind: KindPing, ID: 1})
	c.recvKind(KindPong)
	for i := range shardCount {
		s.sweep(i, time.Now().Add(3*time.Hour))
	}
	c.expectClose(ReasonExpired)
	if e := ev.wait(t, Disconnected); e.Identity.Expires.Before(time.Now().Add(time.Hour)) {
		t.Fatalf("disconnected %+v", e)
	}
}

func TestReconnect(t *testing.T) {
	for r, want := range map[Reason]bool{
		ReasonNormal: false, ReasonUnauthorized: false, ReasonExpired: true, ReasonReplaced: false,
		ReasonKicked: false, ReasonDeviceLimit: false, ReasonReconnect: true, ReasonOverloaded: true,
		ReasonIdle: true, ReasonProtocol: false, 10: false, 99: false,
		100: true, 499: true, 500: false, 999: false, 1000: false,
	} {
		if r.Reconnect() != want {
			t.Errorf("%v: Reconnect() = %v", r, !want)
		}
	}
}

func TestExpiry(t *testing.T) {
	at := time.UnixMilli(1765700000123)
	b := AppendExpiry(nil, at)
	if len(b) != 8 {
		t.Fatal(len(b))
	}
	if got, err := ParseExpiry(append(b, 9)); err != nil || !got.Equal(at) {
		t.Fatalf("%v %v", got, err)
	}
	if got, err := ParseExpiry(AppendExpiry(nil, time.Time{})); err != nil || !got.IsZero() {
		t.Fatalf("%v %v", got, err)
	}
	if got, _ := ParseExpiry(AppendExpiry(nil, time.Unix(-5, 0))); got.UnixMilli() != 1 {
		t.Fatalf("before the epoch: %v", got)
	}
	if _, err := ParseExpiry(b[:7]); !errors.Is(err, ErrMalformed) {
		t.Fatal(err)
	}
}

func TestBackground(t *testing.T) {
	loc := &MemoryLocator{}
	var calls atomic.Int32
	s := start(t, &Server{Node: "a", Locator: loc, RouteTTL: 300 * time.Millisecond,
		Handler: func(ctx context.Context, req *Request) error {
			calls.Add(1)
			if err := req.Conn.SetBackground(ctx, req.Command == 1); err != nil {
				return err
			}
			return req.Reply(nil)
		}})
	c := connect(t, s, "alice/phone/ios")
	background := func() bool {
		t.Helper()
		routes, err := loc.Lookup(t.Context(), "alice")
		if err != nil || len(routes) != 1 {
			t.Fatalf("routes %+v %v", routes, err)
		}
		return routes[0].Background
	}
	expires := func() time.Time {
		routes, _ := loc.Lookup(t.Context(), "alice")
		if len(routes) != 1 {
			return time.Time{}
		}
		return routes[0].Expires
	}
	if background() {
		t.Fatal("a new connection is in the background")
	}
	c.send(Frame{Kind: KindRequest, Command: 1, ID: 1})
	if f := c.recv(); f.Flags != 0 || !background() {
		t.Fatalf("got %+v", f)
	}
	conn := s.collect([]Target{{User: "alice"}})[0]
	if !conn.Background() {
		t.Fatal("flag not set")
	}
	// Refreshes keep the flag, and frames still arrive.
	first := expires()
	eventually(t, func() bool { return expires().Sub(first) > 300*time.Millisecond })
	if !background() || s.Push(Frame{Kind: KindPush}, Target{User: "alice"}) != 1 {
		t.Fatal("background route lost")
	}
	c.recvKind(KindPush)
	c.send(Frame{Kind: KindRequest, Command: 2, ID: 2})
	if f := c.recv(); f.Flags != 0 || background() {
		t.Fatalf("got %+v", f)
	}

	c.close()
	eventually(t, func() bool { return s.Stats().Connections == 0 })
	if err := conn.SetBackground(t.Context(), true); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}

	// Without a locator the flag is local.
	local := start(t, &Server{})
	connect(t, local, "bob/phone")
	bob := local.collect([]Target{{User: "bob"}})[0]
	if err := bob.SetBackground(t.Context(), true); err != nil || !bob.Background() {
		t.Fatal(err)
	}

	// A failing locator reports its error and keeps the flag.
	failing := start(t, &Server{Node: "a", Locator: failingLocator{}})
	connect(t, failing, "carol/phone")
	carol := failing.collect([]Target{{User: "carol"}})[0]
	if err := carol.SetBackground(t.Context(), true); err == nil || !carol.Background() || !carol.route().Background {
		t.Fatal(err)
	}
}

// hookLocator runs a hook before each registration.
type hookLocator struct {
	MemoryLocator
	hook atomic.Pointer[func()]
}

func (h *hookLocator) Register(ctx context.Context, ttl time.Duration, routes ...Route) error {
	if fn := h.hook.Swap(nil); fn != nil {
		(*fn)()
	}
	return h.MemoryLocator.Register(ctx, ttl, routes...)
}

func TestBackgroundRaces(t *testing.T) {
	loc := &hookLocator{}
	s := start(t, &Server{Node: "a", Locator: loc})
	c := connect(t, s, "alice/phone")
	conn := s.collect([]Target{{User: "alice"}})[0]
	// The welcome goes out before the first registration: wait for it, or
	// it may take the hook and lease the route after leased.Store(0).
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice")
		return len(routes) == 1 && conn.leased.Load() != 0
	})

	// SetBackground during a janitor refresh: the refresh registers the
	// route again with the new flag.
	flip := func() { conn.background.Store(true) }
	loc.hook.Store(&flip)
	conn.leased.Store(0)
	for i := range shardCount {
		s.sweep(i, time.Now())
	}
	if routes, _ := loc.Lookup(t.Context(), "alice"); len(routes) != 1 || !routes[0].Background {
		t.Fatalf("routes %+v", routes)
	}

	// A connection that closes while SetBackground registers removes the
	// route again.
	closing := func() { conn.Close(ReasonNormal, "") }
	loc.hook.Store(&closing)
	if err := conn.SetBackground(t.Context(), false); !errors.Is(err, ErrClosed) {
		t.Fatal(err)
	}
	c.expectClose(ReasonNormal)
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice")
		return len(routes) == 0
	})
}
