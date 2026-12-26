package moor

import (
	"context"
	"slices"
	"sync"
	"testing"
	"time"
)

func TestAdmit(t *testing.T) {
	at := func(s int) time.Time { return time.Unix(int64(s), 0) }
	existing := []Route{
		{Device: "p1", Platform: "ios", Session: "s1", Since: at(2)},
		{Device: "p2", Platform: "android", Session: "s2", Since: at(1)},
		{Device: "pc", Platform: "windows", Session: "s3", Since: at(3)},
	}
	sessions := func(vs []victim) []string {
		var out []string
		for _, v := range vs {
			out = append(out, v.Session+":"+v.reason.String())
		}
		return out
	}
	mobile := []Policy{{Platforms: []string{"ios", "android"}, Max: 1}}
	for _, tc := range []struct {
		name     string
		policies []Policy
		newcomer Route
		want     []string
		reject   bool
	}{
		{"no policy", nil, Route{Device: "p3", Platform: "ios", Session: "n"}, nil, false},
		{"same device", nil, Route{Device: "p1", Platform: "ios", Session: "n"}, []string{"s1:replaced"}, false},
		{"same session is itself", nil, Route{Device: "p1", Platform: "ios", Session: "s1"}, nil, false},
		{"oldest mobile closes", mobile, Route{Device: "p3", Platform: "ios", Session: "n"}, []string{"s2:device-limit", "s1:device-limit"}, false},
		{"replace and limit", mobile, Route{Device: "p1", Platform: "ios", Session: "n"}, []string{"s1:replaced", "s2:device-limit"}, false},
		{"other platform", mobile, Route{Device: "mac", Platform: "macos", Session: "n"}, nil, false},
		{"reject", []Policy{{Max: 3, Reject: true}}, Route{Device: "mac", Platform: "macos", Session: "n"}, nil, true},
		{"all platforms", []Policy{{Max: 2}}, Route{Device: "mac", Platform: "macos", Session: "n"}, []string{"s2:device-limit", "s1:device-limit"}, false},
		{"overlapping", []Policy{mobile[0], {Max: 2}}, Route{Device: "p3", Platform: "ios", Session: "n"}, []string{"s2:device-limit", "s1:device-limit"}, false},
		{"unlimited", []Policy{{Max: 0}}, Route{Device: "x", Session: "n"}, nil, false},
	} {
		victims, reject := admit(tc.policies, existing, tc.newcomer)
		if reject != tc.reject || !slices.Equal(sessions(victims), tc.want) {
			t.Errorf("%s: got %v %v", tc.name, sessions(victims), reject)
		}
	}
}

func TestMemoryLocator(t *testing.T) {
	ctx := t.Context()
	now := time.Unix(1000, 0)
	var mu sync.Mutex
	m := &MemoryLocator{now: func() time.Time { mu.Lock(); defer mu.Unlock(); return now }, tick: 5 * time.Millisecond}
	advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }

	type change struct {
		user string
		n    int
	}
	changes := make(chan change, 100)
	wctx, cancel := context.WithCancel(ctx)
	watched := make(chan error, 1)
	go func() {
		watched <- m.Watch(wctx, func(user string, routes []Route) { changes <- change{user, len(routes)} })
	}()
	eventually(t, func() bool { m.mu.Lock(); defer m.mu.Unlock(); return len(m.watchers) == 1 })
	expect := func(want change) {
		t.Helper()
		select {
		case got := <-changes:
			if got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no change %+v", want)
		}
	}

	r1 := Route{User: "alice", Device: "phone", Session: "s1", Node: "a", Since: now}
	m.Register(ctx, time.Minute, r1)
	expect(change{"alice", 1})
	m.Register(ctx, time.Minute, r1) // a refresh is no change
	r2 := r1
	r2.Session, r2.Node, r2.Since = "s2", "b", now.Add(time.Second)
	m.Register(ctx, time.Minute, r2)
	expect(change{"alice", 1})
	m.Register(ctx, time.Minute, r1) // stale: s2 is newer
	routes, _ := m.Lookup(ctx, "alice", "bob")
	if len(routes) != 1 || routes[0].Session != "s2" || !routes[0].Expires.Equal(now.Add(time.Minute)) {
		t.Fatalf("routes %+v", routes)
	}
	m.Unregister(ctx, r1) // not the current session
	m.Register(ctx, time.Second, Route{User: "alice", Device: "desk", Session: "s3", Node: "a"})
	expect(change{"alice", 2})
	advance(2 * time.Second)
	expect(change{"alice", 1}) // desk lapsed
	m.Unregister(ctx, r2)
	expect(change{"alice", 0})
	m.Register(ctx, time.Second, r1)
	expect(change{"alice", 1})
	advance(2 * time.Second)
	expect(change{"alice", 0})
	if routes, _ := m.Lookup(ctx, "alice"); len(routes) != 0 {
		t.Fatalf("routes %+v", routes)
	}

	m.Register(ctx, time.Minute, Route{User: "bob", Device: "a", Session: "1"}, Route{User: "bob", Device: "b", Session: "2"})
	expect(change{"bob", 2})
	m.Unregister(ctx, Route{User: "bob", Device: "a", Session: "1"})
	expect(change{"bob", 1})
	// Going to the background is a change.
	m.Register(ctx, time.Minute, Route{User: "bob", Device: "b", Session: "2", Background: true})
	expect(change{"bob", 1})
	if routes, _ := m.Lookup(ctx, "bob"); len(routes) != 1 || !routes[0].Background {
		t.Fatalf("routes %+v", routes)
	}

	cancel()
	if err := <-watched; err != context.Canceled {
		t.Fatal(err)
	}
	done, stop := context.WithCancel(ctx)
	stop()
	if m.Register(done, time.Second) == nil || m.Unregister(done) == nil {
		t.Fatal("canceled context ignored")
	}
	if _, err := m.Lookup(done); err == nil {
		t.Fatal("canceled context ignored")
	}
	var zero MemoryLocator
	if zero.clock().IsZero() {
		t.Fatal("clock")
	}
	zctx, zcancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer zcancel()
	zero.Watch(zctx, func(string, []Route) {})
}

func TestMemoryLocatorSlowWatcher(t *testing.T) {
	m := &MemoryLocator{}
	m.watchers = map[*memoryWatch]struct{}{{ch: make(chan string)}: {}}
	m.Register(t.Context(), time.Minute, Route{User: "u", Device: "d"}) // dropped, not blocked
}

// TestRouteOfReconnectedSession has a session connect anew while its
// connection of before is still there, as a phone does that changes networks.
func TestRouteOfReconnectedSession(t *testing.T) {
	m, ctx := &MemoryLocator{}, t.Context()
	old := Route{User: "ada", Device: "phone", Session: "s", Node: "a", Since: time.Now()}
	fresh := old
	fresh.Node, fresh.Since = "b", old.Since.Add(time.Second)
	node := func() string {
		t.Helper()
		routes, err := m.Lookup(ctx, "ada")
		if err != nil || len(routes) > 1 {
			t.Fatal(routes, err)
		}
		if len(routes) == 0 {
			return ""
		}
		return routes[0].Node
	}
	for _, step := range []struct {
		do   func() error
		what string
		want string
	}{
		{func() error { return m.Register(ctx, time.Minute, old) }, "connected", "a"},
		{func() error { return m.Register(ctx, time.Minute, fresh) }, "connected anew", "b"},
		{func() error { return m.Register(ctx, time.Minute, old) }, "a refresh of the old one", "b"},
		{func() error { return m.Unregister(ctx, old) }, "the end of the old one", "b"},
		{func() error { return m.Unregister(ctx, fresh) }, "the end of the new one", ""},
	} {
		if err := step.do(); err != nil {
			t.Fatal(err)
		}
		if got := node(); got != step.want {
			t.Fatalf("after %s: %q, want %q", step.what, got, step.want)
		}
	}
}
