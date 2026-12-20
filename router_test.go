package moor

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/luminyra/dove"
)

// cluster starts nodes that share a locator and an in-process broker.
func cluster(t *testing.T, names []string, mod func(*Server)) ([]*Server, *MemoryLocator, *dove.Direct) {
	t.Helper()
	loc := &MemoryLocator{}
	broker := dove.NewDirect(dove.DirectConfig{})
	t.Cleanup(func() { broker.Close() })
	var nodes []*Server
	for _, name := range names {
		s := &Server{Node: name, Locator: loc, Broker: broker}
		if mod != nil {
			mod(s)
		}
		nodes = append(nodes, start(t, s))
	}
	return nodes, loc, broker
}

func TestDeliverAcrossNodes(t *testing.T) {
	nodes, loc, broker := cluster(t, []string{"a", "b"}, nil)
	a, b := nodes[0], nodes[1]
	alice := connect(t, a, "alice/phone/ios")
	aliceDesk := connect(t, b, "alice/desk/macos")
	bob := connect(t, b, "bob/phone/android")
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice", "bob")
		return len(routes) == 3
	})

	// From node a: bob on b, alice on both.
	push := Frame{Kind: KindPush, Command: 1, Payload: []byte("hello")}
	if err := a.Router().Deliver(t.Context(), push, Target{User: "bob"}, Target{User: "alice", Except: alice.welcome.Session}); err != nil {
		t.Fatal(err)
	}
	if f := bob.recv(); string(f.Payload) != "hello" {
		t.Fatalf("bob got %+v", f)
	}
	if f := aliceDesk.recv(); string(f.Payload) != "hello" {
		t.Fatalf("alice's desk got %+v", f)
	}

	// From a service that is not a node.
	r := &Router{Locator: loc, Publisher: broker}
	if err := r.Deliver(t.Context(), Frame{Kind: KindPush, Payload: []byte("svc")}, Target{User: "alice", Platforms: []string{"ios"}}); err != nil {
		t.Fatal(err)
	}
	if f := alice.recv(); string(f.Payload) != "svc" {
		t.Fatalf("alice got %+v", f)
	}
	if err := r.Deliver(t.Context(), push); err != nil {
		t.Fatal(err)
	}
	if err := r.Deliver(t.Context(), push, Target{User: "nobody"}); err != nil {
		t.Fatal(err)
	}

	// Kick across nodes.
	if err := r.Kick(t.Context(), 200, "admin", Target{User: "bob"}); err != nil {
		t.Fatal(err)
	}
	bob.expectClose(200)
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "bob")
		return len(routes) == 0
	})

	// Without a publisher, remote routes are an error; without a locator,
	// delivery is local only.
	if err := (&Router{Locator: loc}).Deliver(t.Context(), push, Target{User: "alice"}); !errors.Is(err, errNoPublisher) {
		t.Fatalf("got %v", err)
	}
	if err := (&Router{}).Deliver(t.Context(), push, Target{User: "alice"}); err != nil {
		t.Fatal(err)
	}
	if err := (&Router{Locator: failingLocator{}}).Deliver(t.Context(), push, Target{User: "alice"}); err == nil {
		t.Fatal("lookup error ignored")
	}
}

func TestDeliverRoutes(t *testing.T) {
	nodes, loc, broker := cluster(t, []string{"a", "b"}, nil)
	a, b := nodes[0], nodes[1]
	alice := connect(t, a, "alice/phone/ios")
	aliceDesk := connect(t, b, "alice/desk/macos")
	bob := connect(t, b, "bob/phone/android")
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice", "bob")
		return len(routes) == 3
	})
	routes, err := loc.Lookup(t.Context(), "alice", "bob")
	if err != nil {
		t.Fatal(err)
	}

	// A service that is not a node publishes to the nodes of the given
	// routes that the targets select, without a locator.
	r := &Router{Publisher: broker}
	push := Frame{Kind: KindPush, Command: 1, Payload: []byte("hello")}
	if err := r.DeliverRoutes(t.Context(), push, routes, Target{User: "alice", Platforms: []string{"ios"}}); err != nil {
		t.Fatal(err)
	}
	if f := alice.recv(); string(f.Payload) != "hello" {
		t.Fatalf("alice got %+v", f)
	}

	// Only the given routes are used: without bob's, bob is not reached.
	var aliceRoutes []Route
	for _, rt := range routes {
		if rt.User == "alice" {
			aliceRoutes = append(aliceRoutes, rt)
		}
	}
	if err := r.DeliverRoutes(t.Context(), Frame{Kind: KindPush, Payload: []byte("first")}, aliceRoutes, Target{User: "bob"}); err != nil {
		t.Fatal(err)
	}
	// A node's router reaches its own connections directly and the others
	// through the routes.
	if err := a.Router().DeliverRoutes(t.Context(), Frame{Kind: KindPush, Payload: []byte("both")}, routes,
		Target{User: "alice"}, Target{User: "bob"}); err != nil {
		t.Fatal(err)
	}
	for _, c := range []*client{alice, aliceDesk, bob} {
		if f := c.recv(); string(f.Payload) != "both" {
			t.Fatalf("got %+v", f)
		}
	}

	// No targets, or no routes to other nodes, publish nothing; routes to
	// other nodes without a publisher are an error.
	if err := (&Router{}).DeliverRoutes(t.Context(), push, routes); err != nil {
		t.Fatal(err)
	}
	if err := (&Router{}).DeliverRoutes(t.Context(), push, nil, Target{User: "alice"}); err != nil {
		t.Fatal(err)
	}
	if err := (&Router{}).DeliverRoutes(t.Context(), push, routes, Target{User: "alice"}); !errors.Is(err, errNoPublisher) {
		t.Fatalf("got %v", err)
	}
}

func TestPoliciesAcrossNodes(t *testing.T) {
	ev := newEvents()
	nodes, _, _ := cluster(t, []string{"a", "b"}, func(s *Server) {
		s.Policies = []Policy{
			{Platforms: []string{"android", "ios"}, Max: 1},
			{Platforms: []string{"windows"}, Max: 1, Reject: true},
		}
		s.Observe = ev.observe
	})
	a, b := nodes[0], nodes[1]

	phone1 := connect(t, a, "alice/p1/ios")
	ev.wait(t, Connected)
	phone2 := connect(t, b, "alice/p2/android")
	phone1.expectClose(ReasonDeviceLimit)

	// The same device again, on the other node.
	again := connect(t, a, "alice/p2/android")
	phone2.expectClose(ReasonReplaced)

	// The same device on the same node.
	connect(t, a, "alice/p2/android")
	again.expectClose(ReasonReplaced)

	pc := connect(t, b, "alice/pc/windows")
	_ = pc
	refused := dial(t, a)
	refused.send(Frame{Kind: KindAuth, Payload: []byte("alice/pc2/windows")})
	refused.expectClose(ReasonDeviceLimit)
	ev.wait(t, Refused)
}

func TestRouteRefreshAndRemoval(t *testing.T) {
	loc := &MemoryLocator{}
	s := start(t, &Server{Node: "a", Locator: loc, RouteTTL: 300 * time.Millisecond})
	c := connect(t, s, "alice/phone")
	routes, _ := loc.Lookup(t.Context(), "alice")
	if len(routes) != 1 || routes[0].Node != "a" || routes[0].Session != c.welcome.Session {
		t.Fatalf("routes %+v", routes)
	}
	// The route outlives its TTL because it is refreshed.
	first := routes[0].Expires
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice")
		return len(routes) == 1 && routes[0].Expires.Sub(first) > 300*time.Millisecond
	})
	c.close()
	eventually(t, func() bool {
		routes, _ := loc.Lookup(t.Context(), "alice")
		return len(routes) == 0
	})
}

func TestLocatorFailures(t *testing.T) {
	s := start(t, &Server{Node: "a", Locator: failingLocator{}, RouteTTL: 100 * time.Millisecond, Broker: failingPublisher{dove.NewDirect(dove.DirectConfig{})}})
	c := connect(t, s, "alice/phone")
	c.send(Frame{Kind: KindPing})
	c.recvKind(KindPong)
	time.Sleep(100 * time.Millisecond) // refreshes fail
	c.close()
	eventually(t, func() bool { return s.Stats().Connections == 0 })
}

func TestEvictWithoutPublisher(t *testing.T) {
	loc := &MemoryLocator{}
	loc.Register(t.Context(), time.Minute, Route{User: "alice", Device: "old", Platform: "ios", Session: "s0", Node: "elsewhere"})
	s := start(t, &Server{Node: "a", Locator: loc, Policies: []Policy{{Max: 1}}})
	connect(t, s, "alice/new/ios") // the remote eviction fails and is logged
	if err := s.Router().evict(t.Context(), []victim{{User: "x", Node: "n"}}); !errors.Is(err, errNoPublisher) {
		t.Fatal(err)
	}
}

func TestEnvelope(t *testing.T) {
	frame := encode(Frame{Kind: KindPush, Payload: []byte("x")})
	targets := []Target{{User: "u", Device: "d", Session: "s", Except: "e", Platforms: []string{"ios", "android"}}}
	var b []byte
	b = append(b, envVersion, opDeliver, 0, 0, 0, byte(len(frame)))
	b = append(b, frame...)
	b = append(b, 0, 1)
	b = appendTarget(b, &targets[0])
	env, err := decodeEnvelope(b)
	if err != nil || env.op != opDeliver || string(env.frame) != string(frame) || len(env.targets) != 1 ||
		env.targets[0].Except != "e" || !slices.Equal(env.targets[0].Platforms, targets[0].Platforms) {
		t.Fatalf("%+v %v", env, err)
	}
	k := append(appendKick(nil, 300, "why"), 0, 0)
	if env, err := decodeEnvelope(k); err != nil || env.reason != 300 || env.text != "why" {
		t.Fatalf("%+v %v", env, err)
	}
	for _, bad := range [][]byte{
		nil,
		{9},
		{envVersion, 9},
		{envVersion, opDeliver, 0, 0, 0, 1, 0},
		{envVersion, opDeliver, 0, 0, 0, 9},
		append(append([]byte{envVersion, opDeliver, 0, 0, 0, byte(len(frame))}, frame...), 0, 1, 0),
		append(slices.Clone(k), 1),
	} {
		if _, err := decodeEnvelope(bad); err == nil {
			t.Fatalf("decoded %v", bad)
		}
	}
	s := &Server{}
	if err := s.receive(t.Context(), dove.Message{Payload: []byte{1}}); err == nil {
		t.Fatal("received a malformed envelope")
	}
}

func TestInboxDrops(t *testing.T) {
	ev := newEvents()
	broker := dove.NewDirect(dove.DirectConfig{Pending: 1})
	defer broker.Close()
	start(t, &Server{Node: "a", Broker: broker, Observe: ev.observe})
	// Flood the inbox faster than it handles messages.
	for range 5000 {
		broker.Publish(t.Context(), dove.Message{Topic: "a", Payload: []byte{1}})
	}
	if e := ev.wait(t, Dropped); e.Count <= 0 {
		t.Fatalf("event %+v", e)
	}
}

type failingLocator struct{}

func (failingLocator) Register(context.Context, time.Duration, ...Route) error {
	return errors.New("register failed")
}
func (failingLocator) Unregister(context.Context, ...Route) error {
	return errors.New("unregister failed")
}
func (failingLocator) Lookup(context.Context, ...string) ([]Route, error) {
	return nil, errors.New("lookup failed")
}

// failingPublisher listens like its broker but fails to publish.
type failingPublisher struct{ *dove.Direct }

func (failingPublisher) Publish(context.Context, ...dove.Message) error {
	return errors.New("publish failed")
}

type envelopeRecorder struct {
	*dove.Direct
	sizes []int
}

func (r *envelopeRecorder) Publish(_ context.Context, msgs ...dove.Message) error {
	for _, m := range msgs {
		r.sizes = append(r.sizes, int(m.Payload[0])<<8|int(m.Payload[1]))
	}
	return nil
}

func TestChunkRemoteTargets(t *testing.T) {
	p := new(envelopeRecorder)
	targets := make([]Target, 1<<16)
	for i := range targets {
		targets[i].User = "a"
	}
	r := Router{Publisher: p}
	err := r.publish(t.Context(), targets, []Route{{Node: "b", User: "a"}}, func(b []byte) []byte { return b })
	if err != nil || !slices.Equal(p.sizes, []int{65535, 1}) {
		t.Fatal(p.sizes, err)
	}
}
