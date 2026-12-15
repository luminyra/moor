package moor

import (
	"context"
	"encoding/binary"
	"errors"
	"slices"

	"github.com/luminyra/dove"
)

// Router delivers frames to connections anywhere in the cluster. It looks
// up the routes of the targeted users and publishes one or more messages to the
// inbox of each node that holds a selected connection, which pushes the
// frame to its local connections. A service that is not a moor node uses a
// Router of its own; a node uses Server.Router, which also reaches its own
// connections without the broker.
//
// Delivery is at most once. A frame is lost when a route is stale, when the
// node's inbox falls behind or when the client is reconnecting, so clients
// recover gaps from the per-conversation sequence numbers of the messages
// they receive. Frames to one user from one Router arrive in order.
type Router struct {
	// Locator finds the routes. Required to reach other nodes.
	Locator Locator
	// Publisher sends to node inboxes, usually the dove.DirectBroker that
	// the nodes listen on. Required to reach other nodes.
	Publisher dove.Publisher

	local *Server
}

// Envelope operations between nodes.
const (
	envVersion = 1
	opDeliver  = 1
	opKick     = 2
)

// errNoPublisher reports routes to other nodes without a Publisher.
var errNoPublisher = errors.New("moor: routes lead to other nodes but the router has no Publisher")

// Deliver sends f to the connections that the targets select, on every
// node. It returns once the messages are handed to the publisher.
func (r *Router) Deliver(ctx context.Context, f Frame, targets ...Target) error {
	frame := encode(f)
	return r.route(ctx, targets, func(local *Server, ts []Target) { local.push(frame, ts) }, deliverHead(frame))
}

// DeliverRoutes is Deliver with routes that the caller already looked up,
// such as with Locator.Lookup to decide on offline push notifications, so
// that the users are not looked up again. It applies the targets to routes,
// ignoring routes that no target selects, and publishes like Deliver; a
// node's own router still reaches its local connections directly. A device
// that connects after the lookup misses the frame, as with a stale route.
func (r *Router) DeliverRoutes(ctx context.Context, f Frame, routes []Route, targets ...Target) error {
	if len(targets) == 0 {
		return nil
	}
	frame := encode(f)
	if r.local != nil {
		r.local.push(frame, targets)
	}
	return r.publish(ctx, targets, routes, deliverHead(frame))
}

func deliverHead(frame []byte) func([]byte) []byte {
	return func(b []byte) []byte {
		b = append(b, envVersion, opDeliver)
		b = binary.BigEndian.AppendUint32(b, uint32(len(frame)))
		return append(b, frame...)
	}
}

// Kick closes the connections that the targets select, on every node, with
// reason and text.
func (r *Router) Kick(ctx context.Context, reason Reason, text string, targets ...Target) error {
	return r.route(ctx, targets, func(local *Server, ts []Target) { local.Kick(reason, text, ts...) },
		func(b []byte) []byte { return appendKick(b, reason, text) })
}

func appendKick(b []byte, reason Reason, text string) []byte {
	b = append(b, envVersion, opKick)
	b = binary.BigEndian.AppendUint16(b, uint16(reason))
	return appendString(b, truncate(text, MaxCloseText))
}

// route applies the targets to the local server directly, looks up their
// routes and publishes an envelope to each other node.
func (r *Router) route(ctx context.Context, targets []Target, apply func(*Server, []Target), head func([]byte) []byte) error {
	if len(targets) == 0 {
		return nil
	}
	if r.local != nil {
		apply(r.local, targets)
	}
	if r.Locator == nil {
		return nil
	}
	users := make([]string, 0, len(targets))
	seen := make(map[string]bool, len(targets))
	for _, t := range targets {
		if !seen[t.User] {
			seen[t.User] = true
			users = append(users, t.User)
		}
	}
	routes, err := r.Locator.Lookup(ctx, users...)
	if err != nil {
		return err
	}
	return r.publish(ctx, targets, routes, head)
}

// publish groups the targets by the nodes of the routes they select, other
// than the local node, and publishes an envelope to each.
func (r *Router) publish(ctx context.Context, targets []Target, routes []Route, head func([]byte) []byte) error {
	var nodes []string
	byNode := map[string][]int{}
	byUser := make(map[string][]int)
	for i, t := range targets {
		byUser[t.User] = append(byUser[t.User], i)
	}
	seen := make(map[struct {
		node  string
		index int
	}]bool)
	for _, rt := range routes {
		if r.local != nil && rt.Node == r.local.Node {
			continue
		}
		for _, i := range byUser[rt.User] {
			key := struct {
				node  string
				index int
			}{rt.Node, i}
			if seen[key] || !targets[i].match(rt.User, rt.Device, rt.Platform, rt.Session) {
				continue
			}
			seen[key] = true
			if _, ok := byNode[rt.Node]; !ok {
				nodes = append(nodes, rt.Node)
			}
			byNode[rt.Node] = append(byNode[rt.Node], i)
		}
	}
	if len(nodes) == 0 {
		return nil
	}
	if r.Publisher == nil {
		return errNoPublisher
	}
	msgs := make([]dove.Message, 0, len(nodes))
	for _, node := range nodes {
		for idx := range slices.Chunk(byNode[node], 1<<16-1) {
			b := head(nil)
			b = binary.BigEndian.AppendUint16(b, uint16(len(idx)))
			for _, i := range idx {
				b = appendTarget(b, &targets[i])
			}
			msgs = append(msgs, dove.Message{Topic: node, Payload: b})
		}
	}
	return r.Publisher.Publish(ctx, msgs...)
}

// evict closes connections on other nodes that an admission displaced.
func (r *Router) evict(ctx context.Context, victims []victim) error {
	if r.Publisher == nil {
		return errNoPublisher
	}
	msgs := make([]dove.Message, 0, len(victims))
	for _, v := range victims {
		b := appendKick(nil, v.reason, victimText(v.reason))
		b = binary.BigEndian.AppendUint16(b, 1)
		b = appendTarget(b, &Target{User: v.User, Session: v.Session})
		msgs = append(msgs, dove.Message{Topic: v.Node, Payload: b})
	}
	return r.Publisher.Publish(ctx, msgs...)
}

func appendString(b []byte, s string) []byte {
	s = s[:min(len(s), 0xffff)]
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

func appendTarget(b []byte, t *Target) []byte {
	b = appendString(b, t.User)
	b = appendString(b, t.Device)
	b = appendString(b, t.Session)
	b = appendString(b, t.Except)
	b = append(b, byte(min(len(t.Platforms), 255)))
	for _, p := range t.Platforms[:min(len(t.Platforms), 255)] {
		b = appendString(b, p)
	}
	return b
}

// envelope is a decoded message between nodes.
type envelope struct {
	op      byte
	frame   []byte
	reason  Reason
	text    string
	targets []Target
}

// decoder reads an envelope, remembering the first failure.
type decoder struct {
	b   []byte
	bad bool
}

func (d *decoder) take(n int) []byte {
	if d.bad || len(d.b) < n {
		d.bad = true
		return nil
	}
	v := d.b[:n:n]
	d.b = d.b[n:]
	return v
}

func (d *decoder) u8() byte {
	if v := d.take(1); v != nil {
		return v[0]
	}
	return 0
}

func (d *decoder) u16() int {
	if v := d.take(2); v != nil {
		return int(binary.BigEndian.Uint16(v))
	}
	return 0
}

func (d *decoder) str() string { return string(d.take(d.u16())) }

var errEnvelope = errors.New("moor: malformed envelope")

func decodeEnvelope(b []byte) (envelope, error) {
	d := decoder{b: b}
	var env envelope
	if d.u8() != envVersion {
		return env, errEnvelope
	}
	switch env.op = d.u8(); env.op {
	case opDeliver:
		n := 0
		if v := d.take(4); v != nil {
			n = int(binary.BigEndian.Uint32(v))
		}
		env.frame = d.take(n)
		if !d.bad {
			if _, err := ParseFrame(env.frame); err != nil {
				return env, errEnvelope
			}
		}
	case opKick:
		env.reason = Reason(d.u16())
		env.text = d.str()
	default:
		return env, errEnvelope
	}
	n := d.u16()
	for range n {
		if d.bad {
			break
		}
		t := Target{User: d.str(), Device: d.str(), Session: d.str(), Except: d.str()}
		for range int(d.u8()) {
			t.Platforms = append(t.Platforms, d.str())
		}
		env.targets = append(env.targets, t)
	}
	if d.bad || len(d.b) != 0 {
		return env, errEnvelope
	}
	return env, nil
}

// receive applies an envelope from another node to local connections.
func (s *Server) receive(_ context.Context, msg dove.Message) error {
	env, err := decodeEnvelope(msg.Payload)
	if err != nil {
		return err
	}
	if env.op == opDeliver {
		s.push(env.frame, env.targets)
	} else {
		s.Kick(env.reason, env.text, env.targets...)
	}
	return nil
}
