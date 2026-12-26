package moor

import (
	"context"
	"slices"
	"sync"
	"time"
)

// Route records that a user's device is connected to a node.
type Route struct {
	User     string
	Device   string
	Platform string
	// Session identifies the connection, as in Identity.
	Session string
	// Node is the ID of the moor node that holds the connection.
	Node string
	// Since is when the connection was accepted.
	Since time.Time
	// Background reports that the client's app runs in the background, as
	// it said through Conn.SetBackground. Frames still reach it; a message
	// service may also send an offline push notification.
	Background bool
	// Expires is when the route lapses unless refreshed. Lookup sets it;
	// Register ignores it.
	Expires time.Time
}

// Target selects connections of one user.
type Target struct {
	// User is required.
	User string
	// Device, when set, selects only that device.
	Device string
	// Session, when set, selects only that connection.
	Session string
	// Platforms, when set, selects only devices of these platforms.
	Platforms []string
	// Except skips the connection with this session, such as the sender's
	// own when syncing a message to the user's other devices.
	Except string
}

// match reports whether t selects the connection of the given device,
// platform and session.
func (t *Target) match(user, device, platform, session string) bool {
	switch {
	case t.User != user,
		t.Device != "" && t.Device != device,
		t.Session != "" && t.Session != session,
		t.Except != "" && t.Except == session:
		return false
	}
	return len(t.Platforms) == 0 || slices.Contains(t.Platforms, platform)
}

// Locator is the cluster's directory of routes. Implementations must be
// safe for concurrent use. A route is a lease: it lapses at the TTL given
// to Register unless registered again.
type Locator interface {
	// Register records routes, or refreshes them, for ttl. A route
	// replaces the route of the same user and device, with its Background
	// flag, unless that one has a later Since, so that a stale refresh does
	// not undo a reconnection.
	Register(ctx context.Context, ttl time.Duration, routes ...Route) error
	// Unregister removes each route whose user, device and session match,
	// unless it has a later Since: a session that reconnected before its
	// connection of before ended keeps the route of the new one.
	Unregister(ctx context.Context, routes ...Route) error
	// Lookup returns the live routes of the users.
	Lookup(ctx context.Context, users ...string) ([]Route, error)
}

// Watcher is a Locator that reports changes, for presence.
type Watcher interface {
	// Watch calls fn with the live routes of each user whose devices or
	// connections change, including when a route lapses, until ctx ends.
	// An empty slice means the user is offline. Calls are sequential.
	Watch(ctx context.Context, fn func(user string, routes []Route)) error
}

// MemoryLocator is a Locator and Watcher in memory, for tests and for a
// single node. Its zero value is ready to use.
type MemoryLocator struct {
	mu       sync.Mutex
	users    map[string][]Route
	watchers map[*memoryWatch]struct{}
	// now and tick are replaced by tests.
	now  func() time.Time
	tick time.Duration
}

type memoryWatch struct {
	ch chan string
}

func (m *MemoryLocator) clock() time.Time {
	if m.now != nil {
		return m.now()
	}
	return time.Now()
}

// Register records routes for ttl.
func (m *MemoryLocator) Register(ctx context.Context, ttl time.Duration, routes ...Route) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.users == nil {
		m.users = make(map[string][]Route)
	}
	now := m.clock()
	changed := map[string]bool{}
	for _, r := range routes {
		r.Expires = now.Add(ttl)
		list := live(m.users[r.User], now)
		i := slices.IndexFunc(list, func(o Route) bool { return o.Device == r.Device })
		switch {
		case i < 0:
			list = append(list, r)
			changed[r.User] = true
		case list[i].Since.After(r.Since):
			// A newer connection of the device holds the route.
		default:
			if list[i].Session != r.Session || list[i].Node != r.Node || list[i].Background != r.Background {
				changed[r.User] = true
			}
			list[i] = r
		}
		m.users[r.User] = list
	}
	for user := range changed {
		m.notifyLocked(user)
	}
	return nil
}

// Unregister removes routes.
func (m *MemoryLocator) Unregister(ctx context.Context, routes ...Route) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, r := range routes {
		list := m.users[r.User]
		n := len(list)
		list = slices.DeleteFunc(list, func(o Route) bool { return o.Device == r.Device && o.Session == r.Session && !o.Since.After(r.Since) })
		if len(list) == 0 {
			delete(m.users, r.User)
		} else {
			m.users[r.User] = list
		}
		if len(list) != n {
			m.notifyLocked(r.User)
		}
	}
	return nil
}

// Lookup returns the live routes of users.
func (m *MemoryLocator) Lookup(ctx context.Context, users ...string) ([]Route, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock()
	var out []Route
	for _, u := range users {
		for _, r := range m.users[u] {
			if r.Expires.After(now) {
				out = append(out, r)
			}
		}
	}
	return out, nil
}

// Watch reports changes until ctx ends. It checks for lapsed routes every
// second.
func (m *MemoryLocator) Watch(ctx context.Context, fn func(user string, routes []Route)) error {
	w := &memoryWatch{ch: make(chan string, 1024)}
	m.mu.Lock()
	if m.watchers == nil {
		m.watchers = make(map[*memoryWatch]struct{})
	}
	m.watchers[w] = struct{}{}
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		delete(m.watchers, w)
		m.mu.Unlock()
	}()
	tick := m.tick
	if tick <= 0 {
		tick = time.Second
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case user := <-w.ch:
			routes, _ := m.Lookup(context.WithoutCancel(ctx), user)
			fn(user, routes)
		case <-ticker.C:
			m.expire()
		}
	}
}

// expire drops lapsed routes and notifies watchers of their users.
func (m *MemoryLocator) expire() {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.clock()
	for user, list := range m.users {
		kept := live(list, now)
		if len(kept) == len(list) {
			continue
		}
		if len(kept) == 0 {
			delete(m.users, user)
		} else {
			m.users[user] = kept
		}
		m.notifyLocked(user)
	}
}

func (m *MemoryLocator) notifyLocked(user string) {
	for w := range m.watchers {
		select {
		case w.ch <- user:
		default: // A watcher that falls behind misses the change.
		}
	}
}

// live returns the routes of list that have not lapsed, reusing list.
func live(list []Route, now time.Time) []Route {
	return slices.DeleteFunc(list, func(r Route) bool { return !r.Expires.After(now) })
}
