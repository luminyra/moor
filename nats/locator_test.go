package nats

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/moor"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// fakeEntry is the latest message of a key.
type fakeEntry struct {
	key   string
	value []byte
	rev   uint64
	op    jetstream.KeyValueOp
	ttl   string
}

func (e *fakeEntry) Bucket() string                  { return "moor_routes" }
func (e *fakeEntry) Key() string                     { return e.key }
func (e *fakeEntry) Value() []byte                   { return e.value }
func (e *fakeEntry) Revision() uint64                { return e.rev }
func (e *fakeEntry) Created() time.Time              { return time.Time{} }
func (e *fakeEntry) Delta() uint64                   { return 0 }
func (e *fakeEntry) Operation() jetstream.KeyValueOp { return e.op }

// fakeKV keeps the latest message of each key, with compare-and-set as a
// JetStream stream applies it. The fake JetStream shares it.
type fakeKV struct {
	jetstream.KeyValue
	mu        sync.Mutex
	rev       uint64
	keys      map[string]*fakeEntry
	watchers  []*fakeWatcher
	failGet   error
	failWrite error
	conflicts int // writes to fail with a conflict before the next succeeds
	cfg       jetstream.KeyValueConfig
	failNew   error
	opened    string // bucket of the last KeyValue
}

func newFakeKV() *fakeKV { return &fakeKV{keys: map[string]*fakeEntry{}} }

// fakeJS is the JetStream context of a fakeKV.
type fakeJS struct {
	jetstream.JetStream
	kv *fakeKV
}

func (f fakeJS) PublishMsg(ctx context.Context, m *natsgo.Msg, opts ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	return f.kv.PublishMsg(ctx, m, opts...)
}

func (f fakeJS) CreateOrUpdateKeyValue(ctx context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	return f.kv.CreateOrUpdateKeyValue(ctx, cfg)
}

func (f fakeJS) KeyValue(ctx context.Context, bucket string) (jetstream.KeyValue, error) {
	return f.kv.open(bucket)
}

func (f *fakeKV) open(bucket string) (jetstream.KeyValue, error) {
	f.opened = bucket
	if f.failNew != nil {
		return nil, f.failNew
	}
	return f, nil
}

func (f *fakeKV) CreateOrUpdateKeyValue(_ context.Context, cfg jetstream.KeyValueConfig) (jetstream.KeyValue, error) {
	f.cfg = cfg
	if f.failNew != nil {
		return nil, f.failNew
	}
	return f, nil
}

func (f *fakeKV) Get(_ context.Context, key string) (jetstream.KeyValueEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGet != nil {
		return nil, f.failGet
	}
	e, ok := f.keys[key]
	if !ok || e.op != jetstream.KeyValuePut {
		return nil, jetstream.ErrKeyNotFound
	}
	c := *e
	return &c, nil
}

// put stores a message after the checks. f.mu is held.
func (f *fakeKV) put(key string, value []byte, op jetstream.KeyValueOp, ttl string) {
	f.rev++
	e := &fakeEntry{key: key, value: value, rev: f.rev, op: op, ttl: ttl}
	f.keys[key] = e
	for _, w := range f.watchers {
		w.ch <- e
	}
}

func (f *fakeKV) fail() error {
	if f.failWrite != nil {
		return f.failWrite
	}
	if f.conflicts > 0 {
		f.conflicts--
		return &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamWrongLastSequenceConstant}
	}
	return nil
}

func (f *fakeKV) Create(_ context.Context, key string, value []byte, _ ...jetstream.KVCreateOpt) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail(); err != nil {
		return 0, err
	}
	if e, ok := f.keys[key]; ok && e.op == jetstream.KeyValuePut {
		return 0, jetstream.ErrKeyExists
	}
	f.put(key, value, jetstream.KeyValuePut, "")
	return f.rev, nil
}

func (f *fakeKV) PublishMsg(_ context.Context, m *natsgo.Msg, _ ...jetstream.PublishOpt) (*jetstream.PubAck, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.fail(); err != nil {
		return nil, err
	}
	key := strings.TrimPrefix(m.Subject, "$KV.moor_routes.")
	want, _ := strconv.ParseUint(m.Header.Get(jetstream.ExpectedLastSubjSeqHeader), 10, 64)
	var last uint64
	if e, ok := f.keys[key]; ok {
		last = e.rev
	}
	if last != want {
		return nil, &jetstream.APIError{ErrorCode: jetstream.JSErrCodeStreamWrongLastSequence}
	}
	op := jetstream.KeyValuePut
	if m.Header.Get("KV-Operation") == "PURGE" {
		op = jetstream.KeyValuePurge
	}
	f.put(key, m.Data, op, m.Header.Get(jetstream.MsgTTLHeader))
	return &jetstream.PubAck{Sequence: f.rev}, nil
}

type fakeWatcher struct {
	ch chan jetstream.KeyValueEntry
}

func (w *fakeWatcher) Updates() <-chan jetstream.KeyValueEntry { return w.ch }
func (w *fakeWatcher) Stop() error                             { return nil }

func (f *fakeKV) WatchAll(context.Context, ...jetstream.WatchOpt) (jetstream.KeyWatcher, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failGet != nil {
		return nil, f.failGet
	}
	w := &fakeWatcher{ch: make(chan jetstream.KeyValueEntry, 100)}
	for _, e := range f.keys {
		w.ch <- e
	}
	w.ch <- nil
	f.watchers = append(f.watchers, w)
	return w, nil
}

// expire deletes a key as its TTL would.
func (f *fakeKV) expire(key string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.put(key, nil, jetstream.KeyValueDelete, "")
}

func newTestLocator(t *testing.T) (*Locator, *fakeKV, *time.Time) {
	t.Helper()
	f := newFakeKV()
	l, err := NewLocator(t.Context(), Config{JetStream: fakeJS{kv: f}})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1000, 0)
	l.now = func() time.Time { return now }
	return l, f, &now
}

func TestNewLocator(t *testing.T) {
	if _, err := NewLocator(t.Context(), Config{}); err == nil {
		t.Fatal("no JetStream")
	}
	f := newFakeKV()
	if _, err := NewLocator(t.Context(), Config{JetStream: fakeJS{kv: f}}); err != nil {
		t.Fatal(err)
	}
	if f.cfg.Bucket != "moor_routes" || f.cfg.History != 1 || f.cfg.Replicas != 1 || f.cfg.LimitMarkerTTL != 15*time.Minute {
		t.Fatalf("config %+v", f.cfg)
	}
	f.failNew = errors.New("no JetStream")
	if _, err := NewLocator(t.Context(), Config{JetStream: fakeJS{kv: f}, Bucket: "b", Replicas: 3, MarkerTTL: time.Minute, Concurrency: 2}); err == nil {
		t.Fatal("bucket error ignored")
	}
	if f.cfg.Bucket != "b" || f.cfg.Replicas != 3 || f.cfg.LimitMarkerTTL != time.Minute {
		t.Fatalf("config %+v", f.cfg)
	}
}

func TestOpenLocator(t *testing.T) {
	if _, err := OpenLocator(t.Context(), Config{}); err == nil {
		t.Fatal("no JetStream")
	}
	f := newFakeKV()
	f.failNew = jetstream.ErrBucketNotFound
	if _, err := OpenLocator(t.Context(), Config{JetStream: fakeJS{kv: f}}); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("missing bucket: %v", err)
	}
	f.failNew = nil
	l, err := OpenLocator(t.Context(), Config{JetStream: fakeJS{kv: f}, Replicas: 3})
	if err != nil {
		t.Fatal(err)
	}
	if f.opened != "moor_routes" || f.cfg.Bucket != "" {
		t.Fatalf("opened %q, created %+v", f.opened, f.cfg)
	}
	if err := l.Register(t.Context(), time.Minute, moor.Route{User: "alice", Device: "phone", Session: "s1", Node: "a"}); err != nil {
		t.Fatal(err)
	}
	routes, err := l.Lookup(t.Context(), "alice")
	if err != nil || len(routes) != 1 {
		t.Fatalf("lookup %v %v", routes, err)
	}
	if f.cfg.Bucket != "" {
		t.Fatal("OpenLocator updated the bucket")
	}
}

func TestRegisterLookupUnregister(t *testing.T) {
	ctx := t.Context()
	l, f, now := newTestLocator(t)
	since := *now
	r1 := moor.Route{User: "alice", Device: "phone", Platform: "ios", Session: "s1", Node: "a", Since: since}
	r2 := moor.Route{User: "alice", Device: "desk", Platform: "macos", Session: "s2", Node: "b", Since: since}
	r3 := moor.Route{User: "bob@example.com", Device: "phone", Session: "s3", Node: "a", Since: since}
	if err := l.Register(ctx, time.Minute, r1, r2, r3); err != nil {
		t.Fatal(err)
	}
	routes, err := l.Lookup(ctx, "alice", "bob@example.com", "nobody")
	if err != nil || len(routes) != 3 {
		t.Fatalf("%v %v", routes, err)
	}
	// Compare times with Equal: a JSON round trip may change their Location.
	got := routes[0]
	if !got.Since.Equal(since) || !got.Expires.Equal(since.Add(time.Minute)) {
		t.Fatalf("route %+v", got)
	}
	got.Since, got.Expires = time.Time{}, time.Time{}
	if got != (moor.Route{User: "alice", Device: "phone", Platform: "ios", Session: "s1", Node: "a"}) {
		t.Fatalf("route %+v", routes[0])
	}
	if _, ok := f.keys[encodeKey("bob@example.com")]; !ok || encodeKey("bob@example.com") == "bob@example.com" {
		t.Fatal("unsafe user not encoded")
	}
	if strings.Contains(string(f.keys["alice"].value), "background") {
		t.Fatalf("foreground route stored with its flag: %s", f.keys["alice"].value)
	}

	// The background flag is stored and kept by refreshes of the same route.
	bg := r2
	bg.Background = true
	if err := l.Register(ctx, time.Minute, bg); err != nil {
		t.Fatal(err)
	}
	routes, _ = l.Lookup(ctx, "alice")
	if i := slices.IndexFunc(routes, func(r moor.Route) bool { return r.Device == "desk" }); i < 0 || !routes[i].Background || routes[0].Background {
		t.Fatalf("routes %+v", routes)
	}

	// A stale refresh of an older connection does not undo a newer one.
	newer := r1
	newer.Session, newer.Node, newer.Since = "s4", "b", since.Add(time.Second)
	l.Register(ctx, time.Minute, newer)
	l.Register(ctx, time.Minute, r1)
	if f.keys["alice"].ttl != "1m1s" {
		t.Fatalf("ttl %q", f.keys["alice"].ttl)
	}
	routes, _ = l.Lookup(ctx, "alice")
	if !slices.ContainsFunc(routes, func(r moor.Route) bool { return r.Session == "s4" }) || len(routes) != 2 {
		t.Fatalf("routes %+v", routes)
	}

	// Lapsed routes disappear and are dropped by the next write.
	*now = now.Add(2 * time.Minute)
	if routes, _ := l.Lookup(ctx, "alice"); len(routes) != 0 {
		t.Fatalf("routes %+v", routes)
	}
	l.Register(ctx, time.Minute, r2)
	if routes, _ := l.Lookup(ctx, "alice"); len(routes) != 1 {
		t.Fatalf("routes %+v", routes)
	}

	// Unregistering another session changes nothing; the last route purges.
	rev := f.keys["alice"].rev
	l.Unregister(ctx, r1)
	if f.keys["alice"].rev != rev {
		t.Fatal("wrote without a change")
	}
	if err := l.Unregister(ctx, r2, r3); err != nil {
		t.Fatal(err)
	}
	if e := f.keys["alice"]; e.op != jetstream.KeyValuePurge || e.ttl != "15m0s" {
		t.Fatalf("entry %+v", e)
	}
	if err := l.Unregister(ctx, r2); err != nil {
		t.Fatal(err)
	}
	// A key with a marker is created again.
	if err := l.Register(ctx, time.Minute, r2); err != nil {
		t.Fatal(err)
	}
	if routes, _ := l.Lookup(ctx, "alice"); len(routes) != 1 {
		t.Fatalf("routes %+v", routes)
	}
}

func TestConflictsAndErrors(t *testing.T) {
	ctx := t.Context()
	l, f, _ := newTestLocator(t)
	r := moor.Route{User: "alice", Device: "phone", Session: "s1", Node: "a"}
	f.conflicts = 3
	if err := l.Register(ctx, time.Minute, r); err != nil {
		t.Fatal(err)
	}
	f.conflicts = 3
	if err := l.Register(ctx, time.Minute, r); err != nil {
		t.Fatal(err)
	}
	f.conflicts = maxAttempts
	if err := l.Register(ctx, time.Minute, r); !errors.Is(err, errConflict) {
		t.Fatal(err)
	}
	f.conflicts = 0
	f.failWrite = errors.New("down")
	if err := l.Register(ctx, time.Minute, r); err == nil {
		t.Fatal("write error ignored")
	}
	f.failWrite = nil
	f.failGet = errors.New("down")
	if err := l.Register(ctx, time.Minute, r); err == nil {
		t.Fatal("read error ignored")
	}
	if _, err := l.Lookup(ctx, "alice", "bob"); err == nil {
		t.Fatal("read error ignored")
	}
	if err := l.Watch(ctx, func(string, []moor.Route) {}); err == nil {
		t.Fatal("watch error ignored")
	}
	f.failGet = nil
	f.keys["alice"].value = []byte("not json")
	if routes, err := l.Lookup(ctx, "alice"); err != nil || len(routes) != 0 {
		t.Fatalf("%v %v", routes, err)
	}
	if err := l.Register(ctx, time.Minute, r); err != nil {
		t.Fatal(err)
	}
	if conflict(errors.New("other")) || !conflict(jetstream.ErrKeyExists) {
		t.Fatal("conflict")
	}
}

func TestConcurrentRegistrations(t *testing.T) {
	ctx := t.Context()
	l, _, _ := newTestLocator(t)
	var wg sync.WaitGroup
	for i := range 20 {
		wg.Go(func() {
			r := moor.Route{User: "alice", Device: "d" + strconv.Itoa(i), Session: strconv.Itoa(i), Node: "n"}
			for {
				err := l.Register(ctx, time.Minute, r)
				if err == nil {
					return
				}
				if !errors.Is(err, errConflict) {
					t.Error(err)
					return
				}
			}
		})
	}
	wg.Wait()
	if routes, _ := l.Lookup(ctx, "alice"); len(routes) != 20 {
		t.Fatalf("%d routes", len(routes))
	}
}

func TestWatch(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	l, f, _ := newTestLocator(t)
	l.Register(ctx, time.Minute, moor.Route{User: "alice", Device: "phone", Session: "s1", Node: "a"})
	type change struct {
		user string
		n    int
	}
	changes := make(chan change, 10)
	done := make(chan error, 1)
	go func() {
		done <- l.Watch(ctx, func(user string, routes []moor.Route) { changes <- change{user, len(routes)} })
	}()
	expect := func(want change) {
		t.Helper()
		if got := <-changes; got != want {
			t.Fatalf("got %+v, want %+v", got, want)
		}
	}
	expect(change{"alice", 1})
	l.Register(ctx, time.Minute, moor.Route{User: "bob/x", Device: "phone", Session: "s2", Node: "a"})
	expect(change{"bob/x", 1})
	f.expire(encodeKey("bob/x"))
	expect(change{"bob/x", 0})
	l.Unregister(ctx, moor.Route{User: "alice", Device: "phone", Session: "s1"})
	expect(change{"alice", 0})
	f.mu.Lock()
	f.watchers[0].ch <- &fakeEntry{key: "=!!", op: jetstream.KeyValuePut}                       // undecodable key
	f.watchers[0].ch <- &fakeEntry{key: "carol", op: jetstream.KeyValuePut, value: []byte("{")} // undecodable value: skipped
	f.watchers[0].ch <- &fakeEntry{key: "dave", op: jetstream.KeyValueDelete}
	f.mu.Unlock()
	expect(change{"dave", 0})
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}

	// A watcher whose updates end.
	f.watchers = nil
	go func() { done <- l.Watch(t.Context(), func(string, []moor.Route) {}) }()
	for {
		f.mu.Lock()
		n := len(f.watchers)
		f.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	close(f.watchers[0].ch)
	if err := <-done; err == nil {
		t.Fatal("ended watch without an error")
	}
	wctx, wcancel := context.WithCancel(t.Context())
	f.watchers = nil
	go func() { done <- l.Watch(wctx, func(string, []moor.Route) {}) }()
	for {
		f.mu.Lock()
		n := len(f.watchers)
		f.mu.Unlock()
		if n == 1 {
			break
		}
		time.Sleep(time.Millisecond)
	}
	wcancel()
	close(f.watchers[0].ch)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

func TestKeys(t *testing.T) {
	for _, user := range []string{"alice", "A-b_9", "", "a.b", "bob@example.com", "用户"} {
		key := encodeKey(user)
		if strings.ContainsAny(key, ".*> ") || key == "" {
			t.Errorf("%q: key %q", user, key)
		}
		if got, ok := decodeKey(key); !ok || got != user {
			t.Errorf("%q: decoded %q", user, got)
		}
	}
}

func TestConflictBackoff(t *testing.T) {
	l, f, _ := newTestLocator(t)
	f.conflicts = 3
	start := time.Now()
	if err := l.Register(t.Context(), time.Minute, moor.Route{User: "a", Device: "phone", Session: "1", Node: "n"}); err != nil || time.Since(start) < 7*time.Millisecond {
		t.Fatal(time.Since(start), err)
	}
}

// TestReconnectedSession has a session connect anew before its connection of
// before has ended, which then leaves the route of the new one alone.
func TestReconnectedSession(t *testing.T) {
	l, _, _ := newTestLocator(t)
	ctx := t.Context()
	old := moor.Route{User: "ada", Device: "phone", Session: "s", Node: "a", Since: time.Now()}
	fresh := old
	fresh.Node, fresh.Since = "b", old.Since.Add(time.Second)
	if err := errors.Join(l.Register(ctx, time.Minute, old), l.Register(ctx, time.Minute, fresh),
		l.Register(ctx, time.Minute, old), l.Unregister(ctx, old)); err != nil {
		t.Fatal(err)
	}
	if routes, err := l.Lookup(ctx, "ada"); err != nil || len(routes) != 1 || routes[0].Node != "b" {
		t.Fatalf("routes %+v, %v", routes, err)
	}
	if err := l.Unregister(ctx, fresh); err != nil {
		t.Fatal(err)
	}
	if routes, err := l.Lookup(ctx, "ada"); err != nil || len(routes) != 0 {
		t.Fatalf("routes %+v, %v", routes, err)
	}
}
