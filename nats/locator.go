// Package nats implements moor's Locator on a NATS JetStream key-value
// bucket, with a per-key TTL so that the routes of a node that dies lapse
// on their own, and Watch for presence.
//
// Each user has one key whose value lists the user's routes, so that a
// lookup is a single read. Writes compare the revision and retry on a
// conflict, so nodes that register devices of one user at once do not
// overwrite each other. Every write sets the key's TTL to the latest expiry
// of its routes; the server deletes a key that nobody refreshes and leaves
// a marker that watchers see. It needs NATS Server 2.11 or later.
package nats

import (
	"cmp"
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/luminyra/moor"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// Config selects the bucket of a Locator.
type Config struct {
	// JetStream is the application's JetStream context. Required.
	JetStream jetstream.JetStream `json:"-"`
	// Bucket names the key-value bucket, which NewLocator creates or
	// updates and OpenLocator expects to exist. Empty selects moor_routes.
	Bucket string `json:"bucket" env:"NATS_ROUTES_BUCKET" default:"moor_routes"`
	// Replicas is the bucket's replication factor. Zero selects one.
	Replicas int `json:"replicas" env:"NATS_ROUTES_REPLICAS" default:"1"`
	// MarkerTTL is how long the bucket keeps the marker of a key that
	// lapsed or was removed, for watchers that reconnect. Zero selects 15
	// minutes.
	MarkerTTL time.Duration `json:"marker_ttl" env:"NATS_ROUTES_MARKER_TTL" default:"15m"`
	// Concurrency bounds the keys that one call reads or writes in
	// parallel. Zero selects 32.
	Concurrency int `json:"concurrency" env:"NATS_ROUTES_CONCURRENCY" default:"32"`
}

// Locator is a moor.Locator and moor.Watcher on a JetStream key-value
// bucket. It is safe for concurrent use.
type Locator struct {
	kv     jetstream.KeyValue
	js     jetstream.JetStream
	cfg    Config
	prefix string // subject of a key without the key
	now    func() time.Time
}

var (
	_ moor.Locator = (*Locator)(nil)
	_ moor.Watcher = (*Locator)(nil)
)

// maxAttempts bounds the retries of a write that keeps conflicting.
const maxAttempts = 16

// errConflict reports a write that lost every compare-and-set.
var errConflict = errors.New("moor/nats: too many concurrent updates")

// NewLocator creates or updates the bucket and returns a Locator on it.
// Use it on the nodes that own the bucket; a process that only looks
// routes up or watches them uses OpenLocator.
func NewLocator(ctx context.Context, cfg Config) (*Locator, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	kv, err := cfg.JetStream.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:         cfg.Bucket,
		Description:    "moor routes: user -> devices -> node",
		History:        1,
		Replicas:       cfg.Replicas,
		LimitMarkerTTL: cfg.MarkerTTL,
	})
	if err != nil {
		return nil, fmt.Errorf("moor/nats: bucket %s: %w", cfg.Bucket, err)
	}
	return newLocator(kv, cfg), nil
}

// OpenLocator returns a Locator on an existing bucket without creating or
// updating it, so it neither changes the bucket's replicas or marker TTL
// nor needs permission to manage the stream: only to read its info and
// keys. Use it in processes that look routes up or watch them, such as
// backends that deliver through the nodes; Replicas is ignored. When the
// bucket does not exist yet, the error wraps jetstream.ErrBucketNotFound.
func OpenLocator(ctx context.Context, cfg Config) (*Locator, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	kv, err := cfg.JetStream.KeyValue(ctx, cfg.Bucket)
	if err != nil {
		return nil, fmt.Errorf("moor/nats: bucket %s: %w", cfg.Bucket, err)
	}
	return newLocator(kv, cfg), nil
}

func (cfg Config) withDefaults() (Config, error) {
	if cfg.JetStream == nil {
		return cfg, errors.New("moor/nats: JetStream is required")
	}
	cfg.Bucket = cmp.Or(cfg.Bucket, "moor_routes")
	if cfg.Replicas <= 0 {
		cfg.Replicas = 1
	}
	if cfg.MarkerTTL <= 0 {
		cfg.MarkerTTL = 15 * time.Minute
	}
	if cfg.Concurrency <= 0 {
		cfg.Concurrency = 32
	}
	return cfg, nil
}

func newLocator(kv jetstream.KeyValue, cfg Config) *Locator {
	return &Locator{kv: kv, js: cfg.JetStream, cfg: cfg, prefix: "$KV." + cfg.Bucket + ".", now: time.Now}
}

// entry is the value of a user's key.
type entry struct {
	User   string  `json:"user"`
	Routes []route `json:"routes"`
}

type route struct {
	Device   string    `json:"device"`
	Platform string    `json:"platform,omitempty"`
	Session  string    `json:"session"`
	Node     string    `json:"node"`
	Since    time.Time `json:"since"`
	// Background is omitted while false, so values written by v0.1.0
	// read as foreground routes.
	Background bool      `json:"background,omitzero"`
	Expires    time.Time `json:"expires"`
}

// Register records or refreshes routes for ttl, one write per user.
func (l *Locator) Register(ctx context.Context, ttl time.Duration, routes ...moor.Route) error {
	return l.perUser(ctx, routes, func(user string, rs []moor.Route) error {
		return l.update(ctx, user, func(cur []route, now time.Time) ([]route, bool) {
			for _, r := range rs {
				i := slices.IndexFunc(cur, func(o route) bool { return o.Device == r.Device })
				if i >= 0 && cur[i].Since.After(r.Since) {
					continue // A newer connection of the device holds the route.
				}
				nr := route{Device: r.Device, Platform: r.Platform, Session: r.Session, Node: r.Node, Since: r.Since,
					Background: r.Background, Expires: now.Add(ttl)}
				if i >= 0 {
					cur[i] = nr
				} else {
					cur = append(cur, nr)
				}
			}
			return cur, true
		})
	})
}

// Unregister removes the routes whose device and session match, but for those
// with a later Since, which are of a newer connection of the session.
func (l *Locator) Unregister(ctx context.Context, routes ...moor.Route) error {
	return l.perUser(ctx, routes, func(user string, rs []moor.Route) error {
		return l.update(ctx, user, func(cur []route, _ time.Time) ([]route, bool) {
			n := len(cur)
			cur = slices.DeleteFunc(cur, func(o route) bool {
				return slices.ContainsFunc(rs, func(r moor.Route) bool {
					return r.Device == o.Device && r.Session == o.Session && !o.Since.After(r.Since)
				})
			})
			return cur, len(cur) != n
		})
	})
}

// Lookup reads the keys of the users in parallel and returns their live routes.
func (l *Locator) Lookup(ctx context.Context, users ...string) ([]moor.Route, error) {
	results := make([][]moor.Route, len(users))
	err := l.parallel(len(users), func(i int) error {
		cur, _, err := l.get(ctx, users[i])
		for _, r := range live(cur, l.now()) {
			results[i] = append(results[i], r.public(users[i]))
		}
		return err
	})
	return slices.Concat(results...), err
}

// Watch calls fn with the live routes of every user, from the current
// values, then for each change until ctx ends. A key that lapsed or was
// removed reports no routes; a value that cannot be decoded is skipped
// rather than reported as no routes, and the next write replaces it.
func (l *Locator) Watch(ctx context.Context, fn func(user string, routes []moor.Route)) error {
	w, err := l.kv.WatchAll(ctx)
	if err != nil {
		return err
	}
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case e, ok := <-w.Updates():
			if !ok {
				if err := ctx.Err(); err != nil {
					return err
				}
				return errors.New("moor/nats: watch ended")
			}
			if e == nil {
				continue // The current values have been delivered.
			}
			user, ok := decodeKey(e.Key())
			if !ok {
				continue
			}
			var routes []moor.Route
			if e.Operation() == jetstream.KeyValuePut {
				var v entry
				if json.Unmarshal(e.Value(), &v) != nil {
					continue
				}
				for _, r := range live(v.Routes, l.now()) {
					routes = append(routes, r.public(user))
				}
			}
			fn(user, routes)
		}
	}
}

func (r route) public(user string) moor.Route {
	return moor.Route{User: user, Device: r.Device, Platform: r.Platform, Session: r.Session, Node: r.Node, Since: r.Since,
		Background: r.Background, Expires: r.Expires}
}

func live(routes []route, now time.Time) []route {
	return slices.DeleteFunc(routes, func(r route) bool { return !r.Expires.After(now) })
}

// perUser calls fn once for the routes of each user, in parallel.
func (l *Locator) perUser(ctx context.Context, routes []moor.Route, fn func(string, []moor.Route) error) error {
	var users []string
	byUser := map[string][]moor.Route{}
	for _, r := range routes {
		if _, ok := byUser[r.User]; !ok {
			users = append(users, r.User)
		}
		byUser[r.User] = append(byUser[r.User], r)
	}
	return l.parallel(len(users), func(i int) error { return fn(users[i], byUser[users[i]]) })
}

// parallel runs fn for 0..n-1 with at most Concurrency at once and joins
// the errors.
func (l *Locator) parallel(n int, fn func(int) error) error {
	if n == 1 {
		return fn(0)
	}
	errs := make([]error, n)
	sem := make(chan struct{}, l.cfg.Concurrency)
	var wg sync.WaitGroup
	for i := range n {
		sem <- struct{}{}
		wg.Go(func() {
			defer func() { <-sem }()
			errs[i] = fn(i)
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// get reads a user's routes and the key's revision, zero when absent.
func (l *Locator) get(ctx context.Context, user string) ([]route, uint64, error) {
	e, err := l.kv.Get(ctx, encodeKey(user))
	if errors.Is(err, jetstream.ErrKeyNotFound) {
		return nil, 0, nil
	}
	if err != nil {
		return nil, 0, err
	}
	var v entry
	if err := json.Unmarshal(e.Value(), &v); err != nil {
		v.Routes = nil // An unreadable value is overwritten.
	}
	return v.Routes, e.Revision(), nil
}

// update applies change to a user's live routes and writes the result if it
// changed, retrying when another writer got there first.
func (l *Locator) update(ctx context.Context, user string, change func([]route, time.Time) ([]route, bool)) error {
	key := encodeKey(user)
	for attempt := range maxAttempts {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Millisecond << min(attempt-1, 5)):
			}
		}
		cur, rev, err := l.get(ctx, user)
		if err != nil {
			return err
		}
		now := l.now()
		next, changed := change(live(cur, now), now)
		if !changed {
			return nil
		}
		switch {
		case len(next) == 0 && rev == 0:
			return nil
		case len(next) == 0:
			// A purge, as KeyValue.Purge sends it, whose marker lapses.
			msg := natsgo.NewMsg(l.prefix + key)
			msg.Header.Set("KV-Operation", "PURGE")
			msg.Header.Set(jetstream.MsgRollup, jetstream.MsgRollupSubject)
			msg.Header.Set(jetstream.MsgTTLHeader, l.cfg.MarkerTTL.String())
			err = l.publish(ctx, msg, rev)
		default:
			var latest time.Time
			for _, r := range next {
				if r.Expires.After(latest) {
					latest = r.Expires
				}
			}
			ttl := max(latest.Sub(now).Round(time.Second)+time.Second, time.Second)
			data, merr := json.Marshal(entry{User: user, Routes: next})
			if merr != nil {
				return merr
			}
			if rev == 0 {
				// Create also replaces the marker of a lapsed key.
				_, err = l.kv.Create(ctx, key, data, jetstream.KeyTTL(ttl))
			} else {
				msg := natsgo.NewMsg(l.prefix + key)
				msg.Data = data
				msg.Header.Set(jetstream.MsgTTLHeader, ttl.String())
				err = l.publish(ctx, msg, rev)
			}
		}
		if err == nil || !conflict(err) {
			return err
		}
	}
	return errConflict
}

// publish writes msg if the key is still at revision rev.
func (l *Locator) publish(ctx context.Context, msg *natsgo.Msg, rev uint64) error {
	msg.Header.Set(jetstream.ExpectedLastSubjSeqHeader, strconv.FormatUint(rev, 10))
	_, err := l.js.PublishMsg(ctx, msg)
	return err
}

// conflict reports a compare-and-set that lost to another writer.
func conflict(err error) bool {
	if errors.Is(err, jetstream.ErrKeyExists) || errors.Is(err, jetstream.ErrKeyRevisionMismatch) {
		return true
	}
	api, ok := errors.AsType[*jetstream.APIError](err)
	return ok && (api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequence ||
		api.ErrorCode == jetstream.JSErrCodeStreamWrongLastSequenceConstant)
}

// encodeKey maps a user to a valid key: users of letters, digits, '-' and
// '_' stay as they are, others become '=' and their unpadded base64url.
func encodeKey(user string) string {
	if user != "" && !strings.ContainsFunc(user, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_')
	}) {
		return user
	}
	return "=" + base64.RawURLEncoding.EncodeToString([]byte(user))
}

func decodeKey(key string) (string, bool) {
	if rest, ok := strings.CutPrefix(key, "="); ok {
		b, err := base64.RawURLEncoding.DecodeString(rest)
		return string(b), err == nil
	}
	return key, true
}
