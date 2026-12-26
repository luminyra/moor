//go:build integration

package nats_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/luminyra/moor"
	"github.com/luminyra/moor/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestIntegrationLocator(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	conn, err := natsgo.Connect(os.Getenv("NATS_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		t.Fatal(err)
	}
	bucket := "moor_it_" + rand.Text()[:8]
	if _, err := nats.OpenLocator(ctx, nats.Config{JetStream: js, Bucket: bucket}); !errors.Is(err, jetstream.ErrBucketNotFound) {
		t.Fatalf("open before create: %v", err)
	}
	l, err := nats.NewLocator(ctx, nats.Config{JetStream: js, Bucket: bucket, MarkerTTL: time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	defer js.DeleteKeyValue(context.Background(), bucket)

	var mu sync.Mutex
	latest := map[string]int{}
	go l.Watch(ctx, func(user string, routes []moor.Route) {
		mu.Lock()
		latest[user] = len(routes)
		mu.Unlock()
	})
	watched := func(user string, n int) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for {
			mu.Lock()
			got, ok := latest[user]
			mu.Unlock()
			if ok && got == n {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("watch: %s has %d routes, want %d", user, got, n)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	lookup := func(user string, n int) {
		t.Helper()
		routes, err := l.Lookup(ctx, user)
		if err != nil || len(routes) != n {
			t.Fatalf("lookup %s: %v %v, want %d", user, routes, err, n)
		}
	}

	since := time.Now()
	phone := moor.Route{User: "alice", Device: "phone", Platform: "ios", Session: "s1", Node: "a", Since: since}
	if err := l.Register(ctx, 2*time.Second, phone); err != nil {
		t.Fatal(err)
	}
	lookup("alice", 1)
	watched("alice", 1)

	// Going to the background rewrites the route.
	phone.Background = true
	if err := l.Register(ctx, 2*time.Second, phone); err != nil {
		t.Fatal(err)
	}
	if routes, err := l.Lookup(ctx, "alice"); err != nil || len(routes) != 1 || !routes[0].Background {
		t.Fatalf("lookup: %+v %v", routes, err)
	}
	watched("alice", 1)
	phone.Background = false

	// Nodes registering devices of one user at once.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			r := moor.Route{User: "alice", Device: fmt.Sprint("d", i), Session: fmt.Sprint(i), Node: fmt.Sprint("n", i%3), Since: since}
			if err := l.Register(ctx, time.Minute, r); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	lookup("alice", 11)
	for i := range 10 {
		if err := l.Unregister(ctx, moor.Route{User: "alice", Device: fmt.Sprint("d", i), Session: fmt.Sprint(i), Since: since}); err != nil {
			t.Fatal(err)
		}
	}
	// Refreshed with a short TTL, then left to lapse.
	if err := l.Register(ctx, 2*time.Second, phone); err != nil {
		t.Fatal(err)
	}
	lookup("alice", 1)
	time.Sleep(4 * time.Second)
	lookup("alice", 0)
	watched("alice", 0)

	// A lapsed key is created again; the last route purges it.
	if err := l.Register(ctx, time.Minute, phone); err != nil {
		t.Fatal(err)
	}
	watched("alice", 1)
	if err := l.Unregister(ctx, phone); err != nil {
		t.Fatal(err)
	}
	lookup("alice", 0)
	watched("alice", 0)

	other := moor.Route{User: "bob@example.com", Device: "pc", Session: "s9", Node: "b", Since: since}
	if err := l.Register(ctx, time.Minute, other); err != nil {
		t.Fatal(err)
	}
	lookup("bob@example.com", 1)
	watched("bob@example.com", 1)

	// A reader opens the bucket without changing it.
	reader, err := nats.OpenLocator(ctx, nats.Config{JetStream: js, Bucket: bucket, Replicas: 3})
	if err != nil {
		t.Fatal(err)
	}
	if routes, err := reader.Lookup(ctx, "bob@example.com"); err != nil || len(routes) != 1 {
		t.Fatalf("reader lookup: %v %v", routes, err)
	}
	kv, err := js.KeyValue(ctx, bucket)
	if err != nil {
		t.Fatal(err)
	}
	status, err := kv.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if info := status.(*jetstream.KeyValueBucketStatus).StreamInfo(); info.Config.Replicas != 1 {
		t.Fatalf("replicas %d after OpenLocator", info.Config.Replicas)
	}
}
