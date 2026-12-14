package nats_test

import (
	"context"
	"log"

	"github.com/luminyra/moor"
	"github.com/luminyra/moor/nats"
	natsgo "github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// A node keeps its routes in JetStream, where the other nodes and the chat
// services find them.
func ExampleNewLocator() {
	ctx := context.Background()
	conn, err := natsgo.Connect(natsgo.DefaultURL)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()
	js, err := jetstream.New(conn)
	if err != nil {
		log.Fatal(err)
	}
	locator, err := nats.NewLocator(ctx, nats.Config{JetStream: js})
	if err != nil {
		log.Fatal(err)
	}
	node := &moor.Server{
		Auth:      authenticator,
		Node:      "moor-1",
		Locator:   locator,
		ListenTCP: ":7000",
	}
	if err := node.Start(ctx); err != nil {
		log.Fatal(err)
	}
	defer node.Close()

	// Presence: every change of a user's devices, anywhere in the cluster.
	go locator.Watch(ctx, func(user string, routes []moor.Route) {
		log.Printf("%s has %d devices online", user, len(routes))
	})
}

var authenticator moor.Authenticator
