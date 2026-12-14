package moor_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"time"

	"github.com/luminyra/dove"
	"github.com/luminyra/moor"
)

// auth accepts "user/device/platform" tokens.
var auth = moor.AuthFunc(func(_ context.Context, h moor.Handshake) (moor.Identity, error) {
	user, rest, ok := strings.Cut(string(h.Credentials), "/")
	device, platform, _ := strings.Cut(rest, "/")
	if !ok || device == "" {
		return moor.Identity{}, errors.New("invalid token")
	}
	return moor.Identity{User: user, Device: device, Platform: platform}, nil
})

// dialTCP connects to a node and authenticates, as a client SDK does.
func dialTCP(addr net.Addr, token string) (net.Conn, *bufio.Reader) {
	conn, err := net.Dial("tcp", addr.String())
	if err != nil {
		panic(err)
	}
	conn.Write(moor.AppendFrame(nil, moor.Frame{Kind: moor.KindAuth, ID: 1, Payload: []byte(token)}))
	r := bufio.NewReader(conn)
	if f, err := moor.ReadFrame(r, 1<<16); err != nil || f.Kind != moor.KindAuthOK {
		panic(fmt.Sprint(f.Kind, err))
	}
	return conn, r
}

// A node that answers requests and pushes to a user.
func Example() {
	s := &moor.Server{
		Auth:      auth,
		ListenTCP: "127.0.0.1:0",
		Handler: func(ctx context.Context, req *moor.Request) error {
			who := req.Conn.Identity()
			return req.Reply(fmt.Appendf(nil, "%s on %s sent %q", who.User, who.Platform, req.Payload))
		},
	}
	if err := s.Start(context.Background()); err != nil {
		panic(err)
	}
	defer s.Close()

	conn, r := dialTCP(s.TCPAddr(), "alice/phone/ios")
	defer conn.Close()
	conn.Write(moor.AppendFrame(nil, moor.Frame{Kind: moor.KindRequest, Command: 1, ID: 2, Payload: []byte("hi")}))
	reply, _ := moor.ReadFrame(r, 1<<16)
	fmt.Println(reply.Kind, reply.ID, string(reply.Payload))

	n := s.Push(moor.Frame{Kind: moor.KindPush, Command: 7, Payload: []byte("new message")}, moor.Target{User: "alice"})
	push, _ := moor.ReadFrame(r, 1<<16)
	fmt.Println(n, push.Kind, push.Command, string(push.Payload))
	// Output:
	// response 2 alice on ios sent "hi"
	// 1 push 7 new message
}

// Two nodes share a Locator and a DirectBroker; a Router reaches a user on
// either. Production nodes use moor/nats and dove/nats instead.
func ExampleRouter() {
	locator := &moor.MemoryLocator{}
	broker := dove.NewDirect(dove.DirectConfig{})
	defer broker.Close()
	var nodes []*moor.Server
	for _, id := range []string{"node-a", "node-b"} {
		s := &moor.Server{Auth: auth, ListenTCP: "127.0.0.1:0", Node: id, Locator: locator, Broker: broker}
		if err := s.Start(context.Background()); err != nil {
			panic(err)
		}
		defer s.Close()
		nodes = append(nodes, s)
	}
	conn, r := dialTCP(nodes[1].TCPAddr(), "bob/desk/macos")
	defer conn.Close()
	for {
		if routes, _ := locator.Lookup(context.Background(), "bob"); len(routes) == 1 {
			fmt.Println("bob is on", routes[0].Node)
			break
		}
		time.Sleep(time.Millisecond)
	}

	// A chat service, which needs no connections of its own.
	router := &moor.Router{Locator: locator, Publisher: broker}
	err := router.Deliver(context.Background(), moor.Frame{Kind: moor.KindPush, Payload: []byte("from the chat service")}, moor.Target{User: "bob"})
	if err != nil {
		panic(err)
	}
	push, _ := moor.ReadFrame(r, 1<<16)
	fmt.Println(string(push.Payload))
	// Output:
	// bob is on node-b
	// from the chat service
}

// One phone and one desktop per user: a second phone closes the first.
func ExamplePolicy() {
	s := &moor.Server{
		Auth:      auth,
		ListenTCP: "127.0.0.1:0",
		Policies: []moor.Policy{
			{Platforms: []string{"android", "ios"}, Max: 1},
			{Platforms: []string{"macos", "windows"}, Max: 1},
		},
	}
	if err := s.Start(context.Background()); err != nil {
		panic(err)
	}
	defer s.Close()
	first, r := dialTCP(s.TCPAddr(), "alice/old-phone/android")
	defer first.Close()
	second, _ := dialTCP(s.TCPAddr(), "alice/new-phone/ios")
	defer second.Close()
	f, _ := moor.ReadFrame(r, 1<<16)
	reason, text := moor.ParseClose(f.Payload)
	fmt.Println(f.Kind, reason, text)
	// Output:
	// close device-limit another device signed in
}
