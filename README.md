<img align="right" src="https://images.luminyra.dev/luminyra/github/moor/logo-v5.webp" alt="A coral rope tied around a dark mooring cleat." width="96" height="96">

# moor

[![Go Reference](https://pkg.go.dev/badge/github.com/luminyra/moor.svg)](https://pkg.go.dev/github.com/luminyra/moor)
[![CI](https://github.com/luminyra/moor/actions/workflows/ci.yml/badge.svg)](https://github.com/luminyra/moor/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/luminyra/moor)](https://goreportcard.com/report/github.com/luminyra/moor)
[![Go 1.27+](https://img.shields.io/badge/Go-1.27%2B-00ADD8?logo=go&logoColor=white)](https://go.dev/doc/devel/release)

moor is the long-connection access layer of an instant messaging backend. Android, iOS, macOS and Windows apps stay connected to one moor node for hours, moored to it, through an L4 load balancer. The node authenticates each connection, keeps a registry of who is connected where, hands client requests to your code and pushes frames to clients, also to those connected to other nodes. HTTP APIs go through a gateway such as quay; moor is not a proxy.

- **One frame format, two transports.** WebSocket, and raw TCP with optional TLS, carry the same compact binary frames with an opaque payload for your protobuf messages.
- **Cheap idle connections.** A goroutine per connection, no timer per connection, buffers borrowed only while reading or writing: about 9.6 KB per idle TCP connection and 10 KB per idle WebSocket connection.
- **Devices and sessions.** Pluggable authentication, in-band token refresh, per-platform device limits across the cluster, kicks with reason codes that tell clients whether to reconnect, presence events and background state for offline push.
- **Cluster delivery.** Routes leased in a `Locator`, frames to other nodes over `dove`'s direct mode, at most once. A NATS JetStream locator lives in `moor/nats`.
- **Service lifecycle.** Graceful drain asks clients to reconnect elsewhere at a bounded rate, as a `srv` endpoint.

<p align="center">
  <img src="https://images.luminyra.dev/luminyra/github/moor/cover-v4.webp" alt="Two lifelines reach a striped lifebuoy from opposite sides." width="640">
</p>

## Contents

- [When to use it](#when-to-use-it) · [Install](#install) · [Getting started](#getting-started)
- [Common tasks](#common-tasks) · [How it works](#how-it-works) · [API at a glance](#api-at-a-glance) · [Development](#development)

## When to use it

Use moor for connections that stay open and carry traffic both ways: chat messages, typing indicators, read receipts, call signaling, notifications. Clients connect straight to moor nodes through a TCP load balancer; everything request-shaped and cacheable stays on HTTP. moor delivers at most once: store messages durably, number them per conversation with `github.com/luminyra/ordo`, and let clients fetch what they missed. If you need guaranteed delivery to a consumer, use a durable `dove.Broker` instead.

## Install

```sh
go get github.com/luminyra/moor
go get github.com/luminyra/moor/nats # optional: routes in NATS JetStream
```

Requires Go 1.27 or later. The core imports the standard library and the Luminyra modules `trans/ws`, `dove`, `conc` and `errs`. The NATS client is only in `moor/nats`.

## Getting started

This node accepts TCP connections on port 7000 and WebSocket connections on port 7001, echoes requests and pushes a greeting to every connection.

```go
package main

import (
	"context"
	"errors"
	"log"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/luminyra/moor"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	node := &moor.Server{
		ListenTCP: ":7000",
		ListenWS:  ":7001",
		// Tokens are "user/device/platform" here; use a real verifier.
		Auth: moor.AuthFunc(func(ctx context.Context, h moor.Handshake) (moor.Identity, error) {
			user, rest, ok := strings.Cut(string(h.Credentials), "/")
			device, platform, _ := strings.Cut(rest, "/")
			if !ok || device == "" {
				return moor.Identity{}, errors.New("invalid token")
			}
			return moor.Identity{User: user, Device: device, Platform: platform}, nil
		}),
		Handler: func(ctx context.Context, req *moor.Request) error {
			return req.Reply(req.Payload)
		},
		Observe: func(e moor.Event) {
			if e.Kind == moor.Connected {
				log.Printf("%s connected from %s", e.Identity.User, e.Identity.Platform)
			}
		},
	}
	if err := node.Start(ctx); err != nil {
		log.Fatal(err)
	}
	<-ctx.Done()
	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := node.Shutdown(shutdown); err != nil {
		log.Print(err)
	}
}
```

A client sends an Auth frame with its token, receives AuthOK, then sends requests and pings. Over WebSocket the token may also travel in the upgrade request; see [Authenticate clients](#authenticate-clients). The zero value of every other field has a working default.

## Common tasks

### Authenticate clients

`Auth` receives a `Handshake`. Over TCP it runs once, with the payload of the client's first frame, an Auth frame, in `Credentials`. Over WebSocket it runs first with the upgrade `Request` and no credentials: return an identity to accept, `moor.ErrNoCredentials` to upgrade and wait for an Auth frame, or another error to refuse with HTTP 401 (or the status of an error with an `HTTPStatus() int` method). Native WebSocket clients can set headers; browsers can pass a query parameter or use the Auth frame. A refused Auth frame gets a Close frame with `ReasonUnauthorized`.

With `github.com/luminyra/seal`, verify a JWT whose `sub` is the user and whose custom claims name the device and platform. seal stays out of moor's dependencies; your service imports both:

```go
verifier, err := seal.NewVerifier(seal.VerifierConfig{
	Issuer:   "https://ward.example.com",
	Audience: []string{"im"},
	Keys:     seal.JWKS("https://ward.example.com/.well-known/jwks.json", seal.JWKSConfig{}),
})
if err != nil {
	return err
}
node.Auth = moor.AuthFunc(func(ctx context.Context, h moor.Handshake) (moor.Identity, error) {
	token := string(h.Credentials)
	if h.Request != nil && h.Credentials == nil {
		var ok bool
		if token, ok = strings.CutPrefix(h.Request.Header.Get("Authorization"), "Bearer "); !ok {
			return moor.Identity{}, moor.ErrNoCredentials
		}
	}
	claims, err := verifier.Verify(ctx, token)
	if err != nil {
		return moor.Identity{}, err
	}
	id := moor.Identity{User: claims.Subject, Expires: claims.ExpiresAt}
	_ = json.Unmarshal(claims.Raw["did"], &id.Device)
	_ = json.Unmarshal(claims.Raw["plt"], &id.Platform)
	return id, nil
})
```

`Identity.User` and `Identity.Device` are required. `Session` identifies the connection; leave it empty for a random one. `Expires`, here the token's expiry, closes the connection with `ReasonExpired` when it passes, unless the client refreshes its credentials first; see the next section. `Attrs` carries anything else you want to read back from `Conn.Identity`. With `TLSConfig` set, `Handshake.TLS` holds the client certificates for mutual TLS.

### Refresh credentials

With 15-minute access tokens, closing every connection when its token expires would reconnect every client every 15 minutes. Instead, a client that has a fresh token sends it in a Refresh frame with an ID, before the old one expires. moor runs the same `Auth` with the frame's payload in `Credentials` and the connection's identity in `Handshake.Current`, which is nil for a new connection; `Request` and `TLS` are nil. The verifier above works unchanged. Check `h.Current` to treat a refresh differently, such as to keep attributes that only the first sign-in established:

```go
if h.Current != nil {
	id.Attrs = h.Current.Attrs
}
```

The identity returned must name the connection's `User` and `Device`, and its `Platform` and `Session` unless it leaves them empty; otherwise the refresh fails with `ErrIdentityChanged` (code `MOOR_IDENTITY_CHANGED`). On success the connection takes the new `Expires` and `Attrs` at once, and moor answers with a Response of the same ID whose payload is the new expiry (`AppendExpiry`). On failure it answers with a Response marked `FlagError` and the payload of `ErrorPayload(err)`, reports a `RefreshFailed` event, and keeps the connection, which closes with `ReasonExpired` at its current expiry unless a later refresh succeeds. A Refresh frame counts as activity, like a ping.

### Answer requests

Closing or aborting a connection cancels its active handler. Successful shutdown cancels the server context. Remote envelopes carry at most 65,535 targets each. The NATS locator backs off between concurrent updates.

The `Handler` receives each Request frame with its connection. Frames of one connection arrive one at a time, in order; frames of different connections run concurrently, at most `MaxConcurrency` at once (128 per CPU by default). A reader waiting for a slot stops reading, which slows that client down through TCP flow control. The context ends after `HandlerTimeout` (30 seconds) or when the server is closed.

```go
node.Handler = func(ctx context.Context, req *moor.Request) error {
	switch req.Command {
	case cmdSendMessage:
		var msg chatv1.SendMessage
		if err := proto.Unmarshal(req.Payload, &msg); err != nil {
			return req.Fail([]byte("BAD_REQUEST"))
		}
		ack, err := chat.Send(ctx, req.Conn.Identity().User, &msg)
		if err != nil {
			return err // answered with Fail and ErrorPayload(err)
		}
		return req.Reply(must(proto.Marshal(ack)))
	}
	return errs.New("unknown command", errs.Code.Attr("UNIMPLEMENTED"))
}
```

`Reply` answers with a Response of the same command and ID; `Fail` sets `FlagError`. When the handler returns an error without answering a request that has an ID, moor sends `Fail` with `ErrorPayload(err)`, by default the error's `errs.Code` or `INTERNAL`. The payload and the `Request` are valid only until the handler returns: copy what you keep, and answer later with `req.Conn.Send(moor.Frame{Kind: moor.KindResponse, Command: c, ID: id, Payload: p})`. A panic is logged with its stack and answered like an error.

### Limit devices

```go
node.Policies = []moor.Policy{
	{Platforms: []string{"android", "ios"}, Max: 1},     // one phone
	{Platforms: []string{"macos", "windows"}, Max: 1},   // one desktop
	{Max: 3, Reject: true},                             // three devices in all
}
```

A device that connects again always replaces its previous connection, which gets a Close frame with `ReasonReplaced`. When a policy's limit is exceeded, the oldest connections on its platforms close with `ReasonDeviceLimit`, or, with `Reject`, the new connection is refused with that reason. Empty `Platforms` covers every platform. With a `Locator`, policies count the user's devices on every node and close those on other nodes through the broker. Two devices that sign in at the same instant on different nodes may both be admitted; the next sign-in corrects it. When the locator lookup fails, policies fail open: they count only this node's devices and admit the connection, and `Logger` records the failure.

### Push and kick

```go
n := node.Push(moor.Frame{Kind: moor.KindPush, Command: cmdNewMessage, Payload: body},
	moor.Target{User: "alice"},                                   // every device
	moor.Target{User: "bob", Platforms: []string{"ios", "android"}}, // phones only
	moor.Target{User: "carol", Except: senderSession},            // her other devices
)
node.Kick(moor.Reason(100), "password changed", moor.Target{User: "alice"})
```

`Push` encodes the frame once and queues the same bytes to every selected connection on this node, each once even if several targets select it. It never blocks; it returns how many connections accepted the frame. A `Target` selects one user's connections, optionally by `Device`, `Session` or `Platforms`, and can skip one session with `Except`. `Kick` sends a Close frame with the reason and text after the frames already queued. For an operator action on one observed connection, pass the `Connected` event's identity and time to `node.KickConnection(reason, text, event.Identity, event.Since)`. A stale action cannot close a replacement connection with the same session. Reasons 0 to 99 are moor's. Use 100 to 499 for your own reasons after which the client should reconnect, such as a forced client upgrade that the next connection checks, and 500 to 999 for terminal ones, such as a changed password; `Reason.Reconnect` tells them apart, and the [reason table](#wire-format) lists moor's. `Conn.Send` and `Conn.Close` do the same for one connection.

### Deliver across nodes

<p align="center"><a href="https://images.luminyra.dev/luminyra/github/moor/demo-v4.webp"><img src="https://images.luminyra.dev/luminyra/github/moor/demo-v4.webp" alt="The router finds the phone on node B and sends the frame to its inbox. Node B writes to the open connection." width="760"></a></p>

Give every node an ID, a shared `Locator` and a `dove.DirectBroker`. Each node registers the route of every connection, user to device to node, and listens on the inbox named by its ID.

```go
conn, err := natsgo.Connect(natsURL)
if err != nil {
	return err
}
js, err := jetstream.New(conn)
if err != nil {
	return err
}
locator, err := moornats.NewLocator(ctx, moornats.Config{JetStream: js})
if err != nil {
	return err
}
direct, err := dovenats.NewDirect(dovenats.DirectConfig{Conn: conn, Prefix: "im.push"})
if err != nil {
	return err
}
node := &moor.Server{Node: podName, Locator: locator, Broker: direct /* , Auth, Handler... */}

// In a handler on any node:
err = node.Router().Deliver(ctx, frame, moor.Target{User: recipient})
```

A chat service that holds no connections builds its own router: `router := &moor.Router{Locator: locator, Publisher: direct}`. `Deliver` looks up the routes of the targeted users, keeps the nodes that hold a selected connection, and publishes one message per node with the frame and the targets; each node pushes to its local connections. A node's own router reaches its local connections directly. `Router.Kick` works the same way. A service that has already looked up the recipients' routes, such as to [decide on offline push](#decide-on-offline-push-for-background-apps), passes them to `Router.DeliverRoutes`, which applies the targets to those routes instead of looking the users up again. Node IDs must be valid NATS subject tokens with the NATS broker, such as a pod name.

Delivery is at most once. A frame is lost when a route is stale, when a node's inbox falls behind (`Dropped` events), when the client is reconnecting or when a node restarts. Store every message before delivering it and give it a per-conversation sequence number with `ordo.Sequencer`; a client that sees a gap, or that reconnects, fetches the missing range over HTTP. Frames to one user from one router arrive in order.

### Run a cluster on NATS

`moor/nats.NewLocator` creates or updates a JetStream key-value bucket, `moor_routes` by default, with `LimitMarkerTTL`, which needs NATS Server 2.11 or later. Each user has one key, holding the user's routes as JSON, so a lookup is one read. Writes compare the key's revision and retry on conflict, so nodes registering devices of one user at once do not overwrite each other. Each write sets the message TTL to the latest expiry of the key's routes: when no node refreshes a user's routes, the server deletes the key and leaves a marker for `MarkerTTL`. User IDs of letters, digits, `-` and `_` are keys as they are; others are `=` and their unpadded base64url. JetStream domains and API prefixes are not supported.

A process that only looks routes up, watches them or delivers through the nodes, such as a backend, uses `moor/nats.OpenLocator` instead: it opens the existing bucket without creating or updating it, so it never changes the replicas or marker TTL the nodes set and needs no permission to manage the stream. It fails with an error wrapping `jetstream.ErrBucketNotFound` until a node has created the bucket. Watch skips a value it cannot decode instead of reporting the user offline.

Nodes refresh their routes every third of `RouteTTL` (2 minutes by default), one write per user, spread over time by the janitor. At 500,000 connections per node that is about 12,500 writes per second per node; raise `RouteTTL` for fewer writes and slower cleanup after a crash.

### Track presence

`Observe` receives a `Connected` event when a device comes online on this node and a `Disconnected` event, with the reason and duration, when it leaves. Publish them to your presence service, or use the locator: `MemoryLocator` and `moor/nats.Locator` implement `Watcher`, whose `Watch` reports the current routes of every user whose devices change anywhere in the cluster, including routes that lapse when a node dies. An empty slice means offline. Observers run on the connection's goroutine; keep them quick.

### Decide on offline push for background apps

An iOS or Android app may keep its socket open for a while after the user leaves it, when nobody sees the messages it receives. Have the client tell your handler when it goes to the background and comes back, and record it on the connection:

```go
case cmdAppState:
	if err := req.Conn.SetBackground(ctx, req.Payload[0] == 1); err != nil {
		return err
	}
	return req.Reply(nil)
```

`SetBackground` sets the flag in the local registry and registers the connection's route again at once, so that `Locator.Lookup` reports `Route.Background` on every node; the janitor's refreshes keep it, and watchers see the change. A message service looks up the recipient's routes and sends an offline push notification when no route is in the foreground, then delivers over the same routes with `Router.DeliverRoutes`, one locator read per message:

```go
routes, err := locator.Lookup(ctx, recipient)
if err != nil {
	return err
}
if !slices.ContainsFunc(routes, func(r moor.Route) bool { return !r.Background }) {
	notify(ctx, recipient, msg) // your APNs or FCM sender
}
return router.DeliverRoutes(ctx, frame, routes, moor.Target{User: recipient})
```

moor still delivers frames to background connections. A new connection starts in the foreground, so a client that reconnects in the background says so again. When the locator fails, `SetBackground` returns its error and the next refresh carries the flag.

### Drain a node

`Shutdown` stops accepting connections, then sends every client a Close frame with `ReasonReconnect` and the text of `DrainHint`, such as the address of another node, at `DrainRate` connections per second. The client reconnects through the load balancer, which no longer routes to this node. Without a rate, moor spreads the closes over 80% of the time left before the context's deadline, at least 100 per second, or 1000 per second without a deadline. Each connection removes its route as it ends; then the node stops listening to its inbox. If the context ends first, `Shutdown` closes the remaining connections at once and returns the context's error. `Close` closes everything at once, without Close frames; the connections still remove their routes.

With `github.com/luminyra/srv`, register the node with `app.Add(srv.Serve("moor", node))`: srv calls `SetReady(false)` when shutdown begins, which refuses new connections with `ReasonReconnect`, then `Shutdown` within its stage budget.

### Observe and log

`Observe` also reports `Refused` (authentication failed, device limit, draining or a client that broke the format), `RefreshFailed` (a Refresh frame was refused), `Overflow` (a queue overflowed) and `Dropped` (inbox drops), which, with `Stats` for the connection gauges, feed metrics without tying moor to a metrics library. `Logger` records failures: handler panics, overflows, locator and broker errors. moor logs successful connections only through `Observe`.

## How it works

### Wire format

Every frame, in both directions and on both transports, is a 16-byte header followed by the payload. Integers are big-endian.

| Offset | Size | Field | Meaning |
| --- | --- | --- | --- |
| 0 | 1 | version | `1`. A frame of another version closes the connection with `ReasonProtocol`. |
| 1 | 1 | kind | What the frame is for; see below. |
| 2 | 2 | flags | Bit 0, `0x0001`: the Response is an error. Other bits are reserved: send 0, ignore on receipt. |
| 4 | 4 | command | The application's command or message type, such as a protobuf message number. moor does not interpret it. |
| 8 | 4 | id | Correlates a Request with its Response and a Ping with its Pong. 0 means none. |
| 12 | 4 | length | Payload length in bytes. |
| 16 | length | payload | Opaque bytes, typically a protobuf message. |

Over WebSocket, each binary message carries exactly one frame, and its length field must equal the message length minus 16; text messages are refused. Over TCP, optionally inside TLS, frames follow each other with no other framing: read 16 bytes, then `length` bytes. The server refuses client payloads larger than `MaxFrameBytes`, 64 KiB by default, with `ReasonProtocol`. It does not limit what it sends, so clients should accept the largest messages your application pushes.

| Kind | Name | Direction | Fields and payload |
| --- | --- | --- | --- |
| 1 | Auth | client → server | Payload: the credentials, such as a token. |
| 2 | AuthOK | server → client | ID: the Auth frame's ID, or 0 when the WebSocket upgrade authenticated. Payload: see below. |
| 3 | Ping | client → server | Any ID. The server answers with a Pong with the same ID. |
| 4 | Pong | server → client | The Ping's ID. |
| 5 | Request | client → server | Command, payload, and an ID; a non-zero ID asks for a Response. |
| 6 | Response | server → client | The command and ID of the Request or Refresh it answers. Flag `0x0001` marks an error, whose payload the application defines. |
| 7 | Push | server → client | Command and payload; ID as the application chooses, usually 0. |
| 8 | Close | both | Payload: a 2-byte reason, then up to 123 bytes of UTF-8 text. An empty payload means reason 0. |
| 9 | Refresh | client → server | Payload: new credentials for the authenticated connection. Use a non-zero ID; the server answers with a Response of the same command and ID. |

The AuthOK payload is a 4-byte idle timeout in milliseconds, an 8-byte server time in Unix milliseconds, a 2-byte session length and the session ID in UTF-8. Ignore any bytes after these fields: later versions may add some.

The Response to a successful Refresh has an 8-byte payload: the connection's new expiry in Unix milliseconds, or 0 when it no longer expires; ignore any bytes after it. A failed refresh gets a Response with flag `0x0001` and the application's error payload, and leaves the connection as it was, so a client keeps using it and retries with another token before the old one expires. A client may send Refresh any time after AuthOK; sent as the first frame, it is refused with `ReasonProtocol`.

A client connects, sends Auth as its first frame (unless the WebSocket upgrade carried credentials) within `AuthTimeout`, 10 seconds by default, and waits for AuthOK before sending anything else. Any other first frame is refused with `ReasonProtocol`. Clients must ignore frames of kinds they do not know. To sign out, a client sends Close; the server answers with Close and ends the stream.

The server closes a connection by sending Close with a reason after the frames already queued, then ending the stream: a TCP half-close, or a WebSocket close frame with code 4000 plus the reason (4000 to 4999) and the same text. It closes the socket when the client closes or after 2 seconds.

The Reconnect column says whether a client should connect again on its own, as `Reason.Reconnect` reports. Codes 10 to 99 are reserved for moor; treat those a client does not know as terminal.

| Reason | Name | Reconnect | Client should |
| --- | --- | --- | --- |
| 0 | normal | no | Stop; the client or server ended the connection on purpose, such as a sign-out. |
| 1 | unauthorized | no | Not reconnect with the same credentials; sign in again. |
| 2 | expired | yes | Get fresh credentials and reconnect with them. Refresh in band before the expiry to avoid this. |
| 3 | replaced | no | Not reconnect: the same device connected again. |
| 4 | kicked | no | Follow the application's rules; the text says why. |
| 5 | device-limit | no | Not reconnect automatically: another device took the slot, or the limit refused this one. |
| 6 | reconnect | yes | Reconnect through the load balancer now, with a small random delay. The text may hold a hint, such as another address. |
| 7 | overloaded | yes | Reconnect with exponential backoff and jitter. |
| 8 | idle | yes | Reconnect; send pings more often. |
| 9 | protocol | no | Report a bug; reconnecting will fail the same way. |
| 100–499 | application | yes | Reconnect, with backoff; the application defines the reason and the text. |
| 500–999 | application | no | Stop, as the application defines. |

### Connections and heartbeats

Each connection has one goroutine. It authenticates the connection, applies the policies, queues AuthOK and indexes the connection in a registry of 256 shards keyed by user, each a map from user to that user's connections under a read-write lock; then it reads frames and runs the handler. Pushing to a user locks one shard for reading.

Clients keep a connection alive with Ping frames or any other frame at least every `IdleTimeout`, 90 seconds by default; send pings at a third of the idle timeout from AuthOK, and stop when other traffic flows. The server never pings, so a mobile client controls its radio. One janitor goroutine visits the shards in turn, a round every eighth of the idle timeout or route TTL, whichever is less: it closes connections idle for longer than `IdleTimeout` with `ReasonIdle` and those past the `Expires` of their identity, as of the latest refresh, with `ReasonExpired`, and refreshes the routes due for it. A frame costs the reader one atomic store of the clock, about 30 ns, instead of resetting a read deadline, about 77 ns plus a runtime timer per connection. The janitor checks a connection in about 33 ns, so a round over 500,000 connections takes about 16 ms of one core.

### Write path and memory

Frames for a connection go into a queue of at most `QueueSize` frames, 256 by default. The first frame queued starts a writer goroutine that writes everything queued, copying small frames into one 16 KiB pooled buffer per write over TCP and sending them as one `trans/ws` batch (`Conn.WriteMessages`, one system call where they fit) over WebSocket, and exits when the queue is empty, so an idle connection has no writer. When a queue is full, moor closes that connection with `ReasonOverloaded` and reports `Overflow`: a slow client cannot hold up pushes to others. Writes time out after `WriteTimeout`, 10 seconds by default.

The TCP reader waits for a frame header in a 16-byte field of its own and borrows a pooled buffer only for the payload and any frames that arrived with it, returning it when they are consumed. Measured with 10,000 idle authenticated connections, server memory only (clients in another process; kernel socket buffers not included; Go 1.27, Apple M4):

| Transport | Per idle connection | Heap | Goroutine stack |
| --- | --- | --- | --- |
| TCP | 9.6 KB | 1.4 KB | 8.2 KB |
| TLS over TCP | 17.6 KB | 9.4 KB | 8.2 KB |
| WebSocket | 10 KB | 1.8 KB | 8.2 KB |

TLS adds the record buffers that `crypto/tls` keeps per connection. An idle `trans/ws` connection holds no read or write buffer, only a 128-byte field that receives frame headers, and the upgrade handler returns at once so that `net/http` frees the request. Run `make memory` to measure on your machine.

### Routing

A route says that a user's device is connected to a node, with its session, platform, the time it connected and whether the app is in the background. The node registers it as a lease of `RouteTTL` when the connection is admitted and again when `Conn.SetBackground` changes it, refreshes it from the janitor and removes it when the connection ends. A refresh never replaces the route of a newer connection of the same device. `Router.Deliver` reads the routes of the targeted users with one `Lookup` (`Router.DeliverRoutes` takes them from the caller), applies the targets' filters, and publishes to each node a message whose topic is the node's ID and whose payload holds the encoded frame and the targets; the node re-applies the targets to its own registry, so a user who reconnected to the same node still receives the frame. A node's inbox handles messages one at a time, in the order they arrive, which only queues frames; so frames from one router, over one broker connection, reach each connection in order.

### Shutdown

`Shutdown` closes the listeners, closes connections still authenticating, then walks the registry asking connections to reconnect at the drain rate. It waits for the connection goroutines, which remove routes as they end, then drains the inbox. `Close` cancels handler contexts, closes all sockets, the inbox and the janitor without waiting. `Wait` returns once everything has stopped, or at once with the error of a listener that failed.

## API at a glance

| Task | API |
| --- | --- |
| Run a node | `Server`, `Start`, `Wait`, `Shutdown`, `Close`, `SetReady`, `TCPAddr`, `WSAddr` |
| Accept on your own listener or mux | `Server.Serve`, `Server.ServeHTTP` |
| Authenticate and refresh | `Authenticator`, `AuthFunc`, `Handshake`, `Handshake.Current`, `Identity`, `ErrNoCredentials`, `ErrIdentityChanged` |
| Answer requests | `Handler`, `Request.Reply`, `Request.Fail`, `Server.ErrorPayload` |
| Limit devices | `Policy` |
| Push and kick locally | `Server.Push`, `Server.Kick`, `Target`, `Conn.Send`, `Conn.Close`, `Reason.Reconnect` |
| Mark background apps | `Conn.SetBackground`, `Conn.Background`, `Route.Background` |
| Deliver across nodes | `Router.Deliver`, `Router.DeliverRoutes`, `Router.Kick`, `Server.Router` |
| Record routes | `Locator`, `Watcher`, `Route`, `MemoryLocator`, `moor/nats.NewLocator`, `moor/nats.OpenLocator` |
| Observe | `Server.Observe`, `Event`, `EventKind`, `Server.Stats` |
| Encode frames in Go clients and tests | `Frame`, `Kind`, `Flags`, `Reason`, `AppendFrame`, `ParseFrame`, `ReadFrame`, `CloseFrame`, `ParseClose`, `Welcome`, `AppendWelcome`, `ParseWelcome`, `AppendExpiry`, `ParseExpiry` |

## Development

`make check` checks formatting and module metadata, vets both modules, runs shuffled race tests with 95% statement coverage in each module, and runs the examples. The tests cover both transports and TLS, authentication and in-band refresh, policies across two nodes, idle and expiry closes, background routes, overflows, draining, cross-node delivery through `dove`'s in-process broker, many concurrent connections under the race detector, and a load test that connects 10,000 loopback clients (2,000 under the race detector) and pushes to all of them; on an Apple M4 it connects them in about 0.25 s and delivers 20,000 frames in about 0.15 s.

`make memory` measures memory per idle connection. `make bench` runs the benchmarks; on an Apple M4:

| Benchmark | Result |
| --- | --- |
| Push to one user among 100,000 connections | 165 ns, 2 allocations |
| Push one frame to 1,000 users | 170 µs, 170 ns per connection |
| Push one frame to 10,000 users | 1.6 ms, 162 ns per connection |
| Deliver to 100 users on another node (lookup, encode, publish) | 32 µs |
| Request and reply over loopback TCP | 18 µs |
| Push 32 frames of 200 bytes to one connection and read them over loopback TCP | 20 µs |
| … over WebSocket | 22 µs (65 µs with a `WriteMessage` call per frame) |
| Janitor check | 33 ns per connection |

Push costs include queuing and starting each connection's writer, not the system calls. `make integration` runs the `moor/nats` locator against a disposable `nats:2.12.15-alpine` server in Docker, including TTL expiry, markers, concurrent writers and watches.

## Versioning

moor follows [semantic versioning](https://semver.org/). Minor releases before v1.0 may change the API and the wire format's reserved fields; version 1 of the frame format is stable. Changes are listed in the [changelog](CHANGELOG.md).

## Contributing

Questions, bug reports and pull requests are welcome. See the [contributing guide](https://github.com/luminyra/.github/blob/main/CONTRIBUTING.md) and [security policy](https://github.com/luminyra/.github/blob/main/SECURITY.md).

moor is released under the [MIT License](LICENSE).
