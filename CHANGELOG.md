# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.5.0] - 2026-12-30

Released as `v0.5.0`.

### Added

- Expose the connection start time on events and let operators disconnect a specific connection without kicking a replacement session.

## [0.4.3, nats 0.3.2] - 2026-12-29

Released as `v0.4.3`, `nats/v0.3.2`.

### Dependencies

- [`moor`](https://github.com/luminyra/moor/compare/v0.4.2...v0.4.3) updates its Go module dependencies, including `conc v0.6.0`, `dove v0.6.0`, `trans/ws v0.5.1`.
- [`nats`](https://github.com/luminyra/moor/compare/nats/v0.3.1...nats/v0.3.2) updates its Go module dependencies, including `moor v0.4.2`.

## [0.4.2, nats 0.3.1] - 2026-12-27

Released as `v0.4.2`, `nats/v0.3.1`.

### Fixed

- A session that reconnects before its connection of before has ended, as a phone does that changes networks, keeps its route. The end of the old connection removed the route of the new one, which got no pushes until its next refresh, and a refresh of the old one replaced it. `Locator.Unregister` and `Register` now leave a route with a later `Since` alone, also within a session; both `MemoryLocator` and moor/nats do.

## [nats 0.3.0] - 2026-12-20

Released as `nats/v0.3.0`.

### Added

- nats: `OpenLocator` opens an existing route bucket without creating or updating it, for processes that only look routes up or watch them. Unlike `NewLocator`, it does not reset the bucket's replicas or marker TTL and needs no permission to manage the stream.

### Changed

- nats: `Watch` skips a value it cannot decode instead of reporting the user as having no routes.

### Documentation

- Policies fail open when the locator lookup fails: only the node's own devices count and the connection is admitted.
- Route refresh tests wait for a refresh instead of sleeping past the TTL.

## [nats 0.2.2] - 2026-12-19

Released as `nats/v0.2.2`.

### Changed

- nats requires moor v0.4.1.

## [0.4.1] - 2026-12-18

Released as `v0.4.1`.

### Fixed

- `Close`, and `Shutdown` when its context ends first, remove the routes of the connections they close instead of leaving them to point at the stopped node until `RouteTTL`.

## [nats 0.2.1] - 2026-12-15

Released as `nats/v0.2.1`.

- Retry conflicting NATS locator updates with backoff.

## [0.4.0] - 2026-12-15

Released as `v0.4.0`.

- Cancel handlers with their connection and interrupt accept backoff during shutdown. Split large target lists and back off conflicting NATS writes.

## [0.3.0] - 2026-12-15

Released as `v0.3.0`.

### Added

- `Router.DeliverRoutes` delivers a frame over routes that the caller already looked up, such as with `Locator.Lookup` to decide on offline push notifications, so that a send reads the locator once instead of twice. It applies the targets to the given routes, groups them by node and publishes like `Deliver`, reaching a node's own connections directly; it needs no `Locator`.

## [0.2.0] - 2026-12-15

Released as `v0.2.0` and `nats/v0.2.0`.

### Added

- In-band credential refresh: a client sends a `KindRefresh` frame (kind 9) with an ID and new credentials, such as a fresh access token. The server runs `Auth` again with the credentials and the connection's identity in the new `Handshake.Current`; an identity of the same user and device, and of the same platform and session unless left empty, replaces the connection's `Expires` and `Attrs` atomically, and the server answers with a Response of the same ID whose payload is the new expiry in Unix milliseconds (`AppendExpiry`, `ParseExpiry`). A refused refresh is answered with `FlagError` and `ErrorPayload(err)`, reported as a `RefreshFailed` event, and leaves the connection open until its current expiry. `ErrIdentityChanged` (code `MOOR_IDENTITY_CHANGED`) reports a refresh for another identity. Refresh frames count as activity.
- `Reason.Reconnect` reports whether a client should reconnect after a close: yes for `ReasonExpired` (with fresh credentials), `ReasonReconnect`, `ReasonOverloaded`, `ReasonIdle` and application reasons 100 to 499; no for the other moor reasons, including `ReasonNormal`, and for application reasons 500 to 999. The README's reason table has a Reconnect column.
- `Route.Background`, set with `Conn.SetBackground` and read with `Conn.Background`, records that a client's app runs in the background, so that a message service can decide on offline push notifications. `SetBackground` re-registers the route at once; janitor refreshes keep the flag, `MemoryLocator` reports a change of it to watchers, and frames are still delivered.
- `moor/nats`: routes store the background flag as `"background": true`, omitted while false, so values written by v0.1.0 read as foreground routes.

### Changed

- Application close reasons are split: 100 to 499 tell the client to reconnect, 500 to 999 are terminal. Reasons that applications chose under v0.1.0 keep their codes; move terminal ones to 500 and above.
- `Conn.Identity` returns the identity of the latest successful refresh, and `Disconnected` and `Overflow` events carry it.

### Requirements

- `moor/nats` v0.2.0 requires `moor` v0.2.0 for `Route.Background`: release the core first and bump the requirement in `nats/go.mod` before tagging `nats/v0.2.0`.

## [0.1.0] - 2026-12-14

Released as `v0.1.0` and `nats/v0.1.0`.

### Added

- `Server` terminates client connections over WebSocket (`github.com/luminyra/trans/ws`) and TCP, optionally TLS, with the same binary frame format: a 16-byte header (version, kind, flags, command, ID, length) and an opaque payload. `AppendFrame`, `ParseFrame`, `ReadFrame`, `CloseFrame`, `ParseClose`, `AppendWelcome` and `ParseWelcome` implement it in Go.
- `Authenticator` turns the WebSocket upgrade request or the client's Auth frame into an `Identity` of user, device, platform, session, expiry and attributes. `ErrNoCredentials` defers a WebSocket upgrade to an Auth frame.
- A sharded registry indexes connections by user. `Policy` limits the devices per platform group, closing the oldest or refusing the newest, across the cluster; a device that connects again replaces its previous connection. `Server.Kick` closes connections with a `Reason`.
- Heartbeats are ping frames or any traffic within `IdleTimeout`. One janitor goroutine visits the registry shards in turn to close idle and expired connections and refresh routes, without a timer per connection.
- Each connection has a bounded queue, written in batches by a goroutine that runs only while there is something to write; an overflowing queue closes the connection. Read and write buffers come from a `conc.BufferPool` and are held only while reading or writing.
- `Handler` receives request frames with bounded concurrency and per-connection order, and answers with `Request.Reply` or `Request.Fail`.
- `Server.Push` reaches local connections. `Locator` and `Watcher` record routes as leases; `MemoryLocator` keeps them in memory. `Router.Deliver` and `Router.Kick` reach connections on any node through a `dove.DirectBroker`, at most once.
- `Server` has the srv endpoint method set with `Close` and `SetReady`. `Shutdown` asks clients to reconnect elsewhere at `DrainRate` and removes their routes. `Observe` reports connections, disconnections, refusals, overflows and inbox drops; `Stats` counts connections.
- A WebSocket connection writes the frames of a batch with `trans/ws` `Conn.WriteMessages`, one system call where they fit, and takes its remote address from `Conn.RemoteAddr` once upgraded. An idle WebSocket connection uses about 10 KB of server memory, close to the 9.6 KB of a TCP connection.
- Module `github.com/luminyra/moor/nats`: `Locator` on a NATS JetStream key-value bucket with per-key TTL and `Watch`, for NATS Server 2.11 or later.

### Requirements

- Requires `conc` v0.3.0 (`BufferPool`), `trans/ws` v0.4.0 (`Conn.WriteMessages`, `Conn.RemoteAddr`, buffers held only while reading or writing) and `dove` v0.3.0 (`DirectBroker`, `NewDirect`, `NewInbox`).
