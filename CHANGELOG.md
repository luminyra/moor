# Changelog

All notable changes to this project are documented in this file. The format
is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this
project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
