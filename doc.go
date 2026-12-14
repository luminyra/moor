// Package moor is the long-connection access layer of an instant messaging
// backend. A moor node terminates the persistent connections of mobile and
// desktop clients, over WebSocket or TCP with optional TLS, authenticates
// them, keeps a registry of who is connected where, passes client requests
// to the application and pushes frames to clients, including those
// connected to other nodes.
//
// # Wire format
//
// Both transports carry the same [Frame]: a 16-byte big-endian header
// (version, [Kind], [Flags], command, ID, payload length) and an opaque
// payload, such as a protobuf message. A WebSocket binary message holds one
// frame; over TCP frames follow each other. The README specifies the format
// for client SDKs. [AppendFrame], [ParseFrame] and [ReadFrame] encode and
// decode it in Go.
//
// # Connections
//
// A [Server] accepts connections on ListenTCP and ListenWS, or through
// [Server.Serve] and [Server.ServeHTTP]. Its [Authenticator] turns the
// upgrade request or the client's first frame into an [Identity]. [Policy]
// limits the devices of a user; a device that connects again replaces its
// previous connection. A client refreshes its credentials in band with a
// [KindRefresh] frame, which runs the Authenticator again, instead of
// reconnecting when its token expires; [Reason.Reconnect] tells clients
// which closes to reconnect after. Clients send ping frames, or any frame,
// within the idle timeout. The [Handler] receives request frames one at a time per
// connection and answers through the [Request].
//
// Each connection has a bounded queue of outbound frames, written in
// batches by a goroutine that runs only while there is something to write;
// a connection whose queue overflows is closed, so a slow client cannot hold
// up others. Read and write buffers come from a pool and are held only
// while a connection reads or writes.
//
// # Cluster
//
// [Server.Push] reaches local connections. A [Locator] records the route
// of every connection, user to device to node, as a lease that the node
// refreshes. A [Router] looks up routes and publishes frames to the inbox
// of each owning node over a github.com/luminyra/dove DirectBroker, at most
// once; clients fill gaps from per-conversation sequence numbers. Routes
// carry whether the app is in the background, set with
// [Conn.SetBackground], so that a message service can decide on offline
// push notifications.
// [MemoryLocator] serves tests and single nodes; the moor/nats module keeps
// routes in a NATS JetStream key-value bucket.
//
// # Lifecycle
//
// [Server.Shutdown] stops accepting, asks clients to reconnect elsewhere at
// a bounded rate and removes their routes; [Server.Close] closes everything
// at once. The Server has the method set of a github.com/luminyra/srv
// endpoint. [Server.Observe] reports connections, disconnections, refusals,
// failed refreshes and overflows for metrics and presence.
package moor
