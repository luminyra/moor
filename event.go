package moor

import (
	"fmt"
	"net"
	"time"
)

// EventKind says what an Event reports.
type EventKind uint8

// Event kinds.
const (
	// Connected reports a connection that was authenticated and admitted:
	// its user's device is online on this node.
	Connected EventKind = iota + 1
	// Disconnected reports the end of a Connected connection, with the
	// Reason the server closed it for, or ReasonNormal when the client
	// left, and how long it lasted.
	Disconnected
	// Refused reports a connection turned away before it was admitted:
	// ReasonUnauthorized with the authentication error in Err,
	// ReasonDeviceLimit under a Policy, ReasonReconnect while draining, or
	// ReasonProtocol for a client that did not authenticate properly.
	Refused
	// Overflow reports a connection closed because its queue was full.
	Overflow
	// Dropped reports Count cross-node messages that the node's inbox
	// discarded because it fell behind.
	Dropped
	// RefreshFailed reports a Refresh frame whose credentials the
	// Authenticator refused, with the error in Err, or that named another
	// identity, ErrIdentityChanged. The connection keeps its Identity and
	// closes at its expiry unless a later refresh succeeds.
	RefreshFailed
)

var eventNames = [...]string{"", "connected", "disconnected", "refused", "overflow", "dropped", "refresh-failed"}

// String returns the name of the event, such as "disconnected".
func (k EventKind) String() string {
	if int(k) < len(eventNames) && k != 0 {
		return eventNames[k]
	}
	return fmt.Sprintf("event(%d)", uint8(k))
}

// Event reports a change for metrics, logs and presence. See
// Server.Observe.
type Event struct {
	Kind       EventKind
	Identity   Identity
	Transport  string
	RemoteAddr net.Addr
	Reason     Reason
	// Err is the cause of a Refused or RefreshFailed event, when there is
	// one.
	Err error
	// Since identifies the accepted connection on Connected and
	// Disconnected events, even when a reconnect reuses its session.
	Since time.Time
	// Duration is how long a Disconnected connection lasted.
	Duration time.Duration
	// Count is the number of messages of a Dropped event.
	Count int
}

// Stats is a snapshot of a server's connections, for gauges.
type Stats struct {
	// Connections counts admitted connections.
	Connections int
	// Pending counts connections that are still authenticating.
	Pending int
}
