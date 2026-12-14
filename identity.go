package moor

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"time"

	"github.com/luminyra/errs"
)

// Identity is who holds a connection, as an Authenticator established it.
type Identity struct {
	// User is the account. Required.
	User string
	// Device identifies one installation of the client app, stable across
	// reconnections. A second connection of the same User and Device
	// replaces the first. Required.
	Device string
	// Platform names the client platform, such as "android", "ios",
	// "macos" or "windows", for Policy and Target.
	Platform string
	// Session identifies this connection. Empty selects a random one.
	Session string
	// Expires, when set, closes the connection with ReasonExpired at that
	// time, such as when its token expires, unless the client refreshes
	// its credentials first with a Refresh frame.
	Expires time.Time
	// Attrs carries anything else the application wants to keep with the
	// connection. moor does not read it.
	Attrs map[string]string
}

// Handshake is what an Authenticator sees of a new connection.
type Handshake struct {
	// Transport is "ws" or "tcp".
	Transport string
	// Request is the WebSocket upgrade request, with its headers and
	// query, or nil over TCP.
	Request *http.Request
	// Credentials is the payload of the client's Auth or Refresh frame, or
	// nil while a WebSocket upgrade is authenticated from Request.
	Credentials []byte
	// RemoteAddr is the peer's address.
	RemoteAddr net.Addr
	// TLS is the TLS state of a connection that the server's TLSConfig
	// terminated, with any client certificates, or nil. It is nil for a
	// refresh.
	TLS *tls.ConnectionState
	// Current is the identity of the connection when a client refreshes
	// its credentials with a Refresh frame, or nil for a new connection.
	// Request is nil for a refresh.
	Current *Identity
}

// Authenticator establishes the identity of a new connection.
//
// For a WebSocket connection it runs first with the upgrade Request and no
// Credentials. Returning an error matching ErrNoCredentials completes the
// upgrade and waits for an Auth frame, for which it runs again with
// Credentials; any other error refuses the upgrade with 401. Over TCP it
// runs once, with the Auth frame. Errors close the connection with
// ReasonUnauthorized; the text of the Close frame is "unauthorized".
//
// It runs again, with Handshake.Current set, for each Refresh frame of an
// admitted connection. The identity it returns must name the same User and
// Device, and the same Platform and Session unless it leaves them empty;
// the connection then takes its Expires and Attrs. An error, or an
// identity of someone else (ErrIdentityChanged), answers the Refresh frame
// with a failure and leaves the connection as it was, to close at its
// current expiry.
type Authenticator interface {
	Authenticate(ctx context.Context, h Handshake) (Identity, error)
}

// AuthFunc adapts a function to Authenticator.
type AuthFunc func(ctx context.Context, h Handshake) (Identity, error)

// Authenticate calls f.
func (f AuthFunc) Authenticate(ctx context.Context, h Handshake) (Identity, error) { return f(ctx, h) }

// ErrIdentityChanged reports a refresh whose credentials belong to another
// user, device, platform or session than the connection's. Its errs.Code
// is "MOOR_IDENTITY_CHANGED".
var ErrIdentityChanged = errs.Sentinel("moor: refreshed identity does not match the connection", errs.Code.Attr("MOOR_IDENTITY_CHANGED"))

// ErrNoCredentials tells the server that a WebSocket upgrade request carries
// no credentials, so that the client sends them in an Auth frame.
var ErrNoCredentials = errors.New("moor: no credentials")
