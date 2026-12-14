package moor

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"time"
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
	// time, such as when its token expires.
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
	// Credentials is the payload of the client's Auth frame, or nil while
	// a WebSocket upgrade is authenticated from Request.
	Credentials []byte
	// RemoteAddr is the peer's address.
	RemoteAddr net.Addr
	// TLS is the TLS state of a connection that the server's TLSConfig
	// terminated, with any client certificates, or nil.
	TLS *tls.ConnectionState
}

// Authenticator establishes the identity of a new connection.
//
// For a WebSocket connection it runs first with the upgrade Request and no
// Credentials. Returning an error matching ErrNoCredentials completes the
// upgrade and waits for an Auth frame, for which it runs again with
// Credentials; any other error refuses the upgrade with 401. Over TCP it
// runs once, with the Auth frame. Errors close the connection with
// ReasonUnauthorized; the text of the Close frame is "unauthorized".
type Authenticator interface {
	Authenticate(ctx context.Context, h Handshake) (Identity, error)
}

// AuthFunc adapts a function to Authenticator.
type AuthFunc func(ctx context.Context, h Handshake) (Identity, error)

// Authenticate calls f.
func (f AuthFunc) Authenticate(ctx context.Context, h Handshake) (Identity, error) { return f(ctx, h) }

// ErrNoCredentials tells the server that a WebSocket upgrade request carries
// no credentials, so that the client sends them in an Auth frame.
var ErrNoCredentials = errors.New("moor: no credentials")
