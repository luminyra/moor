package moor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"time"
	"unicode/utf8"
)

// Version is the wire format version that moor speaks, the first byte of
// every frame header.
const Version = 1

// HeaderSize is the length in bytes of a frame header.
const HeaderSize = 16

// MaxCloseText is the longest text, in bytes, that a Close frame carries.
// It fits the reason of a WebSocket close frame.
const MaxCloseText = 123

// Kind says what a frame is for.
type Kind uint8

// Frame kinds. Clients send KindAuth, KindPing, KindRequest, KindRefresh
// and KindClose; the server sends KindAuthOK, KindPong, KindResponse,
// KindPush and KindClose.
const (
	// KindAuth carries the client's credentials in its payload. It is the
	// first frame of a connection that did not authenticate during the
	// WebSocket handshake.
	KindAuth Kind = 1
	// KindAuthOK accepts a connection; see the README for its payload.
	KindAuthOK Kind = 2
	// KindPing keeps an idle connection open. The server answers with a Pong
	// that has the same ID.
	KindPing Kind = 3
	// KindPong answers a Ping.
	KindPong Kind = 4
	// KindRequest carries an application command to the server. A non-zero ID
	// asks for a Response with the same ID.
	KindRequest Kind = 5
	// KindResponse answers a Request, with the request's command and ID.
	KindResponse Kind = 6
	// KindPush carries a message that the server sends on its own.
	KindPush Kind = 7
	// KindClose ends the connection. Its payload is a big-endian uint16
	// Reason followed by UTF-8 text.
	KindClose Kind = 8
	// KindRefresh carries new credentials for an authenticated connection,
	// such as a fresh access token, in its payload. The server answers with
	// a Response of the same ID: on success its payload is the new expiry,
	// see AppendExpiry; on failure it has FlagError and the connection
	// stays open until its current expiry.
	KindRefresh Kind = 9
)

var kindNames = [...]string{"", "auth", "auth-ok", "ping", "pong", "request", "response", "push", "close", "refresh"}

// String returns the name of the frame kind, such as "request".
func (k Kind) String() string {
	if int(k) < len(kindNames) && k != 0 {
		return kindNames[k]
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// Flags modify a frame. Receivers ignore flags they do not know.
type Flags uint16

// FlagError marks a Response whose payload describes a failure.
const FlagError Flags = 1 << 0

// Frame is one unit of the moor wire format: a 16-byte header followed by
// an opaque payload, such as an encoded protobuf message.
type Frame struct {
	// Kind says what the frame is for.
	Kind Kind
	// Flags modify the frame.
	Flags Flags
	// Command is the application's command or message type. moor does not
	// interpret it.
	Command uint32
	// ID correlates a Request with its Response, and a Ping with its Pong.
	// Zero means none.
	ID uint32
	// Payload is the body. In a frame passed to a Handler it is valid only
	// until the handler returns.
	Payload []byte
}

var (
	// ErrFrameTooLarge reports a frame whose payload exceeds the limit.
	ErrFrameTooLarge = errors.New("moor: frame too large")
	// ErrVersion reports a frame of a wire format version other than Version.
	ErrVersion = errors.New("moor: unsupported frame version")
	// ErrMalformed reports bytes that are not a valid frame.
	ErrMalformed = errors.New("moor: malformed frame")
)

// AppendFrame appends the encoding of f to b and returns the result.
func AppendFrame(b []byte, f Frame) []byte {
	b = appendHeader(b, f, len(f.Payload))
	return append(b, f.Payload...)
}

func appendHeader(b []byte, f Frame, n int) []byte {
	b = append(b, Version, byte(f.Kind))
	b = binary.BigEndian.AppendUint16(b, uint16(f.Flags))
	b = binary.BigEndian.AppendUint32(b, f.Command)
	b = binary.BigEndian.AppendUint32(b, f.ID)
	return binary.BigEndian.AppendUint32(b, uint32(n))
}

// encode returns the encoding of f in a new slice.
func encode(f Frame) []byte {
	return AppendFrame(make([]byte, 0, HeaderSize+len(f.Payload)), f)
}

// parseHeader decodes a header and returns the frame without its payload
// and the payload length.
func parseHeader(h []byte) (Frame, int, error) {
	if h[0] != Version {
		return Frame{}, 0, ErrVersion
	}
	f := Frame{
		Kind:    Kind(h[1]),
		Flags:   Flags(binary.BigEndian.Uint16(h[2:])),
		Command: binary.BigEndian.Uint32(h[4:]),
		ID:      binary.BigEndian.Uint32(h[8:]),
	}
	return f, int(binary.BigEndian.Uint32(h[12:])), nil
}

// ParseFrame decodes b, which must hold exactly one frame, as a WebSocket
// message does. The payload aliases b.
func ParseFrame(b []byte) (Frame, error) {
	if len(b) < HeaderSize {
		return Frame{}, ErrMalformed
	}
	f, n, err := parseHeader(b)
	if err != nil {
		return Frame{}, err
	}
	if n != len(b)-HeaderSize {
		return Frame{}, ErrMalformed
	}
	f.Payload = b[HeaderSize:]
	return f, nil
}

// ReadFrame reads one frame from a stream, as over TCP, refusing a payload
// longer than max bytes with ErrFrameTooLarge. The payload is a new slice.
func ReadFrame(r io.Reader, max int) (Frame, error) {
	var h [HeaderSize]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return Frame{}, err
	}
	f, n, err := parseHeader(h[:])
	if err != nil {
		return Frame{}, err
	}
	if n > max {
		return Frame{}, ErrFrameTooLarge
	}
	f.Payload = make([]byte, n)
	if _, err := io.ReadFull(r, f.Payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return Frame{}, err
	}
	return f, nil
}

// Reason says why a connection closed. Codes below 100 are moor's own;
// applications may use 100 to 999 for their own reasons, such as in Kick:
// 100 to 499 for closes after which the client should reconnect, 500 to
// 999 for terminal ones. Reconnect tells them apart.
type Reason uint16

// Close reasons.
const (
	// ReasonNormal is an orderly close, such as a client signing out.
	ReasonNormal Reason = 0
	// ReasonUnauthorized refuses credentials. Do not reconnect with the
	// same credentials.
	ReasonUnauthorized Reason = 1
	// ReasonExpired ends a connection whose identity expired. Reconnect
	// with fresh credentials.
	ReasonExpired Reason = 2
	// ReasonReplaced ends a connection because the same device connected
	// again. Do not reconnect automatically.
	ReasonReplaced Reason = 3
	// ReasonKicked ends a connection at the application's request.
	ReasonKicked Reason = 4
	// ReasonDeviceLimit closes the oldest device, or refuses a new one,
	// under a Policy.
	ReasonDeviceLimit Reason = 5
	// ReasonReconnect asks the client to reconnect, through the load
	// balancer, because the node is shutting down. The text may carry a
	// hint, such as another address.
	ReasonReconnect Reason = 6
	// ReasonOverloaded ends a connection that did not keep up with its
	// frames, or that the server cannot accept now. Reconnect with backoff.
	ReasonOverloaded Reason = 7
	// ReasonIdle ends a connection that sent nothing for the idle timeout.
	ReasonIdle Reason = 8
	// ReasonProtocol ends a connection that broke the wire format.
	ReasonProtocol Reason = 9
)

var reasonNames = [...]string{"normal", "unauthorized", "expired", "replaced", "kicked", "device-limit", "reconnect", "overloaded", "idle", "protocol"}

// String returns the name of the reason, such as "unauthorized".
func (r Reason) String() string {
	if int(r) < len(reasonNames) {
		return reasonNames[r]
	}
	return fmt.Sprintf("reason(%d)", uint16(r))
}

// Reconnect reports whether a client closed for r should connect again on
// its own: after ReasonExpired with fresh credentials, after
// ReasonReconnect, ReasonOverloaded and ReasonIdle, and after application
// reasons 100 to 499. Every other reason, including ReasonNormal, codes
// that moor does not define and application reasons 500 to 999, is
// terminal: the client waits for its user or application to act.
func (r Reason) Reconnect() bool {
	switch r {
	case ReasonExpired, ReasonReconnect, ReasonOverloaded, ReasonIdle:
		return true
	}
	return r >= 100 && r < 500
}

// CloseFrame returns a Close frame with reason and text, which is cut to
// MaxCloseText bytes at a UTF-8 boundary.
func CloseFrame(reason Reason, text string) Frame {
	text = truncate(text, MaxCloseText)
	p := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(text)), uint16(reason))
	return Frame{Kind: KindClose, Payload: append(p, text...)}
}

// ParseClose returns the reason and text of a Close frame's payload. An
// empty payload is ReasonNormal.
func ParseClose(payload []byte) (Reason, string) {
	if len(payload) < 2 {
		return ReasonNormal, ""
	}
	return Reason(binary.BigEndian.Uint16(payload)), string(payload[2:])
}

// truncate cuts s to at most n bytes without splitting a UTF-8 sequence.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// Welcome is the payload of an AuthOK frame.
type Welcome struct {
	// IdleTimeout is how long the server waits for a frame before it
	// closes the connection. Clients ping at a fraction of it.
	IdleTimeout uint32 // milliseconds
	// Time is the server's clock, in Unix milliseconds.
	Time uint64
	// Session identifies the connection.
	Session string
}

// AppendWelcome appends the AuthOK payload w to b.
func AppendWelcome(b []byte, w Welcome) []byte {
	b = binary.BigEndian.AppendUint32(b, w.IdleTimeout)
	b = binary.BigEndian.AppendUint64(b, w.Time)
	s := w.Session[:min(len(w.Session), 0xffff)]
	b = binary.BigEndian.AppendUint16(b, uint16(len(s)))
	return append(b, s...)
}

// AppendExpiry appends the payload of a successful refresh's Response to b:
// the identity's new expiry in Unix milliseconds as 8 big-endian bytes, 0
// when it does not expire.
func AppendExpiry(b []byte, expires time.Time) []byte {
	var ms uint64
	if !expires.IsZero() {
		ms = uint64(max(expires.UnixMilli(), 1))
	}
	return binary.BigEndian.AppendUint64(b, ms)
}

// ParseExpiry decodes the payload of a successful refresh's Response,
// ignoring bytes after the fields it knows. The zero time means no expiry.
func ParseExpiry(p []byte) (time.Time, error) {
	if len(p) < 8 {
		return time.Time{}, ErrMalformed
	}
	ms := binary.BigEndian.Uint64(p)
	if ms == 0 {
		return time.Time{}, nil
	}
	return time.UnixMilli(int64(ms)), nil
}

// ParseWelcome decodes an AuthOK payload, ignoring bytes after the fields
// it knows.
func ParseWelcome(p []byte) (Welcome, error) {
	if len(p) < 14 {
		return Welcome{}, ErrMalformed
	}
	n := int(binary.BigEndian.Uint16(p[12:]))
	if len(p) < 14+n {
		return Welcome{}, ErrMalformed
	}
	return Welcome{
		IdleTimeout: binary.BigEndian.Uint32(p),
		Time:        binary.BigEndian.Uint64(p[4:]),
		Session:     string(p[14 : 14+n]),
	}, nil
}
