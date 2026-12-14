package moor

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestFrameEncoding(t *testing.T) {
	f := Frame{Kind: KindResponse, Flags: FlagError, Command: 0x01020304, ID: 0x0a0b0c0d, Payload: []byte("pay")}
	b := AppendFrame(nil, f)
	want := []byte{1, 6, 0, 1, 1, 2, 3, 4, 0x0a, 0x0b, 0x0c, 0x0d, 0, 0, 0, 3, 'p', 'a', 'y'}
	if !bytes.Equal(b, want) {
		t.Fatalf("encoded % x", b)
	}
	got, err := ParseFrame(b)
	if err != nil || got.Kind != f.Kind || got.Flags != f.Flags || got.Command != f.Command || got.ID != f.ID || string(got.Payload) != "pay" {
		t.Fatalf("%+v %v", got, err)
	}
	got, err = ReadFrame(bytes.NewReader(b), 3)
	if err != nil || string(got.Payload) != "pay" {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := ReadFrame(bytes.NewReader(b), 2); !errors.Is(err, ErrFrameTooLarge) {
		t.Fatal(err)
	}
	if _, err := ReadFrame(bytes.NewReader(b[:17]), 3); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatal(err)
	}
	if _, err := ReadFrame(bytes.NewReader(nil), 3); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
	bad := bytes.Clone(b)
	bad[0] = 2
	if _, err := ReadFrame(bytes.NewReader(bad), 3); !errors.Is(err, ErrVersion) {
		t.Fatal(err)
	}
	if _, err := ParseFrame(bad); !errors.Is(err, ErrVersion) {
		t.Fatal(err)
	}
	if _, err := ParseFrame(b[:10]); !errors.Is(err, ErrMalformed) {
		t.Fatal(err)
	}
	if _, err := ParseFrame(b[:18]); !errors.Is(err, ErrMalformed) {
		t.Fatal(err)
	}
}

func TestNames(t *testing.T) {
	for k, want := range map[Kind]string{KindAuth: "auth", KindClose: "close", KindRefresh: "refresh", 0: "kind(0)", 99: "kind(99)"} {
		if k.String() != want {
			t.Errorf("%d: %s", k, k)
		}
	}
	for r, want := range map[Reason]string{ReasonNormal: "normal", ReasonProtocol: "protocol", 150: "reason(150)"} {
		if r.String() != want {
			t.Errorf("%d: %s", r, r)
		}
	}
	for k, want := range map[EventKind]string{Connected: "connected", Dropped: "dropped", RefreshFailed: "refresh-failed", 0: "event(0)"} {
		if k.String() != want {
			t.Errorf("%d: %s", k, k)
		}
	}
}

func TestCloseFrame(t *testing.T) {
	f := CloseFrame(ReasonReconnect, "10.0.0.1:7000")
	if f.Kind != KindClose {
		t.Fatal(f.Kind)
	}
	if r, text := ParseClose(f.Payload); r != ReasonReconnect || text != "10.0.0.1:7000" {
		t.Fatal(r, text)
	}
	if r, text := ParseClose(nil); r != ReasonNormal || text != "" {
		t.Fatal(r, text)
	}
	long := strings.Repeat("é", 100) // 200 bytes
	_, text := ParseClose(CloseFrame(ReasonKicked, long).Payload)
	if len(text) != 122 || !strings.HasPrefix(long, text) {
		t.Fatalf("%d %q", len(text), text)
	}
	if wsCloseCode(ReasonKicked) != 4004 || wsCloseCode(5000) != 4999 {
		t.Fatal("close codes")
	}
}

func TestWelcome(t *testing.T) {
	w := Welcome{IdleTimeout: 90000, Time: 1765700000000, Session: "abc"}
	b := AppendWelcome(nil, w)
	if len(b) != 17 {
		t.Fatal(len(b))
	}
	got, err := ParseWelcome(append(b, 9, 9)) // later fields are ignored
	if err != nil || got != w {
		t.Fatalf("%+v %v", got, err)
	}
	if _, err := ParseWelcome(b[:13]); err == nil {
		t.Fatal("short header")
	}
	if _, err := ParseWelcome(b[:15]); err == nil {
		t.Fatal("short session")
	}
}

func FuzzParseFrame(f *testing.F) {
	f.Add(AppendFrame(nil, Frame{Kind: KindRequest, ID: 1, Payload: []byte("x")}))
	f.Fuzz(func(t *testing.T, b []byte) {
		fr, err := ParseFrame(b)
		if err != nil {
			return
		}
		if !bytes.Equal(AppendFrame(nil, fr), b) {
			t.Fatal("round trip")
		}
	})
}
