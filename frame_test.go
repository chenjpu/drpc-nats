// Copyright 2026 chenjpu
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package drpcnats

import (
	"bytes"
	"encoding/binary"
	"errors"
	"strings"
	"testing"
	"time"

	"storj.io/drpc/drpcwire"
)

// TestDefaults pins the exported defaults and the defaultConfig they resolve
// to. DefaultChunkSize and DefaultWindow intentionally match drpc's own wire
// defaults: drpcwire.SplitData splits at 64 KiB when n is zero, and
// drpcwire.ReaderOptions.MaximumBufferSize defaults to 4 MiB (unexported, so
// the value is checked against the documented default). The remaining knobs
// have no drpc counterpart and use this package's own proposed values
// (ADR-014).
func TestDefaults(t *testing.T) {
	cases := []struct {
		name string
		got  any
		want any
	}{
		{"DefaultPrefix", DefaultPrefix, "drpc"},
		{"DefaultChunkSize", DefaultChunkSize, 64 << 10},
		{"DefaultWindow", DefaultWindow, 4 << 20},
		{"DefaultMaxSessions", DefaultMaxSessions, 1024},
		{"DefaultAcceptBacklog", DefaultAcceptBacklog, 64},
		{"DefaultHandshakeTimeout", DefaultHandshakeTimeout, 5 * time.Second},
		{"DefaultHeartbeatInterval", DefaultHeartbeatInterval, 20 * time.Second},
		{"DefaultSessionIdleTimeout", DefaultSessionIdleTimeout, 60 * time.Second},
	}
	for _, tc := range cases {
		if tc.got != tc.want {
			t.Errorf("%s = %v, want %v", tc.name, tc.got, tc.want)
		}
	}

	cfg := defaultConfig()
	if cfg.prefix != DefaultPrefix || cfg.chunkSize != DefaultChunkSize || cfg.window != DefaultWindow ||
		cfg.maxSessions != DefaultMaxSessions || cfg.acceptBacklog != DefaultAcceptBacklog ||
		cfg.handshakeTimeout != DefaultHandshakeTimeout || cfg.heartbeat != DefaultHeartbeatInterval ||
		cfg.idleTimeout != DefaultSessionIdleTimeout || cfg.queueGroup != "" || cfg.onError != nil {
		t.Fatalf("defaultConfig = %+v does not match the exported defaults", cfg)
	}

	prefix, suffix := drpcwire.SplitData(make([]byte, DefaultChunkSize+1), 0)
	if len(prefix) != DefaultChunkSize || len(suffix) != 1 {
		t.Fatalf("drpcwire.SplitData default split = %d + %d bytes, want %d + 1; DefaultChunkSize no longer matches drpc",
			len(prefix), len(suffix), DefaultChunkSize)
	}
}

func TestOpenRoundTrip(t *testing.T) {
	var sid [sidSize]byte
	for i := range sid {
		sid[i] = byte(i)
	}
	in := openFrame{sid: sid, chunk: 65536, window: 1 << 20}
	data := encodeOpen(in)
	if len(data) != openSize {
		t.Fatalf("encodeOpen length = %d, want %d", len(data), openSize)
	}
	out, err := parseOpen(data)
	if err != nil {
		t.Fatalf("parseOpen: %v", err)
	}
	if out != in {
		t.Fatalf("parseOpen = %+v, want %+v", out, in)
	}
}

func TestOpenRejects(t *testing.T) {
	var sid [sidSize]byte
	valid := encodeOpen(openFrame{sid: sid, chunk: 1024, window: 4096})
	mutate := func(f func([]byte) []byte) []byte {
		return f(append([]byte(nil), valid...))
	}
	cases := []struct {
		name string
		data []byte
	}{
		{"short", valid[:len(valid)-1]},
		{"long", append(append([]byte(nil), valid...), 0)},
		{"bad magic", mutate(func(b []byte) []byte { b[0] = 'X'; return b })},
		{"bad version", mutate(func(b []byte) []byte { b[4] = 2; return b })},
		{"zero chunk", encodeOpen(openFrame{sid: sid, chunk: 0, window: 4096})},
		{"chunk too large", encodeOpen(openFrame{sid: sid, chunk: maxChunkSize + 1, window: 4096})},
		{"zero window", encodeOpen(openFrame{sid: sid, chunk: 1024, window: 0})},
		{"window too large", encodeOpen(openFrame{sid: sid, chunk: 1024, window: maxWindowSize + 1})},
		{"empty", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := parseOpen(tc.data); !errors.Is(err, ErrProtocol) {
				t.Fatalf("parseOpen error = %v, want ErrProtocol", err)
			}
		})
	}
}

func TestAcceptRefuseCreditRoundTrip(t *testing.T) {
	data := encodeAccept(4096)
	chunk, err := parseAccept(data)
	if err != nil || chunk != 4096 {
		t.Fatalf("parseAccept = %d, %v; want 4096, nil", chunk, err)
	}
	if _, err := parseAccept(encodeAccept(0)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseAccept(0) error = %v, want ErrProtocol", err)
	}
	if _, err := parseAccept(encodeAccept(maxChunkSize + 1)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseAccept(max+1) error = %v, want ErrProtocol", err)
	}
	if _, err := parseAccept([]byte{msgData}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseAccept(wrong type) error = %v, want ErrProtocol", err)
	}

	ref := encodeRefuse(refuseBusy, "full")
	code, reason, err := parseRefuse(ref)
	if err != nil || code != refuseBusy || reason != "full" {
		t.Fatalf("parseRefuse = %v, %q, %v; want busy, full, nil", code, reason, err)
	}
	long := encodeRefuse(refuseInternal, strings.Repeat("r", 1000))
	if len(long) != 3+256 {
		t.Fatalf("long refusal length = %d, want %d", len(long), 3+256)
	}
	exact := encodeRefuse(refuseInternal, strings.Repeat("r", 256))
	if len(exact) != maxRefuseBytes {
		t.Fatalf("256-byte reason refusal length = %d, want %d", len(exact), maxRefuseBytes)
	}
	if code, reason, err := parseRefuse(exact); err != nil || code != refuseInternal || len(reason) != 256 {
		t.Fatalf("parseRefuse(max) = %v, %d-byte reason, %v; want internal, 256, nil", code, len(reason), err)
	}
	if _, _, err := parseRefuse(append(exact, 'x')); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseRefuse(max+1) error = %v, want ErrProtocol", err)
	}
	if _, _, err := parseRefuse([]byte{msgRefuse, protocolVersion}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseRefuse(short) error = %v, want ErrProtocol", err)
	}
	if _, _, err := parseRefuse([]byte{msgAccept, protocolVersion, byte(refuseBusy)}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseRefuse(wrong type) error = %v, want ErrProtocol", err)
	}

	for _, tc := range []struct {
		code refuseCode
		want string
	}{
		{refuseClosed, "closed"},
		{refuseBusy, "busy"},
		{refuseBadOpen, "bad request"},
		{refuseInternal, "internal"},
		{refuseCode(42), "unknown(42)"},
	} {
		if got := tc.code.String(); got != tc.want {
			t.Fatalf("refuseCode(%d).String() = %q, want %q", tc.code, got, tc.want)
		}
	}

	credit := encodeCredit(12345)
	amount, err := parseCredit(credit)
	if err != nil || amount != 12345 {
		t.Fatalf("parseCredit = %d, %v; want 12345, nil", amount, err)
	}
	if _, err := parseCredit([]byte{ctrlPing, 0, 0, 0, 0, 0, 0, 0, 1}); !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseCredit(wrong type) error = %v, want ErrProtocol", err)
	}
}

func TestDataFrameRoundTrip(t *testing.T) {
	payload := []byte("hello")
	frame := newDataFrame(7, payload)
	typ, seq, got, err := parseDataFrame(frame)
	if err != nil || typ != msgData || seq != 7 || !bytes.Equal(got, payload) {
		t.Fatalf("parseDataFrame = %x, %d, %q, %v", typ, seq, got, err)
	}
	fin := newFinFrame(9)
	typ, seq, got, err = parseDataFrame(fin)
	if err != nil || typ != msgFin || seq != 9 || len(got) != 0 {
		t.Fatalf("parseDataFrame(FIN) = %x, %d, %q, %v", typ, seq, got, err)
	}
	if _, _, _, err := parseDataFrame(newDataFrame(0, nil)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("empty DATA error = %v, want ErrProtocol", err)
	}
	if _, _, _, err := parseDataFrame(append(newFinFrame(0), 1)); !errors.Is(err, ErrProtocol) {
		t.Fatalf("FIN with payload error = %v, want ErrProtocol", err)
	}
}

func TestDeriveSubjectsAndTokens(t *testing.T) {
	sid := strings.Repeat("ab", sidSize)
	subj := deriveSubjects("p.q", "svc", sid)
	if subj.open != "p.q.svc" ||
		subj.c2s != "p.q.svc.c2s."+sid ||
		subj.s2c != "p.q.svc.s2c."+sid ||
		subj.ctrlC2S != "p.q.svc.ctrl.c2s."+sid ||
		subj.ctrlS2C != "p.q.svc.ctrl.s2c."+sid {
		t.Fatalf("deriveSubjects = %+v", subj)
	}
	if !validSIDToken(sid) {
		t.Fatal("validSIDToken rejected a valid token")
	}
	for _, bad := range []string{"", sid[:31], sid + "a", strings.ToUpper(sid), strings.Repeat("g", 32)} {
		if validSIDToken(bad) {
			t.Fatalf("validSIDToken accepted %q", bad)
		}
	}
}

func TestValidateHelpers(t *testing.T) {
	good := []string{"a", "A0", "a_b-c", "x.y-z", "drpc.v1"}
	for _, s := range good {
		if err := validatePrefix(s); err != nil {
			t.Fatalf("validatePrefix(%q) = %v", s, err)
		}
		if !strings.Contains(s, ".") {
			if err := validateService(s); err != nil {
				t.Fatalf("validateService(%q) = %v", s, err)
			}
		}
	}
	for _, s := range []string{"", ".", "a.", ".a", "a..b", "a.*", "a.>", "a b", "a/b", "a\tb"} {
		if err := validatePrefix(s); err == nil {
			t.Fatalf("validatePrefix accepted %q", s)
		}
	}
	for _, s := range []string{"", "a.b", "a*", ">", "a b", "a/b"} {
		if err := validateService(s); err == nil {
			t.Fatalf("validateService accepted %q", s)
		}
	}
	for _, s := range []string{"", "a b", "a*b", "a.>", "a/b"} {
		if err := validateQueueGroup(s); err == nil {
			t.Fatalf("validateQueueGroup accepted %q", s)
		}
	}
	for _, s := range []string{"svc", "svc.q1", "a_b-c"} {
		if err := validateQueueGroup(s); err != nil {
			t.Fatalf("validateQueueGroup(%q) = %v", s, err)
		}
	}
}

// FuzzParseDataFrame checks that arbitrary input never panics the data-frame
// parser and that anything accepted re-encodes to the same bytes.
func FuzzParseDataFrame(f *testing.F) {
	f.Add(newDataFrame(0, []byte("x")))
	f.Add(newFinFrame(42))
	f.Add([]byte{msgData})
	f.Add([]byte{})
	f.Add([]byte{0x7f, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, data []byte) {
		typ, seq, payload, err := parseDataFrame(data)
		if err != nil {
			return
		}
		var reencoded []byte
		switch typ {
		case msgData:
			if len(payload) == 0 {
				t.Fatal("accepted an empty DATA payload")
			}
			reencoded = newDataFrame(seq, payload)
		case msgFin:
			if len(payload) != 0 {
				t.Fatal("accepted a FIN with payload")
			}
			reencoded = newFinFrame(seq)
		default:
			t.Fatalf("accepted unknown frame type %#x", typ)
		}
		if !bytes.Equal(reencoded, data) {
			t.Fatalf("re-encoded frame %x differs from input %x", reencoded, data)
		}
	})
}

// FuzzParseOpen checks the OPEN parser against arbitrary input.
func FuzzParseOpen(f *testing.F) {
	var sid [sidSize]byte
	f.Add(encodeOpen(openFrame{sid: sid, chunk: 1024, window: 4096}))
	f.Add([]byte("DRPN"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		parsed, err := parseOpen(data)
		if err != nil {
			return
		}
		if parsed.chunk < 1 || parsed.chunk > maxChunkSize {
			t.Fatalf("accepted chunk %d", parsed.chunk)
		}
		if parsed.window < 1 || parsed.window > maxWindowSize {
			t.Fatalf("accepted window %d", parsed.window)
		}
		if !bytes.Equal(encodeOpen(parsed), data) {
			t.Fatal("re-encoded OPEN differs from input")
		}
	})
}

// FuzzParseHandshakeReply checks the ACCEPT and REFUSE parsers against
// arbitrary input.
func FuzzParseHandshakeReply(f *testing.F) {
	f.Add(encodeAccept(1024))
	f.Add(encodeRefuse(refuseBusy, "busy"))
	f.Add(encodeRefuse(refuseInternal, strings.Repeat("x", 300)))
	f.Add(append(encodeRefuse(refuseInternal, strings.Repeat("x", 256)), 'x'))
	f.Add([]byte{msgAccept})
	f.Add([]byte{msgRefuse, protocolVersion})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		switch data[0] {
		case msgAccept:
			chunk, err := parseAccept(data)
			if err != nil {
				return
			}
			if chunk < 1 || chunk > maxChunkSize {
				t.Fatalf("accepted chunk %d", chunk)
			}
			if !bytes.Equal(encodeAccept(chunk), data) {
				t.Fatal("re-encoded ACCEPT differs from input")
			}
		case msgRefuse:
			code, reason, err := parseRefuse(data)
			if err != nil {
				return
			}
			if len(data) > maxRefuseBytes {
				t.Fatalf("accepted %d-byte REFUSE, limit is %d", len(data), maxRefuseBytes)
			}
			if len(data) < refuseMinSize || data[2] != byte(code) || string(data[3:]) != reason {
				t.Fatal("parsed REFUSE does not match input")
			}
			_ = code.String()
			if len(reason) <= 256 && !bytes.Equal(encodeRefuse(code, reason), data) {
				t.Fatal("re-encoded REFUSE differs from input")
			}
		}
	})
}

// FuzzParseCredit checks the credit parser against arbitrary input.
func FuzzParseCredit(f *testing.F) {
	f.Add(encodeCredit(1))
	f.Add(encodeCredit(maxWindowSize))
	f.Add([]byte{ctrlCredit, 0, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		amount, err := parseCredit(data)
		if err != nil {
			return
		}
		if amount == 0 || amount > maxWindowSize {
			t.Fatalf("accepted credit %d", amount)
		}
		if len(data) != creditSize || binary.BigEndian.Uint64(data[1:]) != amount {
			t.Fatal("parsed credit does not match input")
		}
		if !bytes.Equal(encodeCredit(amount), data) {
			t.Fatal("re-encoded credit differs from input")
		}
	})
}
