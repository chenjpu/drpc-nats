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
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats.go"
)

// TestSequenceViolations covers every way a peer can break the data-subject
// sequence contract. Each case must fail the session with ErrProtocol.
func TestSequenceViolations(t *testing.T) {
	cases := []struct {
		name  string
		drive func(p *internalPair)
		want  string
	}{
		{
			name:  "gap",
			drive: func(p *internalPair) { p.publishData(1, []byte("x")) },
			want:  "sequence mismatch",
		},
		{
			name: "duplicate",
			drive: func(p *internalPair) {
				p.publishData(0, []byte("a"))
				p.publishData(0, []byte("b"))
			},
			want: "sequence mismatch",
		},
		{
			name: "reordered",
			drive: func(p *internalPair) {
				p.publishData(1, []byte("b"))
				p.publishData(0, []byte("a"))
			},
			want: "sequence mismatch",
		},
		{
			name: "frame after FIN",
			drive: func(p *internalPair) {
				p.publishData(0, []byte("a"))
				p.publishFin(1)
				p.publishData(2, []byte("b"))
			},
			want: "after FIN",
		},
		{
			name:  "second FIN",
			drive: func(p *internalPair) { p.publishFin(0); p.publishFin(1) },
			want:  "after FIN",
		},
		{
			name:  "empty DATA payload",
			drive: func(p *internalPair) { p.publishRawData(newDataFrame(0, nil)) },
			want:  "empty chunk",
		},
		{
			name:  "FIN with payload",
			drive: func(p *internalPair) { p.publishRawData(append(newFinFrame(0), 'x')) },
			want:  "payload",
		},
		{
			name:  "unknown data type",
			drive: func(p *internalPair) { p.publishRawData(append([]byte{0x7f}, make([]byte, 8)...)) },
			want:  "unexpected frame type",
		},
		{
			name:  "truncated header",
			drive: func(p *internalPair) { p.publishRawData([]byte{msgData, 0, 0}) },
			want:  "data frame has",
		},
		{
			name:  "empty message",
			drive: func(p *internalPair) { p.publishRawData(nil) },
			want:  "data frame has",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newInternalPair(t, nil, nil)
			tc.drive(p)
			expectProtocolError(t, p.server, tc.want)
		})
	}
}

// TestWindowViolation checks that a peer exceeding the advertised receive
// window fails the session even if the application has not read yet.
func TestWindowViolation(t *testing.T) {
	opts := []Option{WithChunkSize(8), WithWindow(16)}
	p := newInternalPair(t, opts, opts)

	p.publishData(0, make([]byte, 8))
	p.publishData(1, make([]byte, 8))
	// Exactly at the window: still valid, and readable.
	got := make([]byte, 16)
	if _, err := io.ReadFull(p.server, got); err != nil {
		t.Fatalf("ReadFull at window limit: %v", err)
	}
	// Read all 16 bytes (which grants fresh credit), then overrun the window
	// in one burst without reading.
	p.publishData(2, make([]byte, 8))
	p.publishData(3, make([]byte, 8))
	p.publishData(4, []byte("x"))
	expectProtocolError(t, p.server, "receive window")
}

// TestWindowViolationBeforeRead checks the boundary arithmetic when the
// unread buffer is non-empty: window 16, 9 bytes buffered, 8 more is 17.
func TestWindowViolationBeforeRead(t *testing.T) {
	opts := []Option{WithChunkSize(9), WithWindow(16)}
	p := newInternalPair(t, opts, opts)
	p.publishData(0, make([]byte, 9))
	p.publishData(1, make([]byte, 8))
	expectProtocolError(t, p.server, "receive window")
}

// TestControlViolations covers malformed control frames.
func TestControlViolations(t *testing.T) {
	cases := []struct {
		name  string
		frame []byte
		want  string
	}{
		{"empty frame", nil, "empty control frame"},
		{"unknown type", []byte{0x7f}, "unknown control frame"},
		{"zero credit", encodeCredit(0), "credit 0 out of range"},
		{"credit too large", encodeCredit(uint64(maxWindowSize) + 1), "out of range"},
		{"credit truncated", []byte{ctrlCredit, 0, 0}, "credit frame has"},
		{"ping with payload", []byte{ctrlPing, 0x01}, "ping frame has"},
		{"pong with payload", []byte{ctrlPong, 0x01}, "pong frame has"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p := newInternalPair(t, nil, nil)
			p.publishCtrl(tc.frame)
			expectProtocolError(t, p.server, tc.want)
		})
	}
}

// TestCreditOverflow checks that credit beyond the protocol maximum is
// rejected instead of overflowing the counter.
func TestCreditOverflow(t *testing.T) {
	p := newInternalPair(t, nil, nil)
	p.publishCtrl(encodeCredit(maxWindowSize))
	p.publishCtrl(encodeCredit(maxWindowSize))
	expectProtocolError(t, p.server, "credit overflow")
}

// TestPingGetsPong checks the heartbeat exchange in both directions.
func TestPingGetsPong(t *testing.T) {
	p := newInternalPair(t, nil, nil)

	// The server answers a client ping on its control subject.
	pong := make(chan *nats.Msg, 1)
	sub, err := p.clientNC.Subscribe(p.server.subj.ctrlS2C, func(msg *nats.Msg) { pong <- msg })
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := p.clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	p.publishCtrl(pingFrame)
	select {
	case msg := <-pong:
		if !bytes.Equal(msg.Data, pongFrame) {
			t.Fatalf("reply = %x, want pong %x", msg.Data, pongFrame)
		}
	case <-time.After(internalTimeout):
		t.Fatal("no pong received for ping")
	}

	// The client answers a server ping on the client's control subject.
	reply := make(chan *nats.Msg, 1)
	csub, err := p.serverNC.Subscribe(p.client.subj.ctrlC2S, func(msg *nats.Msg) { reply <- msg })
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = csub.Unsubscribe() }()
	if err := p.serverNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if err := p.serverNC.Publish(p.client.subj.ctrlS2C, pingFrame); err != nil {
		t.Fatalf("publish ping: %v", err)
	}
	if err := p.serverNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	select {
	case msg := <-reply:
		if !bytes.Equal(msg.Data, pongFrame) {
			t.Fatalf("reply = %x, want pong %x", msg.Data, pongFrame)
		}
	case <-time.After(internalTimeout):
		t.Fatal("no pong received for server ping")
	}
}

// fakeDialer sets up a fake server that answers OPEN on "drpc.svc" with the
// reply function. It returns the client NATS connection and a channel that
// receives every control frame the client publishes to a session c2s control
// subject.
func fakeDialer(t *testing.T, reply func(msg *nats.Msg)) (*nats.Conn, chan []byte) {
	t.Helper()
	serverNC, srv := natstest.RunServer(t)
	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(clientNC.Close)

	// Capture control frames the client publishes to any session's c2s
	// control subject so tests can check the initial credit.
	credits := make(chan []byte, 8)
	if _, err := clientNC.Subscribe("drpc.svc.ctrl.c2s.>", func(msg *nats.Msg) {
		credits <- append([]byte(nil), msg.Data...)
	}); err != nil {
		t.Fatalf("subscribe credits: %v", err)
	}
	if err := clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	if _, err := serverNC.Subscribe("drpc.svc", func(msg *nats.Msg) {
		if reply != nil {
			reply(msg)
		}
	}); err != nil {
		t.Fatalf("subscribe open: %v", err)
	}
	if err := serverNC.Flush(); err != nil {
		t.Fatalf("flush open: %v", err)
	}
	return clientNC, credits
}

// TestClientOpenFrame checks the OPEN request Dial publishes and the credit
// it grants once accepted.
func TestClientOpenFrame(t *testing.T) {
	var open openFrame
	var replySubject string
	clientNC, credits := fakeDialer(t, func(msg *nats.Msg) {
		f, err := parseOpen(msg.Data)
		if err != nil {
			t.Errorf("server parseOpen: %v", err)
			return
		}
		open = f
		replySubject = msg.Reply
		_ = msg.Respond(encodeAccept(2048))
	})

	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	raw, err := Dial(ctx, clientNC, "svc", WithChunkSize(4096), WithWindow(8192))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = raw.Close() }()

	s, ok := raw.(*session)
	if !ok {
		t.Fatalf("Dial returned %T, want *session", raw)
	}
	sid := hex.EncodeToString(open.sid[:])
	want := deriveSubjects("drpc", "svc", sid)
	if replySubject != want.s2c {
		t.Fatalf("OPEN reply subject = %q, want %q", replySubject, want.s2c)
	}
	if open.chunk != 4096 || open.window != 8192 {
		t.Fatalf("OPEN chunk/window = %d/%d, want 4096/8192", open.chunk, open.window)
	}
	// The server accepted 2048, smaller than the client's proposal.
	if s.chunk != 2048 {
		t.Fatalf("negotiated chunk = %d, want 2048", s.chunk)
	}
	if s.subj != want {
		t.Fatalf("client subjects = %+v, want %+v", s.subj, want)
	}

	select {
	case frame := <-credits:
		amount, err := parseCredit(frame)
		if err != nil {
			t.Fatalf("initial credit frame: %v", err)
		}
		if amount != 8192 {
			t.Fatalf("initial credit = %d, want 8192", amount)
		}
	case <-time.After(internalTimeout):
		t.Fatal("client did not grant initial credit after ACCEPT")
	}
}

// TestClientAcceptClampsToOwnChunk checks that a server accepting a larger
// chunk than the client proposed cannot make the client exceed its own limit.
func TestClientAcceptClampsToOwnChunk(t *testing.T) {
	clientNC, _ := fakeDialer(t, func(msg *nats.Msg) {
		_ = msg.Respond(encodeAccept(maxChunkSize))
	})
	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	raw, err := Dial(ctx, clientNC, "svc", WithChunkSize(1000))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = raw.Close() }()
	s, ok := raw.(*session)
	if !ok {
		t.Fatalf("Dial returned %T, want *session", raw)
	}
	if got := s.chunk; got != 1000 {
		t.Fatalf("negotiated chunk = %d, want the client's 1000", got)
	}
}

// TestClientHandshakeReplies covers every reply Dial can receive.
func TestClientHandshakeReplies(t *testing.T) {
	cases := []struct {
		name    string
		reply   []byte
		wantErr error
		wantSub string
	}{
		{"refuse busy", encodeRefuse(refuseBusy, "too many sessions"), ErrRefused, "busy"},
		{"refuse closed", encodeRefuse(refuseClosed, "listener is closed"), ErrRefused, "closed"},
		{"refuse unknown code", encodeRefuse(refuseCode(99), "odd"), ErrRefused, "unknown(99)"},
		{"empty reply", []byte{}, ErrProtocol, "empty handshake reply"},
		{"unknown reply type", []byte{0x7f}, ErrProtocol, "unexpected handshake reply"},
		{"truncated accept", []byte{msgAccept, protocolVersion}, ErrProtocol, "accept frame has"},
		{"accept bad version", []byte{msgAccept, 99, 0, 0, 1, 0}, ErrProtocol, "version"},
		{"accept zero chunk", encodeAccept(0), ErrProtocol, "chunk size 0"},
		{"accept huge chunk", []byte{msgAccept, protocolVersion, 0xff, 0xff, 0xff, 0xff}, ErrProtocol, "out of range"},
		{"truncated refuse", []byte{msgRefuse, protocolVersion}, ErrProtocol, "refuse frame has"},
		{"oversized refuse", append(encodeRefuse(refuseInternal, strings.Repeat("x", 256)), 'x'), ErrProtocol, "refuse frame has 260 bytes"},
		{"refuse bad version", []byte{msgRefuse, 99, byte(refuseBusy)}, ErrProtocol, "version"},
		{"data frame as reply", newDataFrame(0, []byte("x")), ErrProtocol, "unexpected handshake reply"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientNC, _ := fakeDialer(t, func(msg *nats.Msg) {
				_ = msg.Respond(tc.reply)
			})
			ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
			defer cancel()
			_, err := Dial(ctx, clientNC, "svc", WithHandshakeTimeout(time.Second))
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Dial error = %v, want %v", err, tc.wantErr)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("Dial error = %q, want it to contain %q", err, tc.wantSub)
			}
		})
	}
}

// TestRefuseReasonTruncated checks that an overlong refusal reason is cut to
// the wire limit instead of producing an oversized frame.
func TestRefuseReasonTruncated(t *testing.T) {
	clientNC, _ := fakeDialer(t, func(msg *nats.Msg) {
		_ = msg.Respond(encodeRefuse(refuseInternal, strings.Repeat("x", 1024)))
	})
	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	_, err := Dial(ctx, clientNC, "svc", WithHandshakeTimeout(time.Second))
	if !errors.Is(err, ErrRefused) {
		t.Fatalf("Dial error = %v, want ErrRefused", err)
	}
	// 3 header bytes plus the reason limit of 256.
	if limit := 3 + 256; len(err.Error()) > limit+64 {
		t.Fatalf("refusal error is %d bytes long, want the reason truncated", len(err.Error()))
	}
}

// TestBadOpensOnListener covers malformed OPEN frames reaching a real listener.
func TestBadOpensOnListener(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	reportedCh := make(chan error, 32)
	lis, err := Listen(serverNC, "svc", WithErrorHandler(func(err error) {
		reportedCh <- err
	}))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = lis.Close() }()

	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer clientNC.Close()

	var sid [sidSize]byte
	sidToken := hex.EncodeToString(sid[:])
	good := deriveSubjects("drpc", "svc", sidToken)

	validOpen := openFrame{sid: sid, chunk: 1024, window: 4096}
	encoded := encodeOpen(validOpen)
	badVersion := append([]byte(nil), encoded...)
	badVersion[4] = 99
	badMagic := append([]byte(nil), encoded...)
	badMagic[0] = 'X'

	forgedSubject := "drpc.svc.s2c.forged"
	forged := make(chan *nats.Msg, 4)
	if _, err := clientNC.Subscribe(forgedSubject, func(msg *nats.Msg) { forged <- msg }); err != nil {
		t.Fatalf("subscribe forged: %v", err)
	}
	if err := clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	cases := []struct {
		name  string
		reply string
		data  []byte
	}{
		{"bad magic", good.s2c, badMagic},
		{"bad version", good.s2c, badVersion},
		{"short frame", good.s2c, encoded[:len(encoded)-1]},
		{"zero chunk", good.s2c, encodeOpen(openFrame{sid: sid, chunk: 0, window: 4096})},
		{"zero window", good.s2c, encodeOpen(openFrame{sid: sid, chunk: 1024, window: 0})},
		{"reply mismatch", forgedSubject, encoded},
		{"reply is another session", deriveSubjects("drpc", "svc", strings.Repeat("1", sidTokenLength)).s2c, encoded},
	}
	for _, tc := range cases {
		if err := clientNC.PublishRequest("drpc.svc", tc.reply, tc.data); err != nil {
			t.Fatalf("%s: publish: %v", tc.name, err)
		}
		if err := clientNC.Flush(); err != nil {
			t.Fatalf("%s: flush: %v", tc.name, err)
		}
		select {
		case err := <-reportedCh:
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("%s: reported error = %v, want ErrProtocol", tc.name, err)
			}
		case <-time.After(internalTimeout):
			t.Fatalf("%s: bad open was not reported", tc.name)
		}
	}
	// The forged reply subject must never receive a refusal or anything else.
	select {
	case msg := <-forged:
		t.Fatalf("listener published %d bytes on a forged reply subject", len(msg.Data))
	case <-time.After(100 * time.Millisecond):
	}

	// No session was created for any of the bad opens, so the listener still
	// accepts a real session.
	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	raw, err := Dial(ctx, clientNC, "svc")
	if err != nil {
		t.Fatalf("Dial after bad opens: %v", err)
	}
	defer func() { _ = raw.Close() }()
}

// TestBacklogRefusalReason checks the backlog refusal reason text.
func TestBacklogRefusalReason(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	lis, err := Listen(serverNC, "svc", WithMaxSessions(10), WithAcceptBacklog(1))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = lis.Close() }()
	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer clientNC.Close()

	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	first, err := Dial(ctx, clientNC, "svc")
	if err != nil {
		t.Fatalf("first Dial: %v", err)
	}
	defer func() { _ = first.Close() }()
	_, err = Dial(ctx, clientNC, "svc")
	if !errors.Is(err, ErrRefused) || !strings.Contains(err.Error(), "backlog") {
		t.Fatalf("second Dial = %v, want ErrRefused (backlog full)", err)
	}
}

// TestListenerReportsNoReplyOpen checks that an OPEN without a reply subject
// is reported and ignored.
func TestListenerReportsNoReplyOpen(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	reported := make(chan error, 1)
	lis, err := Listen(serverNC, "svc", WithErrorHandler(func(err error) { reported <- err }))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	defer func() { _ = lis.Close() }()
	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer clientNC.Close()
	var sid [sidSize]byte
	if err := clientNC.Publish("drpc.svc", encodeOpen(openFrame{sid: sid, chunk: 1024, window: 4096})); err != nil {
		t.Fatalf("publish: %v", err)
	}
	select {
	case err := <-reported:
		if !errors.Is(err, ErrProtocol) {
			t.Fatalf("reported error = %v, want ErrProtocol", err)
		}
	case <-time.After(internalTimeout):
		t.Fatal("open without reply was not reported")
	}
}

// TestSessionAddresses checks the net.Addr implementation.
func TestSessionAddresses(t *testing.T) {
	p := newInternalPair(t, nil, nil)
	for _, conn := range []net.Conn{p.client, p.server} {
		if conn.LocalAddr().Network() != "nats" || conn.RemoteAddr().Network() != "nats" {
			t.Fatalf("Network() = %q/%q, want nats", conn.LocalAddr().Network(), conn.RemoteAddr().Network())
		}
		if conn.LocalAddr().String() != "nats:svc" {
			t.Fatalf("String() = %q, want nats:svc", conn.LocalAddr().String())
		}
	}
}
