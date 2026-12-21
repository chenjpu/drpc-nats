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
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// fault_test.go and fault_internal_test.go inject faults through the exact
// peer, subscription, or NATS connection state that causes them, then check
// that the surviving side reports the expected terminal error and releases its
// sessions, subscriptions, buffers, and listener slots. They do not rely on
// flooding a live session and hoping something is dropped.

// acceptInternal accepts from lis with a bounded wait and closes the accepted
// connection at test cleanup.
func acceptInternal(t *testing.T, lis net.Listener) net.Conn {
	t.Helper()
	type result struct {
		conn net.Conn
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		conn, err := lis.Accept()
		ch <- result{conn, err}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			t.Fatalf("Accept: %v", res.err)
		}
		t.Cleanup(func() { _ = res.conn.Close() })
		return res.conn
	case <-time.After(internalTimeout):
		t.Fatal("Accept timed out")
		return nil
	}
}

// waitReported waits until the error handler reports an error matching target.
func waitReported(t *testing.T, reported <-chan error, target error) {
	t.Helper()
	timer := time.NewTimer(internalTimeout)
	defer timer.Stop()
	for {
		select {
		case err := <-reported:
			if errors.Is(err, target) {
				return
			}
		case <-timer.C:
			t.Fatalf("error handler did not report %v", target)
		}
	}
}

// internalRoundTrip writes payload from one end and reads it on the other with
// bounded deadlines.
func internalRoundTrip(t *testing.T, from, to net.Conn, payload []byte) {
	t.Helper()
	if err := from.SetWriteDeadline(time.Now().Add(internalTimeout)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if err := to.SetReadDeadline(time.Now().Add(internalTimeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := from.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(to, got); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("read %q, want %q", got, payload)
	}
}

// listenerSlotFree reports whether l has no active sessions, queued sessions,
// or sessions waiting for Accept.
func listenerSlotFree(l *listener) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.active == 0 && len(l.sessions) == 0 && len(l.acceptQ) == 0
}

// TestSlowConsumerSessionSubscription injects a slow consumer on a session's
// data and control subscriptions by holding the session lock so the first
// callback stalls and the second message overflows the pending limit. The
// session must fail with ErrSlowConsumer, report it once, release its
// subscriptions, buffers, and listener slot, and leave the listener serving.
func TestSlowConsumerSessionSubscription(t *testing.T) {
	cases := []struct {
		name   string
		sub    func(*session) *nats.Subscription
		inject func(p *internalPair)
	}{
		{
			name: "data",
			sub:  func(s *session) *nats.Subscription { return s.dataSub },
			inject: func(p *internalPair) {
				p.publishData(0, []byte("a"))
				p.publishData(1, []byte("b"))
			},
		},
		{
			name: "control",
			sub:  func(s *session) *nats.Subscription { return s.ctrlSub },
			inject: func(p *internalPair) {
				p.publishCtrl(pongFrame)
				p.publishCtrl(pongFrame)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reported := make(chan error, 4)
			p := newInternalPair(t, []Option{
				WithMaxSessions(1),
				WithErrorHandler(func(err error) { reported <- err }),
			}, nil)
			l, ok := p.lis.(*listener)
			if !ok {
				t.Fatalf("Listen returned %T, want *listener", p.lis)
			}

			// Hold the session lock so the subscription callback stalls after
			// the first message; the second message then exceeds the pending
			// limit and nats.go reports a slow consumer.
			p.server.mu.Lock()
			sub := tc.sub(p.server)
			if sub == nil {
				p.server.mu.Unlock()
				t.Fatal("server session has no subscription")
			}
			if err := sub.SetPendingLimits(1, 1<<20); err != nil {
				p.server.mu.Unlock()
				t.Fatalf("SetPendingLimits: %v", err)
			}
			tc.inject(p)
			deadline := time.Now().Add(internalTimeout)
			for {
				dropped, err := sub.Dropped()
				if err == nil && dropped > 0 {
					break
				}
				if !time.Now().Before(deadline) {
					p.server.mu.Unlock()
					t.Fatal("slow consumer was not reported by nats.go")
				}
				time.Sleep(time.Millisecond)
			}
			p.server.mu.Unlock()

			if err := waitSessionFailure(t, p.server); !errors.Is(err, ErrSlowConsumer) {
				t.Fatalf("server failure = %v, want ErrSlowConsumer", err)
			}
			buf := make([]byte, 1)
			if n, err := readWithin(p.server, buf, internalTimeout); n != 0 || !errors.Is(err, ErrSlowConsumer) {
				t.Fatalf("server Read after slow consumer = (%d, %v), want (0, ErrSlowConsumer)", n, err)
			}
			waitReported(t, reported, ErrSlowConsumer)
			select {
			case err := <-reported:
				t.Fatalf("unexpected extra error reported: %v", err)
			case <-time.After(50 * time.Millisecond):
			}

			p.server.mu.Lock()
			terminated := p.server.terminated
			dataSub, ctrlSub := p.server.dataSub, p.server.ctrlSub
			rq, rqBytes, wbuf, wspare := p.server.rq, p.server.rqBytes, p.server.wbuf, p.server.wspare
			idleTimer, hbTimer, flushTimer := p.server.idleTimer, p.server.hbTimer, p.server.flushTimer
			p.server.mu.Unlock()
			if !terminated || dataSub != nil || ctrlSub != nil || rq != nil || rqBytes != 0 ||
				wbuf != nil || wspare != nil || idleTimer != nil || hbTimer != nil || flushTimer != nil {
				t.Fatalf("slow consumer did not release session state: terminated=%v dataSub=%v ctrlSub=%v rq=%d rqBytes=%d wbuf=%d wspare=%d timers=%v/%v/%v",
					terminated, dataSub != nil, ctrlSub != nil, len(rq), rqBytes, len(wbuf), len(wspare),
					idleTimer != nil, hbTimer != nil, flushTimer != nil)
			}
			waitFor(t, "server subscriptions back to the open subject only", func() bool {
				return p.serverNC.NumSubscriptions() == 1
			})
			waitFor(t, "listener slot released after slow consumer", func() bool {
				return listenerSlotFree(l)
			})

			// The failed session freed the only slot and the listener still
			// accepts a healthy session.
			ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
			defer cancel()
			rawClient, err := Dial(ctx, p.clientNC, "svc")
			if err != nil {
				t.Fatalf("Dial after slow consumer: %v", err)
			}
			t.Cleanup(func() { _ = rawClient.Close() })
			accepted := acceptInternal(t, p.lis)
			internalRoundTrip(t, rawClient, accepted, []byte("after slow consumer"))
		})
	}
}

// TestSlowConsumerOpenSubscriptionShutsDownListener injects a slow consumer on
// the listener's open subscription. The listener must close itself, close the
// existing session gracefully so the peer sees a FIN, release the open and
// session subscriptions, and report ErrClosed through the drain controls.
func TestSlowConsumerOpenSubscriptionShutsDownListener(t *testing.T) {
	p := newInternalPair(t, nil, nil)
	l, ok := p.lis.(*listener)
	if !ok {
		t.Fatalf("Listen returned %T, want *listener", p.lis)
	}

	l.mu.Lock()
	o := l.open
	if o == nil {
		l.mu.Unlock()
		t.Fatal("listener has no open subscription")
	}
	if err := o.sub.SetPendingLimits(1, 1<<20); err != nil {
		l.mu.Unlock()
		t.Fatalf("SetPendingLimits: %v", err)
	}
	// Hold l.mu so the first onOpen callback stalls and the second OPEN
	// overflows the pending limit. Both OPENs carry a valid session id and
	// reply subject so decodeOpenRequest would accept them.
	for i := byte(1); i <= 2; i++ {
		var sid [sidSize]byte
		sid[0] = i
		subj := deriveSubjects("drpc", "svc", hex.EncodeToString(sid[:]))
		if err := p.clientNC.PublishRequest("drpc.svc", subj.s2c, encodeOpen(openFrame{sid: sid, chunk: 1024, window: 4096})); err != nil {
			l.mu.Unlock()
			t.Fatalf("publish rogue OPEN: %v", err)
		}
	}
	if err := p.clientNC.Flush(); err != nil {
		l.mu.Unlock()
		t.Fatalf("flush rogue OPENs: %v", err)
	}
	deadline := time.Now().Add(internalTimeout)
	for {
		dropped, err := o.sub.Dropped()
		if err == nil && dropped > 0 {
			break
		}
		if !time.Now().Before(deadline) {
			l.mu.Unlock()
			t.Fatal("slow consumer on the open subscription was not reported by nats.go")
		}
		time.Sleep(time.Millisecond)
	}
	l.mu.Unlock()

	waitFor(t, "listener closed after open subscription slow consumer", l.isClosed)
	if _, err := l.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after open slow consumer = %v, want net.ErrClosed", err)
	}
	if err := l.StopAccepting(); !errors.Is(err, ErrClosed) {
		t.Fatalf("StopAccepting after open slow consumer = %v, want ErrClosed", err)
	}
	if err := l.ResumeAccepting(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ResumeAccepting after open slow consumer = %v, want ErrClosed", err)
	}

	// The existing session was closed gracefully, so the client observes a FIN
	// instead of waiting for an idle timeout.
	buf := make([]byte, 1)
	if n, err := readWithin(p.client, buf, internalTimeout); n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("client Read after listener shutdown = (%d, %v), want (0, io.EOF)", n, err)
	}
	if n, err := readWithin(p.server, buf, internalTimeout); n != 0 || !errors.Is(err, ErrClosed) {
		t.Fatalf("server Read after listener shutdown = (%d, %v), want (0, ErrClosed)", n, err)
	}
	waitFor(t, "server connection has no subscriptions after listener shutdown", func() bool {
		return p.serverNC.NumSubscriptions() == 0
	})
}

// TestProtocolViolationReleasesSessionResources injects a data-subject sequence
// gap into a server session that already has unread payload queued. The
// session must fail with ErrProtocol, report it once, drop the queued payload
// and both subscriptions, free its listener slot, and leave the listener able
// to accept a fresh session.
func TestProtocolViolationReleasesSessionResources(t *testing.T) {
	opts := []Option{WithChunkSize(16), WithWindow(64)}
	reported := make(chan error, 4)
	p := newInternalPair(t,
		append([]Option{WithMaxSessions(1), WithErrorHandler(func(err error) { reported <- err })}, opts...),
		opts,
	)
	l, ok := p.lis.(*listener)
	if !ok {
		t.Fatalf("Listen returned %T, want *listener", p.lis)
	}

	p.publishData(0, []byte("queued"))
	waitFor(t, "payload queued on the server", func() bool {
		p.server.mu.Lock()
		defer p.server.mu.Unlock()
		return p.server.rqBytes == len("queued")
	})
	p.publishData(2, []byte("gap")) // sequence 1 is missing

	if err := waitSessionFailure(t, p.server); !isProtocolError(err, "sequence mismatch") {
		t.Fatalf("server failure = %v, want ErrProtocol sequence mismatch", err)
	}
	waitReported(t, reported, ErrProtocol)
	select {
	case err := <-reported:
		t.Fatalf("unexpected extra error reported: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	p.server.mu.Lock()
	terminated := p.server.terminated
	dataSub, ctrlSub := p.server.dataSub, p.server.ctrlSub
	rq, rqBytes, wbuf, wspare := p.server.rq, p.server.rqBytes, p.server.wbuf, p.server.wspare
	p.server.mu.Unlock()
	if !terminated || dataSub != nil || ctrlSub != nil || rq != nil || rqBytes != 0 || wbuf != nil || wspare != nil {
		t.Fatalf("protocol violation did not release session state: terminated=%v dataSub=%v ctrlSub=%v rq=%d rqBytes=%d wbuf=%d wspare=%d",
			terminated, dataSub != nil, ctrlSub != nil, len(rq), rqBytes, len(wbuf), len(wspare))
	}
	waitFor(t, "server subscriptions back to the open subject only", func() bool {
		return p.serverNC.NumSubscriptions() == 1
	})
	waitFor(t, "listener slot released after protocol violation", func() bool {
		return listenerSlotFree(l)
	})

	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	rawClient, err := Dial(ctx, p.clientNC, "svc", opts...)
	if err != nil {
		t.Fatalf("Dial after protocol violation: %v", err)
	}
	t.Cleanup(func() { _ = rawClient.Close() })
	accepted := acceptInternal(t, p.lis)
	internalRoundTrip(t, rawClient, accepted, []byte("fresh"))
}

// TestClientProtocolViolationReleasesSubscriptions injects an invalid control
// frame into a client session. The client must fail with ErrProtocol, report
// it, release both reply subscriptions and its buffers, and leave the shared
// NATS connection usable for a fresh session.
func TestClientProtocolViolationReleasesSubscriptions(t *testing.T) {
	reported := make(chan error, 4)
	p := newInternalPair(t, nil, []Option{WithErrorHandler(func(err error) { reported <- err })})

	if err := p.serverNC.Publish(p.client.subj.ctrlS2C, []byte{0x7f}); err != nil {
		t.Fatalf("publish bad control frame: %v", err)
	}
	if err := p.serverNC.Flush(); err != nil {
		t.Fatalf("flush bad control frame: %v", err)
	}

	if err := waitSessionFailure(t, p.client); !isProtocolError(err, "unknown control frame") {
		t.Fatalf("client failure = %v, want ErrProtocol unknown control frame", err)
	}
	waitReported(t, reported, ErrProtocol)
	if n, err := readWithin(p.client, make([]byte, 1), internalTimeout); n != 0 || !isProtocolError(err, "unknown control frame") {
		t.Fatalf("client Read after protocol violation = (%d, %v), want (0, ErrProtocol)", n, err)
	}
	waitFor(t, "client subscriptions released after protocol violation", func() bool {
		return p.clientNC.NumSubscriptions() == 0
	})
	p.client.mu.Lock()
	terminated := p.client.terminated
	dataSub, ctrlSub := p.client.dataSub, p.client.ctrlSub
	rq, wbuf, wspare := p.client.rq, p.client.wbuf, p.client.wspare
	p.client.mu.Unlock()
	if !terminated || dataSub != nil || ctrlSub != nil || rq != nil || wbuf != nil || wspare != nil {
		t.Fatalf("client protocol violation did not release session state: terminated=%v dataSub=%v ctrlSub=%v rq=%d wbuf=%d wspare=%d",
			terminated, dataSub != nil, ctrlSub != nil, len(rq), len(wbuf), len(wspare))
	}

	// The shared client NATS connection is still usable for a fresh session.
	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	rawClient, err := Dial(ctx, p.clientNC, "svc")
	if err != nil {
		t.Fatalf("Dial after client protocol violation: %v", err)
	}
	t.Cleanup(func() { _ = rawClient.Close() })
	accepted := acceptInternal(t, p.lis)
	internalRoundTrip(t, rawClient, accepted, []byte("fresh"))
}
