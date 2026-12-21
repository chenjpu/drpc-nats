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

package drpcnats_test

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcpool"
	"storj.io/drpc/drpcserver"
)

// fault_test.go drives the public API through scripted or abruptly failing
// peers and checks that each fault ends with the expected error and releases
// sessions, subscriptions, buffers, NATS resources, and listener slots.
// Protocol-level frame injections that do not need a scripted peer live in
// fault_internal_test.go.

// rawOpenFrame builds a protocol v1 OPEN frame and the derived s2c reply
// subject for a session identifier whose first byte is sidByte, so black-box
// tests can stand in for a peer without reaching into unexported helpers.
func rawOpenFrame(sidByte byte, chunk, window uint32) (frame []byte, s2c string) {
	var sid [16]byte
	sid[0] = sidByte
	frame = make([]byte, 0, 4+1+len(sid)+4+4)
	frame = append(frame, "DRPN"...)
	frame = append(frame, 1)
	frame = append(frame, sid[:]...)
	frame = binary.BigEndian.AppendUint32(frame, chunk)
	frame = binary.BigEndian.AppendUint32(frame, window)
	return frame, "drpc." + defaultService + ".s2c." + hex.EncodeToString(sid[:])
}

// TestAbandonedHandshakeSessionReapedByServerIdleTimeout sends a well-formed
// OPEN from a peer that then disappears, without anyone calling Accept. The
// listener must reap the session through its idle timeout, report
// ErrIdleTimeout, release the session subscriptions, drop the session from the
// accept queue, and free its WithMaxSessions slot for a fresh session.
func TestAbandonedHandshakeSessionReapedByServerIdleTimeout(t *testing.T) {
	e := newEnv(t, nil)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{
			drpcnats.WithMaxSessions(1),
			drpcnats.WithErrorHandler(serverErrs.handler()),
		}, liveness...)...)

	rogue := e.client()
	frame, s2c := rawOpenFrame(1, 64<<10, 4<<20)
	if err := rogue.PublishRequest("drpc."+defaultService, s2c, frame); err != nil {
		t.Fatalf("publish rogue OPEN: %v", err)
	}
	if err := rogue.Flush(); err != nil {
		t.Fatalf("flush rogue OPEN: %v", err)
	}

	eventually(t, "abandoned handshake session reaped by idle timeout", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})
	eventually(t, "server subscriptions released", func() bool {
		return e.serverNC.NumSubscriptions() == 1
	})

	// The reaped session was removed from the accept queue: Accept must stay
	// blocked instead of returning a dead session.
	type acceptResult struct {
		conn net.Conn
		err  error
	}
	acceptCh := make(chan acceptResult, 1)
	go func() {
		conn, err := lis.Accept()
		acceptCh <- acceptResult{conn, err}
	}()
	select {
	case res := <-acceptCh:
		if res.conn != nil {
			_ = res.conn.Close()
		}
		t.Fatalf("Accept returned a reaped session (err=%v)", res.err)
	case <-time.After(100 * time.Millisecond):
	}

	// The only session slot is free again and a fresh session works.
	nc := e.client()
	fresh, err := e.dial(nc, defaultService, liveness...)
	if err != nil {
		t.Fatalf("Dial after reap: %v", err)
	}
	t.Cleanup(func() { _ = fresh.Close() })
	var server net.Conn
	select {
	case res := <-acceptCh:
		if res.err != nil {
			t.Fatalf("Accept after fresh Dial: %v", res.err)
		}
		server = res.conn
		t.Cleanup(func() { _ = server.Close() })
	case <-time.After(testTimeout):
		t.Fatal("Accept did not return the fresh session")
	}
	roundTrip(t, fresh, server, []byte("after abandoned handshake"))
}

// TestDialHandshakeFailureReleasesClientSubscriptions checks that Dial cleans
// up its reply subscriptions when the handshake times out or the caller's
// context expires, and that a late ACCEPT on the abandoned subject is ignored.
func TestDialHandshakeFailureReleasesClientSubscriptions(t *testing.T) {
	e := newEnv(t, nil)
	rogue := e.client()
	opens := make(chan *nats.Msg, 4)
	sub, err := rogue.Subscribe("drpc."+defaultService, func(msg *nats.Msg) {
		opens <- msg
	})
	if err != nil {
		t.Fatalf("subscribe open subject: %v", err)
	}
	t.Cleanup(func() { _ = sub.Unsubscribe() })
	if err := rogue.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	cases := []struct {
		name string
		dial func(nc *nats.Conn) error
		want error
	}{
		{
			name: "handshake timeout",
			dial: func(nc *nats.Conn) error {
				_, err := drpcnats.Dial(context.Background(), nc, defaultService,
					drpcnats.WithHandshakeTimeout(80*time.Millisecond))
				return err
			},
			want: context.DeadlineExceeded,
		},
		{
			name: "context deadline",
			dial: func(nc *nats.Conn) error {
				ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
				defer cancel()
				_, err := drpcnats.Dial(ctx, nc, defaultService,
					drpcnats.WithHandshakeTimeout(time.Minute))
				return err
			},
			want: context.DeadlineExceeded,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clientNC := e.client()
			start := time.Now()
			if err := tc.dial(clientNC); !errors.Is(err, tc.want) {
				t.Fatalf("Dial error = %v, want %v", err, tc.want)
			}
			if elapsed := time.Since(start); elapsed > 2*time.Second {
				t.Fatalf("Dial took %v, want about the handshake timeout", elapsed)
			}
			var open *nats.Msg
			select {
			case open = <-opens:
			case <-time.After(testTimeout):
				t.Fatal("rogue server never received OPEN")
			}
			eventually(t, "client reply subscriptions released", func() bool {
				return clientNC.NumSubscriptions() == 0
			})

			// A late ACCEPT on the abandoned reply subject has no subscriber
			// left to receive it and must not resurrect anything.
			accept := []byte{0x03, 1, 0, 0, 4, 0} // ACCEPT version 1, chunk 1024
			if err := rogue.Publish(open.Reply, accept); err != nil {
				t.Fatalf("publish late ACCEPT: %v", err)
			}
			if err := rogue.Flush(); err != nil {
				t.Fatalf("flush late ACCEPT: %v", err)
			}
			time.Sleep(50 * time.Millisecond)
			if got := clientNC.NumSubscriptions(); got != 0 {
				t.Fatalf("client subscriptions after late ACCEPT = %d, want 0", got)
			}
		})
	}
}

// TestDRPCServerNATSConnectionLossMidRPC closes the server's NATS connection
// while a drpc handler is blocked in an in-flight unary call. The handler must
// be canceled, the caller must fail promptly through its idle timeout instead
// of hanging on an unanswered call, the listener must close, and the client
// session must release its reply subscriptions on the surviving NATS
// connection.
func TestDRPCServerNATSConnectionLossMidRPC(t *testing.T) {
	e := newEnv(t, nil)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs, clientErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(serverErrs.handler())}, liveness...)...)

	mux := drpcmux.New()
	impl := newEchoServer()
	if err := testpb.DRPCRegisterEcho(mux, impl); err != nil {
		t.Fatalf("register echo: %v", err)
	}
	serveCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveCh := make(chan error, 1)
	go func() { serveCh <- drpcserver.New(mux).Serve(serveCtx, lis) }()

	clientNC := e.client()
	raw, err := drpcnats.Dial(context.Background(), clientNC, defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(clientErrs.handler())}, liveness...)...)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	conn := drpcconn.New(raw)
	t.Cleanup(func() { _ = conn.Close() })
	client := testpb.NewDRPCEchoClient(conn)

	callDone := make(chan error, 1)
	go func() {
		_, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("wait")})
		callDone <- err
	}()
	select {
	case <-impl.waitEntered:
	case <-time.After(testTimeout):
		t.Fatal("server handler never started")
	}

	// The server process loses its NATS connection while the RPC is in flight.
	start := time.Now()
	e.serverNC.Close()

	select {
	case err := <-callDone:
		if err == nil {
			t.Fatal("in-flight Unary succeeded after the server lost its NATS connection")
		}
		if elapsed := time.Since(start); elapsed > 2*time.Second {
			t.Fatalf("in-flight Unary returned after %v, want about the 120ms idle timeout", elapsed)
		}
	case <-time.After(testTimeout):
		t.Fatal("in-flight Unary did not return after the server lost its NATS connection")
	}
	select {
	case <-impl.waitCanceled:
	case <-time.After(testTimeout):
		t.Fatal("server handler was not canceled when the session failed")
	}
	if _, err := lis.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after server NATS loss = %v, want net.ErrClosed", err)
	}
	eventually(t, "server ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "client ErrIdleTimeout reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})
	eventually(t, "client reply subscriptions released", func() bool {
		return clientNC.NumSubscriptions() == 0
	})
	select {
	case err := <-serveCh:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("drpcserver.Serve returned %v, want wrapped net.ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("drpcserver.Serve did not return after the listener closed")
	}
}

// TestDRPCPoolRedialsAfterCanceledCall cancels an in-flight unary call through
// a drpcpool connection. drpc tears down the whole client session on cancel,
// so the pool must discard the closed connection and dial a fresh one for the
// next call; closing the pool afterwards must release both sides'
// subscriptions.
func TestDRPCPoolRedialsAfterCanceledCall(t *testing.T) {
	ee := startEcho(t)
	nc := ee.client()
	pool := drpcpool.New[string, *drpcconn.Conn](drpcpool.Options{Capacity: 1})
	t.Cleanup(func() { _ = pool.Close() })

	var dials atomic.Int64
	dial := func(ctx context.Context, _ string) (*drpcconn.Conn, error) {
		raw, err := drpcnats.Dial(ctx, nc, defaultService)
		if err != nil {
			return nil, err
		}
		dials.Add(1)
		return drpcconn.New(raw), nil
	}

	conn := pool.Get(context.Background(), defaultService, dial)
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := testpb.NewDRPCEchoClient(conn).Unary(ctx, &testpb.Message{Data: []byte("wait")}); err == nil {
		t.Fatal("Unary succeeded, want cancellation")
	}
	select {
	case <-ee.impl.waitCanceled:
	case <-time.After(testTimeout):
		t.Fatal("server handler was not canceled after the client canceled")
	}

	fresh := pool.Get(context.Background(), defaultService, dial)
	out, err := testpb.NewDRPCEchoClient(fresh).Unary(context.Background(), &testpb.Message{Data: []byte("ok")})
	if err != nil {
		t.Fatalf("Unary after pool rebuild: %v", err)
	}
	if string(out.Data) != "ok" {
		t.Fatalf("Unary after pool rebuild = %q, want ok", out.Data)
	}
	if got := dials.Load(); got != 2 {
		t.Fatalf("pool dialed %d times, want 2 (canceled session must not be reused)", got)
	}

	if err := pool.Close(); err != nil {
		t.Fatalf("pool.Close: %v", err)
	}
	eventually(t, "server subscriptions released after pool close", func() bool {
		return ee.serverNC.NumSubscriptions() == 1
	})
	eventually(t, "client subscriptions released after pool close", func() bool {
		return nc.NumSubscriptions() == 0
	})
}

// TestLeafLinkLossReapsSessionsAndClosesListener cuts the leaf node link while
// a session crosses from a hub client to a leaf listener. The leaf-side NATS
// connection closes, so the listener shuts down and its session fails with
// ErrClosed; the hub-side peer receives no FIN and must reap the session
// through its idle timeout, release its subscriptions, and see no responders
// once the leaf's open interest is withdrawn.
func TestLeafLinkLossReapsSessionsAndClosesListener(t *testing.T) {
	le := startLeafEnv(t)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs, clientErrs errorSink
	lis, err := drpcnats.Listen(le.leafNC, defaultService,
		append([]drpcnats.Option{
			drpcnats.WithMaxSessions(1),
			drpcnats.WithErrorHandler(serverErrs.handler()),
		}, liveness...)...)
	if err != nil {
		t.Fatalf("Listen on leaf: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	client := retryDial(t, le.hubNC, defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(clientErrs.handler())}, liveness...)...)
	server := acceptTracked(t, lis)
	roundTrip(t, client, server, []byte("across leaf before loss"))

	// Stop the leaf server: the leaf's NATS connection closes, the listener
	// shuts down, and the hub-side client is left without a FIN.
	le.leaf.Shutdown()
	le.leaf.WaitForShutdown()

	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("leaf-side server Read after leaf loss = %v, want ErrClosed", err)
	}
	_ = client.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrIdleTimeout) {
		t.Fatalf("hub-side client Read after leaf loss = %v, want ErrIdleTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("hub-side client took %v to reap the session, want about the 120ms idle timeout", elapsed)
	}

	if _, err := lis.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after leaf loss = %v, want net.ErrClosed", err)
	}
	if err := lis.StopAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("StopAccepting after leaf loss = %v, want ErrClosed", err)
	}
	if err := lis.ResumeAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("ResumeAccepting after leaf loss = %v, want ErrClosed", err)
	}
	eventually(t, "leaf-side ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "hub-side ErrIdleTimeout reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})
	eventually(t, "hub client subscriptions released", func() bool {
		return le.hubNC.NumSubscriptions() == 0
	})
	eventually(t, "no responders after the leaf listener is gone", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		conn, err := drpcnats.Dial(ctx, le.hubNC, defaultService,
			drpcnats.WithHandshakeTimeout(200*time.Millisecond))
		if err == nil {
			_ = conn.Close()
			return false
		}
		return errors.Is(err, nats.ErrNoResponders)
	})
}
