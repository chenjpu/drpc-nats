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
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

// swallowOpen subscribes to the open subject and never replies, imitating a
// server that accepts the request but hangs. The NATS server only answers
// "no responders" when there are zero subscribers, so this is how tests make
// Dial wait for its timeout or context.
func swallowOpen(t *testing.T, nc *nats.Conn, subject string) {
	t.Helper()
	if _, err := nc.Subscribe(subject, func(*nats.Msg) {}); err != nil {
		t.Fatalf("subscribe %s: %v", subject, err)
	}
	if err := nc.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestDialNoResponders checks that Dial fails fast with nats.ErrNoResponders
// when no listener subscribes to the service.
func TestDialNoResponders(t *testing.T) {
	e := newEnv(t, nil)
	nc := e.client()
	start := time.Now()
	_, err := e.dial(nc, defaultService)
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial error = %v, want nats.ErrNoResponders", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Dial took %v, want an immediate no-responders failure", elapsed)
	}
}

// TestDialTimesOutWithoutReply checks that an unanswered OPEN fails with the
// handshake timeout.
func TestDialTimesOutWithoutReply(t *testing.T) {
	e := newEnv(t, nil)
	nc := e.client()
	swallowOpen(t, nc, "drpc."+defaultService)
	start := time.Now()
	_, err := e.dial(nc, defaultService, drpcnats.WithHandshakeTimeout(80*time.Millisecond))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("Dial took %v, want about the handshake timeout", elapsed)
	}
}

// TestDialHonoursContext checks cancellation before and during the handshake.
func TestDialHonoursContext(t *testing.T) {
	e := newEnv(t, nil)
	nc := e.client()

	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := drpcnats.Dial(canceled, nc, defaultService); !errors.Is(err, context.Canceled) {
		t.Fatalf("Dial with canceled context = %v, want context.Canceled", err)
	}

	swallowOpen(t, nc, "drpc."+defaultService)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, err := drpcnats.Dial(ctx, nc, defaultService, drpcnats.WithHandshakeTimeout(time.Minute)); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Dial with short context = %v, want context.DeadlineExceeded", err)
	}
}

// TestClosedNATSConnectionIsRejected checks that both entry points refuse a
// closed NATS connection instead of hanging.
func TestClosedNATSConnectionIsRejected(t *testing.T) {
	e := newEnv(t, nil)
	nc, err := nats.Connect(e.url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	nc.Close()

	if _, err := drpcnats.Listen(nc, defaultService); err == nil {
		t.Fatal("Listen on a closed NATS connection succeeded")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := drpcnats.Dial(ctx, nc, defaultService); err == nil {
		t.Fatal("Dial on a closed NATS connection succeeded")
	}
	if _, err := drpcnats.Listen(nil, defaultService); err == nil {
		t.Fatal("Listen with a nil NATS connection succeeded")
	}
	if _, err := drpcnats.Dial(ctx, nil, defaultService); err == nil {
		t.Fatal("Dial with a nil NATS connection succeeded")
	}
}

// TestOptionValidation checks that invalid options and names are rejected by
// both Listen and Dial before any NATS traffic happens.
func TestOptionValidation(t *testing.T) {
	e := newEnv(t, nil)
	nc := e.client()
	bad := []struct {
		name    string
		service string
		opts    []drpcnats.Option
	}{
		{"empty service", "", nil},
		{"service with dot", "a.b", nil},
		{"service with wildcard", "a*", nil},
		{"service with space", "a b", nil},
		{"empty prefix", defaultService, []drpcnats.Option{drpcnats.WithPrefix("")}},
		{"prefix with empty token", defaultService, []drpcnats.Option{drpcnats.WithPrefix("a..b")}},
		{"prefix with wildcard", defaultService, []drpcnats.Option{drpcnats.WithPrefix("a.>")}},
		{"zero chunk", defaultService, []drpcnats.Option{drpcnats.WithChunkSize(0)}},
		{"negative chunk", defaultService, []drpcnats.Option{drpcnats.WithChunkSize(-1)}},
		{"huge chunk", defaultService, []drpcnats.Option{drpcnats.WithChunkSize(64 << 20)}},
		{"zero window", defaultService, []drpcnats.Option{drpcnats.WithWindow(0)}},
		{"negative window", defaultService, []drpcnats.Option{drpcnats.WithWindow(-1)}},
		{"huge window", defaultService, []drpcnats.Option{drpcnats.WithWindow(1<<31 - 1)}},
		{"window just above max", defaultService, []drpcnats.Option{drpcnats.WithWindow(1<<30 + 1)}},
		{"zero max sessions", defaultService, []drpcnats.Option{drpcnats.WithMaxSessions(0)}},
		{"zero backlog", defaultService, []drpcnats.Option{drpcnats.WithAcceptBacklog(0)}},
		{"zero handshake timeout", defaultService, []drpcnats.Option{drpcnats.WithHandshakeTimeout(0)}},
		{"negative handshake timeout", defaultService, []drpcnats.Option{drpcnats.WithHandshakeTimeout(-time.Second)}},
		{"huge handshake timeout", defaultService, []drpcnats.Option{drpcnats.WithHandshakeTimeout(time.Duration(math.MaxInt64))}},
		{"negative heartbeat", defaultService, []drpcnats.Option{drpcnats.WithHeartbeatInterval(-time.Second)}},
		{"negative idle timeout", defaultService, []drpcnats.Option{drpcnats.WithHeartbeatInterval(time.Second), drpcnats.WithSessionIdleTimeout(-time.Second)}},
		{"huge heartbeat and idle timeout", defaultService, []drpcnats.Option{drpcnats.WithHeartbeatInterval(time.Duration(math.MaxInt64 - 1)), drpcnats.WithSessionIdleTimeout(time.Duration(math.MaxInt64))}},
		{"heartbeat without idle", defaultService, []drpcnats.Option{drpcnats.WithHeartbeatInterval(time.Second), drpcnats.WithSessionIdleTimeout(0)}},
		{"heartbeat equals idle", defaultService, []drpcnats.Option{drpcnats.WithHeartbeatInterval(time.Second), drpcnats.WithSessionIdleTimeout(time.Second)}},
		{"bad queue group", defaultService, []drpcnats.Option{drpcnats.WithQueueGroup("bad group")}},
	}
	for _, tc := range bad {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := drpcnats.Listen(nc, tc.service, tc.opts...); err == nil {
				t.Fatalf("Listen accepted invalid configuration %q", tc.name)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			defer cancel()
			if _, err := drpcnats.Dial(ctx, nc, tc.service, tc.opts...); err == nil {
				t.Fatalf("Dial accepted invalid configuration %q", tc.name)
			}
		})
	}
}

// TestMaxSessionsRefuses checks that a listener at its session limit refuses
// new opens with ErrRefused, and accepts again once a session closes.
func TestMaxSessionsRefuses(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService, drpcnats.WithMaxSessions(1))
	nc := e.client()

	first, err := e.dial(nc, defaultService)
	if err != nil {
		t.Fatalf("first Dial: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })

	if _, err := e.dial(nc, defaultService); !errors.Is(err, drpcnats.ErrRefused) {
		t.Fatalf("second Dial = %v, want ErrRefused", err)
	}
	firstServer := e.accept(lis)
	_ = first.Close()
	_ = firstServer.Close()

	eventually(t, "session slot release", func() bool {
		conn, err := e.dial(nc, defaultService)
		if err != nil {
			return false
		}
		t.Cleanup(func() { _ = conn.Close() })
		return true
	})
}

// TestAcceptBacklogRefuses checks that a full accept backlog refuses new opens
// until Accept drains a session.
func TestAcceptBacklogRefuses(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService, drpcnats.WithMaxSessions(10), drpcnats.WithAcceptBacklog(1))
	nc := e.client()

	first, err := e.dial(nc, defaultService)
	if err != nil {
		t.Fatalf("first Dial: %v", err)
	}
	t.Cleanup(func() { _ = first.Close() })

	if _, err := e.dial(nc, defaultService); !errors.Is(err, drpcnats.ErrRefused) {
		t.Fatalf("second Dial = %v, want ErrRefused", err)
	}

	e.accept(lis)

	third, err := e.dial(nc, defaultService)
	if err != nil {
		t.Fatalf("Dial after Accept: %v", err)
	}
	t.Cleanup(func() { _ = third.Close() })
}

// TestListenerClose checks that Close is idempotent, unblocks Accept with
// net.ErrClosed, closes existing sessions, and stops new dials.
func TestListenerClose(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService)
	nc := e.client()
	client, err := e.dial(nc, defaultService)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)

	acceptErr := make(chan error, 1)
	go func() {
		_, err := lis.Accept()
		acceptErr <- err
	}()
	time.Sleep(20 * time.Millisecond)

	if err := lis.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := lis.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	select {
	case err := <-acceptErr:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Accept stayed blocked after listener Close")
	}
	if _, err := lis.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
	}

	// The accepted session is closed with the listener.
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after listener Close = %v, want ErrClosed", err)
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("client Read after listener Close = %v, want io.EOF", err)
	}

	// A new dial is no longer answered.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	if _, err := drpcnats.Dial(ctx, nc, defaultService, drpcnats.WithHandshakeTimeout(150*time.Millisecond)); err == nil {
		t.Fatal("Dial succeeded after listener Close")
	}
}

// TestPeerFinWakesBlockedReadAndWriter checks the session ends when the peer
// closes even if the local side never calls Close.
func TestPeerFinWakesBlockedReadAndWriter(t *testing.T) {
	e := newEnv(t, nil)
	opts := []drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(16)}
	client, server := e.pair(defaultService, opts, opts)

	readErr := make(chan error, 1)
	go func() {
		_, err := server.Read(make([]byte, 4))
		readErr <- err
	}()
	time.Sleep(20 * time.Millisecond)

	if err := client.Close(); err != nil {
		t.Fatalf("client Close: %v", err)
	}
	select {
	case err := <-readErr:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("blocked server Read after peer Close = %v, want io.EOF", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("server Read stayed blocked after peer Close")
	}
}

// TestHeartbeatKeepsSessionAlive checks that a client with heartbeats keeps an
// otherwise idle session open past the server's idle timeout.
func TestHeartbeatKeepsSessionAlive(t *testing.T) {
	e := newEnv(t, nil)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(30 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(150 * time.Millisecond),
	}
	var serverErrs errorSink
	client, server := e.pair(defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(serverErrs.handler())}, liveness...),
		liveness)

	time.Sleep(450 * time.Millisecond) // several idle timeouts
	if errs := serverErrs.snapshot(); len(errs) != 0 {
		t.Fatalf("idle session with heartbeats reported errors: %v", errs)
	}
	if _, err := client.Write([]byte("still here")); err != nil {
		t.Fatalf("client Write after idling: %v", err)
	}
	buf := make([]byte, len("still here"))
	if _, err := io.ReadFull(server, buf); err != nil {
		t.Fatalf("server Read after idling: %v", err)
	}
}

// TestIdleTimeoutReapsSilentClient checks that a server fails a session whose
// client sends nothing, surfacing ErrIdleTimeout to Read and the error handler.
func TestIdleTimeoutReapsSilentClient(t *testing.T) {
	e := newEnv(t, nil)
	var serverErrs errorSink
	lis := e.listen(defaultService,
		drpcnats.WithHeartbeatInterval(20*time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120*time.Millisecond),
		drpcnats.WithErrorHandler(serverErrs.handler()),
	)
	nc := e.client()
	// Liveness checking disabled on the client: it never pings.
	client, err := e.dial(nc, defaultService,
		drpcnats.WithHeartbeatInterval(0), drpcnats.WithSessionIdleTimeout(0))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)

	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	_, err = server.Read(make([]byte, 1))
	if !errors.Is(err, drpcnats.ErrIdleTimeout) {
		t.Fatalf("server Read = %v, want ErrIdleTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("idle timeout took %v, want about 120ms", elapsed)
	}
	eventually(t, "idle timeout reported to error handler", func() bool {
		for _, err := range serverErrs.snapshot() {
			if errors.Is(err, drpcnats.ErrIdleTimeout) {
				return true
			}
		}
		return false
	})
}

// TestNATSConnectionCloseFailsSessions checks that closing the shared NATS
// connection fails local sessions promptly with ErrClosed and reports it.
func TestNATSConnectionCloseFailsSessions(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService,
		drpcnats.WithHeartbeatInterval(0), drpcnats.WithSessionIdleTimeout(0))

	var clientErrs errorSink
	clientNC, err := nats.Connect(e.url, nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	client, err := drpcnats.Dial(context.Background(), clientNC, defaultService,
		drpcnats.WithErrorHandler(clientErrs.handler()),
		drpcnats.WithHeartbeatInterval(0), drpcnats.WithSessionIdleTimeout(0))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	server := e.accept(lis)

	readErr := make(chan error, 1)
	go func() {
		_, err := client.Read(make([]byte, 1))
		readErr <- err
	}()
	time.Sleep(20 * time.Millisecond)
	clientNC.Close()

	select {
	case err := <-readErr:
		if !errors.Is(err, drpcnats.ErrClosed) {
			t.Fatalf("client Read after NATS close = %v, want ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("client Read stayed blocked after NATS close")
	}
	eventually(t, "NATS close reported to error handler", func() bool {
		for _, err := range clientErrs.snapshot() {
			if errors.Is(err, drpcnats.ErrClosed) {
				return true
			}
		}
		return false
	})
	// The server is on a different NATS connection and learns nothing until it
	// tries to use the session or its own idle timeout fires.
	if _, err := server.Write([]byte("x")); err != nil {
		t.Fatalf("server Write to dead peer: %v", err)
	}
}

// TestVanishedServerReapedByClientIdleTimeout checks both ends when the server
// process disappears without sending FIN: its local watcher fails the server
// session and closes the listener with ErrClosed, while the client, whose NATS
// connection is still up, reaps the silent session through the idle timeout
// instead of keeping it alive on unanswered heartbeats.
func TestVanishedServerReapedByClientIdleTimeout(t *testing.T) {
	e := newEnv(t, nil)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs, clientErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(serverErrs.handler())}, liveness...)...)
	nc := e.client()
	client, err := e.dial(nc, defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(clientErrs.handler())}, liveness...)...)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)

	// Cut the server's NATS connection without a FIN, like a killed process.
	e.serverNC.Close()

	_ = client.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrIdleTimeout) {
		t.Fatalf("client Read after server vanished = %v, want ErrIdleTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("client took %v to reap vanished server, want about the 120ms idle timeout", elapsed)
	}
	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after its NATS connection closed = %v, want ErrClosed", err)
	}
	eventually(t, "server ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "client ErrIdleTimeout reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})
	if _, err := lis.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after listener NATS connection closed = %v, want net.ErrClosed", err)
	}
}

// TestNATSDisconnectFailsSessionsAndClosesListener checks the failure path when
// the NATS server goes away and the client connection enters reconnecting
// instead of closing. Sessions must fail promptly with ErrClosed even with
// liveness checking disabled, because a reconnect can silently lose frames; the
// listener shuts down with its closed connection so Accept returns
// net.ErrClosed.
func TestNATSDisconnectFailsSessionsAndClosesListener(t *testing.T) {
	e := newEnv(t, nil)
	noLiveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(0),
		drpcnats.WithSessionIdleTimeout(0),
	}
	var serverErrs, clientErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(serverErrs.handler())}, noLiveness...)...)

	// A default (reconnecting) client connection: shutting down the NATS server
	// moves it to RECONNECTING rather than CLOSED.
	clientNC, err := nats.Connect(e.url,
		nats.Name("drpc-nats-disconnect-test"),
		nats.ReconnectWait(20*time.Millisecond),
	)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(clientNC.Close)
	client, err := drpcnats.Dial(context.Background(), clientNC, defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(clientErrs.handler())}, noLiveness...)...)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)

	acceptErr := make(chan error, 1)
	go func() {
		_, err := lis.Accept()
		acceptErr <- err
	}()
	time.Sleep(20 * time.Millisecond)

	// Stop the NATS server: both connections lose their socket. The listener's
	// connection does not reconnect; the client's keeps retrying in the
	// background until cleanup closes it.
	e.srv.Shutdown()
	e.srv.WaitForShutdown()

	_ = client.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("client Read after NATS disconnect = %v, want ErrClosed", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("client session took %v to fail after NATS disconnect, want promptly", elapsed)
	}
	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after NATS disconnect = %v, want ErrClosed", err)
	}
	select {
	case err := <-acceptErr:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after NATS disconnect = %v, want net.ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Accept stayed blocked after the listener's NATS connection closed")
	}
	eventually(t, "client ErrClosed reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "server ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})
	if err := lis.StopAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("StopAccepting after NATS disconnect = %v, want ErrClosed", err)
	}
	if err := lis.ResumeAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("ResumeAccepting after NATS disconnect = %v, want ErrClosed", err)
	}
	if err := lis.Close(); err != nil {
		t.Fatalf("Close after NATS disconnect = %v, want nil", err)
	}
}

// TestListenerSurvivesNATSReconnectAfterServerRestart restarts the NATS server
// on the same port while both connections are configured to reconnect. Old
// sessions must fail promptly with ErrClosed on the reconnect (frames published
// while the server was down are lost), but the listener itself stays open: its
// open subscription carries no in-flight state, NATS re-subscribes it after the
// reconnect, and new sessions work without recreating the listener.
func TestListenerSurvivesNATSReconnectAfterServerRestart(t *testing.T) {
	srv := natstest.RunServerOnly(t, nil)
	_, portStr, err := net.SplitHostPort(srv.Addr().String())
	if err != nil {
		t.Fatalf("split server address: %v", err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("parse server port: %v", err)
	}
	reconnectOpts := []nats.Option{
		nats.ReconnectWait(10 * time.Millisecond),
		nats.MaxReconnects(-1),
	}
	serverNC, err := nats.Connect(srv.ClientURL(), reconnectOpts...)
	if err != nil {
		t.Fatalf("connect server NATS: %v", err)
	}
	t.Cleanup(serverNC.Close)
	clientNC, err := nats.Connect(srv.ClientURL(), reconnectOpts...)
	if err != nil {
		t.Fatalf("connect client NATS: %v", err)
	}
	t.Cleanup(clientNC.Close)

	var serverErrs, clientErrs errorSink
	lis, err := drpcnats.Listen(serverNC, defaultService, drpcnats.WithErrorHandler(serverErrs.handler()))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })
	client, err := drpcnats.Dial(context.Background(), clientNC, defaultService,
		drpcnats.WithErrorHandler(clientErrs.handler()))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	serverConn, err := lis.Accept()
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	roundTrip(t, client, serverConn, []byte("before restart"))

	// Take the NATS server down and bring a fresh one up on the same port.
	srv.Shutdown()
	srv.WaitForShutdown()
	natstest.RunServerOnly(t, func(o *server.Options) { o.Port = port })

	// The old sessions observe the reconnect and fail immediately, with no
	// idle timeout configured.
	_ = client.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("client Read after NATS reconnect = %v, want ErrClosed", err)
	}
	_ = serverConn.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := serverConn.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after NATS reconnect = %v, want ErrClosed", err)
	}
	eventually(t, "client ErrClosed reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "server ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})

	// Wait for both connections to reattach to the new server.
	eventually(t, "server NATS connection reconnected", func() bool {
		return serverNC.Status() == nats.CONNECTED
	})
	eventually(t, "client NATS connection reconnected", func() bool {
		return clientNC.Status() == nats.CONNECTED
	})

	// The listener kept its open subscription across the reconnect and accepts
	// fresh sessions. Retry Dial briefly while the restarted server finishes
	// activating the re-subscribed open queue.
	var fresh net.Conn
	eventually(t, "fresh Dial after reconnect", func() bool {
		conn, err := drpcnats.Dial(context.Background(), clientNC, defaultService)
		if err != nil {
			return false
		}
		fresh = conn
		return true
	})
	t.Cleanup(func() { _ = fresh.Close() })
	freshServer, err := lis.Accept()
	if err != nil {
		t.Fatalf("Accept after reconnect: %v", err)
	}
	t.Cleanup(func() { _ = freshServer.Close() })
	roundTrip(t, fresh, freshServer, []byte("after restart"))
}

// TestNATSDrainFailsSessionsAndClosesListener checks that draining the shared
// NATS connection tears the listener and its sessions down instead of leaving
// Accept blocked and sessions half-alive: the server session fails with
// ErrClosed, the listener closes, and the client reaps the abandoned session
// through its idle timeout (the server no longer answers heartbeats).
func TestNATSDrainFailsSessionsAndClosesListener(t *testing.T) {
	e := newEnv(t, nil)
	liveness := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs, clientErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(serverErrs.handler())}, liveness...)...)
	client, err := e.dial(e.client(), defaultService,
		append([]drpcnats.Option{drpcnats.WithErrorHandler(clientErrs.handler())}, liveness...)...)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)

	acceptErr := make(chan error, 1)
	go func() {
		_, err := lis.Accept()
		acceptErr <- err
	}()
	time.Sleep(20 * time.Millisecond)

	if err := e.serverNC.Drain(); err != nil {
		t.Fatalf("Drain: %v", err)
	}
	eventually(t, "server NATS connection closed after drain", e.serverNC.IsClosed)

	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after NATS drain = %v, want ErrClosed", err)
	}
	select {
	case err := <-acceptErr:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after NATS drain = %v, want net.ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Accept stayed blocked after the listener's NATS connection drained")
	}
	if err := lis.StopAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("StopAccepting after NATS drain = %v, want ErrClosed", err)
	}
	if err := lis.ResumeAccepting(); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("ResumeAccepting after NATS drain = %v, want ErrClosed", err)
	}

	_ = client.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrIdleTimeout) {
		t.Fatalf("client Read after server NATS drain = %v, want ErrIdleTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("client took %v to reap session after server NATS drain, want about the 120ms idle timeout", elapsed)
	}
	eventually(t, "server ErrClosed reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrClosed)
	})
	eventually(t, "client ErrIdleTimeout reported", func() bool {
		return hasError(clientErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})
	if _, err := e.dial(e.client(), defaultService); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial after listener shut down = %v, want nats.ErrNoResponders", err)
	}
}

// TestClientProcessCrashReapsServerSession kills a separate client process
// while its session is open and checks that the server reclaims the session
// and its subscriptions on its own: with no FIN from the dead client, the idle
// timeout reclaims the session, frees its slot, and unsubscribes its data and
// control subjects.
func TestClientProcessCrashReapsServerSession(t *testing.T) {
	e := newEnv(t, nil)
	sessionOpts := []drpcnats.Option{
		drpcnats.WithHeartbeatInterval(20 * time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120 * time.Millisecond),
	}
	var serverErrs errorSink
	lis := e.listen(defaultService,
		append([]drpcnats.Option{
			drpcnats.WithMaxSessions(1),
			drpcnats.WithErrorHandler(serverErrs.handler()),
		}, sessionOpts...)...)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestClientProcessCrashHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(),
		"DRPCNATS_CRASH_HELPER=1",
		"DRPCNATS_CRASH_URL="+e.url,
	)
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start helper process: %v", err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})

	server := e.accept(lis)
	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	buf := make([]byte, len("hello"))
	if _, err := io.ReadFull(server, buf); err != nil {
		t.Fatalf("read helper payload: %v", err)
	}
	if string(buf) != "hello" {
		t.Fatalf("helper payload = %q, want %q", buf, "hello")
	}

	// The only session slot is occupied while the helper's session is open.
	probeNC := e.client()
	if _, err := e.dial(probeNC, defaultService, sessionOpts...); !errors.Is(err, drpcnats.ErrRefused) {
		t.Fatalf("Dial while helper holds the only slot = %v, want ErrRefused", err)
	}

	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill helper process: %v", err)
	}
	_ = cmd.Wait()
	waited = true

	_ = server.SetReadDeadline(time.Now().Add(testTimeout))
	start := time.Now()
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrIdleTimeout) {
		t.Fatalf("server Read after helper crash = %v, want ErrIdleTimeout", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("server took %v to reap the crashed client, want about the 120ms idle timeout", elapsed)
	}
	eventually(t, "server ErrIdleTimeout reported", func() bool {
		return hasError(serverErrs.snapshot(), drpcnats.ErrIdleTimeout)
	})

	// The slot is free again; the dead session's subscriptions are gone, so the
	// only subscription left on the server connection is the open subject.
	var probe net.Conn
	eventually(t, "session slot released after crash", func() bool {
		conn, err := e.dial(probeNC, defaultService, sessionOpts...)
		if err != nil {
			return false
		}
		probe = conn
		return true
	})
	probeServer := e.accept(lis)
	_ = probe.Close()
	_ = probeServer.Close()
	eventually(t, "session subscriptions released after crash", func() bool {
		return e.serverNC.NumSubscriptions() == 1
	})
	if got := e.serverNC.NumSubscriptions(); got != 1 {
		t.Fatalf("server subscriptions after cleanup = %d, want 1 (open only)", got)
	}
}

// TestClientProcessCrashHelper is the child half of
// TestClientProcessCrashReapsServerSession. It starts a session, sends a byte,
// and then waits to be killed; exiting on its own would close the session and
// defeat the test.
func TestClientProcessCrashHelper(t *testing.T) {
	if os.Getenv("DRPCNATS_CRASH_HELPER") != "1" {
		t.Skip("helper process for TestClientProcessCrashReapsServerSession")
	}
	nc, err := nats.Connect(os.Getenv("DRPCNATS_CRASH_URL"),
		nats.NoReconnect(),
		nats.Name("drpc-nats-crash-helper"),
	)
	if err != nil {
		helperFail("connect NATS", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	conn, err := drpcnats.Dial(ctx, nc, defaultService,
		drpcnats.WithHeartbeatInterval(20*time.Millisecond),
		drpcnats.WithSessionIdleTimeout(120*time.Millisecond),
	)
	if err != nil {
		helperFail("Dial", err)
	}
	if _, err := conn.Write([]byte("hello")); err != nil {
		helperFail("Write", err)
	}
	if err := nc.Flush(); err != nil {
		helperFail("Flush", err)
	}
	for {
		time.Sleep(time.Hour)
	}
}

// helperFail reports why the crash helper could not reach the waiting-for-kill
// state and exits without running the parent's test gates.
func helperFail(what string, err error) {
	fmt.Fprintf(os.Stderr, "drpc-nats crash helper: %s: %v\n", what, err)
	os.Exit(2)
}

// TestQueueGroupSharesOpens checks that two listeners in the same default
// queue group share incoming opens and every session works.
func TestQueueGroupSharesOpens(t *testing.T) {
	e := newEnv(t, nil)
	lisA := e.listen(defaultService, drpcnats.WithMaxSessions(100))
	lisB := e.listen(defaultService, drpcnats.WithMaxSessions(100))
	nc := e.client()

	const sessions = 6
	clients := make([]net.Conn, sessions)
	for i := range clients {
		conn, err := e.dial(nc, defaultService)
		if err != nil {
			t.Fatalf("Dial %d: %v", i, err)
		}
		clients[i] = conn
		t.Cleanup(func() { _ = conn.Close() })
	}

	type accepted struct {
		conn net.Conn
		err  error
	}
	results := make(chan accepted, sessions)
	stop := make(chan struct{})
	for _, lis := range []net.Listener{lisA, lisB} {
		go func(lis net.Listener) {
			for {
				select {
				case <-stop:
					return
				default:
				}
				conn, err := lis.Accept()
				select {
				case results <- accepted{conn, err}:
				case <-stop:
					if conn != nil {
						_ = conn.Close()
					}
					return
				}
			}
		}(lis)
	}
	defer close(stop)

	servers := make([]net.Conn, 0, sessions)
	for len(servers) < sessions {
		select {
		case res := <-results:
			if res.err != nil {
				t.Fatalf("Accept: %v", res.err)
			}
			servers = append(servers, res.conn)
			t.Cleanup(func() { _ = res.conn.Close() })
		case <-time.After(testTimeout):
			t.Fatalf("only %d of %d sessions were accepted", len(servers), sessions)
		}
	}
	// Every accepted session belongs to a distinct client; echo one byte to
	// prove each pair is wired to the right peer.
	seen := make(map[net.Conn]bool)
	for _, server := range servers {
		buf := make([]byte, 1)
		if _, err := server.Write([]byte("!")); err != nil {
			t.Fatalf("server Write: %v", err)
		}
		var matched net.Conn
		for _, client := range clients {
			if seen[client] {
				continue
			}
			_ = client.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
			if _, err := io.ReadFull(client, buf); err == nil {
				matched = client
				break
			}
		}
		if matched == nil {
			t.Fatal("an accepted session did not match any client")
		}
		seen[matched] = true
	}
}

// TestPrefixIsolation checks that a client using a different prefix cannot
// open a session on a listener.
func TestPrefixIsolation(t *testing.T) {
	e := newEnv(t, nil)
	e.listen(defaultService, drpcnats.WithPrefix("alpha"))
	nc := e.client()
	_, err := e.dial(nc, defaultService,
		drpcnats.WithPrefix("beta"), drpcnats.WithHandshakeTimeout(100*time.Millisecond))
	if !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial with a different prefix = %v, want nats.ErrNoResponders", err)
	}
}

// TestBadOpenReported checks that malformed opens are dropped and reported to
// the listener's error handler rather than answered.
func TestBadOpenReported(t *testing.T) {
	e := newEnv(t, nil)
	var errs errorSink
	lis := e.listen(defaultService, drpcnats.WithErrorHandler(errs.handler()))
	nc := e.client()

	// No reply subject.
	if err := nc.Publish("drpc."+defaultService, []byte("garbage")); err != nil {
		t.Fatalf("publish: %v", err)
	}
	// Reply subject that does not match the session identifier in the frame.
	reply := "drpc." + defaultService + ".s2c." + "00000000000000000000000000000000"
	if err := nc.PublishRequest("drpc."+defaultService, reply, []byte("garbage")); err != nil {
		t.Fatalf("publish request: %v", err)
	}
	eventually(t, "bad opens reported", func() bool { return len(errs.snapshot()) >= 2 })
	for _, err := range errs.snapshot() {
		if !errors.Is(err, drpcnats.ErrProtocol) {
			t.Fatalf("reported error = %v, want ErrProtocol", err)
		}
	}

	// The listener is still healthy.
	nc2 := e.client()
	client, err := e.dial(nc2, defaultService)
	if err != nil {
		t.Fatalf("Dial after bad opens: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	e.accept(lis)
}
