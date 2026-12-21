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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/nats-io/nats.go"
)

// roundTrip writes payload on from and checks that to reads it back, bounding
// both operations with the test timeout.
func roundTrip(t *testing.T, from, to net.Conn, payload []byte) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	if err := from.SetWriteDeadline(deadline); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	if err := to.SetReadDeadline(deadline); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	errCh := writeAll(from, payload)
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(to, got); err != nil {
		t.Fatalf("ReadFull: %v", err)
	}
	if err := <-errCh; err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %q, want %q", got, payload)
	}
}

// dialTracked dials and closes the client connection at test cleanup.
func dialTracked(t *testing.T, e *env, nc *nats.Conn) net.Conn {
	t.Helper()
	conn, err := e.dial(nc, defaultService)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// TestStopAcceptingKeepsExistingSessions checks that a drained listener stops
// receiving new opens while sessions it already has (accepted or still queued)
// keep working, and that ResumeAccepting makes it accept again.
func TestStopAcceptingKeepsExistingSessions(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService)
	nc := e.client()

	client := dialTracked(t, e, nc)
	server := e.accept(lis)
	// This session is established but still waiting in the accept queue.
	queuedClient := dialTracked(t, e, nc)

	if err := lis.StopAccepting(); err != nil {
		t.Fatalf("StopAccepting: %v", err)
	}
	if err := lis.StopAccepting(); err != nil {
		t.Fatalf("second StopAccepting: %v", err)
	}

	if _, err := e.dial(nc, defaultService); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial while drained = %v, want nats.ErrNoResponders", err)
	}

	roundTrip(t, client, server, []byte("still alive"))
	roundTrip(t, server, client, []byte("and back"))

	queuedServer := e.accept(lis)
	roundTrip(t, queuedClient, queuedServer, []byte("queued before drain"))

	if err := lis.ResumeAccepting(); err != nil {
		t.Fatalf("ResumeAccepting: %v", err)
	}
	if err := lis.ResumeAccepting(); err != nil {
		t.Fatalf("second ResumeAccepting: %v", err)
	}
	fresh := dialTracked(t, e, nc)
	freshServer := e.accept(lis)
	roundTrip(t, fresh, freshServer, []byte("after resume"))
}

// TestStopAcceptingLeavesQueueGroup checks that a drained listener in a shared
// queue group gets no new sessions while the remaining listener takes them all,
// and that the drained listener's existing session survives.
func TestStopAcceptingLeavesQueueGroup(t *testing.T) {
	e := newEnv(t, nil)
	lisA := e.listen(defaultService)
	lisB := e.listen(defaultService)
	nc := e.client()

	// Pin the existing session to lisA by draining lisB around the dial.
	if err := lisB.StopAccepting(); err != nil {
		t.Fatalf("lisB.StopAccepting: %v", err)
	}
	oldClient := dialTracked(t, e, nc)
	oldServer := e.accept(lisA)
	if err := lisB.ResumeAccepting(); err != nil {
		t.Fatalf("lisB.ResumeAccepting: %v", err)
	}
	if err := lisA.StopAccepting(); err != nil {
		t.Fatalf("lisA.StopAccepting: %v", err)
	}

	const sessions = 4
	clients := make([]net.Conn, 0, sessions)
	for range sessions {
		clients = append(clients, dialTracked(t, e, nc))
	}
	servers := make([]net.Conn, 0, sessions)
	for range sessions {
		// If lisA received any open, lisB would run short and this would time
		// out.
		servers = append(servers, e.accept(lisB))
	}
	for i := range clients {
		roundTrip(t, clients[i], servers[i], []byte(fmt.Sprintf("session-%d", i)))
	}
	roundTrip(t, oldClient, oldServer, []byte("still on drained listener"))
}

// TestDrainClosedListener checks the error contract after Close: drain calls
// report ErrClosed, Accept reports net.ErrClosed, existing sessions are closed,
// and new dials find no responder.
func TestDrainClosedListener(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService)
	nc := e.client()

	client := dialTracked(t, e, nc)
	server := e.accept(lis)
	if err := lis.StopAccepting(); err != nil {
		t.Fatalf("StopAccepting: %v", err)
	}
	if err := lis.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	for name, call := range map[string]func() error{
		"StopAccepting":   lis.StopAccepting,
		"ResumeAccepting": lis.ResumeAccepting,
	} {
		err := call()
		if !errors.Is(err, drpcnats.ErrClosed) || !errors.Is(err, net.ErrClosed) {
			t.Fatalf("%s after Close = %v, want ErrClosed wrapping net.ErrClosed", name, err)
		}
	}
	if _, err := lis.Accept(); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept after Close = %v, want net.ErrClosed", err)
	}
	if _, err := server.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("server Read after Close = %v, want ErrClosed", err)
	}
	if err := client.SetReadDeadline(time.Now().Add(testTimeout)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("client Read after listener Close = %v, want io.EOF", err)
	}
	if _, err := e.dial(nc, defaultService); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial after Close = %v, want nats.ErrNoResponders", err)
	}
}

// TestDrainResumeConcurrent hammers StopAccepting and ResumeAccepting while
// dialing, accepting, and exchanging data. Dial may transiently fail with
// no-responders, refusal, or a handshake timeout while the listener is being
// taken in and out of the queue group; every session that is accepted must
// work.
func TestDrainResumeConcurrent(t *testing.T) {
	e := newEnv(t, nil)
	lis := e.listen(defaultService, drpcnats.WithMaxSessions(64), drpcnats.WithAcceptBacklog(64))
	nc := e.client()

	stop := make(chan struct{})
	var wg sync.WaitGroup
	accepted := make(chan net.Conn, 1)

	wg.Add(2)
	go func() {
		defer wg.Done()
		for {
			conn, err := lis.Accept()
			if err != nil {
				return
			}
			select {
			case accepted <- conn:
			case <-stop:
				_ = conn.Close()
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if err := lis.StopAccepting(); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
			select {
			case <-stop:
				return
			default:
			}
			if err := lis.ResumeAccepting(); err != nil {
				return
			}
			time.Sleep(time.Millisecond)
		}
	}()

	const rounds = 30
	for i := range rounds {
		ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
		var client net.Conn
		var err error
		for {
			client, err = drpcnats.Dial(ctx, nc, defaultService, drpcnats.WithHandshakeTimeout(50*time.Millisecond))
			if err == nil {
				break
			}
			transient := errors.Is(err, nats.ErrNoResponders) ||
				errors.Is(err, drpcnats.ErrRefused) ||
				errors.Is(err, context.DeadlineExceeded)
			if !transient || ctx.Err() != nil {
				cancel()
				t.Fatalf("round %d: Dial: %v", i, err)
			}
			time.Sleep(time.Millisecond)
		}
		cancel()

		var server net.Conn
		select {
		case server = <-accepted:
		case <-time.After(testTimeout):
			t.Fatal("accepted session did not arrive")
		}
		roundTrip(t, client, server, []byte(fmt.Sprintf("round-%d", i)))
		_ = server.Close()
		_ = client.Close()
	}

	close(stop)
	if err := lis.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(testTimeout):
		t.Fatal("drain goroutines did not stop after Close")
	}
}
