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
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats.go"
)

// TestSessionIDRandom checks that newSessionID produces well-formed, distinct
// 128-bit identifiers. The CSPRNG itself is provided by crypto/rand; this locks
// the shape and encoding Dial relies on.
func TestSessionIDRandom(t *testing.T) {
	const count = 256
	seen := make(map[string]struct{}, count)
	for range count {
		sid, err := newSessionID()
		if err != nil {
			t.Fatalf("newSessionID: %v", err)
		}
		token := hex.EncodeToString(sid[:])
		if !validSIDToken(token) {
			t.Fatalf("session id %q is not a valid 32-digit lowercase hex token", token)
		}
		if _, dup := seen[token]; dup {
			t.Fatalf("newSessionID repeated %d; two sessions would share subjects", sid)
		}
		seen[token] = struct{}{}
	}
}

// TestErrorHandlerPanicContainedOnOpen checks that a panicking
// WithErrorHandler callback is recovered at the callback boundary: the NATS
// dispatcher keeps running and a later Dial still succeeds.
func TestErrorHandlerPanicContainedOnOpen(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	var calls atomic.Int64
	lis, err := Listen(serverNC, "svc", WithErrorHandler(func(error) {
		calls.Add(1)
		panic("error handler panic")
	}))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(clientNC.Close)

	before := errorHandlerPanics.Load()
	if err := clientNC.Publish("drpc.svc", []byte("not an open frame")); err != nil {
		t.Fatalf("publish bad open: %v", err)
	}
	if err := clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
	// Wait for the recovered-panic counter, not the callback entry counter:
	// the callback increments calls before panicking, so calls >= 1 does not
	// yet prove the deferred recover ran.
	waitFor(t, "recovered error handler panic", func() bool { return errorHandlerPanics.Load() > before })
	if got := calls.Load(); got < 1 {
		t.Fatalf("error handler calls = %d, want >= 1", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	raw, err := Dial(ctx, clientNC, "svc")
	if err != nil {
		t.Fatalf("Dial after panicking handler: %v", err)
	}
	t.Cleanup(func() { _ = raw.Close() })
}

// TestErrorHandlerPanicContainedOnSession checks the same recovery on the
// session failure path: the session still fails with ErrProtocol, Read
// surfaces it, and the recovered panic is counted.
func TestErrorHandlerPanicContainedOnSession(t *testing.T) {
	var calls atomic.Int64
	before := errorHandlerPanics.Load()
	p := newInternalPair(t, []Option{WithErrorHandler(func(error) {
		calls.Add(1)
		panic("error handler panic")
	})}, nil)

	p.publishCtrl(nil) // empty control frame fails the server session
	expectProtocolError(t, p.server, "empty control frame")
	waitFor(t, "recovered error handler panic", func() bool { return errorHandlerPanics.Load() > before })
	if got := calls.Load(); got < 1 {
		t.Fatalf("error handler calls = %d, want >= 1", got)
	}
}

// TestRefusePublishFailureReported checks that a REFUSE that cannot be
// published is reported instead of silently dropped.
func TestRefusePublishFailureReported(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	errs := make(chan error, 1)
	lis, err := Listen(serverNC, "svc", WithErrorHandler(func(err error) { errs <- err }))
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(clientNC.Close)

	// Closing the borrowed connection makes the next publish fail locally.
	serverNC.Close()
	var sid [sidSize]byte
	subj := deriveSubjects("drpc", "svc", hex.EncodeToString(sid[:]))
	l, ok := lis.(*listener)
	if !ok {
		t.Fatalf("Listen returned %T, want *listener", lis)
	}
	l.refuse(subj.s2c, refuseClosed, "listener is closed")

	select {
	case err := <-errs:
		if !errors.Is(err, nats.ErrConnectionClosed) || !strings.Contains(err.Error(), "publish") {
			t.Fatalf("reported error = %v, want a publish error wrapping nats.ErrConnectionClosed", err)
		}
	case <-time.After(internalTimeout):
		t.Fatal("REFUSE publish failure was not reported")
	}
}

// TestCloseFINPublishFailureReported checks that Close still returns nil when
// the best-effort FIN cannot be published, but reports the publish failure.
func TestCloseFINPublishFailureReported(t *testing.T) {
	_, srv := natstest.RunServer(t)
	nc, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	nc.Close()

	errs := make(chan error, 1)
	cfg := defaultConfig()
	cfg.onError = func(err error) { errs <- err }
	var sid [sidSize]byte
	s := newSession(nc, cfg, roleClient, "svc", deriveSubjects("drpc", "svc", hex.EncodeToString(sid[:])), 1024, 4096)
	s.established.Store(true)
	if err := s.Close(); err != nil {
		t.Fatalf("Close = %v, want nil", err)
	}

	select {
	case err := <-errs:
		if !errors.Is(err, nats.ErrConnectionClosed) || !strings.Contains(err.Error(), "publish") {
			t.Fatalf("reported error = %v, want a publish error wrapping nats.ErrConnectionClosed", err)
		}
	case <-time.After(internalTimeout):
		t.Fatal("FIN publish failure was not reported")
	}
}

// TestTerminateReleasesBuffers checks that terminating a session drops the
// receive queue and the send buffers instead of retaining NATS payloads.
func TestTerminateReleasesBuffers(t *testing.T) {
	opts := []Option{WithChunkSize(16), WithWindow(64)}
	p := newInternalPair(t, opts, opts)

	payload := bytes.Repeat([]byte("x"), 32)
	if _, err := p.client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	waitFor(t, "payload queued on the server", func() bool {
		p.server.mu.Lock()
		defer p.server.mu.Unlock()
		return p.server.rqBytes == len(payload)
	})

	if err := p.server.Close(); err != nil {
		t.Fatalf("close server session: %v", err)
	}
	p.server.mu.Lock()
	defer p.server.mu.Unlock()
	if p.server.rq != nil || p.server.wbuf != nil || p.server.wspare != nil {
		t.Fatalf("terminated session still holds buffers: rq=%d wbuf=%d wspare=%d",
			len(p.server.rq), len(p.server.wbuf), len(p.server.wspare))
	}
}

// waitFor polls cond until it is true or internalTimeout elapses.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(internalTimeout)
	for !cond() {
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}
