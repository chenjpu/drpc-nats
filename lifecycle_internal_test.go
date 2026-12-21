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
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// waitSessionFailure polls until s has failed and returns the failure error.
func waitSessionFailure(t *testing.T, s *session) error {
	t.Helper()
	deadline := time.Now().Add(internalTimeout)
	for {
		s.mu.Lock()
		failed := s.failed
		s.mu.Unlock()
		if failed != nil {
			return failed
		}
		if !time.Now().Before(deadline) {
			t.Fatal("session did not fail")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestControlSubscriptionCloseFailsSession checks that the session watcher
// covers the control subscription as well as the data subscription: losing the
// control subscription silently would stall flow control and heartbeats, so it
// must fail the session with ErrClosed.
func TestControlSubscriptionCloseFailsSession(t *testing.T) {
	p := newInternalPair(t, nil, nil)

	p.server.mu.Lock()
	ctrlSub := p.server.ctrlSub
	p.server.mu.Unlock()
	if ctrlSub == nil {
		t.Fatal("server session has no control subscription")
	}
	if err := ctrlSub.Unsubscribe(); err != nil {
		t.Fatalf("Unsubscribe control subscription: %v", err)
	}

	if err := waitSessionFailure(t, p.server); !errors.Is(err, ErrClosed) {
		t.Fatalf("server failure = %v, want ErrClosed", err)
	}
}

// TestOpenSubscriptionCloseShutsDownListener checks that the listener notices
// its open subscription going away on its own: the listener closes, blocked
// Accept returns net.ErrClosed, drain controls report ErrClosed, and existing
// sessions are closed gracefully so the peer sees EOF rather than waiting for
// an idle timeout.
func TestOpenSubscriptionCloseShutsDownListener(t *testing.T) {
	p := newInternalPair(t, nil, nil)
	l, ok := p.lis.(*listener)
	if !ok {
		t.Fatalf("Listen returned %T, want *listener", p.lis)
	}

	l.mu.Lock()
	open := l.open
	l.mu.Unlock()
	if open == nil {
		t.Fatal("listener has no open subscription")
	}
	if err := open.sub.Unsubscribe(); err != nil {
		t.Fatalf("Unsubscribe open subscription: %v", err)
	}

	acceptErr := make(chan error, 1)
	go func() {
		_, err := l.Accept()
		acceptErr <- err
	}()
	select {
	case err := <-acceptErr:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("Accept after open subscription closed = %v, want net.ErrClosed", err)
		}
	case <-time.After(internalTimeout):
		t.Fatal("Accept stayed blocked after the open subscription closed")
	}

	if err := l.StopAccepting(); !errors.Is(err, ErrClosed) {
		t.Fatalf("StopAccepting after open subscription closed = %v, want ErrClosed", err)
	}
	if err := l.ResumeAccepting(); !errors.Is(err, ErrClosed) {
		t.Fatalf("ResumeAccepting after open subscription closed = %v, want ErrClosed", err)
	}

	// The listener closed its existing session gracefully, so the client sees
	// a FIN (io.EOF) without relying on an idle timeout.
	buf := make([]byte, 1)
	n, err := readWithin(p.client, buf, internalTimeout)
	if n != 0 || !errors.Is(err, io.EOF) {
		t.Fatalf("client Read after listener shut down = (%d, %v), want (0, io.EOF)", n, err)
	}
}
