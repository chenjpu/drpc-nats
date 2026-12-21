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
	"net"
	"sync"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

const (
	// testTimeout bounds every wait in the tests so a regression fails fast
	// instead of hanging the package until the go test timeout.
	testTimeout = 10 * time.Second
	// defaultService is the service name most tests listen on.
	defaultService = "svc"
)

// env owns an in-process NATS server and the server-side NATS connection.
type env struct {
	t        *testing.T
	srv      *server.Server
	url      string
	serverNC *nats.Conn
}

// newEnv starts a NATS server and a server-side connection for the test.
func newEnv(t *testing.T, configure func(*server.Options)) *env {
	t.Helper()
	nc, srv := natstest.RunServerWithOptions(t, configure)
	return &env{t: t, srv: srv, url: srv.ClientURL(), serverNC: nc}
}

// client connects a fresh NATS client for the test. It never reconnects so a
// server shutdown fails publishes immediately instead of buffering them.
func (e *env) client() *nats.Conn {
	e.t.Helper()
	nc, err := nats.Connect(e.url, nats.NoReconnect())
	if err != nil {
		e.t.Fatalf("connect NATS client: %v", err)
	}
	e.t.Cleanup(nc.Close)
	return nc
}

// listen creates a listener on the server-side connection and closes it at
// test cleanup.
func (e *env) listen(service string, opts ...drpcnats.Option) drpcnats.Listener {
	e.t.Helper()
	lis, err := drpcnats.Listen(e.serverNC, service, opts...)
	if err != nil {
		e.t.Fatalf("Listen: %v", err)
	}
	e.t.Cleanup(func() { _ = lis.Close() })
	return lis
}

// dial opens a client session with a bounded context.
func (e *env) dial(nc *nats.Conn, service string, opts ...drpcnats.Option) (net.Conn, error) {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	return drpcnats.Dial(ctx, nc, service, opts...)
}

// accept waits for a session from lis, failing the test on timeout.
func (e *env) accept(lis net.Listener) net.Conn {
	e.t.Helper()
	return acceptTracked(e.t, lis)
}

// acceptTracked waits for a session from lis and closes it at test cleanup.
func acceptTracked(t *testing.T, lis net.Listener) net.Conn {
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
	case <-time.After(testTimeout):
		t.Fatal("Accept timed out")
		return nil
	}
}

// pair returns a connected client and server session. The client connection is
// closed at test cleanup.
func (e *env) pair(service string, listenOpts, dialOpts []drpcnats.Option) (net.Conn, net.Conn) {
	e.t.Helper()
	lis := e.listen(service, listenOpts...)
	nc := e.client()
	client, err := e.dial(nc, service, dialOpts...)
	if err != nil {
		e.t.Fatalf("Dial: %v", err)
	}
	e.t.Cleanup(func() { _ = client.Close() })
	server := e.accept(lis)
	return client, server
}

// defaultPair is pair with default options.
func (e *env) defaultPair() (net.Conn, net.Conn) {
	e.t.Helper()
	return e.pair(defaultService, nil, nil)
}

// eventually polls cond until it is true or the test timeout expires.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// errorSink collects errors delivered to a WithErrorHandler.
type errorSink struct {
	mu   sync.Mutex
	errs []error
}

func (s *errorSink) add(err error) {
	s.mu.Lock()
	s.errs = append(s.errs, err)
	s.mu.Unlock()
}

func (s *errorSink) snapshot() []error {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]error, len(s.errs))
	copy(out, s.errs)
	return out
}

// hasError reports whether errs contains a match for target under errors.Is.
func hasError(errs []error, target error) bool {
	for _, err := range errs {
		if errors.Is(err, target) {
			return true
		}
	}
	return false
}

// handler returns the sink's callback.
func (s *errorSink) handler() func(error) { return s.add }
