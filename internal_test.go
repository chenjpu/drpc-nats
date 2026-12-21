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
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
)

const internalTimeout = 5 * time.Second

// internalPair exposes both ends of a live session to white-box protocol tests.
type internalPair struct {
	t        *testing.T
	client   *session
	server   *session
	clientNC *nats.Conn
	serverNC *nats.Conn
	lis      net.Listener
	url      string
}

// newInternalPair starts a NATS server, listens on "svc", dials, and accepts.
func newInternalPair(t *testing.T, listenOpts, dialOpts []Option) *internalPair {
	t.Helper()
	serverNC, srv := natstest.RunServer(t)
	return newInternalPairOn(t, srv, serverNC, listenOpts, dialOpts)
}

// newInternalPairOn is newInternalPair on an existing NATS server, for tests
// that need custom server options.
func newInternalPairOn(t *testing.T, srv *server.Server, serverNC *nats.Conn, listenOpts, dialOpts []Option) *internalPair {
	t.Helper()
	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientNC.Close)

	lis, err := Listen(serverNC, "svc", listenOpts...)
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), internalTimeout)
	defer cancel()
	rawClient, err := Dial(ctx, clientNC, "svc", dialOpts...)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = rawClient.Close() })

	accepted, err := lis.Accept()
	if err != nil {
		t.Fatalf("Accept: %v", err)
	}
	t.Cleanup(func() { _ = accepted.Close() })

	client, ok := rawClient.(*session)
	if !ok {
		t.Fatalf("Dial returned %T, want *session", rawClient)
	}
	server, ok := accepted.(*session)
	if !ok {
		t.Fatalf("Accept returned %T, want *session", accepted)
	}
	return &internalPair{t: t, client: client, server: server, clientNC: clientNC, serverNC: serverNC, lis: lis, url: srv.ClientURL()}
}

// publishData publishes a raw DATA frame from the client's NATS connection on
// the server's inbound data subject.
func (p *internalPair) publishData(seq uint64, payload []byte) {
	p.t.Helper()
	if err := p.clientNC.Publish(p.server.subj.c2s, newDataFrame(seq, payload)); err != nil {
		p.t.Fatalf("publish data: %v", err)
	}
	if err := p.clientNC.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

// publishFin publishes a raw FIN frame on the server's inbound data subject.
func (p *internalPair) publishFin(seq uint64) {
	p.t.Helper()
	if err := p.clientNC.Publish(p.server.subj.c2s, newFinFrame(seq)); err != nil {
		p.t.Fatalf("publish fin: %v", err)
	}
	if err := p.clientNC.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

// publishRawData publishes arbitrary bytes on the server's inbound data
// subject.
func (p *internalPair) publishRawData(data []byte) {
	p.t.Helper()
	if err := p.clientNC.Publish(p.server.subj.c2s, data); err != nil {
		p.t.Fatalf("publish raw data: %v", err)
	}
	if err := p.clientNC.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

// publishCtrl publishes arbitrary bytes on the server's inbound control
// subject.
func (p *internalPair) publishCtrl(data []byte) {
	p.t.Helper()
	if err := p.clientNC.Publish(p.server.subj.ctrlC2S, data); err != nil {
		p.t.Fatalf("publish control: %v", err)
	}
	if err := p.clientNC.Flush(); err != nil {
		p.t.Fatalf("flush: %v", err)
	}
}

// readWithin reads from s with a bounded deadline.
func readWithin(s *session, buf []byte, d time.Duration) (int, error) {
	_ = s.SetReadDeadline(time.Now().Add(d))
	n, err := s.Read(buf)
	_ = s.SetReadDeadline(time.Time{})
	return n, err
}

// expectProtocolError asserts that s fails with ErrProtocol whose text
// contains want and that Read surfaces that failure (after draining any data
// buffered before the offending frame).
func expectProtocolError(t *testing.T, s *session, want string) {
	t.Helper()
	deadline := time.Now().Add(internalTimeout)
	for {
		s.mu.Lock()
		failed := s.failed
		s.mu.Unlock()
		if failed != nil {
			if !isProtocolError(failed, want) {
				t.Fatalf("session failure = %v, want ErrProtocol containing %q", failed, want)
			}
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("session did not fail with ErrProtocol containing %q", want)
		}
		time.Sleep(time.Millisecond)
	}
	buf := make([]byte, 64)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			t.Fatalf("Read did not surface the failure containing %q", want)
		}
		_, err := readWithin(s, buf, remaining)
		if err == nil {
			continue
		}
		if isProtocolError(err, want) {
			return
		}
		t.Fatalf("Read error = %v, want ErrProtocol containing %q", err, want)
	}
}

// isProtocolError reports whether err wraps ErrProtocol and contains want.
func isProtocolError(err error, want string) bool {
	if !errors.Is(err, ErrProtocol) {
		return false
	}
	return want == "" || strings.Contains(err.Error(), want)
}
