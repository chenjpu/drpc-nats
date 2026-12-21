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
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"time"

	"github.com/nats-io/nats.go"
)

// Dial opens a NATS session to a listener for service and returns it as a
// [net.Conn]. The returned connection can be handed directly to drpcconn.New.
// Dial borrows nc and never closes it.
//
// Dial subscribes to the session's reply subjects, waits for them to become
// active on the NATS server, publishes an OPEN request, and waits for the
// listener's ACCEPT or REFUSE reply. The wait is bounded by ctx and by
// [WithHandshakeTimeout], whichever expires first.
func Dial(ctx context.Context, nc *nats.Conn, service string, opts ...Option) (net.Conn, error) {
	cfg, chunk, err := dialConfig(ctx, nc, service, opts)
	if err != nil {
		return nil, err
	}

	sidBytes, err := newSessionID()
	if err != nil {
		return nil, err
	}
	sid := hex.EncodeToString(sidBytes[:])
	subj := deriveSubjects(cfg.prefix, service, sid)

	s := newSession(nc, cfg, roleClient, service, subj, chunk, cfg.window)
	s.handshakeCh = make(chan []byte)
	s.handshakeDone = make(chan struct{})

	if err := s.initReplySubscriptions(subj); err != nil {
		return nil, err
	}
	// The server replies to OPEN on our data subject and sends its first
	// credit on our control subject. Both subscriptions must be active on the
	// NATS server before OPEN is published or the reply could be lost.
	if err := s.flushReplySubscriptions(ctx, cfg.handshakeTimeout); err != nil {
		s.terminate()
		return nil, err
	}
	// The caller may have given up while the reply subscriptions were being
	// flushed. Return before publishing OPEN so the listener does not create a
	// session that nobody is waiting for.
	if err := ctx.Err(); err != nil {
		s.terminate()
		return nil, err
	}

	s.mu.Lock()
	failed := s.failed
	s.mu.Unlock()
	if failed != nil {
		// The watcher failed the session while the reply subscriptions were
		// being flushed (for example the NATS connection dropped). Do not
		// publish OPEN for a session that is already gone.
		s.terminate()
		return nil, failed
	}

	open := openFrame{sid: sidBytes, chunk: chunk, window: cfg.window}
	if err := nc.PublishRequest(subj.open, subj.s2c, encodeOpen(open)); err != nil {
		s.terminate()
		return nil, publishError(err)
	}

	reply, err := s.awaitHandshake(ctx, cfg.handshakeTimeout)
	if err != nil {
		s.terminate()
		return nil, err
	}
	return s.finishHandshake(reply, chunk, cfg.window)
}

// newSessionID returns a fresh 128-bit session identifier from the system
// CSPRNG. Go's crypto/rand.Read is documented never to fail, but a failure is
// still surfaced as an error instead of a panic: Dial then returns before
// publishing anything on NATS.
func newSessionID() ([sidSize]byte, error) {
	var sid [sidSize]byte
	if _, err := rand.Read(sid[:]); err != nil {
		return sid, fmt.Errorf("drpcnats: generate session identifier: %w", err)
	}
	return sid, nil
}

// dialConfig validates Dial's inputs and clamps the configured chunk size to
// what the NATS connection can carry.
func dialConfig(ctx context.Context, nc *nats.Conn, service string, opts []Option) (config, int, error) {
	if nc == nil {
		return config{}, 0, errors.New("drpcnats: nil NATS connection")
	}
	if err := ctx.Err(); err != nil {
		return config{}, 0, err
	}
	cfg := resolveConfig(opts)
	if err := cfg.validate(); err != nil {
		return config{}, 0, err
	}
	if err := validateService(service); err != nil {
		return config{}, 0, err
	}
	if nc.IsClosed() {
		return config{}, 0, fmt.Errorf("drpcnats: NATS connection is closed: %w", nats.ErrConnectionClosed)
	}
	if nc.IsDraining() {
		return config{}, 0, fmt.Errorf("drpcnats: NATS connection is draining: %w", nats.ErrConnectionDraining)
	}
	chunk, err := cfg.effectiveChunk(nc.MaxPayload())
	if err != nil {
		return config{}, 0, err
	}
	return cfg, chunk, nil
}

// initReplySubscriptions subscribes a client session to the subjects its
// handshake reply and initial credit arrive on, and starts the session watcher.
func (s *session) initReplySubscriptions(subj sessionSubjects) error {
	dataSub, err := s.nc.Subscribe(subj.s2c, s.onDataMsg)
	if err != nil {
		return fmt.Errorf("drpcnats: subscribe session data subject: %w", err)
	}
	ctrlSub, err := s.nc.Subscribe(subj.ctrlS2C, s.onCtrlMsg)
	if err != nil {
		_ = dataSub.Unsubscribe()
		return fmt.Errorf("drpcnats: subscribe session control subject: %w", err)
	}
	s.mu.Lock()
	s.dataSub, s.ctrlSub = dataSub, ctrlSub
	s.mu.Unlock()
	go s.watch()
	return nil
}

// flushReplySubscriptions waits until the reply subscriptions are active on
// the NATS server, bounded by ctx and the handshake timeout.
func (s *session) flushReplySubscriptions(ctx context.Context, timeout time.Duration) error {
	flushCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := s.nc.FlushWithContext(flushCtx); err != nil {
		return fmt.Errorf("drpcnats: activate reply subscriptions: %w", err)
	}
	return nil
}

// awaitHandshake waits for the server's handshake reply. The wait is bounded
// by ctx and timeout; whichever expires first wins.
func (s *session) awaitHandshake(ctx context.Context, timeout time.Duration) ([]byte, error) {
	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case reply := <-s.handshakeCh:
		return reply, nil
	case <-s.done:
		return nil, s.failure()
	case <-timer.C:
		return nil, fmt.Errorf("drpcnats: handshake timed out after %v: %w", timeout, context.DeadlineExceeded)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// finishHandshake interprets the server's reply and either establishes the
// session or releases its resources and returns the refusal or protocol error.
func (s *session) finishHandshake(reply []byte, proposedChunk, window int) (net.Conn, error) {
	if reply == nil {
		s.terminate()
		return nil, fmt.Errorf("drpcnats: no listener for service %q: %w", s.service, nats.ErrNoResponders)
	}
	if len(reply) == 0 {
		s.terminate()
		return nil, protocolErrorf("empty handshake reply")
	}
	switch reply[0] {
	case msgRefuse:
		code, reason, err := parseRefuse(reply)
		s.terminate()
		if err != nil {
			return nil, err
		}
		return nil, refuseError(code, reason)
	case msgAccept:
		return s.acceptHandshake(reply, proposedChunk, window)
	default:
		s.terminate()
		return nil, protocolErrorf("unexpected handshake reply type 0x%02x", reply[0])
	}
}

// acceptHandshake completes the client side of the handshake: it narrows the
// chunk size to what both sides can accept, starts the session timers, and
// grants the server its initial send credit.
func (s *session) acceptHandshake(reply []byte, proposedChunk, window int) (net.Conn, error) {
	accepted, err := parseAccept(reply)
	if err != nil {
		s.terminate()
		return nil, err
	}
	if accepted > proposedChunk {
		accepted = proposedChunk
	}
	s.mu.Lock()
	if s.failed != nil {
		err := s.failed
		s.mu.Unlock()
		s.terminate()
		return nil, err
	}
	s.chunk = accepted
	s.established.Store(true)
	s.startTimersLocked()
	close(s.handshakeDone)
	s.notifyLocked()
	s.mu.Unlock()

	// Grant the server its initial send credit for our receive window.
	//nolint:gosec // window is validated to [1, 1 GiB] by config.validate.
	if err := s.publishCredit(uint64(window)); err != nil {
		s.fail(err)
		return nil, err
	}
	return s, nil
}

// failure returns the session's terminal failure, if any.
func (s *session) failure() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed != nil {
		return s.failed
	}
	return ErrClosed
}
