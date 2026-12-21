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
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"sync"

	"github.com/nats-io/nats.go"
)

// listener accepts sessions opened on the NATS open subject. It implements
// net.Listener, so it plugs directly into drpcserver.Serve.
type listener struct {
	nc          *nats.Conn
	cfg         config
	service     string
	openSubject string
	chunkSize   int
	sub         *nats.Subscription

	acceptWake chan struct{}
	closeCh    chan struct{}

	mu       sync.Mutex
	closed   bool
	active   int
	sessions map[*session]struct{}
	accepted map[*session]bool
	acceptQ  []*session
}

// Listen subscribes to session opens for service on nc and returns a
// [net.Listener] whose connections are NATS sessions. The listener borrows nc
// and never closes it.
//
// service is a single NATS subject token; the open subject is
// "<prefix>.<service>". The listener joins a NATS queue group on that subject
// so several listeners of the same service share incoming opens; the queue
// group defaults to service and can be changed with [WithQueueGroup].
//
// Closing the listener unsubscribes the open subject and closes every session
// the listener created, accepted or not.
func Listen(nc *nats.Conn, service string, opts ...Option) (net.Listener, error) {
	if nc == nil {
		return nil, errors.New("drpcnats: nil NATS connection")
	}
	cfg := resolveConfig(opts)
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if err := validateService(service); err != nil {
		return nil, err
	}
	if nc.IsClosed() {
		return nil, fmt.Errorf("drpcnats: NATS connection is closed: %w", nats.ErrConnectionClosed)
	}
	if nc.IsDraining() {
		return nil, fmt.Errorf("drpcnats: NATS connection is draining: %w", nats.ErrConnectionDraining)
	}
	chunk, err := cfg.effectiveChunk(nc.MaxPayload())
	if err != nil {
		return nil, err
	}

	l := &listener{
		nc:          nc,
		cfg:         cfg,
		service:     service,
		openSubject: cfg.prefix + "." + service,
		chunkSize:   chunk,
		acceptWake:  make(chan struct{}, 1),
		closeCh:     make(chan struct{}),
		sessions:    make(map[*session]struct{}),
		accepted:    make(map[*session]bool),
	}

	queue := cfg.queueGroup
	if queue == "" {
		queue = service
	}
	sub, err := nc.QueueSubscribe(l.openSubject, queue, l.onOpen)
	if err != nil {
		return nil, fmt.Errorf("drpcnats: subscribe open subject: %w", err)
	}
	l.sub = sub

	// The open subscription must be active on the NATS server before Listen
	// returns, otherwise a Dial that follows immediately could publish OPEN
	// before anyone is listening.
	if err := nc.FlushTimeout(cfg.handshakeTimeout); err != nil {
		_ = sub.Unsubscribe()
		return nil, fmt.Errorf("drpcnats: activate open subscription: %w", err)
	}
	return l, nil
}

// onOpen handles one OPEN message on the shared open subject. It runs on the
// NATS client's dispatcher goroutine and must not block; everything it does is
// a bounded local operation or a buffered NATS publish.
func (l *listener) onOpen(msg *nats.Msg) {
	f, subj, ok := l.decodeOpenRequest(msg)
	if !ok {
		return
	}

	chunk := l.chunkSize
	if f.chunk < chunk {
		chunk = f.chunk
	}
	s := newSession(l.nc, l.cfg, roleServer, l.service, subj, chunk, l.cfg.window)
	s.onClose = l.remove

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		l.refuse(subj.s2c, refuseClosed, "listener is closed")
		return
	}
	if l.active >= l.cfg.maxSessions {
		l.mu.Unlock()
		l.refuse(subj.s2c, refuseBusy, "too many sessions")
		return
	}
	if len(l.acceptQ) >= l.cfg.acceptBacklog {
		l.mu.Unlock()
		l.refuse(subj.s2c, refuseBusy, "accept backlog is full")
		return
	}
	l.active++
	l.sessions[s] = struct{}{}
	l.mu.Unlock()

	if !l.startServerSession(s, subj, chunk) {
		return
	}

	l.mu.Lock()
	if _, ok := l.sessions[s]; ok {
		l.acceptQ = append(l.acceptQ, s)
		select {
		case l.acceptWake <- struct{}{}:
		default:
		}
	}
	l.mu.Unlock()
}

// startServerSession subscribes to the session's inbound subjects and sends
// ACCEPT plus the initial credit. It reports false when the session could not
// be started; the caller then skips queueing it. The SUB commands are written
// to the server connection ahead of the ACCEPT publish, so both subscriptions
// are active before the client can learn the session was accepted and start
// sending. The client subscribed to s2c and ctrl.s2c before sending OPEN and
// flushed, so neither the accept nor the initial credit can be lost.
func (l *listener) startServerSession(s *session, subj sessionSubjects, chunk int) bool {
	dataSub, err := l.nc.Subscribe(subj.c2s, s.onDataMsg)
	if err != nil {
		s.terminate()
		l.refuse(subj.s2c, refuseInternal, "subscribe failed")
		l.report(fmt.Errorf("drpcnats: subscribe session data subject: %w", err))
		return false
	}
	if !s.attachSub(dataSub, true) {
		_ = dataSub.Unsubscribe()
		return false
	}

	ctrlSub, err := l.nc.Subscribe(subj.ctrlC2S, s.onCtrlMsg)
	if err != nil {
		s.terminate()
		l.refuse(subj.s2c, refuseInternal, "subscribe failed")
		l.report(fmt.Errorf("drpcnats: subscribe session control subject: %w", err))
		return false
	}
	if !s.attachSub(ctrlSub, false) {
		_ = ctrlSub.Unsubscribe()
		return false
	}

	s.mu.Lock()
	s.established = true
	s.startTimersLocked()
	s.mu.Unlock()
	go s.watch(dataSub)

	if err := l.nc.Publish(subj.s2c, encodeAccept(chunk)); err != nil {
		l.report(publishError(err))
		s.terminate()
		return false
	}
	//nolint:gosec // window is validated to [1, 1 GiB] by config.validate.
	if err := l.nc.Publish(subj.ctrlS2C, encodeCredit(uint64(l.cfg.window))); err != nil {
		l.report(publishError(err))
		s.terminate()
		return false
	}
	return true
}

// decodeOpenRequest validates an OPEN message and derives the session's
// subjects from its identifier. It reports malformed requests and never
// replies on an arbitrary subject, so a forged OPEN cannot make the listener
// publish elsewhere.
func (l *listener) decodeOpenRequest(msg *nats.Msg) (openFrame, sessionSubjects, bool) {
	var zero sessionSubjects
	if len(msg.Reply) == 0 {
		l.report(protocolErrorf("open message has no reply subject"))
		return openFrame{}, zero, false
	}
	f, err := parseOpen(msg.Data)
	if err != nil {
		l.report(err)
		return openFrame{}, zero, false
	}
	sid := hex.EncodeToString(f.sid[:])
	subj := deriveSubjects(l.cfg.prefix, l.service, sid)
	if msg.Reply != subj.s2c {
		// Refuse only on the derived subject, never on an arbitrary reply
		// subject.
		l.report(protocolErrorf("open reply subject does not match the session identifier"))
		return openFrame{}, zero, false
	}
	return f, subj, true
}

// refuse tells a client its OPEN was rejected. The refusal is best effort: the
// client may already have timed out or gone away.
func (l *listener) refuse(replySubject string, code refuseCode, reason string) {
	_ = l.nc.Publish(replySubject, encodeRefuse(code, reason))
}

// report passes a background error to the configured handler.
func (l *listener) report(err error) {
	if l.cfg.onError != nil && err != nil {
		l.cfg.onError(err)
	}
}

// remove unregisters a terminated session. It is the session's onClose hook,
// called exactly once per session.
func (l *listener) remove(s *session) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, ok := l.sessions[s]; !ok {
		return
	}
	delete(l.sessions, s)
	l.active--
	if !l.accepted[s] {
		for i, queued := range l.acceptQ {
			if queued == s {
				copy(l.acceptQ[i:], l.acceptQ[i+1:])
				l.acceptQ[len(l.acceptQ)-1] = nil
				l.acceptQ = l.acceptQ[:len(l.acceptQ)-1]
				break
			}
		}
	}
	delete(l.accepted, s)
}

// Accept waits for and returns the next established session as a [net.Conn].
// It returns [net.ErrClosed] after the listener is closed.
func (l *listener) Accept() (net.Conn, error) {
	for {
		l.mu.Lock()
		if l.closed {
			l.mu.Unlock()
			return nil, net.ErrClosed
		}
		if len(l.acceptQ) > 0 {
			s := l.acceptQ[0]
			l.acceptQ[0] = nil
			l.acceptQ = l.acceptQ[1:]
			l.accepted[s] = true
			l.mu.Unlock()
			return s, nil
		}
		l.mu.Unlock()

		select {
		case <-l.closeCh:
			return nil, net.ErrClosed
		case <-l.acceptWake:
		}
	}
}

// Close closes the listener: it stops accepting opens, unsubscribes the open
// subject, and closes every session the listener created. It is idempotent and
// does not close the borrowed NATS connection.
func (l *listener) Close() error {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return nil
	}
	l.closed = true
	close(l.closeCh)
	sessions := make([]*session, 0, len(l.sessions))
	for s := range l.sessions {
		sessions = append(sessions, s)
	}
	l.acceptQ = nil
	l.mu.Unlock()

	if l.sub != nil {
		_ = l.sub.Unsubscribe()
	}
	for _, s := range sessions {
		_ = s.Close()
	}
	return nil
}

// Addr returns the listener's service address.
func (l *listener) Addr() net.Addr { return sessionAddr{service: l.service} }
