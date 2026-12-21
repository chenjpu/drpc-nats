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
	"io"
	"net"
	"os"
	"sync"
	"time"

	"github.com/nats-io/nats.go"
)

// role tells the two ends of a session apart. The role selects which subjects
// carry this end's outbound data and control frames, and which end sends
// heartbeats.
type role uint8

const (
	roleClient role = iota
	roleServer
)

// session is a single reliable byte stream between one client and one server,
// carried over four NATS subjects. It implements net.Conn (and therefore
// drpc.Transport).
//
// Locking:
//
//   - mu guards all mutable state below and the wake channel.
//   - sendMu serializes the publish of data frames with the publish of the FIN
//     frame so sequence numbers stay in order even when Close races Write.
//     Lock order is sendMu before mu; mu is never held while publishing data.
//   - wake is closed and replaced on every state change, which unblocks Read
//     and Write waiters without a per-waiter channel.
type session struct {
	nc      *nats.Conn
	cfg     config
	role    role
	service string
	subj    sessionSubjects

	// chunk is the negotiated maximum data payload per NATS message. window
	// is this end's receive window; it is what this end grants credit for.
	chunk           int
	window          int
	creditThreshold uint64

	// handshakeCh delivers the server's ACCEPT or REFUSE frame to Dial. It is
	// only used while a client session is being established; handshakeDone is
	// closed once the session switches to normal data handling.
	handshakeCh   chan []byte
	handshakeDone chan struct{}

	mu         sync.Mutex
	sendMu     sync.Mutex
	wake       chan struct{}
	done       chan struct{}
	terminated bool

	established bool
	localClosed bool
	peerFin     bool
	finSent     bool
	failed      error

	// Receive state. rbuf[roff:] is the unread data, rseq is the next expected
	// data-subject sequence number, and consumed counts bytes read by the
	// application that have not yet been turned into a credit frame.
	rbuf     []byte
	roff     int
	rseq     uint64
	consumed uint64

	// Send state. sseq is the next sequence number to publish, and credit is
	// how many more payload bytes the peer allows us to send.
	sseq   uint64
	credit uint64

	lastRecv  time.Time
	idleTimer *time.Timer
	hbTimer   *time.Timer

	dataSub *nats.Subscription
	ctrlSub *nats.Subscription

	readDeadline  time.Time
	writeDeadline time.Time

	// onClose is called exactly once when the session terminates. A listener
	// uses it to drop the session from its registry.
	onClose func(*session)
}

func newSession(nc *nats.Conn, cfg config, r role, service string, subj sessionSubjects, chunk, window int) *session {
	threshold := uint64(window / 4) //nolint:gosec // window is validated to [1, 1 GiB] by config.validate.
	if threshold < 1 {
		threshold = 1
	}
	return &session{
		nc:              nc,
		cfg:             cfg,
		role:            r,
		service:         service,
		subj:            subj,
		chunk:           chunk,
		window:          window,
		creditThreshold: threshold,
		wake:            make(chan struct{}),
		done:            make(chan struct{}),
		lastRecv:        time.Now(),
	}
}

// dataSubject is the subject this end publishes DATA and FIN frames on.
func (s *session) dataSubject() string {
	if s.role == roleClient {
		return s.subj.c2s
	}
	return s.subj.s2c
}

// ctrlSubject is the subject this end publishes control frames on.
func (s *session) ctrlSubject() string {
	if s.role == roleClient {
		return s.subj.ctrlC2S
	}
	return s.subj.ctrlS2C
}

// notifyLocked wakes every Read and Write waiter. The caller must hold s.mu.
func (s *session) notifyLocked() {
	close(s.wake)
	s.wake = make(chan struct{})
}

// waitOn blocks until ch is closed or deadline passes. A zero deadline waits
// without a timer. The caller re-checks the condition after waitOn returns, so
// a stale timer firing concurrently with a state change is harmless.
func waitOn(ch <-chan struct{}, deadline time.Time) {
	if deadline.IsZero() {
		<-ch
		return
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return
	}
	timer := time.NewTimer(remaining)
	defer timer.Stop()
	select {
	case <-ch:
	case <-timer.C:
	}
}

// startTimersLocked arms the idle timer (both roles) and the heartbeat timer
// (clients only). The caller must hold s.mu.
func (s *session) startTimersLocked() {
	if s.cfg.idleTimeout > 0 {
		s.lastRecv = time.Now()
		s.idleTimer = time.AfterFunc(s.cfg.idleTimeout, s.onIdleTimer)
	}
	if s.role == roleClient && s.cfg.heartbeat > 0 {
		s.hbTimer = time.AfterFunc(s.cfg.heartbeat, s.onHeartbeat)
	}
}

// stopTimersLocked disarms both timers. The caller must hold s.mu.
func (s *session) stopTimersLocked() {
	if s.idleTimer != nil {
		s.idleTimer.Stop()
		s.idleTimer = nil
	}
	if s.hbTimer != nil {
		s.hbTimer.Stop()
		s.hbTimer = nil
	}
}

// touchLocked records inbound traffic and pushes the idle deadline out. The
// caller must hold s.mu.
func (s *session) touchLocked() {
	s.lastRecv = time.Now()
	if s.idleTimer != nil {
		s.idleTimer.Reset(s.cfg.idleTimeout)
	}
}

// onIdleTimer runs when the idle timer fires. It re-checks the last inbound
// time because a message may have arrived just as the timer fired and Reset
// may have lost the race.
func (s *session) onIdleTimer() {
	s.mu.Lock()
	if s.terminated || s.localClosed || s.failed != nil || s.idleTimer == nil {
		s.mu.Unlock()
		return
	}
	if remaining := s.cfg.idleTimeout - time.Since(s.lastRecv); remaining > 0 {
		s.idleTimer.Reset(remaining)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	s.fail(ErrIdleTimeout)
}

// onHeartbeat sends a control ping so the server keeps seeing traffic from an
// otherwise idle client.
func (s *session) onHeartbeat() {
	s.mu.Lock()
	if s.terminated || s.localClosed || s.failed != nil || s.hbTimer == nil {
		s.mu.Unlock()
		return
	}
	s.hbTimer.Reset(s.cfg.heartbeat)
	s.mu.Unlock()
	if err := s.nc.Publish(s.ctrlSubject(), pingFrame); err != nil {
		s.fail(publishError(err))
	}
}

// watch fails the session as soon as the NATS connection is closed, or its
// data subscription is closed or becomes a slow consumer (NATS starts
// dropping messages). nats.go reports these only through status events, and
// closing the connection does not notify subscription listeners, so the
// watcher listens on both the subscription and the connection. It exits when
// the session terminates.
func (s *session) watch(sub *nats.Subscription) {
	subStatuses := sub.StatusChanged(nats.SubscriptionClosed, nats.SubscriptionSlowConsumer)
	connStatuses := s.nc.StatusChanged(nats.CLOSED)
	defer s.nc.RemoveStatusListener(connStatuses)
	if s.nc.IsClosed() {
		s.fail(ErrClosed)
		return
	}
	for {
		select {
		case <-s.done:
			return
		case status, ok := <-subStatuses:
			if !ok {
				s.fail(ErrClosed)
				return
			}
			switch status {
			case nats.SubscriptionSlowConsumer:
				s.fail(ErrSlowConsumer)
				return
			case nats.SubscriptionClosed:
				s.fail(ErrClosed)
				return
			}
		case status, ok := <-connStatuses:
			if !ok || status == nats.CLOSED {
				s.fail(ErrClosed)
				return
			}
		}
	}
}

// fail terminates the session after a transport or protocol failure. The first
// failure wins, and a locally closed session is not overwritten. The error is
// reported through the configured error handler because a background watcher
// may be the only observer.
func (s *session) fail(err error) {
	s.mu.Lock()
	if s.terminated || s.localClosed || s.failed != nil {
		s.mu.Unlock()
		return
	}
	s.failed = err
	s.notifyLocked()
	s.mu.Unlock()
	s.terminate()
	s.report(err)
}

// report passes a background error to the configured handler.
func (s *session) report(err error) {
	if s.cfg.onError != nil && err != nil {
		s.cfg.onError(err)
	}
}

// terminate releases the session's subscriptions and timers exactly once and
// closes the done channel so the watcher goroutine exits. It does not publish
// anything; Close sends FIN before calling it.
func (s *session) terminate() {
	s.mu.Lock()
	if s.terminated {
		s.mu.Unlock()
		return
	}
	s.terminated = true
	dataSub, ctrlSub := s.dataSub, s.ctrlSub
	s.dataSub, s.ctrlSub = nil, nil
	s.stopTimersLocked()
	s.notifyLocked()
	close(s.done)
	s.mu.Unlock()

	if dataSub != nil {
		_ = dataSub.Unsubscribe()
	}
	if ctrlSub != nil {
		_ = ctrlSub.Unsubscribe()
	}
	if s.onClose != nil {
		s.onClose(s)
	}
}

// attachSub records a subscription owned by the session. It reports false when
// the session has already terminated; the caller must then unsubscribe sub
// itself, because terminate has already run.
func (s *session) attachSub(sub *nats.Subscription, data bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminated {
		return false
	}
	if data {
		s.dataSub = sub
	} else {
		s.ctrlSub = sub
	}
	return true
}

// onDataMsg is the NATS callback for the peer-to-us data subject.
func (s *session) onDataMsg(msg *nats.Msg) {
	if s.role == roleClient && !s.isEstablished() {
		// Still handshaking: the frame is ACCEPT or REFUSE. Copy it because
		// msg.Data is only valid for the duration of the callback. A nil frame
		// marks a NATS "no responders" status message (empty payload with a
		// Status header) sent by the server when nobody listens on the open
		// subject; the protocol itself never sets headers.
		var data []byte
		if msg.Header.Get("Status") == "" {
			// make (not append to nil) so a valid zero-length payload stays
			// distinguishable from the nil no-responders marker.
			data = make([]byte, len(msg.Data))
			copy(data, msg.Data)
		}
		for !s.isEstablished() {
			select {
			case s.handshakeCh <- data:
				return
			case <-s.handshakeDone:
				// Dial accepted a reply concurrently; handle data normally.
			case <-s.done:
				return
			}
		}
	}
	s.handleData(msg.Data)
}

// isEstablished reports whether the handshake has completed.
func (s *session) isEstablished() bool {
	s.mu.Lock()
	established := s.established
	s.mu.Unlock()
	return established
}

// handleData validates one data-subject frame and appends it to the receive
// buffer. Any gap, duplicate, reordering, or window violation fails the
// session: core NATS does not retransmit, so the stream can no longer be
// trusted.
func (s *session) handleData(data []byte) {
	frameType, seq, payload, err := parseDataFrame(data)
	if err != nil {
		s.fail(err)
		return
	}

	s.mu.Lock()
	if s.terminated || s.localClosed || s.failed != nil {
		s.mu.Unlock()
		return
	}
	if s.peerFin {
		s.mu.Unlock()
		s.fail(protocolErrorf("frame type 0x%02x received after FIN", frameType))
		return
	}
	if seq != s.rseq {
		s.mu.Unlock()
		s.fail(protocolErrorf("sequence mismatch: got %d, want %d", seq, s.rseq))
		return
	}
	s.rseq++
	s.touchLocked()

	if frameType == msgFin {
		// The peer closed its end. No further traffic can arrive, so the idle
		// and heartbeat timers are no longer meaningful; buffered data stays
		// readable until drained.
		s.peerFin = true
		s.stopTimersLocked()
		s.notifyLocked()
		s.mu.Unlock()
		return
	}

	if len(s.rbuf)-s.roff+len(payload) > s.window {
		s.mu.Unlock()
		s.fail(protocolErrorf("peer exceeded receive window of %d bytes", s.window))
		return
	}
	s.rbuf = append(s.rbuf, payload...)
	s.notifyLocked()
	s.mu.Unlock()
}

// onCtrlMsg is the NATS callback for the peer-to-us control subject.
func (s *session) onCtrlMsg(msg *nats.Msg) {
	if len(msg.Data) == 0 {
		s.fail(protocolErrorf("empty control frame"))
		return
	}
	switch msg.Data[0] {
	case ctrlCredit:
		s.onCredit(msg.Data)
	case ctrlPing:
		// Like every control frame, PING must be exactly one byte with no
		// payload; reply on this end's control subject so the peer sees PONG.
		if !s.validPingPong(msg.Data, "ping") {
			return
		}
		if s.touchControl() {
			if err := s.nc.Publish(s.ctrlSubject(), pongFrame); err != nil {
				s.fail(publishError(err))
			}
		}
	case ctrlPong:
		if !s.validPingPong(msg.Data, "pong") {
			return
		}
		s.touchControl()
	default:
		s.fail(protocolErrorf("unknown control frame type 0x%02x", msg.Data[0]))
	}
}

// onCredit applies a CREDIT frame to this end's send allowance. Credit only
// grows on receipt, and the total may never exceed the largest receive window,
// so a peer cannot overflow the counter or push this end past its window.
func (s *session) onCredit(data []byte) {
	amount, err := parseCredit(data)
	if err != nil {
		s.fail(err)
		return
	}
	s.mu.Lock()
	if s.terminated || s.localClosed || s.failed != nil {
		s.mu.Unlock()
		return
	}
	if s.credit+amount > maxWindowSize {
		credit := s.credit
		s.mu.Unlock()
		s.fail(protocolErrorf("credit overflow: %d + %d exceeds %d", credit, amount, maxWindowSize))
		return
	}
	s.credit += amount
	s.touchLocked()
	s.notifyLocked()
	s.mu.Unlock()
}

// validPingPong reports whether data is a payload-free one-byte PING or PONG.
func (s *session) validPingPong(data []byte, name string) bool {
	if len(data) != 1 {
		s.fail(protocolErrorf("%s frame has %d bytes, want 1", name, len(data)))
		return false
	}
	return true
}

// touchControl records inbound control traffic if the session is still live.
// It reports whether the session was live so the caller can skip a reply to a
// ping that arrived after close or failure.
func (s *session) touchControl() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.terminated || s.localClosed || s.failed != nil {
		return false
	}
	s.touchLocked()
	return true
}

// publishCredit grants the peer permission to send amount more payload bytes.
func (s *session) publishCredit(amount uint64) error {
	if err := s.nc.Publish(s.ctrlSubject(), encodeCredit(amount)); err != nil {
		return publishError(err)
	}
	return nil
}

// Read implements net.Conn. It returns buffered data first; after the peer's
// FIN has been received and all data consumed it returns io.EOF. A protocol or
// transport failure is returned as the session's failure error.
func (s *session) Read(p []byte) (int, error) {
	s.mu.Lock()
	for {
		if s.localClosed {
			s.mu.Unlock()
			return 0, ErrClosed
		}
		if s.failed != nil {
			err := s.failed
			s.mu.Unlock()
			return 0, err
		}

		if len(s.rbuf)-s.roff > 0 {
			if len(p) == 0 {
				s.mu.Unlock()
				return 0, nil
			}
			n := copy(p, s.rbuf[s.roff:])
			s.roff += n
			s.consumed += uint64(n) //nolint:gosec // copy returns n in [0, len(p)], so n is never negative.
			grant := s.accountReadLocked()
			s.mu.Unlock()

			if grant > 0 {
				if err := s.publishCredit(grant); err != nil {
					s.fail(err)
				}
			}
			return n, nil
		}

		if s.peerFin {
			s.mu.Unlock()
			return 0, io.EOF
		}
		if len(p) == 0 {
			s.mu.Unlock()
			return 0, nil
		}
		if deadline := s.readDeadline; !deadline.IsZero() && !time.Now().Before(deadline) {
			s.mu.Unlock()
			return 0, os.ErrDeadlineExceeded
		}

		wake, deadline := s.wake, s.readDeadline
		s.mu.Unlock()
		waitOn(wake, deadline)
		s.mu.Lock()
	}
}

// accountReadLocked compacts the receive buffer after bytes were copied out
// and returns the number of consumed bytes to grant back as credit, if any.
// The caller must hold s.mu.
func (s *session) accountReadLocked() uint64 {
	if s.roff == len(s.rbuf) {
		s.rbuf = s.rbuf[:0]
		s.roff = 0
	} else if s.roff >= len(s.rbuf)/2 {
		remaining := copy(s.rbuf, s.rbuf[s.roff:])
		s.rbuf = s.rbuf[:remaining]
		s.roff = 0
	}

	switch {
	case len(s.rbuf) == 0:
		// The queue is empty: flush any consumption so a peer blocked on
		// credit can make progress even below the threshold.
		grant := s.consumed
		s.consumed = 0
		return grant
	case s.consumed >= s.creditThreshold:
		grant := s.consumed
		s.consumed = 0
		return grant
	default:
		return 0
	}
}

// Write implements net.Conn. It splits p into chunks, waits for peer credit
// when the window is exhausted, and publishes each chunk as a sequenced DATA
// frame. It returns only when all of p has been published or an error occurs.
func (s *session) Write(p []byte) (int, error) {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()

	total := 0
	for {
		s.mu.Lock()
		if s.localClosed {
			s.mu.Unlock()
			return total, ErrClosed
		}
		if s.failed != nil {
			err := s.failed
			s.mu.Unlock()
			return total, err
		}
		if s.peerFin {
			s.mu.Unlock()
			return total, ErrClosed
		}
		if len(p) == 0 {
			s.mu.Unlock()
			return total, nil
		}

		if s.credit > 0 {
			n := len(p)
			if n > s.chunk {
				n = s.chunk
			}
			if uint64(n) > s.credit {
				// n is capped at s.chunk (<= 16 MiB) just above, so the
				// narrowed credit fits in int on every supported platform.
				n = int(s.credit) //nolint:gosec // s.credit < n <= s.chunk <= 16 MiB.
			}
			seq := s.sseq
			s.sseq++
			s.credit -= uint64(n)
			s.mu.Unlock()

			// Publishing happens under sendMu but outside mu, so Close cannot
			// publish FIN ahead of this chunk and state waiters are not blocked
			// by NATS buffering.
			if err := s.nc.Publish(s.dataSubject(), newDataFrame(seq, p[:n])); err != nil {
				err = publishError(err)
				s.fail(err)
				return total, err
			}
			total += n
			p = p[n:]
			continue
		}

		if deadline := s.writeDeadline; !deadline.IsZero() && !time.Now().Before(deadline) {
			s.mu.Unlock()
			return total, os.ErrDeadlineExceeded
		}

		wake, deadline := s.wake, s.writeDeadline
		s.mu.Unlock()
		waitOn(wake, deadline)
	}
}

// Close implements net.Conn. It is idempotent. The first call stops further
// I/O, publishes a FIN frame after every chunk already handed to Write, and
// releases the session's subscriptions and timers. It never closes the shared
// NATS connection.
func (s *session) Close() error {
	s.mu.Lock()
	if s.localClosed {
		s.mu.Unlock()
		return nil
	}
	// Mark the session closed first so a Write blocked on credit wakes up and
	// releases sendMu; otherwise waiting for sendMu below could deadlock.
	s.localClosed = true
	s.notifyLocked()
	s.mu.Unlock()

	s.sendMu.Lock()
	s.mu.Lock()
	sendFin := s.established && !s.finSent && s.failed == nil
	var seq uint64
	if sendFin {
		s.finSent = true
		seq = s.sseq
		s.sseq++
	}
	s.mu.Unlock()
	if sendFin {
		// Best effort: the peer may already be gone. FIN consumes a sequence
		// number so a trailing frame after FIN is still detectable as a gap.
		_ = s.nc.Publish(s.dataSubject(), newFinFrame(seq))
	}
	s.sendMu.Unlock()

	s.terminate()
	return nil
}

// SetDeadline implements net.Conn.
func (s *session) SetDeadline(t time.Time) error {
	s.mu.Lock()
	s.readDeadline = t
	s.writeDeadline = t
	s.notifyLocked()
	s.mu.Unlock()
	return nil
}

// SetReadDeadline implements net.Conn.
func (s *session) SetReadDeadline(t time.Time) error {
	s.mu.Lock()
	s.readDeadline = t
	s.notifyLocked()
	s.mu.Unlock()
	return nil
}

// SetWriteDeadline implements net.Conn.
func (s *session) SetWriteDeadline(t time.Time) error {
	s.mu.Lock()
	s.writeDeadline = t
	s.notifyLocked()
	s.mu.Unlock()
	return nil
}

// LocalAddr implements net.Conn.
func (s *session) LocalAddr() net.Addr { return sessionAddr{service: s.service} }

// RemoteAddr implements net.Conn.
func (s *session) RemoteAddr() net.Addr { return sessionAddr{service: s.service} }

// sessionAddr identifies one end of a NATS session. Both ends share the
// service name because NATS has no peer address to report; the session
// identifier is deliberately omitted so logs do not mistake it for a routable
// address.
type sessionAddr struct {
	service string
}

// Network returns the transport name.
func (a sessionAddr) Network() string { return "nats" }

// String returns a human-readable description of the address.
func (a sessionAddr) String() string { return "nats:" + a.service }
