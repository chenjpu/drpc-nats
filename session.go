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
	"encoding/binary"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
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

const (
	// writeCoalesceThreshold is the Write size from which data is gathered in
	// the pending frame instead of being published synchronously. Writes that
	// find data already pending always join it. Smaller lone writes keep the
	// zero-delay path that request/response RPCs depend on.
	writeCoalesceThreshold = 1 << 10
	// writeFlushDelay bounds how long pending bytes wait for another write or
	// a read to flush them when the application never calls Read again.
	writeFlushDelay = 100 * time.Microsecond
)

// session is a single reliable byte stream between one client and one server,
// carried over four NATS subjects. It implements net.Conn (and therefore
// drpc.Transport).
//
// Locking:
//
//   - mu guards all mutable state below and the condition variables. Read
//     waiters sleep on readCond and Write waiters on writeCond.
//   - sendMu serializes the publish of data frames with each other and with
//     the FIN frame so sequence numbers stay in order even when Close races
//     Write. Lock order is sendMu before mu; mu is never held while publishing
//     data.
//   - Data frames may carry bytes from several Write calls: the sender gathers
//     writes in wbuf until the frame is full or a flush trigger arrives (see
//     Write and flushPending). The wire format is unchanged because a DATA
//     frame payload is an opaque piece of the byte stream.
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
	readCond   *sync.Cond
	writeCond  *sync.Cond
	done       chan struct{}
	terminated bool

	established atomic.Bool
	localClosed bool
	peerFin     bool
	finSent     bool
	failed      error

	// Receive state. rq[rqHead][rqOff:] is the unread data in arrival order,
	// rqBytes is the total unread payload bytes (used for window enforcement),
	// rseq is the next expected data-subject sequence number, and consumed
	// counts bytes read by the application that have not yet been turned into
	// a credit frame. Queued payload slices are owned by this session: nats.go
	// allocates a fresh message per delivery and never reuses its Data.
	rq       [][]byte
	rqHead   int
	rqOff    int
	rqBytes  int
	rseq     uint64
	consumed uint64

	// Send state. sseq is the next sequence number to publish, and credit is
	// how many more payload bytes the peer allows us to send, including bytes
	// already reserved in wbuf. wbuf[:frameHeaderSize] is reserved for the
	// frame header and wbuf[frameHeaderSize:] holds payload bytes not yet
	// published; wspare is one detached buffer kept for reuse.
	sseq       uint64
	credit     uint64
	wbuf       []byte
	wspare     []byte
	flushTimer *time.Timer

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
	s := &session{
		nc:              nc,
		cfg:             cfg,
		role:            r,
		service:         service,
		subj:            subj,
		chunk:           chunk,
		window:          window,
		creditThreshold: threshold,
		done:            make(chan struct{}),
		wbuf:            make([]byte, frameHeaderSize),
		lastRecv:        time.Now(),
	}
	s.readCond = sync.NewCond(&s.mu)
	s.writeCond = sync.NewCond(&s.mu)
	return s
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
	s.readCond.Broadcast()
	s.writeCond.Broadcast()
}

// waitLocked blocks on cond until it is signaled or deadline passes. The
// caller must hold s.mu, which cond.Wait releases while sleeping; a zero
// deadline waits without a timer. Callers re-check their condition after
// returning, so a spurious wakeup or a stale timer is harmless.
func waitLocked(cond *sync.Cond, deadline time.Time) {
	if deadline.IsZero() {
		cond.Wait()
		return
	}
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return
	}
	mu := cond.L
	timer := time.AfterFunc(remaining, func() {
		mu.Lock()
		cond.Broadcast()
		mu.Unlock()
	})
	cond.Wait()
	timer.Stop()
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

// watch fails the session as soon as the NATS connection is lost (disconnected,
// reconnecting, or closed), or when either session subscription is closed or
// becomes a slow consumer (NATS starts dropping messages). A reconnect cannot
// preserve a session: messages published by either side while the connection
// was down are gone, so a session that kept running after RECONNECTING could
// wait forever on a lost DATA, FIN, or CREDIT frame while heartbeats from both
// ends kept the idle timers refreshed. nats.go reports subscription state only
// through status events, and closing the connection does not notify
// subscription listeners, so the watcher listens on both subscriptions and the
// connection. It exits when the session terminates.
func (s *session) watch() {
	s.mu.Lock()
	dataSub, ctrlSub := s.dataSub, s.ctrlSub
	s.mu.Unlock()
	if dataSub == nil || ctrlSub == nil {
		s.fail(ErrClosed)
		return
	}
	dataStatuses := dataSub.StatusChanged(nats.SubscriptionClosed, nats.SubscriptionSlowConsumer)
	ctrlStatuses := ctrlSub.StatusChanged(nats.SubscriptionClosed, nats.SubscriptionSlowConsumer)
	connStatuses := s.nc.StatusChanged(nats.DISCONNECTED, nats.RECONNECTING, nats.CLOSED)
	defer s.nc.RemoveStatusListener(connStatuses)
	if s.nc.IsClosed() {
		s.fail(ErrClosed)
		return
	}
	for {
		select {
		case <-s.done:
			return
		case status, ok := <-dataStatuses:
			if err := subscriptionFailure(status, ok); err != nil {
				s.fail(err)
				return
			}
		case status, ok := <-ctrlStatuses:
			if err := subscriptionFailure(status, ok); err != nil {
				s.fail(err)
				return
			}
		case status, ok := <-connStatuses:
			if !ok || status == nats.DISCONNECTED || status == nats.RECONNECTING || status == nats.CLOSED {
				s.fail(ErrClosed)
				return
			}
		}
	}
}

// subscriptionFailure maps a subscription status event to the error that fails
// the session. It returns nil for statuses that leave the stream intact. A
// closed status channel (ok == false) is how nats.go reports a subscription
// that was already closed before the watcher started listening.
func subscriptionFailure(status nats.SubStatus, ok bool) error {
	if !ok {
		return ErrClosed
	}
	switch status {
	case nats.SubscriptionSlowConsumer:
		return ErrSlowConsumer
	case nats.SubscriptionClosed:
		return ErrClosed
	default:
		return nil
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
	reportError(s.cfg.onError, err)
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
	if s.flushTimer != nil {
		s.flushTimer.Stop()
		s.flushTimer = nil
	}
	// Pending bytes will never be published and queued payloads will never be
	// read, so drop both to let their NATS message buffers be collected.
	s.wbuf = nil
	s.wspare = nil
	clear(s.rq)
	s.rq, s.rqHead, s.rqOff, s.rqBytes = nil, 0, 0, 0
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
	if s.role == roleClient && !s.established.Load() {
		// Still handshaking: the frame is ACCEPT or REFUSE. Copy it so the
		// handshake path owns its slice independently of the NATS message. A
		// nil frame marks a NATS "no responders" status message (empty payload
		// with a Status header) sent by the server when nobody listens on the
		// open subject; the protocol itself never sets headers.
		var data []byte
		if msg.Header.Get("Status") == "" {
			// make (not append to nil) so a valid zero-length payload stays
			// distinguishable from the nil no-responders marker.
			data = make([]byte, len(msg.Data))
			copy(data, msg.Data)
		}
		for !s.established.Load() {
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

	// Queued payloads reference the message buffer nats.go allocated for this
	// delivery; it is never reused, so no copy into the session is needed. The
	// window still bounds the total queued bytes, and consumed chunks are
	// cleared by Read so their buffers can be collected.
	if s.rqBytes+len(payload) > s.window {
		s.mu.Unlock()
		s.fail(protocolErrorf("peer exceeded receive window of %d bytes", s.window))
		return
	}
	s.rq = append(s.rq, payload)
	s.rqBytes += len(payload)
	s.readCond.Signal()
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
	s.writeCond.Broadcast()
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

// Read implements net.Conn. It returns queued data first; after the peer's FIN
// has been received and all data consumed it returns io.EOF. A protocol or
// transport failure is returned as the session's failure error. Before a Read
// blocks it publishes any outbound data still waiting in the pending frame, so
// a handler that wrote a reply while this Read was already blocked does not
// wait for the flush timer.
func (s *session) Read(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for {
		if s.localClosed {
			return 0, ErrClosed
		}
		if s.failed != nil {
			return 0, s.failed
		}

		if s.rqBytes > 0 {
			if len(p) == 0 {
				return 0, nil
			}
			n := s.popReceivedLocked(p)
			s.consumed += uint64(n) //nolint:gosec // popReceivedLocked returns n in [0, len(p)], so n is never negative.
			grant := s.accountReadLocked()
			s.mu.Unlock()
			if grant > 0 {
				if err := s.publishCredit(grant); err != nil {
					s.fail(err)
				}
			}
			s.mu.Lock()
			return n, nil
		}

		if s.peerFin {
			return 0, io.EOF
		}
		if len(p) == 0 {
			return 0, nil
		}
		if len(s.wbuf) > frameHeaderSize {
			s.mu.Unlock()
			err := s.flushPending()
			s.mu.Lock()
			if err != nil {
				return 0, err
			}
			continue
		}
		if deadline := s.readDeadline; !deadline.IsZero() && !time.Now().Before(deadline) {
			return 0, os.ErrDeadlineExceeded
		}
		waitLocked(s.readCond, s.readDeadline)
	}
}

// popReceivedLocked copies unread bytes from the front queued chunk into p,
// releases chunks as they are exhausted, and reports how many bytes were
// copied. The caller must hold s.mu and check that s.rqBytes > 0.
func (s *session) popReceivedLocked(p []byte) int {
	chunk := s.rq[s.rqHead]
	n := copy(p, chunk[s.rqOff:])
	s.rqOff += n
	s.rqBytes -= n
	if s.rqOff == len(chunk) {
		s.rq[s.rqHead] = nil
		s.rqHead++
		s.rqOff = 0
		if s.rqHead == len(s.rq) {
			s.rq = s.rq[:0]
			s.rqHead = 0
		}
	}
	return n
}

// accountReadLocked returns the number of consumed bytes to grant back as
// credit, if any. The caller must hold s.mu. Credit is returned in batches of
// at least creditThreshold bytes: the peer starts with the full window, so it
// can always make progress until it has sent a whole window, by which time the
// application's consumption has reached the threshold and replenished it.
// Returning credit only in batches keeps request/response traffic, which reads
// small messages one at a time, from turning every read into a control message.
func (s *session) accountReadLocked() uint64 {
	if s.consumed >= s.creditThreshold {
		grant := s.consumed
		s.consumed = 0
		return grant
	}
	return 0
}

// writeErrorLocked reports why Write cannot accept more data. The caller must
// hold s.mu.
func (s *session) writeErrorLocked() error {
	if s.localClosed || s.peerFin {
		return ErrClosed
	}
	return s.failed
}

// Write implements net.Conn. It copies p into the pending frame while the peer
// grants credit, publishes full frames (and lone writes below
// writeCoalesceThreshold) synchronously, and returns once all of p has been
// accepted. Accepted bytes still in the pending frame are flushed by the next
// full frame, by a Read that is about to block, by writeFlushDelay, or by
// Close before FIN; a publish failure is reported by the call that flushes the
// frame and through the error handler.
func (s *session) Write(p []byte) (int, error) {
	total := 0
	for len(p) > 0 {
		s.mu.Lock()
		if err := s.writeErrorLocked(); err != nil {
			s.mu.Unlock()
			return total, err
		}
		if s.credit == 0 {
			pending := len(s.wbuf) > frameHeaderSize
			deadline := s.writeDeadline
			if !pending && !deadline.IsZero() && !time.Now().Before(deadline) {
				s.mu.Unlock()
				return total, os.ErrDeadlineExceeded
			}
			if pending {
				s.mu.Unlock()
				if err := s.flushPending(); err != nil {
					return total, err
				}
				continue
			}
			waitLocked(s.writeCond, deadline)
			s.mu.Unlock()
			continue
		}

		pending := len(s.wbuf) - frameHeaderSize
		n := min(len(p), s.chunk-pending)
		if uint64(n) > s.credit { //nolint:gosec // n is in [1, s.chunk] and s.chunk is validated to [1, 16 MiB].
			// n is capped at s.chunk (<= 16 MiB) just above, so the narrowed
			// credit fits in int on every supported platform.
			n = int(s.credit) //nolint:gosec // s.credit < n <= s.chunk <= 16 MiB.
		}
		coalesce := pending > 0 || len(p) >= writeCoalesceThreshold
		s.wbuf = append(s.wbuf, p[:n]...)
		s.credit -= uint64(n) //nolint:gosec // n is in [1, s.chunk] and s.chunk is validated to [1, 16 MiB].
		total += n
		p = p[n:]
		full := len(s.wbuf)-frameHeaderSize == s.chunk
		if coalesce && !full {
			if pending == 0 {
				s.armFlushTimerLocked()
			}
			// Wake a Read blocked on this session so it can flush the pending
			// frame before sleeping again instead of waiting for the timer.
			s.readCond.Broadcast()
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()
		if err := s.flushPending(); err != nil {
			return total, err
		}
	}
	return total, nil
}

// armFlushTimerLocked schedules the pending-frame timer. The caller must hold
// s.mu.
func (s *session) armFlushTimerLocked() {
	if s.flushTimer == nil {
		s.flushTimer = time.AfterFunc(writeFlushDelay, s.onFlushTimer)
		return
	}
	s.flushTimer.Reset(writeFlushDelay)
}

// onFlushTimer publishes pending bytes that no write, read, or close flushed.
func (s *session) onFlushTimer() {
	s.mu.Lock()
	idle := s.terminated || s.failed != nil || len(s.wbuf) <= frameHeaderSize
	s.mu.Unlock()
	if idle {
		return
	}
	_ = s.flushPending()
}

// flushPending publishes all pending payload as one DATA frame, serialized
// with every other data frame and with FIN.
func (s *session) flushPending() error {
	s.sendMu.Lock()
	defer s.sendMu.Unlock()
	return s.flushPendingLocked()
}

// flushPendingLocked publishes the pending payload as one DATA frame while
// sendMu is held, so the frame cannot overtake an earlier publish or fall
// behind FIN. The buffer is reused through wspare, which keeps steady-state
// streaming free of per-frame allocations.
func (s *session) flushPendingLocked() error {
	s.mu.Lock()
	if len(s.wbuf) <= frameHeaderSize || s.terminated || s.failed != nil {
		if s.wbuf != nil {
			s.wbuf = s.wbuf[:frameHeaderSize]
		}
		err := s.failed
		s.mu.Unlock()
		return err
	}
	seq := s.sseq
	s.sseq++
	buf := s.wbuf
	buf[0] = msgData
	binary.BigEndian.PutUint64(buf[1:frameHeaderSize], seq)
	if s.wspare != nil {
		s.wbuf = s.wspare
		s.wspare = nil
	} else {
		s.wbuf = make([]byte, frameHeaderSize)
	}
	s.mu.Unlock()

	err := s.nc.Publish(s.dataSubject(), buf)
	if err != nil {
		err = publishError(err)
		s.fail(err)
	}

	s.mu.Lock()
	if s.failed == nil && !s.terminated && s.wspare == nil {
		s.wspare = buf[:frameHeaderSize]
	}
	s.mu.Unlock()
	return err
}

// Close implements net.Conn. It is idempotent. The first call stops further
// I/O, publishes any pending data frame before a FIN frame, and releases the
// session's subscriptions and timers. It never closes the shared NATS
// connection.
func (s *session) Close() error {
	s.mu.Lock()
	if s.localClosed {
		s.mu.Unlock()
		return nil
	}
	// Mark the session closed first so a Write blocked on credit wakes up and
	// releases the send lock; otherwise waiting for sendMu below could
	// deadlock.
	s.localClosed = true
	s.notifyLocked()
	s.mu.Unlock()

	s.sendMu.Lock()
	flushErr := s.flushPendingLocked()
	s.mu.Lock()
	sendFin := flushErr == nil && s.established.Load() && !s.finSent && s.failed == nil
	var seq uint64
	if sendFin {
		s.finSent = true
		seq = s.sseq
		s.sseq++
	}
	s.mu.Unlock()
	if sendFin {
		// FIN consumes a sequence number so a trailing frame after FIN is still
		// detectable as a gap. The peer may already be gone, so Close does not
		// fail; a publish error is still reported so a broken NATS connection
		// does not hide the lost FIN.
		if err := s.nc.Publish(s.dataSubject(), newFinFrame(seq)); err != nil {
			s.report(publishError(err))
		}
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
