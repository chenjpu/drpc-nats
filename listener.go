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

// Listener is a NATS transport listener. It implements [net.Listener], so it
// plugs directly into drpcserver.Serve, and adds drain controls that stop new
// sessions from being routed to this listener without closing the sessions it
// already has.
type Listener interface {
	net.Listener

	// StopAccepting unsubscribes from the open subject, taking the listener
	// out of its NATS queue group so no new sessions are routed to it.
	// Existing sessions, including established sessions not yet returned by
	// Accept, continue to work. StopAccepting is idempotent and returns
	// [ErrClosed] after Close or after the listener shut down because its NATS
	// connection died or its open subscription was closed or became a slow
	// consumer.
	StopAccepting() error

	// ResumeAccepting puts a listener stopped by StopAccepting back into its
	// queue group and waits until the open subscription is active. It is a
	// no-op on a listener that is already accepting and returns [ErrClosed]
	// after Close or after the listener shut down on its own.
	ResumeAccepting() error
}

// openSubscription is one queue subscription to the open subject together with
// the watcher that tears the listener down if the subscription dies
// unexpectedly. stop is closed before an intentional Unsubscribe so the
// resulting SubscriptionClosed event is ignored; done closes when the watcher
// has exited.
type openSubscription struct {
	sub  *nats.Subscription
	stop chan struct{}
	done chan struct{}
}

// listener accepts sessions opened on the NATS open subject. It implements
// Listener (and therefore net.Listener), so it plugs directly into
// drpcserver.Serve.
type listener struct {
	nc          *nats.Conn
	cfg         config
	service     string
	openSubject string
	queueGroup  string
	chunkSize   int

	acceptWake chan struct{}
	closeCh    chan struct{}

	// ctlMu serializes changes to the open subscription made by StopAccepting,
	// ResumeAccepting, and Close. It is always taken before mu.
	ctlMu sync.Mutex

	// connStop, connWatchDone, and shutdownDone belong to the watcher that
	// closes the listener when the borrowed NATS connection is closed. They are
	// created by Listen and never replaced.
	connStop      chan struct{}
	connStopOnce  sync.Once
	connWatchDone chan struct{}
	shutdownDone  chan struct{}

	mu       sync.Mutex
	closed   bool
	draining bool
	active   int
	sessions map[*session]struct{}
	accepted map[*session]bool
	acceptQ  []*session
	open     *openSubscription
}

// Listen subscribes to session opens for service on nc and returns a
// [Listener] whose connections are NATS sessions. The listener borrows nc and
// never closes it.
//
// service is a single NATS subject token; the open subject is
// "<prefix>.<service>". The listener joins a NATS queue group on that subject
// so several listeners of the same service share incoming opens; the queue
// group defaults to service and can be changed with [WithQueueGroup].
//
// StopAccepting takes the listener out of the queue group without disturbing
// its existing sessions, and ResumeAccepting puts it back. Closing the listener
// unsubscribes the open subject and closes every session the listener created,
// accepted or not. The listener also shuts down by itself when nc is closed or
// draining, or when the open subscription is closed or becomes a slow consumer,
// so Accept never stays blocked on a listener that cannot receive opens.
func Listen(nc *nats.Conn, service string, opts ...Option) (Listener, error) {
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
		nc:            nc,
		cfg:           cfg,
		service:       service,
		openSubject:   cfg.prefix + "." + service,
		chunkSize:     chunk,
		acceptWake:    make(chan struct{}, 1),
		closeCh:       make(chan struct{}),
		connStop:      make(chan struct{}),
		connWatchDone: make(chan struct{}),
		shutdownDone:  make(chan struct{}),
		sessions:      make(map[*session]struct{}),
		accepted:      make(map[*session]bool),
	}
	l.queueGroup = cfg.queueGroup
	if l.queueGroup == "" {
		l.queueGroup = service
	}

	// The open subscription must be active on the NATS server before Listen
	// returns, otherwise a Dial that follows immediately could publish OPEN
	// before anyone is listening.
	sub, err := l.subscribeOpen()
	if err != nil {
		return nil, fmt.Errorf("drpcnats: %w", err)
	}
	l.open = &openSubscription{sub: sub, stop: make(chan struct{}), done: make(chan struct{})}
	go l.watchOpen(l.open)
	go l.watchConn()
	return l, nil
}

// subscribeOpen creates the queue subscription on the open subject and waits
// until NATS has activated it, so a Dial issued right after the caller returns
// can see the listener.
func (l *listener) subscribeOpen() (*nats.Subscription, error) {
	sub, err := l.nc.QueueSubscribe(l.openSubject, l.queueGroup, l.onOpen)
	if err != nil {
		return nil, fmt.Errorf("subscribe open subject: %w", err)
	}
	if err := l.nc.FlushTimeout(l.cfg.handshakeTimeout); err != nil {
		_ = sub.Unsubscribe()
		return nil, fmt.Errorf("activate open subscription: %w", err)
	}
	return sub, nil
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
	if l.draining {
		// The open was already in flight when StopAccepting unsubscribed.
		l.mu.Unlock()
		l.refuse(subj.s2c, refuseBusy, "listener is not accepting sessions")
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
	s.established.Store(true)
	s.startTimersLocked()
	s.mu.Unlock()
	go s.watch()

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
	if err := l.nc.Publish(replySubject, encodeRefuse(code, reason)); err != nil {
		l.report(publishError(err))
	}
}

// report passes a background error to the configured handler.
func (l *listener) report(err error) {
	reportError(l.cfg.onError, err)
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

// watchOpen shuts the listener down if its open subscription dies
// unexpectedly: nats.go closes the status channel when the subscription is
// closed and reports a slow consumer once NATS starts dropping opens. An
// intentional unsubscribe by StopAccepting or beginShutdown closes o.stop
// before unsubscribing, so the resulting close event is ignored.
func (l *listener) watchOpen(o *openSubscription) {
	defer close(o.done)
	statuses := o.sub.StatusChanged(nats.SubscriptionClosed, nats.SubscriptionSlowConsumer)
	for {
		select {
		case <-o.stop:
			return
		case status, ok := <-statuses:
			select {
			case <-o.stop:
				return
			default:
			}
			if !ok || status == nats.SubscriptionClosed || status == nats.SubscriptionSlowConsumer {
				// A closed or draining connection kills every session anyway,
				// so fail them with ErrClosed instead of trying to publish FIN
				// on a dead connection. A slow consumer on the open
				// subscription leaves existing sessions healthy, so they are
				// closed gracefully.
				l.beginShutdown(l.nc.IsClosed() || l.nc.IsDraining(), false, o)
				return
			}
		}
	}
}

// watchConn shuts the listener down when the borrowed NATS connection is
// closed (or disconnected without reconnecting), so Accept does not stay
// blocked on a listener that can never receive another open. A connection that
// is merely reconnecting does not close the listener: the open subscription
// carries no in-flight state and nats.go re-subscribes it after a reconnect.
func (l *listener) watchConn() {
	defer close(l.connWatchDone)
	statuses := l.nc.StatusChanged(nats.DISCONNECTED, nats.CLOSED)
	defer l.nc.RemoveStatusListener(statuses)
	if l.nc.IsClosed() {
		l.beginShutdown(true, true, nil)
		return
	}
	for {
		select {
		case <-l.connStop:
			return
		case status, ok := <-statuses:
			if !ok || status == nats.DISCONNECTED || status == nats.CLOSED {
				l.beginShutdown(true, true, nil)
				return
			}
		}
	}
}

// stopConnWatcher wakes the connection watcher at most once.
func (l *listener) stopConnWatcher() {
	l.connStopOnce.Do(func() { close(l.connStop) })
}

// beginShutdown tears the listener down at most once: it marks the listener
// closed, wakes Accept, unsubscribes the open subject, and either fails or
// closes every session the listener created. selfConn and selfOpen identify
// the watcher calling it (nil and false from Close) so a watcher never waits
// for itself to exit. Every caller other than the watchers must wait on
// shutdownDone before assuming teardown has finished.
func (l *listener) beginShutdown(failSessions, selfConn bool, selfOpen *openSubscription) {
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return
	}
	l.closed = true
	close(l.closeCh)
	l.acceptQ = nil
	sessions := make([]*session, 0, len(l.sessions))
	for s := range l.sessions {
		sessions = append(sessions, s)
	}
	o := l.open
	l.open = nil
	if o != nil {
		close(o.stop)
	}
	l.mu.Unlock()

	l.stopConnWatcher()
	if o != nil {
		if o != selfOpen {
			<-o.done
		}
		_ = o.sub.Unsubscribe()
	}
	if !selfConn {
		<-l.connWatchDone
	}
	for _, s := range sessions {
		if failSessions {
			s.fail(ErrClosed)
		} else {
			_ = s.Close()
		}
	}
	close(l.shutdownDone)
}

// isClosed reports whether teardown has started.
func (l *listener) isClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// StopAccepting takes the listener out of its queue group by unsubscribing the
// open subject, so NATS stops routing new session opens to it. Sessions that
// already exist, including established sessions waiting for Accept, are not
// affected. An open already delivered when StopAccepting takes effect is
// refused with a busy reason.
//
// StopAccepting is idempotent and returns [ErrClosed] after Close or after the
// listener shut down because its NATS connection or open subscription died.
func (l *listener) StopAccepting() error {
	l.ctlMu.Lock()
	defer l.ctlMu.Unlock()

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	if l.draining {
		l.mu.Unlock()
		return nil
	}
	l.draining = true
	o := l.open
	l.open = nil
	if o != nil {
		close(o.stop)
	}
	l.mu.Unlock()

	if o != nil {
		<-o.done
		if err := o.sub.Unsubscribe(); err != nil {
			if l.isClosed() {
				return ErrClosed
			}
			return fmt.Errorf("drpcnats: stop accepting: %w", err)
		}
	}
	// Returning before NATS has processed the UNSUB would let an immediately
	// following Dial still be routed here and dropped locally, stalling until
	// the handshake timeout.
	if err := l.nc.FlushTimeout(l.cfg.handshakeTimeout); err != nil {
		if l.isClosed() {
			return ErrClosed
		}
		return fmt.Errorf("drpcnats: stop accepting: %w", err)
	}
	if l.isClosed() {
		return ErrClosed
	}
	return nil
}

// ResumeAccepting rejoins the listener's queue group and waits until the open
// subscription is active, undoing StopAccepting. It is a no-op on a listener
// that is already accepting and returns [ErrClosed] after Close or after the
// listener shut down because its NATS connection or open subscription died.
func (l *listener) ResumeAccepting() error {
	l.ctlMu.Lock()
	defer l.ctlMu.Unlock()

	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		return ErrClosed
	}
	if !l.draining {
		l.mu.Unlock()
		return nil
	}
	l.mu.Unlock()

	sub, err := l.subscribeOpen()
	if err != nil {
		if l.isClosed() {
			return ErrClosed
		}
		return fmt.Errorf("drpcnats: resume accepting: %w", err)
	}

	o := &openSubscription{sub: sub, stop: make(chan struct{}), done: make(chan struct{})}
	l.mu.Lock()
	if l.closed {
		l.mu.Unlock()
		_ = sub.Unsubscribe()
		return ErrClosed
	}
	l.open = o
	l.draining = false
	l.mu.Unlock()
	go l.watchOpen(o)
	return nil
}

// Close closes the listener: it stops accepting opens, unsubscribes the open
// subject, and closes every session the listener created. It is idempotent and
// does not close the borrowed NATS connection. It also works while the listener
// is stopped with StopAccepting.
func (l *listener) Close() error {
	l.ctlMu.Lock()
	defer l.ctlMu.Unlock()
	l.beginShutdown(false, false, nil)
	<-l.shutdownDone
	return nil
}

// Addr returns the listener's service address.
func (l *listener) Addr() net.Addr { return sessionAddr{service: l.service} }
