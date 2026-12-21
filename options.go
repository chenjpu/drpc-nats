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
	"fmt"
	"math"
	"strings"
	"time"
)

// Defaults and bounds for session options.
const (
	// DefaultPrefix is the subject prefix used when WithPrefix is not given.
	DefaultPrefix = "drpc"
	// DefaultChunkSize is the largest payload carried by one data message.
	DefaultChunkSize = 64 << 10
	// DefaultWindow is the per-direction receive window in bytes.
	DefaultWindow = 4 << 20
	// DefaultMaxSessions bounds concurrently open sessions on a listener.
	DefaultMaxSessions = 1024
	// DefaultAcceptBacklog bounds accepted-but-not-yet-Accepted sessions.
	DefaultAcceptBacklog = 64
	// DefaultHandshakeTimeout bounds Dial's open/accept exchange.
	DefaultHandshakeTimeout = 5 * time.Second
	// DefaultHeartbeatInterval is how often a client pings an idle session.
	DefaultHeartbeatInterval = 20 * time.Second
	// DefaultSessionIdleTimeout is how long a session may go without inbound
	// traffic before it is failed.
	DefaultSessionIdleTimeout = 60 * time.Second

	maxChunkSize  = 16 << 20
	maxWindowSize = 1 << 30
	// maxTimeout rejects absurdly large timeout options before they reach
	// deadline arithmetic, where adding them to time.Now could overflow.
	maxTimeout = time.Duration(math.MaxInt64) / time.Millisecond * time.Millisecond
)

// config is the resolved set of options for a listener or dialer.
type config struct {
	prefix           string
	chunkSize        int
	window           int
	maxSessions      int
	acceptBacklog    int
	handshakeTimeout time.Duration
	heartbeat        time.Duration
	idleTimeout      time.Duration
	queueGroup       string
	onError          func(error)
}

func defaultConfig() config {
	return config{
		prefix:           DefaultPrefix,
		chunkSize:        DefaultChunkSize,
		window:           DefaultWindow,
		maxSessions:      DefaultMaxSessions,
		acceptBacklog:    DefaultAcceptBacklog,
		handshakeTimeout: DefaultHandshakeTimeout,
		heartbeat:        DefaultHeartbeatInterval,
		idleTimeout:      DefaultSessionIdleTimeout,
	}
}

// Option configures a listener or dialer. The same options are accepted by
// [Listen] and [Dial]; options that only apply to one side are documented.
type Option func(*config)

// WithPrefix sets the subject prefix. The default is [DefaultPrefix]. The
// prefix is one or more dot-separated tokens of ASCII letters, digits, '_' and
// '-'. The subject namespace is documented on the package.
func WithPrefix(prefix string) Option {
	return func(c *config) { c.prefix = prefix }
}

// WithChunkSize sets the largest payload, in bytes, carried by one NATS data
// message. The default is [DefaultChunkSize]. The value is an upper bound: a
// session clamps it to what the NATS server's maximum payload allows and to
// what the peer proposes during the handshake.
func WithChunkSize(bytes int) Option {
	return func(c *config) { c.chunkSize = bytes }
}

// WithWindow sets the per-direction receive window in bytes. The default is
// [DefaultWindow]. A peer may have at most this many unread bytes buffered at
// the receiver; the receiver grants more credit as the application reads.
func WithWindow(bytes int) Option {
	return func(c *config) { c.window = bytes }
}

// WithMaxSessions bounds concurrently open sessions on a listener, including
// sessions being set up and sessions waiting in the accept backlog. The
// default is [DefaultMaxSessions]. Additional opens are refused with a busy
// reason.
func WithMaxSessions(n int) Option {
	return func(c *config) { c.maxSessions = n }
}

// WithAcceptBacklog bounds how many sessions may be fully established but not
// yet returned by [net.Listener.Accept]. The default is
// [DefaultAcceptBacklog]. Opens beyond the backlog are refused until Accept
// drains it.
func WithAcceptBacklog(n int) Option {
	return func(c *config) { c.acceptBacklog = n }
}

// WithHandshakeTimeout bounds the open/accept exchange in [Dial]. The default
// is [DefaultHandshakeTimeout].
func WithHandshakeTimeout(d time.Duration) Option {
	return func(c *config) { c.handshakeTimeout = d }
}

// WithHeartbeatInterval sets how often a client sends a control ping when a
// session is idle. The default is [DefaultHeartbeatInterval]. Both the
// heartbeat interval and the idle timeout must be positive, with the heartbeat
// strictly shorter than the idle timeout; setting both to zero disables
// liveness checking on both sides.
func WithHeartbeatInterval(d time.Duration) Option {
	return func(c *config) { c.heartbeat = d }
}

// WithSessionIdleTimeout sets how long a session may receive no data or
// control traffic before it fails with [ErrIdleTimeout]. The default is
// [DefaultSessionIdleTimeout]. A server reaps sessions that stop pinging; a
// client fails when its pings stop being answered. See
// [WithHeartbeatInterval] for the allowed combinations.
func WithSessionIdleTimeout(d time.Duration) Option {
	return func(c *config) { c.idleTimeout = d }
}

// WithQueueGroup sets the NATS queue group that a listener uses on the open
// subject. The default is the service name. Multiple listeners of the same
// service and queue group share incoming session opens: each open is delivered
// to exactly one of them.
func WithQueueGroup(queue string) Option {
	return func(c *config) { c.queueGroup = queue }
}

// WithErrorHandler registers a callback for background session failures and
// malformed handshake messages that no caller is waiting on. It is called from
// NATS client goroutines and from session watchers, so it must not block. Errors
// returned by [Dial] and I/O errors on a [net.Conn] are not reported here. A
// panic raised by fn is recovered at the callback boundary so a faulty handler
// cannot unwind into a NATS goroutine; panics outside the callback are not
// swallowed.
func WithErrorHandler(fn func(error)) Option {
	return func(c *config) { c.onError = fn }
}

func resolveConfig(opts []Option) config {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return cfg
}

// validate checks options that do not depend on the NATS connection.
func (c config) validate() error {
	if err := validatePrefix(c.prefix); err != nil {
		return err
	}
	if c.chunkSize < 1 || c.chunkSize > maxChunkSize {
		return fmt.Errorf("drpcnats: chunk size %d out of range [1, %d]", c.chunkSize, maxChunkSize)
	}
	if c.window < 1 || c.window > maxWindowSize {
		return fmt.Errorf("drpcnats: window %d out of range [1, %d]", c.window, maxWindowSize)
	}
	if c.maxSessions < 1 {
		return fmt.Errorf("drpcnats: max sessions %d must be positive", c.maxSessions)
	}
	if c.acceptBacklog < 1 {
		return fmt.Errorf("drpcnats: accept backlog %d must be positive", c.acceptBacklog)
	}
	if c.handshakeTimeout <= 0 {
		return fmt.Errorf("drpcnats: handshake timeout %v must be positive", c.handshakeTimeout)
	}
	if c.handshakeTimeout > maxTimeout {
		return fmt.Errorf("drpcnats: handshake timeout %v exceeds maximum %v", c.handshakeTimeout, maxTimeout)
	}
	if err := c.validateLiveness(); err != nil {
		return err
	}
	if c.queueGroup != "" {
		if err := validateQueueGroup(c.queueGroup); err != nil {
			return err
		}
	}
	return nil
}

// validateLiveness checks the heartbeat and idle timeout, which are only
// meaningful together: both off, or both on with the heartbeat strictly
// shorter so a live peer can answer before the idle timer fires.
func (c config) validateLiveness() error {
	if c.heartbeat < 0 || c.idleTimeout < 0 {
		return errors.New("drpcnats: heartbeat and idle timeout must not be negative")
	}
	if c.heartbeat > maxTimeout || c.idleTimeout > maxTimeout {
		return fmt.Errorf("drpcnats: heartbeat and idle timeout must not exceed %v", maxTimeout)
	}
	if (c.heartbeat == 0) != (c.idleTimeout == 0) {
		return errors.New("drpcnats: heartbeat and idle timeout must both be zero or both positive")
	}
	if c.heartbeat > 0 && c.heartbeat >= c.idleTimeout {
		return fmt.Errorf("drpcnats: heartbeat %v must be shorter than idle timeout %v", c.heartbeat, c.idleTimeout)
	}
	return nil
}

// effectiveChunk clamps the configured chunk size to the NATS maximum payload.
func (c config) effectiveChunk(maxPayload int64) (int, error) {
	if maxPayload <= 0 {
		return 0, errors.New("drpcnats: NATS connection reported no maximum payload; is it connected?")
	}
	available := maxPayload - frameHeaderSize
	if available < 1 {
		return 0, fmt.Errorf("drpcnats: NATS maximum payload %d leaves no room for a chunk", maxPayload)
	}
	chunk := c.chunkSize
	if int64(chunk) > available {
		chunk = int(available)
	}
	return chunk, nil
}

// validateService checks that service is a single NATS subject token.
func validateService(service string) error {
	if err := validateToken(service); err != nil {
		return fmt.Errorf("drpcnats: service %q is not a valid subject token: must be non-empty ASCII letters, digits, '_' or '-'", service)
	}
	return nil
}

// validatePrefix checks that prefix is one or more dot-separated tokens.
func validatePrefix(prefix string) error {
	if prefix == "" {
		return errors.New("drpcnats: prefix must not be empty")
	}
	for _, token := range strings.Split(prefix, ".") {
		if err := validateToken(token); err != nil {
			return fmt.Errorf("drpcnats: prefix %q is not a valid subject prefix: each dot-separated token must be non-empty ASCII letters, digits, '_' or '-'", prefix)
		}
	}
	return nil
}

// validateQueueGroup checks the characters nats accepts in a queue group name
// as used by this package: no whitespace and no wildcard tokens.
func validateQueueGroup(queue string) error {
	if queue == "" {
		return errors.New("drpcnats: queue group must not be empty")
	}
	for _, r := range queue {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.', r == '_', r == '-':
		default:
			return fmt.Errorf("drpcnats: queue group %q contains an invalid character; allowed are ASCII letters, digits, '.', '_' and '-'", queue)
		}
	}
	return nil
}

// validateToken accepts the conservative subject-token alphabet this package
// derives subjects from. It rejects dots, wildcards and whitespace so derived
// subjects cannot cross token boundaries.
func validateToken(token string) error {
	if token == "" {
		return errors.New("empty token")
	}
	for _, r := range token {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '_', r == '-':
		default:
			return errors.New("invalid character")
		}
	}
	return nil
}
