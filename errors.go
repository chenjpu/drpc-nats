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
	"net"
	"sync/atomic"
)

// Errors returned by the package. Errors returned from I/O on a session wrap
// one of these where noted, so callers can test them with [errors.Is].
var (
	// ErrClosed reports that a session was closed locally, its underlying NATS
	// connection was closed, drained, or lost connectivity (entered
	// reconnecting), one of its NATS subscriptions was closed, or the peer sent
	// FIN before the operation completed. It wraps [net.ErrClosed], so callers
	// can match either sentinel with [errors.Is]. A Read that has consumed every
	// byte before a peer's FIN returns [io.EOF] instead.
	ErrClosed = fmt.Errorf("drpcnats: session closed: %w", net.ErrClosed)

	// ErrProtocol reports a malformed frame, a sequence mismatch, a control
	// frame that violates the flow-control window, or a frame that is invalid
	// in the current state. The session that detected it is failed.
	ErrProtocol = errors.New("drpcnats: protocol error")

	// ErrRefused reports that a server refused to open a session. Dial wraps
	// it with the reason sent by the server.
	ErrRefused = errors.New("drpcnats: session refused")

	// ErrIdleTimeout reports that a session saw no traffic from its peer for
	// longer than the negotiated idle timeout. It is reported by background
	// watchers through [WithErrorHandler] and as the error of pending I/O.
	ErrIdleTimeout = errors.New("drpcnats: session idle timeout")

	// ErrSlowConsumer reports that NATS dropped messages for a session's data
	// or control subscription because its consumer could not keep up. It is
	// reported through [WithErrorHandler] and as the error of pending I/O.
	ErrSlowConsumer = errors.New("drpcnats: NATS slow consumer")
)

// protocolErrorf builds an error that wraps ErrProtocol.
func protocolErrorf(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrProtocol, fmt.Sprintf(format, args...))
}

// publishError wraps a NATS publish failure. The NATS error is preserved for
// errors.Is checks such as [nats.ErrConnectionClosed].
func publishError(err error) error {
	return fmt.Errorf("drpcnats: publish: %w", err)
}

// refuseError builds the error Dial returns when the server refuses a session.
func refuseError(code refuseCode, reason string) error {
	return fmt.Errorf("%w (%s): %s", ErrRefused, code, reason)
}

// errorHandlerPanics counts panics recovered from WithErrorHandler callbacks.
// It is unexported and read only by tests: the package keeps no metrics
// surface, but the tests assert that the callback panicked and was contained.
var errorHandlerPanics atomic.Uint64

// reportError delivers err to a user error handler. Panics raised by the
// handler are recovered at this boundary so a faulty callback cannot unwind
// into a NATS dispatcher goroutine or a session timer and take down the
// process. Only the callback is guarded; library panics outside it are not
// swallowed.
func reportError(fn func(error), err error) {
	if fn == nil || err == nil {
		return
	}
	defer func() {
		if recover() != nil {
			errorHandlerPanics.Add(1)
		}
	}()
	fn(err)
}
