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
	"fmt"
	"os"
	"testing"

	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/chenjpu/drpc-nats/internal/testgate"
	"go.uber.org/goleak"
)

// TestMain fails the package if any test leaks a goroutine, an in-process NATS
// server, or a retained heap/descriptor handle. Every session must stop its
// watcher goroutine and timers exactly once, and every listener must be closed
// before the test binary exits.
func TestMain(m *testing.M) {
	baseline := testgate.Take()
	code := m.Run()
	if code != 0 {
		os.Exit(code)
	}
	if err := goleak.Find(
		// The NATS client and server keep background goroutines that outlive a
		// single test process by design.
		goleak.IgnoreTopFunction("github.com/nats-io/nats.go.(*Conn).flusher"),
		goleak.IgnoreTopFunction("github.com/nats-io/nats.go.(*Conn).waitForMsgs"),
		goleak.IgnoreTopFunction("github.com/nats-io/nats.go.(*Conn).readLoop"),
		goleak.IgnoreTopFunction("internal/poll.runtime_pollWait"),
		goleak.IgnoreTopFunction("os/signal.signal_recv"),
		goleak.IgnoreTopFunction("os/signal.loop"),
	); err != nil {
		fmt.Fprintf(os.Stderr, "goleak: Errors on successful test run: %v\n", err)
		code = 1
	}
	if err := natstest.CheckClean(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	if err := baseline.Check(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}
