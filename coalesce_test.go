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
	"bytes"
	"errors"
	"io"
	"os"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
)

// TestCoalescedWriteFlushesOnTimer checks that a large Write accepted into the
// pending frame reaches the peer without the writer calling Read or Close,
// through the flush timer alone.
func TestCoalescedWriteFlushesOnTimer(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.pair(defaultService,
		[]drpcnats.Option{drpcnats.WithChunkSize(64 << 10)},
		[]drpcnats.Option{drpcnats.WithChunkSize(64 << 10)})
	payload := patternBytes(8 << 10)

	if _, err := client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	got := make([]byte, len(payload))
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(server, got)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("server ReadFull: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("coalesced write was not flushed by the timer")
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("payload mismatch after timer flush")
	}
}

// TestCoalescedWriteFlushesBeforeClose checks that Close publishes bytes still
// waiting in the pending frame before FIN, so the peer reads all of them and
// then EOF.
func TestCoalescedWriteFlushesBeforeClose(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.defaultPair()
	payload := patternBytes(8 << 10)

	if _, err := client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	got, err := io.ReadAll(server)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, want %d matching bytes", len(got), len(payload))
	}
}

// TestCoalescedWriteFlushedBeforeRead checks that a request written into the
// pending frame is published before Read blocks, so a request/response exchange
// completes even when the writer never waits for the flush timer.
func TestCoalescedWriteFlushedBeforeRead(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.defaultPair()
	request := patternBytes(4 << 10)
	response := patternBytes(2 << 10)

	go func() {
		buf := make([]byte, len(request))
		if _, err := io.ReadFull(server, buf); err != nil {
			return
		}
		_, _ = server.Write(response)
	}()
	if _, err := client.Write(request); err != nil {
		t.Fatalf("client Write: %v", err)
	}
	got := make([]byte, len(response))
	done := make(chan error, 1)
	go func() {
		_, err := io.ReadFull(client, got)
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("client ReadFull: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("request/response stalled with pending output")
	}
	if !bytes.Equal(got, response) {
		t.Fatal("response mismatch")
	}
}

// TestConcurrentWrites checks that simultaneous large Writes from two
// goroutines are both delivered intact and never interleaved inside one call.
func TestConcurrentWrites(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.defaultPair()
	first := patternBytes(4 << 10)
	second := patternBytes(4 << 10)
	for i := range second {
		second[i] ^= 0xff
	}

	writeErr := make(chan error, 2)
	go func() {
		_, err := client.Write(first)
		writeErr <- err
	}()
	go func() {
		_, err := client.Write(second)
		writeErr <- err
	}()
	got := make([]byte, len(first)+len(second))
	if _, err := io.ReadFull(server, got); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	for range 2 {
		if err := <-writeErr; err != nil {
			t.Fatalf("concurrent Write: %v", err)
		}
	}
	if !bytes.Equal(got, append(append([]byte(nil), first...), second...)) &&
		!bytes.Equal(got, append(append([]byte(nil), second...), first...)) {
		t.Fatal("concurrent writes interleaved or corrupted")
	}
}

// TestWriteDeadlineFlushesPartialFrame checks that when a large Write runs out
// of credit part way through a frame, the partial frame is published before the
// Write blocks, and a later deadline expiry reports only bytes actually
// accepted while the peer can read them all.
func TestWriteDeadlineFlushesPartialFrame(t *testing.T) {
	e := newEnv(t, nil)
	opts := []drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(40)}
	client, server := e.pair(defaultService, opts, opts)
	payload := patternBytes(100)

	if err := client.SetWriteDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	n, err := client.Write(payload)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write = %d, %v; want os.ErrDeadlineExceeded", n, err)
	}
	if n != 40 {
		t.Fatalf("Write accepted %d bytes before timing out, want 40 (the window)", n)
	}
	if err := client.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("clear write deadline: %v", err)
	}

	// The peer must be able to read all 40 accepted bytes, including the
	// 8-byte partial frame that was pending when credit ran out.
	first := make([]byte, 40)
	if _, err := io.ReadFull(server, first); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	if !bytes.Equal(first, payload[:40]) {
		t.Fatal("first 40 bytes mismatch")
	}
	restErr := writeAll(client, payload[40:])
	rest := make([]byte, 60)
	if _, err := io.ReadFull(server, rest); err != nil {
		t.Fatalf("server ReadFull rest: %v", err)
	}
	if err := <-restErr; err != nil {
		t.Fatalf("client Write rest: %v", err)
	}
	if !bytes.Equal(rest, payload[40:]) {
		t.Fatal("remaining 60 bytes mismatch")
	}
}
