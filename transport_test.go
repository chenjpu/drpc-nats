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
	"net"
	"os"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
)

// patternBytes returns size deterministic bytes so a misplaced chunk is easy
// to spot in a diff.
func patternBytes(size int) []byte {
	out := make([]byte, size)
	for i := range out {
		out[i] = byte(i*31 + 7)
	}
	return out
}

// writeAll writes payload to conn from a goroutine and reports the error.
func writeAll(conn interface{ Write([]byte) (int, error) }, payload []byte) <-chan error {
	ch := make(chan error, 1)
	go func() {
		_, err := conn.Write(payload)
		ch <- err
	}()
	return ch
}

// TestRoundTrip transfers payloads in both directions and checks every byte.
func TestRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		size int
		opts []drpcnats.Option
	}{
		{"one byte", 1, nil},
		{"exact chunk", 1024, []drpcnats.Option{drpcnats.WithChunkSize(1024)}},
		{"chunk plus one", 1025, []drpcnats.Option{drpcnats.WithChunkSize(1024)}},
		{"small window", 512 << 10, []drpcnats.Option{drpcnats.WithChunkSize(1024), drpcnats.WithWindow(4096)}},
		{"large default window", 2 << 20, nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, nil)
			client, server := e.pair(defaultService, tc.opts, tc.opts)
			payload := patternBytes(tc.size)

			for _, dir := range []struct {
				name   string
				writer interface{ Write([]byte) (int, error) }
				reader io.Reader
			}{
				{"client to server", client, server},
				{"server to client", server, client},
			} {
				errCh := writeAll(dir.writer, payload)
				got := make([]byte, tc.size)
				if _, err := io.ReadFull(dir.reader, got); err != nil {
					t.Fatalf("%s: ReadFull: %v", dir.name, err)
				}
				if err := <-errCh; err != nil {
					t.Fatalf("%s: Write: %v", dir.name, err)
				}
				if !bytes.Equal(got, payload) {
					t.Fatalf("%s: payload mismatch", dir.name)
				}
			}
		})
	}
}

// TestCloseDrainsPeerBuffer checks that data published before FIN is still
// readable after the peer closes, and that only then does Read report EOF.
func TestCloseDrainsPeerBuffer(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.pair(defaultService,
		[]drpcnats.Option{drpcnats.WithChunkSize(512), drpcnats.WithWindow(2048)},
		[]drpcnats.Option{drpcnats.WithChunkSize(512), drpcnats.WithWindow(2048)})
	payload := patternBytes(64 << 10)

	done := make(chan error, 1)
	go func() {
		if _, err := server.Write(payload); err != nil {
			done <- err
			return
		}
		done <- server.Close()
	}()

	// Let the server finish writing and closing before reading anything, so
	// the client's buffer holds data when FIN arrives.
	time.Sleep(50 * time.Millisecond)

	got, err := io.ReadAll(client)
	if err != nil {
		t.Fatalf("ReadAll: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatalf("server write/close: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, want %d matching bytes", len(got), len(payload))
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, io.EOF) {
		t.Fatalf("Read after EOF = %v, want io.EOF", err)
	}
	// The peer closed its end, so our write direction is finished as well.
	if _, err := client.Write([]byte("x")); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("Write after peer FIN = %v, want ErrClosed", err)
	}
}

// TestCloseIsIdempotentAndUnblocks checks that Close returns nil every time,
// fails later I/O with ErrClosed, and wakes a blocked Read.
func TestCloseIsIdempotentAndUnblocks(t *testing.T) {
	if !errors.Is(drpcnats.ErrClosed, net.ErrClosed) {
		t.Fatalf("ErrClosed = %v, want it to wrap net.ErrClosed", drpcnats.ErrClosed)
	}
	e := newEnv(t, nil)
	client, server := e.defaultPair()

	readErr := make(chan error, 1)
	go func() {
		_, err := server.Read(make([]byte, 8))
		readErr <- err
	}()
	time.Sleep(20 * time.Millisecond)

	if err := client.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := client.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if _, err := client.Read(make([]byte, 1)); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("Read after Close = %v, want ErrClosed", err)
	}
	if _, err := client.Write([]byte("x")); !errors.Is(err, drpcnats.ErrClosed) {
		t.Fatalf("Write after Close = %v, want ErrClosed", err)
	}
	// The server sees FIN and reports EOF, not an error.
	select {
	case err := <-readErr:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("server Read after client Close = %v, want io.EOF", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("server Read did not return after client Close")
	}
}

// TestCloseUnblocksWriter checks that Close releases a Write waiting for
// credit instead of deadlocking on the send lock.
func TestCloseUnblocksWriter(t *testing.T) {
	e := newEnv(t, nil)
	client, _ := e.pair(defaultService,
		[]drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(16)},
		[]drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(16)})

	writeErr := make(chan error, 1)
	go func() {
		n, err := client.Write(make([]byte, 64))
		if n != 16 {
			err = errors.New("unexpected partial write")
		}
		writeErr <- err
	}()
	time.Sleep(50 * time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- client.Close() }()
	select {
	case err := <-writeErr:
		if !errors.Is(err, drpcnats.ErrClosed) {
			t.Fatalf("blocked Write after Close = %v, want ErrClosed", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Write stayed blocked after Close")
	}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Close stayed blocked behind Write")
	}
}

// TestReadDeadline covers expiry, clearing, and extending a blocked Read.
func TestReadDeadline(t *testing.T) {
	e := newEnv(t, nil)
	client, server := e.defaultPair()
	buf := make([]byte, 8)

	if err := client.SetReadDeadline(time.Now().Add(-time.Second)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := client.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read with expired deadline = %v, want os.ErrDeadlineExceeded", err)
	}

	start := time.Now()
	if err := client.SetReadDeadline(time.Now().Add(30 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	if _, err := client.Read(buf); !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Read with short deadline = %v, want os.ErrDeadlineExceeded", err)
	}
	if elapsed := time.Since(start); elapsed < 20*time.Millisecond {
		t.Fatalf("Read returned after %v, want the deadline to be honoured", elapsed)
	}

	// A deadline can be extended while a Read is blocked; the blocked Read must
	// wake up, observe the new deadline, and then receive data.
	if err := client.SetReadDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatalf("SetReadDeadline: %v", err)
	}
	type result struct {
		n   int
		err error
	}
	readCh := make(chan result, 1)
	go func() {
		n, err := client.Read(buf)
		readCh <- result{n, err}
	}()
	time.Sleep(10 * time.Millisecond)
	if err := client.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("SetReadDeadline extend: %v", err)
	}
	time.Sleep(10 * time.Millisecond)
	if _, err := server.Write([]byte("ping")); err != nil {
		t.Fatalf("server Write: %v", err)
	}
	select {
	case res := <-readCh:
		if res.err != nil || string(buf[:res.n]) != "ping" {
			t.Fatalf("extended Read = %q, %v; want ping, nil", buf[:res.n], res.err)
		}
	case <-time.After(testTimeout):
		t.Fatal("Read did not return after deadline extension and write")
	}

	// Clearing the deadline restores blocking behaviour.
	if err := client.SetReadDeadline(time.Time{}); err != nil {
		t.Fatalf("clear deadline: %v", err)
	}
	if _, err := server.Write([]byte("pong")); err != nil {
		t.Fatalf("server Write: %v", err)
	}
	if _, err := io.ReadFull(client, buf[:4]); err != nil || string(buf[:4]) != "pong" {
		t.Fatalf("Read after clearing deadline = %q, %v; want pong, nil", buf[:4], err)
	}
}

// TestWriteDeadline checks that a Write blocked on credit times out with the
// bytes already published reported, and that clearing the deadline lets the
// remaining bytes through once credit arrives.
func TestWriteDeadline(t *testing.T) {
	e := newEnv(t, nil)
	opts := []drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(32)}
	client, server := e.pair(defaultService, opts, opts)

	payload := patternBytes(64)
	if err := client.SetWriteDeadline(time.Now().Add(40 * time.Millisecond)); err != nil {
		t.Fatalf("SetWriteDeadline: %v", err)
	}
	n, err := client.Write(payload)
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write = %d, %v; want partial write with os.ErrDeadlineExceeded", n, err)
	}
	if n != 32 {
		t.Fatalf("Write published %d bytes before timing out, want 32 (the window)", n)
	}

	if err := client.SetWriteDeadline(time.Time{}); err != nil {
		t.Fatalf("clear write deadline: %v", err)
	}
	// Reading drains the server's buffer and grants fresh credit.
	first := make([]byte, 32)
	if _, err := io.ReadFull(server, first); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	restErr := writeAll(client, payload[32:])
	second := make([]byte, 32)
	if _, err := io.ReadFull(server, second); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	if err := <-restErr; err != nil {
		t.Fatalf("client Write remaining: %v", err)
	}
	if !bytes.Equal(first, payload[:32]) || !bytes.Equal(second, payload[32:]) {
		t.Fatal("payload mismatch across write deadline")
	}
}

// TestSmallReadsGrantCredit checks that reading one byte at a time still
// returns credit promptly enough for a much larger write to complete.
func TestSmallReadsGrantCredit(t *testing.T) {
	e := newEnv(t, nil)
	opts := []drpcnats.Option{drpcnats.WithChunkSize(16), drpcnats.WithWindow(64)}
	client, server := e.pair(defaultService, opts, opts)
	payload := patternBytes(4 << 10)

	writeErr := writeAll(client, payload)
	got := make([]byte, 0, len(payload))
	one := make([]byte, 1)
	for len(got) < len(payload) {
		n, err := server.Read(one)
		if err != nil {
			t.Fatalf("server Read at %d: %v", len(got), err)
		}
		got = append(got, one[:n]...)
		if len(got)%64 == 0 {
			time.Sleep(time.Millisecond)
		}
	}
	if err := <-writeErr; err != nil {
		t.Fatalf("client Write: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("payload mismatch with one-byte reads")
	}
}

// TestConcurrentFullDuplex has both sides write and read large payloads at the
// same time over a small window.
func TestConcurrentFullDuplex(t *testing.T) {
	e := newEnv(t, nil)
	opts := []drpcnats.Option{drpcnats.WithChunkSize(1000), drpcnats.WithWindow(3000)}
	client, server := e.pair(defaultService, opts, opts)

	const size = 256 << 10
	c2s := patternBytes(size)
	s2c := patternBytes(size)
	for i := range s2c {
		s2c[i] ^= 0x5a
	}

	// Writers and readers run concurrently in both directions.
	writers := map[string]chan error{
		"client write": make(chan error, 1),
		"server write": make(chan error, 1),
	}
	readers := map[string]chan error{
		"server read": make(chan error, 1),
		"client read": make(chan error, 1),
	}
	go func() {
		_, err := client.Write(c2s)
		writers["client write"] <- err
	}()
	go func() {
		_, err := server.Write(s2c)
		writers["server write"] <- err
	}()
	gotAtServer := make([]byte, size)
	gotAtClient := make([]byte, size)
	go func() {
		_, err := io.ReadFull(server, gotAtServer)
		readers["server read"] <- err
	}()
	go func() {
		_, err := io.ReadFull(client, gotAtClient)
		readers["client read"] <- err
	}()

	wait := func(chans map[string]chan error) {
		t.Helper()
		for name, ch := range chans {
			select {
			case err := <-ch:
				if err != nil {
					t.Fatalf("%s: %v", name, err)
				}
			case <-time.After(testTimeout):
				t.Fatalf("%s timed out", name)
			}
		}
	}
	wait(readers)
	wait(writers)
	if !bytes.Equal(gotAtServer, c2s) {
		t.Fatal("client to server payload mismatch")
	}
	if !bytes.Equal(gotAtClient, s2c) {
		t.Fatal("server to client payload mismatch")
	}
}
