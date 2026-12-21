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
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

// TestWritesCoalesceIntoOneFrame checks that several Writes smaller than the
// negotiated chunk are gathered into a single DATA frame instead of one NATS
// message per Write.
func TestWritesCoalesceIntoOneFrame(t *testing.T) {
	opts := []Option{WithChunkSize(64 << 10), WithWindow(1 << 20)}
	p := newInternalPair(t, opts, opts)

	frames := make(chan []byte, 8)
	sub, err := p.clientNC.Subscribe(p.server.subj.c2s, func(msg *nats.Msg) {
		frames <- append([]byte(nil), msg.Data...)
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := p.clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	const first, rest = 4 << 10, (64 << 10) - (4 << 10)
	payload := bytes.Repeat([]byte("abcd"), (first+rest)/4)
	// The first Write is gathered into the pending frame; the second one finds
	// it pending and completes the 64 KiB chunk, which publishes both pieces as
	// one DATA frame.
	if _, err := p.client.Write(payload[:first]); err != nil {
		t.Fatalf("first Write: %v", err)
	}
	if _, err := p.client.Write(payload[first:]); err != nil {
		t.Fatalf("second Write: %v", err)
	}

	var frame []byte
	select {
	case frame = <-frames:
	case <-time.After(internalTimeout):
		t.Fatal("no DATA frame was published")
	}
	frameType, seq, got, err := parseDataFrame(frame)
	if err != nil {
		t.Fatalf("parseDataFrame: %v", err)
	}
	if frameType != msgData || seq != 0 {
		t.Fatalf("frame = type %#x seq %d, want DATA seq 0", frameType, seq)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("coalesced frame carried %d bytes, want %d", len(got), len(payload))
	}
	select {
	case extra := <-frames:
		t.Fatalf("unexpected extra frame of %d bytes", len(extra))
	case <-time.After(20 * time.Millisecond):
	}

	// The server session must see the same byte stream.
	read := make([]byte, len(payload))
	if _, err := io.ReadFull(p.server, read); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	if !bytes.Equal(read, payload) {
		t.Fatal("server read mismatch")
	}
}

// TestSmallWritePublishesSynchronously checks that a lone Write below
// writeCoalesceThreshold does not wait in the pending frame: it must leave the
// buffer empty when Write returns, keeping request/response latency free of the
// flush timer.
func TestSmallWritePublishesSynchronously(t *testing.T) {
	opts := []Option{WithChunkSize(64 << 10), WithWindow(1 << 20)}
	p := newInternalPair(t, opts, opts)

	payload := []byte("ping")
	if _, err := p.client.Write(payload); err != nil {
		t.Fatalf("Write: %v", err)
	}
	p.client.mu.Lock()
	pending := len(p.client.wbuf) - frameHeaderSize
	p.client.mu.Unlock()
	if pending != 0 {
		t.Fatalf("small Write left %d bytes pending, want synchronous publish", pending)
	}
	got := make([]byte, len(payload))
	_ = p.server.SetReadDeadline(time.Now().Add(internalTimeout))
	if _, err := io.ReadFull(p.server, got); err != nil {
		t.Fatalf("server ReadFull: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("read %q, want %q", got, payload)
	}
}

// TestCreditGrantedInBatches checks that small reads below the credit
// threshold do not each trigger a CREDIT frame, and that reaching the
// threshold grants the accumulated consumption.
func TestCreditGrantedInBatches(t *testing.T) {
	opts := []Option{WithChunkSize(8), WithWindow(64)}
	p := newInternalPair(t, opts, opts)

	credits := make(chan uint64, 8)
	sub, err := p.serverNC.Subscribe(p.client.subj.ctrlC2S, func(msg *nats.Msg) {
		amount, err := parseCredit(msg.Data)
		if err != nil {
			t.Errorf("parseCredit: %v", err)
			return
		}
		credits <- amount
	})
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	defer func() { _ = sub.Unsubscribe() }()
	if err := p.serverNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	// Two 8-byte frames; the credit threshold is window/4 = 16 bytes.
	if _, err := p.server.Write(bytes.Repeat([]byte{'a'}, 16)); err != nil {
		t.Fatalf("server Write: %v", err)
	}
	// The client's handshake credit (the full window) may still be in flight
	// and reach this late subscription, so ignore that one amount.
	const handshakeCredit = 64
	buf := make([]byte, 8)
	if _, err := io.ReadFull(p.client, buf); err != nil {
		t.Fatalf("client ReadFull: %v", err)
	}
	quiet := time.After(20 * time.Millisecond)
drain:
	for {
		select {
		case amount := <-credits:
			if amount == handshakeCredit {
				continue
			}
			t.Fatalf("credit %d granted after reading 8 of 16 threshold bytes", amount)
		case <-quiet:
			break drain
		}
	}
	if _, err := io.ReadFull(p.client, buf); err != nil {
		t.Fatalf("client ReadFull: %v", err)
	}
	deadline := time.After(internalTimeout)
	for {
		select {
		case amount := <-credits:
			if amount == handshakeCredit {
				continue
			}
			if amount != 16 {
				t.Fatalf("granted credit = %d, want 16", amount)
			}
			return
		case <-deadline:
			t.Fatal("no credit granted after reaching the threshold")
		}
	}
}
