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
	"context"
	"io"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
)

// sweepConfig is one chunk/window pair measured by the tuning benchmarks.
// Chunk sizes above the stock NATS maximum payload are clamped by the session
// handshake to MaxPayload - frameHeaderSize, so 1 MiB stands for the largest
// chunk a default nats-server accepts.
type sweepConfig struct {
	name   string
	chunk  int
	window int
}

// sweepConfigs returns the chunk and window matrix for the tuning benchmarks.
// The first group varies chunk at the default 4 MiB window; the second varies
// window around the 256 KiB chunk that the sweep found best for streaming.
func sweepConfigs() []sweepConfig {
	out := make([]sweepConfig, 0, 11)
	for _, chunk := range []int{16 << 10, 32 << 10, 64 << 10, 128 << 10, 256 << 10, 512 << 10, 1 << 20} {
		out = append(out, sweepConfig{
			name:   "chunk=" + sizeLabel(chunk) + ",window=4MiB",
			chunk:  chunk,
			window: 4 << 20,
		})
	}
	for _, window := range []int{8 << 20, 16 << 20, 32 << 20} {
		out = append(out, sweepConfig{
			name:   "chunk=256KiB,window=" + sizeLabel(window),
			chunk:  256 << 10,
			window: window,
		})
	}
	out = append(out, sweepConfig{name: "chunk=64KiB,window=16MiB", chunk: 64 << 10, window: 16 << 20})
	return out
}

// sweepPingPongConfigs is the smaller matrix used for the latency benchmark,
// which is insensitive to chunk size but still checked at a few points.
func sweepPingPongConfigs() []sweepConfig {
	return []sweepConfig{
		{name: "chunk=64KiB,window=4MiB", chunk: 64 << 10, window: 4 << 20},
		{name: "chunk=256KiB,window=4MiB", chunk: 256 << 10, window: 4 << 20},
		{name: "chunk=256KiB,window=16MiB", chunk: 256 << 10, window: 16 << 20},
		{name: "chunk=1MiB,window=4MiB", chunk: 1 << 20, window: 4 << 20},
	}
}

// sizeLabel renders a byte count as KiB or MiB for subtest names.
func sizeLabel(n int) string {
	if n%(1<<20) == 0 {
		return strconv.Itoa(n>>20) + "MiB"
	}
	return strconv.Itoa(n>>10) + "KiB"
}

// requireSweep skips the tuning benchmarks unless DRPCNATS_BENCH_SWEEP is set,
// so a plain "go test -bench ." keeps using only the fixed default-config
// benchmarks that TestBenchmarkBudgets tracks.
func requireSweep(b *testing.B) {
	b.Helper()
	if os.Getenv("DRPCNATS_BENCH_SWEEP") == "" {
		b.Skip("set DRPCNATS_BENCH_SWEEP=1 to run the chunk/window tuning sweep")
	}
}

// BenchmarkTuningStream measures one-way throughput like BenchmarkStream for
// each chunk/window pair in sweepConfigs.
func BenchmarkTuningStream(b *testing.B) {
	requireSweep(b)
	const total = 8 << 20
	for _, cfg := range sweepConfigs() {
		b.Run(cfg.name, func(b *testing.B) {
			opts := []drpcnats.Option{
				drpcnats.WithChunkSize(cfg.chunk),
				drpcnats.WithWindow(cfg.window),
			}
			client, server := newBenchPair(b, opts...)
			chunk := make([]byte, 32<<10)
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = io.CopyN(io.Discard, server, int64(total)*int64(b.N))
			}()
			b.SetBytes(total)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				remaining := total
				for remaining > 0 {
					n := len(chunk)
					if n > remaining {
						n = remaining
					}
					if _, err := client.Write(chunk[:n]); err != nil {
						b.Fatalf("Write: %v", err)
					}
					remaining -= n
				}
			}
			b.StopTimer()
			select {
			case <-done:
			case <-time.After(testTimeout):
				b.Fatal("server did not drain the stream")
			}
		})
	}
}

// BenchmarkTuningPingPong measures the 8-byte echo latency like
// BenchmarkPingPong at the selected configurations in sweepPingPongConfigs.
func BenchmarkTuningPingPong(b *testing.B) {
	requireSweep(b)
	for _, cfg := range sweepPingPongConfigs() {
		b.Run(cfg.name, func(b *testing.B) {
			opts := []drpcnats.Option{
				drpcnats.WithChunkSize(cfg.chunk),
				drpcnats.WithWindow(cfg.window),
			}
			client, server := newBenchPair(b, opts...)
			go func() {
				buf := make([]byte, 8)
				for {
					if _, err := io.ReadFull(server, buf); err != nil {
						return
					}
					if _, err := server.Write(buf); err != nil {
						return
					}
				}
			}()
			req := make([]byte, 8)
			resp := make([]byte, 8)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := client.Write(req); err != nil {
					b.Fatalf("Write: %v", err)
				}
				if _, err := io.ReadFull(client, resp); err != nil {
					b.Fatalf("Read: %v", err)
				}
			}
		})
	}
}

// BenchmarkTuningUnary measures complete drpc unary RPCs like
// BenchmarkDRPCUnary for each chunk/window pair in sweepConfigs.
func BenchmarkTuningUnary(b *testing.B) {
	requireSweep(b)
	for _, cfg := range sweepConfigs() {
		b.Run(cfg.name, func(b *testing.B) {
			opts := []drpcnats.Option{
				drpcnats.WithChunkSize(cfg.chunk),
				drpcnats.WithWindow(cfg.window),
			}
			client := newTuningUnaryClient(b, opts)
			payload := make([]byte, 64)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := client.Unary(context.Background(), &testpb.Message{Data: payload}); err != nil {
					b.Fatalf("Unary: %v", err)
				}
			}
		})
	}
}

// newTuningUnaryClient starts an echo service with opts and returns a drpc
// client connected to it, mirroring BenchmarkDRPCUnary's setup.
func newTuningUnaryClient(b *testing.B, opts []drpcnats.Option) testpb.DRPCEchoClient {
	b.Helper()
	serverNC, srv := natstest.RunServer(b)
	lis, err := drpcnats.Listen(serverNC, defaultService, opts...)
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = lis.Close() })
	b.Cleanup(benchServeDRPC(b, lis))

	clientNC := benchConnect(b, srv.ClientURL())
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	raw, err := drpcnats.Dial(ctx, clientNC, defaultService, opts...)
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	conn := drpcconn.New(raw)
	b.Cleanup(func() { _ = conn.Close() })
	return testpb.NewDRPCEchoClient(conn)
}

// BenchmarkTuningRawNATS measures the one-way throughput of plain core NATS
// for 8 MiB published as fixed-size messages. It is the ceiling the session
// transport cannot exceed: it has no framing, credit, or flow control.
func BenchmarkTuningRawNATS(b *testing.B) {
	requireSweep(b)
	const total = 8 << 20
	for _, size := range []int{64 << 10, 256 << 10, 1 << 20} {
		b.Run("msg="+sizeLabel(size), func(b *testing.B) {
			_, srv := natstest.RunServer(b)
			subNC := benchConnect(b, srv.ClientURL())
			pubNC := benchConnect(b, srv.ClientURL())
			msg := make([]byte, size)
			var received atomic.Int64
			done := make(chan struct{})
			sub, err := subNC.Subscribe("raw.bench", func(m *nats.Msg) {
				if received.Add(int64(len(m.Data))) == int64(total)*int64(b.N) {
					close(done)
				}
			})
			if err != nil {
				b.Fatalf("Subscribe: %v", err)
			}
			defer func() { _ = sub.Unsubscribe() }()
			if err := subNC.Flush(); err != nil {
				b.Fatalf("Flush: %v", err)
			}
			b.SetBytes(total)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for remaining := total; remaining > 0; remaining -= size {
					if err := pubNC.Publish("raw.bench", msg); err != nil {
						b.Fatalf("Publish: %v", err)
					}
				}
			}
			select {
			case <-done:
			case <-time.After(testTimeout):
				b.Fatal("subscriber did not drain")
			}
		})
	}
}
