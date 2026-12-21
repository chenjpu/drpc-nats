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
	"net"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats/internal/testpb"
	"storj.io/drpc/drpcconn"
)

// The benchmarks in this file mirror BenchmarkPingPong, BenchmarkStream, and
// BenchmarkDRPCUnary over a loopback TCP connection. Comparing the two groups
// isolates the cost of the NATS hop; see docs/benchmarks.md for how to read the
// numbers.

// newTCPPair returns the two ends of a loopback TCP connection.
func newTCPPair(b *testing.B) (net.Conn, net.Conn) {
	b.Helper()
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = lis.Close() })

	type acceptResult struct {
		conn net.Conn
		err  error
	}
	accepted := make(chan acceptResult, 1)
	go func() {
		conn, err := lis.Accept()
		accepted <- acceptResult{conn: conn, err: err}
	}()

	var dialer net.Dialer
	client, err := dialer.DialContext(context.Background(), "tcp", lis.Addr().String())
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	b.Cleanup(func() { _ = client.Close() })

	res := <-accepted
	if res.err != nil {
		b.Fatalf("Accept: %v", res.err)
	}
	b.Cleanup(func() { _ = res.conn.Close() })
	return client, res.conn
}

// stopTCPBench closes the benchmark connections and waits for the goroutine
// serving one of them to exit.
func stopTCPBench(b *testing.B, done <-chan struct{}, conns ...net.Conn) {
	b.Helper()
	for _, conn := range conns {
		_ = conn.Close()
	}
	select {
	case <-done:
	case <-time.After(testTimeout):
		b.Error("TCP benchmark goroutine did not stop")
	}
}

// BenchmarkTCPPingPong is the loopback TCP counterpart of BenchmarkPingPong:
// the request/response latency of an 8-byte echo.
func BenchmarkTCPPingPong(b *testing.B) {
	client, server := newTCPPair(b)
	done := make(chan struct{})
	go func() {
		defer close(done)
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
	defer stopTCPBench(b, done, client, server)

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
}

// BenchmarkTCPStream is the loopback TCP counterpart of BenchmarkStream: one-way
// throughput of an 8 MiB byte stream written in 32 KiB writes.
func BenchmarkTCPStream(b *testing.B) {
	client, server := newTCPPair(b)
	const total = 8 << 20
	chunk := make([]byte, 32<<10)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.CopyN(io.Discard, server, int64(total)*int64(b.N))
	}()
	defer stopTCPBench(b, done, client, server)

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
		b.Fatal("TCP server did not drain the stream")
	}
}

// BenchmarkTCPDRPCUnary is the loopback TCP counterpart of BenchmarkDRPCUnary:
// complete drpc unary RPCs over one TCP connection.
func BenchmarkTCPDRPCUnary(b *testing.B) {
	var lc net.ListenConfig
	lis, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(benchServeDRPC(b, lis))

	var dialer net.Dialer
	raw, err := dialer.DialContext(context.Background(), "tcp", lis.Addr().String())
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	conn := drpcconn.New(raw)
	b.Cleanup(func() { _ = conn.Close() })
	client := testpb.NewDRPCEchoClient(conn)

	payload := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.Unary(context.Background(), &testpb.Message{Data: payload}); err != nil {
			b.Fatalf("Unary: %v", err)
		}
	}
}
