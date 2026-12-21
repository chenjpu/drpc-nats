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

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcserver"
)

// benchConnect opens a NATS connection for a benchmark.
func benchConnect(b *testing.B, url string) *nats.Conn {
	b.Helper()
	nc, err := nats.Connect(url, nats.NoReconnect())
	if err != nil {
		b.Fatalf("connect: %v", err)
	}
	b.Cleanup(nc.Close)
	return nc
}

// newBenchPair returns a connected client and server session for benchmarks.
func newBenchPair(b *testing.B, opts ...drpcnats.Option) (net.Conn, net.Conn) {
	b.Helper()
	serverNC, srv := natstest.RunServer(b)
	lis, err := drpcnats.Listen(serverNC, defaultService, opts...)
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = lis.Close() })
	clientNC := benchConnect(b, srv.ClientURL())
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	client, err := drpcnats.Dial(ctx, clientNC, defaultService, opts...)
	if err != nil {
		b.Fatalf("Dial: %v", err)
	}
	b.Cleanup(func() { _ = client.Close() })
	server, err := lis.Accept()
	if err != nil {
		b.Fatalf("Accept: %v", err)
	}
	b.Cleanup(func() { _ = server.Close() })
	return client, server
}

// benchServeDRPC starts a drpc echo server on lis and returns a stop function.
func benchServeDRPC(b *testing.B, lis net.Listener) func() {
	b.Helper()
	mux := drpcmux.New()
	if err := testpb.DRPCRegisterEcho(mux, newEchoServer()); err != nil {
		b.Fatalf("register: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() { serveCh <- drpcserver.New(mux).Serve(ctx, lis) }()
	return func() {
		cancel()
		select {
		case err := <-serveCh:
			if err != nil {
				b.Errorf("drpcserver.Serve: %v", err)
			}
		case <-time.After(testTimeout):
			b.Error("drpcserver.Serve did not return")
		}
	}
}

// BenchmarkPingPong measures the request/response latency of an 8-byte echo
// over a default session.
func BenchmarkPingPong(b *testing.B) {
	client, server := newBenchPair(b)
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

// BenchmarkStream measures one-way throughput of a large byte stream with
// default chunk and window settings.
func BenchmarkStream(b *testing.B) {
	client, server := newBenchPair(b)
	const total = 8 << 20
	chunk := make([]byte, 32<<10)
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = io.CopyN(io.Discard, server, int64(total)*int64(b.N))
	}()
	b.SetBytes(total)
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
}

// BenchmarkDRPCUnary measures complete drpc unary RPCs (wire encoding,
// framing, NATS round trip, decoding) on one connection.
func BenchmarkDRPCUnary(b *testing.B) {
	serverNC, srv := natstest.RunServer(b)
	lis, err := drpcnats.Listen(serverNC, defaultService)
	if err != nil {
		b.Fatalf("Listen: %v", err)
	}
	b.Cleanup(func() { _ = lis.Close() })
	b.Cleanup(benchServeDRPC(b, lis))

	clientNC := benchConnect(b, srv.ClientURL())
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	raw, err := drpcnats.Dial(ctx, clientNC, defaultService)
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
