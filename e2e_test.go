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
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcpool"
	"storj.io/drpc/drpcserver"
)

// echoServer implements testpb.DRPCEchoServer.
type echoServer struct {
	testpb.DRPCEchoUnimplementedServer
	unaryCalls atomic.Int64
	// waitEntered and waitCanceled signal progress of the "wait" unary call.
	waitEntered  chan struct{}
	waitCanceled chan struct{}
}

func newEchoServer() *echoServer {
	return &echoServer{
		waitEntered:  make(chan struct{}, 1),
		waitCanceled: make(chan struct{}, 1),
	}
}

func (s *echoServer) Unary(ctx context.Context, in *testpb.Message) (*testpb.Message, error) {
	s.unaryCalls.Add(1)
	switch string(in.Data) {
	case "fail":
		return nil, drpcerr.WithCode(errors.New("kaboom"), 42)
	case "wait":
		s.waitEntered <- struct{}{}
		<-ctx.Done()
		s.waitCanceled <- struct{}{}
		return nil, ctx.Err()
	case "hold":
		// Used by the soak workload, where many handlers may be canceled at
		// once and therefore cannot share the bounded signal channels above.
		<-ctx.Done()
		return nil, ctx.Err()
	case "meta":
		md, _ := drpcmetadata.Get(ctx)
		return &testpb.Message{Data: []byte(md["trace"] + ":" + md["user"])}, nil
	}
	return &testpb.Message{Data: in.Data}, nil
}

func (s *echoServer) ClientStream(stream testpb.DRPCEcho_ClientStreamStream) error {
	var all []byte
	for {
		msg, err := stream.Recv()
		if err != nil {
			break
		}
		all = append(all, msg.Data...)
	}
	return stream.SendAndClose(&testpb.Message{Data: all})
}

func (s *echoServer) ServerStream(in *testpb.Message, stream testpb.DRPCEcho_ServerStreamStream) error {
	for i := byte(0); i < in.Data[0]; i++ {
		if err := stream.Send(&testpb.Message{Data: append(append([]byte(nil), in.Data[1:]...), i)}); err != nil {
			return err
		}
	}
	return nil
}

func (s *echoServer) BidiStream(stream testpb.DRPCEcho_BidiStreamStream) error {
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&testpb.Message{Data: append([]byte("echo:"), msg.Data...)}); err != nil {
			return err
		}
	}
}

// echoEnv runs a drpc server over a drpc-nats listener.
type echoEnv struct {
	*env
	lis     drpcnats.Listener
	impl    *echoServer
	cancel  context.CancelFunc
	serveCh chan error
}

// startEcho starts a drpc server over NATS and stops it at test cleanup.
func startEcho(t *testing.T, listenOpts ...drpcnats.Option) *echoEnv {
	t.Helper()
	e := newEnv(t, nil)
	lis := e.listen(defaultService, listenOpts...)
	mux := drpcmux.New()
	impl := newEchoServer()
	if err := testpb.DRPCRegisterEcho(mux, impl); err != nil {
		t.Fatalf("register: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- drpcserver.New(mux).Serve(ctx, lis)
	}()
	ee := &echoEnv{env: e, lis: lis, impl: impl, cancel: cancel, serveCh: serveCh}
	t.Cleanup(ee.stop)
	return ee
}

// stop cancels the server and waits for Serve to return.
func (ee *echoEnv) stop() {
	if ee.cancel == nil {
		return
	}
	ee.cancel()
	ee.cancel = nil
	select {
	case err := <-ee.serveCh:
		if err != nil {
			ee.t.Errorf("drpcserver.Serve returned %v", err)
		}
	case <-time.After(testTimeout):
		ee.t.Error("drpcserver.Serve did not return after cancel")
	}
}

// connect dials the echo service and wraps the session in a drpc.Conn.
func (ee *echoEnv) connect(dialOpts ...drpcnats.Option) (testpb.DRPCEchoClient, drpc.Conn) {
	ee.t.Helper()
	nc := ee.client()
	raw, err := ee.dial(nc, defaultService, dialOpts...)
	if err != nil {
		ee.t.Fatalf("Dial: %v", err)
	}
	conn := drpcconn.New(raw)
	ee.t.Cleanup(func() { _ = conn.Close() })
	return testpb.NewDRPCEchoClient(conn), conn
}

// TestDRPCUnary checks a unary RPC with payloads that cross many chunks and
// more than one receive window.
func TestDRPCUnary(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()

	for _, size := range []int{0, 1, 100, 1 << 20} {
		payload := bytes.Repeat([]byte{byte(size)}, size)
		out, err := client.Unary(context.Background(), &testpb.Message{Data: payload})
		if err != nil {
			t.Fatalf("Unary(%d bytes): %v", size, err)
		}
		if !bytes.Equal(out.Data, payload) {
			t.Fatalf("Unary(%d bytes) echoed %d bytes, want the same payload", size, len(out.Data))
		}
	}
	if got := ee.impl.unaryCalls.Load(); got != 4 {
		t.Fatalf("server saw %d unary calls, want 4", got)
	}
}

// TestDRPCUnarySmallWindow forces flow control with a tiny window so the
// payload needs many credit grants in both directions.
func TestDRPCUnarySmallWindow(t *testing.T) {
	opts := []drpcnats.Option{drpcnats.WithChunkSize(4 << 10), drpcnats.WithWindow(8 << 10)}
	ee := startEcho(t, opts...)
	client, _ := ee.connect(opts...)

	payload := make([]byte, 200<<10)
	for i := range payload {
		payload[i] = byte(i * 31)
	}
	out, err := client.Unary(context.Background(), &testpb.Message{Data: payload})
	if err != nil {
		t.Fatalf("Unary: %v", err)
	}
	if !bytes.Equal(out.Data, payload) {
		t.Fatal("large payload did not round-trip through the small window")
	}
}

// TestDRPCStreams covers the three streaming shapes.
func TestDRPCStreams(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	ctx := context.Background()

	t.Run("client stream", func(t *testing.T) {
		stream, err := client.ClientStream(ctx)
		if err != nil {
			t.Fatalf("ClientStream: %v", err)
		}
		var want []byte
		for i := 0; i < 20; i++ {
			part := bytes.Repeat([]byte{byte('a' + i)}, 1000+i)
			want = append(want, part...)
			if err := stream.Send(&testpb.Message{Data: part}); err != nil {
				t.Fatalf("Send %d: %v", i, err)
			}
		}
		out, err := stream.CloseAndRecv()
		if err != nil {
			t.Fatalf("CloseAndRecv: %v", err)
		}
		if !bytes.Equal(out.Data, want) {
			t.Fatalf("client stream returned %d bytes, want %d", len(out.Data), len(want))
		}
	})

	t.Run("server stream", func(t *testing.T) {
		stream, err := client.ServerStream(ctx, &testpb.Message{Data: []byte("\x05hello")})
		if err != nil {
			t.Fatalf("ServerStream: %v", err)
		}
		for i := 0; ; i++ {
			msg, err := stream.Recv()
			if err != nil {
				if i != 5 {
					t.Fatalf("server stream ended after %d messages: %v", i, err)
				}
				break
			}
			if want := append([]byte("hello"), byte(i)); !bytes.Equal(msg.Data, want) {
				t.Fatalf("message %d = %q, want %q", i, msg.Data, want)
			}
		}
	})

	t.Run("bidi stream", func(t *testing.T) {
		stream, err := client.BidiStream(ctx)
		if err != nil {
			t.Fatalf("BidiStream: %v", err)
		}
		for i := 0; i < 10; i++ {
			msg := &testpb.Message{Data: []byte{byte('0' + i)}}
			if err := stream.Send(msg); err != nil {
				t.Fatalf("Send %d: %v", i, err)
			}
			out, err := stream.Recv()
			if err != nil {
				t.Fatalf("Recv %d: %v", i, err)
			}
			if want := append([]byte("echo:"), msg.Data...); !bytes.Equal(out.Data, want) {
				t.Fatalf("Recv %d = %q, want %q", i, out.Data, want)
			}
		}
		if err := stream.CloseSend(); err != nil {
			t.Fatalf("CloseSend: %v", err)
		}
	})
}

// TestDRPCMetadata checks that drpcmetadata travels in the drpc frames over
// the NATS transport.
func TestDRPCMetadata(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	ctx := drpcmetadata.AddPairs(context.Background(), map[string]string{
		"trace": "abc123",
		"user":  "chenjpu",
	})
	out, err := client.Unary(ctx, &testpb.Message{Data: []byte("meta")})
	if err != nil {
		t.Fatalf("Unary: %v", err)
	}
	if got, want := string(out.Data), "abc123:chenjpu"; got != want {
		t.Fatalf("metadata echoed as %q, want %q", got, want)
	}
}

// TestDRPCError verifies that drpcerr codes and messages survive the transport.
func TestDRPCError(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	_, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("fail")})
	if err == nil {
		t.Fatal("Unary succeeded, want an application error")
	}
	if got := drpcerr.Code(err); got != 42 {
		t.Fatalf("drpcerr.Code = %d, want 42 (err: %v)", got, err)
	}
	if want := "kaboom"; !bytes.Contains([]byte(err.Error()), []byte(want)) {
		t.Fatalf("error = %q, want it to contain %q", err.Error(), want)
	}
	// The connection stays usable after an application error.
	if _, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("ok")}); err != nil {
		t.Fatalf("Unary after error: %v", err)
	}
}

// TestDRPCCancelPropagates checks that canceling the client context cancels
// the server handler and returns promptly. drpc closes the client connection
// when an in-flight RPC is canceled, so a fresh connection is used afterwards.
func TestDRPCCancelPropagates(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := client.Unary(ctx, &testpb.Message{Data: []byte("wait")})
	if err == nil {
		t.Fatal("Unary succeeded, want cancellation")
	}
	if elapsed := time.Since(start); elapsed > 3*time.Second {
		t.Fatalf("cancellation took %v, want about the 150ms deadline", elapsed)
	}
	select {
	case <-ee.impl.waitEntered:
	default:
		t.Fatal("server handler never ran")
	}
	select {
	case <-ee.impl.waitCanceled:
	case <-time.After(testTimeout):
		t.Fatal("server handler was not canceled after the client canceled")
	}

	// A fresh session still works, and the listener keeps serving after a
	// canceled session.
	fresh, _ := ee.connect()
	out, err := fresh.Unary(context.Background(), &testpb.Message{Data: []byte("after")})
	if err != nil {
		t.Fatalf("Unary on a fresh connection: %v", err)
	}
	if string(out.Data) != "after" {
		t.Fatalf("Unary on a fresh connection = %q, want after", out.Data)
	}
}

// TestDRPCPool runs concurrent RPCs through a drpcpool whose dial function
// builds drpcconn.Conn values on top of drpc-nats sessions.
func TestDRPCPool(t *testing.T) {
	ee := startEcho(t, drpcnats.WithMaxSessions(64))
	nc := ee.client()
	pool := drpcpool.New[string, *drpcconn.Conn](drpcpool.Options{Capacity: 4})
	defer func() { _ = pool.Close() }()

	const workers = 12
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	payload := bytes.Repeat([]byte("pooled"), 8<<10)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			conn := pool.Get(context.Background(), defaultService, func(ctx context.Context, _ string) (*drpcconn.Conn, error) {
				raw, err := drpcnats.Dial(ctx, nc, defaultService)
				if err != nil {
					return nil, err
				}
				return drpcconn.New(raw), nil
			})
			client := testpb.NewDRPCEchoClient(conn)
			out, err := client.Unary(context.Background(), &testpb.Message{Data: payload})
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(out.Data, payload) {
				errCh <- errors.New("pooled unary response payload mismatch")
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("pooled RPC: %v", err)
	}
	if got := ee.impl.unaryCalls.Load(); got != workers {
		t.Fatalf("server saw %d unary calls, want %d", got, workers)
	}
}

// TestDRPCMultipleConnections runs independent drpc connections at the same
// time and checks they do not interfere.
func TestDRPCMultipleConnections(t *testing.T) {
	ee := startEcho(t)
	const clients = 5
	var wg sync.WaitGroup
	errCh := make(chan error, clients)
	for i := 0; i < clients; i++ {
		client, _ := ee.connect()
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			payload := bytes.Repeat([]byte{byte(i + 1)}, 64<<10)
			out, err := client.Unary(context.Background(), &testpb.Message{Data: payload})
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(out.Data, payload) {
				errCh <- errors.New("response payload mismatch")
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent RPC: %v", err)
	}
}

// TestDRPCGracefulShutdown checks that canceling the server context stops
// Serve cleanly and closes the listener.
func TestDRPCGracefulShutdown(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	if _, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("ping")}); err != nil {
		t.Fatalf("Unary: %v", err)
	}
	ee.stop()
	if _, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("ping")}); err == nil {
		t.Fatal("Unary succeeded after the server shut down")
	}
}

// TestDRPCRefusedSurface checks that a Dial rejected by a full listener comes
// back as ErrRefused to the pool dial function.
func TestDRPCRefusedSurface(t *testing.T) {
	ee := startEcho(t, drpcnats.WithMaxSessions(1))
	first, _ := ee.connect()
	if _, err := first.Unary(context.Background(), &testpb.Message{Data: []byte("one")}); err != nil {
		t.Fatalf("first Unary: %v", err)
	}
	nc := ee.client()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	_, err := drpcnats.Dial(ctx, nc, defaultService)
	if !errors.Is(err, drpcnats.ErrRefused) {
		t.Fatalf("second Dial = %v, want ErrRefused", err)
	}
}

// TestDRPCDrainKeepsEstablishedConnection checks that draining a listener
// under a running drpc server takes it out of rotation for new clients without
// interrupting an established drpc connection, and that resuming puts it back.
func TestDRPCDrainKeepsEstablishedConnection(t *testing.T) {
	ee := startEcho(t)
	client, _ := ee.connect()
	if _, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("before")}); err != nil {
		t.Fatalf("Unary before drain: %v", err)
	}

	if err := ee.lis.StopAccepting(); err != nil {
		t.Fatalf("StopAccepting: %v", err)
	}
	nc := ee.client()
	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()
	if _, err := drpcnats.Dial(ctx, nc, defaultService); !errors.Is(err, nats.ErrNoResponders) {
		t.Fatalf("Dial while drained = %v, want nats.ErrNoResponders", err)
	}
	if _, err := client.Unary(context.Background(), &testpb.Message{Data: []byte("during")}); err != nil {
		t.Fatalf("Unary on established connection during drain: %v", err)
	}

	if err := ee.lis.ResumeAccepting(); err != nil {
		t.Fatalf("ResumeAccepting: %v", err)
	}
	fresh, _ := ee.connect()
	if _, err := fresh.Unary(context.Background(), &testpb.Message{Data: []byte("after")}); err != nil {
		t.Fatalf("Unary after resume: %v", err)
	}
}
