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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/examples/echo/echopb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcpool"
)

// runClientDemo connects to the service and runs every client-side step. When
// lis is non-nil the demo also exercises listener drain and resume.
func runClientDemo(ctx context.Context, url, service string, lis drpcnats.Listener, out io.Writer) error {
	nc, err := nats.Connect(url, nats.Name("drpc-nats-echo-client"))
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	defer nc.Close()

	raw, err := drpcnats.Dial(ctx, nc, service)
	if err != nil {
		return fmt.Errorf("dial %q: %w", service, err)
	}
	conn := drpcconn.New(raw)
	defer func() { _ = conn.Close() }()
	client := echopb.NewDRPCEchoClient(conn)

	if err := demoUnary(ctx, client, out); err != nil {
		return err
	}
	if err := demoStreams(ctx, client, out); err != nil {
		return err
	}
	if err := demoPool(ctx, nc, service, out); err != nil {
		return err
	}
	if lis != nil {
		if err := demoDrain(ctx, nc, client, lis, service, out); err != nil {
			return err
		}
	}
	printLine(out, "demo finished")
	return nil
}

// demoUnary shows a plain unary call, metadata propagation, a drpcerr
// application error, and that the session stays usable after that error.
func demoUnary(ctx context.Context, client echopb.DRPCEchoClient, out io.Writer) error {
	echoed, err := client.Unary(ctx, &echopb.Message{Data: []byte("hello over nats")})
	if err != nil {
		return fmt.Errorf("unary: %w", err)
	}
	printLine(out, "unary echo: %s", echoed.Data)

	metaCtx := drpcmetadata.AddPairs(ctx, map[string]string{"trace": "demo-trace", "user": "demo-user"})
	meta, err := client.Unary(metaCtx, &echopb.Message{Data: []byte("meta")})
	if err != nil {
		return fmt.Errorf("unary metadata: %w", err)
	}
	printLine(out, "metadata: %s", meta.Data)

	_, err = client.Unary(ctx, &echopb.Message{Data: []byte("fail")})
	if err == nil {
		return errors.New("unary fail: expected an application error")
	}
	printLine(out, "application error: code=%d message=%v", drpcerr.Code(err), err)

	after, err := client.Unary(ctx, &echopb.Message{Data: []byte("still usable")})
	if err != nil {
		return fmt.Errorf("unary after application error: %w", err)
	}
	printLine(out, "after error: %s", after.Data)
	return nil
}

// demoStreams exercises client, server, and bidirectional streaming calls.
func demoStreams(ctx context.Context, client echopb.DRPCEchoClient, out io.Writer) error {
	if err := demoClientStream(ctx, client, out); err != nil {
		return err
	}
	if err := demoServerStream(ctx, client, out); err != nil {
		return err
	}
	return demoBidiStream(ctx, client, out)
}

func demoClientStream(ctx context.Context, client echopb.DRPCEchoClient, out io.Writer) error {
	stream, err := client.ClientStream(ctx)
	if err != nil {
		return fmt.Errorf("client stream: %w", err)
	}
	for _, part := range []string{"one ", "two ", "three"} {
		if err := stream.Send(&echopb.Message{Data: []byte(part)}); err != nil {
			return fmt.Errorf("client stream send: %w", err)
		}
	}
	out2, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("client stream close: %w", err)
	}
	printLine(out, "client stream: %q", out2.Data)
	return nil
}

func demoServerStream(ctx context.Context, client echopb.DRPCEchoClient, out io.Writer) error {
	stream, err := client.ServerStream(ctx, &echopb.Message{Data: []byte("\x03hi")})
	if err != nil {
		return fmt.Errorf("server stream: %w", err)
	}
	got := 0
	for {
		if _, err := stream.Recv(); errors.Is(err, io.EOF) {
			break
		} else if err != nil {
			return fmt.Errorf("server stream recv: %w", err)
		}
		got++
	}
	printLine(out, "server stream: received %d messages", got)
	return nil
}

func demoBidiStream(ctx context.Context, client echopb.DRPCEchoClient, out io.Writer) error {
	stream, err := client.BidiStream(ctx)
	if err != nil {
		return fmt.Errorf("bidi stream: %w", err)
	}
	var replies []string
	for _, part := range []string{"a", "b", "c"} {
		if err := stream.Send(&echopb.Message{Data: []byte(part)}); err != nil {
			return fmt.Errorf("bidi stream send: %w", err)
		}
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("bidi stream recv: %w", err)
		}
		replies = append(replies, string(msg.Data))
	}
	if err := stream.CloseSend(); err != nil {
		return fmt.Errorf("bidi stream close: %w", err)
	}
	printLine(out, "bidi stream: %s", strings.Join(replies, ", "))
	return nil
}

// demoPool runs several unary RPCs concurrently through drpcpool. Each pooled
// connection is a separate drpc-nats session.
func demoPool(ctx context.Context, nc *nats.Conn, service string, out io.Writer) error {
	pool := drpcpool.New[string, *drpcconn.Conn](drpcpool.Options{Capacity: 4})
	defer func() { _ = pool.Close() }()

	const workers = 4
	var wg sync.WaitGroup
	errCh := make(chan error, workers)
	for i := range workers {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			conn := pool.Get(ctx, service, func(ctx context.Context, _ string) (*drpcconn.Conn, error) {
				raw, err := drpcnats.Dial(ctx, nc, service)
				if err != nil {
					return nil, err
				}
				return drpcconn.New(raw), nil
			})
			payload := []byte(fmt.Sprintf("pooled worker %d", i))
			resp, err := echopb.NewDRPCEchoClient(conn).Unary(ctx, &echopb.Message{Data: payload})
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(resp.Data, payload) {
				errCh <- fmt.Errorf("worker %d: response %q, want %q", i, resp.Data, payload)
			}
		}(i)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		return fmt.Errorf("pool: %w", err)
	}
	printLine(out, "pool: %d concurrent unary RPCs succeeded", workers)
	return nil
}

// demoDrain stops the listener from accepting new sessions while keeping the
// established session alive, then resumes and opens a fresh session.
func demoDrain(ctx context.Context, nc *nats.Conn, client echopb.DRPCEchoClient, lis drpcnats.Listener, service string, out io.Writer) error {
	if err := lis.StopAccepting(); err != nil {
		return fmt.Errorf("stop accepting: %w", err)
	}
	printLine(out, "draining: listener stopped accepting new sessions")

	dialCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	_, err := drpcnats.Dial(dialCtx, nc, service)
	cancel()
	if !errors.Is(err, nats.ErrNoResponders) {
		return fmt.Errorf("dial while draining: got %w, want nats.ErrNoResponders", err)
	}
	printLine(out, "new dial while draining: %v", err)

	if _, err := client.Unary(ctx, &echopb.Message{Data: []byte("established session still works")}); err != nil {
		return fmt.Errorf("unary on established session while draining: %w", err)
	}
	printLine(out, "established session still works while draining")

	if err := lis.ResumeAccepting(); err != nil {
		return fmt.Errorf("resume accepting: %w", err)
	}
	raw, err := drpcnats.Dial(ctx, nc, service)
	if err != nil {
		return fmt.Errorf("dial after resume: %w", err)
	}
	fresh := drpcconn.New(raw)
	defer func() { _ = fresh.Close() }()
	resp, err := echopb.NewDRPCEchoClient(fresh).Unary(ctx, &echopb.Message{Data: []byte("fresh session")})
	if err != nil {
		return fmt.Errorf("unary after resume: %w", err)
	}
	printLine(out, "resumed: %s", resp.Data)
	return nil
}
