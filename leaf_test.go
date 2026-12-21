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
	"fmt"
	"net"
	"net/url"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcserver"
)

// leafEnv is a hub NATS server and a leaf node that solicits a connection to
// it. It models the private-cloud side dialing out to a central hub: the
// listener and its NATS connection live on the leaf, while the client's NATS
// connection lives on the hub.
type leafEnv struct {
	hubNC  *nats.Conn
	hub    *server.Server
	leafNC *nats.Conn
	leaf   *server.Server
}

// startLeafEnv starts a hub with a random leafnode port and a leaf node that
// connects to it, and waits until the connection is up on both ends.
func startLeafEnv(t *testing.T) *leafEnv {
	t.Helper()
	var hubOpts *server.Options
	hubNC, hub := natstest.RunServerWithOptions(t, func(o *server.Options) {
		o.LeafNode.Host = "127.0.0.1"
		o.LeafNode.Port = -1
		hubOpts = o
	})
	if hubOpts.LeafNode.Port <= 0 {
		t.Fatalf("hub leafnode port = %d, want the resolved random port", hubOpts.LeafNode.Port)
	}
	remote, err := url.Parse(fmt.Sprintf("nats-leaf://127.0.0.1:%d", hubOpts.LeafNode.Port))
	if err != nil {
		t.Fatalf("parse leafnode URL: %v", err)
	}
	leafNC, leaf := natstest.RunServerWithOptions(t, func(o *server.Options) {
		o.LeafNode.ReconnectInterval = 20 * time.Millisecond
		o.LeafNode.Remotes = []*server.RemoteLeafOpts{{URLs: []*url.URL{remote}}}
	})
	eventually(t, "leaf node connected on both servers", func() bool {
		return hub.NumLeafNodes() > 0 && leaf.NumLeafNodes() > 0
	})
	return &leafEnv{hubNC: hubNC, hub: hub, leafNC: leafNC, leaf: leaf}
}

// retryDial dials through a routing change that propagates asynchronously
// between the leaf and the hub, such as a new subscription or an unsubscribe.
// Only "no responders" and handshake timeouts are retried; any other error is a
// test failure.
func retryDial(t *testing.T, nc *nats.Conn, service string, opts ...drpcnats.Option) net.Conn {
	t.Helper()
	deadline := time.Now().Add(testTimeout)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		conn, err := drpcnats.Dial(ctx, nc, service, opts...)
		cancel()
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		lastErr = err
		if !errors.Is(err, nats.ErrNoResponders) && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Dial while waiting for routing: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("Dial did not succeed within %v: %v", testTimeout, lastErr)
	return nil
}

// TestLeafNodeTransport checks that a session works across a leaf node: the
// listener runs on the leaf, the client runs on the hub, and both directions
// carry more than one window so DATA and CREDIT frames traverse the leaf link.
func TestLeafNodeTransport(t *testing.T) {
	le := startLeafEnv(t)
	opts := []drpcnats.Option{
		drpcnats.WithChunkSize(8 << 10),
		drpcnats.WithWindow(64 << 10),
	}
	lis, err := drpcnats.Listen(le.leafNC, defaultService, opts...)
	if err != nil {
		t.Fatalf("Listen on leaf: %v", err)
	}
	t.Cleanup(func() { _ = lis.Close() })

	client := retryDial(t, le.hubNC, defaultService, opts...)
	server := acceptTracked(t, lis)
	payload := patternBytes(256 << 10)
	roundTrip(t, client, server, payload)
	roundTrip(t, server, client, payload)

	// Draining on the leaf withdraws interest from the hub asynchronously; once
	// it has, a dial from the hub sees no responders and the existing session
	// is unaffected.
	if err := lis.StopAccepting(); err != nil {
		t.Fatalf("StopAccepting: %v", err)
	}
	eventually(t, "no responders on the hub after draining the leaf listener", func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()
		conn, err := drpcnats.Dial(ctx, le.hubNC, defaultService, drpcnats.WithHandshakeTimeout(200*time.Millisecond))
		if err == nil {
			_ = conn.Close()
			return false
		}
		return errors.Is(err, nats.ErrNoResponders)
	})
	roundTrip(t, client, server, []byte("still alive across the leaf"))

	if err := lis.ResumeAccepting(); err != nil {
		t.Fatalf("ResumeAccepting: %v", err)
	}
	fresh := retryDial(t, le.hubNC, defaultService, opts...)
	freshServer := acceptTracked(t, lis)
	roundTrip(t, fresh, freshServer, []byte("after resume"))
}

// TestLeafNodeDRPC checks a complete drpc unary RPC from a client on the hub
// to an echo server behind a listener on the leaf.
func TestLeafNodeDRPC(t *testing.T) {
	le := startLeafEnv(t)
	lis, err := drpcnats.Listen(le.leafNC, defaultService)
	if err != nil {
		t.Fatalf("Listen on leaf: %v", err)
	}
	mux := drpcmux.New()
	if err := testpb.DRPCRegisterEcho(mux, newEchoServer()); err != nil {
		t.Fatalf("register: %v", err)
	}
	serveCtx, cancel := context.WithCancel(context.Background())
	serveCh := make(chan error, 1)
	go func() {
		serveCh <- drpcserver.New(mux).Serve(serveCtx, lis)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-serveCh:
			if err != nil {
				t.Errorf("drpcserver.Serve returned %v", err)
			}
		case <-time.After(testTimeout):
			t.Error("drpcserver.Serve did not return after cancel")
		}
	})

	raw := retryDial(t, le.hubNC, defaultService)
	conn := drpcconn.New(raw)
	t.Cleanup(func() { _ = conn.Close() })
	client := testpb.NewDRPCEchoClient(conn)

	payload := bytes.Repeat([]byte{0x5a}, 128<<10)
	out, err := client.Unary(context.Background(), &testpb.Message{Data: payload})
	if err != nil {
		t.Fatalf("Unary across leaf: %v", err)
	}
	if !bytes.Equal(out.Data, payload) {
		t.Fatalf("Unary echoed %d bytes, want %d identical bytes", len(out.Data), len(payload))
	}
}
