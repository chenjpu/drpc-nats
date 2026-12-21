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
	"io"
	"strings"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/nats-io/nats.go"
)

// TestDemoWithEmbeddedNATS runs the whole example against an in-process NATS
// server and checks that every demo step produced its expected output.
func TestDemoWithEmbeddedNATS(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var out bytes.Buffer
	if err := run(ctx, config{mode: "demo", service: "echo"}, &out); err != nil {
		t.Fatalf("run demo: %v", err)
	}
	for _, want := range []string{
		"unary echo: hello over nats",
		"metadata: demo-trace:demo-user",
		"application error: code=42",
		"after error: still usable",
		"client stream: \"one two three\"",
		"server stream: received 3 messages",
		"bidi stream: echo:a, echo:b, echo:c",
		"pool: 4 concurrent unary RPCs succeeded",
		"new dial while draining: drpcnats: no listener for service \"echo\": nats: no responders available for request",
		"established session still works while draining",
		"resumed: fresh session",
		"demo finished",
	} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("demo output missing %q\noutput:\n%s", want, out.String())
		}
	}
}

// TestRunRejectsUnknownMode checks the mode dispatch error path.
func TestRunRejectsUnknownMode(t *testing.T) {
	if err := run(context.Background(), config{mode: "bogus"}, &bytes.Buffer{}); err == nil {
		t.Fatal("run accepted an unknown mode")
	}
	if err := run(context.Background(), config{mode: "server"}, &bytes.Buffer{}); err == nil {
		t.Fatal("server mode accepted an empty -url")
	}
	if err := run(context.Background(), config{mode: "client"}, &bytes.Buffer{}); err == nil {
		t.Fatal("client mode accepted an empty -url")
	}
}

// TestServerAndClientModes runs the two-process modes against one embedded
// NATS server and checks that server mode drains and stops on context cancel.
func TestServerAndClientModes(t *testing.T) {
	embedded, err := startEmbeddedNATS()
	if err != nil {
		t.Fatalf("start embedded NATS: %v", err)
	}
	defer embedded.stop()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- run(ctx, config{mode: "server", url: embedded.url, service: "echo"}, io.Discard)
	}()

	clientCtx, clientCancel := context.WithTimeout(ctx, 15*time.Second)
	defer clientCancel()
	deadline := time.Now().Add(5 * time.Second)
	var out bytes.Buffer
	for {
		out.Reset()
		err := runClientDemo(clientCtx, embedded.url, "echo", nil, &out)
		if err == nil {
			break
		}
		retryable := errors.Is(err, nats.ErrNoResponders) ||
			errors.Is(err, drpcnats.ErrRefused) ||
			errors.Is(err, context.DeadlineExceeded)
		if !retryable || time.Now().After(deadline) {
			t.Fatalf("client mode: %v", err)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(out.String(), "demo finished") {
		t.Fatalf("client output missing completion:\n%s", out.String())
	}

	cancel()
	select {
	case err := <-serveDone:
		if err != nil {
			t.Fatalf("server mode: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("server mode did not stop after context cancel")
	}
}
