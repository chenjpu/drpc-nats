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

// Command echo runs a complete drpc-nats example. In its default demo mode it
// starts an in-process NATS server, serves the Echo service over drpc-nats, and
// runs a client that exercises unary RPCs, metadata, drpcerr codes, all three
// streaming shapes, drpcpool, and listener drain/resume. With -url it can talk
// to an existing NATS server; -mode=server and -mode=client run the two sides
// in separate processes.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/examples/echo/echopb"
	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcmux"
	"storj.io/drpc/drpcserver"
)

// config holds the command line settings of the example.
type config struct {
	mode    string
	url     string
	service string
}

func main() {
	if err := runMain(); err != nil {
		fmt.Fprintln(os.Stderr, "example:", err)
		os.Exit(1)
	}
}

// runMain parses flags and runs with a context canceled by Ctrl+C or SIGTERM.
// Keeping the deferred stop in a separate function lets main exit on error
// without skipping cleanup.
func runMain() error {
	var cfg config
	flag.StringVar(&cfg.mode, "mode", "demo", "run mode: demo, server, or client")
	flag.StringVar(&cfg.url, "url", "", "NATS server URL; empty starts an in-process server in demo mode")
	flag.StringVar(&cfg.service, "service", "echo", "drpc-nats service name")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	return run(ctx, cfg, os.Stdout)
}

// run dispatches on the configured mode.
func run(ctx context.Context, cfg config, out io.Writer) error {
	switch cfg.mode {
	case "demo":
		return runDemo(ctx, cfg, out)
	case "server":
		if cfg.url == "" {
			return errors.New("server mode requires -url")
		}
		return withServer(ctx, cfg.url, cfg.service, out, nil)
	case "client":
		if cfg.url == "" {
			return errors.New("client mode requires -url")
		}
		return runClientDemo(ctx, cfg.url, cfg.service, nil, out)
	default:
		return fmt.Errorf("unknown mode %q (want demo, server, or client)", cfg.mode)
	}
}

// printLine writes one line of demo output; output errors are ignored so the
// demo logic stays focused on the RPCs.
func printLine(out io.Writer, format string, args ...any) {
	_, _ = fmt.Fprintf(out, format+"\n", args...)
}

// runDemo starts an in-process NATS server unless -url was given, serves the
// Echo service, and runs the client demo against it.
func runDemo(ctx context.Context, cfg config, out io.Writer) error {
	url := cfg.url
	if url == "" {
		embedded, err := startEmbeddedNATS()
		if err != nil {
			return err
		}
		defer embedded.stop()
		url = embedded.url
		printLine(out, "started in-process NATS at %s", url)
	} else {
		printLine(out, "using NATS at %s", url)
	}
	return withServer(ctx, url, cfg.service, out, func(lis drpcnats.Listener) error {
		return runClientDemo(ctx, url, cfg.service, lis, out)
	})
}

// embeddedNATS is an in-process NATS server owned by the demo.
type embeddedNATS struct {
	url  string
	stop func()
}

// startEmbeddedNATS starts a loopback NATS server on a random port. It exists
// only so the example runs with a single command; production code connects to
// a NATS deployment instead.
func startEmbeddedNATS() (*embeddedNATS, error) {
	opts := &server.Options{Host: "127.0.0.1", Port: -1, NoLog: true, NoSigs: true}
	srv, err := server.NewServer(opts)
	if err != nil {
		return nil, fmt.Errorf("create in-process NATS: %w", err)
	}
	go srv.Start()
	if !srv.ReadyForConnections(10 * time.Second) {
		srv.Shutdown()
		return nil, errors.New("in-process NATS did not become ready")
	}
	return &embeddedNATS{
		url: srv.ClientURL(),
		stop: func() {
			srv.Shutdown()
			srv.WaitForShutdown()
		},
	}, nil
}

// withServer runs the Echo service over drpc-nats until ctx is canceled or fn
// returns. fn receives the server listener so it can exercise drain controls.
// When fn is nil it waits for cancellation and drains the listener before
// shutting down.
func withServer(ctx context.Context, url, service string, out io.Writer, fn func(drpcnats.Listener) error) (err error) {
	nc, err := nats.Connect(url, nats.Name("drpc-nats-echo-server"))
	if err != nil {
		return fmt.Errorf("connect NATS: %w", err)
	}
	defer nc.Close()

	lis, err := drpcnats.Listen(nc, service)
	if err != nil {
		return fmt.Errorf("listen %q: %w", service, err)
	}
	mux := drpcmux.New()
	if err := echopb.DRPCRegisterEcho(mux, &echoService{}); err != nil {
		return fmt.Errorf("register service: %w", err)
	}

	serveCtx, cancel := context.WithCancel(ctx)
	serveDone := make(chan error, 1)
	go func() { serveDone <- drpcserver.New(mux).Serve(serveCtx, lis) }()
	defer func() {
		cancel()
		if serveDone != nil {
			if serveErr := <-serveDone; serveErr != nil && err == nil {
				err = fmt.Errorf("serve: %w", serveErr)
			}
		}
	}()

	if fn != nil {
		return fn(lis)
	}
	printLine(out, "serving drpc-nats service %q; press Ctrl+C to stop", service)
	select {
	case <-ctx.Done():
		printLine(out, "draining service %q", service)
		if stopErr := lis.StopAccepting(); stopErr != nil && !errors.Is(stopErr, drpcnats.ErrClosed) {
			return fmt.Errorf("stop accepting: %w", stopErr)
		}
		return nil
	case serveErr := <-serveDone:
		serveDone = nil
		if serveErr != nil {
			return fmt.Errorf("serve: %w", serveErr)
		}
		return nil
	}
}
