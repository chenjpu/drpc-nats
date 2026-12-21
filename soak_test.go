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
	"io"
	"net"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats"
	"github.com/chenjpu/drpc-nats/internal/testpb"
	"github.com/nats-io/nats.go"
	"storj.io/drpc/drpcconn"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmetadata"
	"storj.io/drpc/drpcpool"
)

const (
	// soakDefaultDuration keeps a short soak in every regular test run so the
	// workload and its resource checks cannot rot between releases. Set
	// DRPCNATS_SOAK_DURATION (for example 10m) for a real soak, or 0 to skip.
	soakDefaultDuration = 3 * time.Second
	// soakDefaultWorkers bounds concurrency on small CI runners.
	soakDefaultWorkers = 4
	// soakOpCount is the number of operations in one workload cycle.
	soakOpCount = 9
	// soakHeapSlack is how much live heap the finished soak may retain over
	// its pre-workload baseline after two GCs. A per-session leak across a long
	// soak is far larger; allocator and runtime caches are far smaller.
	soakHeapSlack = 8 << 20
	// soakGoroutineSlack allows transient runtime goroutines while failing on
	// a per-session watcher or timer leak.
	soakGoroutineSlack = 8
)

// soakStats counts completed workload operations so a soak that silently
// stopped doing work is visible in the test output.
type soakStats struct {
	sessions     atomic.Int64
	unary        atomic.Int64
	meta         atomic.Int64
	appErr       atomic.Int64
	clientStream atomic.Int64
	serverStream atomic.Int64
	bidiStream   atomic.Int64
	canceled     atomic.Int64
	drained      atomic.Int64
	resumed      atomic.Int64
	dialRetries  atomic.Int64
}

func (s *soakStats) String() string {
	return fmt.Sprintf(
		"sessions=%d unary=%d meta=%d app_err=%d client_stream=%d server_stream=%d bidi=%d canceled=%d drained=%d resumed=%d dial_retries=%d",
		s.sessions.Load(), s.unary.Load(), s.meta.Load(), s.appErr.Load(),
		s.clientStream.Load(), s.serverStream.Load(), s.bidiStream.Load(),
		s.canceled.Load(), s.drained.Load(), s.resumed.Load(), s.dialRetries.Load(),
	)
}

// TestSoak churns sessions, streams, cancellations, pool reconnects, and
// listener drain/resume for a bounded time, then checks that heap and
// goroutine counts return to the pre-workload baseline. The default run is a
// few seconds; DRPCNATS_SOAK_DURATION extends it for release soaks.
func TestSoak(t *testing.T) {
	duration := soakDuration(t)
	if duration == 0 {
		t.Skip("soak disabled (DRPCNATS_SOAK_DURATION=0)")
	}
	runSoak(t, duration, soakWorkers(t))
}

// soakDuration reads the soak length from DRPCNATS_SOAK_DURATION.
func soakDuration(t *testing.T) time.Duration {
	t.Helper()
	raw := os.Getenv("DRPCNATS_SOAK_DURATION")
	if raw == "" {
		return soakDefaultDuration
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		t.Fatalf("DRPCNATS_SOAK_DURATION=%q: want a non-negative duration such as 30s or 10m", raw)
	}
	return d
}

// soakWorkers reads the worker count from DRPCNATS_SOAK_WORKERS.
func soakWorkers(t *testing.T) int {
	t.Helper()
	raw := os.Getenv("DRPCNATS_SOAK_WORKERS")
	if raw == "" {
		return soakDefaultWorkers
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n < 1 || n > 32 {
		t.Fatalf("DRPCNATS_SOAK_WORKERS=%q: want an integer in [1, 32]", raw)
	}
	return n
}

// runSoak starts the echo service, runs the workload for duration, and checks
// the process resources after everything is closed.
func runSoak(t *testing.T, duration time.Duration, workers int) {
	t.Helper()
	// A smaller chunk and window than the defaults make the large unary
	// payload exercise credit-based flow control with far less data.
	soakOpts := []drpcnats.Option{
		drpcnats.WithChunkSize(16 << 10),
		drpcnats.WithWindow(256 << 10),
	}
	listenOpts := append(append([]drpcnats.Option{}, soakOpts...), drpcnats.WithMaxSessions(64))
	ee := startEcho(t, listenOpts...)
	clientNC, err := nats.Connect(ee.url, nats.Name("drpc-nats-soak"), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect soak client: %v", err)
	}
	stats := &soakStats{}
	pool := drpcpool.New[string, *drpcconn.Conn](drpcpool.Options{Capacity: 8})
	var closeOnce sync.Once
	cleanup := func() {
		closeOnce.Do(func() {
			_ = pool.Close()
			clientNC.Close()
		})
	}
	defer cleanup()

	baselineHeap, baselineGoroutines := soakSample()
	t.Logf("soak start: duration=%v workers=%d heap=%d goroutines=%d", duration, workers, baselineHeap, baselineGoroutines)

	workCtx, cancelWork := context.WithCancel(context.Background())
	defer cancelWork()
	errCh := make(chan error, 1)
	report := func(err error) {
		if err == nil {
			return
		}
		select {
		case errCh <- err:
		default:
		}
		cancelWork()
	}
	dialFn := func(ctx context.Context, _ string) (*drpcconn.Conn, error) {
		raw, err := soakDial(ctx, clientNC, soakOpts, stats)
		if err != nil {
			return nil, err
		}
		return drpcconn.New(raw), nil
	}

	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			if err := soakWorker(workCtx, w, dialFn, pool, stats); err != nil {
				report(fmt.Errorf("worker %d: %w", w, err))
			}
		}(w)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		if err := soakDrainer(workCtx, ee.lis, stats); err != nil {
			report(fmt.Errorf("drainer: %w", err))
		}
	}()

	runErr := soakWait(t, duration, errCh, stats)
	cancelWork()
	wg.Wait()
	if runErr == nil {
		select {
		case runErr = <-errCh:
		default:
		}
	}
	cleanup()
	if runErr != nil {
		t.Fatalf("soak failed: %v", runErr)
	}

	limit := baselineGoroutines + soakGoroutineSlack
	if final := soakWaitGoroutines(limit, 5*time.Second); final > limit {
		t.Errorf("goroutines grew from %d to %d after soak (limit +%d)", baselineGoroutines, final, soakGoroutineSlack)
	}
	finalHeap, finalGoroutines := soakSample()
	var growth int64
	if finalHeap > baselineHeap {
		growth = int64(finalHeap - baselineHeap)
	}
	t.Logf("soak done: heap %d -> %d bytes (growth %d KiB), goroutines %d -> %d, %s",
		baselineHeap, finalHeap, growth>>10, baselineGoroutines, finalGoroutines, stats)
	if growth > soakHeapSlack {
		t.Errorf("heap grew from %d to %d bytes (%d MiB, limit %d MiB)",
			baselineHeap, finalHeap, growth>>20, soakHeapSlack>>20)
	}
	exercised := []struct {
		name  string
		count int64
	}{
		{"sessions", stats.sessions.Load()},
		{"unary", stats.unary.Load()},
		{"meta", stats.meta.Load()},
		{"app_err", stats.appErr.Load()},
		{"client_stream", stats.clientStream.Load()},
		{"server_stream", stats.serverStream.Load()},
		{"bidi", stats.bidiStream.Load()},
		{"canceled", stats.canceled.Load()},
		{"drained", stats.drained.Load()},
		{"resumed", stats.resumed.Load()},
	}
	for _, e := range exercised {
		if e.count == 0 {
			t.Errorf("soak did not exercise %s in %v", e.name, duration)
		}
	}
}

// soakWait runs the timed workload loop, logging resource checkpoints, and
// returns the first workload error or nil when duration elapses.
func soakWait(t *testing.T, duration time.Duration, errCh <-chan error, stats *soakStats) error {
	t.Helper()
	timer := time.NewTimer(duration)
	defer timer.Stop()
	checkEvery := duration / 5
	if checkEvery < 20*time.Millisecond {
		checkEvery = 20 * time.Millisecond
	}
	ticker := time.NewTicker(checkEvery)
	defer ticker.Stop()
	for {
		select {
		case <-timer.C:
			return nil
		case err := <-errCh:
			return err
		case <-ticker.C:
			heap, goroutines := soakSample()
			t.Logf("soak checkpoint: heap=%d MiB goroutines=%d %s", heap>>20, goroutines, stats)
		}
	}
}

// soakWorker alternates a fresh session, which churns dial/close, with an
// operation on a shared pool connection, which reuses and redials sessions.
func soakWorker(ctx context.Context, worker int, dialFn func(context.Context, string) (*drpcconn.Conn, error), pool *drpcpool.Pool[string, *drpcconn.Conn], stats *soakStats) error {
	pooled := testpb.NewDRPCEchoClient(pool.Get(ctx, defaultService, dialFn))
	for iter := 0; ; iter++ {
		if soakStopped(ctx) {
			return nil
		}
		err := soakFreshOp(ctx, worker, iter, dialFn, stats)
		if soakStopped(ctx) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("fresh iteration %d: %w", iter, err)
		}
		err = soakOp(ctx, (iter+3)%soakOpCount, worker, iter, pooled, stats)
		if soakStopped(ctx) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("pooled iteration %d: %w", iter, err)
		}
	}
}

// soakFreshOp dials a new session, runs one operation, and closes the session.
func soakFreshOp(ctx context.Context, worker, iter int, dialFn func(context.Context, string) (*drpcconn.Conn, error), stats *soakStats) error {
	conn, err := dialFn(ctx, defaultService)
	if err != nil {
		return fmt.Errorf("dial: %w", err)
	}
	defer func() { _ = conn.Close() }()
	return soakOp(ctx, iter%soakOpCount, worker, iter, testpb.NewDRPCEchoClient(conn), stats)
}

// soakDrainer repeatedly takes the listener out of rotation and puts it back
// while the workers are dialing and running RPCs.
func soakDrainer(ctx context.Context, lis drpcnats.Listener, stats *soakStats) error {
	for soakSleep(ctx, 60*time.Millisecond) {
		if err := lis.StopAccepting(); err != nil {
			return fmt.Errorf("StopAccepting: %w", err)
		}
		stats.drained.Add(1)
		if !soakSleep(ctx, 40*time.Millisecond) {
			if err := lis.ResumeAccepting(); err != nil {
				return fmt.Errorf("ResumeAccepting: %w", err)
			}
			return nil
		}
		if err := lis.ResumeAccepting(); err != nil {
			return fmt.Errorf("ResumeAccepting: %w", err)
		}
		stats.resumed.Add(1)
	}
	return nil
}

// soakDial opens a session, retrying only the errors that draining legitimately
// produces: no listener, a busy refusal, or a dropped open that times out.
func soakDial(ctx context.Context, nc *nats.Conn, opts []drpcnats.Option, stats *soakStats) (net.Conn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	dialOpts := make([]drpcnats.Option, 0, len(opts)+1)
	dialOpts = append(dialOpts, opts...)
	dialOpts = append(dialOpts, drpcnats.WithHandshakeTimeout(time.Second))
	for {
		raw, err := drpcnats.Dial(dialCtx, nc, defaultService, dialOpts...)
		if err == nil {
			stats.sessions.Add(1)
			return raw, nil
		}
		if dialCtx.Err() != nil {
			return nil, fmt.Errorf("dial attempt failed: %w (last error: %w)", dialCtx.Err(), err)
		}
		if !soakRetryableDial(err) {
			return nil, err
		}
		stats.dialRetries.Add(1)
		if !soakSleep(dialCtx, 5*time.Millisecond) {
			return nil, fmt.Errorf("dial retry canceled: %w (last error: %w)", dialCtx.Err(), err)
		}
	}
}

// soakRetryableDial reports whether a Dial error is an expected transient
// result of the drainer or of in-flight interest changes.
func soakRetryableDial(err error) bool {
	return errors.Is(err, nats.ErrNoResponders) ||
		errors.Is(err, drpcnats.ErrRefused) ||
		errors.Is(err, context.DeadlineExceeded)
}

// soakSleep waits for d or until ctx is done, reporting whether the full wait
// elapsed.
func soakSleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// soakStopped reports whether ctx ended. Wrapping the check keeps a worker's
// clean shutdown path distinct from an operation error.
func soakStopped(ctx context.Context) bool {
	return ctx.Err() != nil
}

// soakSample settles the heap and returns the live heap bytes and goroutines.
func soakSample() (uint64, int) {
	runtime.GC()
	runtime.GC()
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.HeapAlloc, runtime.NumGoroutine()
}

// soakWaitGoroutines waits up to within for the goroutine count to drop to
// limit, returning the last count observed.
func soakWaitGoroutines(limit int, within time.Duration) int {
	deadline := time.Now().Add(within)
	for {
		if n := runtime.NumGoroutine(); n <= limit {
			return n
		}
		if time.Now().After(deadline) {
			return runtime.NumGoroutine()
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// soakOp dispatches one workload operation. Independent operations keep the
// switch readable and make sure every RPC shape and cancellation path runs.
func soakOp(ctx context.Context, kind, worker, iter int, client testpb.DRPCEchoClient, stats *soakStats) error {
	switch kind {
	case 0:
		return soakUnary(ctx, client, soakPayload(worker*1000+iter, 64), &stats.unary)
	case 1:
		return soakUnary(ctx, client, soakPayload(iter, 8<<10), &stats.unary)
	case 2:
		return soakUnary(ctx, client, soakPayload(iter, 320<<10), &stats.unary)
	case 3:
		return soakMetadata(ctx, client, iter, stats)
	case 4:
		return soakClientStream(ctx, client, iter, stats)
	case 5:
		return soakServerStream(ctx, client, iter, stats)
	case 6:
		return soakBidiStream(ctx, client, iter, stats)
	case 7:
		return soakAppError(ctx, client, stats)
	case 8:
		return soakCancel(ctx, client, stats)
	default:
		return fmt.Errorf("unknown soak op %d", kind)
	}
}

// soakPayload builds a deterministic payload that differs per seed and size.
func soakPayload(seed, size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = byte(seed*31 + i*7)
	}
	return b
}

// soakUnary sends payload and requires the exact bytes back.
func soakUnary(ctx context.Context, client testpb.DRPCEchoClient, payload []byte, counter *atomic.Int64) error {
	resp, err := client.Unary(ctx, &testpb.Message{Data: payload})
	if err != nil {
		return fmt.Errorf("unary: %w", err)
	}
	if len(resp.Data) != len(payload) || !bytes.Equal(resp.Data, payload) {
		return fmt.Errorf("unary echoed %d bytes, want %d identical bytes", len(resp.Data), len(payload))
	}
	counter.Add(1)
	return nil
}

// soakMetadata checks that request metadata travels with smaller calls.
func soakMetadata(ctx context.Context, client testpb.DRPCEchoClient, iter int, stats *soakStats) error {
	trace := fmt.Sprintf("soak-trace-%d", iter)
	metaCtx := drpcmetadata.AddPairs(ctx, map[string]string{"trace": trace, "user": "soak"})
	resp, err := client.Unary(metaCtx, &testpb.Message{Data: []byte("meta")})
	if err != nil {
		return fmt.Errorf("metadata unary: %w", err)
	}
	if got, want := string(resp.Data), trace+":soak"; got != want {
		return fmt.Errorf("metadata echoed %q, want %q", got, want)
	}
	stats.meta.Add(1)
	return nil
}

// soakClientStream sends three chunks and checks their concatenation.
func soakClientStream(ctx context.Context, client testpb.DRPCEchoClient, iter int, stats *soakStats) error {
	stream, err := client.ClientStream(ctx)
	if err != nil {
		return fmt.Errorf("client stream open: %w", err)
	}
	var want []byte
	for part := range 3 {
		chunk := soakPayload(iter+part, 4<<10*(part+1))
		want = append(want, chunk...)
		if err := stream.Send(&testpb.Message{Data: chunk}); err != nil {
			return fmt.Errorf("client stream send %d: %w", part, err)
		}
	}
	resp, err := stream.CloseAndRecv()
	if err != nil {
		return fmt.Errorf("client stream close: %w", err)
	}
	if !bytes.Equal(resp.Data, want) {
		return fmt.Errorf("client stream echoed %d bytes, want %d identical bytes", len(resp.Data), len(want))
	}
	stats.clientStream.Add(1)
	return nil
}

// soakServerStream asks the server for a few messages and checks each one.
func soakServerStream(ctx context.Context, client testpb.DRPCEchoClient, iter int, stats *soakStats) error {
	const count = 3
	body := []byte(fmt.Sprintf("soak-server-%d", iter))
	req := make([]byte, 0, 1+len(body))
	req = append(req, byte(count))
	req = append(req, body...)
	stream, err := client.ServerStream(ctx, &testpb.Message{Data: req})
	if err != nil {
		return fmt.Errorf("server stream open: %w", err)
	}
	for i := range count {
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("server stream recv %d: %w", i, err)
		}
		want := append(append([]byte(nil), body...), byte(i))
		if !bytes.Equal(msg.Data, want) {
			return fmt.Errorf("server stream message %d = %q, want %q", i, msg.Data, want)
		}
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("server stream end = %w, want io.EOF", err)
	}
	stats.serverStream.Add(1)
	return nil
}

// soakBidiStream sends and receives in lockstep, then checks the clean end.
func soakBidiStream(ctx context.Context, client testpb.DRPCEchoClient, iter int, stats *soakStats) error {
	stream, err := client.BidiStream(ctx)
	if err != nil {
		return fmt.Errorf("bidi stream open: %w", err)
	}
	for part := range 3 {
		chunk := soakPayload(iter+part, 512*(part+1))
		if err := stream.Send(&testpb.Message{Data: chunk}); err != nil {
			return fmt.Errorf("bidi stream send %d: %w", part, err)
		}
		msg, err := stream.Recv()
		if err != nil {
			return fmt.Errorf("bidi stream recv %d: %w", part, err)
		}
		want := append([]byte("echo:"), chunk...)
		if !bytes.Equal(msg.Data, want) {
			return fmt.Errorf("bidi stream message %d = %q, want %q", part, msg.Data, want)
		}
	}
	if err := stream.CloseSend(); err != nil {
		return fmt.Errorf("bidi stream close send: %w", err)
	}
	if _, err := stream.Recv(); !errors.Is(err, io.EOF) {
		return fmt.Errorf("bidi stream end = %w, want io.EOF", err)
	}
	stats.bidiStream.Add(1)
	return nil
}

// soakAppError checks that drpcerr codes survive and the session stays usable.
func soakAppError(ctx context.Context, client testpb.DRPCEchoClient, stats *soakStats) error {
	_, err := client.Unary(ctx, &testpb.Message{Data: []byte("fail")})
	if err == nil {
		return errors.New("unary fail succeeded, want an application error")
	}
	if code := drpcerr.Code(err); code != 42 {
		return fmt.Errorf("drpcerr code = %d, want 42 (err: %w)", code, err)
	}
	resp, err := client.Unary(ctx, &testpb.Message{Data: []byte("after-error")})
	if err != nil {
		return fmt.Errorf("unary after application error: %w", err)
	}
	if string(resp.Data) != "after-error" {
		return fmt.Errorf("unary after application error echoed %q", resp.Data)
	}
	stats.appErr.Add(1)
	return nil
}

// soakCancel cancels a handler that blocks on its context, exercising the
// drpc semantics of closing the session and the pool's reconnect path.
func soakCancel(ctx context.Context, client testpb.DRPCEchoClient, stats *soakStats) error {
	cancelCtx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	_, err := client.Unary(cancelCtx, &testpb.Message{Data: []byte("hold")})
	if err == nil {
		return errors.New("hold unary succeeded, want cancellation")
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, context.Canceled) &&
		!strings.Contains(err.Error(), "canceled") && !strings.Contains(err.Error(), "deadline") {
		return fmt.Errorf("hold unary = %w, want a cancellation error", err)
	}
	stats.canceled.Add(1)
	return nil
}
