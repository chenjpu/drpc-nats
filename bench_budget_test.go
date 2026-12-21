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
	"runtime"
	"testing"
)

// benchBudget is the allocation ceiling for one benchmark. The recorded
// values come from linux/amd64, which is the platform CI gates; allocs/op is
// deterministic across machines, bytes get a small margin for runtime
// variation between Go patch releases.
type benchBudget struct {
	name   string
	fn     func(*testing.B)
	allocs int64
	bytes  int64
}

// TestBenchmarkBudgets fails when a hot path allocates more than recorded.
//
// Only allocations gate: ns/op on a shared CI runner is too noisy for a
// meaningful ceiling. The test skips under -race (the race runtime allocates
// into the same counters) and on platforms other than linux/amd64, where the
// recorded numbers do not apply. CI runs it before the -race suite.
func TestBenchmarkBudgets(t *testing.T) {
	if raceEnabled {
		t.Skip("allocation counts include the race runtime; run without -race")
	}
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skipf("budgets were recorded on linux/amd64; this is %s/%s", runtime.GOOS, runtime.GOARCH)
	}
	budgets := []benchBudget{
		// One 8-byte echo round trip over default options.
		{name: "BenchmarkPingPong", fn: BenchmarkPingPong, allocs: 26, bytes: 2000},
		// 8 MiB one-way transfer in 32 KiB writes with default chunk/window.
		{name: "BenchmarkStream", fn: BenchmarkStream, allocs: 2600, bytes: 28 << 20},
		// One complete drpc unary RPC including NATS round trip.
		{name: "BenchmarkDRPCUnary", fn: BenchmarkDRPCUnary, allocs: 50, bytes: 5500},
	}
	for _, budget := range budgets {
		result := testing.Benchmark(budget.fn)
		allocs := result.AllocsPerOp()
		bytes := result.AllocedBytesPerOp()
		t.Logf("%s: %d allocs/op, %d B/op, %d ns/op, %s", budget.name, allocs, bytes, result.NsPerOp(), result.MemString())
		if allocs > budget.allocs {
			t.Errorf("%s allocates %d times per op, budget is %d: a hot path gained an allocation",
				budget.name, allocs, budget.allocs)
		}
		if bytes > budget.bytes {
			t.Errorf("%s allocates %d bytes per op, budget is %d: a hot path grew",
				budget.name, bytes, budget.bytes)
		}
	}
}
