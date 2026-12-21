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

// Package testgate adds end-of-run checks that no single test can perform.
// After all tests and their cleanups finish, the test binary must not retain a
// growing heap or open file descriptors/handles. Both are coarse backstops:
// the soak test measures heap growth over time precisely, and the termination
// matrix asserts that per-call registries drain.
package testgate

import (
	"fmt"
	"os"
	"runtime"
	"strings"
)

const (
	// heapSlack is how much heap growth a test binary may retain after its
	// tests. The runtime keeps caches and test infrastructure keeps its own
	// bookkeeping, so zero growth is not expected; a real leak in one call per
	// test is far smaller. Anything above this threshold is worth investigating
	// and is reported rather than silently accepted.
	heapSlack = 32 << 20
)

// Snapshot is the resource baseline captured before a test binary runs.
type Snapshot struct {
	heap        uint64
	descriptors int
	// descriptorErr records why the descriptor count is unavailable when the
	// cause is a failed measurement rather than a platform without the count.
	descriptorErr error
}

// Take captures the baseline. It must run before testing.M.Run starts the
// tests, and it settles the heap once so the baseline does not include garbage
// that a later GC would reclaim.
func Take() Snapshot {
	settle()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	descriptors, descriptorErr := openDescriptors()
	return Snapshot{
		heap:          stats.HeapAlloc,
		descriptors:   descriptors,
		descriptorErr: descriptorErr,
	}
}

// Check reports heap and descriptor/handle growth since the snapshot. It runs
// one more GC first so unreachable memory and finalizer-closed descriptors are
// not mistaken for leaks.
//
// A descriptor count that cannot be measured is an error, not a pass: the
// path this gate exists for is exactly the one where a leak exhausts
// RLIMIT_NOFILE, and at that point reading /proc/self/fd starts failing too. A
// platform that never exposes a count reports no error and is skipped instead.
func (s Snapshot) Check() error {
	settle()
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	descriptors, descriptorErr := openDescriptors()
	if os.Getenv("DRPCNATS_TESTGATE_DEBUG") != "" {
		fmt.Fprintf(
			os.Stderr,
			"testgate: heap %d -> %d bytes, descriptors %d -> %d\n",
			s.heap, stats.HeapAlloc, s.descriptors, descriptors,
		)
	}

	var reports []string
	if stats.HeapAlloc > s.heap {
		if grew := stats.HeapAlloc - s.heap; grew > heapSlack {
			reports = append(reports, fmt.Sprintf(
				"heap grew %d MiB after all tests (limit %d MiB)",
				grew>>20, uint64(heapSlack)>>20,
			))
		}
	}
	switch {
	case s.descriptorErr != nil:
		reports = append(reports, fmt.Sprintf(
			"open descriptor/handle baseline could not be measured: %v",
			s.descriptorErr,
		))
	case descriptorErr != nil:
		reports = append(reports, fmt.Sprintf(
			"open descriptors/handles could not be measured at check time: %v",
			descriptorErr,
		))
	case s.descriptors >= 0 && descriptors >= 0:
		if grew := descriptors - s.descriptors; grew > descriptorSlack() {
			reports = append(reports, fmt.Sprintf(
				"open descriptors/handles grew from %d to %d (limit +%d)",
				s.descriptors, descriptors, descriptorSlack(),
			))
		}
	}
	if len(reports) == 0 {
		return nil
	}
	return fmt.Errorf(
		"testgate: the test binary retained resources after all tests:\n  %s",
		strings.Join(reports, "\n  "),
	)
}

// settle runs the collector twice so the second HeapAlloc measurement reflects
// live objects rather than objects that were only unreachable.
func settle() {
	runtime.GC()
	runtime.GC()
}
