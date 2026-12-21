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

package testgate

import (
	"os"
	"runtime"
	"strings"
	"testing"
)

// TestCheckReportsHeapGrowth holds more than the allowed slack, so Check must
// report it, and must clear the report once the ballast is released.
func TestCheckReportsHeapGrowth(t *testing.T) {
	baseline := Take()
	var growthErr error
	func() {
		ballast := make([]byte, heapSlack+(8<<20))
		for i := range ballast {
			ballast[i] = byte(i)
		}
		growthErr = baseline.Check()
		runtime.KeepAlive(ballast)
	}()
	if growthErr == nil {
		t.Fatal("Check accepted a heap above the slack")
	}
	if !strings.Contains(growthErr.Error(), "heap grew") {
		t.Fatalf("Check error = %v, want a heap report", growthErr)
	}

	if err := baseline.Check(); err != nil {
		t.Fatalf("Check after releasing the ballast: %v", err)
	}
}

// TestCheckReportsDescriptorGrowth holds more descriptors than the allowed
// slack. It covers the Linux gate; platforms without a descriptor count skip.
func TestCheckReportsDescriptorGrowth(t *testing.T) {
	baseline := Take()
	if baseline.descriptors < 0 {
		t.Skip("open descriptor count is unavailable on this platform")
	}
	files := make([]*os.File, 0, descriptorSlack()+8)
	defer func() {
		for _, file := range files {
			_ = file.Close()
		}
	}()
	for i := 0; i < descriptorSlack()+8; i++ {
		file, err := os.Open(os.DevNull)
		if err != nil {
			t.Fatalf("open %s: %v", os.DevNull, err)
		}
		files = append(files, file)
	}
	err := baseline.Check()
	if err == nil {
		t.Fatal("Check accepted more descriptors than the slack")
	}
	if !strings.Contains(err.Error(), "descriptors/handles grew") {
		t.Fatalf("Check error = %v, want a descriptor report", err)
	}

	for _, file := range files {
		_ = file.Close()
	}
	files = nil
	if err := baseline.Check(); err != nil {
		t.Fatalf("Check after closing the files: %v", err)
	}
}
