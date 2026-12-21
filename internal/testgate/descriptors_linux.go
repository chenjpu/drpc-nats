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

//go:build linux

package testgate

import (
	"fmt"
	"os"
)

// openDescriptors counts the process's open file descriptors through procfs.
// Sockets and listeners are descriptors too, so this also backs up the NATS
// listener registry on a platform where leaked sockets would otherwise only
// show up as exhausted ports.
//
// A read error is returned rather than folded into the count: it is exactly
// what a descriptor leak into EMFILE produces, so the caller must treat it as a
// failed measurement, not as "no count on this platform".
func openDescriptors() (int, error) {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1, fmt.Errorf("read /proc/self/fd: %w", err)
	}
	return len(entries), nil
}

// descriptorSlack allows for descriptors the runtime or test framework opens
// lazily and keeps for the life of the process, such as the netpoll epoll and
// eventfd pair.
func descriptorSlack() int { return 16 }
