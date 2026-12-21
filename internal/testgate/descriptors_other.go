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

//go:build !linux

package testgate

// openDescriptors is unavailable on this platform. GetProcessHandleCount on
// Windows counts runtime thread and event handles too, and those grow with test
// activity even when every test releases its own resources, so the count cannot
// separate a leak from normal scheduler churn. Sockets are still covered by
// natstest's listener registry; Linux, including CI, checks descriptors
// precisely. No error is returned: -1 here means "not supported", while a
// failed measurement on Linux is reported as an error.
func openDescriptors() (int, error) { return -1, nil }

func descriptorSlack() int { return 0 }
