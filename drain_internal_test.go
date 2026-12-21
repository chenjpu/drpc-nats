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

package drpcnats

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/chenjpu/drpc-nats/internal/natstest"
	"github.com/nats-io/nats.go"
)

// TestOnOpenRefusesWhileDraining covers the narrow race where an OPEN has
// already been delivered to the dispatcher when StopAccepting runs: onOpen must
// refuse it with a busy reason instead of creating a session after the
// listener was taken out of rotation.
func TestOnOpenRefusesWhileDraining(t *testing.T) {
	serverNC, srv := natstest.RunServer(t)
	lisIface, err := Listen(serverNC, "svc")
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	t.Cleanup(func() { _ = lisIface.Close() })
	lis, ok := lisIface.(*listener)
	if !ok {
		t.Fatalf("Listen returned %T, want *listener", lisIface)
	}
	if err := lis.StopAccepting(); err != nil {
		t.Fatalf("StopAccepting: %v", err)
	}

	clientNC, err := nats.Connect(srv.ClientURL(), nats.NoReconnect())
	if err != nil {
		t.Fatalf("connect client: %v", err)
	}
	t.Cleanup(clientNC.Close)

	var sid [sidSize]byte
	sid[0] = 0x42
	subj := deriveSubjects(DefaultPrefix, "svc", hex.EncodeToString(sid[:]))
	replies := make(chan *nats.Msg, 1)
	if _, err := clientNC.Subscribe(subj.s2c, func(m *nats.Msg) { replies <- m }); err != nil {
		t.Fatalf("subscribe replies: %v", err)
	}
	if err := clientNC.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}

	lis.onOpen(&nats.Msg{
		Subject: lis.openSubject,
		Reply:   subj.s2c,
		Data:    encodeOpen(openFrame{sid: sid, chunk: DefaultChunkSize, window: DefaultWindow}),
	})

	select {
	case reply := <-replies:
		code, reason, err := parseRefuse(reply.Data)
		if err != nil {
			t.Fatalf("parseRefuse: %v", err)
		}
		if code != refuseBusy {
			t.Fatalf("refuse code = %v (reason %q), want %v", code, reason, refuseBusy)
		}
	case <-time.After(internalTimeout):
		t.Fatal("no REFUSE for an open delivered while draining")
	}

	lis.mu.Lock()
	active := lis.active
	lis.mu.Unlock()
	if active != 0 {
		t.Fatalf("draining listener has %d sessions after refusing an open, want 0", active)
	}
}
