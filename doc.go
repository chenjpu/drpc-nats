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

// Package drpcnats carries the drpc wire protocol over NATS.
//
// The package is a transport adapter, not a new RPC protocol. Listen returns a
// [Listener] (which implements [net.Listener] and adds drain controls) whose
// connections are NATS sessions, and Dial returns a [net.Conn] backed by a NATS
// session. Both implement drpc.Transport, so the rest of drpc runs unchanged on
// top of them:
//
//	// server
//	lis, err := drpcnats.Listen(nc, "cookies")
//	if err != nil {
//		return err
//	}
//	err = drpcserver.New(mux).Serve(ctx, lis)
//
//	// client
//	raw, err := drpcnats.Dial(ctx, nc, "cookies")
//	if err != nil {
//		return err
//	}
//	conn := drpcconn.New(raw)
//
// Each drpc connection owns one NATS session. A session uses four subjects
// derived from a prefix, a service name, and a random identifier:
//
//	<prefix>.<service>              client opens sessions (queue group)
//	<prefix>.<service>.c2s.<sid>    client to server byte stream
//	<prefix>.<service>.s2c.<sid>    server to client byte stream
//	<prefix>.<service>.ctrl.c2s.<sid> client to server control frames
//	<prefix>.<service>.ctrl.s2c.<sid> server to client control frames
//
// The byte stream is chunked into NATS messages with strict sequence numbers
// and a byte-credit window. A gap, duplicate, malformed frame, slow consumer,
// or flow-control violation fails the session; nothing is retransmitted. Those
// semantics match drpc's own rule that any transport error terminates the
// connection, and drpcpool dials a fresh session on the next RPC.
//
// The full wire specification is in docs/protocol.md.
package drpcnats
