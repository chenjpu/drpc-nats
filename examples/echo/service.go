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
	"context"
	"errors"
	"io"

	"github.com/chenjpu/drpc-nats/examples/echo/echopb"
	"storj.io/drpc/drpcerr"
	"storj.io/drpc/drpcmetadata"
)

// echoService implements echopb.DRPCEchoServer. It mirrors the commands used by
// the client demo: "meta" echoes request metadata, "fail" returns a drpcerr
// code, and everything else echoes the payload.
type echoService struct {
	echopb.DRPCEchoUnimplementedServer
}

func (s *echoService) Unary(ctx context.Context, in *echopb.Message) (*echopb.Message, error) {
	switch string(in.Data) {
	case "fail":
		return nil, drpcerr.WithCode(errors.New("kaboom"), 42)
	case "meta":
		md, _ := drpcmetadata.Get(ctx)
		return &echopb.Message{Data: []byte(md["trace"] + ":" + md["user"])}, nil
	default:
		return &echopb.Message{Data: in.Data}, nil
	}
}

func (s *echoService) ClientStream(stream echopb.DRPCEcho_ClientStreamStream) error {
	var all []byte
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		all = append(all, msg.Data...)
	}
	return stream.SendAndClose(&echopb.Message{Data: all})
}

func (s *echoService) ServerStream(in *echopb.Message, stream echopb.DRPCEcho_ServerStreamStream) error {
	if len(in.Data) == 0 {
		return nil
	}
	count := int(in.Data[0])
	body := in.Data[1:]
	for i := range count {
		msg := append(append([]byte(nil), body...), byte(i))
		if err := stream.Send(&echopb.Message{Data: msg}); err != nil {
			return err
		}
	}
	return nil
}

func (s *echoService) BidiStream(stream echopb.DRPCEcho_BidiStreamStream) error {
	for {
		msg, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
		if err := stream.Send(&echopb.Message{Data: append([]byte("echo:"), msg.Data...)}); err != nil {
			return err
		}
	}
}
