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
	"encoding/binary"
	"fmt"
)

// Wire format constants. docs/protocol.md is the normative specification.
const (
	protocolVersion = 1
	openMagic       = "DRPN"
	sidSize         = 16
	sidTokenLength  = 2 * sidSize

	// frameHeaderSize is the fixed prefix of every message on the data
	// subjects: one type byte followed by a big-endian uint64 sequence number.
	frameHeaderSize = 1 + 8

	openSize       = len(openMagic) + 1 + sidSize + 4 + 4
	acceptSize     = 1 + 1 + 4
	refuseMinSize  = 1 + 1 + 1
	creditSize     = 1 + 8
	maxRefuseBytes = 1 + 1 + 1 + 256

	// Message types on the data subjects. Sequence numbers are per data
	// subject and strictly increasing by one starting at zero.
	msgData = 0x01
	msgFin  = 0x02

	// Handshake replies on the server-to-client data subject.
	msgAccept = 0x03
	msgRefuse = 0x04

	// Message types on the control subjects. They carry no sequence number:
	// credits only grow the sender's allowance and a duplicate credit is
	// rejected, while pings and pongs are stateless.
	ctrlCredit = 0x10
	ctrlPing   = 0x11
	ctrlPong   = 0x12
)

// openFrame is the payload a client publishes on the open subject.
type openFrame struct {
	sid    [sidSize]byte
	chunk  int
	window int
}

// encodeOpen serializes an open frame.
func encodeOpen(f openFrame) []byte {
	buf := make([]byte, openSize)
	copy(buf[0:4], openMagic)
	buf[4] = protocolVersion
	copy(buf[5:5+sidSize], f.sid[:])
	// chunk and window come from validated options: [1, 16 MiB] and
	// [1, 1 GiB], both fitting uint32.
	binary.BigEndian.PutUint32(buf[5+sidSize:5+sidSize+4], uint32(f.chunk)) //nolint:gosec // chunk is validated to [1, 16 MiB].
	binary.BigEndian.PutUint32(buf[5+sidSize+4:openSize], uint32(f.window)) //nolint:gosec // window is validated to [1, 1 GiB].
	return buf
}

// parseOpen validates and decodes an open frame. bytes is the raw payload of
// the open message, and the whole slice is consumed.
func parseOpen(data []byte) (openFrame, error) {
	var f openFrame
	if len(data) != openSize {
		return f, protocolErrorf("open frame has %d bytes, want %d", len(data), openSize)
	}
	if string(data[0:4]) != openMagic {
		return f, protocolErrorf("open frame has a bad magic")
	}
	if data[4] != protocolVersion {
		return f, protocolErrorf("unsupported protocol version %d", data[4])
	}
	copy(f.sid[:], data[5:5+sidSize])
	chunk := binary.BigEndian.Uint32(data[5+sidSize : 5+sidSize+4])
	window := binary.BigEndian.Uint32(data[5+sidSize+4 : openSize])
	if chunk == 0 || chunk > maxChunkSize {
		return f, protocolErrorf("proposed chunk size %d out of range", chunk)
	}
	if window == 0 || window > maxWindowSize {
		return f, protocolErrorf("proposed window %d out of range", window)
	}
	f.chunk = int(chunk)
	f.window = int(window)
	return f, nil
}

// encodeAccept serializes the server's handshake reply with the chunk size
// both peers must use.
func encodeAccept(chunk int) []byte {
	buf := make([]byte, acceptSize)
	buf[0] = msgAccept
	buf[1] = protocolVersion
	binary.BigEndian.PutUint32(buf[2:acceptSize], uint32(chunk)) //nolint:gosec // chunk is validated to [1, 16 MiB].
	return buf
}

// parseAccept validates an accept reply.
func parseAccept(data []byte) (int, error) {
	if len(data) != acceptSize {
		return 0, protocolErrorf("accept frame has %d bytes, want %d", len(data), acceptSize)
	}
	if data[0] != msgAccept {
		return 0, protocolErrorf("unexpected frame type 0x%02x, want accept", data[0])
	}
	if data[1] != protocolVersion {
		return 0, protocolErrorf("unsupported protocol version %d", data[1])
	}
	chunk := binary.BigEndian.Uint32(data[2:acceptSize])
	if chunk == 0 || chunk > maxChunkSize {
		return 0, protocolErrorf("accepted chunk size %d out of range", chunk)
	}
	return int(chunk), nil
}

// refuseCode identifies why a server refused an open request.
type refuseCode uint8

const (
	refuseClosed   refuseCode = 1
	refuseBusy     refuseCode = 2
	refuseBadOpen  refuseCode = 3
	refuseInternal refuseCode = 4
)

// String returns the reason token used on the wire and in Dial errors.
func (c refuseCode) String() string {
	switch c {
	case refuseClosed:
		return "closed"
	case refuseBusy:
		return "busy"
	case refuseBadOpen:
		return "bad request"
	case refuseInternal:
		return "internal"
	default:
		return fmt.Sprintf("unknown(%d)", uint8(c))
	}
}

// encodeRefuse serializes a refusal. Reasons longer than 256 bytes are
// truncated so a refusal always fits in a single small NATS message.
func encodeRefuse(code refuseCode, reason string) []byte {
	if len(reason) > 256 {
		reason = reason[:256]
	}
	buf := make([]byte, 0, 3+len(reason))
	buf = append(buf, msgRefuse, protocolVersion, byte(code))
	buf = append(buf, reason...)
	return buf
}

// parseRefuse validates a refusal and returns its code and reason.
func parseRefuse(data []byte) (refuseCode, string, error) {
	if len(data) < refuseMinSize {
		return 0, "", protocolErrorf("refuse frame has %d bytes, want at least %d", len(data), refuseMinSize)
	}
	if len(data) > maxRefuseBytes {
		return 0, "", protocolErrorf("refuse frame has %d bytes, want at most %d", len(data), maxRefuseBytes)
	}
	if data[0] != msgRefuse {
		return 0, "", protocolErrorf("unexpected frame type 0x%02x, want refuse", data[0])
	}
	if data[1] != protocolVersion {
		return 0, "", protocolErrorf("unsupported protocol version %d", data[1])
	}
	return refuseCode(data[2]), string(data[3:]), nil
}

// encodeCredit serializes a flow-control credit for the peer's send
// direction.
func encodeCredit(amount uint64) []byte {
	buf := make([]byte, creditSize)
	buf[0] = ctrlCredit
	binary.BigEndian.PutUint64(buf[1:creditSize], amount)
	return buf
}

// parseCredit validates a credit frame.
func parseCredit(data []byte) (uint64, error) {
	if len(data) != creditSize {
		return 0, protocolErrorf("credit frame has %d bytes, want %d", len(data), creditSize)
	}
	if data[0] != ctrlCredit {
		return 0, protocolErrorf("unexpected control type 0x%02x, want credit", data[0])
	}
	amount := binary.BigEndian.Uint64(data[1:creditSize])
	if amount == 0 || amount > maxWindowSize {
		return 0, protocolErrorf("credit %d out of range", amount)
	}
	return amount, nil
}

// pingFrame and pongFrame are the one-byte heartbeat control frames. They are
// package-level because they are immutable and published frequently.
var (
	pingFrame = []byte{ctrlPing}
	pongFrame = []byte{ctrlPong}
)

// newDataFrame serializes one DATA chunk with its sequence number.
func newDataFrame(seq uint64, payload []byte) []byte {
	buf := make([]byte, frameHeaderSize+len(payload))
	buf[0] = msgData
	binary.BigEndian.PutUint64(buf[1:frameHeaderSize], seq)
	copy(buf[frameHeaderSize:], payload)
	return buf
}

// newFinFrame serializes a FIN frame with its sequence number.
func newFinFrame(seq uint64) []byte {
	buf := make([]byte, frameHeaderSize)
	buf[0] = msgFin
	binary.BigEndian.PutUint64(buf[1:frameHeaderSize], seq)
	return buf
}

// parseDataFrame validates a data-subject frame after the handshake and
// returns its type, sequence number and payload. DATA frames must carry at
// least one byte of payload; FIN frames must carry none.
func parseDataFrame(data []byte) (frameType byte, seq uint64, payload []byte, err error) {
	if len(data) < frameHeaderSize {
		return 0, 0, nil, protocolErrorf("data frame has %d bytes, want at least %d", len(data), frameHeaderSize)
	}
	frameType = data[0]
	seq = binary.BigEndian.Uint64(data[1:frameHeaderSize])
	payload = data[frameHeaderSize:]
	switch frameType {
	case msgData:
		if len(payload) == 0 {
			return 0, 0, nil, protocolErrorf("data frame carries an empty chunk")
		}
		return frameType, seq, payload, nil
	case msgFin:
		if len(payload) != 0 {
			return 0, 0, nil, protocolErrorf("FIN frame carries %d payload bytes", len(payload))
		}
		return frameType, seq, payload, nil
	default:
		return 0, 0, nil, protocolErrorf("unexpected frame type 0x%02x on a data subject", frameType)
	}
}

// sessionSubjects holds the five subjects that make up one session.
type sessionSubjects struct {
	open    string
	c2s     string
	s2c     string
	ctrlC2S string
	ctrlS2C string
}

// deriveSubjects returns the subject set for a session. prefix, service and
// sid must already be validated.
func deriveSubjects(prefix, service, sid string) sessionSubjects {
	open := prefix + "." + service
	return sessionSubjects{
		open:    open,
		c2s:     open + ".c2s." + sid,
		s2c:     open + ".s2c." + sid,
		ctrlC2S: open + ".ctrl.c2s." + sid,
		ctrlS2C: open + ".ctrl.s2c." + sid,
	}
}

// validSIDToken reports whether token is exactly 32 lowercase hex digits, the
// encoding of a 16-byte session identifier.
func validSIDToken(token string) bool {
	if len(token) != sidTokenLength {
		return false
	}
	for i := 0; i < len(token); i++ {
		c := token[i]
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
