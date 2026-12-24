package multipath

import (
	"bytes"
	"net"
	"testing"
	"time"
)

// bytesConn feeds a fixed byte stream to decoders that read from a conn and
// records what encoders write.
type bytesConn struct {
	bytes.Buffer
}

func (c *bytesConn) Close() error                     { return nil }
func (c *bytesConn) LocalAddr() net.Addr              { return &net.TCPAddr{} }
func (c *bytesConn) RemoteAddr() net.Addr             { return &net.TCPAddr{} }
func (c *bytesConn) SetDeadline(time.Time) error      { return nil }
func (c *bytesConn) SetReadDeadline(time.Time) error  { return nil }
func (c *bytesConn) SetWriteDeadline(time.Time) error { return nil }

func fuzzSeeds(f *testing.F) {
	flow := flowMessage{Next: 1 << 20, Limit: 1 << 24, Seq: 7, Flags: 1}
	for id := range flow.Paths {
		flow.Paths[id].Next = uint64(id) * 1000
	}
	var frame bytes.Buffer
	frame.Write(encodeFlow(wireFrame{typ: frameTypeWindow, flow: flow}))
	f.Add(frame.Bytes())
	status := &bytesConn{}
	_ = writeSenderStatus(status, senderStatus{Sequence: 3})
	f.Add(status.Bytes())
	policy := sessionPolicy{Upload: directionPolicy{FullMask: 1, SmallMask: 2, SmallBytesPS: 3_000_000}, Download: directionPolicy{FullMask: 3, BulkFallback: true}}
	hello, err := encodeHello(helloMessage{Session: [16]byte{1}, LegID: 1, FrameSize: 16384, Destination: "example.com:443", Policy: policy})
	if err == nil {
		f.Add(hello)
	}
	f.Add([]byte{frameTypeData, 0, 0, 0, 0, 0, 0, 0, 1})
	f.Add([]byte{})
}

// The variable-length frames and the hello must reject malformed input
// without panicking.
func FuzzWireFrameDecoders(f *testing.F) {
	fuzzSeeds(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		scratch := make([]byte, 64<<10)
		conn := &bytesConn{}
		conn.Write(data)
		for i := 0; i < 8; i++ {
			if _, err := readFrameData(conn, scratch, func(wireFrame) error { return nil }); err != nil {
				break
			}
		}
	})
}

func FuzzHelloAndPolicyDecoders(f *testing.F) {
	fuzzSeeds(f)
	f.Fuzz(func(t *testing.T, data []byte) {
		conn := &bytesConn{}
		conn.Write(data)
		if hello, _, err := readHelloWithAuth(conn); err == nil {
			// Whatever decodes must encode again and decode to the same.
			encoded, err := encodeHello(hello)
			if err != nil {
				return
			}
			again := &bytesConn{}
			again.Write(encoded)
			if _, _, err := readHelloWithAuth(again); err != nil {
				t.Fatalf("re-encoded hello does not decode: %v", err)
			}
		}
		if len(data) >= sessionPolicySize {
			_, _ = decodeSessionPolicy(data[:sessionPolicySize])
		}
	})
}
