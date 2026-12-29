package multipath

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math"
	"net"
	"reflect"
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
	M "github.com/sagernet/sing/common/metadata"
)

func recoveryFuzzSeeds(f *testing.F) {
	state := recoveryState{epoch: 9, mask: 3, udp: 1, udpMask: 3}
	seeds := []recoveryDatagram{
		{kind: recoveryUDPPing, leg: 1, state: state},
		{kind: recoveryUDPData, address: M.ParseSocksaddr("1.2.3.4:53"), total: 3, data: []byte("abc"), state: state},
		{kind: recoveryUDPSegment, leg: 1, counter: 5, seq: 1 << 20, data: bytes.Repeat([]byte{1}, 100), state: state},
		{kind: recoveryUDPSegment, leg: 0, counter: 6, seq: 1 << 20, offset: 1, total: 1500, data: bytes.Repeat([]byte{2}, 750), state: state},
		{kind: recoveryUDPParity, leg: 1, counter: 7, seq: 1 << 20, offset: 2, total: 1500, data: bytes.Repeat([]byte{3}, 750), state: state},
		{kind: recoveryUDPAck, leg: 0, counter: 8, data: encodeFlow(wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: 10, Limit: 20}}), state: state},
	}
	for _, d := range seeds {
		if p, err := d.encode(); err == nil {
			f.Add(p)
		}
	}
	if p, err := (recoveryDatagram{kind: recoveryUDPPing, leg: 1, seq: 7, state: state}).encodeAuthenticated("secret", time.Unix(1700000000, 0)); err == nil {
		f.Add(p)
	}
}

// Every recovery datagram that decodes encodes again and decodes to the
// same fields.
func FuzzRecoveryDatagram(f *testing.F) {
	recoveryFuzzSeeds(f)
	f.Fuzz(func(t *testing.T, p []byte) {
		d, err := decodeRecoveryDatagram(p)
		if err != nil {
			return
		}
		if d.kind == recoveryUDPData && d.address.String() != string(p[64:64+int(binary.BigEndian.Uint16(p[60:62]))]) {
			// The address is parsed: another spelling of it is fine.
			return
		}
		again, err := d.encode()
		if err != nil {
			t.Fatalf("decoded datagram kind %d does not encode: %v", d.kind, err)
		}
		e, err := decodeRecoveryDatagram(again)
		if err != nil {
			t.Fatalf("re-encoded datagram kind %d does not decode: %v", d.kind, err)
		}
		if !reflect.DeepEqual(d, e) {
			t.Fatalf("round trip differs:\n%+v\n%+v", d, e)
		}
	})
}

// What follows a feedback frame in its datagram copy decodes without
// panicking, and what decodes encodes to the same.
func FuzzFlowSACKs(f *testing.F) {
	var acks [maxLegs]pnAck
	acks[1] = pnAck{largest: 300, bits: [4]uint64{5, 0, 1 << 63, 7}}
	var reports [maxLegs]legReport
	reports[0].rate = 100 * rateUnit
	full := encodeFlowSACKs(wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: 1000}}, []stream.Range{{Start: 1100, End: 1200}, {Start: 1500, End: 1501}}, &acks, 2, reports, 1)
	f.Add(full[1+flowFixedSize:], uint64(1000))
	f.Add([]byte{0, 0}, uint64(0))
	f.Add([]byte{1, 0, 0, 0, 1, 0, 0, 0, 1, 1, 0}, uint64(math.MaxUint64-3))
	f.Fuzz(func(t *testing.T, data []byte, next uint64) {
		x, ok := readSACKs(data, next)
		if !ok {
			return
		}
		for _, r := range x.sacks {
			if r.Start < next || r.End <= r.Start || r.End-next > math.MaxUint32 {
				if r.End-next > math.MaxUint32 {
					return // beyond what an encoder writes
				}
				t.Fatalf("range %+v from next %d", r, next)
			}
		}
		frame := wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: next}}
		encoded := encodeFlowSACKs(frame, x.sacks, &x.acks, x.ackLegs, x.reports, x.present)
		prefix := len(encodeFlow(frame))
		if len(encoded) == prefix {
			if len(x.sacks) != 0 || x.ackLegs != 0 || x.present != 0 {
				t.Fatal("extras lost")
			}
			return
		}
		y, ok := readSACKs(encoded[prefix:], next)
		if !ok {
			t.Fatal("re-encoded extras do not decode")
		}
		if len(x.sacks) == 0 {
			x.sacks = y.sacks[:0]
		}
		if !reflect.DeepEqual(x, y) {
			t.Fatalf("round trip differs:\n%+v\n%+v", x, y)
		}
	})
}

// The recovery control messages and the hello response reject malformed
// input without panicking; what decodes encodes to the same.
func FuzzRecoveryControlAndHelloResponse(f *testing.F) {
	var message [recoveryControlSize]byte
	message[0] = 1
	var queries recoverySessionQueries
	queries.count = 2
	queries.ids[1][3] = 9
	buffer := &bytesConn{}
	_ = writeRecoveryResponse(buffer, message, queries)
	f.Add(buffer.Bytes())
	buffer = &bytesConn{}
	_ = writeHelloResponse(buffer, helloResponse{Status: helloStatusOK, FrameSize: 32768})
	f.Add(buffer.Bytes())
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		if m, q, err := readRecoveryResponse(bytes.NewReader(data)); err == nil {
			out := &bytesConn{}
			if err := writeRecoveryResponse(out, m, q); err != nil {
				t.Fatal(err)
			}
			m2, q2, err := readRecoveryResponse(bytes.NewReader(out.Bytes()))
			if err != nil || m2 != m || q2 != q {
				t.Fatalf("recovery response round trip: %v", err)
			}
		}
		conn := &bytesConn{}
		conn.Write(data)
		if response, err := readHelloResponse(conn); err == nil {
			out := &bytesConn{}
			if err := writeHelloResponse(out, response); err != nil {
				t.Fatal(err)
			}
			again, err := readHelloResponse(out)
			if err != nil || again != response {
				t.Fatalf("hello response round trip: %v %+v %+v", err, response, again)
			}
		}
		if status, err := decodeSenderStatus(data); err == nil {
			if got, err := decodeSenderStatus(encodeSenderStatus(status)); err != nil || !reflect.DeepEqual(got, status) {
				t.Fatalf("sender status round trip: %v", err)
			}
		}
	})
}

// fuzzReceiver is a receiving core that takes datagrams and sends nothing.
func fuzzReceiver(t *testing.T, fec bool) (*mpCore, net.Conn) {
	cfg := testCoreConfig()
	cfg.ReceiveWindowBytes = 1 << 20
	cfg.DatagramFeedback, cfg.DatagramFEC, cfg.PeerDatagramFEC, cfg.PeerSmallRate, cfg.DatagramLegMask = true, fec, fec, 1<<40, 3
	cfg.DatagramLegs = func() byte { return 3 }
	cfg.SendDatagram = func(byte, byte, uint32, uint64, uint16, uint16, []byte) bool { return true }
	core, app := newCore(context.Background(), cfg)
	t.Cleanup(func() {
		app.Close()
		core.Close()
	})
	return core, app
}

// Hostile datagrams of any kind, sequence and length leave the receiver
// within its bounds and never panic it.
func FuzzDatagramReceiver(f *testing.F) {
	f.Add([]byte{0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 5, 1, 2, 3, 4, 5})
	f.Add(bytes.Repeat([]byte{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 1, 5, 220, 0, 8}, 4))
	f.Fuzz(func(t *testing.T, script []byte) {
		core, _ := fuzzReceiver(t, true)
		for len(script) >= 18 {
			op := script[0] % 3
			leg := script[1] % (maxLegs + 1)
			pn := binary.BigEndian.Uint32(script[2:6])
			seq := binary.BigEndian.Uint64(script[6:14]) % (4 << 20)
			index := int(binary.BigEndian.Uint16(script[14:16]))
			batch := int(binary.BigEndian.Uint16(script[16:18]))
			script = script[18:]
			n := 0
			if len(script) > 0 {
				n = min(int(script[0])*8, len(script)-1)
				script = script[1:]
			}
			data := append([]byte(nil), script[:n]...)
			script = script[n:]
			switch op {
			case 0:
				core.receiveDatagram(leg, pn, seq, index, batch, data)
			case 1:
				core.receiveParity(leg, pn, seq, index%fecMaxShards, batch, data)
			case 2:
				core.receiveDatagramFeedback(append([]byte{frameTypeWindow}, data...))
			}
		}
		core.stateMu.Lock()
		defer core.stateMu.Unlock()
		if len(core.fecBatches) > fecBatchLimit {
			t.Fatalf("%d incomplete batches kept", len(core.fecBatches))
		}
		if core.rx.Next > core.rx.WindowEnd {
			t.Fatalf("next %d beyond window %d", core.rx.Next, core.rx.WindowEnd)
		}
	})
}

// An honest sender's datagrams, in any order, any of them repeated or
// missing and in any batch geometry, deliver only the sender's bytes: the
// application reads a prefix of the stream, and all of it once every byte
// arrived in some form.
func FuzzDatagramReceiveIntegrity(f *testing.F) {
	f.Add([]byte{0, 0, 0, 200, 1, 0, 1, 0, 2, 3, 0, 0, 0, 0})
	f.Add([]byte{1, 0, 0, 10, 0, 1, 4, 1, 3, 1, 2, 0, 0, 0, 0, 7, 2, 1})
	f.Fuzz(func(t *testing.T, script []byte) {
		const length = 48 << 10
		want := auditStream(len(script), length)
		core, app := fuzzReceiver(t, true)
		send := func(base, size int, shards []int) {
			// shards: indexes of the batch's shards to deliver, data first.
			if base >= length || size <= 0 {
				return
			}
			size = min(size, length-base, fecMaxBatch)
			piece, k := batchGeometry(size)
			parity := 0
			for _, s := range shards {
				parity = max(parity, s-k+1)
			}
			var encoded [][]byte
			if parity > 0 {
				enc, err := fecEncoder(k, parity)
				if err != nil {
					t.Fatal(err)
				}
				encoded = make([][]byte, k+parity)
				for i := range k {
					encoded[i] = make([]byte, piece)
					copy(encoded[i], want[base+i*piece:min(base+size, base+(i+1)*piece)])
				}
				for i := k; i < k+parity; i++ {
					encoded[i] = make([]byte, piece)
				}
				if err := enc.encode(encoded); err != nil {
					t.Fatal(err)
				}
			}
			for _, s := range shards {
				if s < k {
					from := base + s*piece
					to := min(base+size, from+piece)
					batch := size
					if k == 1 && len(shards) == 1 && parity == 0 {
						batch = 0 // a plain piece, as repairs send them
					}
					core.receiveDatagram(byte(s%2), 0, uint64(from), s, batch, append([]byte(nil), want[from:to]...))
				} else {
					core.receiveParity(byte(s%2), 0, uint64(base), s-k, size, append([]byte(nil), encoded[s]...))
				}
			}
		}
		for len(script) >= 4 {
			base := int(binary.BigEndian.Uint16(script[0:2])) % length
			size := int(script[2])*256 + 1
			count := int(script[3]) % 8
			script = script[4:]
			count = min(count, len(script))
			shards := make([]int, count)
			for i := range count {
				shards[i] = int(script[i]) % 48
			}
			script = script[count:]
			send(base, size, shards)
		}
		// Whatever arrived so far is a prefix of the stream.
		core.stateMu.Lock()
		next := int(core.rx.Next)
		core.stateMu.Unlock()
		got := make([]byte, next)
		_ = app.SetReadDeadline(time.Now().Add(2 * time.Second))
		if _, err := io.ReadFull(app, got); err != nil {
			t.Fatalf("reading %d delivered bytes: %v", next, err)
		}
		if !bytes.Equal(got, want[:next]) {
			t.Fatalf("delivered bytes differ from the stream within the first %d", next)
		}
		// Then every piece in plain form completes it.
		for base := 0; base < length; base += datagramPayload {
			end := min(length, base+datagramPayload)
			core.receiveDatagram(0, 0, uint64(base), 0, 0, append([]byte(nil), want[base:end]...))
		}
		rest := make([]byte, length-next)
		if _, err := io.ReadFull(app, rest); err != nil {
			t.Fatalf("reading the rest: %v", err)
		}
		if !bytes.Equal(rest, want[next:]) {
			t.Fatal("rest of the stream differs")
		}
	})
}
