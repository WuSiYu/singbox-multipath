package multipath

import (
	"bytes"
	"context"
	"math/rand"
	"testing"
)

// pnAck against a reference set.
func TestPacketAckModel(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	for round := 0; round < 300; round++ {
		var a, b pnAck
		setA, setB := map[uint32]bool{}, map[uint32]bool{}
		base := uint32(rng.Intn(3000) + 1)
		for i := 0; i < 400; i++ {
			pn := base + uint32(rng.Intn(600))
			if rng.Intn(2) == 0 {
				a.record(pn)
				setA[pn] = true
			} else {
				b.record(pn)
				setB[pn] = true
			}
			if rng.Intn(50) == 0 {
				base += uint32(rng.Intn(300))
			}
		}
		check := func(name string, x *pnAck, set map[uint32]bool) {
			var largest uint32
			for pn := range set {
				largest = max(largest, pn)
			}
			if x.largest != largest {
				t.Fatalf("%s largest %d want %d", name, x.largest, largest)
			}
			for pn := uint32(1); pn <= largest+5; pn++ {
				want := set[pn] && (pn == largest || largest-1-pn < ackRange)
				if x.has(pn) != want {
					t.Fatalf("%s round %d pn %d has=%v want %v (largest %d)", name, round, pn, x.has(pn), want, largest)
				}
			}
		}
		check("a", &a, setA)
		check("b", &b, setB)
		// wire round trip
		acks := [maxLegs]pnAck{a, b}
		got, present, rest, ok := readAcks(appendAcks(nil, &acks, 3))
		if !ok || present != 3 || len(rest) != 0 || got != acks {
			t.Fatal("ack wire round trip")
		}
		m := a
		m.merge(&b)
		union := map[uint32]bool{}
		// what merge may know: each side's knowledge is limited to its own window
		for pn := range setA {
			if a.has(pn) {
				union[pn] = true
			}
		}
		for pn := range setB {
			if b.has(pn) {
				union[pn] = true
			}
		}
		check("merge", &m, union)
	}
}

// FEC: any k shards of a batch, in any order, with parity indexes spread
// over legs, reconstruct exactly the data.
func TestFECRoundTripThroughWire(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	type shard struct {
		kind         byte
		seq          uint64
		index, total uint16
		data         []byte
	}
	for round := 0; round < 400; round++ {
		length := 1 + rng.Intn(fecMaxBatch)
		if rng.Intn(3) == 0 {
			length = 1 + rng.Intn(3*datagramPayload)
		}
		payload := make([]byte, length)
		rng.Read(payload)
		base := uint64(rng.Intn(100000))
		var sent []shard
		cfg := testCoreConfig()
		cfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			d := recoveryDatagram{kind: kind, leg: leg, counter: pn, seq: seq, offset: index, total: total, data: data}
			p, err := d.encode()
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			back, err := decodeRecoveryDatagram(p)
			if err != nil {
				t.Fatalf("decode kind %d index %d total %d len %d: %v", kind, index, total, len(data), err)
			}
			sent = append(sent, shard{back.kind, back.seq, back.offset, back.total, append([]byte(nil), back.data...)})
			return true
		}
		tx := &mpCore{cfg: cfg}
		_, k := batchGeometry(length)
		d := pendingDatagram{kind: recoveryUDPSegment, seq: base, data: payload, legs: 1, batch: true}
		total := k
		for id := range d.parity {
			n := rng.Intn(40)
			if rng.Intn(5) == 0 {
				n = rng.Intn(256)
			}
			n = min(n, fecMaxShards-total)
			d.parity[id] = uint8(n)
			total += n
			d.firstPN[id], d.parityPN[id] = 1, 1000
		}
		if failed := tx.sendBatch(d); len(failed) != 0 {
			t.Fatalf("failed %v", failed)
		}
		if len(sent) != total {
			t.Fatalf("sent %d shards, want %d", len(sent), total)
		}
		if total-k == 0 {
			continue
		}
		// keep a random subset of at least k shards, at least one data shard missing when possible
		rng.Shuffle(len(sent), func(i, j int) { sent[i], sent[j] = sent[j], sent[i] })
		keep := k + rng.Intn(total-k+1)
		rcfg := testCoreConfig()
		rcfg.DatagramFeedback = true
		rx, app := newCore(context.Background(), rcfg)
		rx.stateMu.Lock()
		rx.rx.Advertise(1 << 20)
		rx.rx.WindowEnd = 1 << 20
		rx.stateMu.Unlock()
		// the bytes before base arrive last, so the batch is not yet delivered
		for _, s := range sent[:keep] {
			if s.kind == recoveryUDPParity {
				rx.receiveParity(0, 1, s.seq, int(s.index), int(s.total), s.data)
			} else {
				rx.receiveDatagram(0, 1, s.seq, int(s.index), int(s.total), s.data)
			}
		}
		rx.stateMu.Lock()
		ranges := rx.rx.ReceivedRanges(64, 1<<20)
		batches := len(rx.fecBatches)
		rx.stateMu.Unlock()
		okRange := base == 0 || len(ranges) == 1 && ranges[0].Start == base && ranges[0].End == base+uint64(length)
		if !okRange {
			t.Fatalf("round %d: length %d k %d parity %v keep %d: received ranges %v (batches left %d)", round, length, k, d.parity, keep, ranges, batches)
		}
		if base > 0 {
			rx.receiveDatagram(0, 0, 0, 0, 0, make([]byte, min(base, datagramPayload)))
			for at := uint64(datagramPayload); at < base; at += datagramPayload {
				rx.receiveDatagram(0, 0, at, 0, 0, make([]byte, min(base-at, datagramPayload)))
			}
		}
		rx.stateMu.Lock()
		var got []byte
		for data := rx.rx.Readable(); len(data) > 0; data = rx.rx.Readable() {
			got = append(got, data...)
			rx.rx.Consume(len(data))
		}
		rx.stateMu.Unlock()
		if uint64(len(got)) != base+uint64(length) || !bytes.Equal(got[base:], payload) {
			t.Fatalf("round %d: length %d k %d parity %v keep %d: decoded data differ (got %d bytes)", round, length, k, d.parity, keep, len(got))
		}
		app.Close()
		rx.Close()
	}
}
