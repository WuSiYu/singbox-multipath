package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// datagramQueuePair is datagramPairOn (pure mode) with per-leg control of
// delivery (keep) and of local queueing (queued).
func datagramQueuePair(t *testing.T, keep func(leg byte, seq uint64, try int) bool, queued func(leg byte) bool) (left, right *mpCore, leftApp, rightApp net.Conn) {
	t.Helper()
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	var mu sync.Mutex
	tries := make(map[[2]uint64]int)
	leftCfg := cfg
	leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
	leftCfg.DatagramLegs = func() byte { return 3 }
	leftCfg.DatagramState = &datagramLegState{}
	for id := range leftCfg.DatagramState.rtt {
		leftCfg.DatagramState.rtt[id].observe(5 * time.Millisecond)
	}
	leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		if kind != recoveryUDPSegment {
			return true
		}
		if queued != nil && !queued(leg) {
			return false
		}
		mu.Lock()
		tries[[2]uint64{uint64(leg), seq}]++
		try := tries[[2]uint64{uint64(leg), seq}]
		mu.Unlock()
		if keep == nil || keep(leg, seq, try) {
			right.receiveDatagram(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
		}
		return true
	}
	rightCfg := cfg
	rightCfg.DatagramFeedback, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, cfg.SmallRate, 3
	rightCfg.DatagramLegs = func() byte { return 3 }
	rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		if kind == recoveryUDPAck {
			left.receiveDatagramFeedback(append([]byte(nil), data...))
		}
		return true
	}
	left, leftApp = newCore(context.Background(), leftCfg)
	right, rightApp = newCore(context.Background(), rightCfg)
	t.Cleanup(func() {
		leftApp.Close()
		rightApp.Close()
		left.Close()
		right.Close()
	})
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, a, b)
	}
	waitLegsReady(t, left, 0, 1)
	return
}

// A leg that cannot queue a piece's datagram does not send it to a stream
// while another leg carries it.
func TestDatagramOneLegUnqueuedKeepsOtherCopy(t *testing.T) {
	left, _, leftApp, rightApp := datagramQueuePair(t, nil, func(leg byte) bool { return leg == 0 })
	exchangeMessages(t, leftApp, rightApp, 20, 3000)
	if stream, total := left.datagramStreamB.Load(), left.datagramOnlyB.Load(); stream*10 > total {
		t.Fatalf("leg0 delivered every datagram, yet %d of %d bytes also went on a stream", stream, total)
	}
}

// refusingMemory refuses page admissions from..to (counted from one).
type refusingMemory struct {
	inner              stream.PageMemory
	attempts, from, to int
	rejected           int
}

func (m *refusingMemory) Acquire(head bool) bool {
	m.attempts++
	if m.attempts > m.from && m.attempts <= m.to {
		m.rejected++
		return false
	}
	return m.inner.Acquire(head)
}
func (m *refusingMemory) Release(head bool) { m.inner.Release(head) }

// Pieces the receiver acknowledged by packet number but whose pages its
// memory refused (more separate ranges than it remembers) are still
// repaired: the connection head does not wait forever.
func TestDatagramEvictedPiecesAreRepaired(t *testing.T) {
	keep := func(leg byte, seq uint64, try int) bool {
		if seq < 1000 {
			return true
		}
		// every other piece of a frame is lost in transit once, on both legs
		return !(try == 1 && ((seq-1000)%4096)/datagramPayload%2 == 1)
	}
	left, right, leftApp, rightApp := datagramQueuePair(t, keep, nil)
	mem := &refusingMemory{inner: right, from: 1, to: 61}
	right.stateMu.Lock()
	right.rx = stream.NewReceiver(16<<20, mem)
	right.rx.Advertise(uint64(right.cfg.FrameSize))
	right.stateMu.Unlock()
	exchangeMessages(t, leftApp, rightApp, 1, 1000) // page 0 admitted
	const size = 100 << 10
	message := bytes.Repeat([]byte{7}, size)
	go leftApp.Write(message)
	buffer := make([]byte, size)
	_ = rightApp.SetReadDeadline(time.Now().Add(6 * time.Second))
	n, err := io.ReadFull(rightApp, buffer)
	left.stateMu.Lock()
	pending := 0
	for i := left.datagramHead; i < len(left.datagramPieces); i++ {
		if p := left.datagramPieces[i]; !p.acked && p.end() > left.tx.Una {
			pending++
		}
	}
	una, next := left.tx.Una, left.tx.Next
	queue := len(left.repairQueue)
	left.stateMu.Unlock()
	right.stateMu.Lock()
	rxNext, maxSeen := right.rx.Next, right.rx.MaxSeen
	dropped := right.rx.DroppedRanges(64, 1<<62)
	right.stateMu.Unlock()
	t.Logf("read %d/%d err=%v; rejected page admissions %d; sender una=%d next=%d pieces pending=%d repair queue=%d; receiver next=%d maxSeen=%d dropped ranges now=%v; stream repair bytes=%d fallback=%d",
		n, size, err, mem.rejected, una, next, pending, queue, rxNext, maxSeen, dropped, left.datagramStreamB.Load(), left.fallbackB.Load())
	if err != nil {
		t.Errorf("transfer stalled: %d pieces tracked, %d dropped ranges, %d bytes unacknowledged", pending, len(dropped), next-una)
	}
}

// The largest feedback datagram encodes and decodes.
func TestMaxFeedbackDatagramEncodes(t *testing.T) {
	flow := flowMessage{Next: 1, Limit: 1 << 30, Seq: 9, Flags: flowFlagPressure}
	for i := 0; i < maxFlowNACKs; i++ {
		flow.NACKs = append(flow.NACKs, stream.Range{Start: uint64(10 + 100*i), End: uint64(20 + 100*i)})
	}
	var sacks []stream.Range
	for i := 0; i < maxFlowSACKs+5; i++ {
		sacks = append(sacks, stream.Range{Start: uint64(1000 + 100*i), End: uint64(1050 + 100*i)})
	}
	var acks [maxLegs]pnAck
	data := encodeFlowSACKs(wireFrame{typ: frameTypeWindow, flow: flow}, sacks, &acks, 7, [maxLegs]legReport{{1e6}, {1e6}, {1e6}}, 7)
	p, err := recoveryDatagram{kind: recoveryUDPAck, data: data, state: recoveryState{epoch: 1}}.encode()
	if err != nil {
		t.Fatal(err)
	}
	d, err := decodeRecoveryDatagram(p)
	if err != nil {
		t.Fatal(err)
	}
	r := bytes.NewReader(d.data[1:])
	m, err := readFlow(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := readSACKs(d.data[len(d.data)-r.Len():], m.Next); !ok {
		t.Fatal("extras do not decode")
	}
}

// A steady 1.8 Mbit/s flow leaves the burst rate at that; when more comes,
// the pacer's backlog (gaps under burstGap) raises it until the leg itself
// limits, instead of holding the pacer at the old rate.
func TestPacerLeavesAppLimitedRate(t *testing.T) {
	var meter burstMeter
	base := time.Now().Add(-4 * time.Second)
	// a 1.8 Mbit/s download relayed as datagrams: 1128 bytes every 5 ms for 2 s
	for i := 0; i < 400; i++ {
		meter.observe(1128, base.Add(time.Duration(i)*5*time.Millisecond))
	}
	seeded := meter.estimate(time.Now())
	t.Logf("after an app-limited 225 KB/s run the leg's burst rate is %.0f B/s", seeded)
	if seeded == 0 || seeded > 300e3 {
		t.Fatalf("unexpected seed %v", seeded)
	}
	// The leg itself is fast: what the pacer writes arrives at once.
	var p legPacer
	var delivered atomic.Int64
	var maxDelay atomic.Int64
	p.init(func() float64 { return meter.estimate(time.Now()) }, func(b []byte, _ netip.AddrPort) error {
		now := time.Now()
		meter.observe(len(b), now)
		delivered.Add(int64(len(b)))
		sent := time.Unix(0, int64(uint64(b[0])<<56|uint64(b[1])<<48|uint64(b[2])<<40|uint64(b[3])<<32|uint64(b[4])<<24|uint64(b[5])<<16|uint64(b[6])<<8|uint64(b[7])))
		if d := int64(now.Sub(sent)); d > maxDelay.Load() {
			maxDelay.Store(d)
		}
		return nil
	})
	// Sessions offer 1.5 MB/s of datagrams (a few small flows) for 4 s.
	start := time.Now()
	offered, refused := 0, 0
	for time.Since(start) < 4*time.Second {
		for want := int(time.Since(start).Seconds() * 1.5e6); offered < want; offered += 1128 {
			packet := make([]byte, 1128)
			ns := uint64(time.Now().UnixNano())
			for i := 0; i < 8; i++ {
				packet[i] = byte(ns >> (56 - 8*i))
			}
			if !p.send(packet, netip.AddrPort{}) {
				refused++
			}
		}
		time.Sleep(time.Millisecond)
	}
	p.mu.Lock()
	backlog := p.bytes
	p.mu.Unlock()
	rate := meter.estimate(time.Now())
	t.Logf("offered %d B in 4 s, delivered %d B, refused %d datagrams, backlog %d B, worst queueing delay %v, burst rate now %.0f B/s",
		offered, delivered.Load(), refused, backlog, time.Duration(maxDelay.Load()), rate)
	p.close()
	if rate < 1.5e6 || refused != 0 || time.Duration(maxDelay.Load()) > time.Second {
		t.Errorf("leg delivers instantly, yet the pacer is held to %.0f B/s (x1.25): %d B queued, %d datagrams refused, worst delay %v", rate, backlog, refused, time.Duration(maxDelay.Load()))
	}
}
