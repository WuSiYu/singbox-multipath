package multipath

import (
	"bytes"
	"context"
	"io"
	"math"
	"net"
	"net/netip"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

func TestSessionDatagramCodec(t *testing.T) {
	session := [16]byte{1, 2, 3}
	for _, d := range []recoveryDatagram{
		{kind: recoveryUDPSegment, leg: 1, session: session, seq: 1 << 40, counter: 77, data: bytes.Repeat([]byte{7}, datagramPayload)},
		// 2999 bytes: three shards of 1000, the last 999.
		{kind: recoveryUDPSegment, leg: 0, session: session, seq: 5000, counter: 1, offset: 2, total: 2999, data: bytes.Repeat([]byte{8}, 999)},
		{kind: recoveryUDPParity, leg: 2, session: session, seq: 3200, counter: 1 << 31, offset: 5, total: 2999, data: bytes.Repeat([]byte{9}, 1000)},
		{kind: recoveryUDPAck, leg: 2, session: session, data: encodeFlowSACKs(wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: 9, Limit: 99, Seq: 3}},
			[]stream.Range{{Start: 20, End: 30}}, &[maxLegs]pnAck{{largest: 9}, {}, {largest: 3}}, 5, [maxLegs]legReport{{rate: 2.5e6}}, 1)},
	} {
		d.state = recoveryState{epoch: 1}
		p, err := d.encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := decodeRecoveryDatagram(p)
		if err != nil || got.kind != d.kind || got.leg != d.leg || got.session != session || got.seq != d.seq || got.counter != d.counter ||
			got.offset != d.offset || got.total != d.total || !bytes.Equal(got.data, d.data) {
			t.Fatalf("kind %d: %+v %v", d.kind, got, err)
		}
	}
	for _, bad := range []recoveryDatagram{
		{kind: recoveryUDPSegment, data: make([]byte, datagramPayload+1)},
	} {
		bad.state = recoveryState{epoch: 1}
		if _, err := bad.encode(); err == nil {
			t.Fatalf("oversized kind %d encoded", bad.kind)
		}
	}
	// Kinds 5 and 6 (v16b-dev.3) are no longer accepted.
	for _, kind := range []byte{5, 6} {
		p, err := recoveryDatagram{kind: recoveryUDPPing, session: session, state: recoveryState{epoch: 1}}.encode()
		if err != nil {
			t.Fatal(err)
		}
		p[4] = kind
		p = append(p, 1, 2, 3)
		if _, err = decodeRecoveryDatagram(p); err == nil {
			t.Fatalf("kind %d decoded", kind)
		}
	}
	for _, bad := range []recoveryDatagram{
		{kind: recoveryUDPSegment},
		{kind: recoveryUDPSegment, offset: 3, total: 2000, data: make([]byte, 100)}, // beyond the batch
		{kind: recoveryUDPSegment, offset: 1, total: 2000, data: make([]byte, 100)}, // a middle piece is whole
		{kind: recoveryUDPSegment, offset: 1, data: make([]byte, 100)},              // an index without a batch
		{kind: recoveryUDPParity, total: 2000, data: make([]byte, 100)},             // a shard is a whole piece
		{kind: recoveryUDPParity, total: fecMaxBatch + 1, data: make([]byte, recoveryFragment)},
	} {
		bad.state = recoveryState{epoch: 1}
		p, err := bad.encode()
		if err != nil {
			continue
		}
		if _, err = decodeRecoveryDatagram(p); err == nil {
			t.Fatalf("invalid %+v decoded", bad)
		}
	}
}

// small_flow_datagrams is a per-direction policy bit: the sender of a
// direction sends data copies, its receiver feedback copies.
func TestSmallDatagramsPolicy(t *testing.T) {
	policy := sessionPolicy{Upload: directionPolicy{SmallDatagrams: true, QueueFrames: 64}, Download: directionPolicy{QueueFrames: 64}}
	data := policy.encode()
	decoded, err := decodeSessionPolicy(data[:])
	if err != nil || !decoded.Upload.SmallDatagrams || decoded.Download.SmallDatagrams {
		t.Fatalf("flag lost: %+v %v", decoded, err)
	}
	memory := newMemoryBudget(64<<20, false)
	client, err := configForPolicy(memory, 4096, policy.Upload, policy.Download)
	if err != nil || !client.DatagramData || client.DatagramFeedback {
		t.Fatalf("client: %+v %v", client, err)
	}
	server, err := configForPolicy(memory, 4096, policy.Download, policy.Upload)
	if err != nil || server.DatagramData || !server.DatagramFeedback {
		t.Fatalf("server: %+v %v", server, err)
	}
}

// small_flow_fec is a per-direction bit beside small_flow_datagrams, which
// it needs; its sender adds parity.
func TestSmallFECPolicy(t *testing.T) {
	policy := sessionPolicy{Upload: directionPolicy{SmallDatagrams: true, QueueFrames: 64}, Download: directionPolicy{SmallDatagrams: true, SmallFEC: true, DatagramLegs: 7, QueueFrames: 64}}
	data := policy.encode()
	decoded, err := decodeSessionPolicy(data[:])
	if err != nil || decoded != policy {
		t.Fatalf("decoded %+v: %v", decoded, err)
	}
	memory := newMemoryBudget(64<<20, false)
	client, _ := configForPolicy(memory, 4096, policy.Upload, policy.Download)
	server, _ := configForPolicy(memory, 4096, policy.Download, policy.Upload)
	if client.DatagramFEC || !client.PeerDatagramFEC || !server.DatagramFEC || server.PeerDatagramFEC {
		t.Fatalf("FEC: client tx=%v/rx=%v server tx=%v/rx=%v", client.DatagramFEC, client.PeerDatagramFEC, server.DatagramFEC, server.PeerDatagramFEC)
	}
	if err := (directionPolicy{SmallFEC: true, QueueFrames: 64}).validate(4096); err == nil {
		t.Fatal("small_flow_fec without small_flow_datagrams accepted")
	}
	data[0] |= 0x40
	if _, err := decodeSessionPolicy(data[:]); err == nil {
		t.Fatal("an unknown policy flag accepted")
	}
}

// Datagrams go on every UDP leg of the tier that carries the small flow's
// stream copies, joined to the session yet or not; backups only while
// only backups carry them.
func TestDatagramTier(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallMask = 1, 2 // leg2 is a backup
	c, legs := testTierCore(cfg)
	delete(c.legs, 1) // leg1 has not joined this session yet
	if got := c.datagramTierLocked(7); got != 3 {
		t.Fatalf("datagram legs %03b, want 011", got)
	}
	if got := c.datagramTierLocked(6); got != 2 {
		t.Fatalf("without leg0's UDP: %03b, want 010", got)
	}
	legs[0].path.Stale = true // the streams fall back to the backup
	if got := c.datagramTierLocked(7); got != 4 {
		t.Fatalf("on the backup tier: %03b, want 100", got)
	}
	c.legs = map[uint8]*mpLeg{}
	if got := c.datagramTierLocked(6); got != 2 {
		t.Fatalf("without legs: %03b, want 010", got)
	}
}

// Feedback lists up to maxFlowSACKs received ranges: a 100 KB page that
// lost a tenth of its pieces still has every received piece acknowledged.
func TestFlowSACKLimit(t *testing.T) {
	frame := wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: 0, Limit: 1 << 20, Seq: 1}}
	var sacks []stream.Range
	for i := range maxFlowSACKs + 5 {
		sacks = append(sacks, stream.Range{Start: uint64(i*2+1) * 1060, End: uint64(i*2+2) * 1060})
	}
	var acks [maxLegs]pnAck
	for id := range acks {
		acks[id] = pnAck{largest: 1000, bits: [ackRange / 64]uint64{1, 2, 3, 4}}
	}
	reports := [maxLegs]legReport{{rate: 1e6}, {rate: 2e6}, {rate: 3e6}}
	data := encodeFlowSACKs(frame, sacks, &acks, 7, reports, 7)
	if len(data) > maxFeedbackDatagram {
		t.Fatalf("%d bytes, limit %d", len(data), maxFeedbackDatagram)
	}
	x, ok := readSACKs(data[len(encodeFlow(frame)):], 0)
	if !ok || len(x.sacks) != maxFlowSACKs || x.sacks[maxFlowSACKs-1] != sacks[maxFlowSACKs-1] || x.acks != acks || x.ackLegs != 7 || x.present != 7 {
		t.Fatalf("decoded %d ranges, acks %b, reports %b", len(x.sacks), x.ackLegs, x.present)
	}
}

// Data arriving by datagram are acknowledged by datagram before any leg is
// ready: the client's first leg waits for the hello's reply on its stream.
func TestDatagramFeedbackBeforeLegReady(t *testing.T) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	// As a client: failover keeps the session's feedback due from its
	// start, before any leg is ready to carry it.
	policy := &recoveryPolicy{}
	policy.update(recoveryState{epoch: 1, mask: 3, udpMask: 3})
	cfg.Recovery = policy
	cfg.DatagramFeedback, cfg.PeerSmallRate, cfg.DatagramLegMask = true, cfg.SmallRate, 3
	cfg.DatagramLegs = func() byte { return 3 }
	acks := make(chan []byte, 16)
	cfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		if kind == recoveryUDPAck {
			select {
			case acks <- append([]byte(nil), data...):
			default:
			}
		}
		return true
	}
	c, app := newCore(context.Background(), cfg)
	defer c.Close()
	defer app.Close()
	release := make(chan struct{})
	defer close(release)
	a, b := net.Pipe()
	defer b.Close()
	if _, err := c.addLegWithReadPreamble(0, a, nil, func(net.Conn) error { <-release; return nil }); err != nil {
		t.Fatal(err)
	}
	select {
	case <-acks:
		t.Fatal("feedback datagram before any data arrived")
	case <-time.After(50 * time.Millisecond):
	}
	// The first datagram makes feedback by datagram possible: it goes at
	// once, not when the next timer or event wakes the session.
	c.receiveDatagram(0, 1, 0, 0, 0, bytes.Repeat([]byte{1}, 1000))
	deadline := time.After(100 * time.Millisecond)
	for {
		select {
		case data := <-acks:
			message, err := readFlow(bytes.NewReader(data[1:]))
			if err == nil && message.Next == 1000 {
				return
			}
		case <-deadline:
			t.Fatal("no feedback datagram acknowledged the data")
		}
	}
}

type gatedConn struct {
	net.Conn
	gate <-chan struct{}
}

func (c gatedConn) Write(p []byte) (int, error) {
	<-c.gate
	return c.Conn.Write(p)
}

// datagramTestModes are small_flow_datagrams without and with
// small_flow_fec.
var datagramTestModes = []string{"pure", "fec"}

// Datagrams deliver a small flow while every leg's stream is stuck, with
// their own repairs once some of them are lost.
func TestDatagramsDeliverAroundStuckLegs(t *testing.T) {
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) { testDatagramsAroundStuckLegs(t, mode) })
	}
}

func testDatagramsAroundStuckLegs(t *testing.T, mode string) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	cfg.DatagramFEC = mode == "fec"
	cfg.PeerDatagramFEC = cfg.DatagramFEC
	var left, right *mpCore
	var dropOdd atomic.Bool
	var pieces atomic.Uint64
	leftCfg := cfg
	leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
	leftCfg.DatagramLegs = func() byte { return 3 }
	leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		if kind == recoveryUDPSegment && !(dropOdd.Load() && pieces.Add(1)%2 == 1) {
			right.receiveDatagram(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
		}
		if kind == recoveryUDPParity {
			right.receiveParity(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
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
	var leftApp, rightApp net.Conn
	left, leftApp = newCore(context.Background(), leftCfg)
	right, rightApp = newCore(context.Background(), rightCfg)
	defer left.Close()
	defer right.Close()
	gate := make(chan struct{})
	var open sync.Once
	defer open.Do(func() { close(gate) })
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, gatedConn{Conn: a, gate: gate}, b)
	}
	waitLegsReady(t, left, 0, 1)
	payload := bytes.Repeat([]byte("datagram-copy-"), 20000)
	go func() {
		_, _ = leftApp.Write(payload)
		closeTestWrite(t, leftApp)
	}()
	first := make([]byte, cfg.FrameSize)
	_ = rightApp.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := io.ReadFull(rightApp, first); err != nil || !bytes.Equal(first, payload[:len(first)]) {
		t.Fatalf("datagrams did not deliver while the legs were stuck: %v", err)
	}
	dropOdd.Store(true)
	open.Do(func() { close(gate) })
	_ = rightApp.SetReadDeadline(time.Now().Add(10 * time.Second))
	rest, err := io.ReadAll(rightApp)
	if err != nil || !bytes.Equal(append(first, rest...), payload) {
		t.Fatalf("read %d of %d bytes: %v", len(first)+len(rest), len(payload), err)
	}
	if left.datagramTX.Load() == 0 || right.datagramUsed.Load() < uint64(len(first)) || right.datagramRX.Load() < right.datagramUsed.Load() {
		t.Fatalf("datagram counters: tx %d rx %d used %d", left.datagramTX.Load(), right.datagramRX.Load(), right.datagramUsed.Load())
	}
	leftApp.Close()
	rightApp.Close()
}

// The datagram budget gives a burst, then the refill rate, in whole
// datagrams.
func TestDatagramBudget(t *testing.T) {
	var b datagramBudget
	now := time.Unix(1000, 0)
	if got := b.take(datagramBurst, datagramRate, now); got != datagramBurst {
		t.Fatalf("a full burst gave %d", got)
	}
	if got := b.take(1, datagramRate, now); got != 0 {
		t.Fatal("budget exceeded within an instant")
	}
	// 50 ms refill 50000 bytes: 47 whole datagrams.
	if got := b.take(100_000, datagramRate, now.Add(50*time.Millisecond)); got != 47*datagramPayload {
		t.Fatalf("after 50 ms %d bytes", got)
	}
}

// Feedback goes as datagrams for a small flow, whether its data arrive as
// datagrams or on the streams, never on a backup; a bulk flow's feedback
// stays on the streams once its rate is known.
func TestDatagramFeedbackFollowsFlowKind(t *testing.T) {
	for _, mode := range []string{"small", "bulk", "datagrams"} {
		t.Run(mode, func(t *testing.T) {
			cfg := testCoreConfig()
			cfg.SmallRate = 1 << 40
			var sent, onBackup atomic.Uint64
			var right *mpCore
			leftCfg := cfg
			if mode == "datagrams" {
				leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
				leftCfg.DatagramLegs = func() byte { return 1 }
				leftCfg.DatagramState = &datagramLegState{}
				leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					if kind == recoveryUDPSegment {
						right.receiveDatagram(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
					}
					return true
				}
			}
			rightCfg := cfg
			rightCfg.FullMask = 1 // leg1 is a backup
			rightCfg.DatagramFeedback, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, cfg.SmallRate, 3
			if mode == "bulk" {
				rightCfg.PeerSmallRate = 8000 // bulk from 2000 bytes/s
			}
			rightCfg.DatagramLegs = func() byte { return 3 }
			rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
				if kind == recoveryUDPAck {
					sent.Add(1)
					if leg == 1 {
						onBackup.Add(1)
					}
				}
				return true
			}
			left, leftApp := newCore(context.Background(), leftCfg)
			right, rightApp := newCore(context.Background(), rightCfg)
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
			go func() { _, _ = io.Copy(io.Discard, rightApp) }()
			if mode != "bulk" {
				if _, err := leftApp.Write(bytes.Repeat([]byte("feedback-"), 4000)); err != nil {
					t.Fatal(err)
				}
				for deadline := time.Now().Add(time.Second); sent.Load() == 0 && time.Now().Before(deadline); {
					time.Sleep(5 * time.Millisecond)
				}
				if mode == "datagrams" && right.datagramRX.Load() == 0 {
					t.Fatal("no data arrived as datagrams")
				}
				if sent.Load() == 0 || onBackup.Load() != 0 {
					t.Fatalf("feedback datagrams %d, %d of them on the backup", sent.Load(), onBackup.Load())
				}
				return
			}
			// 400 KB/s on the streams: bulk once a rate is known.
			chunk := make([]byte, 4096)
			var atRate uint64
			feedbackBefore := right.legCounters[0].feedbackTX.Load()
			for start := time.Now(); time.Since(start) < 1500*time.Millisecond; time.Sleep(10 * time.Millisecond) {
				if _, err := leftApp.Write(chunk); err != nil {
					t.Fatal(err)
				}
				if atRate == 0 && time.Since(start) >= time.Second {
					atRate = sent.Load()
				}
			}
			if atRate == 0 || sent.Load() != atRate {
				t.Fatalf("feedback datagrams of a bulk flow: %d within its first second, %d after", atRate, sent.Load()-atRate)
			}
			if right.legCounters[0].feedbackTX.Load() == feedbackBefore {
				t.Fatal("no feedback on the streams")
			}
		})
	}
}

// datagramPair connects two cores by two legs over pipes. The left one
// sends its data as datagrams, which keep decides to deliver per leg and
// transmission on that leg (try counts from 1); the right one sends
// feedback datagrams, which keepFeedback decides to deliver. sent reports
// whether a data datagram counts as queued.
func datagramPair(t *testing.T, mode string, keep func(leg byte, seq uint64, try int) bool, keepFeedback func() bool, sent func() bool) (left, right *mpCore, leftApp, rightApp net.Conn) {
	return datagramPairOn(t, mode, 3, nil, keep, keepFeedback, sent)
}

// datagramPairOn is datagramPair with UDP working on the legs in udp only
// and the given leg paths; parity shards go through keep with try 0.
func datagramPairOn(t *testing.T, mode string, udp byte, paths *[maxLegs]datagramPath, keep func(leg byte, seq uint64, try int) bool, keepFeedback func() bool, sent func() bool) (left, right *mpCore, leftApp, rightApp net.Conn) {
	t.Helper()
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	cfg.DatagramFEC = mode == "fec"
	cfg.PeerDatagramFEC = cfg.DatagramFEC
	var mu sync.Mutex
	tries := make(map[[2]uint64]int)
	leftCfg := cfg
	leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
	leftCfg.DatagramLegs = func() byte { return udp }
	leftCfg.DatagramState = &datagramLegState{}
	for id := range leftCfg.DatagramState.rtt {
		leftCfg.DatagramState.rtt[id].observe(5 * time.Millisecond)
	}
	if paths != nil {
		leftCfg.DatagramPaths = func() [maxLegs]datagramPath { return *paths }
	}
	leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		if kind == recoveryUDPParity {
			if keep == nil || keep(leg, seq+uint64(index), 0) {
				right.receiveParity(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
			}
			return true
		}
		if kind != recoveryUDPSegment {
			return true
		}
		if sent != nil && !sent() {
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
		if kind == recoveryUDPAck && (keepFeedback == nil || keepFeedback()) {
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
	return left, right, leftApp, rightApp
}

// exchangeMessages writes count messages of size bytes, each once the
// previous one arrived, as a request stream would, and checks every byte.
func exchangeMessages(t *testing.T, leftApp, rightApp net.Conn, count, size int) {
	t.Helper()
	buffer := make([]byte, size)
	for i := range count {
		message := bytes.Repeat([]byte{byte(i)}, size)
		if _, err := leftApp.Write(message); err != nil {
			t.Fatal(err)
		}
		_ = rightApp.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, err := io.ReadFull(rightApp, buffer); err != nil || !bytes.Equal(buffer, message) {
			t.Fatalf("message %d: %v", i, err)
		}
	}
}

func waitAcknowledged(t *testing.T, left *mpCore) {
	t.Helper()
	// The receiver's feedback follows within its spacing; then every
	// piece is acknowledged and forgotten.
	deadline := time.Now().Add(2 * time.Second)
	for {
		left.stateMu.Lock()
		pending := len(left.datagramPieces) - left.datagramHead
		acked := left.dgLargestAcked[0] + left.dgLargestAcked[1]
		left.stateMu.Unlock()
		if pending == 0 && acked > 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d pieces still tracked, packets acknowledged %v", pending, acked)
		}
		time.Sleep(time.Millisecond)
	}
}

// A small flow's data go only as datagrams on legs whose UDP works: the
// streams carry none of them. Without loss, FEC sends the data on one leg
// and a batch's worth of parity on the other.
func TestDatagramOnlySmallFlow(t *testing.T) {
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) {
			left, right, leftApp, rightApp := datagramPair(t, mode, nil, nil, nil)
			exchangeMessages(t, leftApp, rightApp, 20, 3000)
			for id := range 2 {
				if n := left.legCounters[id].txBytes.Load(); n != 0 {
					t.Fatalf("leg%d stream carried %d data bytes", id, n)
				}
			}
			copies := uint64(2)
			if mode == "fec" {
				copies = 1
				// 3000 bytes: three shards of 1000, as much parity as data;
				// more when the receive window splits a message in two
				// batches. A batch's parity follows its data, so the last
				// one's may still be on its way when the message arrived.
				deadline := time.Now().Add(2 * time.Second)
				for left.datagramParityB.Load() < 20*3000 || right.datagramParityRX.Load() != left.datagramParityB.Load() {
					if time.Now().After(deadline) {
						t.Fatalf("parity sent %d received %d", left.datagramParityB.Load(), right.datagramParityRX.Load())
					}
					time.Sleep(time.Millisecond)
				}
			}
			// The counters follow the sends the receiver already saw.
			deadline := time.Now().Add(2 * time.Second)
			for left.datagramTX.Load() < copies*20*3000 && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if left.datagramOnlyB.Load() != 20*3000 || left.datagramTX.Load() != copies*20*3000 {
				t.Fatalf("datagram bytes: once %d, all legs %d", left.datagramOnlyB.Load(), left.datagramTX.Load())
			}
			waitAcknowledged(t, left)
			if left.datagramRepaired.Load() != 0 {
				t.Fatalf("%d pieces repaired without loss", left.datagramRepaired.Load())
			}
		})
	}
}

// A leg whose UDP does not work carries stream copies of the data the
// other legs carry as datagrams, as for any small flow.
func TestDatagramStreamCopiesOnLegsWithoutUDP(t *testing.T) {
	left, _, leftApp, rightApp := datagramPairOn(t, "pure", 1, nil, func(leg byte, _ uint64, _ int) bool { return leg == 0 }, nil, nil)
	exchangeMessages(t, leftApp, rightApp, 10, 2000)
	if n := left.legCounters[0].txBytes.Load(); n != 0 {
		t.Fatalf("leg0 stream carried %d data bytes", n)
	}
	// Bytes acknowledged before the copy was due are not copied: how
	// many leg1 takes depends on timing, but it takes copies.
	deadline := time.Now().Add(2 * time.Second)
	for left.legCounters[1].txBytes.Load() < 2000 {
		if time.Now().After(deadline) {
			t.Fatalf("leg1 stream carried %d of %d bytes", left.legCounters[1].txBytes.Load(), 10*2000)
		}
		time.Sleep(time.Millisecond)
	}
	if left.datagramTX.Load() != 10*2000 {
		t.Fatalf("datagram bytes %d", left.datagramTX.Load())
	}
}

// Pieces lost on every leg are repaired as datagrams, not by the streams;
// FEC recovers them from parity instead.
func TestDatagramRepairsLosses(t *testing.T) {
	keep := func(leg byte, seq uint64, try int) bool {
		// Every other piece loses its first transmission on both legs,
		// every third its second as well. Parity (try 0) arrives.
		piece := seq / datagramPayload
		return !(try == 1 && piece%2 == 0 || try == 2 && piece%3 == 0)
	}
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) {
			left, right, leftApp, rightApp := datagramPair(t, mode, keep, nil, nil)
			exchangeMessages(t, leftApp, rightApp, 10, 4000)
			if mode == "fec" {
				if right.datagramDecodedB.Load() == 0 {
					t.Fatal("nothing recovered from parity")
				}
			} else if left.datagramRepairE.Load() == 0 {
				t.Fatal("no datagram repairs")
			}
			if left.datagramStreamB.Load() != 0 {
				t.Fatalf("stream repairs carried %d bytes", left.datagramStreamB.Load())
			}
			for id := range 2 {
				if n := left.legCounters[id].txBytes.Load(); n != 0 {
					t.Fatalf("leg%d stream carried %d data bytes", id, n)
				}
			}
			waitAcknowledged(t, left)
			if mode != "fec" && left.datagramRepaired.Load() == 0 {
				t.Fatal("repaired pieces not counted")
			}
		})
	}
}

// Lost feedback datagrams cost a spurious repair at most: the next
// feedback acknowledges both copies.
func TestDatagramLostFeedback(t *testing.T) {
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) {
			var n atomic.Uint64
			_, _, leftApp, rightApp := datagramPair(t, mode, nil, func() bool { return n.Add(1)%3 != 0 }, nil)
			exchangeMessages(t, leftApp, rightApp, 30, 1000)
		})
	}
}

// A piece whose datagrams never arrive goes on a stream after
// datagramTries transmissions, and one queued on no leg at once.
func TestDatagramFallsBackToStreams(t *testing.T) {
	for _, mode := range datagramTestModes {
		for _, tc := range []struct {
			name string
			keep func(byte, uint64, int) bool
			sent func() bool
		}{
			{"lost", func(byte, uint64, int) bool { return false }, nil},
			{"unqueued", nil, func() bool { return false }},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				left, right, leftApp, rightApp := datagramPair(t, mode, tc.keep, nil, tc.sent)
				started := time.Now()
				exchangeMessages(t, leftApp, rightApp, 3, 2000)
				// Parity on the other leg may recover some pieces first.
				if left.datagramStreamB.Load()+right.datagramDecodedB.Load() < 3*2000 {
					t.Fatalf("stream repairs carried %d bytes", left.datagramStreamB.Load())
				}
				// With FEC the batch's parity, queued on another leg, may
				// still deliver a piece whose own datagram no leg queued:
				// it waits for that, and may then be tried again.
				if tc.sent != nil && mode != "fec" && left.datagramRepairE.Load() != 0 {
					t.Fatalf("%d datagram repairs of pieces queued on no leg", left.datagramRepairE.Load())
				}
				if elapsed := time.Since(started); elapsed > 3*time.Second {
					t.Fatalf("fallback took %v", elapsed)
				}
			})
		}
	}
}

// Data written before any leg completed its handshake go on the streams:
// the peer does not know the session yet and would drop datagrams.
func TestDatagramWaitsForConfirmedLeg(t *testing.T) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	cfg.DatagramData, cfg.DatagramLegMask = true, 3
	cfg.DatagramLegs = func() byte { return 3 }
	c, legs := testTierCore(cfg)
	for _, leg := range legs {
		// Early-write legs still waiting for their hello response.
		leg.ready.Store(false)
		leg.readPreamble = func(net.Conn) error { return nil }
	}
	if c.smallDatagramLegsLocked(3) != 0 {
		t.Fatal("datagrams before a leg was confirmed")
	}
	legs[1].ready.Store(true)
	if c.smallDatagramLegsLocked(3) != 3 {
		t.Fatal("no datagrams on every leg once one was confirmed")
	}
	c.cfg.Server = true
	legs[1].ready.Store(false)
	if c.smallDatagramLegsLocked(3) != 3 {
		t.Fatal("a server waits for confirmation")
	}
	c.sendRate.Store(c.cfg.SmallRate)
	if c.smallDatagramLegsLocked(3) != 0 {
		t.Fatal("a fast flow sends datagrams")
	}
}

// The fastest leg carries enough shards that it alone delivers a batch
// with fecLegTarget probability, the others with fecBackupTarget; without
// loss, one batch's worth.
func TestFECPlan(t *testing.T) {
	for _, tc := range []struct {
		k      int
		loss   float64
		target float64
		want   int
	}{
		{1, 0, fecLegTarget, 1}, {18, 0.001, fecLegTarget, 18}, {1, 0.2, fecLegTarget, 2}, {2, 0.2, fecLegTarget, 4},
		{5, 0.2, fecLegTarget, 9}, {18, 0.2, fecLegTarget, 27}, {5, 0.35, fecLegTarget, 12},
		// A one-piece message: 3 copies at 20% loss, 5 at 35%.
		{1, 0.2, fecBackupTarget, 1}, {1, 0.35, fecLegTarget, 3}, {1, 0.35, fecBackupTarget, 2}, {5, 0.2, fecBackupTarget, 7},
	} {
		got := fecShards(tc.k, tc.loss, tc.target)
		if got != tc.want || binomialTail(got, tc.k, 1-tc.loss) < tc.target {
			t.Errorf("k=%d loss %.3f target %.2f: %d shards (want %d)", tc.k, tc.loss, tc.target, got, tc.want)
		}
	}
	c := &mpCore{cfg: coreConfig{DatagramState: &datagramLegState{}}}
	c.dgPaths = [maxLegs]datagramPath{{loss: 0.2, rtt: 100 * time.Millisecond}, {loss: 0.2, rtt: 60 * time.Millisecond}}
	data, parity := c.fecPlanLocked(3, 5)
	if data != 2 || parity != [maxLegs]uint8{7, 4, 0} {
		t.Fatalf("data on %b, parity %v", data, parity)
	}
	// A leg losing more than fecMaxLoss carries one parity shard, to keep
	// its estimate current; one losing half has parity sized for that.
	c.dgPaths[0].loss, c.dgPaths[1].loss = 0.7, 0.5
	data, parity = c.fecPlanLocked(3, 5)
	if want := uint8(fecShards(5, 0.5, fecLegTarget) - 5); data != 2 || parity != [maxLegs]uint8{1, want, 0} {
		t.Fatalf("data on %b, parity %v, want %d on leg 1", data, parity, want)
	}
}

// With 20% loss on both legs, parity recovers most lost pieces without a
// repair round trip.
func TestFECRecoversRandomLoss(t *testing.T) {
	paths := [maxLegs]datagramPath{{loss: 0.2, rtt: 5 * time.Millisecond}, {loss: 0.2, rtt: 8 * time.Millisecond}}
	var mu sync.Mutex
	state := uint64(12345)
	keep := func(byte, uint64, int) bool {
		mu.Lock()
		defer mu.Unlock()
		state = state*6364136223846793005 + 1442695040888963407
		return state>>40%100 >= 20
	}
	left, right, leftApp, rightApp := datagramPairOn(t, "fec", 3, &paths, keep, nil, nil)
	exchangeMessages(t, leftApp, rightApp, 40, 8000)
	waitAcknowledged(t, left)
	pieces := uint64(40 * 9)
	if right.datagramDecodedB.Load() == 0 || left.datagramRepairE.Load() > pieces/10 {
		t.Fatalf("decoded %d bytes, %d repairs of %d pieces", right.datagramDecodedB.Load(), left.datagramRepairE.Load(), pieces)
	}
}

func TestLegReportsCodec(t *testing.T) {
	reports := [maxLegs]legReport{{rate: 2.5e6}, {}, {rate: 0}}
	data := appendLegReports(nil, reports, 5)
	got, present := readLegReports(data)
	if present != 5 || got[0].rate != 2.5e6 || got[2].rate != 0 {
		t.Fatalf("%v %b", got, present)
	}
	if _, present := readLegReports(data[:len(data)-1]); present != 0 {
		t.Fatal("a truncated report decoded")
	}
	var state datagramLegState
	now := time.Unix(1000, 0)
	state.storeReport(got, present, now)
	if rate := state.peerBurstRate(0, now.Add(time.Minute)); rate != 2.5e6 {
		t.Fatalf("burst rate %v", rate)
	}
	if rate := state.peerBurstRate(0, now.Add(rateFresh)); rate != 0 {
		t.Fatal("a stale rate used")
	}
	if _, ok := state.lossEstimate(0); ok {
		t.Fatal("a loss estimate before any packet")
	}
	for i := range 100 {
		state.observeLoss(0, i%5 == 0)
	}
	if loss, ok := state.lossEstimate(0); !ok || loss < 0.15 || loss > 0.25 {
		t.Fatalf("loss %.3f %v, want 0.2", loss, ok)
	}

}

// The burst meter takes the arrival rate of back-to-back datagrams: a
// faster burst at once, a slower one a quarter of the way; bursts too short
// to tell and acknowledgements are ignored.
func TestBurstMeter(t *testing.T) {
	var b burstMeter
	now := time.Unix(1000, 0)
	burst := func(n, size int, spacing time.Duration) {
		for range n {
			b.observe(size, now)
			now = now.Add(spacing)
		}
		now = now.Add(50 * time.Millisecond)
	}
	burst(10, 1000, 100*time.Microsecond)
	burst(100, 100, 50*time.Microsecond) // acknowledgements
	if rate := b.estimate(now); rate != 0 {
		t.Fatalf("a 10-datagram burst and acknowledgements gave %v", rate)
	}
	burst(32, 1000, 100*time.Microsecond) // 10 MB/s
	if rate := b.estimate(now); math.Abs(rate-10e6) > 1e3 {
		t.Fatalf("rate %v, want 10e6", rate)
	}
	burst(32, 1000, 200*time.Microsecond) // 5 MB/s: a quarter of the way down
	if rate := b.estimate(now); math.Abs(rate-8.75e6) > 1e3 {
		t.Fatalf("rate %v, want 8.75e6", rate)
	}
	if rate := b.estimate(now.Add(rateFresh)); rate != 0 {
		t.Fatal("a stale rate used")
	}
}

// The pacer writes a burst of pacerBurst at once and the rest at a quarter
// above the leg's rate, in order; without a rate it writes everything at
// once.
func TestLegPacer(t *testing.T) {
	for _, rate := range []float64{0, 1e6} {
		var p legPacer
		var mu sync.Mutex
		var times []time.Duration
		var order []byte
		start := time.Now()
		done := make(chan struct{})
		p.init(func() float64 { return rate }, func(b []byte, _ netip.AddrPort) error {
			mu.Lock()
			defer mu.Unlock()
			times = append(times, time.Since(start))
			order = append(order, b[0])
			if len(order) == 150 {
				close(done)
			}
			return nil
		})
		for i := range 150 {
			packet := make([]byte, 1000)
			packet[0] = byte(i)
			if !p.send(packet, netip.AddrPort{}) {
				t.Fatalf("rate %v: datagram %d not taken", rate, i)
			}
		}
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("rate %v: %d written", rate, len(order))
		}
		mu.Lock()
		for i, b := range order {
			if b != byte(i) {
				t.Fatalf("rate %v: datagram %d written as %d", rate, b, i)
			}
		}
		last := times[len(times)-1]
		immediate := 0
		for _, at := range times {
			if at < 3*time.Millisecond {
				immediate++
			}
		}
		mu.Unlock()
		if rate == 0 && last > 100*time.Millisecond {
			t.Fatalf("without a rate the last after %v", last)
		}
		// 85 of 1000 bytes after the burst at 1.25 MB/s take 68 ms.
		if rate > 0 && (immediate < 60 || immediate > 72 || last < 50*time.Millisecond || last > 300*time.Millisecond) {
			t.Fatalf("%d at once, the last after %v", immediate, last)
		}
		p.close()
	}
}

// An acknowledgement names the largest packet number and which of the
// ackRange below it arrived, however they arrive.
func TestPacketAcks(t *testing.T) {
	var a pnAck
	for _, pn := range []uint32{5, 3, 9, 300, 299, 44} {
		a.record(pn)
	}
	for pn, want := range map[uint32]bool{300: true, 299: true, 44: true, 9: false /* beyond the range */, 45: false, 301: false, 0: false} {
		if a.has(pn) != want {
			t.Fatalf("pn %d: %v", pn, !want)
		}
	}
	var b pnAck
	for pn := uint32(1); pn <= 1000; pn++ {
		if pn%7 != 0 {
			b.record(pn)
		}
	}
	for pn := uint32(1000 - ackRange); pn <= 1000; pn++ {
		if b.has(pn) != (pn%7 != 0) {
			t.Fatalf("pn %d", pn)
		}
	}
	acks := [maxLegs]pnAck{a, {}, b}
	data := appendAcks(nil, &acks, 5)
	got, present, rest, ok := readAcks(append(data, 0xee))
	if !ok || present != 5 || got[0] != a || got[2] != b || len(rest) != 1 {
		t.Fatalf("decoded %b ok %v rest %d", present, ok, len(rest))
	}
	if _, _, _, ok := readAcks(data[:len(data)-1]); ok {
		t.Fatal("a truncated acknowledgement decoded")
	}
}

// A packet is lost once a packet sent after it on its leg was acknowledged
// and it is 5/4 of the round trip old; a piece is repaired only when all
// its copies are lost. The acknowledged largest packet samples the leg's
// round trip.
func TestPacketLossDetection(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	c.cfg.DatagramState = &datagramLegState{}
	c.cfg.DatagramState.rtt[1].r = legRTT{srtt: 60 * time.Millisecond, rttvar: 10 * time.Millisecond, latest: 60 * time.Millisecond}
	now := time.Unix(1000, 0)
	for i := range 6 {
		seq := uint64(i * 1000)
		c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: seq, length: 1000, firstAt: now, sentAt: now, tries: 1})
		for leg := range 2 {
			c.sendPacketLocked(leg, seq, 0, now)
			c.datagramPieces[i].inFlight[leg]++
		}
	}
	pending := func() (out []int) {
		for _, p := range c.datagramPieces {
			n := 0
			for _, k := range p.inFlight {
				n += int(k)
			}
			if !p.waiting() {
				n = -n
			}
			out = append(out, n)
		}
		return
	}
	// Leg 0 delivers pieces 3 and 4 after 50 ms: the earlier ones are not
	// lost yet, they may only be late.
	var ack pnAck
	ack.record(4)
	ack.record(5)
	c.onAckLocked(0, &ack, now.Add(50*time.Millisecond))
	if r := c.cfg.DatagramState.rtt[0].get(); r.srtt != 50*time.Millisecond {
		t.Fatalf("leg0 round trip %v", r.srtt)
	}
	if got := pending(); got[0] != 2 || got[2] != 2 || !c.datagramPieces[3].acked || !c.datagramPieces[4].acked {
		t.Fatalf("pending %v", got)
	}
	if next := c.datagramTimerLocked(); !next.Equal(now.Add(62500 * time.Microsecond)) {
		t.Fatalf("loss timer %v", next.Sub(now))
	}
	// 5/4 of the round trip after they left, their copies on leg 0 are
	// lost; piece 5's is not, nothing after it was acknowledged.
	c.runDatagramTimersLocked(now.Add(63 * time.Millisecond))
	if got := pending(); got[0] != 1 || got[1] != 1 || got[2] != 1 || got[5] != 2 {
		t.Fatalf("pending %v after the loss delay", got)
	}
}

// A piece whose copy on a fast leg is lost is repaired at once when its
// copy on the other leg would arrive after a fresh one: that leg's round
// trip exceeds the time already spent plus the fast leg's.
func TestDatagramOvertaken(t *testing.T) {
	for _, tc := range []struct {
		slow      time.Duration
		overtaken bool
	}{{100 * time.Millisecond, false}, {300 * time.Millisecond, true}} {
		c, _ := testTierCore(testCoreConfig())
		c.cfg.DatagramState = &datagramLegState{}
		c.cfg.DatagramState.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 10 * time.Millisecond, latest: 50 * time.Millisecond}
		c.cfg.DatagramState.rtt[1].r = legRTT{srtt: tc.slow, rttvar: 10 * time.Millisecond, latest: tc.slow}
		now := time.Unix(1000, 0)
		for i := range 2 {
			seq := uint64(i * 1000)
			c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: seq, length: 1000, firstAt: now, sentAt: now, tries: 1})
			for leg := range 2 {
				c.sendPacketLocked(leg, seq, 0, now)
				c.datagramPieces[i].inFlight[leg]++
			}
		}
		// Leg 0 delivers piece 1 only; its copy of piece 0 is lost after
		// the loss delay, 63 ms in. A fresh copy would be acknowledged
		// 113 ms in, leg 1's at tc.slow.
		var ack pnAck
		ack.record(2)
		c.onAckLocked(0, &ack, now.Add(50*time.Millisecond))
		c.runDatagramTimersLocked(now.Add(63 * time.Millisecond))
		p := &c.datagramPieces[0]
		if p.inFlight != [maxLegs]uint16{0, 1, 0} || p.overtaken != tc.overtaken || p.waiting() == tc.overtaken {
			t.Fatalf("leg 1 at %v: in flight %v, overtaken %v", tc.slow, p.inFlight, p.overtaken)
		}
		// Leg 1's copy arriving still delivers the piece.
		var late pnAck
		late.record(1)
		c.onAckLocked(1, &late, now.Add(tc.slow))
		if !p.acked || p.inFlight != [maxLegs]uint16{} {
			t.Fatalf("leg 1 at %v: acked %v, in flight %v", tc.slow, p.acked, p.inFlight)
		}
	}
}

// A leg's loss counts each packet once it and every packet before it were
// resolved: a reordered packet still in flight is not taken for lost, nor
// one a probe timeout resolved that a later acknowledgement shows arrived.
func TestPacketLossCounting(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	state := &datagramLegState{}
	c.cfg.DatagramState = state
	counted := func() (float64, float64) { return state.lossLost[0], state.lossTotal[0] }
	t0 := time.Unix(1000, 0)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	send := func(from, to uint32, ms int) {
		for pn := from; pn <= to; pn++ {
			if got := c.sendPacketLocked(0, uint64(pn)*1000, 0, at(ms)); got != pn {
				t.Fatalf("packet number %d, want %d", got, pn)
			}
		}
	}
	var ack pnAck
	acked := func(ms int, pns ...uint32) {
		for _, pn := range pns {
			ack.record(pn)
		}
		a := ack
		c.onAckLocked(0, &a, at(ms))
	}
	// 1 to 30 leave at 0 ms, 31 to 40 at 40 ms; all but 5, 10 and 35
	// arrive. At 90 ms (round trip 50 ms, loss delay 62.5 ms) 5 and 10 are
	// lost, but their acknowledgement may still come until two probe
	// timeouts after they left; 35 may only be late. Both hold back the
	// count.
	send(1, 30, 0)
	send(31, 40, 40)
	for pn := uint32(1); pn <= 40; pn++ {
		if pn != 5 && pn != 10 && pn != 35 {
			ack.record(pn)
		}
	}
	acked(90)
	if lost, total := counted(); lost != 0 || total != 4 {
		t.Fatalf("counted %v lost of %v, want 0 of 4", lost, total)
	}
	acked(95, 35) // reordered
	// 41 to 50 leave at 100 ms, only 50 arrives: 41 to 49 are lost once
	// the loss delay passes, and wait to be counted too.
	send(41, 50, 100)
	acked(150, 50)
	c.runDatagramTimersLocked(at(170))
	if lost, total := counted(); lost != 0 || total != 4 {
		t.Fatalf("counted %v lost of %v, want 0 of 4", lost, total)
	}
	// 51 and 52 arrive but their acknowledgement is lost: the probe
	// timeout resolves them, uncounted, and the acknowledgement of 53
	// shows them arrived.
	send(51, 52, 200)
	c.runDatagramTimersLocked(at(400))
	if len(c.dgFlight[0]) != 0 {
		t.Fatalf("no probe timeout: in flight %d", len(c.dgFlight[0]))
	}
	// By then the losses held back settled: 1 to 50 count, not 51 and 52.
	if lost, total := counted(); lost != 11 || total != 50 {
		t.Fatalf("counted %v lost of %v, want 11 of 50 (the probe timeout must not count)", lost, total)
	}
	send(53, 53, 400)
	acked(450, 51, 52, 53)
	if lost, total := counted(); lost != 11 || total != 53 {
		t.Fatalf("counted %v lost of %v, want 11 of 53", lost, total)
	}
	// A packet queued on no leg does not count.
	send(54, 55, 500)
	c.dropPacketsLocked([]datagramDrop{{leg: 0, pn: 54}}, at(500))
	acked(550, 55)
	if lost, total := counted(); lost != 11 || total != 54 {
		t.Fatalf("counted %v lost of %v, want 11 of 54", lost, total)
	}
	// 56 is delayed more than 57 (jitter): the loss delay takes it for
	// lost, and its acknowledgement shortly after counts it arrived.
	send(56, 56, 600)
	send(57, 57, 640)
	acked(690, 57)
	if len(c.dgFlight[0]) != 0 {
		t.Fatalf("56 not lost to the loss delay: in flight %d", len(c.dgFlight[0]))
	}
	acked(700, 56)
	acked(1200)
	if lost, total := counted(); lost != 11 || total != 56 {
		t.Fatalf("counted %v lost of %v, want 11 of 56", lost, total)
	}
}

// Merging acknowledgements keeps what any of them showed.
func TestPacketAckMerge(t *testing.T) {
	var a, b pnAck
	for _, pn := range []uint32{3, 5, 9} {
		a.record(pn)
	}
	for _, pn := range []uint32{4, 300} {
		b.record(pn)
	}
	a.merge(&b)
	if a.largest != 300 {
		t.Fatalf("largest %d", a.largest)
	}
	for pn, want := range map[uint32]bool{3: false /* beyond the range */, 44: false, 45: false, 299: false, 300: true} {
		if a.has(pn) != want {
			t.Fatalf("pn %d: %v", pn, !want)
		}
	}
	var c, d pnAck
	for _, pn := range []uint32{10, 20, 30} {
		c.record(pn)
	}
	d.record(15)
	d.record(25)
	c.merge(&d)
	for _, pn := range []uint32{10, 15, 20, 25, 30} {
		if !c.has(pn) {
			t.Fatalf("pn %d lost in the merge", pn)
		}
	}
	if c.has(11) || c.largest != 30 {
		t.Fatalf("merged %+v", c)
	}
}

// With nothing of a leg acknowledged, every packet in flight on it is lost
// after the leg's probe timeout, which does not wait for a slower leg and
// does not back off.
func TestDatagramProbeTimeout(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	c.cfg.DatagramState = &datagramLegState{}
	c.cfg.DatagramState.rtt[0].r = legRTT{srtt: 40 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 40 * time.Millisecond}
	c.cfg.DatagramState.rtt[1].r = legRTT{srtt: 300 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 300 * time.Millisecond}
	now := time.Unix(1000, 0)
	c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: 0, length: 1000, firstAt: now, sentAt: now, tries: 1, inFlight: [maxLegs]uint16{1, 1}})
	c.sendPacketLocked(0, 0, 0, now)
	c.sendPacketLocked(1, 0, 0, now)
	pto := c.probeTimeoutLocked(0)
	if pto != 40*time.Millisecond+20*time.Millisecond+datagramAckDelay {
		t.Fatalf("probe timeout %v", pto)
	}
	if next := c.datagramTimerLocked(); !next.Equal(now.Add(pto)) {
		t.Fatalf("timer %v", next.Sub(now))
	}
	c.runDatagramTimersLocked(now.Add(pto - time.Millisecond))
	if c.datagramPieces[0].inFlight[0] != 1 {
		t.Fatal("lost before the probe timeout")
	}
	// Leg 0 times out; leg 1's copy would come after a fresh one.
	c.runDatagramTimersLocked(now.Add(pto))
	p := &c.datagramPieces[0]
	if p.inFlight != [maxLegs]uint16{0, 1} || !p.overtaken {
		t.Fatalf("in flight %v, overtaken %v", p.inFlight, p.overtaken)
	}
	c.sendPacketLocked(0, 0, 0, now.Add(pto))
	if next := c.datagramTimerLocked(); !next.Equal(now.Add(2 * pto)) {
		t.Fatalf("timer after a probe timeout %v", next.Sub(now))
	}
}

func TestFlowSACKCodec(t *testing.T) {
	frame := wireFrame{typ: frameTypeWindow, flow: flowMessage{Next: 1000, Limit: 1 << 20, Seq: 7}}
	sacks := []stream.Range{{Start: 1900, End: 2800}, {Start: 3700, End: 4000}, {Start: 10, End: 20}}
	acks := [maxLegs]pnAck{{largest: 12}, {largest: 7}}
	reports := [maxLegs]legReport{{rate: 1e6}}
	d := recoveryDatagram{kind: recoveryUDPAck, session: [16]byte{9}, data: encodeFlowSACKs(frame, sacks, &acks, 3, reports, 1), state: recoveryState{epoch: 1}}
	p, err := d.encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeRecoveryDatagram(p)
	if err != nil {
		t.Fatal(err)
	}
	reader := bytes.NewReader(got.data[1:])
	message, err := readFlow(reader)
	if err != nil || message.Next != 1000 {
		t.Fatalf("%+v %v", message, err)
	}
	x, ok := readSACKs(got.data[len(got.data)-reader.Len():], message.Next)
	if !ok || len(x.sacks) != 2 || x.sacks[0] != sacks[0] || x.sacks[1] != sacks[1] {
		t.Fatalf("SACKs %v", x.sacks)
	}
	if x.ackLegs != 3 || x.acks[0].largest != 12 || x.acks[1].largest != 7 || x.present != 1 || x.reports[0].rate != 1e6 {
		t.Fatalf("acks %b %v reports %b %v", x.ackLegs, x.acks, x.present, x.reports)
	}
	if _, ok := readSACKs([]byte{1, 0, 0}, 0); ok {
		t.Fatal("malformed SACKs accepted")
	}
	if _, ok := readSACKs([]byte{maxFlowSACKs + 1}, 0); ok {
		t.Fatal("too many SACKs accepted")
	}
	if !bytes.Equal(encodeFlowSACKs(frame, nil, &acks, 0, reports, 0), encodeFlow(frame)) {
		t.Fatal("feedback without extras changed")
	}
}

// A leg whose probe timeout expired is suspect until it acknowledges a
// packet again: a piece whose copy on another leg is lost does not wait for
// its copy there.
func TestDatagramSuspectLeg(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	c.cfg.DatagramState = &datagramLegState{}
	c.cfg.DatagramState.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 50 * time.Millisecond}
	c.cfg.DatagramState.rtt[1].r = legRTT{srtt: 100 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 100 * time.Millisecond}
	now := time.Unix(1000, 0)
	// Piece 0 goes on leg 1 only, which times out.
	c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: 0, length: 1000, firstAt: now, sentAt: now, tries: 1, inFlight: [maxLegs]uint16{0, 1}})
	c.sendPacketLocked(1, 0, 0, now)
	now = now.Add(c.probeTimeoutLocked(1))
	c.runDatagramTimersLocked(now)
	if !c.dgSuspect[1] || c.dgSuspect[0] {
		t.Fatalf("suspect %v after leg 1's probe timeout", c.dgSuspect)
	}
	// Pieces 1 and 2 go on both legs; leg 0 delivers 2 only, and its copy
	// of 1 is lost after the loss delay. Leg 1's copy would come before a
	// fresh one, but leg 1 is suspect.
	for i := 1; i <= 2; i++ {
		seq := uint64(i * 1000)
		c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: seq, length: 1000, firstAt: now, sentAt: now, tries: 1, inFlight: [maxLegs]uint16{1, 1}})
		c.sendPacketLocked(0, seq, 0, now)
		c.sendPacketLocked(1, seq, 0, now)
	}
	var ack pnAck
	ack.record(2)
	c.onAckLocked(0, &ack, now.Add(50*time.Millisecond))
	c.runDatagramTimersLocked(now.Add(63 * time.Millisecond))
	if p := &c.datagramPieces[1]; !p.overtaken || p.waiting() {
		t.Fatalf("waits for its copy on a suspect leg: in flight %v", p.inFlight)
	}
	// Leg 1 answering clears it.
	var late pnAck
	late.record(3)
	c.onAckLocked(1, &late, now.Add(100*time.Millisecond))
	if c.dgSuspect[1] {
		t.Fatal("still suspect after an acknowledgement")
	}
	// A probe timeout that resolves only the tail of a flight whose earlier
	// packets were acknowledged does not make a leg suspect.
	now = now.Add(time.Second)
	c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: 3000, length: 1000, firstAt: now, sentAt: now, tries: 1, inFlight: [maxLegs]uint16{0, 1}}, datagramPiece{seq: 4000, length: 1000, firstAt: now, sentAt: now, tries: 1, inFlight: [maxLegs]uint16{0, 1}})
	c.sendPacketLocked(1, 3000, 0, now)
	c.sendPacketLocked(1, 4000, 0, now)
	late.record(4)
	c.onAckLocked(1, &late, now.Add(100*time.Millisecond))
	c.runDatagramTimersLocked(now.Add(c.probeTimeoutLocked(1)))
	if len(c.dgFlight[1]) != 0 || c.dgSuspect[1] {
		t.Fatalf("tail: in flight %d, suspect %v", len(c.dgFlight[1]), c.dgSuspect[1])
	}
}

// A leg that went silent times out although the session keeps sending on
// it: the probe timeout of a packet starts at the latest packet, or at the
// packet itself or the latest acknowledgement if that is earlier. Only the
// packets whose timeout expired are lost, and the arrival of the last of
// them still samples the round trip.
func TestDatagramSilentLegTimesOut(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	c.cfg.DatagramState = &datagramLegState{}
	c.cfg.DatagramState.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 50 * time.Millisecond}
	pto := c.probeTimeoutLocked(0)
	t0 := time.Unix(1000, 0)
	for i := range 3 {
		at := t0.Add(time.Duration(i) * pto * 2 / 3)
		c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: uint64(i * 1000), length: 1000, firstAt: at, sentAt: at, tries: 1, inFlight: [maxLegs]uint16{1}})
		c.sendPacketLocked(0, uint64(i*1000), 0, at)
	}
	// The latest packet left 2/3 of a timeout after the second: by QUIC's
	// timer alone nothing would expire yet.
	if next := c.datagramTimerLocked(); !next.Equal(t0.Add(pto)) {
		t.Fatalf("timer at %v, want %v", next.Sub(t0), pto)
	}
	c.runDatagramTimersLocked(t0.Add(pto))
	if len(c.dgFlight[0]) != 2 || c.datagramPieces[0].waiting() || !c.datagramPieces[1].waiting() || !c.dgSuspect[0] {
		t.Fatalf("in flight %d, suspect %v", len(c.dgFlight[0]), c.dgSuspect[0])
	}
	// The packet taken for lost arrives late: a sample of the longer round
	// trip.
	var ack pnAck
	ack.record(1)
	c.onAckLocked(0, &ack, t0.Add(300*time.Millisecond))
	if r := c.cfg.DatagramState.rtt[0].get(); r.latest != 300*time.Millisecond || c.dgSuspect[0] {
		t.Fatalf("round trip %+v, suspect %v", r, c.dgSuspect[0])
	}
}

// A mapping is repaired on a ready leg: an early-write leg still waiting
// for its hello response, which a small flow may otherwise pick, would hold
// the repair back while another leg could take it.
func TestBestIdleLegReady(t *testing.T) {
	c, legs := testTierCore(testCoreConfig())
	for _, leg := range legs {
		leg.ready.Store(false)
		leg.readPreamble = func(net.Conn) error { return nil }
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.bestIdleLegLocked(nil, 1000, false) == nil {
		t.Fatal("a small flow takes no early-write leg")
	}
	if leg := c.bestIdleLegLocked(nil, 1000, true); leg != nil {
		t.Fatalf("leg %d is not ready", leg.id)
	}
	legs[1].ready.Store(true)
	if leg := c.bestIdleLegLocked(nil, 1000, true); leg != legs[1] {
		t.Fatalf("ready leg %v", leg)
	}
}

func TestDatagramFeedbackSpacingAndIdle(t *testing.T) {
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) {
			fec := mode == "fec"
			synctest.Test(t, func(t *testing.T) {
				cfg := testCoreConfig()
				cfg.SmallRate = 1 << 40
				cfg.DatagramFEC, cfg.PeerDatagramFEC = fec, fec
				policy := &recoveryPolicy{}
				policy.update(recoveryState{epoch: 1, mask: 7, udpMask: 7})
				cfg.Recovery = policy

				var left, right *mpCore
				var acks [maxLegs]atomic.Uint64
				leftCfg := cfg
				leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 7
				leftCfg.DatagramLegs = func() byte { return 7 }
				leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					return true
				}

				rightCfg := cfg
				rightCfg.DatagramFeedback, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, cfg.SmallRate, 7
				rightCfg.DatagramLegs = func() byte { return 7 }
				rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					if kind == recoveryUDPAck {
						acks[leg].Add(1)
						left.receiveDatagramFeedback(append([]byte(nil), data...))
					}
					return true
				}

				var leftApp, rightApp net.Conn
				left, leftApp = newCore(context.Background(), leftCfg)
				right, rightApp = newCore(context.Background(), rightCfg)
				defer func() {
					leftApp.Close()
					rightApp.Close()
					left.Close()
					right.Close()
					<-left.released
					<-right.released
				}()
				for id := uint8(0); id < maxLegs; id++ {
					a, b := net.Pipe()
					connectTestLeg(t, left, right, id, a, b)
				}
				waitLegsReady(t, left, 0, 1, 2)
				synctest.Wait()
				time.Sleep(10 * time.Millisecond)
				synctest.Wait()

				// First arrival sends feedback immediately on every active UDP leg.
				right.receiveDatagram(0, 1, 0, 0, 0, bytes.Repeat([]byte{1}, 100))
				synctest.Wait()
				if acks[0].Load() != 1 || acks[1].Load() != 1 || acks[2].Load() != 1 {
					t.Fatalf("initial burst ACKs = [%d %d %d], want [1 1 1]", acks[0].Load(), acks[1].Load(), acks[2].Load())
				}

				// With FEC enabled, arrivals within feedbackCopyInterval (20 ms) send
				// on the primary leg every 5 ms while spacing secondary legs; without
				// FEC, every arrival sends copies on all active UDP legs immediately.
				time.Sleep(6 * time.Millisecond)
				right.receiveDatagram(0, 2, 100, 0, 0, bytes.Repeat([]byte{2}, 100))
				synctest.Wait()
				time.Sleep(6 * time.Millisecond)
				right.receiveDatagram(0, 3, 200, 0, 0, bytes.Repeat([]byte{3}, 100))
				synctest.Wait()
				wantSecondaryDuring := uint64(3)
				if fec {
					wantSecondaryDuring = 1
				}
				if acks[0].Load() != 3 || acks[1].Load() != wantSecondaryDuring || acks[2].Load() != wantSecondaryDuring {
					t.Fatalf("within 20ms ACKs = [%d %d %d], want [3 %d %d]", acks[0].Load(), acks[1].Load(), acks[2].Load(), wantSecondaryDuring, wantSecondaryDuring)
				}

				// Once feedbackCopyInterval elapses, FEC mode flushes one trailing copy
				// to secondary legs while pure mode emits nothing extra.
				time.Sleep(10 * time.Millisecond)
				synctest.Wait()
				wantSecondaryAfter := uint64(3)
				if fec {
					wantSecondaryAfter = 2
				}
				if acks[0].Load() != 3 || acks[1].Load() != wantSecondaryAfter || acks[2].Load() != wantSecondaryAfter {
					t.Fatalf("after 20ms window ACKs = [%d %d %d], want [3 %d %d]", acks[0].Load(), acks[1].Load(), acks[2].Load(), wantSecondaryAfter, wantSecondaryAfter)
				}

				// In both modes, stream-owed sync (100 ms) and idle repeats (15 s) send
				// stream WINDOW frames without emitting redundant datagram ACKs.
				before := [maxLegs]uint64{acks[0].Load(), acks[1].Load(), acks[2].Load()}
				streamBefore := right.legCounters[0].feedbackTX.Load() + right.legCounters[1].feedbackTX.Load() + right.legCounters[2].feedbackTX.Load()
				time.Sleep(idleFeedbackInterval + time.Second)
				synctest.Wait()
				after := [maxLegs]uint64{acks[0].Load(), acks[1].Load(), acks[2].Load()}
				streamAfter := right.legCounters[0].feedbackTX.Load() + right.legCounters[1].feedbackTX.Load() + right.legCounters[2].feedbackTX.Load()
				if after != before {
					t.Fatalf("idle period emitted datagram ACKs: before=%v after=%v", before, after)
				}
				if streamAfter <= streamBefore {
					t.Fatal("idle period did not emit stream feedback")
				}
				if right.datagramAckTX.Load() == 0 || left.datagramAckRX.Load() != right.datagramAckTX.Load() {
					t.Fatalf("ack byte counters mismatch: tx=%d rx=%d", right.datagramAckTX.Load(), left.datagramAckRX.Load())
				}
			})
		})
	}
}

func TestFECReceiveMemoryAccounting(t *testing.T) {
	budget := newMemoryBudget(4<<20, false)
	// Pre-populate the datagramPayload cache slot with non-zero bytes to verify
	// padded short tail shards are zero-cleared before Reed-Solomon decode.
	dirty := budget.tryAcquireOther(datagramPayload)
	for i := range dirty {
		dirty[i] = 0xff
	}
	budget.releaseOther(dirty)

	cfg := testCoreConfig()
	cfg.Memory = budget
	cfg.DatagramFeedback = true
	c, app := newCore(context.Background(), cfg)
	baseReserved := budget.snapshot().ReservedBytes

	payload := make([]byte, 1501) // k=2, size=751; last shard is 750 bytes (< size)
	for i := range payload {
		payload[i] = byte(i*31 + 7)
	}
	size, k := batchGeometry(len(payload))
	enc, err := fecEncoder(k, 1)
	if err != nil {
		t.Fatal(err)
	}
	paddedLast := make([]byte, size)
	copy(paddedLast, payload[size:])
	shards := [][]byte{
		append([]byte(nil), payload[:size]...),
		paddedLast,
		make([]byte, size),
	}
	if err = enc.encode(shards); err != nil {
		t.Fatal(err)
	}

	now := time.Now()
	// Deliver only the short second data shard first: charges one buffer.
	c.stateMu.Lock()
	c.fecReceiveLocked(0, len(payload), 1, false, payload[size:], now)
	c.stateMu.Unlock()
	if got := budget.snapshot().ReservedBytes; got != baseReserved+datagramPayload {
		t.Fatalf("reserved after 1 shard = %d, want %d", got, baseReserved+datagramPayload)
	}
	c.receiveDatagram(0, 1, uint64(size), 1, len(payload), payload[size:])

	// Deliver parity shard 0: reconstructs shard 0 and releases all FEC buffers.
	c.receiveParity(1, 1, 0, 0, len(payload), shards[2])
	got := make([]byte, len(payload))
	_ = app.SetReadDeadline(time.Now().Add(time.Second))
	if _, err = io.ReadFull(app, got); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatal("reconstructed payload corrupted by recycled buffer padding")
	}
	if reserved := budget.snapshot().ReservedBytes; reserved != baseReserved {
		t.Fatalf("reserved after decode = %d, want %d", reserved, baseReserved)
	}

	// Queue more incomplete batches than fecBatchLimit and verify eviction + close cleanup.
	c.stateMu.Lock()
	for i := range fecBatchLimit + 3 {
		base := uint64((i + 2) * 4096)
		c.fecReceiveLocked(base, 1501, 0, false, payload[:size], now.Add(time.Duration(i)*time.Millisecond))
	}
	batchCount := len(c.fecBatches)
	c.stateMu.Unlock()
	if batchCount != fecBatchLimit {
		t.Fatalf("fecBatches = %d, want %d", batchCount, fecBatchLimit)
	}

	_ = app.Close()
	c.Close()
	<-c.released
	snap := budget.snapshot()
	if snap.UsedBytes != snap.CachedBytes || snap.ReservedBytes != 0 {
		t.Fatalf("memory leaked after close: %+v", snap)
	}
}
