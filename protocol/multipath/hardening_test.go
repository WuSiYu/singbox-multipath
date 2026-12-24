package multipath

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// A full nonce table evicts its oldest entries instead of refusing hellos,
// and still rejects a replay of a recent one.
func TestHelloNonceTableEvictsWhenFull(t *testing.T) {
	budget := newMemoryBudget(64<<20, false)
	i := &Inbound{cfg: coreConfig{Memory: budget}}
	now := time.Now()
	nonce := func(n int) [16]byte { return [16]byte{byte(n), byte(n >> 8), byte(n >> 16), 1} }
	for n := 0; n < maxHelloNonces+100; n++ {
		if err := i.rememberNonce(nonce(n), now); err != nil {
			t.Fatalf("nonce %d refused: %v", n, err)
		}
	}
	if len(i.nonces) != maxHelloNonces {
		t.Fatalf("table holds %d nonces", len(i.nonces))
	}
	if err := i.rememberNonce(nonce(maxHelloNonces+99), now); !errors.Is(err, errHelloReplayed) {
		t.Fatal("a recent replay was accepted: ", err)
	}
	if _, kept := i.nonces[nonce(0)]; kept {
		t.Fatal("the oldest nonce was not evicted")
	}
	if used := budget.snapshot().UsedBytes; used > (maxHelloNonces+1)*nonceCharge {
		t.Fatalf("evicted nonces still charged: %d", used)
	}
	i.expireClosedSessions(now.Add(2*helloAuthSkew + time.Second))
	if len(i.nonces) != 0 || budget.snapshot().UsedBytes != 0 {
		t.Fatalf("expired: %d nonces, %d bytes", len(i.nonces), budget.snapshot().UsedBytes)
	}
}

// A recreated association numbers its datagrams above any earlier one.
func TestRecoveryAssociationSequenceStartsHigh(t *testing.T) {
	c, err := newRecoveryPacketConn([16]byte{1}, newMemoryBudget(1<<20, false), func(recoveryDatagram) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if c.sequence.Load() < uint64(time.Now().Add(-time.Minute).UnixNano()) {
		t.Fatalf("sequence starts at %d", c.sequence.Load())
	}
}

// Datagram copies are taken only by a session that negotiated them.
func TestDatagramCopiesNeedNegotiation(t *testing.T) {
	cfg := testCoreConfig()
	core, app := newCore(context.Background(), cfg)
	defer core.Close()
	defer app.Close()
	core.receiveDatagram(0, 1, 0, 0, 0, []byte("injected"))
	core.receiveParity(0, 2, 0, 0, 900, make([]byte, 900))
	core.stateMu.Lock()
	got := core.rx.MaxSeen
	core.stateMu.Unlock()
	if got != 0 {
		t.Fatal("a session without small_flow_datagrams took a data copy")
	}
	core.receiveDatagramFeedback(encodeFlow(wireFrame{typ: frameTypeWindow, flow: flowMessage{Seq: 1 << 62, Limit: 0}}))
	core.stateMu.Lock()
	seq := core.peerFeedbackSeq
	core.stateMu.Unlock()
	if seq != 0 {
		t.Fatal("a session without small_flow_datagrams took a feedback copy")
	}
}

// An optional insert skips what the receive memory cannot admit without
// recording a drop, so a datagram copy never causes a repair or pressure.
func TestReceiverOptionalInsertRecordsNoDrop(t *testing.T) {
	r := stream.NewReceiver(16*stream.PageSize, refusingPages{})
	far := uint64(8 * stream.PageSize)
	if _, err := r.InsertOptional(far, bytes.Repeat([]byte{1}, 100)); err != nil {
		t.Fatal(err)
	}
	if r.Dropped != 0 {
		t.Fatalf("optional insert recorded %d dropped bytes", r.Dropped)
	}
	if _, err := r.Insert(far, bytes.Repeat([]byte{1}, 100)); err != nil || r.Dropped == 0 {
		t.Fatalf("a regular insert must record the drop: %d %v", r.Dropped, err)
	}
}

type refusingPages struct{}

func (refusingPages) Acquire(bool) bool { return false }
func (refusingPages) Release(bool)      {}

// The datagram leg mask survives the policy encoding next to the flags.
func TestPolicyDatagramLegs(t *testing.T) {
	p := sessionPolicy{Upload: directionPolicy{SmallDatagrams: true, BulkFallback: true, DatagramLegs: 5, QueueFrames: 64}, Download: directionPolicy{SmallDatagrams: true, DatagramLegs: 5, QueueFrames: 64}}
	data := p.encode()
	got, err := decodeSessionPolicy(data[:])
	if err != nil || got != p {
		t.Fatalf("decoded %+v: %v", got, err)
	}
	cfg, err := configForPolicy(newMemoryBudget(64<<20, false), 4096, got.Upload, got.Download)
	if err != nil || cfg.DatagramLegMask != 5 {
		t.Fatalf("leg mask %d: %v", cfg.DatagramLegMask, err)
	}
	if !nativeUDPChild("hysteria2") || nativeUDPChild("trojan") || nativeUDPChild("vless") {
		t.Fatal("native UDP children")
	}
}

// A malformed frame on one leg isolates that leg while another is ready,
// whatever its number; the last leg ends the session.
func TestLastReadyLeg(t *testing.T) {
	cfg := testCoreConfig()
	c, legs := testTierCore(cfg)
	if c.lastReadyLeg(legs[2]) {
		t.Fatal("leg2 with ready peers was treated as the last")
	}
	legs[0].ready.Store(false)
	legs[1].ready.Store(false)
	if !c.lastReadyLeg(legs[2]) {
		t.Fatal("the only ready leg was not the last")
	}
}

// New UDP associations go direct when no leg ever answered a UDP challenge
// within the failover timeout of startup, or when every leg has been silent
// for two failover timeouts since; a recent reply keeps them relayed.
func TestRecoveryUDPDirect(t *testing.T) {
	now := time.Now()
	r := &recoveryClient{timeout: time.Second, startedAt: now.Add(-500 * time.Millisecond)}
	if r.udpDirectLocked(now) {
		t.Fatal("direct before the first failover timeout")
	}
	if !r.udpDirectLocked(now.Add(time.Second)) {
		t.Fatal("relayed although no leg ever answered")
	}
	r.udpEver = true
	r.udpHealth[1].last = now.Add(-1500 * time.Millisecond)
	if r.udpDirectLocked(now) {
		t.Fatal("direct within two failover timeouts of the last reply")
	}
	if !r.udpDirectLocked(now.Add(time.Second)) {
		t.Fatal("relayed after two failover timeouts without a reply")
	}
	r.policy.update(recoveryState{epoch: 1, mask: 1, udpMask: 1})
	if r.udpDirectLocked(now.Add(time.Second)) {
		t.Fatal("direct while a leg relays UDP")
	}
}

// Challenge outcomes: totals since start, and the lost share of the last
// probeWindow.
func TestProbeOutcomes(t *testing.T) {
	var p probeOutcomes
	for i := range 100 {
		p.record(i%4 == 0)
	}
	if p.total != 100 || p.lost != 25 {
		t.Fatalf("totals %d/%d", p.lost, p.total)
	}
	if n, lost := p.recent(); n != probeWindow || lost != 16 {
		t.Fatalf("recent %d/%d", lost, n)
	}
	for range probeWindow {
		p.record(false)
	}
	if n, lost := p.recent(); n != probeWindow || lost != 0 {
		t.Fatalf("recent after recovery %d/%d", lost, n)
	}
	var q probeOutcomes
	q.record(true)
	q.record(false)
	if n, lost := q.recent(); n != 2 || lost != 1 {
		t.Fatalf("short window %d/%d", lost, n)
	}
}

type noCloseConn struct{ net.Conn }

func (noCloseConn) Close() error { return nil }

// The rest of a frame that arrives on a leg retired meanwhile (a failure, a
// replacement) is dropped with the leg; it must not reset the session, even
// when no other leg is ready.
func TestRetiredLegFrameTailKeepsSession(t *testing.T) {
	core, app := newCore(context.Background(), testCoreConfig())
	defer core.Close()
	defer app.Close()
	local, remote := net.Pipe()
	defer remote.Close()
	leg, err := core.addLeg(0, noCloseConn{local}, nil)
	if err != nil {
		t.Fatal(err)
	}
	payload := bytes.Repeat([]byte("x"), 200)
	frame := make([]byte, dataFrameHeaderSize+len(payload))
	putDataHeader(frame, wireFrame{typ: frameTypeData, seq: 0, pathSeq: 0, generation: 1, data: payload})
	copy(frame[dataFrameHeaderSize:], payload)
	if _, err := remote.Write(frame[:dataFrameHeaderSize+100]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond) // the first piece is delivered
	core.legFailed(leg, legFailureReadData, errors.New("retired for the test"))
	if _, err := remote.Write(frame[dataFrameHeaderSize+100:]); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if core.isDone() {
		t.Fatalf("session ended: %v", core.failure)
	}
}

// A join for an occupied slot pings the attached leg: one that answers
// stays (the join was a late hello), a silent one is retired.
func TestRetireIfSilent(t *testing.T) {
	saved := legVerifyMinimum
	legVerifyMinimum = 200 * time.Millisecond
	defer func() { legVerifyMinimum = saved }()

	left, leftApp := newCore(context.Background(), testCoreConfig())
	right, rightApp := newCore(context.Background(), testCoreConfig())
	defer left.Close()
	defer right.Close()
	defer leftApp.Close()
	defer rightApp.Close()
	a, b := net.Pipe()
	_, rightLeg := connectTestLeg(t, left, right, 0, a, b)
	right.retireIfSilent(rightLeg)
	if right.getLeg(0) != rightLeg {
		t.Fatal("a leg that answered the ping was retired")
	}

	core, app := newCore(context.Background(), testCoreConfig())
	defer core.Close()
	defer app.Close()
	local, remote := net.Pipe()
	defer remote.Close()
	go func() { _, _ = io.Copy(io.Discard, remote) }() // reads, never answers
	silent, err := core.addLeg(0, local, nil)
	if err != nil {
		t.Fatal(err)
	}
	core.retireIfSilent(silent)
	if core.getLeg(0) == silent {
		t.Fatal("a silent leg stayed attached")
	}
	if !errors.Is(silent.closeErr, errLegReplaced) {
		t.Fatalf("closed with %v", silent.closeErr)
	}
}
