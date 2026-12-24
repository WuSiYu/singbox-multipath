package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

func testTierCore(cfg coreConfig) (*mpCore, [3]*mpLeg) {
	c := &mpCore{cfg: cfg, memory: newMemoryBudget(64<<20, false), legs: make(map[uint8]*mpLeg), tx: stream.NewSender(uint64(cfg.FrameSize))}
	var legs [3]*mpLeg
	for id := range legs {
		legs[id] = &mpLeg{id: uint8(id)}
		legs[id].ready.Store(true)
		c.legs[uint8(id)] = legs[id]
	}
	return c, legs
}

// Legs carry what their mode allows; when no leg of the usual kind is
// usable the next kind takes over, so data always have a leg.
func TestTierSelection(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallMask, cfg.SmallRate = 1, 2, 1<<20
	c, legs := testTierCore(cfg)
	check := func(bulk bool, want uint8, mode uint64) {
		t.Helper()
		c.active.Store(bulk)
		if got := c.tierMaskLocked(bulk); got != want || c.dataModeLocked() != mode {
			t.Fatalf("bulk=%v tier=%03b want %03b mode=%s", bulk, got, want, dataModeName(c.dataModeLocked()))
		}
	}
	check(false, 3, dataModeSmall)
	check(true, 1, dataModeBulk)
	if got := c.choosePathLocked(cfg.FrameSize); got != legs[0] {
		t.Fatalf("bulk data on leg%d", got.id)
	}
	legs[0].path.Stale = true
	check(true, 2, dataModeFailover) // the small-flow leg takes over bulk data
	check(false, 2, dataModeSmall)
	if got := c.choosePathLocked(cfg.FrameSize); got != legs[1] {
		t.Fatal("small data must use the remaining small-flow leg")
	}
	legs[1].ready.Store(false)
	check(true, 4, dataModeFailover) // only the backup is left
	check(false, 4, dataModeFailover)
	legs[2].path.Stale = true
	check(true, 0, dataModeBulk)
	if c.choosePathLocked(cfg.FrameSize) != nil {
		t.Fatal("no usable leg")
	}
	legs[0].path.Stale, legs[2].path.Stale = false, false
	legs[1].ready.Store(true)
	check(true, 1, dataModeBulk)
	if c.otherUsableLeg(0) != legs[1] {
		t.Fatal("another leg prefers non-backups")
	}
}

// Zero masks: every leg carries all flows.
func TestTierZeroMasks(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	if c.tierMaskLocked(true) != 7 || c.tierMaskLocked(false) != 7 || c.txMode(2) != legModeAll {
		t.Fatal("every leg carries all flows")
	}
}

// Without a small flow rate every flow is bulk from its first byte.
func TestBulkWithoutSmallRate(t *testing.T) {
	core, _ := newCore(context.Background(), testCoreConfig())
	defer core.Close()
	if !core.active.Load() || core.activation.Reason != activationReasonAlways || core.bulkEntries.Load() != 0 {
		t.Fatal("a flow without small flow rate starts bulk")
	}
	if activationStatus(core.activation, core.activationAt) != nil {
		t.Fatal("an always-bulk flow is not reported as a transition")
	}
}

// With fallback a bulk flow that has stayed quiet becomes small again;
// without it, it stays bulk.
func TestBulkFallback(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		cfg := testCoreConfig()
		cfg.SmallRate, cfg.BulkFallback = 1<<20, fallback
		core, _ := newCore(context.Background(), cfg)
		core.enterBulk(activationInfo{Reason: activationReasonThroughput})
		deadline := time.Now().Add(fallbackWindow + 2*time.Second)
		for core.active.Load() && time.Now().Before(deadline) {
			time.Sleep(50 * time.Millisecond)
		}
		if core.active.Load() == fallback {
			t.Fatalf("fallback=%v: active=%v", fallback, core.active.Load())
		}
		if fallback && core.bulkExits.Load() != 1 {
			t.Fatal("the exit is not counted")
		}
		core.Close()
	}
}

// A bulk flow leaves the legs carrying small flows only: after its first
// burst, a transfer runs on the legs carrying all flows.
func TestSmallFlowLegLeavesBulk(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallMask, cfg.SmallRate = 1, 2, 64<<10
	left, leftApp := newCore(context.Background(), cfg)
	right, rightApp := newCore(context.Background(), cfg)
	defer left.Close()
	defer right.Close()
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, a, b)
	}
	waitLegsReady(t, left, 0, 1)
	payload := bytes.Repeat([]byte("bulk-leaves-small-leg-"), 200000)
	go func() {
		_, _ = leftApp.Write(payload)
		closeTestWrite(t, leftApp)
	}()
	_ = rightApp.SetReadDeadline(time.Now().Add(20 * time.Second))
	got, err := io.ReadAll(rightApp)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, err %v", len(got), err)
	}
	if !left.active.Load() {
		t.Fatal("the transfer did not become bulk")
	}
	tx0, tx1 := left.legCounters[0].txBytes.Load(), left.legCounters[1].txBytes.Load()
	if tx1 > 2<<20 || tx0 < uint64(len(payload))-tx1 {
		t.Fatalf("leg0=%d leg1=%d of %d", tx0, tx1, len(payload))
	}
}

// needsBackup: a session attaches legs that are backups in both directions
// only when it has no ready leg carrying data in some direction.
func TestNeedsBackup(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.PeerMask = 1, 3
	c, legs := testTierCore(cfg)
	c.startedAt = time.Now()
	if c.needsBackup() {
		t.Fatal("leg0 carries both directions")
	}
	legs[0].path.Stale = true
	if c.needsBackup() {
		t.Fatal("a new session waits for its legs")
	}
	c.startedAt = time.Now().Add(-backupGrace)
	if !c.needsBackup() {
		t.Fatal("no upload leg left")
	}
	recovery := &recoveryPolicy{}
	recovery.update(recoveryState{epoch: 1, mask: 4})
	c.cfg.Recovery = recovery
	c.startedAt = time.Now()
	legs[0].path.Stale = false
	if !c.needsBackup() {
		t.Fatal("the health check excludes every upload leg")
	}
}

// needsBackup runs beside the pump: it must not race with path state.
func TestNeedsBackupConcurrentWithPump(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.PeerMask = 1, 1
	left, leftApp := newCore(context.Background(), cfg)
	right, rightApp := newCore(context.Background(), cfg)
	defer left.Close()
	defer right.Close()
	a, b := net.Pipe()
	connectTestLeg(t, left, right, 0, a, b)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; i < 200; i++ {
			left.needsBackup()
			time.Sleep(time.Millisecond)
		}
	}()
	payload := bytes.Repeat([]byte("needs-backup-"), 50000)
	go func() {
		_, _ = leftApp.Write(payload)
		closeTestWrite(t, leftApp)
	}()
	_ = rightApp.SetReadDeadline(time.Now().Add(10 * time.Second))
	if got, err := io.ReadAll(rightApp); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, err %v", len(got), err)
	}
	<-done
}

// A leg whose early-write hello stays unanswered for a retransmission
// timeout leaves a bulk flow's tier: the next tier carries the flow instead
// of waiting for the handshake deadline. Small flows keep the leg.
func TestBulkTierSkipsUnansweredHello(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallMask, cfg.SmallRate = 2, 1, 1<<20
	c, legs := testTierCore(cfg)
	delete(c.legs, 2)
	legs[1].ready.Store(false)
	legs[1].readPreamble = func(net.Conn) error { return nil }
	legs[1].addedAt = time.Now()
	if got := c.tierMaskLocked(true); got != 2 {
		t.Fatalf("bulk tier %03b while the hello is young", got)
	}
	// The integration test stall: a bulk flow's repairs take only a ready
	// leg of its tier, and the tier was the unanswered leg alone, so they
	// waited for the handshake deadline (5 s, twice).
	c.active.Store(true)
	if leg := c.bestIdleLegLocked(nil, 1000, true); leg != nil {
		t.Fatalf("repair on leg %d before the hello is answered", leg.id)
	}
	legs[1].addedAt = time.Now().Add(-legs[1].path.RTO(c.cfg.PathStallTimeoutMin))
	if got := c.tierMaskLocked(true); got != 1 {
		t.Fatalf("bulk tier %03b after the hello went unanswered", got)
	}
	if leg := c.bestIdleLegLocked(nil, 1000, true); leg != legs[0] {
		t.Fatalf("repair target %v once the hello is overdue, want leg 0", leg)
	}
	c.active.Store(false)
	if got := c.tierMaskLocked(false); got != 3 {
		t.Fatalf("small tier %03b", got)
	}
	legs[1].ready.Store(true)
	if got := c.tierMaskLocked(true); got != 2 {
		t.Fatalf("bulk tier %03b once the leg is ready", got)
	}
}
