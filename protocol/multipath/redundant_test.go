package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// A small flow carries every unacknowledged byte on every ready leg, and the
// receiver delivers one in-order copy.
func TestRedundantMirrorsEveryByte(t *testing.T) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	left, leftApp := newCore(context.Background(), cfg)
	right, rightApp := newCore(context.Background(), cfg)
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, a, b)
	}
	waitLegsReady(t, left, 0, 1)
	payload := bytes.Repeat([]byte("redundant-"), 10000)
	go func() {
		_, _ = leftApp.Write(payload)
		closeTestWrite(t, leftApp)
	}()
	_ = rightApp.SetReadDeadline(time.Now().Add(5 * time.Second))
	got, err := io.ReadAll(rightApp)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("read %d bytes, err %v", len(got), err)
	}
	tx0, tx1 := left.legCounters[0].txBytes.Load(), left.legCounters[1].txBytes.Load()
	// Each leg carries what was still unacknowledged when it was free;
	// bytes acknowledged before the slower leg got to them are skipped,
	// so how much each leg carries depends on timing. Both legs carry
	// data, and copies make the total exceed the flow.
	if tx0 == 0 || tx1 == 0 || tx0+tx1 <= uint64(len(payload)) {
		t.Fatalf("both legs must carry copies: leg0=%d leg1=%d of %d", tx0, tx1, len(payload))
	}
	if left.legCounters[0].copyBytes.Load()+left.legCounters[1].copyBytes.Load() == 0 {
		t.Fatal("copies are not counted")
	}
	leftApp.Close()
	rightApp.Close()
	left.Close()
	right.Close()
}

// A small flow stays small while it sends within a burst plus the small
// flow rate, and becomes bulk, for good without fallback, once it sends
// faster.
func TestRedundantRateBudget(t *testing.T) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 20
	core, _ := newCore(context.Background(), cfg)
	defer core.Close()
	core.stateMu.Lock()
	defer core.stateMu.Unlock()
	if core.active.Load() || !core.redundantLocked() {
		t.Fatal("a new flow starts small")
	}
	core.tx.Next = redundantBurst / 2
	if !core.redundantLocked() {
		t.Fatal("half a burst made the flow bulk")
	}
	core.tx.Next += redundantBurst
	if core.redundantLocked() || !core.active.Load() || core.activation.Reason != activationReasonThroughput || core.bulkEntries.Load() != 1 {
		t.Fatal("a flow beyond its burst stayed small")
	}
	core.redundantAt = core.redundantAt.Add(-time.Hour)
	if core.redundantLocked() {
		t.Fatal("without fallback a bulk flow stays bulk")
	}
}

// A leg carrying small flows only takes copies of a small flow; a backup
// takes none.
func TestRedundantSmallAndBackupLegs(t *testing.T) {
	for _, small := range []bool{false, true} {
		cfg := testCoreConfig()
		cfg.SmallRate = 1 << 40
		cfg.FullMask = 1
		if small {
			cfg.SmallMask = 2
		}
		left, leftApp := newCore(context.Background(), cfg)
		right, rightApp := newCore(context.Background(), cfg)
		for id := uint8(0); id < 2; id++ {
			a, b := net.Pipe()
			connectTestLeg(t, left, right, id, a, b)
		}
		waitLegsReady(t, left, 0, 1)
		payload := bytes.Repeat([]byte("spared-"), 20000)
		go func() {
			_, _ = leftApp.Write(payload)
			closeTestWrite(t, leftApp)
		}()
		_ = rightApp.SetReadDeadline(time.Now().Add(5 * time.Second))
		got, err := io.ReadAll(rightApp)
		if err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("small=%v: read %d bytes, err %v", small, len(got), err)
		}
		tx1 := left.legCounters[1].txBytes.Load()
		if !small && tx1 != 0 {
			t.Fatalf("a backup carried data: %d of %d", tx1, len(payload))
		}
		if small && tx1 < uint64(len(payload))/2 {
			t.Fatalf("a small-flow leg carried too little: %d of %d", tx1, len(payload))
		}
		leftApp.Close()
		rightApp.Close()
		left.Close()
		right.Close()
	}
}

// Duplicates of a small association take every other usable leg carrying
// small flows; a bulk one is not duplicated.
func TestUDPDuplicateLegs(t *testing.T) {
	cases := []struct {
		path, usable, active byte
		want                 []byte
	}{
		{0, 3, 7, []byte{1}},
		{1, 3, 7, []byte{0}},
		{0, 1, 7, nil},
		{0, 7, 3, []byte{1}},    // leg2 is a backup
		{2, 4, 3, nil},          // on the backup: everything else is down
		{0, 7, 7, []byte{1, 2}}, // every leg carries small flows
		{1, 6, 3, nil},          // leg0 down, leg2 a backup
	}
	for _, c := range cases {
		if got := duplicateLegs(c.path, c.usable, c.active); !bytes.Equal(got, c.want) {
			t.Fatalf("duplicateLegs(%d, %b, %b) = %v, want %v", c.path, c.usable, c.active, got, c.want)
		}
	}
	budget := newDuplicateBudget(100_000, false)
	if !budget.allow(1000) || budget.isBulk() {
		t.Fatal("a new association is small")
	}
	for i := 0; i < 100 && budget.allow(1000); i++ {
	}
	if !budget.isBulk() || budget.allow(10) {
		t.Fatal("an association beyond its burst stays small")
	}
	if newDuplicateBudget(0, false).allow(1) || !newDuplicateBudget(0, false).isBulk() {
		t.Fatal("without a small flow rate every association is bulk")
	}
	fallback := newDuplicateBudget(100_000, true)
	for fallback.allow(10_000) {
	}
	fallback.lowSince = time.Now().Add(-fallbackWindow - time.Second)
	if !fallback.allow(10) || fallback.isBulk() {
		t.Fatal("with fallback a quiet association becomes small again")
	}
}

// waitLegsReady waits until the legs' readers run: before that a leg takes
// no copies, and a fast pipe may deliver the whole flow on one leg.
func waitLegsReady(t *testing.T, core *mpCore, ids ...uint8) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for _, id := range ids {
		for leg := core.getLeg(id); leg == nil || !leg.ready.Load(); leg = core.getLeg(id) {
			if time.Now().After(deadline) {
				t.Fatalf("leg%d not ready", id)
			}
			time.Sleep(time.Millisecond)
		}
	}
}
