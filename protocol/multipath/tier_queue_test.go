package multipath

import (
	"testing"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// feedDelivery records one delivery sample of rtt ending at now.
func feedDelivery(t *testing.T, p *stream.Path, rtt time.Duration, now time.Time) {
	t.Helper()
	seq, err := p.Submitted(1000, now.Add(-rtt))
	if err != nil {
		t.Fatal(err)
	}
	if err = p.Feedback(stream.Receipt{Generation: p.Generation, Next: seq + 1000, ReceivedAt: uint64(now.UnixMicro())}, now); err != nil {
		t.Fatal(err)
	}
}

// One leg of a small flow whose round trip blows up (a blackout or a delay
// spike) does not make the flow bulk: the other legs carry copies. Heavy
// loss inflates every leg's SRTT. A request/response flow must stay
// small, and so must a flow whose legs still deliver some samples at their
// propagation delay. Only legs whose every recent sample is high queue.
func TestTierQueuedIgnoresLossInflation(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallMask, cfg.SmallRate = 1, 2, 3<<20
	c, legs := testTierCore(cfg)
	start := time.Unix(1000, 0)
	window := 3 * stream.RecentMinimumWindow
	phase := func(n int, samples ...time.Duration) time.Time {
		at := start.Add(time.Duration(n) * window)
		for _, leg := range legs[:2] {
			leg.path.Generation = 1
			for _, rtt := range samples {
				feedDelivery(t, &leg.path, rtt, at)
			}
			leg.path.MinimumRTT, leg.path.SRTT = 60*time.Millisecond, 200*time.Millisecond
		}
		return at
	}
	now := phase(0, 200*time.Millisecond)
	if !c.tierQueuedLocked(now) {
		t.Fatal("legs whose every recent sample is high were not judged queued")
	}
	now = phase(1, 200*time.Millisecond, 60*time.Millisecond, 200*time.Millisecond)
	if c.tierQueuedLocked(now) {
		t.Fatal("loss-inflated SRTT was judged a queue")
	}
	now = phase(2, 200*time.Millisecond)
	feedDelivery(t, &legs[1].path, 60*time.Millisecond, now)
	legs[1].path.MinimumRTT = 60 * time.Millisecond
	if c.tierQueuedLocked(now) {
		t.Fatal("one queued leg made the flow bulk")
	}
	if c.tierQueuedLocked(now.Add(window)) {
		t.Fatal("stale samples were judged a queue")
	}
	now = phase(3, 200*time.Millisecond)
	legs[1].path.MinimumRTT = 0
	if c.tierQueuedLocked(now) {
		t.Fatal("an unmeasured leg does not show a queue")
	}
}

// The bottleneck triggers consider a flow's send rate over the last second,
// once half a second of history exists: a burst does not count, and an idle
// gap dilutes it.
func TestFlowRateWindow(t *testing.T) {
	var r flowRate
	start := time.Unix(1000, 0)
	at := func(ms int) time.Time { return start.Add(time.Duration(ms) * time.Millisecond) }
	if r.update(0, start) != 0 || r.update(256<<10, at(100)) != 0 {
		t.Fatal("a burst counted as a rate")
	}
	if got := r.update(500_000, at(500)); got != 1_000_000 {
		t.Fatalf("rate after half a second %v", got)
	}
	for ms := 520; ms <= 2000; ms += 20 {
		r.update(500_000+uint64(ms-500)*1000, at(ms))
	}
	if got := r.update(2_000_000, at(2000)); got < 990_000 || got > 1_010_000 {
		t.Fatalf("sliding rate %v", got)
	}
	if got := r.update(2_000_000, at(7000)); got != 0 {
		t.Fatalf("an idle gap does not dilute the rate: %v", got)
	}
	if got := r.update(10, at(7020)); got != 0 {
		t.Fatalf("a reset counter is a new start: %v", got)
	}
}

// Request/response traffic and modest streams are never made bulk by the
// bottleneck triggers, whatever their legs show.
func TestBottleneckNeedsQuarterRate(t *testing.T) {
	small := float64(3 << 20)
	for _, c := range []struct {
		rate float64
		want bool
	}{{0, false}, {small / 100, false}, {small/4 - 1, false}, {small / 4, true}, {small, true}} {
		if got := c.rate*bottleneckShare >= small; got != c.want {
			t.Fatalf("rate %v of %v: eligible=%v", c.rate, small, got)
		}
	}
}
