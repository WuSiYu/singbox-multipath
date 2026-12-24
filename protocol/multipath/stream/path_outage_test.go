package stream

import (
	"testing"
	"time"
)

// pathAfterRoundTrips returns a path that measured n round trips of rtt.
func pathAfterRoundTrips(n int, rtt time.Duration) (*Path, time.Time, uint64) {
	p := &Path{}
	now := time.Unix(1000, 0)
	var at uint64 // receiver clock, microseconds
	for range n {
		_, _ = p.Submitted(1000, now)
		now, at = now.Add(rtt), at+uint64(rtt.Microseconds())
		_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
		now, at = now.Add(40*time.Millisecond), at+40_000
	}
	return p, now, at
}

// A frame that waited out an outage is acknowledged only after it; its
// send-to-receipt time is the outage, not the round trip, and must not
// leave a timeout of seconds behind.
func TestOutageSampleKeepsTimeout(t *testing.T) {
	p, now, at := pathAfterRoundTrips(20, 60*time.Millisecond)
	before := p.RTO(0)
	_, _ = p.Submitted(1000, now)
	now, at = now.Add(4*time.Second), at+4_000_000
	_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
	if rto := p.RTO(0); rto > time.Second {
		t.Fatalf("timeout after a 4 s outage: %v (before %v)", rto, before)
	}
}

// A round trip that grew for good is still learned: within a few samples
// the timeout covers it, so the path is not declared stalled each time.
func TestGrownRoundTripLearned(t *testing.T) {
	p, now, at := pathAfterRoundTrips(20, 60*time.Millisecond)
	for i := range 4 {
		_, _ = p.Submitted(1000, now)
		now, at = now.Add(time.Second), at+1_000_000
		_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
		if p.RTO(0) >= time.Second {
			return
		}
		t.Logf("after %d samples of 1 s: timeout %v", i+1, p.RTO(0))
	}
	t.Fatalf("timeout %v after 4 samples of 1 s", p.RTO(0))
}

// The first sample is bounded too, so that it at most doubles the initial
// 1 s timeout: a leg whose flows went as datagrams carries nothing on its
// stream before an outage, and its first sample is then the outage. A round
// trip seen after it replaces the minimum at once; the timeout, whose
// variation the gap between the two samples raises at first, stays near
// twice the initial and returns below it within 16 samples. A path that is
// that slow from the start is still learned within a few samples.
func TestOutageFirstSampleKeepsTimeout(t *testing.T) {
	sample := func(p *Path, now time.Time, at uint64, rtt time.Duration) (time.Time, uint64) {
		_, _ = p.Submitted(1000, now)
		now, at = now.Add(rtt), at+uint64(rtt.Microseconds())
		_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
		return now, at
	}
	p := &Path{}
	now, at := sample(p, time.Unix(1000, 0), 0, 4*time.Second)
	if rto := p.RTO(0); rto > 2*time.Second || p.MinimumRTT > time.Second {
		t.Fatalf("after a first sample of 4 s: timeout %v, minimum %v", rto, p.MinimumRTT)
	}
	for i := range 16 {
		now, at = sample(p, now, at, 60*time.Millisecond)
		if i == 0 && p.MinimumRTT != 60*time.Millisecond {
			t.Fatalf("minimum after a 60 ms round trip: %v", p.MinimumRTT)
		}
		if rto := p.RTO(0); rto > 2500*time.Millisecond {
			t.Fatalf("timeout after %d round trips of 60 ms: %v", i+1, rto)
		}
	}
	if rto := p.RTO(0); rto > time.Second {
		t.Fatalf("timeout after 16 round trips of 60 ms: %v", rto)
	}
	slow := &Path{}
	now, at = time.Unix(1000, 0), 0
	for range 3 {
		now, at = sample(slow, now, at, 3*time.Second)
	}
	if rto := slow.RTO(0); rto < 3*time.Second || slow.MinimumRTT != 3*time.Second {
		t.Fatalf("after 3 round trips of 3 s: timeout %v, minimum %v", rto, slow.MinimumRTT)
	}
}

// Data in flight through an outage are acknowledged by several receipts
// once the path recovers (feedback goes every few ms), each giving a sample
// about as long as the outage. They waited out the same stall: only the
// first enters the estimates, so the timeout stays as after one such
// sample, however many receipts there are.
func TestOutageSeveralReceiptsKeepTimeout(t *testing.T) {
	for _, receipts := range []int{1, 2, 3, 4, 6, 8, 12} {
		p, now, at := pathAfterRoundTrips(20, 60*time.Millisecond)
		for range 48 {
			_, _ = p.Submitted(1000, now)
			now, at = now.Add(time.Millisecond), at+1000
		}
		now, at = now.Add(4*time.Second), at+4_000_000
		per := uint64(48/receipts) * 1000
		next := p.Received
		for range receipts {
			next += per
			_ = p.Feedback(Receipt{Next: next, ReceivedAt: at}, now)
			now, at = now.Add(5*time.Millisecond), at+5000
		}
		if rto := p.RTO(0); rto > 500*time.Millisecond {
			t.Errorf("outage acknowledged by %d receipts: timeout %v", receipts, rto)
		}
		// Round trips measured after it bring the timeout back.
		for range 8 {
			_, _ = p.Submitted(1000, now)
			now, at = now.Add(60*time.Millisecond), at+60_000
			_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
		}
		if rto := p.RTO(0); rto > 300*time.Millisecond {
			t.Errorf("outage acknowledged by %d receipts, then 8 round trips of 60 ms: timeout %v", receipts, rto)
		}
	}
}

// A minimum that expired while the path carried nothing is not replaced by
// an outage's sample beyond twice the timeout.
func TestOutageSampleAfterIdleKeepsMinimum(t *testing.T) {
	p, now, at := pathAfterRoundTrips(20, 60*time.Millisecond)
	now, at = now.Add(2*MinimumRTTWindow), at+uint64((2*MinimumRTTWindow).Microseconds())
	_, _ = p.Submitted(1000, now)
	now, at = now.Add(4*time.Second), at+4_000_000
	_ = p.Feedback(Receipt{Next: p.Sent, ReceivedAt: at}, now)
	if p.MinimumRTT > 2*200*time.Millisecond {
		t.Fatalf("minimum after an outage's sample: %v", p.MinimumRTT)
	}
}
