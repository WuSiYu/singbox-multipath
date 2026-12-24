package multipath

import "time"

const (
	defaultActivationWindow = 200 * time.Millisecond
	// fallbackWindow is how long a bulk flow must stay below half the
	// small flow rate, with nothing backlogged, to become small again.
	fallbackWindow = 2 * time.Second
)

// activationLoop moves a small flow to bulk when the legs carrying it are
// its bottleneck. The rate trigger is the redundancy token bucket in the
// pump (redundantLocked). With BulkFallback it also moves a bulk flow that
// slowed down back to small.
func (c *mpCore) activationLoop() {
	if c.cfg.SmallRate == 0 {
		return
	}
	interval := min(max(c.cfg.ActivationWindow/10, 20*time.Millisecond), 200*time.Millisecond)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	var queueHighSince, delayHighSince, lowSince time.Time
	var lowBase uint64
	var plateau ratePlateau
	var sent flowRate
	var idleNext uint64
	idleTicks, current := 0, interval
	wasBulk := false
	for {
		select {
		case <-c.done:
			return
		case now := <-ticker.C:
			if c.active.Load() {
				if !c.cfg.BulkFallback {
					return
				}
				if !wasBulk {
					wasBulk, lowSince, lowBase = true, now, c.ingressBytes.Load()
					// A flow that went bulk from idle (the pump's rate
					// trigger) is sampled at the normal rate again: the
					// fallback must see its backlog.
					if current != interval {
						ticker.Reset(interval)
						current, idleTicks = interval, 0
					}
				}
				c.stateMu.Lock()
				pending := c.tx.WriteNext - min(c.tx.Next, c.tx.WriteNext)
				c.stateMu.Unlock()
				bytesNow := c.ingressBytes.Load()
				if pending > uint64(c.cfg.FrameSize) || c.writerBacklogged(now) {
					lowSince, lowBase = now, bytesNow
					continue
				}
				if elapsed := now.Sub(lowSince); elapsed >= fallbackWindow {
					if rate := float64(bytesNow-lowBase) / elapsed.Seconds(); rate*2 < float64(c.cfg.SmallRate) {
						c.exitBulk()
						wasBulk = false
						queueHighSince, delayHighSince, plateau, sent = time.Time{}, time.Time{}, ratePlateau{}, flowRate{}
						c.sendRate.Store(0)
						continue
					}
					lowSince, lowBase = now, bytesNow
				}
				continue
			}
			wasBulk = false
			// An idle small flow is checked less often, down to once a
			// second: thousands of idle connections must not each wake 50
			// times a second. The bulk triggers need 200 ms of evidence
			// anyway, and the rate trigger runs in the pump.
			c.stateMu.Lock()
			idle := c.tx.Next == idleNext && c.tx.WriteNext == c.tx.Next
			idleNext = c.tx.Next
			c.stateMu.Unlock()
			if idle {
				idleTicks++
			} else {
				idleTicks = 0
			}
			want := interval
			if idleTicks >= 10 {
				want = min(time.Second, interval<<min(idleTicks-10, 6))
			}
			if want != current {
				ticker.Reset(want)
				current = want
			}
			// The small flow's legs are its bottleneck when the application
			// keeps the small, rate-sized unsent queue at least half full
			// and the fastest of them stopped growing its delivery rate. A
			// backlog during slow start only shows a window opening.
			c.stateMu.Lock()
			primary := c.fastestTierLegLocked(false)
			if primary == nil {
				c.stateMu.Unlock()
				continue
			}
			backlogBytes := int64(c.tx.WriteNext - min(c.tx.Next, c.tx.WriteNext))
			queueBytes := int64(c.unsentLimitLocked())
			full := plateau.update(primary.path.Rate, primary.path.SRTT, now)
			// The round-trip trigger only judges a flow sending at least a
			// quarter of the small flow rate over the last second. Below
			// that, the legs' round trips rise for other reasons (other
			// flows, loss recovery, delay spikes), and the flow keeps its
			// copies: interactive traffic, games, calls and modest streams
			// are never made bulk by them. The backlog trigger needs the
			// unsent queue half full, which such flows never reach; it is
			// what makes a flow bulk whose legs are all slower than it (two
			// 5 Mbit/s legs under a 10 Mbit/s upload), as the legs then
			// hold its send rate below the quarter.
			rate := sent.update(c.tx.Next, now)
			c.sendRate.Store(uint64(rate))
			eligible := rate*bottleneckShare >= float64(c.cfg.SmallRate)
			// A child transport with large windows absorbs the backlog
			// itself, so the unsent queue stays short while the legs queue
			// seconds of data for every session sharing them. Their round
			// trips still show the queue. Every leg carrying the flow must
			// show it: each carries a copy, so one leg that stalls or
			// blacks out delays nothing and does not make the flow bulk.
			queued := eligible && c.tierQueuedLocked(now)
			c.stateMu.Unlock()
			if queued {
				if delayHighSince.IsZero() {
					delayHighSince = now
				} else if now.Sub(delayHighSince) >= c.cfg.ActivationWindow {
					c.enterBulk(activationInfo{Reason: activationReasonQueue, BacklogBytes: backlogBytes, QueueBytes: queueBytes, Elapsed: now.Sub(delayHighSince), RequiredDuration: c.cfg.ActivationWindow})
					continue
				}
			} else {
				delayHighSince = time.Time{}
			}
			if backlogBytes*2 >= queueBytes {
				if queueHighSince.IsZero() {
					queueHighSince = now
				} else if now.Sub(queueHighSince) >= c.cfg.ActivationWindow && full {
					c.enterBulk(activationInfo{Reason: activationReasonQueue, BacklogBytes: backlogBytes, QueueBytes: queueBytes, Elapsed: now.Sub(queueHighSince), RequiredDuration: c.cfg.ActivationWindow})
					continue
				}
			} else {
				queueHighSince = time.Time{}
			}
		}
	}
}

// bottleneckShare: the bottleneck triggers apply to flows sending at least
// 1/bottleneckShare of the small flow rate.
const bottleneckShare = 4

// flowRate is a flow's send rate (new data handed to its legs) over the last
// flowRateWindow, once at least flowRateMinimum of history exists: a burst
// alone does not count as a rate (a quarter of the default small flow rate
// over half a second exceeds the 256 KiB burst), and an idle gap dilutes it.
type flowRate struct {
	samples []rateSample
	rate    float64 // bytes/s; zero until flowRateMinimum of history
}

type rateSample struct {
	at   time.Time
	sent uint64
}

const (
	flowRateWindow  = time.Second
	flowRateMinimum = 500 * time.Millisecond
)

func (r *flowRate) update(sent uint64, now time.Time) float64 {
	if n := len(r.samples); n > 0 && sent < r.samples[n-1].sent {
		r.samples = r.samples[:0]
	}
	r.samples = append(r.samples, rateSample{now, sent})
	// Keep the newest sample at least a window old as the base.
	drop := 0
	for drop+1 < len(r.samples) && now.Sub(r.samples[drop+1].at) >= flowRateWindow {
		drop++
	}
	r.samples = r.samples[drop:]
	base := r.samples[0]
	if elapsed := now.Sub(base.at); elapsed >= flowRateMinimum {
		r.rate = float64(sent-base.sent) / elapsed.Seconds()
	} else {
		r.rate = 0
	}
	return r.rate
}

// tierQueuedLocked reports whether every usable leg carrying the small
// flow has a recent minimum round trip well above its minimum (twice it,
// and 50 ms more): they all queue. Heavy loss inflates SRTT as well, since
// data wait inside the child for retransmissions, but some samples still
// arrive at the propagation delay; only a queue raises every sample.
// Caller holds stateMu.
func (c *mpCore) tierQueuedLocked(now time.Time) bool {
	tier := c.tierMaskLocked(false)
	queued := false
	for _, leg := range c.availableLegs() {
		if tier&(1<<leg.id) == 0 {
			continue
		}
		minimum, recent := leg.path.MinimumRTT, leg.path.RecentMinimum(now)
		if minimum == 0 || recent == 0 || recent <= max(2*minimum, minimum+50*time.Millisecond) {
			return false
		}
		queued = true
	}
	return queued
}

// enterBulk makes the flow bulk: legs carrying small flows only stop taking
// its data and the others aggregate it. It may run with stateMu held.
func (c *mpCore) enterBulk(info activationInfo) {
	c.activationMu.Lock()
	if c.active.Load() {
		c.activationMu.Unlock()
		return
	}
	c.activation = info
	c.activationAt = time.Now()
	c.active.Store(true)
	c.bulkEntries.Add(1)
	callback := c.cfg.OnBulk
	c.activationMu.Unlock()
	wakeFlow(c.pumpWake)
	if callback != nil && info.Reason != activationReasonAlways {
		callback(info, true)
	}
}

// exitBulk makes a bulk flow small again, with a full redundancy burst.
func (c *mpCore) exitBulk() {
	c.stateMu.Lock()
	c.activationMu.Lock()
	if !c.active.Load() {
		c.activationMu.Unlock()
		c.stateMu.Unlock()
		return
	}
	c.active.Store(false)
	c.redundantAt = time.Time{}
	c.bulkExits.Add(1)
	info := c.activation
	callback := c.cfg.OnBulk
	c.activationMu.Unlock()
	c.stateMu.Unlock()
	wakeFlow(c.pumpWake)
	if callback != nil {
		callback(info, false)
	}
}

// ratePlateau detects that a path's delivery rate stopped growing, as BBR
// detects a full pipe: no 25% gain over two round trips. Growth restarts the
// count at once; a path that delivers nothing measurable does not grow.
type ratePlateau struct {
	roundStart time.Time
	best       float64
	rounds     int
}

func (p *ratePlateau) update(rate float64, rtt time.Duration, now time.Time) bool {
	switch {
	case p.roundStart.IsZero():
		p.roundStart, p.best = now, rate
	case rate > 0 && rate >= p.best*1.25:
		p.roundStart, p.best, p.rounds = now, rate, 0
	case now.Sub(p.roundStart) >= max(rtt, 10*time.Millisecond):
		p.roundStart, p.best = now, max(p.best, rate)
		p.rounds++
	}
	return p.rounds >= 2
}
