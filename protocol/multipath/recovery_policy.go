package multipath

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// A single policy belongs to an outbound (or its server-side recovery group),
// not to a TCP flow. The client is the sole authority for path selection.
type recoveryPolicy struct {
	mu      sync.Mutex
	epoch   uint64
	mask    atomic.Uint32 // legs TCP sessions may use
	udpMask atomic.Uint32 // legs the UDP relay may use
	udp     atomic.Uint32 // leg the client sends bulk UDP on
	udpDown atomic.Uint32 // leg the server sends bulk UDP on
	// changed is closed, and cleared, by an update that changes mask
	// (changes).
	changed atomic.Pointer[chan struct{}]
}

// recoveryState is one version of a recovery policy.
type recoveryState struct {
	epoch                       uint64
	mask, udpMask, udp, udpDown byte
}

func (s recoveryState) valid() bool {
	return s.mask < 1<<maxLegs && s.udpMask < 1<<maxLegs && s.udp < maxLegs && s.udpDown < maxLegs
}

func (p *recoveryPolicy) allows(id uint8) bool    { return p.mask.Load()&(1<<id) != 0 }
func (p *recoveryPolicy) allowsUDP(id uint8) bool { return p.udpMask.Load()&(1<<id) != 0 }
func (p *recoveryPolicy) snapshot() recoveryState {
	p.mu.Lock()
	defer p.mu.Unlock()
	return recoveryState{epoch: p.epoch, mask: byte(p.mask.Load()), udpMask: byte(p.udpMask.Load()), udp: byte(p.udp.Load()), udpDown: byte(p.udpDown.Load())}
}
func (p *recoveryPolicy) update(s recoveryState) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if s.epoch <= p.epoch || !s.valid() {
		return false
	}
	p.epoch = s.epoch
	previous := p.mask.Swap(uint32(s.mask))
	p.udpMask.Store(uint32(s.udpMask))
	p.udp.Store(uint32(s.udp))
	p.udpDown.Store(uint32(s.udpDown))
	if previous != uint32(s.mask) {
		if ch := p.changed.Swap(nil); ch != nil {
			close(*ch)
		}
	}
	return true
}

// changes returns a channel that the next update changing which legs TCP
// sessions may use closes: sessions wait on it, so that they act on a
// verdict at once (pumpLoop).
func (p *recoveryPolicy) changes() <-chan struct{} {
	for {
		if ch := p.changed.Load(); ch != nil {
			return *ch
		}
		ch := make(chan struct{})
		if p.changed.CompareAndSwap(nil, &ch) {
			return ch
		}
	}
}

// legAllowed reports whether the shared health check, if any, allows leg to
// carry anything but probes. A leg it excludes stays attached until it is
// allowed again or falls silent (pumpLoop).
func (c *mpCore) legAllowed(leg *mpLeg) bool {
	return c.cfg.Recovery == nil || c.cfg.Recovery.allows(leg.id)
}

// usableLeg reports whether leg can carry new data now. A leg still waiting
// for its hello response qualifies only if that hello goes out with early
// write: with the first data, or with the first copy of a small flow.
func (c *mpCore) usableLeg(leg *mpLeg) bool {
	return leg != nil && (leg.ready.Load() || leg.readPreamble != nil) && !leg.path.Stale && c.legAllowed(leg)
}

// txMode is what leg id carries in the direction this side sends.
func (c *mpCore) txMode(id uint8) legMode {
	full, small := c.cfg.FullMask, c.cfg.SmallMask
	switch {
	case full|small == 0 || full&(1<<id) != 0:
		return legModeAll
	case small&(1<<id) != 0:
		return legModeSmall
	default:
		return legModeBackup
	}
}

// tierMaskLocked is the usable legs that take new data of a bulk or a small
// flow: for a bulk flow the legs carrying all flows, for a small flow those
// and the legs carrying small flows only. When none of them is usable, the
// next kind takes over: legs carrying small flows only, then backups. Data
// therefore always have a leg while any leg is usable.
func (c *mpCore) tierMaskLocked(bulk bool) uint8 {
	var tiers [3]uint8
	now := time.Now()
	for _, leg := range c.availableLegs() {
		if !c.usableLeg(leg) || bulk && c.helloOverdueLocked(leg, now) {
			continue
		}
		tiers[c.legTier(leg.id, bulk)] |= 1 << leg.id
	}
	for _, mask := range tiers {
		if mask != 0 {
			return mask
		}
	}
	return 0
}

// helloOverdueLocked reports whether leg is still waiting for its hello
// response a retransmission timeout after its hello left (an early-write
// leg's with its first frame, any other's as it joined), as data in flight
// that long would be stalled (stream.Path.Stalled). Such a leg leaves a bulk
// flow's tier: a bulk flow sends neither repairs nor, once another leg of
// its tier is ready, new data on a leg before its response, so it would
// otherwise wait for it until the handshake deadline while the next tier
// could carry the flow. Caller holds stateMu.
func (c *mpCore) helloOverdueLocked(leg *mpLeg, now time.Time) bool {
	if leg.ready.Load() || leg.readPreamble == nil {
		return false
	}
	since := leg.addedAt
	if early, ok := leg.conn.(*clientFastOpenConn); ok {
		// A leg that founds the session sends its hello with its first
		// frame, which may come long after it joined: until then its
		// response is not due.
		at := early.helloAt.Load()
		if at == 0 {
			return false
		}
		since = monoTime(at)
	}
	return now.Sub(since) >= leg.path.RTO(c.cfg.PathStallTimeoutMin)
}

// legTier is the tier of leg id for a bulk or a small flow: 0 first, then
// 1, then backups (2).
func (c *mpCore) legTier(id uint8, bulk bool) int {
	switch c.txMode(id) {
	case legModeSmall:
		if bulk {
			return 1
		}
	case legModeBackup:
		return 2
	}
	return 0
}

// datagramTierLocked is the legs among udp that take a small flow's
// datagrams: those of the tier whose legs carry its stream copies now,
// whether or not they joined this session yet, as datagrams need no
// stream of the session (a new session's second leg joins a round trip or
// more after the first). Without a usable leg it is the first tier among
// udp. Caller holds stateMu.
func (c *mpCore) datagramTierLocked(udp byte) byte {
	var tiers [3]uint8
	for id := uint8(0); id < maxLegs; id++ {
		if udp&(1<<id) != 0 && (c.cfg.Recovery == nil || c.cfg.Recovery.allows(id)) {
			tiers[c.legTier(id, false)] |= 1 << id
		}
	}
	if streams := c.tierMaskLocked(false); streams != 0 {
		for id := uint8(0); id < maxLegs; id++ {
			if streams&(1<<id) != 0 {
				return tiers[c.legTier(id, false)]
			}
		}
	}
	for _, mask := range tiers {
		if mask != 0 {
			return mask
		}
	}
	return 0
}

// currentTierLocked is the tier of the flow's current kind.
func (c *mpCore) currentTierLocked() uint8 {
	return c.tierMaskLocked(c.active.Load())
}

// fastestTierLegLocked is the leg of a tier with the highest delivery rate,
// the one with the shortest round trip among unmeasured ones.
func (c *mpCore) fastestTierLegLocked(bulk bool) *mpLeg {
	mask := c.tierMaskLocked(bulk)
	var best *mpLeg
	for _, leg := range c.availableLegs() {
		if mask&(1<<leg.id) == 0 {
			continue
		}
		if best == nil || leg.path.Rate > best.path.Rate || leg.path.Rate == best.path.Rate && leg.path.SRTT < best.path.SRTT {
			best = leg
		}
	}
	return best
}

// otherUsableLeg returns a usable leg other than id, preferring the legs
// that carry all flows; nil when there is none.
func (c *mpCore) otherUsableLeg(id uint8) *mpLeg {
	var fallback *mpLeg
	for _, leg := range c.availableLegs() {
		if leg.id == id || !c.usableLeg(leg) {
			continue
		}
		if c.txMode(leg.id) != legModeBackup {
			return leg
		}
		if fallback == nil {
			fallback = leg
		}
	}
	return fallback
}

// errPathUnavailable closes a session's leg that the shared health check
// excluded, once the check allows it again or nothing has arrived on it for
// excludedLegSilence (pumpLoop). The health change itself is logged once,
// not per session.
var errPathUnavailable = errors.New("multipath path declared unavailable by shared health check")

// recoveryHealth tracks one kind of reply, TCP control or UDP, on one leg.
// TCP and UDP health are separate: a leg whose child relays no UDP, or
// whose UDP is blocked, still carries TCP sessions.
type recoveryHealth struct {
	last       time.Time // latest reply proving a recent challenge
	since      time.Time
	healthy    bool
	hadFailure bool
	// failures counts recent losses of a healthy path; the return hold
	// doubles with each one inside the failback window.
	failures    int
	lastFailure time.Time

	// Reporting only; none of these steer path choice.
	accountedAt      time.Time // healthy and unhealthy time are counted up to here
	healthyTotal     time.Duration
	unhealthyTotal   time.Duration
	unavailableCount uint64
	unavailableAt    time.Time // start of the latest loss of a healthy path
	recoveredAt      time.Time // its end; zero while it lasts
}

type healthTransition int

const (
	healthUnchanged healthTransition = iota
	healthLost
	healthRecovered
)

const failbackHoldMin = 3 * time.Second

// hold is the stability period before returning to this path: three seconds
// after an isolated failure, doubling for repeated failures, up to delay.
func (h *recoveryHealth) hold(delay time.Duration) time.Duration {
	if h.failures <= 1 {
		return min(delay, failbackHoldMin)
	}
	return min(delay, failbackHoldMin<<min(h.failures-1, 16))
}

// usable reports a healthy path that has also been stable for its hold
// since it last failed.
func (h *recoveryHealth) usable(now time.Time, delay time.Duration) bool {
	return h.healthy && (!h.hadFailure || now.Sub(h.since) >= h.hold(delay))
}

// Each reply proves a recently issued challenge. Time spent behind a stalled
// reliable stream does not become fresh evidence when that stream unblocks.
func (h *recoveryHealth) refresh(now time.Time, timeout, delay time.Duration) healthTransition {
	good := !h.last.IsZero() && now.Sub(h.last) < timeout
	h.account(now)
	transition := healthUnchanged
	if good && !h.healthy {
		h.since = now
		if !h.unavailableAt.IsZero() {
			h.recoveredAt = now
			transition = healthRecovered
		}
	}
	if !good {
		// An unanswered startup probe is not a recovered-path failure. Once
		// a confirmed healthy path fails, all later returns use the hold.
		if h.healthy {
			h.hadFailure = true
			if h.lastFailure.IsZero() || now.Sub(h.lastFailure) >= delay+timeout {
				h.failures = 0
			}
			h.failures++
			h.lastFailure = now
			h.unavailableCount++
			h.unavailableAt, h.recoveredAt = now, time.Time{}
			transition = healthLost
		}
		h.since = time.Time{}
	}
	h.healthy = good
	return transition
}

// account adds the time since the last refresh to the state it was spent in.
// Time before the first confirmed reply counts as unhealthy.
func (h *recoveryHealth) account(now time.Time) {
	if !h.accountedAt.IsZero() {
		if h.healthy {
			h.healthyTotal += now.Sub(h.accountedAt)
		} else {
			h.unhealthyTotal += now.Sub(h.accountedAt)
		}
	}
	h.accountedAt = now
}

// age describes how long ago the latest reply came.
func (h *recoveryHealth) age(now time.Time) string {
	if h.last.IsZero() {
		return "never"
	}
	return now.Sub(h.last).Round(100*time.Millisecond).String() + " ago"
}

// lastOutage is the length of the latest loss of a healthy path, growing
// while it lasts.
func (h *recoveryHealth) lastOutage(now time.Time) time.Duration {
	if h.unavailableAt.IsZero() {
		return 0
	}
	if h.recoveredAt.IsZero() {
		return now.Sub(h.unavailableAt)
	}
	return h.recoveredAt.Sub(h.unavailableAt)
}

// healthMask is the legs whose health is usable; when the failback holds
// leave none, the healthy ones. A leg of previous, the mask so far, stays
// while it is healthy: a hold delays a failed leg's return, and a leg
// already carrying traffic (allowed as the only healthy ones were, say,
// after the legs failed together and came back at different times) is
// not taken out again because another's hold ended first.
func healthMask(health *[maxLegs]recoveryHealth, legs int, now time.Time, delay time.Duration, previous byte) byte {
	var usable, healthy byte
	for id := 0; id < legs && id < maxLegs; id++ {
		if health[id].usable(now, delay) {
			usable |= 1 << id
		}
		if health[id].healthy {
			healthy |= 1 << id
		}
	}
	if usable == 0 {
		return healthy
	}
	return usable | previous&healthy
}

// udpChoice picks the leg a direction sends bulk UDP on: among the usable
// legs of the best kind available (carrying all flows, then small flows
// only, then backups) the one with the shortest UDP round trip. It stays on
// the current leg until another of that kind has been a fifth faster for
// udpSwitchAfter, and leaves at once a leg no longer usable or of a worse
// kind than one available.
type udpChoice struct {
	leg         byte
	chosen      bool // the first choice takes the fastest leg at once
	betterSince time.Time
}

const udpSwitchAfter = 3 * time.Second

func (u *udpChoice) update(mask byte, mode func(byte) legMode, rtt [maxLegs]time.Duration, now time.Time) byte {
	if mask == 0 {
		u.betterSince = time.Time{}
		return u.leg
	}
	var tiers [3]byte
	for id := byte(0); id < maxLegs; id++ {
		if mask&(1<<id) != 0 {
			tiers[mode(id)] |= 1 << id
		}
	}
	var tier byte
	for _, t := range tiers {
		if t != 0 {
			tier = t
			break
		}
	}
	faster := func(a, b byte) bool {
		switch {
		case rtt[a] == 0:
			return false
		case rtt[b] == 0:
			return true
		}
		return rtt[a] < rtt[b]
	}
	best := byte(maxLegs)
	for id := byte(0); id < maxLegs; id++ {
		if tier&(1<<id) != 0 && (best == maxLegs || faster(id, best)) {
			best = id
		}
	}
	if tier&(1<<u.leg) == 0 || !u.chosen && rtt[best] != 0 {
		u.leg, u.chosen, u.betterSince = best, rtt[best] != 0, time.Time{}
		return u.leg
	}
	if best == u.leg || rtt[best] == 0 || rtt[u.leg] != 0 && rtt[best]*5 > rtt[u.leg]*4 {
		u.betterSince = time.Time{}
		return u.leg
	}
	if u.betterSince.IsZero() {
		u.betterSince = now
	} else if now.Sub(u.betterSince) >= udpSwitchAfter {
		u.leg, u.betterSince = best, time.Time{}
	}
	return u.leg
}

func recoveryDurations(timeout, delay time.Duration) (time.Duration, time.Duration, error) {
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	if delay == 0 {
		delay = 30 * time.Second
	}
	if timeout < time.Second || timeout > 5*time.Minute {
		return 0, 0, errors.New("failover_timeout must be between 1s and 5m")
	}
	if delay < time.Second || delay > time.Hour {
		return 0, 0, errors.New("failback_delay must be between 1s and 1h")
	}
	return timeout, delay, nil
}
