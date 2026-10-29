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
	mu    sync.Mutex
	epoch uint64
	mask  atomic.Uint32
	udp   atomic.Uint32
}

func (p *recoveryPolicy) allows(id uint8) bool { return p.mask.Load()&(1<<id) != 0 }
func (p *recoveryPolicy) snapshot() (uint64, byte, byte) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.epoch, byte(p.mask.Load()), byte(p.udp.Load())
}
func (p *recoveryPolicy) update(epoch uint64, mask, udp byte) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch <= p.epoch || mask > 3 || udp > 1 {
		return false
	}
	p.epoch = epoch
	p.mask.Store(uint32(mask))
	p.udp.Store(uint32(udp))
	return true
}

// usableLeg reports whether leg can carry new data now. A leg still waiting
// for its hello response qualifies only if that hello creates the session
// with early write: it is sent with the first data, on leg0 or, when leg0
// cannot reach the server, on leg1.
func (c *mpCore) usableLeg(leg *mpLeg) bool {
	return leg != nil && (leg.ready.Load() || leg.readPreamble != nil) && !leg.path.Stale &&
		(c.cfg.Recovery == nil || c.cfg.Recovery.allows(leg.id))
}

// preferredDataLeg carries new data before activation (and all data when
// aggregation is off): leg0 while usable, otherwise leg1. Losing or stalling
// leg0 therefore moves the session to leg1 without the failover option.
func (c *mpCore) preferredDataLeg() *mpLeg {
	for id := uint8(0); id < 2; id++ {
		if leg := c.getLeg(id); c.usableLeg(leg) {
			return leg
		}
	}
	return nil
}

// otherUsableLeg returns a usable leg other than id, if any.
func (c *mpCore) otherUsableLeg(id uint8) *mpLeg {
	if leg := c.getLeg(1 - id); c.usableLeg(leg) {
		return leg
	}
	return nil
}

// errPathUnavailable closes a session's leg that the shared health check no
// longer allows. The health change itself is logged once, not per session.
var errPathUnavailable = errors.New("multipath path declared unavailable by shared health check")

type recoveryHealth struct {
	lastTCP, lastUDP time.Time
	since            time.Time
	healthy          bool
	hadFailure       bool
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
	unavailableCause string    // the reply that went stale: tcp, udp or tcp_udp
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

// Each reply proves a recently issued challenge. Time spent behind a stalled
// reliable stream does not become fresh evidence when that stream unblocks.
func (h *recoveryHealth) refresh(now time.Time, timeout, delay time.Duration) healthTransition {
	tcpStale := h.lastTCP.IsZero() || now.Sub(h.lastTCP) >= timeout
	udpStale := h.lastUDP.IsZero() || now.Sub(h.lastUDP) >= timeout
	good := !tcpStale && !udpStale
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
			switch {
			case tcpStale && udpStale:
				h.unavailableCause = "tcp_udp"
			case tcpStale:
				h.unavailableCause = "tcp"
			default:
				h.unavailableCause = "udp"
			}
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
	if !h.accountedAt.IsZero() && now.After(h.accountedAt) {
		if h.healthy {
			h.healthyTotal += now.Sub(h.accountedAt)
		} else {
			h.unhealthyTotal += now.Sub(h.accountedAt)
		}
	}
	h.accountedAt = now
}

// staleReplies describes the replies that were missing when the path was
// last declared unavailable.
func (h *recoveryHealth) staleReplies(now time.Time) string {
	age := func(at time.Time) string {
		if at.IsZero() {
			return "-"
		}
		return now.Sub(at).Round(100 * time.Millisecond).String()
	}
	switch h.unavailableCause {
	case "tcp":
		return "no TCP reply for " + age(h.lastTCP) + ", UDP reply " + age(h.lastUDP) + " ago"
	case "udp":
		return "no UDP reply for " + age(h.lastUDP) + ", TCP reply " + age(h.lastTCP) + " ago"
	default:
		return "no TCP reply for " + age(h.lastTCP) + ", no UDP reply for " + age(h.lastUDP)
	}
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

func recoveryChoice(current, preferred byte, health [2]recoveryHealth, now time.Time, delay time.Duration) byte {
	if current == preferred || !health[current].healthy {
		if health[preferred].healthy {
			return preferred
		}
		if health[1-preferred].healthy {
			return 1 - preferred
		}
		return current
	}
	if health[preferred].healthy && (!health[preferred].hadFailure || now.Sub(health[preferred].since) >= health[preferred].hold(delay)) {
		return preferred
	}
	return current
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
