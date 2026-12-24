package multipath

import (
	"math"
	"math/bits"
	"time"
)

type recoveryPathStatus struct {
	Healthy    bool  `json:"healthy"`     // TCP control replies arrive
	UDPHealthy bool  `json:"udp_healthy"` // UDP replies arrive
	UDPCapable bool  `json:"udp_capable"` // the child relays UDP
	TCPAgeMS   int64 `json:"tcp_reply_age_ms"`
	UDPAgeMS   int64 `json:"udp_reply_age_ms"`
	UDPRTTUS   int64 `json:"udp_rtt_us"`
	StableMS   int64 `json:"stable_ms"`
	// Since process start, for TCP health. A loss counts when a healthy
	// path stops replying; time before the first reply is unhealthy.
	HealthyTotalMS     int64  `json:"healthy_total_ms"`
	UnhealthyTotalMS   int64  `json:"unhealthy_total_ms"`
	UnavailableCount   uint64 `json:"unavailable_count"`
	LastUnavailableAge int64  `json:"last_unavailable_age_ms"`
	LastOutageMS       int64  `json:"last_outage_ms"`
	UDPUnavailable     uint64 `json:"udp_unavailable_count"`
	// UDP challenges (one a second, four while a reply is overdue) that
	// were answered or not within failover_timeout: the leg's round-trip
	// loss for small datagrams. Recent covers the last probeWindow.
	UDPProbes           uint64 `json:"udp_probes"`
	UDPProbesLost       uint64 `json:"udp_probes_lost"`
	UDPProbesRecent     int    `json:"udp_probes_recent"`
	UDPProbesRecentLost int    `json:"udp_probes_recent_lost"`
	// small_flow_datagrams: one-way loss in percent of this client's
	// datagrams (from their acknowledgements), and estimated from the
	// challenges; -1 while unknown.
	DatagramLossOut   float64 `json:"datagram_loss_out_pct"`
	DatagramLossProbe float64 `json:"datagram_loss_probe_pct"`
	// DatagramRateIn is how fast this leg delivers the server's datagram
	// bursts here (Mbit/s, zero: not measured); the server paces them to it.
	DatagramRateIn float64 `json:"datagram_rate_in_mbps,omitempty"`
	// DatagramSRTT and DatagramRTTVar are this side's datagram round trip
	// on the leg and its variation (ms), as the sessions measure them from
	// their acknowledgements; zero while unknown.
	DatagramSRTT   float64 `json:"datagram_srtt_ms,omitempty"`
	DatagramRTTVar float64 `json:"datagram_rttvar_ms,omitempty"`
}
type recoveryStatus struct {
	FailoverTimeoutMS int64                       `json:"failover_timeout_ms"`
	FailbackDelayMS   int64                       `json:"failback_delay_ms"`
	TCPMask           byte                        `json:"tcp_mask"`
	UDPMask           byte                        `json:"udp_mask"`
	UDPUp             byte                        `json:"udp_up"`
	UDPDown           byte                        `json:"udp_down"`
	UDPDirect         bool                        `json:"udp_direct"` // new UDP associations go direct (see udpDirectLocked)
	CreateLeg         byte                        `json:"create_leg"`
	Paths             [maxLegs]recoveryPathStatus `json:"paths"`
}

func (r *recoveryClient) snapshot(now time.Time) *recoveryStatus {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	state := r.policy.snapshot()
	s := &recoveryStatus{
		FailoverTimeoutMS: r.timeout.Milliseconds(), FailbackDelayMS: r.delay.Milliseconds(),
		TCPMask: state.mask, UDPMask: state.udpMask, UDPUp: state.udp, UDPDown: state.udpDown,
		UDPDirect: r.udpDirectLocked(now), CreateLeg: r.tcpPath(),
	}
	age := func(t time.Time) int64 {
		if t.IsZero() {
			return -1
		}
		return max(0, now.Sub(t).Milliseconds())
	}
	for id, h := range r.health {
		h.account(now) // a copy: the open interval is added to this report only
		u := r.udpHealth[id]
		s.Paths[id] = recoveryPathStatus{
			Healthy: h.healthy, UDPHealthy: u.healthy, UDPCapable: r.udpCapable[id],
			TCPAgeMS: age(h.last), UDPAgeMS: age(u.last), UDPRTTUS: r.udpRTT[id].Microseconds(), StableMS: age(h.since),
			HealthyTotalMS: h.healthyTotal.Milliseconds(), UnhealthyTotalMS: h.unhealthyTotal.Milliseconds(),
			UnavailableCount: h.unavailableCount, LastUnavailableAge: age(h.unavailableAt),
			LastOutageMS: h.lastOutage(now).Milliseconds(), UDPUnavailable: u.unavailableCount,
		}
		p := &r.udpProbes[id]
		s.Paths[id].UDPProbes, s.Paths[id].UDPProbesLost = p.total, p.lost
		s.Paths[id].UDPProbesRecent, s.Paths[id].UDPProbesRecentLost = p.recent()
		path := &s.Paths[id]
		path.DatagramLossOut, path.DatagramLossProbe = -1, -1
		if loss, ok := r.dgState.lossEstimate(id); ok {
			path.DatagramLossOut = math.Round(loss*1000) / 10
		}
		if loss, ok := r.probeOneWay(id); ok {
			path.DatagramLossProbe = math.Round(loss*1000) / 10
		}
		path.DatagramRateIn = math.Round(r.dgState.burstRate(id, now)*8/1e5) / 10
		rtt := r.dgState.rtt[id].get()
		path.DatagramSRTT, path.DatagramRTTVar = durationMilliseconds(rtt.srtt), durationMilliseconds(rtt.rttvar)
	}
	return s
}

// probeWindow is how many of the latest challenge outcomes the recent loss
// covers: about a minute at one challenge a second.
const probeWindow = 64

// probeOutcomes counts answered and lost challenges, all time and over the
// last probeWindow (a shift register, 1 = lost).
type probeOutcomes struct {
	total, lost uint64
	window      uint64
	n           int
}

func (p *probeOutcomes) record(lost bool) {
	p.total++
	p.window <<= 1
	if lost {
		p.lost++
		p.window |= 1
	}
	p.n = min(p.n+1, probeWindow)
}

func (p *probeOutcomes) recent() (n, lost int) {
	return p.n, bits.OnesCount64(p.window)
}
