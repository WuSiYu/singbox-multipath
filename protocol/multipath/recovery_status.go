package multipath

import "time"

type recoveryPathStatus struct {
	Healthy  bool  `json:"healthy"`
	TCPAgeMS int64 `json:"tcp_reply_age_ms"`
	UDPAgeMS int64 `json:"udp_reply_age_ms"`
	StableMS int64 `json:"stable_ms"`
	// Since process start. A loss counts when a healthy path stops replying;
	// time before the first reply is unhealthy.
	HealthyTotalMS     int64  `json:"healthy_total_ms"`
	UnhealthyTotalMS   int64  `json:"unhealthy_total_ms"`
	UnavailableCount   uint64 `json:"unavailable_count"`
	LastUnavailableAge int64  `json:"last_unavailable_age_ms"`
	LastOutageMS       int64  `json:"last_outage_ms"`
	LastCause          string `json:"last_unavailable_cause,omitempty"`
}
type recoveryStatus struct {
	Enabled           bool                  `json:"enabled"`
	FailoverTimeoutMS int64                 `json:"failover_timeout_ms"`
	FailbackDelayMS   int64                 `json:"failback_delay_ms"`
	TCPPath           byte                  `json:"tcp_path"`
	UDPPath           byte                  `json:"udp_path"`
	UDPPreferred      byte                  `json:"udp_preferred"`
	UsableMask        byte                  `json:"usable_mask"`
	Paths             [2]recoveryPathStatus `json:"paths"`
}

func (r *recoveryClient) snapshot(now time.Time) *recoveryStatus {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	_, mask, udp := r.policy.snapshot()
	s := &recoveryStatus{Enabled: true, FailoverTimeoutMS: r.timeout.Milliseconds(), FailbackDelayMS: r.delay.Milliseconds(), TCPPath: r.tcpPath(), UDPPath: udp, UDPPreferred: r.preferredUDP, UsableMask: mask}
	age := func(t time.Time) int64 {
		if t.IsZero() {
			return -1
		}
		return max(0, now.Sub(t).Milliseconds())
	}
	for id, h := range r.health {
		h.account(now) // a copy: the open interval is added to this report only
		s.Paths[id] = recoveryPathStatus{
			Healthy: h.healthy, TCPAgeMS: age(h.lastTCP), UDPAgeMS: age(h.lastUDP), StableMS: age(h.since),
			HealthyTotalMS: h.healthyTotal.Milliseconds(), UnhealthyTotalMS: h.unhealthyTotal.Milliseconds(),
			UnavailableCount: h.unavailableCount, LastUnavailableAge: age(h.unavailableAt),
			LastOutageMS: h.lastOutage(now).Milliseconds(), LastCause: h.unavailableCause,
		}
	}
	return s
}
