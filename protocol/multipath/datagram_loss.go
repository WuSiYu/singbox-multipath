package multipath

import (
	"encoding/binary"
	"math"
	"sync"
	"time"
)

// Per-leg state that the sessions of a client, or of a server group, share
// (small_flow_datagrams): each leg's round trip and datagram loss as the
// sessions measure them from their acknowledgements (datagram_ack.go), so
// that a new session starts from what the others learned.
//
// The client also measures how fast each leg delivers the server's bursts
// (burstMeter) and reports that rate in the datagram copies of its
// feedback: the server paces its bursts to it (legPacer).

const (
	// rateFresh is how long a reported burst rate is used: it changes
	// slowly, and a leg idle for a while still has it.
	rateFresh = 5 * time.Minute
	// lossSamples is about how many resolved packets the loss estimate
	// covers: the counts halve each time they reach twice that. It is used
	// from lossMinSamples on.
	lossSamples    = 64
	lossMinSamples = 16
)

// oneWayLoss converts a round-trip loss (a challenge or its reply lost) to
// the loss of one direction, assuming both lose alike.
func oneWayLoss(roundTrip float64) float64 {
	return 1 - math.Sqrt(1-min(max(roundTrip, 0), 1))
}

// burstMeter measures how fast a leg delivers the datagrams its peer sends
// back to back. That is the rate the leg's child forwards them at (a
// Hysteria2 leg paces at its bandwidth), not what the peer handed it.
//
// A burst is what arrives with gaps under burstGap; its sample is the bytes
// that arrived after the first over the time it took. A higher sample
// counts at once, a lower one a quarter of the way, as a burst may share
// the leg with other traffic. A burst longer than burstProbeSpan that is
// already faster than the rate counts at once and starts over: the
// server's pacer writes a backlog at a quarter above the rate with gaps
// under burstGap, so without this a rate that a steady, slower flow left
// behind would hold the pacer down for as long as the backlog lasts. The
// rate thus rises by a quarter each burstProbeSpan while the pacer holds
// data back, until the leg itself spaces the datagrams. Bursts of acknowledgements (small datagrams)
// show what the peer sent, not what the leg could carry, and do not count.
// Datagrams lost on the way are not counted; the server allows for its
// measured loss (recoveryServerGroup.initPacers).
type burstMeter struct {
	mu      sync.Mutex
	lastAt  time.Time
	start   time.Time
	first   int // bytes of the burst's first arrival
	bytes   int
	packets int
	rate    float64 // bytes/s
	at      time.Time
}

const (
	// burstGap ends a burst; burstPackets arrivals averaging burstMinSize
	// bytes make a sample.
	burstGap     = 10 * time.Millisecond
	burstPackets = 16
	burstMinSize = 512
	// burstMinSpan is the shortest burst that counts: a reader that takes
	// several datagrams at once would see an endless rate in a shorter one.
	burstMinSpan = time.Millisecond
	// burstProbeSpan: see burstMeter.
	burstProbeSpan = 50 * time.Millisecond
)

// observe counts a datagram of size bytes arriving now.
func (b *burstMeter) observe(size int, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.packets > 0 && now.Sub(b.lastAt) < burstGap {
		b.bytes += size
		b.packets++
		if span := now.Sub(b.start); span >= burstProbeSpan && b.packets >= burstPackets && b.bytes >= b.packets*burstMinSize {
			if sample := float64(b.bytes-b.first) / span.Seconds(); sample > b.rate {
				b.rate, b.at = sample, now
				b.start, b.first, b.bytes, b.packets = now, size, size, 1
			}
		}
	} else {
		b.closeLocked()
		b.start, b.first, b.bytes, b.packets = now, size, size, 1
	}
	b.lastAt = now
}

// closeLocked takes the open burst as a sample.
func (b *burstMeter) closeLocked() {
	span := b.lastAt.Sub(b.start)
	if b.packets < burstPackets || span < burstMinSpan || b.bytes < b.packets*burstMinSize {
		b.packets = 0
		return
	}
	sample := float64(b.bytes-b.first) / span.Seconds()
	if sample > b.rate || b.rate == 0 {
		b.rate = sample
	} else {
		b.rate += (sample - b.rate) / 4
	}
	b.at = b.lastAt
	b.packets = 0
}

// estimate returns the rate in bytes/s while it is fresh, zero otherwise;
// a burst that has ended counts.
func (b *burstMeter) estimate(now time.Time) float64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.packets > 0 && now.Sub(b.lastAt) >= burstGap {
		b.closeLocked()
	}
	if b.at.IsZero() || now.Sub(b.at) >= rateFresh {
		return 0
	}
	return b.rate
}

// legReport is what the client tells the server about a leg: the rate it
// delivers the server's bursts at, in bytes/s (zero: unknown).
type legReport struct {
	rate float64
}

// datagramPath is the sending side's view of a leg.
type datagramPath struct {
	loss float64 // datagram loss towards the peer, zero when unknown
	rtt  time.Duration
}

// legRTT is a leg's round trip as RFC 6298 smooths it, and the latest.
type legRTT struct {
	srtt, rttvar, latest time.Duration
}

// sharedRTT is a leg's round trip from the samples all sessions of a client
// (or a server group) take: they share the leg, and a new session starts
// from what the others saw, as TCP's cached metrics let a new connection.
type sharedRTT struct {
	mu sync.Mutex
	r  legRTT
}

func (s *sharedRTT) observe(sample time.Duration) {
	if sample <= 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &s.r
	r.latest = sample
	if r.srtt == 0 {
		r.srtt, r.rttvar = sample, sample/2
		return
	}
	r.rttvar = (3*r.rttvar + (r.srtt - sample).Abs()) / 4
	r.srtt = (7*r.srtt + sample) / 8
}

func (s *sharedRTT) get() legRTT {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.r
}

// datagramLegState is a client's or a server group's shared per-leg state.
type datagramLegState struct {
	burst      [maxLegs]burstMeter // client: rate of the server's bursts arriving
	rtt        [maxLegs]sharedRTT  // round trips the sessions measured
	mu         sync.Mutex
	lossLost   [maxLegs]float64 // packets resolved as lost, decayed
	lossTotal  [maxLegs]float64 // packets resolved, decayed
	peerRate   [maxLegs]float64 // server: the client's report of its bursts
	peerRateAt [maxLegs]time.Time
}

// observeLoss counts a packet resolved on leg id: lost or acknowledged. The
// estimate is a ratio of counts rather than a moving average: an
// acknowledgement resolves the packets that arrived at once and those lost
// only a little later, and an average would weigh the last losses most.
func (s *datagramLegState) observeLoss(id int, lost bool) {
	if s == nil || id >= maxLegs {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.lossTotal[id]++
	if lost {
		s.lossLost[id]++
	}
	if s.lossTotal[id] >= 2*lossSamples {
		s.lossTotal[id] /= 2
		s.lossLost[id] /= 2
	}
}

// lossEstimate is leg id's datagram loss over about the last lossSamples
// to twice that packets; ok once lossMinSamples were resolved.
func (s *datagramLegState) lossEstimate(id int) (float64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.lossTotal[id] < lossMinSamples {
		return 0, false
	}
	return s.lossLost[id] / s.lossTotal[id], true
}

// burstRate is the rate leg id delivers the peer's bursts at, in bytes/s,
// zero when not measured.
func (s *datagramLegState) burstRate(id int, now time.Time) float64 {
	return s.burst[id].estimate(now)
}

// storeReport keeps the peer's latest report of each leg it reported.
func (s *datagramLegState) storeReport(reports [maxLegs]legReport, present byte, now time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id := range reports {
		if present&(1<<id) != 0 && reports[id].rate > 0 {
			s.peerRate[id], s.peerRateAt[id] = reports[id].rate, now
		}
	}
}

// peerBurstRate is the burst rate the peer reported for leg id while fresh,
// zero otherwise.
func (s *datagramLegState) peerBurstRate(id int, now time.Time) float64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.peerRateAt[id].IsZero() || now.Sub(s.peerRateAt[id]) >= rateFresh {
		return 0
	}
	return s.peerRate[id]
}

// Leg reports follow the acknowledgements in a feedback datagram: a count,
// then per leg its id and its burst rate in units of rateUnit.
const (
	legReportSize = 3
	rateUnit      = 125_000 / 8 // bytes/s: 1/8 Mbit/s
)

func appendLegReports(data []byte, reports [maxLegs]legReport, present byte) []byte {
	count := 0
	for id := range reports {
		if present&(1<<id) != 0 {
			count++
		}
	}
	if count == 0 {
		return data
	}
	data = append(data, byte(count))
	for id, report := range reports {
		if present&(1<<id) != 0 {
			data = append(data, byte(id))
			data = binary.BigEndian.AppendUint16(data, uint16(min(math.Ceil(report.rate/rateUnit), math.MaxUint16)))
		}
	}
	return data
}

// readLegReports decodes what appendLegReports appended; present is zero
// when data is malformed.
func readLegReports(data []byte) (reports [maxLegs]legReport, present byte) {
	if len(data) < 1 || len(data) != 1+int(data[0])*legReportSize {
		return reports, 0
	}
	for i := 0; i < int(data[0]); i++ {
		entry := data[1+i*legReportSize : 1+(i+1)*legReportSize]
		id := entry[0]
		if id >= maxLegs {
			return reports, 0
		}
		reports[id].rate = float64(binary.BigEndian.Uint16(entry[1:3])) * rateUnit
		present |= 1 << id
	}
	return reports, present
}
