package multipath

import (
	"time"
)

// statusFlowSend is where the bytes of a connection's direction this end
// sends are: written by the application but not sent (unsent), sent but not
// acknowledged (in flight), and on each leg. Pointers are relative to the
// connection's send edge (tx.Next).
type statusFlowSend struct {
	BufferedBytes     uint64 `json:"buffered_bytes"`      // written, not yet acknowledged
	UnsentBytes       uint64 `json:"unsent_bytes"`        // written, not yet sent
	InflightBytes     uint64 `json:"inflight_bytes"`      // sent, not yet acknowledged
	WindowBytes       uint64 `json:"window_bytes"`        // the peer's receive window above the acknowledged edge
	UnsentLimitBytes  uint64 `json:"unsent_limit_bytes"`  // what the application may queue unsent
	HistoryLimitBytes uint64 `json:"history_limit_bytes"` // what this direction may hold unacknowledged
	// HeadWaitMS is how long the oldest unacknowledged byte has been out.
	HeadWaitMS float64                    `json:"head_wait_ms"`
	Legs       [maxLegs]statusFlowSendLeg `json:"legs"`
	Datagram   *statusFlowDatagram        `json:"datagram,omitempty"`
	Repairs    statusFlowRepairs          `json:"repairs"`
}

// statusFlowSendLeg is a leg's share of a connection's sending.
type statusFlowSendLeg struct {
	Present bool `json:"present"`
	// LagBytes is how far the highest byte handed to this leg (by stream,
	// copy or datagram) is behind the connection's send edge.
	LagBytes      uint64  `json:"lag_bytes"`
	QueuedBytes   int64   `json:"queued_bytes"`   // handed to the leg's writer, not yet written
	InflightBytes uint64  `json:"inflight_bytes"` // written on the stream, no path receipt yet
	PipelineBytes uint64  `json:"pipeline_bytes"` // what the leg may hold in flight
	DeliveryMS    float64 `json:"delivery_ms"`    // estimated time until it delivered what it holds
	RTTMS         float64 `json:"rtt_ms"`         // smoothed round trip on the stream
	Datagram      bool    `json:"datagram"`       // takes this connection's new data as datagrams now
	Backup        bool    `json:"backup"`         // a backup in this direction
}

// statusFlowDatagram describes pieces sent as datagrams only and not yet
// acknowledged (small_flow_datagrams).
type statusFlowDatagram struct {
	Pieces   int     `json:"pieces"`
	Bytes    uint64  `json:"bytes"`
	OldestMS float64 `json:"oldest_ms"` // since the oldest piece was first sent
	SRTTMS   float64 `json:"srtt_ms"`
	RTOMS    float64 `json:"rto_ms"`
}

// statusFlowRepairs counts this connection's resends.
type statusFlowRepairs struct {
	Fallback        uint64 `json:"fallback_bytes"`        // stream repairs: lost legs, stalls, receiver drops
	DatagramRepairs uint64 `json:"datagram_repairs"`      // pieces resent as datagrams
	DatagramStream  uint64 `json:"datagram_stream_bytes"` // pieces resent on a stream
	CopyBytes       uint64 `json:"copy_bytes"`            // copies of small-flow data on other legs
}

// statusFlowReceive is where the bytes of the direction this end receives
// are: missing at the head (gap), stored out of order, and in order but not
// yet read by the application.
type statusFlowReceive struct {
	ReadableBytes   uint64 `json:"readable_bytes"`
	OutOfOrderBytes uint64 `json:"out_of_order_bytes"`
	GapBytes        uint64 `json:"gap_bytes"`    // from the first missing byte to the highest that arrived
	WindowBytes     uint64 `json:"window_bytes"` // advertised window above what the application read
	// HoleMS is how long the first missing byte has held back later ones.
	HoleMS float64                       `json:"hole_ms"`
	Legs   [maxLegs]statusFlowReceiveLeg `json:"legs"`
}

// statusFlowReceiveLeg is what arrived on a leg, by stream or datagram.
type statusFlowReceiveLeg struct {
	Present bool `json:"present"`
	// LagBytes is how far the highest byte that arrived on this leg is
	// behind the highest that arrived on any.
	LagBytes uint64  `json:"lag_bytes"`
	IdleMS   float64 `json:"idle_ms"` // since data last arrived on it; -1 before any
}

func (c *mpCore) flowPipeline(now time.Time, idleShare int64) (statusFlowSend, statusFlowReceive) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.flowPipelineWithShareLocked(now, idleShare)
}

// flowPipelineLocked describes the connection's buffers and legs. Caller
// holds stateMu.
func (c *mpCore) flowPipelineLocked(now time.Time) (statusFlowSend, statusFlowReceive) {
	return c.flowPipelineWithShareLocked(now, -1)
}

func (c *mpCore) flowPipelineWithShareLocked(now time.Time, idleShare int64) (statusFlowSend, statusFlowReceive) {
	var send statusFlowSend
	tx := c.tx
	send.BufferedBytes = tx.WriteNext - min(tx.Una, tx.WriteNext)
	send.UnsentBytes = tx.WriteNext - min(tx.Next, tx.WriteNext)
	send.InflightBytes = tx.Next - min(tx.Una, tx.Next)
	send.WindowBytes = tx.WindowEnd - min(tx.Una, tx.WindowEnd)
	send.UnsentLimitBytes = c.unsentLimitLocked()
	send.HistoryLimitBytes = c.historyLimitSnapshotLocked(now, idleShare)
	// The oldest byte out is at the head of the stream mappings or of the
	// datagram pieces, whichever was sent first.
	var oldest, oldestPiece time.Time
	if c.mappingHead < len(c.mappings) && c.mappings[c.mappingHead].end > tx.Una {
		oldest = c.mappings[c.mappingHead].sentAt
	}
	var datagram statusFlowDatagram
	for i := c.datagramHead; i < len(c.datagramPieces); i++ {
		p := &c.datagramPieces[i]
		if p.acked || p.end() <= tx.Una {
			continue
		}
		if datagram.Pieces == 0 {
			oldestPiece = p.firstAt
		}
		datagram.Pieces++
		datagram.Bytes += uint64(p.length)
	}
	if !oldestPiece.IsZero() && (oldest.IsZero() || oldestPiece.Before(oldest)) {
		oldest = oldestPiece
	}
	if send.InflightBytes > 0 && !oldest.IsZero() {
		send.HeadWaitMS = durationMilliseconds(now.Sub(oldest))
	}
	var used byte // legs that carried this session's datagrams
	for leg, pn := range c.dgNextPN {
		if pn > 0 {
			used |= 1 << leg
		}
	}
	if fastest := c.fastestLegLocked(used); datagram.Pieces > 0 || fastest >= 0 {
		if fastest >= 0 {
			datagram.SRTTMS = durationMilliseconds(c.legRTTLocked(fastest).srtt)
			datagram.RTOMS = durationMilliseconds(c.probeTimeoutLocked(fastest))
		}
		if !oldestPiece.IsZero() {
			datagram.OldestMS = durationMilliseconds(now.Sub(oldestPiece))
		}
		send.Datagram = &datagram
	}
	send.Repairs = statusFlowRepairs{Fallback: c.fallbackB.Load(), DatagramRepairs: c.datagramRepairE.Load(), DatagramStream: c.datagramStreamB.Load(), CopyBytes: c.mirrorB.Load()}
	provisionalRate, provisionalDelay := c.provisionalLocked()
	datagramLegs := byte(0)
	if c.cfg.DatagramData && !c.active.Load() {
		datagramLegs = c.lastDatagramLegs
	}
	for _, leg := range c.availableLegs() {
		out := &send.Legs[leg.id]
		out.Present = true
		// The leg's stream skips what it took as datagrams.
		start, _ := c.mirrorRangeLocked(leg.id, max(leg.mirrorNext, tx.Una), tx.Next)
		out.LagBytes = tx.Next - min(start, tx.Next)
		out.QueuedBytes = leg.queuedBytes.Load()
		out.InflightBytes = leg.path.Outstanding()
		out.PipelineBytes = leg.path.Pipeline(c.initialPipeline(), uint64(c.cfg.SendBufferBytes))
		if out.InflightBytes > 0 {
			out.DeliveryMS = leg.path.CompletionTime(0, provisionalRate, provisionalDelay, now) * 1000
		}
		out.RTTMS = durationMilliseconds(leg.path.SRTT)
		out.Datagram = datagramLegs&(1<<leg.id) != 0
		out.Backup = c.txMode(leg.id) == legModeBackup
	}

	var receive statusFlowReceive
	rx := c.rx
	bytes, outOfOrder, _ := rx.Buffered()
	receive.ReadableBytes = bytes - outOfOrder
	receive.OutOfOrderBytes = outOfOrder
	receive.GapBytes = rx.MaxSeen - min(rx.Next, rx.MaxSeen)
	receive.WindowBytes = rx.Limit - min(rx.ReadNext, rx.Limit)
	if receive.GapBytes > 0 && !c.rxHoleAt.IsZero() {
		receive.HoleMS = durationMilliseconds(now.Sub(c.rxHoleAt))
	}
	for id := range receive.Legs {
		out := &receive.Legs[id]
		out.Present = c.getLeg(uint8(id)) != nil || c.legRxAt[id] != 0
		out.IdleMS = -1
		if c.legRxAt[id] != 0 {
			out.LagBytes = rx.MaxSeen - min(c.legRxEnd[id], rx.MaxSeen)
			out.IdleMS = durationMilliseconds(now.Sub(c.startedAt) - time.Duration(c.legRxAt[id])*time.Microsecond)
		}
	}
	return send, receive
}

// noteArrivalLocked records data arriving on leg id up to end, for the
// per-leg receive lag. Caller holds stateMu.
func (c *mpCore) noteArrivalLocked(id uint8, end uint64, now time.Time) {
	if id >= maxLegs {
		return
	}
	c.legRxEnd[id] = max(c.legRxEnd[id], end)
	c.legRxAt[id] = max(1, now.Sub(c.startedAt).Microseconds())
}

// noteHoleLocked tracks since when the first missing byte has held later
// arrivals back. Caller holds stateMu.
func (c *mpCore) noteHoleLocked(now time.Time) {
	if c.rx.MaxSeen <= c.rx.Next {
		c.rxHoleAt = time.Time{}
		return
	}
	if c.rxHoleAt.IsZero() || c.rxHoleNext != c.rx.Next {
		c.rxHoleNext, c.rxHoleAt = c.rx.Next, now
	}
}
