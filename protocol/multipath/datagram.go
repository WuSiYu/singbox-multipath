package multipath

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// Experimental small_flow_datagrams: small flows over the legs' UDP.
//
// Every leg carries a session's data on one ordered, reliable stream inside
// its child. On a lossy leg a single lost packet holds back everything behind
// it on that stream until the child retransmits it, on that same leg and
// after the child's own loss timers. Datagrams over the legs' UDP avoid that.
//
// A small flow's new data go as datagrams only, one copy on every leg of
// its tier whose UDP works, and the session repairs what is lost: a piece
// not acknowledged (cumulative ACK, or a SACK in the datagram copies of the
// feedback, or its packet's acknowledgement) once all its copies are lost
// goes again as datagrams, for as long as a leg's UDP works; loss detection
// follows QUIC's (datagram_ack.go). Repairs take a stream only for a piece
// that datagramTries transmissions did not deliver, or one queued on no
// leg; such a repair goes again on a stream once its leg's timeout passed,
// or at once if that leg failed. With
// small_flow_fec (DatagramFEC) the pieces are an FEC batch instead: they go
// on the fastest leg only, with Reed-Solomon parity on every leg sized to
// its loss (datagram_fec.go), so that most losses need no repair.
//
// Legs without native UDP, or whose UDP does not answer now, still carry
// stream copies of everything, as for any small flow. Data written before a
// leg completed its handshake go with the hellos on the streams: the peer
// drops datagrams of a session it does not know yet. Data beyond the
// datagram budget go on the streams too, as do bulk flows.
//
// Feedback goes as datagrams too. Its copies on the ordered streams, a
// frequent source of stream stalls of their own, are then sent only every
// datagramStreamFeedback while the peer's data arrive by datagram.

type pendingDatagram struct {
	kind   byte
	seq    uint64
	data   []byte
	buffer *stream.Buffer // released after sending; nil for feedback
	legs   byte           // every piece once on each of these legs
	batch  bool           // an FEC batch with parity
	parity [maxLegs]uint8 // FEC: parity shards per leg
	// The packet numbers of the first piece on each leg (and of the first
	// parity shard), the others following one by one.
	firstPN, parityPN [maxLegs]uint32
}

// datagramPiece is a piece of a small flow's data that went as datagrams
// only. The session repairs it until it is acknowledged.
type datagramPiece struct {
	seq     uint64
	length  int
	firstAt time.Time // first transmission
	sentAt  time.Time // latest transmission; once acked, when
	tries   int       // datagram transmissions
	stream  bool      // the latest repair went on a stream
	// streamLeg, streamGen: the leg that took the latest stream repair,
	// and its incarnation.
	streamLeg uint8
	streamGen uint64
	failed    bool // the latest datagram transmission left nothing in flight: no leg queued it
	acked     bool // delivered, or so the peer said (see repairDatagramsLocked)
	// overtaken: a fresh copy would arrive before any packet still in
	// flight (see resolveLocked).
	overtaken bool
	// lostOn: the legs that lost a copy of it (resolveLocked).
	lostOn byte
	// inFlight counts, per leg, the packets in flight that may still
	// deliver it: its copies, and its batch's parity.
	inFlight [maxLegs]uint16
}

func (p *datagramPiece) end() uint64 { return p.seq + uint64(p.length) }

// waiting reports whether a packet in flight may still deliver the piece
// before a repair would.
func (p *datagramPiece) waiting() bool {
	return !p.overtaken && p.inFlight != [maxLegs]uint16{}
}

// datagramStreamFeedback is how often feedback still goes on a leg's stream
// while datagrams carry it: the stream copy keeps the session going when
// the datagrams are lost, and path receipts within a stall timeout.
const datagramStreamFeedback = 100 * time.Millisecond

// datagramActiveWindow: feedback is kept off the streams, and carries
// SACKs, only while data arrived by datagram this recently.
const datagramActiveWindow = time.Second

// datagramPayload is the data carried by one session datagram. With the
// recovery header and the leg counter it is 1128 bytes, which a leg that
// relays UDP over QUIC datagrams (hysteria2: 1197 bytes less its 9-byte
// header and the destination, up to 60 characters of it) carries whole
// from a connection's first packet, before path MTU discovery: a datagram
// split in two would be lost twice as often. A 1 KB response is one
// datagram.
const datagramPayload = 1060

const (
	// A piece that datagramTries transmissions did not deliver takes a
	// stream: the datagrams' path went silent while the UDP health checks
	// still pass, or drops their size. Loss alone practically never gets
	// that far: with 35% on one leg, all ten fail for 3 pieces in 100 000.
	datagramTries = 10
	// datagramAckDelay is the receiver's feedback spacing (see pumpLoop).
	datagramAckDelay   = 5 * time.Millisecond
	datagramMaxRTO     = time.Second
	datagramDefaultRTT = 200 * time.Millisecond
	// maxFlowSACKs bounds the received ranges a datagram copy of feedback
	// lists, within sackSpan bytes above the cumulative ACK. Pieces beyond
	// them are acknowledged later or repaired once more.
	maxFlowSACKs = 32
	sackSpan     = 256 << 10
)

// datagramLegs reports the legs a datagram goes on now, or zero when this
// session does not use datagrams for kind.
func (c *mpCore) datagramLegs(feedback bool) byte {
	if c.cfg.SendDatagram == nil || c.cfg.DatagramLegs == nil || feedback && !c.cfg.DatagramFeedback || !feedback && !c.cfg.DatagramData {
		return 0
	}
	return c.cfg.DatagramLegs() & c.cfg.DatagramLegMask
}

// datagramPaths is the legs' loss and round trip as this side's sending
// direction sees them. Called without stateMu.
func (c *mpCore) datagramPaths() [maxLegs]datagramPath {
	if c.cfg.DatagramPaths == nil {
		return [maxLegs]datagramPath{}
	}
	return c.cfg.DatagramPaths()
}

// A session sends new data as datagrams at most at datagramRate bytes/s (at
// most the small flow rate) with bursts of datagramBurst: interactive
// messages and a page go whole, rather than ending on the streams the
// datagrams are meant to spare them. What exceeds it goes on the streams.
// What many sessions send at once is paced per leg on the server
// (legPacer) and queued per leg on the client.
// A flow that sends at least a quarter of the small flow rate over a whole
// second (see bottleneckShare) uses the streams: datagrams share the leg's
// congestion control and a short send queue with the streams, and a
// sustained flow overruns it.
const (
	datagramRate  = 1_000_000 // 8 Mbit/s
	datagramBurst = 128 << 10
)

// datagramBudget is a token bucket of datagramBurst bytes; the session's
// stateMu guards it.
type datagramBudget struct {
	at     time.Time
	tokens float64
}

// take charges up to n bytes, whole datagrams, refilled at rate bytes/s,
// and returns how many it charged.
func (b *datagramBudget) take(n int, rate float64, now time.Time) int {
	if b.at.IsZero() {
		b.tokens = datagramBurst
	} else {
		b.tokens = min(datagramBurst, b.tokens+rate*now.Sub(b.at).Seconds())
	}
	b.at = now
	if float64(n) > b.tokens {
		n = int(b.tokens) / datagramPayload * datagramPayload
	}
	b.tokens -= float64(n)
	return n
}

// smallDatagramLegsLocked returns the legs a small flow's datagrams go on
// now, or zero: a bulk or fast flow, a receiver asking for a pause, or a
// client session that no leg has confirmed yet. Caller holds stateMu.
func (c *mpCore) smallDatagramLegsLocked(legs byte) byte {
	if legs == 0 || c.cfg.SmallRate == 0 || c.active.Load() || c.sendRate.Load()*bottleneckShare >= c.cfg.SmallRate {
		return 0
	}
	if c.peerPressure && c.tx.Next-c.tx.Una >= 2*uint64(c.cfg.FrameSize) {
		return 0
	}
	if !c.cfg.Server {
		confirmed := false
		for _, leg := range c.availableLegs() {
			confirmed = confirmed || leg.ready.Load()
		}
		if !confirmed {
			return 0
		}
	}
	return c.datagramTierLocked(legs)
}

// sendDatagramDataLocked sends the flow's new data as datagrams only on
// legs, as far as the budget allows, and reports whether it sent any; those
// legs take no stream copies of them. Caller holds stateMu.
func (c *mpCore) sendDatagramDataLocked(legs byte, now time.Time) bool {
	legs = c.smallDatagramLegsLocked(legs)
	c.lastDatagramLegs = legs
	if legs == 0 {
		return false
	}
	fec := c.cfg.DatagramFEC
	rate := float64(min(uint64(datagramRate), max(c.cfg.SmallRate, 1)))
	sent := false
	for {
		segment, ok := c.tx.NextRange(c.cfg.FrameSize)
		if !ok {
			break
		}
		if fec {
			segment.Length = min(segment.Length, fecMaxBatch)
		}
		// The budget is charged per datagram: a segment larger than what
		// is left sends its first pieces, and the rest goes on a stream.
		length := c.datagramBudget.take(segment.Length, rate, now)
		if length == 0 {
			break
		}
		segment.Length = length
		if c.tx.Sent(segment) != nil {
			break
		}
		// With FEC the pieces are a batch's data shards.
		piece := datagramPayload
		if fec {
			piece, _ = batchGeometry(length)
		}
		first := len(c.datagramPieces)
		for offset := 0; offset < length; offset += piece {
			c.datagramPieces = append(c.datagramPieces, datagramPiece{
				seq: segment.Seq + uint64(offset), length: min(piece, length-offset),
				firstAt: now, sentAt: now, tries: 1,
			})
		}
		pieces := c.datagramPieces[first:]
		d := pendingDatagram{kind: recoveryUDPSegment, seq: segment.Seq, data: segment.Data(), buffer: segment.Buffer, legs: legs}
		if fec {
			d.batch = true
			d.legs, d.parity = c.fecPlanLocked(legs, len(pieces))
		}
		// Numbered in the order sendDatagrams sends them: the data pieces,
		// then the parity shards.
		for id := 0; id < maxLegs; id++ {
			if d.legs&(1<<id) == 0 {
				continue
			}
			for i := range pieces {
				pn := c.sendPacketLocked(id, pieces[i].seq, 0, now)
				if i == 0 {
					d.firstPN[id] = pn
				}
				pieces[i].inFlight[id]++
			}
		}
		for id := 0; id < maxLegs; id++ {
			for j := 0; j < int(d.parity[id]); j++ {
				pn := c.sendPacketLocked(id, segment.Seq, length, now)
				if j == 0 {
					d.parityPN[id] = pn
				}
				for i := range pieces {
					pieces[i].inFlight[id]++
				}
			}
		}
		segment.Buffer.Retain()
		c.datagramOut = append(c.datagramOut, d)
		// These legs take no stream copies of the data, including those
		// that join the session later; they still copy what went before
		// on the streams only.
		for id := range c.datagramSkip {
			if legs&(1<<id) != 0 {
				c.skipDatagramLocked(id, stream.Range{Start: segment.Seq, End: segment.End()})
			}
		}
		c.datagramOnlyB.Add(uint64(length))
		sent = true
	}
	if sent {
		wakeFlow(c.txWake)
	}
	return sent
}

// maxDatagramSkips bounds the ranges a leg's stream skips: should a flow
// alternate between datagrams and streams so often, the oldest range is
// forgotten and its data are copied on the stream too.
const maxDatagramSkips = 64

// skipDatagramLocked notes that leg took r as datagrams. Caller holds
// stateMu.
func (c *mpCore) skipDatagramLocked(leg int, r stream.Range) {
	skips := c.datagramSkip[leg]
	n := 0
	for n < len(skips) && skips[n].End <= c.tx.Una {
		n++
	}
	if last := len(skips) - 1; last >= n && skips[last].End >= r.Start {
		skips[last].End = max(skips[last].End, r.End)
	} else {
		if len(skips)-n == maxDatagramSkips {
			n++
		}
		skips = append(skips, r)
	}
	if n > 0 {
		skips = skips[:copy(skips, skips[n:])]
	}
	c.datagramSkip[leg] = skips
}

// mirrorRangeLocked narrows [start, end) to its first part that leg did
// not take as datagrams. Caller holds stateMu.
func (c *mpCore) mirrorRangeLocked(leg uint8, start, end uint64) (uint64, uint64) {
	for _, r := range c.datagramSkip[leg] {
		if r.End <= start {
			continue
		}
		if r.Start > start {
			return start, min(end, r.Start)
		}
		start = r.End
	}
	return start, end
}

// repairDatagramsLocked repairs the pieces none of whose packets is in
// flight any more (see datagram_ack.go): as datagrams on legs while they
// have tries left, otherwise on the best idle stream. It reports whether a
// stream took a repair. Caller holds stateMu.
func (c *mpCore) repairDatagramsLocked(legs byte, now time.Time) (bool, error) {
	c.runDatagramTimersLocked(now)
	legs = c.datagramTierLocked(legs)
	streamTimeout := c.repairTimeoutLocked()
	streamBusy := false
	for i := c.datagramHead; i < len(c.datagramPieces); i++ {
		p := &c.datagramPieces[i]
		if p.end() <= c.tx.Una {
			continue
		}
		if p.acked {
			// The peer acknowledged the piece, yet the connection head
			// stays in it: the receive memory dropped it after all (it
			// refused or pruned the page). No mapping covers datagram data,
			// so it takes a stream, as an evicted head mapping does.
			if p.seq > c.tx.Una || now.Before(p.sentAt.Add(streamTimeout)) {
				continue
			}
			p.acked, p.failed = false, true
		}
		if p.stream && now.Before(c.streamRepairDueLocked(p, now)) || !p.stream && !p.failed && p.waiting() {
			continue
		}
		start := max(p.seq, c.tx.Una)
		segment, ok := c.tx.Range(start, int(p.end()-start))
		if !ok {
			p.acked = true
			continue
		}
		if legs != 0 && !p.failed && !p.stream && p.tries < datagramTries {
			p.tries++
			p.sentAt, p.overtaken = now, false
			d := pendingDatagram{kind: recoveryUDPSegment, seq: segment.Seq, data: segment.Data(), buffer: segment.Buffer, legs: legs}
			for id := 0; id < maxLegs; id++ {
				if legs&(1<<id) != 0 {
					d.firstPN[id] = c.sendPacketLocked(id, p.seq, 0, now)
					p.inFlight[id]++
				}
			}
			segment.Buffer.Retain()
			c.datagramOut = append(c.datagramOut, d)
			c.datagramRepairE.Add(1)
			c.datagramRepairB.Add(uint64(segment.Length))
			continue
		}
		if streamBusy {
			continue
		}
		leg := c.bestIdleLegLocked(nil, uint64(segment.Length), false)
		if leg == nil {
			streamBusy = true
			continue
		}
		if err := c.submitLocked(leg, segment, true, now); err != nil {
			return false, err
		}
		p.stream, p.failed, p.sentAt = true, false, now
		p.streamLeg, p.streamGen = leg.id, leg.path.Generation
		c.datagramStreamB.Add(uint64(segment.Length))
		return true, nil
	}
	return false, nil
}

// streamRepairDueLocked is when piece p's latest stream repair is given
// up on: its leg's timeout after it left, or now if that leg failed, as the
// copy went with it (as for a mapping's repair, repairMappingsLocked).
// Caller holds stateMu.
func (c *mpCore) streamRepairDueLocked(p *datagramPiece, now time.Time) time.Time {
	// One lookup: legs leave under legsMu alone, so a second could find
	// none.
	leg := c.getLeg(p.streamLeg)
	if leg == nil || leg.path.Generation != p.streamGen {
		return now
	}
	return p.sentAt.Add(leg.path.RTO(c.cfg.PathStallTimeoutMin))
}

// nextDatagramDeadlineLocked is when the loss delay, the probe timeout or a
// stream repair's timeout next expires, zero when none is armed; a loss
// delay or probe timeout already due wakes the pump at once. A stream
// repair already due waits for a stream leg to become idle, which wakes
// the pump. Caller holds stateMu.
func (c *mpCore) nextDatagramDeadlineLocked(now time.Time) time.Time {
	next := c.datagramTimerLocked()
	streamTimeout := c.repairTimeoutLocked()
	for i := c.datagramHead; i < len(c.datagramPieces); i++ {
		p := &c.datagramPieces[i]
		head := p.acked && p.seq <= c.tx.Una
		if !p.stream && !head || p.acked && !head || p.end() <= c.tx.Una {
			continue
		}
		due := p.sentAt.Add(streamTimeout)
		if !head {
			due = c.streamRepairDueLocked(p, now)
		}
		if due.After(now) && (next.IsZero() || due.Before(next)) {
			next = due
		}
	}
	return next
}

// ackDatagramsLocked applies an acknowledgement: the pieces the cumulative
// ACK or sacks cover are delivered, and so are those whose packets the
// per-leg acks name (onAckLocked); pieces leave from the front once the
// cumulative ACK passed them.
// Caller holds stateMu.
func (c *mpCore) ackDatagramsLocked(sacks []stream.Range, acks *[maxLegs]pnAck, ackLegs byte, now time.Time) {
	for i := c.datagramHead; i < len(c.datagramPieces); i++ {
		p := &c.datagramPieces[i]
		if p.acked {
			continue
		}
		covered := p.end() <= c.tx.Una
		for _, r := range sacks {
			if covered {
				break
			}
			covered = r.Start <= max(p.seq, c.tx.Una) && p.end() <= r.End
		}
		if covered {
			c.pieceAckedLocked(p, now)
		}
	}
	for leg := 0; acks != nil && leg < maxLegs; leg++ {
		if ackLegs&(1<<leg) != 0 {
			c.onAckLocked(leg, &acks[leg], now)
		}
	}
	for c.datagramHead < len(c.datagramPieces) {
		if c.datagramPieces[c.datagramHead].end() > c.tx.Una {
			break
		}
		c.datagramPieces[c.datagramHead] = datagramPiece{}
		c.datagramHead++
	}
	if c.datagramHead == len(c.datagramPieces) {
		c.datagramPieces = c.datagramPieces[:0]
		if cap(c.datagramPieces) > 1024 {
			c.datagramPieces = nil
		}
		c.datagramHead = 0
	} else if c.datagramHead >= 256 && c.datagramHead*2 >= len(c.datagramPieces) {
		n := copy(c.datagramPieces, c.datagramPieces[c.datagramHead:])
		clear(c.datagramPieces[n:])
		c.datagramPieces = c.datagramPieces[:n]
		c.datagramHead = 0
	}
}

// pieceAckedLocked marks p delivered, and records how long a repaired piece
// took and whether the repair was needed at all (delivered sooner than a
// repair could be). Caller holds stateMu.
func (c *mpCore) pieceAckedLocked(p *datagramPiece, now time.Time) {
	if p.acked {
		return
	}
	p.acked = true
	sentAt := p.sentAt
	p.sentAt = now
	if p.tries == 1 && !p.stream {
		return
	}
	wait := now.Sub(p.firstAt)
	c.datagramRepaired.Add(1)
	c.datagramRepairWait.Add(uint64(wait))
	updateAtomicPeak(&c.datagramRepairMax, int64(wait))
	if now.Sub(sentAt) < c.quickAckLocked() {
		c.datagramSpurious.Add(1)
	}
}

// quickAckLocked is the shortest time in which a repair can be
// acknowledged: half the fastest known round trip. An acknowledgement
// sooner than that after a repair was for an earlier copy. Caller holds
// stateMu.
func (c *mpCore) quickAckLocked() time.Duration {
	var fastest time.Duration
	for leg := 0; leg < maxLegs; leg++ {
		if rtt := c.legRTTLocked(leg).srtt; fastest == 0 || rtt < fastest {
			fastest = rtt
		}
	}
	return fastest / 2
}

// queueDatagramFeedbackLocked schedules a datagram copy of a feedback frame,
// with sacks, the per-leg acknowledgements of the packets that arrived
// (when active) and this side's leg reports, on legs. Caller holds stateMu.
func (c *mpCore) queueDatagramFeedbackLocked(frame wireFrame, sacks []stream.Range, active bool, reports [maxLegs]legReport, present byte, legs byte) {
	if legs == 0 {
		return
	}
	var ackLegs byte
	if active {
		ackLegs = c.rxAckLegs
	}
	c.datagramOut = append(c.datagramOut, pendingDatagram{kind: recoveryUDPAck, data: encodeFlowSACKs(frame, sacks, &c.rxAcks, ackLegs, reports, present), legs: legs})
}

// encodeFlowSACKs is encodeFlow followed by the received ranges above the
// cumulative ACK (a count, then each range as its start offset from Next
// and its length, u32), the per-leg packet acknowledgements (appendAcks)
// and the leg reports (appendLegReports). Only datagram copies carry them.
func encodeFlowSACKs(frame wireFrame, sacks []stream.Range, acks *[maxLegs]pnAck, ackLegs byte, reports [maxLegs]legReport, present byte) []byte {
	data := encodeFlow(frame)
	next := frame.flow.Next
	var list []stream.Range
	for _, r := range sacks {
		if len(list) == maxFlowSACKs {
			break
		}
		if r.Start >= next && r.End > r.Start && r.End-next <= math.MaxUint32 {
			list = append(list, r)
		}
	}
	if len(list) == 0 && ackLegs == 0 && present == 0 {
		return data
	}
	data = append(data, byte(len(list)))
	for _, r := range list {
		data = binary.BigEndian.AppendUint32(data, uint32(r.Start-next))
		data = binary.BigEndian.AppendUint32(data, uint32(r.End-r.Start))
	}
	data = appendAcks(data, acks, ackLegs)
	return appendLegReports(data, reports, present)
}

// flowExtras is what follows a feedback frame in its datagram copy.
type flowExtras struct {
	sacks   []stream.Range
	acks    [maxLegs]pnAck
	ackLegs byte
	reports [maxLegs]legReport
	present byte
}

// readSACKs decodes what encodeFlowSACKs appended; ok is false when it is
// malformed.
func readSACKs(data []byte, next uint64) (x flowExtras, ok bool) {
	if len(data) < 1 || int(data[0]) > maxFlowSACKs || len(data) < 1+int(data[0])*flowNACKSize {
		return x, false
	}
	x.sacks = make([]stream.Range, data[0])
	for i := range x.sacks {
		at := 1 + i*flowNACKSize
		offset := uint64(binary.BigEndian.Uint32(data[at : at+4]))
		length := uint64(binary.BigEndian.Uint32(data[at+4 : at+8]))
		if length == 0 || next > math.MaxUint64-offset-length {
			return flowExtras{}, false
		}
		x.sacks[i] = stream.Range{Start: next + offset, End: next + offset + length}
	}
	rest := data[1+len(x.sacks)*flowNACKSize:]
	if x.acks, x.ackLegs, rest, ok = readAcks(rest); !ok {
		return flowExtras{}, false
	}
	if len(rest) > 0 {
		if x.reports, x.present = readLegReports(rest); x.present == 0 {
			return flowExtras{}, false
		}
	}
	return x, true
}

// takeDatagramsLocked hands the pending datagrams to the caller, which
// sends them after releasing stateMu.
func (c *mpCore) takeDatagramsLocked() []pendingDatagram {
	out := c.datagramOut
	c.datagramOut = nil
	return out
}

// sendDatagrams sends what takeDatagramsLocked handed over, without
// stateMu; buffer references change only under stateMu. A packet queued on
// no leg is resolved as lost at once, and its piece takes a stream.
func (c *mpCore) sendDatagrams(out []pendingDatagram) {
	if len(out) == 0 {
		return
	}
	retained := false
	var failed []datagramDrop
	for _, d := range out {
		switch {
		case d.kind == recoveryUDPAck:
			for leg := byte(0); leg < maxLegs; leg++ {
				if d.legs&(1<<leg) != 0 && c.cfg.SendDatagram(d.kind, leg, 0, 0, 0, 0, d.data) {
					c.datagramAckTX.Add(uint64(len(d.data)))
				}
			}
		case d.batch:
			retained = true
			failed = append(failed, c.sendBatch(d)...)
		default:
			retained = true
			for leg := byte(0); leg < maxLegs; leg++ {
				if d.legs&(1<<leg) == 0 {
					continue
				}
				for i, offset := 0, 0; offset < len(d.data); i, offset = i+1, offset+datagramPayload {
					piece := d.data[offset:min(len(d.data), offset+datagramPayload)]
					pn := d.firstPN[leg] + uint32(i)
					if c.cfg.SendDatagram(d.kind, leg, pn, d.seq+uint64(offset), 0, 0, piece) {
						c.datagramTX.Add(uint64(len(piece)))
					} else {
						failed = append(failed, datagramDrop{leg, pn})
					}
				}
			}
		}
	}
	if !retained {
		return
	}
	c.stateMu.Lock()
	for _, d := range out {
		if d.buffer != nil {
			d.buffer.Release()
		}
	}
	c.dropPacketsLocked(failed, time.Now())
	c.stateMu.Unlock()
	if len(failed) > 0 {
		wakeFlow(c.pumpWake)
	}
}

// datagramDrop is a packet queued on no leg.
type datagramDrop struct {
	leg byte
	pn  uint32
}

// receiveDatagram inserts a datagram of session data; batch is its FEC
// batch's length and index its index there, zero otherwise. What does not
// fit the receive window, or arrived already, is dropped. What the receive
// memory cannot admit is reported as dropped, like stream data, so the
// sender repairs it on a stream.
func (c *mpCore) receiveDatagram(leg byte, pn uint32, seq uint64, index, batch int, data []byte) {
	// Only a session that negotiated datagrams for the direction it
	// receives accepts them.
	if !c.cfg.DatagramFeedback || len(data) == 0 || uint64(len(data)) > math.MaxUint64-seq {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.isDone() {
		return
	}
	end := seq + uint64(len(data))
	if end > c.rx.WindowEnd || c.rx.HasFIN && end > c.rx.FIN {
		return
	}
	c.datagramRX.Add(uint64(len(data)))
	if leg < maxLegs {
		c.legCounters[leg].datagramRX.Add(uint64(len(data)))
	}
	now := time.Now()
	first := c.datagramRXAt.IsZero()
	c.datagramRXAt = now
	dropped := c.rx.Dropped
	accepted, err := c.rx.Insert(seq, data)
	if err != nil {
		return
	}
	// A packet whose data the receive memory refused is not acknowledged:
	// the sender repairs it as lost.
	if c.rx.Dropped == dropped {
		c.recordPacketLocked(leg, pn)
	}
	c.noteArrivalLocked(leg, end, now)
	if batch > 0 {
		size, _ := batchGeometry(batch)
		if base := seq - uint64(index*size); base <= seq {
			c.fecReceiveLocked(base, batch, index, false, data, now)
		}
	}
	c.noteHoleLocked(now)
	if accepted > 0 {
		c.datagramUsed.Add(uint64(accepted))
		if leg < maxLegs {
			c.legCounters[leg].datagramUsed.Add(uint64(accepted))
		}
	}
	c.finishArrivalLocked(true, first)
}

// receiveParity keeps a parity shard of the FEC batch of length batch
// starting at base.
func (c *mpCore) receiveParity(leg byte, pn uint32, base uint64, index, batch int, shard []byte) {
	if !c.cfg.DatagramFeedback || batch <= 0 || batch > fecMaxBatch || base > math.MaxUint64-uint64(batch) {
		return
	}
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.isDone() || base+uint64(batch) > c.rx.WindowEnd {
		return
	}
	now := time.Now()
	first := c.datagramRXAt.IsZero()
	c.datagramRXAt = now
	c.recordPacketLocked(leg, pn)
	c.datagramParityRX.Add(uint64(len(shard)))
	next := c.rx.Next
	c.fecReceiveLocked(base, batch, index, true, shard, now)
	c.noteHoleLocked(now)
	c.finishArrivalLocked(c.rx.Next != next, first)
}

// recordPacketLocked notes the arrival of packet pn on leg for the next
// acknowledgement. Caller holds stateMu.
func (c *mpCore) recordPacketLocked(leg byte, pn uint32) {
	if leg < maxLegs && pn != 0 {
		c.rxAcks[leg].record(pn)
		c.rxAckLegs |= 1 << leg
	}
}

// finishArrivalLocked follows an arrival by datagram: every arrival is
// acknowledged, duplicates included (a repair that arrives twice may answer
// a lost acknowledgement), and readers learn of new data. The session's
// first datagram wakes the pump even when feedback was due already: due
// before any leg was ready, it could not go out, and now it can, as a
// datagram (pumpLoop's datagramOnly). Caller holds stateMu.
func (c *mpCore) finishArrivalLocked(data, first bool) {
	if c.localReadClosed.Load() {
		c.discardLocked()
	}
	wake := c.markFeedbackLocked() || c.rx.Complete() || first
	c.updateStateCountersLocked()
	if data {
		c.signalReadersLocked()
	}
	if wake {
		wakeFlow(c.pumpWake)
	}
}

// receiveDatagramFeedback applies a datagram copy of a feedback frame, its
// SACKs and the peer's leg reports. Feedback merges in any order (see
// flowMessage); a copy that does not apply is dropped rather than failing
// the session.
func (c *mpCore) receiveDatagramFeedback(data []byte) {
	// Only a session sending datagrams of its data takes feedback copies;
	// handleWindow checks for a finished session under stateMu.
	if !c.cfg.DatagramData || len(data) < 1 || data[0] != frameTypeWindow {
		return
	}
	reader := bytes.NewReader(data[1:])
	message, err := readFlow(reader)
	if err != nil {
		return
	}
	if rest := reader.Len(); rest > 0 {
		x, ok := readSACKs(data[len(data)-rest:], message.Next)
		if !ok {
			return
		}
		message.SACKs, message.acks, message.ackLegs = x.sacks, &x.acks, x.ackLegs
		if x.present != 0 && c.cfg.OnPeerReport != nil {
			c.cfg.OnPeerReport(x.reports, x.present)
		}
	}
	c.datagramAckRX.Add(uint64(len(data)))
	_ = c.handleWindow(message)
}

// datagramSummary describes the session's datagram traffic for a log line
// when it ends; empty when it sent and received none.
func (c *mpCore) datagramSummary() string {
	sent, received := c.datagramOnlyB.Load()+c.datagramTX.Load(), c.datagramRX.Load()+c.datagramParityRX.Load()
	if sent == 0 && received == 0 {
		return ""
	}
	repaired := c.datagramRepaired.Load()
	wait := time.Duration(0)
	if repaired > 0 {
		wait = time.Duration(c.datagramRepairWait.Load() / repaired)
	}
	mode := "pure"
	if c.cfg.DatagramFEC {
		mode = "fec"
	}
	return fmt.Sprintf("multipath datagrams (%s): data %d sent %d parity %d repairs %d repaired %d wait %v max %v spurious %d stream %d; received %d parity %d decoded %d; ack tx %d rx %d",
		mode, c.datagramOnlyB.Load(), c.datagramTX.Load(), c.datagramParityB.Load(), c.datagramRepairE.Load(), repaired,
		wait.Round(time.Millisecond), time.Duration(c.datagramRepairMax.Load()).Round(time.Millisecond), c.datagramSpurious.Load(), c.datagramStreamB.Load(),
		c.datagramRX.Load(), c.datagramParityRX.Load(), c.datagramDecodedB.Load(), c.datagramAckTX.Load(), c.datagramAckRX.Load())
}
