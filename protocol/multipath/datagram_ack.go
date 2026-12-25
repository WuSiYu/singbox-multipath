package multipath

import (
	"encoding/binary"
	"sort"
	"time"
)

// Loss recovery of small_flow_datagrams, after QUIC's (RFC 9002).
//
// Every data or parity datagram a session sends on a leg has a packet
// number of its own on that leg, never reused: a repair is a new packet.
// The receiving session acknowledges, per leg, the largest packet number it
// received and which of the ackRange before it arrived. On the sending side
// a packet is then acknowledged, or lost once a later packet on the same
// leg was acknowledged and it was sent 5/4 of the leg's round trip ago (RFC
// 9002's time threshold with RACK's quarter of a round trip for reordering;
// its packet threshold would take reordering for loss, and a Hysteria2
// client hands each datagram on in a goroutine of its own, which reorders
// them by several). With nothing of a leg acknowledged for its probe
// timeout, every packet in flight on it counts as lost (probeDeadlineLocked:
// a leg that went silent while the session keeps sending times out too).
// Each leg is thus a
// path of its own, as in multipath QUIC, so that a slow leg does not hold
// back the timeout of a fast one. The probe timeout does not back off: a
// lost acknowledgement would otherwise double the next wait under random
// loss. A piece is repaired once none of the packets that could still
// deliver it is in flight (its copies on every leg, and with FEC its
// batch's parity), or once those left in flight would arrive after a fresh
// copy or are on a leg that went silent (resolveLocked). Each leg's round trip comes from
// the largest packet an acknowledgement newly acknowledges, unambiguous as
// packet numbers are not reused; the sessions of a client (or a server
// group) share it, as they share the leg. Its loss counts each packet
// once, in packet number order, when this side has resolved it and every
// packet before it, as the acknowledgements so far show it: arrived or
// missing (countLossLocked). A packet still in flight may only be reordered, and
// the loss delay already allows for that; a probe timeout after lost
// acknowledgements does not count what a later acknowledgement shows
// arrived.

const (
	// ackRange is how many packet numbers below the largest an
	// acknowledgement covers; older ones in flight count as lost.
	ackRange = 256
	// ackBlockSize is one leg's acknowledgement: leg id, largest packet
	// number, then a bit per packet number below it.
	ackBlockSize = 1 + 4 + ackRange/8
)

// dgPacket is a data or parity datagram in flight on a leg.
type dgPacket struct {
	pn     uint32
	sentAt time.Time
	seq    uint64 // a data packet's piece; a parity packet's batch start
	batch  int    // a parity packet's batch length, zero for data
}

// pnAck is a leg's acknowledgement: the largest packet number received and
// which of the ackRange below it were.
type pnAck struct {
	largest uint32
	bits    [ackRange / 64]uint64 // bit i: largest-1-i arrived
}

func (a *pnAck) has(pn uint32) bool {
	if a.largest == 0 || pn == 0 || pn > a.largest {
		return false
	}
	if pn == a.largest {
		return true
	}
	i := a.largest - 1 - pn
	return i < ackRange && a.bits[i/64]&(1<<(i%64)) != 0
}

// record notes that pn arrived.
func (a *pnAck) record(pn uint32) {
	switch {
	case pn == 0 || pn == a.largest:
	case a.largest == 0:
		a.largest = pn
	case pn > a.largest:
		a.shift(pn - a.largest)
		a.set(pn - a.largest - 1)
		a.largest = pn
	default:
		a.set(a.largest - 1 - pn)
	}
}

func (a *pnAck) set(i uint32) {
	if i < ackRange {
		a.bits[i/64] |= 1 << (i % 64)
	}
}

// merge adds what b shows arrived.
func (a *pnAck) merge(b *pnAck) {
	if b.largest == 0 {
		return
	}
	if a.largest == 0 {
		*a = *b
		return
	}
	top := max(a.largest, b.largest)
	bits, other := a.rebased(top), b.rebased(top)
	for i := range bits {
		bits[i] |= other[i]
	}
	a.largest, a.bits = top, bits
}

// rebased is a's bits as an acknowledgement with largest top, at least a's
// largest, has them.
func (a pnAck) rebased(top uint32) [ackRange / 64]uint64 {
	if d := top - a.largest; d > 0 {
		a.shift(d)
		a.set(d - 1)
	}
	return a.bits
}

// shift moves every bit s places up, as the largest grows by s.
func (a *pnAck) shift(s uint32) {
	if s >= ackRange {
		a.bits = [ackRange / 64]uint64{}
		return
	}
	words, bits := int(s/64), s%64
	var out [ackRange / 64]uint64
	for w := range out {
		j := w - words
		if j < 0 {
			continue
		}
		out[w] = a.bits[j] << bits
		if bits > 0 && j > 0 {
			out[w] |= a.bits[j-1] >> (64 - bits)
		}
	}
	a.bits = out
}

// appendAcks appends the acknowledgements of the legs in present: a count,
// then per leg its block.
func appendAcks(data []byte, acks *[maxLegs]pnAck, present byte) []byte {
	count := 0
	for id := range acks {
		if present&(1<<id) != 0 {
			count++
		}
	}
	data = append(data, byte(count))
	for id := range acks {
		if present&(1<<id) == 0 {
			continue
		}
		data = append(data, byte(id))
		data = binary.BigEndian.AppendUint32(data, acks[id].largest)
		for _, word := range acks[id].bits {
			data = binary.BigEndian.AppendUint64(data, word)
		}
	}
	return data
}

// readAcks decodes what appendAcks appended and returns the rest; ok is
// false when it is malformed.
func readAcks(data []byte) (acks [maxLegs]pnAck, present byte, rest []byte, ok bool) {
	if len(data) < 1 || int(data[0]) > maxLegs || len(data) < 1+int(data[0])*ackBlockSize {
		return acks, 0, nil, false
	}
	for i := 0; i < int(data[0]); i++ {
		block := data[1+i*ackBlockSize : 1+(i+1)*ackBlockSize]
		id := block[0]
		if id >= maxLegs {
			return acks, 0, nil, false
		}
		acks[id].largest = binary.BigEndian.Uint32(block[1:5])
		for w := range acks[id].bits {
			acks[id].bits[w] = binary.BigEndian.Uint64(block[5+8*w:])
		}
		present |= 1 << id
	}
	return acks, present, data[1+int(data[0])*ackBlockSize:], true
}

// sendPacketLocked numbers a packet of the piece (or the parity of the
// batch) at seq on leg and puts it in flight. Caller holds stateMu.
func (c *mpCore) sendPacketLocked(leg int, seq uint64, batch int, now time.Time) uint32 {
	c.dgNextPN[leg]++
	pn := c.dgNextPN[leg]
	c.dgFlight[leg] = append(c.dgFlight[leg], dgPacket{pn: pn, sentAt: now, seq: seq, batch: batch})
	c.dgLastSent[leg] = now
	return pn
}

// onAckLocked applies the peer's acknowledgement of leg. Caller holds
// stateMu.
func (c *mpCore) onAckLocked(leg int, ack *pnAck, now time.Time) {
	if ack.largest == 0 || ack.largest > c.dgNextPN[leg] {
		return
	}
	c.dgSeen[leg].merge(ack)
	newest := ack.largest > c.dgLargestAcked[leg]
	flight := c.dgFlight[leg]
	kept := flight[:0]
	for _, p := range flight {
		if !ack.has(p.pn) {
			kept = append(kept, p)
			continue
		}
		if newest && p.pn == ack.largest {
			c.legSampleLocked(leg, now.Sub(p.sentAt))
		}
		c.dgAckAt[leg], c.dgSuspect[leg] = now, false
		c.resolveLocked(leg, p, false, false, now)
	}
	clear(flight[len(kept):])
	c.dgFlight[leg] = kept
	if newest {
		// The packet a probe timeout took for lost arrived after all: a
		// sample too (packet numbers are not reused, so it is
		// unambiguous). A newer packet acknowledged ends the wait for it.
		// A wait beyond the longest probe timeout is no round trip: the
		// packet's own acknowledgement was lost, and a later feedback
		// still names it as the largest.
		if probed := c.dgProbed[leg]; probed.pn != 0 && ack.largest >= probed.pn {
			if wait := now.Sub(probed.sentAt); probed.pn == ack.largest && wait <= datagramMaxRTO {
				c.legSampleLocked(leg, wait)
			}
			c.dgProbed[leg] = dgPacket{}
		}
		c.dgLargestAcked[leg] = ack.largest
		c.dgAckAt[leg], c.dgSuspect[leg] = now, false
	}
	c.detectLossLocked(leg, now)
	c.countLossLocked(leg, now, false)
}

// detectLossLocked resolves as lost the packets of leg sent before an
// acknowledged one and the loss delay ago, or so far behind that no
// acknowledgement covers them any more. Caller holds stateMu.
func (c *mpCore) detectLossLocked(leg int, now time.Time) {
	largest := c.dgLargestAcked[leg]
	delay := c.lossDelayLocked(leg)
	flight := c.dgFlight[leg]
	kept := flight[:0]
	for _, p := range flight {
		behind := largest - p.pn
		if p.pn < largest && (behind >= ackRange || now.Sub(p.sentAt) >= delay) {
			c.resolveLocked(leg, p, true, false, now)
			c.dgLate[leg] = append(c.dgLate[leg], p)
			continue
		}
		kept = append(kept, p)
	}
	clear(flight[len(kept):])
	c.dgFlight[leg] = kept
}

// lossDelayLocked is how long after it was sent a packet behind an
// acknowledged one counts as lost: 5/4 of the leg's round trip. Caller
// holds stateMu.
func (c *mpCore) lossDelayLocked(leg int) time.Duration {
	r := c.legRTTLocked(leg)
	return max(max(r.srtt, r.latest)*5/4, time.Millisecond)
}

// countLossLocked counts for leg's loss the packets not counted yet up to
// the largest acknowledged, the oldest still in flight and the oldest that
// the loss delay took for lost less than two probe timeouts after it left:
// arrived if an acknowledgement showed them, lost otherwise. Such a packet
// may only have been delayed more than the others (jitter, reordering), and
// its acknowledgement then counts it as arrived. Those queued on no leg do
// not count. final settles them all, as the session ends. Caller holds
// stateMu.
func (c *mpCore) countLossLocked(leg int, now time.Time, final bool) {
	seen := &c.dgSeen[leg]
	upto := seen.largest
	if flight := c.dgFlight[leg]; len(flight) > 0 {
		upto = min(upto, flight[0].pn-1)
	}
	late := c.dgLate[leg]
	settle := 2 * c.probeTimeoutLocked(leg)
	n := 0
	for n < len(late) && (final || seen.has(late[n].pn) || now.Sub(late[n].sentAt) >= settle || seen.largest-late[n].pn >= ackRange) {
		n++
	}
	if n > 0 {
		rest := copy(late, late[n:])
		clear(late[rest:])
		c.dgLate[leg] = late[:rest]
	}
	if len(c.dgLate[leg]) > 0 {
		upto = min(upto, c.dgLate[leg][0].pn-1)
	}
	from := c.dgCounted[leg] + 1
	if seen.largest > ackRange {
		from = max(from, seen.largest-ackRange)
	}
	for pn := from; pn <= upto; pn++ {
		if !c.dgDropped[leg].has(pn) {
			c.cfg.DatagramState.observeLoss(leg, !seen.has(pn))
		}
	}
	c.dgCounted[leg] = max(c.dgCounted[leg], upto)
}

// probeTimeoutLocked is how long without an acknowledgement leg's packets
// in flight all count as lost (probeDeadlineLocked): the leg's srtt plus
// four times its variation and the receiver's feedback spacing. Caller
// holds stateMu.
func (c *mpCore) probeTimeoutLocked(leg int) time.Duration {
	r := c.legRTTLocked(leg)
	return min(r.srtt+max(4*r.rttvar, time.Millisecond)+datagramAckDelay, datagramMaxRTO)
}

// probeBaseLocked is when the probe timeout of a packet of leg sent at
// sentAt starts: at the leg's latest packet, as QUIC's, or, if that is
// earlier, at the packet or the leg's latest acknowledgement, whichever is
// later, as TCP's retransmission timer (RFC 6298). QUIC's alone would never
// expire on a leg that went silent while the session keeps sending: QUIC's
// congestion window stops a sender there, and datagrams have none. Caller
// holds stateMu.
func (c *mpCore) probeBaseLocked(leg int, sentAt time.Time) time.Time {
	base := sentAt
	if c.dgAckAt[leg].After(base) {
		base = c.dgAckAt[leg]
	}
	if c.dgLastSent[leg].Before(base) {
		base = c.dgLastSent[leg]
	}
	return base
}

// probeDeadlineLocked is when the probe timeout of leg's oldest packet in
// flight expires; leg has packets in flight. Caller holds stateMu.
func (c *mpCore) probeDeadlineLocked(leg int) time.Time {
	return c.probeBaseLocked(leg, c.dgFlight[leg][0].sentAt).Add(c.probeTimeoutLocked(leg))
}

// fastestLegLocked is the leg of legs with the shortest round trip, -1 when
// legs is empty. Caller holds stateMu.
func (c *mpCore) fastestLegLocked(legs byte) int {
	fastest := -1
	for leg := 0; leg < maxLegs; leg++ {
		if legs&(1<<leg) != 0 && (fastest < 0 || c.legRTTLocked(leg).srtt < c.legRTTLocked(fastest).srtt) {
			fastest = leg
		}
	}
	return fastest
}

// bestDatagramFeedbackLegLocked chooses the primary leg among legs for
// 5 ms datagram feedback: the fastest leg that is neither datagram-suspect
// nor stream-stalled, falling back to fastestLegLocked when all are.
// Caller holds stateMu.
func (c *mpCore) bestDatagramFeedbackLegLocked(legs byte) int {
	var clean byte
	for id := uint8(0); id < maxLegs; id++ {
		if legs&(1<<id) == 0 || c.dgSuspect[id] {
			continue
		}
		if leg := c.getLeg(id); leg != nil && leg.path.Stale {
			continue
		}
		clean |= 1 << id
	}
	if clean != 0 {
		return c.fastestLegLocked(clean)
	}
	return c.fastestLegLocked(legs)
}

// runDatagramTimersLocked applies the loss delay and the probe timeout as
// of now. Caller holds stateMu.
func (c *mpCore) runDatagramTimersLocked(now time.Time) {
	for leg := range c.dgFlight {
		n := len(c.dgFlight[leg])
		if n > 0 {
			c.detectLossLocked(leg, now)
		}
		// Losses held back (dgLate) are settled in time even when no
		// acknowledgement comes any more.
		if len(c.dgFlight[leg]) < n || len(c.dgLate[leg]) > 0 {
			c.countLossLocked(leg, now, false)
		}
	}
	for leg := range c.dgFlight {
		flight := c.dgFlight[leg]
		if len(flight) == 0 || now.Before(c.probeDeadlineLocked(leg)) {
			continue
		}
		// Nothing of the leg acknowledged since its oldest packet in flight
		// left: not only the tail of a flight was lost, the leg went
		// silent, its round trip may have grown. Until it acknowledges a
		// packet again, repairs do not wait for its copies (resolveLocked).
		c.dgSuspect[leg] = c.dgAckAt[leg].Before(flight[0].sentAt)
		// The packets whose timeout expired are lost; those sent since may
		// still be on their way.
		pto := c.probeTimeoutLocked(leg)
		n := 1
		for n < len(flight) && !now.Before(c.probeBaseLocked(leg, flight[n].sentAt).Add(pto)) {
			n++
		}
		// The last of them still samples the round trip should it arrive
		// after all, or a leg whose round trip grew past its probe timeout
		// would never learn it: a flow that sends a packet at a time gives
		// no other sample, as each packet times out before its
		// acknowledgement comes. The first timeout until a packet is
		// acknowledged sets it, as the repairs that follow time out in
		// turn.
		if c.dgProbed[leg].pn == 0 {
			c.dgProbed[leg] = flight[n-1]
		}
		for _, p := range flight[:n] {
			c.resolveLocked(leg, p, true, false, now)
		}
		rest := copy(flight, flight[n:])
		clear(flight[rest:])
		c.dgFlight[leg] = flight[:rest]
	}
}

// datagramTimerLocked is when the loss delay or the probe timeout next
// expires, zero when neither is armed. Caller holds stateMu.
func (c *mpCore) datagramTimerLocked() time.Time {
	var next time.Time
	earlier := func(t time.Time) {
		if next.IsZero() || t.Before(next) {
			next = t
		}
	}
	for leg := range c.dgFlight {
		if late := c.dgLate[leg]; len(late) > 0 {
			earlier(late[0].sentAt.Add(2 * c.probeTimeoutLocked(leg)))
		}
		if len(c.dgFlight[leg]) == 0 {
			continue
		}
		if p := c.dgFlight[leg][0]; p.pn < c.dgLargestAcked[leg] {
			earlier(p.sentAt.Add(c.lossDelayLocked(leg)))
		}
		earlier(c.probeDeadlineLocked(leg))
	}
	return next
}

// dropPacketsLocked resolves packets that could not be queued on their
// legs as lost, without counting them against the legs. A piece left with
// no packet in flight on any leg takes a stream at once: the datagrams'
// way is backed up. Caller holds stateMu.
func (c *mpCore) dropPacketsLocked(drops []datagramDrop, now time.Time) {
	var data []uint64 // the pieces of the data packets dropped
	for _, d := range drops {
		leg := int(d.leg)
		c.dgDropped[leg].record(d.pn)
		flight := c.dgFlight[leg]
		i := sort.Search(len(flight), func(i int) bool { return flight[i].pn >= d.pn })
		if i == len(flight) || flight[i].pn != d.pn {
			continue
		}
		p := flight[i]
		c.dgFlight[leg] = append(flight[:i], flight[i+1:]...)
		c.resolveLocked(leg, p, true, true, now)
		if p.batch == 0 {
			data = append(data, p.seq)
		}
	}
	pieces := c.datagramPieces[c.datagramHead:]
	for _, seq := range data {
		if j := sort.Search(len(pieces), func(j int) bool { return pieces[j].seq >= seq }); j < len(pieces) && pieces[j].seq == seq && pieces[j].inFlight == [maxLegs]uint16{} {
			pieces[j].failed = true
		}
	}
}

// resolveLocked takes packet p of leg out of flight: acknowledged, or lost.
// A data packet acknowledged delivers its piece. Caller holds stateMu.
//
// A piece whose packet is lost, while others that could deliver it are
// still in flight, is repaired at once if each of those is on a leg whose
// round trip is so much longer that a fresh copy on this leg would be
// acknowledged first (a piece's copies and its batch's parity go out
// together, so they count as sent with p): one leg lost the copy that
// would have come first, and the others would come late. Copies on a leg
// that went silent (a probe timeout with nothing of it acknowledged for a
// whole flight) do not count: its round trip may have grown, and as a path
// after a probe timeout in multipath QUIC it is suspect until it answers.
// A leg that lost a copy of the piece before overtakes its other copies
// only when they are all on silent legs.
func (c *mpCore) resolveLocked(leg int, p dgPacket, lost, dropped bool, now time.Time) {
	pieces := c.datagramPieces[c.datagramHead:]
	i := sort.Search(len(pieces), func(i int) bool { return pieces[i].seq >= p.seq })
	end := p.seq + 1
	if p.batch != 0 {
		end = p.seq + uint64(p.batch)
	}
	var fresh time.Time
	for ; i < len(pieces) && pieces[i].seq < end; i++ {
		piece := &pieces[i]
		if piece.inFlight[leg] > 0 {
			piece.inFlight[leg]--
		}
		if !lost {
			if p.batch == 0 {
				c.pieceAckedLocked(piece, now)
			}
			continue
		}
		if piece.acked || piece.overtaken || !piece.waiting() {
			continue
		}
		// A leg that lost a copy of the piece before overtakes its other
		// copies only when they are all on silent legs: its fresh copy may
		// well be lost too, and a leg gone silent would otherwise send the
		// piece again every probe timeout of its own, on every leg, until
		// ten tries are spent. A packet queued on no leg was not lost there.
		again := false
		if p.batch == 0 && !dropped {
			again = piece.lostOn&(1<<leg) != 0
			piece.lostOn |= 1 << leg
		}
		if fresh.IsZero() {
			fresh = now.Add(c.legRTTLocked(leg).srtt)
		}
		piece.overtaken = true
		for id, n := range piece.inFlight {
			if n > 0 && !c.dgSuspect[id] && (again || !p.sentAt.Add(c.legRTTLocked(id).srtt).After(fresh)) {
				piece.overtaken = false
				break
			}
		}
	}
}

// legRTTLocked is leg's round trip as the sessions measured it, else the
// leg's reported one, else a default. Caller holds stateMu.
func (c *mpCore) legRTTLocked(leg int) legRTT {
	if r := c.cfg.DatagramState.rtt[leg].get(); r.srtt > 0 {
		return r
	}
	if rtt := c.dgPaths[leg].rtt; rtt > 0 {
		return legRTT{srtt: rtt, rttvar: rtt / 2, latest: rtt}
	}
	return legRTT{srtt: datagramDefaultRTT, rttvar: datagramDefaultRTT / 2, latest: datagramDefaultRTT}
}

// legSampleLocked feeds a round trip of leg into its estimate. Caller holds
// stateMu.
func (c *mpCore) legSampleLocked(leg int, sample time.Duration) {
	c.cfg.DatagramState.rtt[leg].observe(sample)
}
