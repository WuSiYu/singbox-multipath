package multipath

import (
	"testing"
	"time"
)

// A loss the loss delay detected is counted two probe timeouts after the
// packet left, though no acknowledgement follows.
func TestLateLossCountedWhenIdle(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	state := &datagramLegState{}
	c.cfg.DatagramState = state
	state.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 50 * time.Millisecond}
	t0 := time.Unix(1000, 0)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	for pn := uint32(1); pn <= 10; pn++ {
		c.sendPacketLocked(0, uint64(pn)*1000, 0, at(0))
	}
	var ack pnAck
	for pn := uint32(1); pn <= 10; pn++ {
		if pn != 5 {
			ack.record(pn)
		}
	}
	a := ack
	c.onAckLocked(0, &a, at(50))
	c.runDatagramTimersLocked(at(70))      // 5 lost to the loss delay
	c.sendPacketLocked(0, 5000, 0, at(70)) // its repair, pn 11
	ack.record(11)
	a = ack
	c.onAckLocked(0, &a, at(120))
	// The flow is done: nothing more is sent or acknowledged.
	c.runDatagramTimersLocked(at(5000))
	c.runDatagramTimersLocked(at(60000))
	t.Logf("after 60 s idle: counted lost=%v total=%v, dgCounted=%d, dgLate=%d (sent 11, lost 1)", state.lossLost[0], state.lossTotal[0], c.dgCounted[0], len(c.dgLate[0]))
	if state.lossLost[0] != 1 || state.lossTotal[0] != 11 {
		t.Errorf("loss never counted")
	}
}

// On a leg that keeps answering, the tail packet of a flight whose
// acknowledgement was lost times out; a later feedback naming it as the
// largest received gives no round trip sample of the whole wait.
func TestProbedSampleBounded(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	state := &datagramLegState{}
	c.cfg.DatagramState = state
	state.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 50 * time.Millisecond}
	t0 := time.Unix(1000, 0)
	c.datagramPieces = append(c.datagramPieces,
		datagramPiece{seq: 0, length: 1000, firstAt: t0, sentAt: t0, tries: 1, inFlight: [maxLegs]uint16{1}},
		datagramPiece{seq: 1000, length: 1000, firstAt: t0, sentAt: t0, tries: 1, inFlight: [maxLegs]uint16{1}})
	c.sendPacketLocked(0, 0, 0, t0)
	c.sendPacketLocked(0, 1000, 0, t0)
	var ack pnAck
	ack.record(1)
	a := ack
	c.onAckLocked(0, &a, t0.Add(50*time.Millisecond))
	// Packet 2 arrived too, its acknowledgement was lost; the stream's
	// cumulative ACK delivers the piece, so no repair follows.
	c.datagramPieces[1].acked = true
	c.runDatagramTimersLocked(t0.Add(50*time.Millisecond + c.probeTimeoutLocked(0)))
	c.runDatagramTimersLocked(t0.Add(200 * time.Millisecond))
	t.Logf("after the probe timeout: in flight %d, suspect %v, dgProbed pn %d", len(c.dgFlight[0]), c.dgSuspect[0], c.dgProbed[0].pn)
	// Four seconds later the receiver's next feedback (data arrived on
	// another leg) still names 2 as the largest on this leg.
	ack.record(2)
	a = ack
	c.onAckLocked(0, &a, t0.Add(4*time.Second))
	r := state.rtt[0].get()
	t.Logf("round trip after the late feedback: %+v, loss delay %v, probe timeout %v", r, c.lossDelayLocked(0), c.probeTimeoutLocked(0))
	if r.latest > time.Second {
		t.Errorf("a %v sample on a 50 ms leg", r.latest)
	}
}

// The other leg is silent (suspect) and this leg loses a piece twice: the
// second loss does not wait for the silent leg's copies.
func TestSecondLossSkipsSilentLegCopies(t *testing.T) {
	c, _ := testTierCore(testCoreConfig())
	state := &datagramLegState{}
	c.cfg.DatagramState = state
	state.rtt[0].r = legRTT{srtt: 50 * time.Millisecond, rttvar: 5 * time.Millisecond, latest: 50 * time.Millisecond}
	state.rtt[1].r = legRTT{srtt: 300 * time.Millisecond, rttvar: 100 * time.Millisecond, latest: 300 * time.Millisecond}
	c.dgSuspect[1] = true
	t0 := time.Unix(1000, 0)
	at := func(ms int) time.Time { return t0.Add(time.Duration(ms) * time.Millisecond) }
	sendBoth := func(i int, ms int) {
		c.sendPacketLocked(0, uint64(i*1000), 0, at(ms))
		c.sendPacketLocked(1, uint64(i*1000), 0, at(ms))
		c.datagramPieces[i].inFlight[0]++
		c.datagramPieces[i].inFlight[1]++
	}
	for i := range 2 {
		c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: uint64(i * 1000), length: 1000, firstAt: t0, sentAt: t0, tries: 1})
		sendBoth(i, 0)
	}
	p := &c.datagramPieces[0]
	var ack pnAck
	ack.record(2) // leg 0 delivers piece 1 only
	a := ack
	c.onAckLocked(0, &a, at(50))
	c.runDatagramTimersLocked(at(63))
	t.Logf("first loss on leg 0: overtaken %v waiting %v", p.overtaken, p.waiting())
	// The repair, as repairDatagramsLocked sends it.
	p.tries, p.sentAt, p.overtaken = 2, at(63), false
	sendBoth(0, 63) // leg 0 pn 3
	t.Logf("leg 1 probe timeout %v", c.probeTimeoutLocked(1))
	c.datagramPieces = append(c.datagramPieces, datagramPiece{seq: 2000, length: 1000, firstAt: at(64), sentAt: at(64), tries: 1})
	sendBoth(2, 64) // leg 0 pn 4
	p = &c.datagramPieces[0]
	ack.record(4) // the repair is lost on leg 0 again
	a = ack
	c.onAckLocked(0, &a, at(114))
	c.runDatagramTimersLocked(at(127))
	t.Logf("second loss on leg 0: in flight %v overtaken %v waiting %v suspect %v", p.inFlight, p.overtaken, p.waiting(), c.dgSuspect)
	wait := 0
	for ms := 128; ms < 3000 && p.waiting(); ms++ {
		c.runDatagramTimersLocked(at(ms))
		wait = ms - 127
	}
	t.Logf("the piece waited %d ms more for the silent leg before its next repair (leg 0 round trip 50 ms)", wait)
	if wait > 0 {
		t.Errorf("waits for copies on a suspect leg")
	}
}

// lag_bytes of a leg that takes the flow as datagrams.
func TestDatagramLegLagBytes(t *testing.T) {
	left, _, leftApp, rightApp := datagramPair(t, "pure", nil, nil, nil)
	exchangeMessages(t, leftApp, rightApp, 20, 3000)
	waitAcknowledged(t, left)
	left.stateMu.Lock()
	send, _ := left.flowPipelineLocked(time.Now())
	t.Logf("tx.Next=%d una=%d leg0: lag=%d mirrorNext=%d datagram=%v; leg1 lag=%d", left.tx.Next, left.tx.Una, send.Legs[0].LagBytes, left.getLeg(0).mirrorNext, send.Legs[0].Datagram, send.Legs[1].LagBytes)
	lag := send.Legs[0].LagBytes
	left.stateMu.Unlock()
	if lag != 0 {
		t.Errorf("lag_bytes %d on a leg that was handed every byte", lag)
	}
}
