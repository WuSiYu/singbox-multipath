package multipath

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// datagramRepairRun is a client and a server core with small_flow_datagrams
// over two chaos legs of oneWay latency each. Their UDP works if udp.
type datagramRepairRun struct {
	t    *testing.T
	r    *chaosRun
	apps [2]net.Conn
}

func newDatagramRepairRun(t *testing.T, oneWay [2]time.Duration, udp bool) *datagramRepairRun {
	t.Helper()
	d := &datagramRepairRun{t: t, r: &chaosRun{t: t, start: time.Now(), rng: rand.New(rand.NewPCG(1, 2))}}
	r := d.r
	// The legs exist before the cores, whose datagrams look them up.
	for id, latency := range oneWay {
		leg := &chaosLeg{id: uint8(id), disconnected: true, udp: udp}
		for dir := range 2 {
			leg.links[dir] = &chaosLink{latency: latency, bytesPS: 20 << 20}
		}
		r.legs = append(r.legs, leg)
	}
	for side := range 2 {
		cfg := testCoreConfig()
		cfg.PathStallTimeoutMin = 200 * time.Millisecond
		cfg.Memory = newMemoryBudget(16<<20, false)
		cfg.SmallRate, cfg.PeerSmallRate = 3<<20, 3<<20
		cfg.Server = side == 1
		cfg.DatagramData, cfg.DatagramFeedback = true, true
		cfg.DatagramLegMask = 3
		cfg.DatagramLegs = r.udpLegs
		cfg.DatagramState = &datagramLegState{}
		s := side
		cfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			return r.sendDatagram(s, kind, leg, pn, seq, index, total, data)
		}
		r.cores[side], d.apps[side] = newCore(context.Background(), cfg)
	}
	for _, leg := range r.legs {
		r.connect(leg, nil)
	}
	return d
}

func (d *datagramRepairRun) close() {
	d.apps[0].Close()
	d.apps[1].Close()
	closeFlowCores(d.r.cores[0], d.r.cores[1])
	for _, leg := range d.r.legs {
		d.r.disconnect(leg)
	}
}

// exchange sends 300 bytes from the client and waits until they arrive.
func (d *datagramRepairRun) exchange(seed int) {
	d.t.Helper()
	payload := auditStream(seed, 300)
	sent := flowSend(d.apps[0], payload, false)
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(d.apps[1], got); err != nil || !bytes.Equal(got, payload) {
		d.t.Fatalf("exchange %d: %v", seed, err)
	}
	<-sent
}

// strandOnStream loses every datagram and holds what both streams carry,
// then sends 300 bytes: their datagram tries run out, and a stream takes
// them. It returns the payload, its send's result and the leg that took it.
func (d *datagramRepairRun) strandOnStream() ([]byte, <-chan error, int) {
	d.t.Helper()
	r := d.r
	left := r.cores[0]
	var before [maxLegs]uint64
	left.stateMu.Lock()
	for _, leg := range left.availableLegs() {
		before[leg.id] = leg.path.Outstanding()
	}
	left.stateMu.Unlock()
	r.mu.Lock()
	for _, leg := range r.legs {
		leg.udp, leg.udpLoss = true, 1
	}
	r.mu.Unlock()
	for _, leg := range r.legs {
		leg.links[0].setSilent(true)
		leg.links[1].setSilent(true)
	}
	payload := auditStream(9, 300)
	sent := flowSend(d.apps[0], payload, false)
	// Ten tries, a probe timeout each: under a second with measured
	// round trips, about 6 s with the 200 ms default.
	for range 1000 {
		time.Sleep(10 * time.Millisecond)
		left.stateMu.Lock()
		took := -1
		for _, leg := range left.availableLegs() {
			if leg.path.Outstanding() > before[leg.id] {
				took = int(leg.id)
			}
		}
		left.stateMu.Unlock()
		if took >= 0 {
			return payload, sent, took
		}
	}
	d.t.Fatal("no stream took the data")
	return nil, nil, -1
}

// receive waits for payload at the server.
func (d *datagramRepairRun) receive(payload []byte, sent <-chan error) {
	d.t.Helper()
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(d.apps[1], got); err != nil || !bytes.Equal(got, payload) {
		d.t.Fatalf("payload: %v", err)
	}
	<-sent
}

func (d *datagramRepairRun) heal() {
	for _, leg := range d.r.legs {
		leg.links[0].setSilent(false)
		leg.links[1].setSilent(false)
	}
}

// A small flow's data that their datagram tries did not deliver take a
// stream; when that stream's leg fails, or is replaced by a new incarnation,
// before they arrived, they are repaired again at once: the copy went with
// the leg, so waiting a timeout for it only delays them.
func TestDatagramStreamRepairResentWhenLegGone(t *testing.T) {
	for _, replaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("replaced=%v", replaced), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				d := newDatagramRepairRun(t, [2]time.Duration{30 * time.Millisecond, 30 * time.Millisecond}, true)
				defer d.close()
				for seed := range 5 {
					d.exchange(seed)
					time.Sleep(100 * time.Millisecond)
				}
				payload, sent, took := d.strandOnStream()
				r := d.r
				start := time.Now()
				if replaced {
					// The other leg is gone, and that one is replaced by a
					// new incarnation on a working path: the data must go
					// on it now, not once the new path's (unmeasured, 1 s)
					// timeout has passed.
					r.disconnect(r.legs[1-took])
					leg := r.legs[took]
					leg.links[0].setSilent(false)
					leg.links[1].setSilent(false)
					r.disconnect(leg)
					r.connect(leg, nil)
				} else {
					// That leg fails, and the other one works again.
					other := r.legs[1-took]
					other.links[0].setSilent(false)
					other.links[1].setSilent(false)
					r.disconnect(r.legs[took])
				}
				d.receive(payload, sent)
				if elapsed := time.Since(start); elapsed > 300*time.Millisecond {
					t.Fatalf("delivered %v after leg%d failed", elapsed, took)
				}
				d.heal()
			})
		})
	}
}

// A stream repair waits its own leg's timeout, not the longest of all
// legs: here leg0 (20 ms one way) takes it and stays stuck, and leg1 (800
// ms one way; its receipts come back on leg0, so its timeout is about a
// second) takes it after leg0's timeout.
func TestDatagramStreamRepairWaitsItsLegTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// UDP does not answer at first, so the exchanges go on both
		// streams and measure their round trips.
		d := newDatagramRepairRun(t, [2]time.Duration{20 * time.Millisecond, 800 * time.Millisecond}, false)
		defer d.close()
		for seed := range 8 {
			d.exchange(seed)
			time.Sleep(100 * time.Millisecond)
		}
		time.Sleep(3 * time.Second) // leg1's copies acknowledged
		left := d.r.cores[0]
		left.stateMu.Lock()
		var rto [2]time.Duration
		for _, leg := range left.availableLegs() {
			rto[leg.id] = leg.path.RTO(200 * time.Millisecond)
		}
		left.stateMu.Unlock()
		if rto[0] > 300*time.Millisecond || rto[1] < 700*time.Millisecond {
			t.Fatalf("timeouts after the warm-up: leg0 %v, leg1 %v", rto[0], rto[1])
		}
		payload, sent, took := d.strandOnStream()
		if took != 0 {
			t.Fatalf("leg%d took the stream repair, not the fast leg0", took)
		}
		start := time.Now()
		for _, link := range d.r.legs[1].links {
			link.setSilent(false)
		}
		d.receive(payload, sent)
		// leg0's timeout and leg1's one way: about 1 s, against 1.8 s
		// should the repair wait leg1's timeout.
		if elapsed := time.Since(start); elapsed > 1400*time.Millisecond {
			t.Fatalf("delivered %v after leg1 came back (timeouts leg0 %v, leg1 %v)", elapsed, rto[0], rto[1])
		}
		d.heal()
	})
}
