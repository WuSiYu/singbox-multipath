package multipath

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// exclusionPair connects two cores sharing one recovery policy over two
// chaos legs of oneWay latency each.
func exclusionPair(t *testing.T, policy *recoveryPolicy, small bool, oneWay [2]time.Duration) (*chaosRun, [2]net.Conn, *mpCore, *mpCore, func()) {
	t.Helper()
	var cores [2]*mpCore
	var apps [2]net.Conn
	for side := range 2 {
		cfg := testCoreConfig()
		cfg.PathStallTimeoutMin = 200 * time.Millisecond
		cfg.Memory = newMemoryBudget(16<<20, false)
		cfg.Recovery = policy
		cfg.Server = side == 1
		if small {
			cfg.SmallRate, cfg.PeerSmallRate = 3<<20, 3<<20
		}
		cores[side], apps[side] = newCore(context.Background(), cfg)
	}
	r := &chaosRun{t: t, start: time.Now(), cores: cores}
	for id, latency := range oneWay {
		leg := &chaosLeg{id: uint8(id), disconnected: true}
		for dir := range 2 {
			leg.links[dir] = &chaosLink{latency: latency, bytesPS: 20 << 20}
		}
		r.legs = append(r.legs, leg)
		r.connect(leg, nil)
	}
	synctest.Wait()
	return r, apps, cores[0], cores[1], func() {
		apps[0].Close()
		apps[1].Close()
		closeFlowCores(cores[0], cores[1])
		for _, leg := range r.legs {
			r.disconnect(leg)
		}
	}
}

// A leg the shared health check excludes takes no new data at once but
// stays attached while anything arrives on it, delivering what it carries,
// and closes as soon as the check allows it again, to be dialed afresh. One
// on a dead path, with nothing arriving for excludedLegSilence, closes
// while still excluded.
func TestExcludedLegClosesOnlyWhenSilent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		r, apps, left, right, done := exclusionPair(t, policy, true, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
		defer done()
		stop := make(chan struct{})
		echoed := make(chan struct{}, 1024)
		go exclusionTraffic(apps, stop, echoed)
		time.Sleep(time.Second)
		leftLeg, rightLeg := left.getLeg(1), right.getLeg(1)
		policy.update(recoveryState{epoch: 2, mask: 1})
		time.Sleep(excludedLegSilence + 2*time.Second)
		if left.getLeg(1) != leftLeg || right.getLeg(1) != rightLeg {
			t.Fatal("an excluded leg on a working path was closed")
		}
		policy.update(recoveryState{epoch: 3, mask: 3})
		time.Sleep(10 * time.Millisecond)
		for side, core := range []*mpCore{left, right} {
			if core.getLeg(1) != nil {
				t.Fatalf("side %d: leg1 still attached once the check allowed it again", side)
			}
		}
		// The client dials it again.
		r.disconnect(r.legs[1])
		r.connect(r.legs[1], nil)
		time.Sleep(time.Second)
		// The check excludes leg1, whose path then dies once what it
		// carried was acknowledged: nothing stalls on it, so only its
		// silence closes it.
		policy.update(recoveryState{epoch: 4, mask: 1})
		time.Sleep(time.Second)
		for _, link := range r.legs[1].links {
			link.setSilent(true)
		}
		time.Sleep(excludedLegSilence + time.Second)
		for side, core := range []*mpCore{left, right} {
			if leg := core.getLeg(1); leg != nil {
				t.Errorf("side %d: leg1 on a dead path still attached, last heard %v ago", side, time.Since(leg.lastHeard()))
			}
		}
		drained := len(echoed)
		time.Sleep(time.Second)
		if len(echoed) == drained {
			t.Error("no traffic on the remaining leg")
		}
		close(stop)
		for _, link := range r.legs[1].links {
			link.setSilent(false)
		}
	})
}

// exclusionTraffic sends a 300-byte request every 50 ms from the left app
// and a 4 KiB response back, signalling each completed exchange.
func exclusionTraffic(apps [2]net.Conn, stop <-chan struct{}, echoed chan<- struct{}) {
	go func() {
		req, resp := make([]byte, 300), make([]byte, 4096)
		for {
			if _, err := io.ReadFull(apps[1], req); err != nil {
				return
			}
			if _, err := apps[1].Write(resp); err != nil {
				return
			}
		}
	}()
	req, resp := make([]byte, 300), make([]byte, 4096)
	for {
		select {
		case <-stop:
			return
		case <-time.After(50 * time.Millisecond):
		}
		if _, err := apps[0].Write(req); err != nil {
			return
		}
		if _, err := io.ReadFull(apps[0], resp); err != nil {
			return
		}
		select {
		case echoed <- struct{}{}:
		default:
		}
	}
}

// Data whose leg failed after it was repaired there are repaired again at
// once: the copy went with the leg, so waiting a timeout for it to arrive
// only delays them.
func TestLostRepairResentAtOnce(t *testing.T) {
	// With replaced, leg1 is replaced by a new incarnation at once: the copy
	// went with the old one all the same.
	for _, replaced := range []bool{false, true} {
		t.Run(fmt.Sprintf("replaced=%v", replaced), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { lostRepairResentAtOnce(t, replaced) })
		})
	}
}

func lostRepairResentAtOnce(t *testing.T, replaced bool) {
	{
		// leg1 is slow, so new data go on leg0.
		r, apps, left, _, done := exclusionPair(t, nil, false, [2]time.Duration{20 * time.Millisecond, 200 * time.Millisecond})
		defer done()
		warm := auditStream(3, 64<<10)
		sent := flowSend(apps[0], warm, false)
		got := make([]byte, len(warm))
		if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, warm) {
			t.Fatalf("warm-up: %v", err)
		}
		<-sent
		time.Sleep(500 * time.Millisecond)
		payload := auditStream(4, 4<<10)
		start := time.Now()
		sent = flowSend(apps[0], payload, false)
		synctest.Wait()
		// Its leg fails: the data are repaired on leg1 at once.
		r.disconnect(r.legs[0])
		synctest.Wait()
		// leg0 comes back as a new incarnation, and leg1 fails before its
		// repair arrived: the data must go on the new leg0 now, not once
		// the new path's (unmeasured, 1 s) timeout has passed.
		r.connect(r.legs[0], nil)
		synctest.Wait()
		r.disconnect(r.legs[1])
		if replaced {
			r.connect(r.legs[1], nil)
		}
		got = make([]byte, len(payload))
		if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("payload: %v", err)
		}
		<-sent
		if took := time.Since(start); took > 300*time.Millisecond {
			left.stateMu.Lock()
			t.Logf("una=%d next=%d", left.tx.Una, left.tx.Next)
			left.stateMu.Unlock()
			t.Fatalf("delivered after %v", took)
		}
	}
}

// A leg the check excludes carries no data, mirror copies or feedback
// copies (probes only).
func TestExcludedLegCarriesNothingNew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		_, apps, left, right, done := exclusionPair(t, policy, true, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
		defer done()
		stop := make(chan struct{})
		echoed := make(chan struct{}, 4096)
		go exclusionTraffic(apps, stop, echoed)
		defer close(stop)
		time.Sleep(time.Second)
		policy.update(recoveryState{epoch: 2, mask: 1})
		time.Sleep(200 * time.Millisecond) // what was queued before
		var frames, feedback [2]uint64
		for side, core := range []*mpCore{left, right} {
			frames[side] = core.legCounters[1].txFrames.Load()
			feedback[side] = core.legCounters[1].feedbackTX.Load()
		}
		drained := len(echoed)
		time.Sleep(3 * time.Second)
		for side, core := range []*mpCore{left, right} {
			if n := core.legCounters[1].txFrames.Load() - frames[side]; n != 0 {
				t.Errorf("side %d: %d data frames on the excluded leg", side, n)
			}
			if n := core.legCounters[1].feedbackTX.Load() - feedback[side]; n != 0 {
				t.Errorf("side %d: %d feedback frames on the excluded leg", side, n)
			}
		}
		if len(echoed) == drained {
			t.Fatal("no traffic on the remaining leg")
		}
	})
}

// A FIN whose leg failed, or that its leg holds past its timeout, is not
// resent on a leg the check excludes; it goes there once the check allows
// the leg again.
func TestExcludedLegTakesNoFIN(t *testing.T) {
	for _, gone := range []bool{true, false} {
		t.Run(fmt.Sprintf("legGone=%v", gone), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { excludedLegTakesNoFIN(t, gone) })
		})
	}
}

func excludedLegTakesNoFIN(t *testing.T, gone bool) {
	policy := &recoveryPolicy{}
	policy.update(recoveryState{epoch: 1, mask: 3})
	r, apps, _, _, done := exclusionPair(t, policy, false, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
	defer done()
	payload := auditStream(5, 4<<10)
	sent := flowSend(apps[0], payload, false)
	got := make([]byte, len(payload))
	if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("payload: %v", err)
	}
	<-sent
	// leg1 is excluded, and the FIN goes on leg0, which holds it (and
	// then fails, if gone).
	policy.update(recoveryState{epoch: 2, mask: 1})
	time.Sleep(100 * time.Millisecond)
	for _, link := range r.legs[0].links {
		link.setSilent(true)
	}
	if err := apps[0].(closeWriter).CloseWrite(); err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	if gone {
		r.disconnect(r.legs[0])
	}
	eof := make(chan error, 1)
	go func() {
		_, err := apps[1].Read(make([]byte, 1))
		eof <- err
	}()
	select {
	case err := <-eof:
		t.Fatalf("FIN arrived on the excluded leg: %v", err)
	case <-time.After(2 * time.Second):
	}
	allowed := time.Now()
	policy.update(recoveryState{epoch: 3, mask: 3})
	// leg1 closes, and the client dials it again.
	time.Sleep(10 * time.Millisecond)
	r.disconnect(r.legs[1])
	r.connect(r.legs[1], nil)
	select {
	case err := <-eof:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("read after the FIN: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no FIN 3 s after the leg was allowed again")
	}
	t.Logf("FIN arrived %v after the leg was allowed again", time.Since(allowed).Round(time.Millisecond))
	for _, link := range r.legs[0].links {
		link.setSilent(false)
	}
}

// The legs' connections die with their paths (nothing written to them
// arrives, nor fails), the check excludes the legs and allows them again a
// second later, its own connections having come back: the legs close at
// once, so that the client dials them again, instead of staying attached on
// dead connections.
func TestAllowedAgainDeadLegsClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		r, apps, left, right, done := exclusionPair(t, policy, true, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
		defer done()
		stop := make(chan struct{})
		echoed := make(chan struct{}, 4096)
		go exclusionTraffic(apps, stop, echoed)
		time.Sleep(time.Second)
		for _, leg := range r.legs {
			for _, link := range leg.links {
				link.setSilent(true)
			}
		}
		time.Sleep(5 * time.Second) // failover_timeout
		policy.update(recoveryState{epoch: 2, mask: 0})
		time.Sleep(time.Second)
		policy.update(recoveryState{epoch: 3, mask: 3})
		time.Sleep(10 * time.Millisecond)
		for side, core := range []*mpCore{left, right} {
			for id := range uint8(2) {
				if leg := core.getLeg(id); leg != nil {
					t.Errorf("side %d: leg%d still attached on its dead connection, last heard %v ago", side, id, time.Since(leg.lastHeard()).Round(time.Second))
				}
			}
		}
		close(stop)
		for _, leg := range r.legs {
			for _, link := range leg.links {
				link.setSilent(false)
			}
		}
	})
}

// A mapping reinjected on another leg (tail or opportunistic reinjection
// leave it mapped to its original leg) is not repaired again at once when
// that original leg fails: the reinjected copy is on a leg still there and
// is given its timeout.
func TestReinjectedMappingWaitsForItsCopy(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var cores [2]*mpCore
		var apps [2]net.Conn
		for side := range 2 {
			cfg := testCoreConfig()
			// A stall takes 3 s: only the failed leg makes anything a repair.
			cfg.PathStallTimeoutMin = 3 * time.Second
			cfg.Memory = newMemoryBudget(16<<20, false)
			cfg.Server = side == 1
			cores[side], apps[side] = newCore(context.Background(), cfg)
		}
		left := cores[0]
		r := &chaosRun{t: t, start: time.Now(), cores: cores}
		for id := range 2 {
			leg := &chaosLeg{id: uint8(id), disconnected: true}
			for dir := range 2 {
				leg.links[dir] = &chaosLink{latency: 20 * time.Millisecond, bytesPS: 20 << 20}
			}
			r.legs = append(r.legs, leg)
			r.connect(leg, nil)
		}
		defer func() {
			apps[0].Close()
			apps[1].Close()
			closeFlowCores(cores[0], cores[1])
			for _, leg := range r.legs {
				r.disconnect(leg)
			}
		}()
		exchange := func(payload []byte) {
			t.Helper()
			sent := flowSend(apps[0], payload, false)
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("payload: %v", err)
			}
			<-sent
		}
		exchange(auditStream(3, 64<<10))
		// leg1 holds what it carries; data are sent until some are on it.
		for _, link := range r.legs[1].links {
			link.setSilent(true)
		}
		var payload []byte
		var sent <-chan error
		onLeg1 := func() bool {
			left.stateMu.Lock()
			defer left.stateMu.Unlock()
			for i := left.mappingHead; i < len(left.mappings); i++ {
				if left.mappings[i].path == 1 && left.mappings[i].end > left.tx.Una {
					return true
				}
			}
			return false
		}
		for seed := 10; ; seed++ {
			payload = auditStream(seed, 4<<10) // one frame: one mapping, one reinjection
			sent = flowSend(apps[0], payload, false)
			time.Sleep(30 * time.Millisecond)
			if onLeg1() {
				break
			}
			got := make([]byte, len(payload))
			if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("payload: %v", err)
			}
			<-sent
			if seed == 30 {
				t.Fatal("nothing went on leg1")
			}
		}
		// Reinject leg1's mappings on leg0, as tail reinjection does.
		left.stateMu.Lock()
		leg0 := left.getLeg(0)
		now := time.Now()
		reinjected := 0
		for i := left.mappingHead; i < len(left.mappings); i++ {
			mapping := &left.mappings[i]
			if mapping.path != 1 || mapping.end <= left.tx.Una {
				continue
			}
			segment, ok := left.tx.Range(max(mapping.seq, left.tx.Una), int(mapping.end-max(mapping.seq, left.tx.Una)))
			if !ok {
				continue
			}
			if err := left.submitLocked(leg0, segment, true, now); err != nil {
				left.stateMu.Unlock()
				t.Fatal(err)
			}
			mapping.repaired(leg0, now)
			reinjected++
		}
		repairs := left.fallbackE.Load()
		left.stateMu.Unlock()
		r.disconnect(r.legs[1])
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, payload) {
			t.Fatalf("payload: %v", err)
		}
		<-sent
		time.Sleep(100 * time.Millisecond)
		if n := left.fallbackE.Load() - repairs; n != 0 {
			t.Fatalf("%d repairs of %d reinjected mappings once their original leg failed", n, reinjected)
		}
		for _, link := range r.legs[1].links {
			link.setSilent(false)
		}
	})
}

// A leg that joined while the check excluded its id (the client, allowed
// again, dialed it before the verdict reached this side) is fresh: it stays
// when the check allows the id again.
func TestLegJoinedWhileExcludedStays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		r, apps, left, right, done := exclusionPair(t, policy, true, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
		defer done()
		stop := make(chan struct{})
		echoed := make(chan struct{}, 4096)
		go exclusionTraffic(apps, stop, echoed)
		defer close(stop)
		time.Sleep(time.Second)
		policy.update(recoveryState{epoch: 2, mask: 1})
		time.Sleep(time.Second)
		r.disconnect(r.legs[1])
		time.Sleep(100 * time.Millisecond)
		r.connect(r.legs[1], nil)
		legs := [2]*mpLeg{left.getLeg(1), right.getLeg(1)}
		time.Sleep(100 * time.Millisecond)
		policy.update(recoveryState{epoch: 3, mask: 3})
		time.Sleep(time.Second)
		for side, core := range []*mpCore{left, right} {
			if legs[side] == nil || core.getLeg(1) != legs[side] {
				t.Fatalf("side %d: leg1, joined while excluded, closed once allowed", side)
			}
		}
	})
}

// The client's hello for the leg it dials again brings the server the
// verdict that allows that leg again, while the server's old leg still
// holds the slot: it closes on that verdict, and the join gets the slot
// once the old leg is gone, instead of being refused.
func TestJoinWithVerdictGetsSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		_, apps, _, right, done := exclusionPair(t, policy, true, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
		defer done()
		stop := make(chan struct{})
		echoed := make(chan struct{}, 4096)
		go exclusionTraffic(apps, stop, echoed)
		defer close(stop)
		time.Sleep(time.Second)
		policy.update(recoveryState{epoch: 2, mask: 1})
		time.Sleep(time.Second)
		// The hello: its verdict, then the slot (inbound.go).
		policy.update(recoveryState{epoch: 3, mask: 3})
		err := right.reserveLeg(1)
		if err != nil {
			err = right.awaitLegSlot(1, err)
		}
		if err != nil {
			t.Fatalf("join with the verdict refused: %v", err)
		}
		right.cancelLegReservation(1)
	})
}
