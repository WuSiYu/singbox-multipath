package multipath

import (
	"bytes"
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// After a session loses every leg while a spaced datagram feedback copy is
// still due, the pump loop must go back to sleep instead of waking every
// millisecond, and flush the owed secondary copies once a leg rejoins.
func reviewPumpWakes(t *testing.T, pendingCopy bool) (wakes uint64) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testCoreConfig()
		cfg.SmallRate = 1 << 40
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 7, udpMask: 7})
		cfg.Recovery = policy

		var left, right *mpCore
		var acks [maxLegs]atomic.Uint64
		var pumps atomic.Uint64
		leftCfg := cfg
		rightCfg := cfg
		rightCfg.DatagramFeedback, rightCfg.PeerDatagramFEC, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, true, cfg.SmallRate, 7
		rightCfg.DatagramLegs = func() byte { pumps.Add(1); return 7 }
		rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			if kind == recoveryUDPAck {
				acks[leg].Add(1)
			}
			return true
		}
		var leftApp, rightApp net.Conn
		left, leftApp = newCore(context.Background(), leftCfg)
		right, rightApp = newCore(context.Background(), rightCfg)
		defer func() {
			leftApp.Close()
			rightApp.Close()
			left.Close()
			right.Close()
			<-left.released
			<-right.released
		}()
		for id := uint8(0); id < maxLegs; id++ {
			a, b := net.Pipe()
			connectTestLeg(t, left, right, id, a, b)
		}
		waitLegsReady(t, left, 0, 1, 2)
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()

		// Data arrive on the streams: a small flow, never by datagram.
		go leftApp.Write(bytes.Repeat([]byte{1}, 100))
		synctest.Wait()
		time.Sleep(6 * time.Millisecond)
		go leftApp.Write(bytes.Repeat([]byte{2}, 100))
		synctest.Wait()
		gotTwo := [maxLegs]uint64{acks[0].Load(), acks[1].Load(), acks[2].Load()}
		if gotTwo[0]+gotTwo[1]+gotTwo[2] != 4 || (gotTwo[0] != 2 && gotTwo[1] != 2 && gotTwo[2] != 2) {
			t.Fatalf("expected spaced secondary copies pending ([2 1 1] permutation), got %v", gotTwo)
		}
		if !pendingCopy {
			time.Sleep(30 * time.Millisecond) // let the trailing copy go
			synctest.Wait()
			if acks[0].Load() < 2 || acks[1].Load() < 2 || acks[2].Load() < 2 {
				t.Fatalf("expected trailing copies flushed before leg loss, got [%d %d %d]", acks[0].Load(), acks[1].Load(), acks[2].Load())
			}
		}
		for id := uint8(0); id < maxLegs; id++ {
			if leg := right.getLeg(id); leg != nil {
				right.legFailed(leg, legFailureReadData, net.ErrClosed)
			}
		}
		synctest.Wait()
		before := pumps.Load()
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wakes = pumps.Load() - before

		if pendingCopy {
			// Once a leg rejoins, the pending secondary datagram copies flush.
			a, b := net.Pipe()
			connectTestLeg(t, left, right, 0, a, b)
			waitLegsReady(t, left, 0)
			synctest.Wait()
			if acks[0].Load() < 2 || acks[1].Load() < 2 || acks[2].Load() < 2 {
				t.Fatalf("pending secondary copies did not flush on leg rejoin: [%d %d %d]", acks[0].Load(), acks[1].Load(), acks[2].Load())
			}
		}
	})
	return
}

func TestPumpWakesWithoutLegsAndFlushesOnRejoin(t *testing.T) {
	control := reviewPumpWakes(t, false)
	pending := reviewPumpWakes(t, true)
	if pending > control+20 {
		t.Fatalf("pump woke %d times in 2 s without legs while a copy was due; %d without one", pending, control)
	}
}

func TestPumpCopyDueDoesNotOverride5msThrottle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := testCoreConfig()
		cfg.SmallRate = 1 << 40
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 7, udpMask: 7})
		cfg.Recovery = policy

		var pumps atomic.Uint64
		var acks [maxLegs]atomic.Uint64
		rightCfg := cfg
		rightCfg.DatagramFeedback, rightCfg.PeerDatagramFEC, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, true, cfg.SmallRate, 7
		rightCfg.DatagramLegs = func() byte { pumps.Add(1); return 7 }
		rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			if kind == recoveryUDPAck {
				acks[leg].Add(1)
			}
			return true
		}
		left, leftApp := newCore(context.Background(), cfg)
		right, rightApp := newCore(context.Background(), rightCfg)
		defer func() {
			leftApp.Close()
			rightApp.Close()
			left.Close()
			right.Close()
			<-left.released
			<-right.released
		}()
		for id := uint8(0); id < maxLegs; id++ {
			a, b := net.Pipe()
			connectTestLeg(t, left, right, id, a, b)
		}
		waitLegsReady(t, left, 0, 1, 2)
		synctest.Wait()
		time.Sleep(10 * time.Millisecond)
		synctest.Wait()

		// t=0: first arrival -> [1,1,1], dgCopyDue armed on next arrival at t=20ms.
		right.receiveDatagram(0, 1, 0, 0, 0, bytes.Repeat([]byte{1}, 100))
		synctest.Wait()
		// t=18ms: arrival updates lastFeedback=18ms and keeps dgCopyDue=20ms.
		time.Sleep(18 * time.Millisecond)
		right.receiveDatagram(0, 2, 100, 0, 0, bytes.Repeat([]byte{2}, 100))
		synctest.Wait()
		// t=19ms: arrival sets feedbackDirty within <5ms of lastFeedback (throttled until t=23ms).
		time.Sleep(time.Millisecond)
		before := pumps.Load()
		right.receiveDatagram(0, 3, 200, 0, 0, bytes.Repeat([]byte{3}, 100))
		synctest.Wait()
		time.Sleep(5 * time.Millisecond) // crosses both t=20ms (dgCopyDue) and t=23ms (5ms throttle)
		synctest.Wait()
		passes := pumps.Load() - before
		if passes > 2 {
			t.Fatalf("expected <=2 pump passes across 5ms throttle window, got %d", passes)
		}
		if acks[0].Load() != 3 || acks[1].Load() != 2 || acks[2].Load() != 2 {
			t.Fatalf("unexpected ACKs after throttle window: [%d %d %d], want [3 2 2]", acks[0].Load(), acks[1].Load(), acks[2].Load())
		}
	})
}
