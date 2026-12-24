package multipath

import (
	"context"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// blackholeConn swallows writes once dead is set, as a silently dead path
// does while the child's buffers still accept data.
type blackholeConn struct {
	net.Conn
	dead *atomic.Bool
}

func (c *blackholeConn) Write(p []byte) (int, error) {
	if c.dead.Load() {
		return len(p), nil
	}
	return c.Conn.Write(p)
}

// trailingFeedbackAfterSilentLeg sends on two legs, lets leg0 fail silently
// after the last write (writes still succeed), excludes it as the health
// check would, and reports how long the next write takes to arrive. The
// sender learns that leg1 delivered only from feedback: if that went on leg0
// alone, leg1 would look stalled and nothing could be sent. With reallow,
// the check allows leg0 again 3 s later (its own connection came back while
// the session's stayed dead), and the worst of the writes after it counts:
// leg0 must close at once on both sides, to be dialed again, rather than
// take the receiver's feedback or the sender's data again.
func trailingFeedbackAfterSilentLeg(t *testing.T, secondWrite, receiverBackup, reallow bool) time.Duration {
	cfg := testCoreConfig()
	cfg.PathStallTimeoutMin = 100 * time.Millisecond
	cfg.SmallRate = 3 << 20
	policy := &recoveryPolicy{}
	policy.mask.Store(3)
	cfg.Recovery = policy
	left, leftApp := newCore(context.Background(), cfg)
	rightCfg := cfg
	if receiverBackup {
		// The receiver sends on leg0 only; leg1 is its backup (the sender
		// still sends on both), so leg1 carries no feedback copies.
		rightCfg.FullMask = 1
	}
	right, rightApp := newCore(context.Background(), rightCfg)
	defer left.Close()
	defer right.Close()
	var dead atomic.Bool
	l0, r0 := net.Pipe()
	connectTestLeg(t, left, right, 0, &blackholeConn{Conn: l0, dead: &dead}, &blackholeConn{Conn: r0, dead: &dead})
	l1, r1 := net.Pipe()
	connectTestLeg(t, left, right, 1, l1, r1)
	waitLegsReady(t, left, 0, 1)
	waitLegsReady(t, right, 0, 1)

	got := make(chan int, 1024)
	go func() {
		buffer := make([]byte, 64<<10)
		for {
			n, err := rightApp.Read(buffer)
			if n > 0 {
				got <- n
			}
			if err != nil {
				return
			}
		}
	}()
	expect := func(n int, within time.Duration) time.Duration {
		start := time.Now()
		deadline := time.After(within)
		for n > 0 {
			select {
			case m := <-got:
				n -= m
			case <-deadline:
				return -1
			}
		}
		return time.Since(start)
	}
	chunk := make([]byte, 1000)
	// Warm up both legs.
	for i := 0; i < 5; i++ {
		if _, err := leftApp.Write(chunk); err != nil {
			t.Fatal(err)
		}
		if expect(len(chunk), 2*time.Second) < 0 {
			t.Fatal("warm-up not delivered")
		}
		time.Sleep(30 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	// leg0 dies silently in both directions.
	dead.Store(true)
	_, _ = leftApp.Write(chunk)
	if expect(len(chunk), 2*time.Second) < 0 {
		t.Fatal("first write after blackhole not delivered")
	}
	if secondWrite {
		time.Sleep(8 * time.Millisecond)
		_, _ = leftApp.Write(chunk)
		if expect(len(chunk), 2*time.Second) < 0 {
			t.Fatal("second write after blackhole not delivered")
		}
	}
	// The health check then excludes leg0 on both sides.
	time.Sleep(time.Second)
	policy.mask.Store(2)
	time.Sleep(500 * time.Millisecond)
	left.stateMu.Lock()
	t.Logf("before third write: una=%d next=%d writeNext=%d tier=%03b", left.tx.Una, left.tx.Next, left.tx.WriteNext, left.currentTierLocked())
	for _, leg := range left.availableLegs() {
		t.Logf("  left leg%d stale=%v outstanding=%d", leg.id, leg.path.Stale, leg.path.Outstanding())
	}
	left.stateMu.Unlock()
	_, _ = leftApp.Write(chunk)
	took := expect(len(chunk), 20*time.Second)
	if !reallow || took < 0 {
		return took
	}
	time.Sleep(3 * time.Second)
	policy.update(recoveryState{epoch: 1, mask: 3})
	allowed := time.Now()
	// Writes every 150 ms for 4 s: should leg0 take the receiver's
	// feedback, the sender stops hearing about leg1, and stalls.
	for range 27 {
		time.Sleep(150 * time.Millisecond)
		_, _ = leftApp.Write(chunk)
		next := expect(len(chunk), 20*time.Second)
		if next < 0 {
			return next
		}
		took = max(took, next)
	}
	for side, core := range []*mpCore{left, right} {
		if core.getLeg(0) != nil {
			t.Errorf("side %d: leg0, excluded before, still attached %v after it was allowed again", side, time.Since(allowed).Round(time.Millisecond))
		}
	}
	return took
}

func TestFeedbackSilentLegOneWrite(t *testing.T) {
	took := trailingFeedbackAfterSilentLeg(t, false, false, false)
	t.Logf("write after failover delivered in %v", took)
	if took < 0 || took > time.Second {
		t.Fatalf("stalled: %v", took)
	}
}

func TestFeedbackSilentLegTrailingCopy(t *testing.T) {
	took := trailingFeedbackAfterSilentLeg(t, true, false, false)
	t.Logf("write after failover delivered in %v", took)
	if took < 0 || took > time.Second {
		t.Fatalf("stalled: %v", took)
	}
}

func TestFeedbackSilentLegReceiverBackup(t *testing.T) {
	took := trailingFeedbackAfterSilentLeg(t, false, true, false)
	t.Logf("write after failover delivered in %v", took)
	if took < 0 || took > time.Second {
		t.Fatalf("stalled: %v", took)
	}
}

// The check allows the silent leg again: the session closes it at once and
// sends neither feedback nor data there, with the receiver's other leg a
// backup or not.
func TestFeedbackSilentLegAllowedAgain(t *testing.T) {
	for _, backup := range []bool{false, true} {
		t.Run(fmt.Sprintf("receiverBackup=%v", backup), func(t *testing.T) {
			took := trailingFeedbackAfterSilentLeg(t, false, backup, true)
			t.Logf("worst write after leg0 was allowed again: %v", took)
			if took < 0 || took > 500*time.Millisecond {
				t.Fatalf("stalled: %v", took)
			}
		})
	}
}
