package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"testing/synctest"
	"time"
)

// On a node whose budget is used up, the session's one prepaid head page
// may be taken by an out-of-order page near the head. The page holding the
// connection head must still get in when the sender repairs it.
func saturatedCore(t *testing.T) (*mpCore, net.Conn, net.Conn, *memoryBudget) {
	budget := newMemoryBudget(8<<20, false)
	cfg := testCoreConfig()
	cfg.FrameSize = 32 << 10
	cfg.Memory = budget
	core, app := newCore(context.Background(), cfg)
	a, b := net.Pipe()
	if _, err := core.addLeg(0, a, nil); err != nil {
		t.Fatal(err)
	}
	go io.Copy(io.Discard, b)
	// Other sessions' fixed reservations fill the budget, margin included.
	for _, step := range []int64{4096, 1} {
		for budget.reserveSession(step) {
		}
	}
	return core, app, b, budget
}

func saturatedNext(core *mpCore) (uint64, int, int) {
	core.stateMu.Lock()
	defer core.stateMu.Unlock()
	return core.rx.Next, core.rx.Pages(), core.headPages
}

func TestSaturatedHeadPageInOrder(t *testing.T) {
	core, app, b, _ := saturatedCore(t)
	defer core.Close()
	defer b.Close()
	frame := make([]byte, 32<<10)
	pathSeq := uint64(0)
	send := func(seq uint64, data []byte) {
		if err := writeWireFrame(b, wireFrame{typ: frameTypeData, seq: seq, generation: 1, pathSeq: pathSeq, data: data}); err != nil {
			t.Fatal(err)
		}
		pathSeq += uint64(len(data))
	}
	go io.Copy(io.Discard, app)
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		next, _, _ := saturatedNext(core)
		if next >= 64<<10 {
			return
		}
		// The sender repairs from the cumulative ACK.
		send(next, frame[:min(uint64(len(frame)), 64<<10-next)])
		time.Sleep(5 * time.Millisecond)
	}
	next, pages, head := saturatedNext(core)
	t.Fatalf("in-order arrival stuck: next=%d pages=%d headPages=%d", next, pages, head)
}

func TestSaturatedHeadPageAfterNearHeadPage(t *testing.T) {
	core, app, b, _ := saturatedCore(t)
	defer core.Close()
	defer b.Close()
	frame := make([]byte, 32<<10)
	pathSeq := uint64(0)
	send := func(seq uint64, data []byte) {
		if err := writeWireFrame(b, wireFrame{typ: frameTypeData, seq: seq, generation: 1, pathSeq: pathSeq, data: data}); err != nil {
			t.Fatal(err)
		}
		pathSeq += uint64(len(data))
	}
	go io.Copy(io.Discard, app)
	// The second frame overtakes the first (it went on the faster leg).
	send(32<<10, frame)
	deadline := time.Now().Add(3 * time.Second)
	repairs := 0
	for time.Now().Before(deadline) {
		next, _, _ := saturatedNext(core)
		if next >= 64<<10 {
			t.Logf("progressed after %d repairs", repairs)
			return
		}
		send(next, frame[:min(uint64(len(frame)), 64<<10-next)])
		repairs++
		time.Sleep(5 * time.Millisecond)
	}
	next, pages, head := saturatedNext(core)
	core.stateMu.Lock()
	dropped := core.rx.Dropped
	core.stateMu.Unlock()
	t.Fatalf("head never admitted after %d repairs: next=%d pages=%d headPages=%d dropped=%d", repairs, next, pages, head, dropped)
}

// End to end: a receiver whose node budget is used up by other sessions'
// reservations (the state in which new connections are refused) receives a
// 1 MiB transfer; with two legs its frames arrive out of order.
func saturatedTransfer(t *testing.T, legs int) {
	synctest.Test(t, func(t *testing.T) {
		policy := &recoveryPolicy{}
		policy.mask.Store(1<<maxLegs - 1)
		cfg := testCoreConfig()
		cfg.FrameSize = 32 << 10
		cfg.PathStallTimeoutMin = 200 * time.Millisecond
		cfg.Recovery = policy
		cfg.Memory = newMemoryBudget(64<<20, false)
		left, appL := newCore(context.Background(), cfg)
		budget := newMemoryBudget(8<<20, false)
		cfg.Memory = budget
		right, appR := newCore(context.Background(), cfg)
		defer closeFlowCores(left, right)
		for _, step := range []int64{4096, 1} {
			for budget.reserveSession(step) {
			}
		}
		for id := 0; id < legs; id++ {
			a, b := net.Pipe()
			connectTestLeg(t, left, right, uint8(id), a, b)
		}
		payload := auditStream(legs, 1<<20)
		go func() {
			_, _ = appL.Write(payload)
			_ = appL.(closeWriter).CloseWrite()
		}()
		done := make(chan error, 1)
		var got []byte
		go func() {
			var err error
			got, err = io.ReadAll(appR)
			done <- err
		}()
		select {
		case err := <-done:
			if err != nil || !bytes.Equal(got, payload) {
				t.Fatalf("legs=%d: %d bytes, err=%v", legs, len(got), err)
			}
		case <-time.After(5 * time.Minute):
			right.stateMu.Lock()
			next, pages, head, dropped := right.rx.Next, right.rx.Pages(), right.headPages, right.rx.Dropped
			right.stateMu.Unlock()
			t.Fatalf("legs=%d: stalled: receiver next=%d pages=%d headPages=%d dropped=%d", legs, next, pages, head, dropped)
		}
		appL.Close()
		appR.Close()
	})
}

func TestSaturatedTransferOneLeg(t *testing.T)  { saturatedTransfer(t, 1) }
func TestSaturatedTransferTwoLegs(t *testing.T) { saturatedTransfer(t, 2) }
