package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

// Data that went on a stream before datagrams were usable (A) keep their
// copy on a leg that later took datagrams of newer data (B): the leg that
// joins streams A, the unacknowledged head, and skips only B.
func testMirrorSkip(t *testing.T, datagrams bool) time.Duration {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	var left, right *mpCore
	var udp atomic.Bool
	leftCfg := cfg
	if datagrams {
		leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
		leftCfg.DatagramLegs = func() byte {
			if udp.Load() {
				return 3
			}
			return 0
		}
		leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			if kind == recoveryUDPSegment {
				right.receiveDatagram(leg, pn, seq, int(index), int(total), append([]byte(nil), data...))
			}
			return true
		}
	}
	rightCfg := cfg
	if datagrams {
		rightCfg.DatagramFeedback, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, cfg.SmallRate, 3
		rightCfg.DatagramLegs = func() byte { return 3 }
		rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			if kind == recoveryUDPAck {
				left.receiveDatagramFeedback(append([]byte(nil), data...))
			}
			return true
		}
	}
	var leftApp, rightApp net.Conn
	left, leftApp = newCore(context.Background(), leftCfg)
	right, rightApp = newCore(context.Background(), rightCfg)
	defer left.Close()
	defer right.Close()
	defer leftApp.Close()
	defer rightApp.Close()
	gate := make(chan struct{})
	defer close(gate)
	// leg0: its stream is stuck (a lossy child holding the data back).
	a, b := net.Pipe()
	connectTestLeg(t, left, right, 0, gatedConn{Conn: a, gate: gate}, b)
	waitLegsReady(t, left, 0)
	partA := bytes.Repeat([]byte{'A'}, 1000)
	partB := bytes.Repeat([]byte{'B'}, 1000)
	if _, err := leftApp.Write(partA); err != nil { // UDP not answering yet: goes on leg0's stream
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	udp.Store(true)
	if _, err := leftApp.Write(partB); err != nil { // datagrams on legs 0 and 1 (leg1 not joined yet)
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	// leg1 joins with a working stream: by the design it streams every
	// unacknowledged byte it has not carried.
	a1, b1 := net.Pipe()
	connectTestLeg(t, left, right, 1, a1, b1)
	started := time.Now()
	got := make([]byte, 2000)
	_ = rightApp.SetReadDeadline(time.Now().Add(5 * time.Second))
	if _, err := io.ReadFull(rightApp, got); err != nil || !bytes.Equal(got, append(partA, partB...)) {
		t.Fatalf("read: %v", err)
	}
	left.stateMu.Lock()
	t.Logf("datagrams=%v: head delivered %v after leg1 joined; leg1 mirrorNext=%d skips=%v mirrorB=%d", datagrams, time.Since(started).Round(time.Millisecond), left.getLeg(1).mirrorNext, left.datagramSkip, left.mirrorB.Load())
	left.stateMu.Unlock()
	return time.Since(started)
}

func TestDatagramMirrorKeepsStreamHead(t *testing.T) {
	plain := testMirrorSkip(t, false)
	dg := testMirrorSkip(t, true)
	if dg > plain+300*time.Millisecond {
		t.Fatalf("with datagrams the stream-only head waited %v for a copy on the joined leg (without datagrams: %v)", dg, plain)
	}
}
