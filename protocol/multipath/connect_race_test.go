package multipath

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	L "github.com/sagernet/sing/common/logger"
	M "github.com/sagernet/sing/common/metadata"
)

type closeCountingConn struct {
	net.Conn
	closed *atomic.Int32
}

func (c *closeCountingConn) Close() error {
	c.closed.Add(1)
	return c.Conn.Close()
}

func TestRaceDelayFollowsConnectTime(t *testing.T) {
	o := &Outbound{}
	if delay := o.raceDelay(0); delay != 250*time.Millisecond {
		t.Fatalf("unmeasured leg waits %v", delay)
	}
	o.noteConnectTime(0, 20*time.Millisecond)
	if delay := o.raceDelay(0); delay != 100*time.Millisecond {
		t.Fatalf("a fast leg waits %v, want the 100 ms floor", delay)
	}
	o.noteConnectTime(2, 300*time.Millisecond)
	if delay := o.raceDelay(2); delay != 600*time.Millisecond {
		t.Fatalf("a slow leg waits %v, want twice its connect time", delay)
	}
	o.noteConnectTime(2, 100*time.Millisecond)
	if delay := o.raceDelay(2); delay != 2*250*time.Millisecond {
		t.Fatalf("connect time is not a moving average: waits %v", delay)
	}
}

// A new session tries the next leg alongside a leg that is slow to connect,
// or at once when it fails; the later connection is closed. A lone leg is
// tried alone. With three legs, the third is tried when the first two fail.
func TestConnectLegRace(t *testing.T) {
	for _, test := range []struct {
		name       string
		firstFails bool
		legs       int
	}{
		{"slow", false, 2},
		{"failed", true, 2},
		{"lone leg", true, 1},
		{"third leg", true, 3},
	} {
		var closed atomic.Int32
		var otherDials atomic.Int32
		firstDone := make(chan struct{})
		first := &tfoMatrixChild{tag: "first", dial: func(context.Context) (net.Conn, error) {
			defer close(firstDone)
			if test.firstFails {
				return nil, errors.New("connection refused")
			}
			time.Sleep(300 * time.Millisecond)
			a, _ := net.Pipe()
			return &closeCountingConn{Conn: a, closed: &closed}, nil
		}}
		other := &tfoMatrixChild{tag: "other", dial: func(context.Context) (net.Conn, error) {
			otherDials.Add(1)
			if test.legs == 3 {
				return nil, errors.New("connection refused")
			}
			a, _ := net.Pipe()
			return a, nil
		}}
		third := &tfoMatrixChild{tag: "third", dial: func(context.Context) (net.Conn, error) {
			a, _ := net.Pipe()
			return a, nil
		}}
		children := []adapter.Outbound{first, other, third}[:test.legs]
		o := &Outbound{
			ctx: context.Background(), logger: L.NOP(), tags: []string{"first", "other", "third"}[:test.legs],
			children: children, tcpFastOpen: true, handshakeTimeout: 2 * time.Second, cfg: testCoreConfig(),
		}
		o.noteConnectTime(0, 20*time.Millisecond)
		started := time.Now()
		winner, err := o.connectLeg(context.Background(), [16]byte{1}, 0, M.ParseSocksaddr("example.com:443"), time.Second, true)
		elapsed := time.Since(started)
		<-firstDone
		if test.legs == 1 {
			if err == nil || otherDials.Load() != 0 {
				t.Fatalf("%s: err %v, other leg dialed %d times", test.name, err, otherDials.Load())
			}
			continue
		}
		want := byte(test.legs - 1)
		if err != nil || winner.id != want {
			t.Fatalf("%s: winner %d, err %v", test.name, winner.id, err)
		}
		winner.conn.Close()
		winner.cancel()
		if test.firstFails && elapsed > 50*time.Millisecond {
			t.Fatalf("%s: a failed leg still waited %v for the race delay", test.name, elapsed)
		}
		if !test.firstFails {
			if elapsed < 100*time.Millisecond || elapsed > 250*time.Millisecond {
				t.Fatalf("%s: other leg won after %v, want about the 100 ms race delay", test.name, elapsed)
			}
			deadline := time.Now().Add(time.Second)
			for closed.Load() == 0 && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if closed.Load() != 1 {
				t.Fatalf("%s: the losing connection was not closed", test.name)
			}
		}
	}
}
