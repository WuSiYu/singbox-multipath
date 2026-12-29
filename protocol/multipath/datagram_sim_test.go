package multipath

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// A lossy, delaying, reordering datagram network between two cores whose
// streams are stuck: data integrity and progress in both modes.
func testLossySim(t *testing.T, mode string, loss [2]float64, delay [2]time.Duration, jitter time.Duration, size int) {
	cfg := testCoreConfig()
	cfg.SmallRate = 1 << 40
	cfg.DatagramFEC = mode == "fec"
	cfg.PeerDatagramFEC = cfg.DatagramFEC
	var left, right *mpCore
	var mu sync.Mutex
	rng := rand.New(rand.NewSource(7))
	roll := func(leg byte) (bool, time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		return rng.Float64() < loss[leg], delay[leg] + time.Duration(rng.Int63n(int64(jitter)+1))
	}
	state := &datagramLegState{}
	if loss[0] == 1 && delay[0] == time.Millisecond {
		// leg0 worked (3 ms round trip, no loss) and then went silent for
		// datagrams while its UDP health check keeps passing.
		for i := 0; i < 20; i++ {
			state.rtt[0].observe(3 * time.Millisecond)
			state.observeLoss(0, false)
		}
	}
	leftCfg := cfg
	leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
	leftCfg.DatagramLegs = func() byte { return 3 }
	leftCfg.DatagramState = state
	leftCfg.DatagramPaths = func() [maxLegs]datagramPath {
		var p [maxLegs]datagramPath
		for id := range p {
			p[id].loss, _ = state.lossEstimate(id)
			p[id].rtt = state.rtt[id].get().srtt
		}
		return p
	}
	leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		lost, wait := roll(leg)
		if lost {
			return true
		}
		data = append([]byte(nil), data...)
		time.AfterFunc(wait, func() {
			if kind == recoveryUDPParity {
				right.receiveParity(leg, pn, seq, int(index), int(total), data)
			} else {
				right.receiveDatagram(leg, pn, seq, int(index), int(total), data)
			}
		})
		return true
	}
	rightCfg := cfg
	rightCfg.DatagramFeedback, rightCfg.PeerSmallRate, rightCfg.DatagramLegMask = true, cfg.SmallRate, 3
	rightCfg.DatagramLegs = func() byte { return 3 }
	rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
		lost, wait := roll(leg)
		if lost || kind != recoveryUDPAck {
			return true
		}
		data = append([]byte(nil), data...)
		time.AfterFunc(wait, func() { left.receiveDatagramFeedback(data) })
		return true
	}
	var leftApp, rightApp net.Conn
	left, leftApp = newCore(context.Background(), leftCfg)
	right, rightApp = newCore(context.Background(), rightCfg)
	defer left.Close()
	defer right.Close()
	gate := make(chan struct{})
	defer close(gate)
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, gatedConn{Conn: a, gate: gate}, b)
	}
	waitLegsReady(t, left, 0, 1)
	payload := make([]byte, size)
	rand.New(rand.NewSource(3)).Read(payload)
	go func() {
		// messages of mixed sizes with pauses, as an interactive flow
		r := rand.New(rand.NewSource(4))
		for at := 0; at < len(payload); {
			n := min(len(payload)-at, 1+r.Intn(6000))
			_, _ = leftApp.Write(payload[at : at+n])
			at += n
			time.Sleep(time.Duration(r.Intn(8)) * time.Millisecond)
		}
	}()
	started := time.Now()
	got := make([]byte, size)
	_ = rightApp.SetReadDeadline(time.Now().Add(40 * time.Second))
	n, err := io.ReadFull(rightApp, got)
	if err != nil {
		left.stateMu.Lock()
		t.Logf("left: una %d next %d pieces %d flight %d/%d stream %d", left.tx.Una, left.tx.Next, len(left.datagramPieces)-left.datagramHead, len(left.dgFlight[0]), len(left.dgFlight[1]), left.datagramStreamB.Load())
		for i := left.datagramHead; i < len(left.datagramPieces) && i < left.datagramHead+5; i++ {
			t.Logf("piece %+v", left.datagramPieces[i])
		}
		left.stateMu.Unlock()
		t.Fatalf("read %d of %d: %v", n, size, err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("WRONG BYTES delivered")
	}
	time.Sleep(300 * time.Millisecond)
	left.stateMu.Lock()
	pending := len(left.datagramPieces) - left.datagramHead
	flight := len(left.dgFlight[0]) + len(left.dgFlight[1])
	left.stateMu.Unlock()
	right.stateMu.Lock()
	batches := len(right.fecBatches)
	right.stateMu.Unlock()
	l0, _ := state.lossEstimate(0)
	l1, _ := state.lossEstimate(1)
	t.Logf("%s loss %v: %v; %s; pieces left %d flight %d fecBatches %d; loss est %.2f %.2f rtt %v %v", mode, loss, time.Since(started).Round(time.Millisecond), left.datagramSummary(), pending, flight, batches, l0, l1, state.rtt[0].get(), state.rtt[1].get())
	if s := left.datagramStreamB.Load(); s > 0 {
		t.Logf("NOTE: %d bytes fell back to the (stuck) streams", s)
	}
	if loss == [2]float64{1, 0} {
		// leg0 (3 ms) went silent, leg1 loses nothing: a piece leg0 lost
		// is repaired once, then waits for leg1's copies instead of being
		// sent again every probe timeout of leg0: two tries on two legs,
		// at most 4x the data.
		if tx := left.datagramTX.Load(); tx > 4*uint64(size) {
			t.Errorf("silent fast leg: %d bytes of datagrams for %d bytes of data (%.1fx), %d repairs of %d pieces although the other leg lost nothing", tx, size, float64(tx)/float64(size), left.datagramRepairE.Load(), left.datagramRepaired.Load())
		}
	}
	if loss == [2]float64{0, 0} && jitter > 10*time.Millisecond && (l0 > 0.1 || l1 > 0.1) {
		t.Errorf("no datagram was lost, yet the legs' loss estimates are %.2f and %.2f (delay jitter counted as loss)", l0, l1)
	}
	leftApp.Close()
	rightApp.Close()
}

func TestDatagramLossySim(t *testing.T) {
	for _, mode := range datagramTestModes {
		for _, tc := range []struct {
			name   string
			loss   [2]float64
			delay  [2]time.Duration
			jitter time.Duration
		}{
			{"clean", [2]float64{0, 0}, [2]time.Duration{5 * time.Millisecond, 20 * time.Millisecond}, 2 * time.Millisecond},
			{"20-20", [2]float64{0.2, 0.2}, [2]time.Duration{5 * time.Millisecond, 20 * time.Millisecond}, 5 * time.Millisecond},
			{"35-35-reorder", [2]float64{0.35, 0.35}, [2]time.Duration{10 * time.Millisecond, 12 * time.Millisecond}, 15 * time.Millisecond},
			{"70-10", [2]float64{0.7, 0.1}, [2]time.Duration{3 * time.Millisecond, 40 * time.Millisecond}, 3 * time.Millisecond},
			{"dead-fast", [2]float64{1, 0.05}, [2]time.Duration{3 * time.Millisecond, 30 * time.Millisecond}, 3 * time.Millisecond},
			{"dead-fastest-known", [2]float64{1, 0.2}, [2]time.Duration{time.Millisecond, 30 * time.Millisecond}, 3 * time.Millisecond},
			{"silent-fast-clean-slow", [2]float64{1, 0}, [2]time.Duration{time.Millisecond, 60 * time.Millisecond}, 0},
			{"silent-fast-slow200", [2]float64{1, 0}, [2]time.Duration{time.Millisecond, 100 * time.Millisecond}, 0},
			{"35-35-steady", [2]float64{0.35, 0.35}, [2]time.Duration{10 * time.Millisecond, 12 * time.Millisecond}, 2 * time.Millisecond},
			{"0-0-jitter", [2]float64{0, 0}, [2]time.Duration{10 * time.Millisecond, 12 * time.Millisecond}, 15 * time.Millisecond},
			{"45-45-jitter", [2]float64{0.45, 0.45}, [2]time.Duration{10 * time.Millisecond, 12 * time.Millisecond}, 15 * time.Millisecond},
		} {
			t.Run(mode+"/"+tc.name, func(t *testing.T) {
				t.Parallel()
				synctest.Test(t, func(t *testing.T) {
					testLossySim(t, mode, tc.loss, tc.delay, tc.jitter, 400<<10)
				})
			})
		}
	}
}
