package multipath

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Soundness check (expected to pass): datagram legs flap, local queues
// refuse some datagrams, datagrams are lost, delayed and reordered, the
// streams work but slowly. Every byte and the FIN must arrive, intact.
func TestDatagramFlappingLegsDeliver(t *testing.T) {
	for _, mode := range datagramTestModes {
		for seed := int64(1); seed <= 3; seed++ {
			t.Run(mode, func(t *testing.T) {
				t.Parallel()
				cfg := testCoreConfig()
				cfg.SmallRate = 1 << 40
				cfg.DatagramFEC = mode == "fec"
				cfg.PeerDatagramFEC = cfg.DatagramFEC
				var left, right *mpCore
				var mu sync.Mutex
				rng := rand.New(rand.NewSource(seed))
				roll := func() (lost, refused bool, wait time.Duration) {
					mu.Lock()
					defer mu.Unlock()
					return rng.Float64() < 0.3, rng.Float64() < 0.1, time.Duration(1+rng.Intn(25)) * time.Millisecond
				}
				var legsNow atomic.Uint32
				legsNow.Store(3)
				stop := make(chan struct{})
				defer close(stop)
				go func() {
					r := rand.New(rand.NewSource(seed + 100))
					for {
						select {
						case <-stop:
							return
						case <-time.After(time.Duration(5+r.Intn(60)) * time.Millisecond):
							legsNow.Store(uint32(r.Intn(4)))
						}
					}
				}()
				state := &datagramLegState{}
				leftCfg := cfg
				leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
				leftCfg.DatagramLegs = func() byte { return byte(legsNow.Load()) }
				leftCfg.DatagramState = state
				leftCfg.DatagramPaths = func() [maxLegs]datagramPath {
					var p [maxLegs]datagramPath
					for id := range p {
						p[id].loss, _ = state.lossEstimate(id)
					}
					return p
				}
				leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					lost, refused, wait := roll()
					if refused || legsNow.Load()&(1<<leg) == 0 {
						return false
					}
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
				rightCfg.DatagramLegs = func() byte { return byte(legsNow.Load()) }
				rightCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					lost, _, wait := roll()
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
				for id := uint8(0); id < 2; id++ {
					a, b := net.Pipe()
					connectTestLeg(t, left, right, id, &delayedWriteConn{Conn: a, delay: 15 * time.Millisecond}, &delayedWriteConn{Conn: b, delay: 15 * time.Millisecond})
				}
				waitLegsReady(t, left, 0, 1)
				const size = 300 << 10
				payload := make([]byte, size)
				rand.New(rand.NewSource(seed + 7)).Read(payload)
				go func() {
					r := rand.New(rand.NewSource(seed + 9))
					for at := 0; at < len(payload); {
						n := min(len(payload)-at, 1+r.Intn(5000))
						_, _ = leftApp.Write(payload[at : at+n])
						at += n
						time.Sleep(time.Duration(r.Intn(6)) * time.Millisecond)
					}
					if w, ok := leftApp.(closeWriter); ok {
						_ = w.CloseWrite()
					}
				}()
				_ = rightApp.SetReadDeadline(time.Now().Add(60 * time.Second))
				got, err := io.ReadAll(rightApp)
				if err != nil || !bytes.Equal(got, payload) {
					left.stateMu.Lock()
					t.Logf("left: una %d next %d write %d pieces %d flight %d/%d", left.tx.Una, left.tx.Next, left.tx.WriteNext, len(left.datagramPieces)-left.datagramHead, len(left.dgFlight[0]), len(left.dgFlight[1]))
					for i := left.datagramHead; i < len(left.datagramPieces) && i < left.datagramHead+4; i++ {
						t.Logf("piece %+v", left.datagramPieces[i])
					}
					left.stateMu.Unlock()
					t.Fatalf("read %d of %d bytes, equal=%v: %v", len(got), size, bytes.Equal(got, payload[:min(len(got), size)]), err)
				}
				t.Logf("%s seed %d: %s", mode, seed, left.datagramSummary())
				leftApp.Close()
				rightApp.Close()
			})
		}
	}
}
