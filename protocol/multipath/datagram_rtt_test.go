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

// The legs' round trip grew past the probe timeout (a path change: 10 ms
// measured, 100 ms now, no loss at all). Sparse messages (one every 300 ms)
// still sample it: the first packet a probe timeout took for lost gives a
// sample when its acknowledgement comes, so that not every message is
// resent several times on every leg for as long as the traffic stays
// sparse.
func TestDatagramRTTGrowthLearned(t *testing.T) {
	for _, mode := range datagramTestModes {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := testCoreConfig()
				cfg.SmallRate = 1 << 40
				cfg.DatagramFEC = mode == "fec"
				cfg.PeerDatagramFEC = cfg.DatagramFEC
				var left, right *mpCore
				state := &datagramLegState{}
				for id := 0; id < 2; id++ {
					for i := 0; i < 20; i++ {
						state.rtt[id].observe(10 * time.Millisecond)
					}
				}
				const oneWay = 50 * time.Millisecond
				var copies [2]int
				leftCfg := cfg
				leftCfg.DatagramData, leftCfg.DatagramLegMask = true, 3
				leftCfg.DatagramLegs = func() byte { return 3 }
				leftCfg.DatagramState = state
				leftCfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
					copies[leg]++ // called from the pump only
					data = append([]byte(nil), data...)
					time.AfterFunc(oneWay, func() {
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
					if kind == recoveryUDPAck {
						data = append([]byte(nil), data...)
						time.AfterFunc(oneWay, func() { left.receiveDatagramFeedback(data) })
					}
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
					connectTestLeg(t, left, right, id, gatedConn{Conn: a, gate: gate}, gatedConn{Conn: b, gate: gate})
				}
				waitLegsReady(t, left, 0, 1)
				const messages = 15
				buffer := make([]byte, 1000)
				for i := 0; i < messages; i++ {
					message := bytes.Repeat([]byte{byte(i)}, 1000)
					if _, err := leftApp.Write(message); err != nil {
						t.Fatal(err)
					}
					_ = rightApp.SetReadDeadline(time.Now().Add(5 * time.Second))
					if _, err := io.ReadFull(rightApp, buffer); err != nil || !bytes.Equal(buffer, message) {
						t.Fatalf("message %d: %v", i, err)
					}
					time.Sleep(300 * time.Millisecond)
				}
				left.stateMu.Lock()
				total := copies[0] + copies[1]
				left.stateMu.Unlock()
				r0, r1 := state.rtt[0].get(), state.rtt[1].get()
				t.Logf("%s: %d messages of one piece, real round trip 100 ms, no loss: %d datagrams sent (leg0 %d, leg1 %d), repairs %d, stream bytes %d; srtt now %v / %v", mode, messages, total, copies[0], copies[1], left.datagramRepairE.Load(), left.datagramStreamB.Load(), r0.srtt, r1.srtt)
				if r0.srtt < 50*time.Millisecond && r1.srtt < 50*time.Millisecond {
					t.Errorf("after %d lossless exchanges at a 100 ms round trip the estimates are still %v and %v", messages, r0.srtt, r1.srtt)
				}
				if repairs := left.datagramRepairE.Load(); repairs > messages {
					t.Errorf("%d repairs for %d messages without any loss", repairs, messages)
				}
				leftApp.Close()
				rightApp.Close()
			})
		})
	}
}
