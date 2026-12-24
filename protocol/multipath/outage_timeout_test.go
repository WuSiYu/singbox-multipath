package multipath

import (
	"bytes"
	"fmt"
	"io"
	"testing"
	"testing/synctest"
	"time"
)

// A bulk transfer through a 4 s outage of both legs: what was in flight is
// acknowledged by many receipts once the legs come back, each about as long
// as the outage. The legs' timeouts must not be left at seconds, neither
// while the transfer goes on nor when it ended with the outage (then no
// later sample brings them down).
func TestOutageLeavesNoLongTimeout(t *testing.T) {
	for _, endsWithOutage := range []bool{false, true} {
		t.Run(fmt.Sprintf("endsWithOutage=%v", endsWithOutage), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, apps, left, _, done := exclusionPair(t, nil, false, [2]time.Duration{20 * time.Millisecond, 30 * time.Millisecond})
				defer done()
				go io.Copy(io.Discard, apps[1])
				stop := make(chan struct{})
				go func() {
					buffer := make([]byte, 16<<10)
					for {
						select {
						case <-stop:
							return
						default:
						}
						if _, err := apps[0].Write(buffer); err != nil {
							return
						}
					}
				}()
				timeouts := func() (out [2]time.Duration) {
					left.stateMu.Lock()
					defer left.stateMu.Unlock()
					for _, leg := range left.availableLegs() {
						out[leg.id] = leg.path.RTO(0)
					}
					return
				}
				time.Sleep(3 * time.Second)
				for _, leg := range r.legs {
					for _, link := range leg.links {
						link.setSilent(true)
					}
				}
				time.Sleep(4 * time.Second)
				for _, leg := range r.legs {
					for _, link := range leg.links {
						link.setSilent(false)
					}
				}
				if endsWithOutage {
					close(stop)
				}
				var peak [2]time.Duration
				for range 300 {
					time.Sleep(10 * time.Millisecond)
					now := timeouts()
					peak[0], peak[1] = max(peak[0], now[0]), max(peak[1], now[1])
				}
				if !endsWithOutage {
					close(stop)
				}
				if peak[0] > time.Second || peak[1] > time.Second {
					t.Fatalf("timeouts up to %v / %v in the 3 s after the outage", peak[0], peak[1])
				}
			})
		})
	}
}

// A repair or reinjection is given the timeout of the leg that took it,
// not of the leg the next repair would take, unless that leg is gone or a
// new incarnation replaced it: then its copy went with it, and the data are
// repaired at once. The decision is taken here on a mapping whose own leg
// failed, with the copy sent 300 ms ago on leg0 (its timeout 1.2 s) and
// leg1 (200 ms) the target.
func TestRepairWaitsItsCopyLegTimeout(t *testing.T) {
	for _, copyLeg := range []string{"attached", "replaced", "gone"} {
		t.Run(copyLeg, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				r, apps, left, _, done := exclusionPair(t, nil, false, [2]time.Duration{20 * time.Millisecond, 20 * time.Millisecond})
				defer done()
				warm := auditStream(3, 16<<10)
				sent := flowSend(apps[0], warm, false)
				got := make([]byte, len(warm))
				if _, err := io.ReadFull(apps[1], got); err != nil || !bytes.Equal(got, warm) {
					t.Fatalf("warm-up: %v", err)
				}
				<-sent
				// Data held on the legs, so that a mapping stays unacknowledged.
				for _, leg := range r.legs {
					for _, link := range leg.links {
						link.setSilent(true)
					}
				}
				flowSend(apps[0], auditStream(4, 4<<10), false)
				time.Sleep(50 * time.Millisecond)
				left.stateMu.Lock()
				defer left.stateMu.Unlock()
				if left.mappingHead >= len(left.mappings) {
					t.Fatal("no mapping in flight")
				}
				mapping := &left.mappings[left.mappingHead]
				leg0, leg1 := left.getLeg(0), left.getLeg(1)
				// Its own leg failed: no leg holds the id it maps to.
				mapping.path = maxLegs - 1
				mapping.repaired(leg0, time.Now().Add(-300*time.Millisecond))
				switch copyLeg {
				case "replaced":
					mapping.repairGen--
				case "gone":
					mapping.repairPath = maxLegs - 1
				}
				leg0.path.SRTT, leg0.path.RTTVar = time.Second, 50*time.Millisecond
				leg1.path.SRTT, leg1.path.RTTVar, leg1.path.Stale = 50*time.Millisecond, 10*time.Millisecond, false
				// leg1 is the target: leg0 is busy.
				busy := leg0.busy
				leg0.busy, leg1.busy = true, false
				defer func() { leg0.busy = busy }()
				repaired, err := left.repairMappingsLocked(time.Now())
				if err != nil {
					t.Fatal(err)
				}
				if want := copyLeg != "attached"; repaired != want {
					t.Fatalf("copy leg %s: repaired %v, want %v", copyLeg, repaired, want)
				}
			})
		})
	}
}
