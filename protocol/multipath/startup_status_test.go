package multipath

import (
	"context"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// TCP and UDP health are separate: a leg without UDP replies still carries
// TCP sessions, and UDP still finds the legs that answer.
func TestRecoveryTCPAndUDPHealthSeparate(t *testing.T) {
	now := time.Now()
	delay := 30 * time.Second
	var tcp, udp [maxLegs]recoveryHealth
	for id := range tcp {
		tcp[id].last = now
		tcp[id].refresh(now, 5*time.Second, delay)
	}
	udp[1].last = now
	udp[1].refresh(now, 5*time.Second, delay)
	udp[0].refresh(now, 5*time.Second, delay)
	if healthMask(&tcp, 2, now, delay, 0) != 3 || healthMask(&udp, 2, now, delay, 0) != 2 {
		t.Fatal("a leg without UDP replies must still carry TCP")
	}
	// The first health is not a recovery: no hold applies.
	if !tcp[0].usable(now, delay) {
		t.Fatal("first health waits for a hold")
	}
}

// The status page reports each flow's state per direction, and a global
// list of the fastest flows.
func TestStatusFlowStates(t *testing.T) {
	cfg := testCoreConfig()
	cfg.Memory = newMemoryBudget(64<<20, false)
	cfg.SmallRate = 1 << 20
	left, _ := newCore(context.Background(), cfg)
	right, _ := newCore(context.Background(), cfg)
	defer left.Close()
	defer right.Close()
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, a, b)
	}
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{cfg: cfg, legTags: [maxLegs]string{"a", "b"},
		policy: sessionPolicy{Upload: directionPolicy{FullMask: 1, SmallMask: 2}, Download: directionPolicy{FullMask: 3}}})
	status.addSession([16]byte{1}, "example.com:443", left)
	now := time.Now()
	left.handlePeerSenderStatus(senderStatus{Sequence: 1, DataMode: dataModeBulk, LegCopyTX: [maxLegs]uint64{0, 4096}}, now)
	doc := status.buildDocument(now)
	logical := doc.Node.Logical
	if logical.UploadStates["small"] != 1 || logical.DownloadStates["bulk"] != 1 || logical.State != "bulk" {
		t.Fatalf("states: %+v", logical)
	}
	if logical.CopyCumulative.RXBytes != 4096 || doc.Node.Legs[1].CopyCumulative.RXBytes != 4096 {
		t.Fatal("server copies are not reported")
	}
	if doc.Node.Legs[0].UploadMode != "all" || doc.Node.Legs[1].UploadMode != "small" || doc.Node.Legs[1].DownloadMode != "all" || doc.Node.Legs[1].OnDemand {
		t.Fatalf("leg modes: %+v", doc.Node.Legs[1])
	}
	left.ingressBytes.Add(1 << 20)
	left.legCounters[0].txBytes.Add(1 << 20)
	doc = status.buildDocument(now.Add(time.Second))
	flows := doc.Node.Logical.TopFlows
	if len(flows) != 1 || flows[0].UploadState != "small" || flows[0].DownloadState != "bulk" || flows[0].Legs[0].TXBytesPS == 0 || !flows[0].LegsPresent[1] {
		t.Fatalf("top flows: %+v", flows)
	}
	doc = status.buildDocument(now.Add(senderStatusFresh + time.Second))
	if doc.Node.Logical.DownloadStates["unknown"] != 1 {
		t.Fatal("stale telemetry treated as fresh")
	}
}

// Health reporting counts the loss of a healthy path and splits time
// between healthy and unhealthy; the startup wait is unhealthy time but no
// loss.
func TestRecoveryHealthReportsOutages(t *testing.T) {
	const timeout, delay = 5 * time.Second, 30 * time.Second
	start := time.Now()
	at := func(d time.Duration) time.Time { return start.Add(d) }
	var health [maxLegs]recoveryHealth
	h := &health[0]
	if h.refresh(start, timeout, delay) != healthUnchanged {
		t.Fatal("startup without replies is not a loss")
	}
	h.last = at(time.Second)
	if h.refresh(at(time.Second), timeout, delay) != healthUnchanged || !h.healthy {
		t.Fatal("first health is not a recovery")
	}
	h.last = at(3 * time.Second)
	if h.refresh(at(9*time.Second), timeout, delay) != healthLost {
		t.Fatal("a stale reply did not end health")
	}
	if h.unavailableCount != 1 || h.age(at(9*time.Second)) != "6s ago" {
		t.Fatalf("loss: count=%d age=%q", h.unavailableCount, h.age(at(9*time.Second)))
	}
	if h.refresh(at(10*time.Second), timeout, delay) != healthUnchanged || h.unavailableCount != 1 {
		t.Fatal("an ongoing loss was counted again")
	}
	h.last = at(11 * time.Second)
	if h.refresh(at(11*time.Second), timeout, delay) != healthRecovered {
		t.Fatal("recovery was not reported")
	}
	r := &recoveryClient{health: health, o: &Outbound{tags: []string{"a", "b"}}}
	r.udpHealth[0].last = at(12 * time.Second)
	path := r.snapshot(at(13 * time.Second)).Paths[0]
	want := recoveryPathStatus{
		Healthy: true, TCPAgeMS: 2000, UDPAgeMS: 1000, StableMS: 2000,
		HealthyTotalMS: 10000, UnhealthyTotalMS: 3000, UnavailableCount: 1,
		LastUnavailableAge: 4000, LastOutageMS: 2000,
		DatagramLossOut: -1, DatagramLossProbe: -1, // no datagrams counted
	}
	if path != want {
		t.Fatalf("path status\n got %+v\nwant %+v", path, want)
	}
	if health[1].unavailableCount != 0 || r.snapshot(at(13 * time.Second)).Paths[1].LastUnavailableAge != -1 {
		t.Fatal("an unused path reported a loss")
	}
}
