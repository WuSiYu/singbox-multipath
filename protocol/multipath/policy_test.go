package multipath

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	M "github.com/sagernet/sing/common/metadata"
)

func TestPolicyHelloRoundTrip(t *testing.T) {
	p := sessionPolicy{
		Upload:   directionPolicy{FullMask: 1, SmallMask: 2, QueueFrames: 16, SmallBytesPS: 3_000_000, SendBufferBytes: 1 << 20, ReceiveWindowBytes: 2 << 20},
		Download: directionPolicy{FullMask: 3, BulkFallback: true, QueueFrames: 64, SmallBytesPS: 125000, SendBufferBytes: 4 << 20, ReceiveWindowBytes: 8 << 20, PathStallTimeoutMin: 300 * time.Millisecond},
	}
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	expected := helloMessage{FrameSize: 16384, Destination: "example.com:443", Policy: p, Recovery: true, Group: [16]byte{9},
		RecoveryState: recoveryState{epoch: 7, mask: 5, udpMask: 4, udp: 2, udpDown: 0}}
	done := make(chan error, 1)
	go func() { done <- writeHello(a, expected) }()
	actual, err := readHello(b)
	if err != nil {
		t.Fatal(err)
	}
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	if actual != expected {
		t.Fatalf("policy round trip mismatch: %+v", actual)
	}
}

func TestPolicyLegModes(t *testing.T) {
	p := directionPolicy{FullMask: 1, SmallMask: 2}
	if p.mode(0) != legModeAll || p.mode(1) != legModeSmall || p.mode(2) != legModeBackup || p.activeMask() != 3 {
		t.Fatalf("modes %v %v %v", p.mode(0), p.mode(1), p.mode(2))
	}
	if (directionPolicy{}).mode(2) != legModeAll || (directionPolicy{}).activeMask() != 7 {
		t.Fatal("zero masks must mean every leg carries all flows")
	}
	for _, bad := range []directionPolicy{{SmallMask: 1}, {FullMask: 1, SmallMask: 1}, {FullMask: 8}} {
		if err := bad.validate(32 << 10); err == nil {
			t.Fatalf("invalid modes accepted: %+v", bad)
		}
	}
	cfg, err := configForPolicy(newMemoryBudget(64<<20, false), 32<<10, directionPolicy{FullMask: 4, SmallMask: 1, SmallBytesPS: 1000, BulkFallback: true}, directionPolicy{FullMask: 2})
	if err != nil || cfg.FullMask != 4 || cfg.SmallMask != 1 || cfg.PeerMask != 2 || cfg.SmallRate != 1000 || !cfg.BulkFallback {
		t.Fatalf("config: %v %+v", err, cfg)
	}
}

func TestPolicyDigestMismatchRejected(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	message := helloMessage{FrameSize: 65536, Destination: "example.com:443"}
	message.Policy.Download.BulkFallback = true
	done := make(chan error, 1)
	go func() {
		got, err := readHello(b)
		if err == nil {
			got.Policy.Download.BulkFallback = false
			err = writeHelloResponse(b, helloResponse{Status: helloStatusOK, FrameSize: got.FrameSize, PolicyDigest: got.Policy.digest()})
		}
		done <- err
	}()
	out := &Outbound{handshakeTimeout: time.Second}
	if err := out.clientHandshake(context.Background(), a, message); err == nil {
		t.Fatal("changed policy accepted")
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestJoinCannotChangeDirectionPolicy(t *testing.T) {
	original := helloMessage{Session: [16]byte{1}, LegID: 1, FrameSize: 65536, Destination: "example.com:443"}
	for _, change := range []func(*sessionPolicy){
		func(p *sessionPolicy) { p.Upload.SmallMask = 2; p.Upload.FullMask = 1 },
		func(p *sessionPolicy) { p.Download.BulkFallback = true },
		func(p *sessionPolicy) { p.Upload.ReceiveWindowBytes = 1 << 20 },
		func(p *sessionPolicy) { p.Download.QueueFrames = 64 },
	} {
		a, b := net.Pipe()
		_ = a.SetDeadline(time.Now().Add(time.Second))
		server := &Inbound{ctx: context.Background(), logger: log.NewNOPFactory().Logger(), handshakeTimeout: time.Second,
			sessions: map[[16]byte]*serverSession{original.Session: {frameSize: original.FrameSize, policy: original.Policy, destination: M.ParseSocksaddr(original.Destination)}},
		}
		done := make(chan struct{})
		go func() { server.NewConnection(context.Background(), b, adapter.InboundContext{}, nil); close(done) }()
		changed := original
		change(&changed.Policy)
		if err := writeHello(a, changed); err != nil {
			t.Fatal(err)
		}
		_, err := readHelloResponse(a)
		if reason, ok := helloRejectReasonFromError(err); !ok || reason != helloRejectSessionMismatch {
			t.Fatalf("join accepted changed policy: %v", err)
		}
		a.Close()
		b.Close()
		<-done
	}
}
