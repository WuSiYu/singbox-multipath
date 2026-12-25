package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/netip"
	"testing"
	"time"

	"github.com/sagernet/sing-box/common/listener"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/buf"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

func TestRecoveryDurations(t *testing.T) {
	timeout, delay, err := recoveryDurations(0, 0)
	if err != nil || timeout != 5*time.Second || delay != 30*time.Second {
		t.Fatalf("defaults: %s %s %v", timeout, delay, err)
	}
	timeout, delay, err = recoveryDurations(7*time.Second, 45*time.Second)
	if err != nil || timeout != 7*time.Second || delay != 45*time.Second {
		t.Fatalf("overrides: %s %s %v", timeout, delay, err)
	}
	for _, pair := range [][2]time.Duration{{-1, 0}, {time.Millisecond, 0}, {6 * time.Minute, 0}, {0, -1}, {0, time.Millisecond}, {0, 2 * time.Hour}} {
		if _, _, err := recoveryDurations(pair[0], pair[1]); err == nil {
			t.Fatalf("accepted invalid durations: %v", pair)
		}
	}
}

func TestRecoveryHealthAndHold(t *testing.T) {
	now := time.Now()
	delay := 30 * time.Second
	var health [maxLegs]recoveryHealth
	for id := range health {
		health[id] = recoveryHealth{last: now}
		health[id].refresh(now, 5*time.Second, delay)
	}
	if got := healthMask(&health, 3, now, delay, 0); got != 7 {
		t.Fatalf("mask %03b", got)
	}
	later := now.Add(5 * time.Second)
	health[0].refresh(later, 5*time.Second, delay)
	health[1].last = later
	health[1].refresh(later, 5*time.Second, delay)
	if got := healthMask(&health, 2, later, delay, 3); got != 2 {
		t.Fatalf("mask %03b", got)
	}
	recovered := now.Add(6 * time.Second)
	health[0].last = recovered
	health[0].refresh(recovered, 5*time.Second, delay)
	// An isolated failure holds the return for three seconds, not the full
	// failback_delay, so a short blip does not cost half a minute.
	if got := healthMask(&health, 2, recovered.Add(2*time.Second), delay, 2); got != 2 {
		t.Fatal("early failback", got)
	}
	if got := healthMask(&health, 2, recovered.Add(3*time.Second), delay, 2); got != 3 {
		t.Fatal("missing failback", got)
	}
	// One missed probe does not restart the hold period.
	health[0].refresh(recovered.Add(3*time.Second), 5*time.Second, delay)
	if health[0].since != recovered {
		t.Fatal("hold restarted after a missed probe")
	}
	health[1].healthy = false
	if got := healthMask(&health, 2, recovered.Add(time.Second), delay, 3); got != 1 {
		t.Fatal("held back the only available path", got)
	}
}

// Both legs fail together and come back half a second apart: each is
// allowed as it comes back, as the only healthy ones, and the later one is
// not taken out again when the earlier one's hold ends first. A leg that
// fails again is.
func TestRecoveryHoldKeepsAllowedLeg(t *testing.T) {
	now := time.Now()
	delay := 30 * time.Second
	timeout := 5 * time.Second
	var health [maxLegs]recoveryHealth
	for id := range 2 {
		health[id] = recoveryHealth{last: now}
		health[id].refresh(now, timeout, delay)
	}
	down := now.Add(6 * time.Second)
	for id := range 2 {
		health[id].refresh(down, timeout, delay)
	}
	mask := healthMask(&health, 2, down, delay, 3)
	if mask != 0 {
		t.Fatalf("both down: mask %02b", mask)
	}
	back := [2]time.Time{down.Add(time.Second), down.Add(1500 * time.Millisecond)}
	for id, at := range back {
		health[id].last = at
		health[id].refresh(at, timeout, delay)
		mask = healthMask(&health, 2, at, delay, mask)
	}
	if mask != 3 {
		t.Fatalf("both back: mask %02b", mask)
	}
	// leg0's hold ends before leg1's.
	for _, at := range []time.Time{back[0].Add(3 * time.Second), back[1].Add(3 * time.Second)} {
		health[0].last, health[1].last = at, at
		mask = healthMask(&health, 2, at, delay, mask)
		if mask != 3 {
			t.Fatalf("%v after leg0 came back: mask %02b", at.Sub(back[0]), mask)
		}
	}
	health[1].healthy = false
	if mask = healthMask(&health, 2, back[1].Add(4*time.Second), delay, mask); mask != 1 {
		t.Fatalf("leg1 failed again: mask %02b", mask)
	}
}

func TestRecoveryUDPChoice(t *testing.T) {
	modes := []legMode{legModeAll, legModeAll, legModeBackup}
	mode := func(id byte) legMode { return modes[id] }
	now := time.Now()
	var u udpChoice
	rtt := [maxLegs]time.Duration{50 * time.Millisecond, 40 * time.Millisecond, 10 * time.Millisecond}
	if got := u.update(7, mode, rtt, now); got != 1 {
		t.Fatalf("the fastest leg carrying all flows, not the backup: %d", got)
	}
	rtt[0] = 20 * time.Millisecond
	if got := u.update(7, mode, rtt, now); got != 1 {
		t.Fatal("switched without hold")
	}
	if got := u.update(7, mode, rtt, now.Add(udpSwitchAfter)); got != 0 {
		t.Fatal("a fifth faster leg must win after the hold")
	}
	rtt[1] = 18 * time.Millisecond // not a fifth faster
	if got := u.update(7, mode, rtt, now.Add(2*udpSwitchAfter)); got != 0 {
		t.Fatal("switched for a small gain")
	}
	if got := u.update(6, mode, rtt, now.Add(2*udpSwitchAfter)); got != 1 {
		t.Fatal("an unusable leg must be left at once")
	}
	if got := u.update(4, mode, rtt, now.Add(2*udpSwitchAfter)); got != 2 {
		t.Fatal("the backup takes over when nothing else is left")
	}
	if got := u.update(5, mode, rtt, now.Add(2*udpSwitchAfter)); got != 0 {
		t.Fatal("a leg carrying all flows replaces the backup at once")
	}
}

func TestRecoveryFailbackHoldBacksOff(t *testing.T) {
	now := time.Now()
	h := recoveryHealth{last: now}
	h.refresh(now, 5*time.Second, 30*time.Second)
	var holds []time.Duration
	for flap := 0; flap < 5; flap++ {
		down := now.Add(time.Duration(flap*10+6) * time.Second)
		h.refresh(down, 5*time.Second, 30*time.Second)
		up := down.Add(time.Second)
		h.last = up
		h.refresh(up, 5*time.Second, 30*time.Second)
		holds = append(holds, h.hold(30*time.Second))
	}
	want := []time.Duration{3 * time.Second, 6 * time.Second, 12 * time.Second, 24 * time.Second, 30 * time.Second}
	for i := range want {
		if holds[i] != want[i] {
			t.Fatalf("holds %v, want %v", holds, want)
		}
	}
	// A path that stayed healthy for the whole failback window starts over.
	later := now.Add(10 * time.Minute)
	h.refresh(later, 5*time.Second, 30*time.Second)
	if h.hold(30*time.Second) != 3*time.Second {
		t.Fatal("hold did not reset after a quiet window")
	}
}

func TestRecoveryUDPFragments(t *testing.T) {
	for _, size := range []int{0, 1, 900, 901, 8192, 65507} {
		budget := newMemoryBudget(8<<20, false)
		var packets []recoveryDatagram
		c, err := newRecoveryPacketConn([16]byte{1}, budget, func(d recoveryDatagram) error {
			wire, e := d.encode()
			if e != nil {
				return e
			}
			decoded, e := decodeRecoveryDatagram(wire)
			packets = append(packets, decoded)
			return e
		}, nil)
		if err != nil {
			t.Fatal(err)
		}
		p := bytes.Repeat([]byte{byte(size)}, size)
		if n, e := c.WriteTo(p, M.ParseSocksaddr("127.0.0.1:53")); e != nil || n != size {
			t.Fatalf("%d: %d %v", size, n, e)
		}
		for j := len(packets) - 1; j >= 0; j-- {
			c.deliver(packets[j], time.Now())
			c.deliver(packets[j], time.Now())
		}
		c.SetReadDeadline(time.Now().Add(time.Second))
		got := make([]byte, 65535)
		n, _, err := c.ReadFrom(got)
		if err != nil || !bytes.Equal(got[:n], p) {
			t.Fatalf("%d: payload corrupted n=%d %v", size, n, err)
		}
		c.Close()
		if s := budget.snapshot(); s.UsedBytes != s.CachedBytes {
			t.Fatalf("budget leak %+v", s)
		}
	}
}

func TestRecoveryPrimaryLossAndRejoin(t *testing.T) {
	for _, aggregate := range []bool{false, true} {
		cfg := testCoreConfig()
		if !aggregate {
			cfg.FullMask = 1 // leg1 is a backup
		}
		policy := &recoveryPolicy{}
		policy.update(recoveryState{epoch: 1, mask: 3})
		cfg.Recovery = policy
		cfg.Memory = newMemoryBudget(32<<20, false)
		a, appA := newCore(context.Background(), cfg)
		cfg.Memory = newMemoryBudget(32<<20, false)
		b, appB := newCore(context.Background(), cfg)
		t.Cleanup(func() { a.Close(); b.Close() })
		var paths [2]net.Conn
		for id := byte(0); id < 2; id++ {
			left, right := net.Pipe()
			paths[id] = left
			connectTestLeg(t, a, b, id, left, right)
		}
		if aggregate {
			a.enterBulk(activationInfo{Reason: activationReasonQueue})
			b.enterBulk(activationInfo{Reason: activationReasonQueue})
		}
		payload := bytes.Repeat([]byte("bidirectional-recovery-data-"), 128*1024)
		appA.SetDeadline(time.Now().Add(10 * time.Second))
		appB.SetDeadline(time.Now().Add(10 * time.Second))
		results := make(chan error, 4)
		for _, pair := range [][2]net.Conn{{appA, appB}, {appB, appA}} {
			go func(c net.Conn) {
				_, err := c.Write(payload)
				if err == nil {
					err = c.(interface{ CloseWrite() error }).CloseWrite()
				}
				results <- err
			}(pair[0])
			go func(c net.Conn) {
				got, err := io.ReadAll(c)
				if err == nil && !bytes.Equal(got, payload) {
					err = io.ErrUnexpectedEOF
				}
				results <- err
			}(pair[1])
		}
		paths[0].Close()
		for range 4 {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if a.isDone() || b.isDone() {
			t.Fatal("leg failure closed logical stream")
		}
		left, right := net.Pipe()
		deadline := time.Now().Add(time.Second)
		for a.reserveLeg(0) != nil {
			if time.Now().After(deadline) {
				t.Fatal("leg0 cannot rejoin")
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := a.commitLeg(0, left, nil); err != nil {
			t.Fatal(err)
		}
		for b.reserveLeg(0) != nil {
			if time.Now().After(deadline) {
				t.Fatal("peer leg0 cannot rejoin")
			}
			time.Sleep(time.Millisecond)
		}
		if _, err := b.commitLeg(0, right, nil); err != nil {
			t.Fatal(err)
		}
		a.Close()
		b.Close()
	}
}

// allowed_ips filters the recovery UDP relay as well as TCP legs: a datagram
// from elsewhere never reaches its recovery group, even with a valid group ID.
func TestAllowedIPsFilterRecoveryUDP(t *testing.T) {
	id := [16]byte{9}
	i := &Inbound{
		allowedIPs:     []netip.Prefix{netip.MustParsePrefix("198.51.100.0/24")},
		recoveryGroups: make(map[[16]byte]*recoveryServerGroup),
	}
	g := &recoveryServerGroup{i: i, id: id, packets: make(map[[16]byte]*recoveryPacketConn), closedPackets: make(map[[16]byte]time.Time), closedTCP: make(map[[16]byte]time.Time)}
	i.recoveryGroups[id] = g
	datagram, err := recoveryDatagram{kind: recoveryUDPClose, group: id, session: [16]byte{1}}.encode()
	if err != nil {
		t.Fatal(err)
	}
	i.NewPacket(buf.As(append([]byte(nil), datagram...)), M.ParseSocksaddr("203.0.113.7:4000"))
	if !g.lastSeen.IsZero() {
		t.Fatal("datagram from outside allowed_ips reached its recovery group")
	}
	i.NewPacket(buf.As(append([]byte(nil), datagram...)), M.ParseSocksaddr("198.51.100.7:4000"))
	if g.lastSeen.IsZero() {
		t.Fatal("datagram from an allowed source was dropped")
	}
}

// allowed_ips accepts single addresses as well as prefixes.
func TestAllowedIPsAcceptSingleAddresses(t *testing.T) {
	var options option.MultipathInboundOptions
	if err := json.Unmarshal([]byte(`{"allowed_ips":["192.0.2.1","2001:db8::1","198.51.100.0/24"]}`), &options); err != nil {
		t.Fatal(err)
	}
	prefixes := allowedPrefixes(options.AllowedIPs)
	want := []netip.Prefix{netip.MustParsePrefix("192.0.2.1/32"), netip.MustParsePrefix("2001:db8::1/128"), netip.MustParsePrefix("198.51.100.0/24")}
	if len(prefixes) != len(want) {
		t.Fatalf("parsed %v", prefixes)
	}
	for index := range want {
		if prefixes[index] != want[index] {
			t.Fatalf("parsed %v, want %v", prefixes, want)
		}
	}
}

type blockingConn struct {
	net.Conn
	release chan struct{}
}

func (c blockingConn) Write(p []byte) (int, error)      { <-c.release; return len(p), nil }
func (c blockingConn) SetWriteDeadline(time.Time) error { return nil }

type recordingConn struct {
	net.Conn
	writes chan []byte
}

func (c recordingConn) Write(p []byte) (int, error) {
	c.writes <- append([]byte(nil), p...)
	return len(p), nil
}
func (c recordingConn) SetWriteDeadline(time.Time) error { return nil }

// A small association's copy on one leg goes out while another leg's child
// transport blocks; that leg's queue drops what does not fit. A bulk
// association still writes through to its leg.
func TestRecoverySmallAssociationCopiesDoNotWait(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &recoveryClient{o: &Outbound{}, ctx: ctx, cancel: cancel, timeout: time.Second}
	r.policy.update(recoveryState{epoch: 1, mask: 3, udpMask: 3, udp: 0, udpDown: 0})
	release := make(chan struct{})
	defer close(release)
	writes := make(chan []byte, 2*outQueue)
	r.udp[0] = blockingConn{release: release}
	r.udp[1] = recordingConn{writes: writes}
	for id := byte(0); id < 2; id++ {
		r.out[id] = make(chan recoveryOut, outQueue)
		go r.runOut(id)
	}
	small := newDuplicateBudget(1<<20, false)
	d := recoveryDatagram{kind: recoveryUDPData, session: [16]byte{1}, seq: 1, total: 4, address: M.ParseSocksaddr("192.0.2.1:7"), data: []byte("ping")}
	if err := r.sendAssociation(d, small, 3); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-writes:
		if got, err := decodeRecoveryDatagram(p); err != nil || got.leg != 1 || string(got.data) != "ping" {
			t.Fatalf("copy on leg1: %+v %v", got, err)
		}
	case <-time.After(time.Second):
		t.Fatal("the copy on leg1 waited for the blocked leg0")
	}
	for seq := uint64(2); seq < outQueue+10; seq++ {
		d.seq = seq
		_ = r.sendAssociation(d, small, 3)
	}
	// leg0 holds one datagram in its blocked write and outQueue queued; the
	// rest is dropped. leg1 drains its queue meanwhile.
	if drops := r.outDrops[0].Load(); drops < 8 {
		t.Fatalf("the blocked leg dropped %d datagrams", drops)
	}
	// Bulk (no small budget): one leg, written through.
	// Bulk (no small budget): one leg, written through before returning;
	// leg1's queue may still be flushing earlier copies meanwhile.
	r.policy.update(recoveryState{epoch: 2, mask: 3, udpMask: 3, udp: 1, udpDown: 1})
	d.seq = 1000
	if err := r.sendAssociation(d, nil, 3); err != nil {
		t.Fatal(err)
	}
	for {
		select {
		case p := <-writes:
			if got, _ := decodeRecoveryDatagram(p); got.seq == 1000 {
				return
			}
		default:
			t.Fatal("a bulk datagram was not written through")
		}
	}
}

// Challenges and closes go ahead of a leg's full copy queue: a small
// association that outruns the leg must not starve its health check.
func TestRecoveryChallengesBypassFullQueue(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	r := &recoveryClient{o: &Outbound{}, ctx: ctx, cancel: cancel, timeout: time.Second}
	writes := make(chan []byte, outQueue+4)
	r.udp[0] = recordingConn{writes: writes}
	r.out[0] = make(chan recoveryOut, outQueue)
	r.outLow[0] = make(chan recoveryOut, outLowQueue)
	r.ctl[0] = make(chan recoveryOut, ctlQueue)
	data := recoveryDatagram{kind: recoveryUDPData, session: [16]byte{1}, total: 4, address: M.ParseSocksaddr("192.0.2.1:7"), data: []byte("data")}
	for seq := uint64(1); r.queueOn(0, recoveryDatagram{kind: data.kind, session: data.session, seq: seq, total: data.total, address: data.address, data: data.data}, true); seq++ {
	}
	if !r.queueControl(0, recoveryDatagram{kind: recoveryUDPPing, seq: 99}) {
		t.Fatal("challenge dropped behind a full copy queue")
	}
	go r.runOut(0)
	first, err := decodeRecoveryDatagram(<-writes)
	if err != nil {
		t.Fatal(err)
	}
	if first.kind != recoveryUDPPing || first.seq != 99 {
		t.Fatalf("first datagram kind %d seq %d, want the challenge", first.kind, first.seq)
	}
}

// A recreated association numbers from the wall clock: after the clock went
// back its replies are far below the receiver's window and start it over,
// while an old datagram just below the window is still a duplicate.
func TestRecoveryUDPSequenceRestart(t *testing.T) {
	budget := newMemoryBudget(8<<20, false)
	var sent []recoveryDatagram
	c, err := newRecoveryPacketConn([16]byte{1}, budget, func(d recoveryDatagram) error {
		sent = append(sent, d)
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.WriteTo([]byte("x"), M.ParseSocksaddr("127.0.0.1:53")); err != nil || len(sent) != 1 {
		t.Fatal(err)
	}
	read := func(seq uint64) bool {
		d := sent[0]
		d.seq = seq
		c.deliver(d, time.Now())
		_ = c.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
		_, _, err := c.ReadFrom(make([]byte, 16))
		return err == nil
	}
	const high = 1 << 60
	if !read(high) {
		t.Fatal("first datagram not delivered")
	}
	if read(high - 200) {
		t.Fatal("a datagram below the window was delivered")
	}
	if !read(high - 1<<40) {
		t.Fatal("a recreated association's datagram was discarded")
	}
	if !read(high - 1<<40 + 1) {
		t.Fatal("the window did not start over")
	}
}

func TestRecoveryUDPChallengeAuth(t *testing.T) {
	now := time.Unix(1_750_000_000, 0)
	group := [16]byte{0xaa, 0xbb, 0xcc, 0xdd}
	state := recoveryState{epoch: 3, mask: 3, udp: 0, udpMask: 3, udpDown: 1}
	ping := recoveryDatagram{kind: recoveryUDPPing, leg: 0, group: group, state: state, seq: 100}

	signed, err := ping.encodeAuthenticated("correct-psk", now)
	if err != nil {
		t.Fatal(err)
	}
	if len(signed) != recoveryUDPHeader+recoveryUDPAuthSize {
		t.Fatalf("signed ping size = %d, want %d", len(signed), recoveryUDPHeader+recoveryUDPAuthSize)
	}
	if !verifyRecoveryUDPAuth(signed, "correct-psk", now.Add(time.Minute), true) {
		t.Fatal("valid signed ping rejected")
	}
	if verifyRecoveryUDPAuth(signed, "wrong-psk", now, true) {
		t.Fatal("wrong PSK accepted")
	}
	if verifyRecoveryUDPAuth(signed, "correct-psk", now.Add(helloAuthSkew+time.Second), true) ||
		verifyRecoveryUDPAuth(signed, "correct-psk", now.Add(-helloAuthSkew-time.Second), true) {
		t.Fatal("ping outside clock skew accepted")
	}
	for _, flip := range []int{4, 5, 6, 45, 55, 63, 64, len(signed) - 1} {
		tampered := append([]byte(nil), signed...)
		tampered[flip] ^= 1
		if verifyRecoveryUDPAuth(tampered, "correct-psk", now, true) {
			t.Fatalf("tampered byte %d accepted", flip)
		}
	}

	// End-to-end Inbound.NewPacket source-binding protection when psk is set.
	budget := newMemoryBudget(16<<20, false)
	inConn, err := net.ListenUDP("udp", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 0})
	if err != nil {
		t.Fatal(err)
	}
	defer inConn.Close()
	loopback := badoption.Addr(netip.MustParseAddr("127.0.0.1"))
	in := &Inbound{
		cfg:            coreConfig{Memory: budget},
		psk:            "correct-psk",
		clock:          func() time.Time { return now },
		sessions:       make(map[[16]byte]*serverSession),
		recoveryGroups: make(map[[16]byte]*recoveryServerGroup),
	}
	in.listener = listener.New(listener.Options{
		Context:       context.Background(),
		Logger:        log.NewNOPFactory().Logger(),
		Network:       []string{N.NetworkUDP},
		Listen:        option.ListenOptions{Listen: &loopback},
		PacketHandler: in,
	})
	if err = in.listener.Start(); err != nil {
		t.Fatal(err)
	}
	defer in.listener.Close()
	g := &recoveryServerGroup{
		i:             in,
		id:            group,
		packets:       make(map[[16]byte]*recoveryPacketConn),
		closedPackets: make(map[[16]byte]time.Time),
		closedTCP:     make(map[[16]byte]time.Time),
		lease:         2 * time.Minute,
	}
	g.policy.update(recoveryState{epoch: 1, mask: 3, udpMask: 3})
	in.recoveryGroups[group] = g

	legitSource := M.ParseSocksaddr(inConn.LocalAddr().String())
	attackerSource := M.SocksaddrFrom(netip.MustParseAddr("198.51.100.99"), 44444)

	// Attacker knowing Group ID tries unsigned, wrong-PSK and expired UDPPing
	// with huge seq and malicious recoveryState.
	malicious := recoveryDatagram{
		kind:  recoveryUDPPing,
		leg:   0,
		group: group,
		state: recoveryState{epoch: 999, mask: 1, udp: 0, udpMask: 1, udpDown: 0},
		seq:   ^uint64(0),
	}
	unsignedRaw, err := malicious.encode()
	if err != nil {
		t.Fatal(err)
	}
	wrongPSKRaw, err := malicious.encodeAuthenticated("wrong-psk", now)
	if err != nil {
		t.Fatal(err)
	}
	expiredRaw, err := malicious.encodeAuthenticated("correct-psk", now.Add(-helloAuthSkew-10*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for _, pkt := range [][]byte{unsignedRaw, wrongPSKRaw, expiredRaw} {
		in.NewPacket(buf.As(append([]byte(nil), pkt...)), attackerSource)
	}
	g.mu.Lock()
	if g.sources[0].IsValid() || g.sourceSequence[0] != 0 || !g.lastSeen.IsZero() {
		g.mu.Unlock()
		t.Fatalf("forged UDPPing mutated server group state: source=%v seq=%d lastSeen=%v", g.sources[0], g.sourceSequence[0], g.lastSeen)
	}
	g.mu.Unlock()
	if g.policy.snapshot().epoch != 1 {
		t.Fatalf("forged UDPPing mutated group policy: %+v", g.policy.snapshot())
	}

	// Legitimate client UDPPing binds g.sources[0], and a forged high-seq
	// UDPPing still cannot hijack it afterwards.
	in.NewPacket(buf.As(append([]byte(nil), signed...)), legitSource)
	in.NewPacket(buf.As(append([]byte(nil), wrongPSKRaw...)), attackerSource)
	g.mu.Lock()
	boundSource, boundSeq := g.sources[0], g.sourceSequence[0]
	g.mu.Unlock()
	if boundSource != legitSource || boundSeq != 100 {
		t.Fatalf("source binding = (%v, %d), want (%v, 100)", boundSource, boundSeq, legitSource)
	}
	pongBuf := make([]byte, 256)
	_ = inConn.SetReadDeadline(time.Now().Add(time.Second))
	n, err := inConn.Read(pongBuf)
	if err != nil {
		t.Fatal(err)
	}
	pongRaw := pongBuf[:n]
	pong, err := decodeRecoveryDatagram(pongRaw)
	if err != nil || pong.kind != recoveryUDPPong || pong.seq != 100 || !verifyRecoveryUDPAuth(pongRaw, "correct-psk", now, false) || verifyRecoveryUDPAuth(pongRaw, "wrong-psk", now, false) {
		t.Fatalf("invalid authenticated UDPPong: %+v err=%v", pong, err)
	}

	// Legitimate NAT rebind with higher seq and valid PSK updates source.
	rebindSource := M.SocksaddrFrom(netip.MustParseAddr("127.0.0.1"), legitSource.Port+1)
	rebindPing := ping
	rebindPing.seq = 101
	rebindRaw, err := rebindPing.encodeAuthenticated("correct-psk", now)
	if err != nil {
		t.Fatal(err)
	}
	in.NewPacket(buf.As(rebindRaw), rebindSource)
	g.mu.Lock()
	boundSource, boundSeq = g.sources[0], g.sourceSequence[0]
	g.mu.Unlock()
	if boundSource != rebindSource || boundSeq != 101 {
		t.Fatalf("NAT rebind = (%v, %d), want (%v, 101)", boundSource, boundSeq, rebindSource)
	}
}
