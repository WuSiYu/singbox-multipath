package multipath

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Randomised end-to-end sessions. Two cores are joined by two or three legs
// whose streams have latency and a bandwidth, stall, go silent, break and
// come back, and (with small_flow_datagrams) whose datagrams are lost,
// repeated, reordered or not queued. Each direction carries a mix of small
// requests, bulk transfers and pauses read by a reader of its own pace.
// Every byte must arrive in order, both directions must end within a
// deadline once the faults stop, and every goroutine must exit.
//
// Seeds: MP_CHAOS_SEED=s runs seed s only; MP_CHAOS_SEEDS=n runs seeds
// 1..n (default 6, skipped with -short); MP_CHAOS_FROM=f starts there.
// MP_CHAOS_LOG=1 logs every fault.

// chaosLink is one direction of a leg: its latency, bandwidth and faults.
type chaosLink struct {
	mu         sync.Mutex
	latency    time.Duration
	bytesPS    float64
	lastAt     time.Time
	stallUntil time.Time
	silent     bool
	wake       chan struct{} // closed when a silence ends
}

func (l *chaosLink) setSilent(silent bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.silent == silent {
		return
	}
	l.silent = silent
	if silent {
		l.wake = make(chan struct{})
	} else {
		close(l.wake)
	}
}

// chaosConn is one end of a leg: what is written to it reaches the other
// end after the link's serialisation and latency, unless the link stalls
// or is silent. A full send buffer blocks the writer, as a socket would.
type chaosConn struct {
	net.Conn // pipe end: reads, and the pump's delayed writes
	link     *chaosLink
	limit    int
	mu       sync.Mutex
	cond     *sync.Cond
	queue    []chaosChunk
	queued   int
	closed   bool
	done     chan struct{}
	once     sync.Once
}

type chaosChunk struct {
	data []byte
	at   time.Time
}

func newChaosConn(conn net.Conn, link *chaosLink, limit int) *chaosConn {
	c := &chaosConn{Conn: conn, link: link, limit: limit, done: make(chan struct{})}
	c.cond = sync.NewCond(&c.mu)
	go c.pump()
	return c
}

func (c *chaosConn) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for c.queued > 0 && c.queued+len(p) > c.limit && !c.closed {
		c.cond.Wait()
	}
	if c.closed {
		return 0, net.ErrClosed
	}
	now := time.Now()
	c.link.mu.Lock()
	start := now
	if c.link.lastAt.After(now) {
		start = c.link.lastAt
	}
	c.link.lastAt = start.Add(time.Duration(float64(len(p)) / c.link.bytesPS * float64(time.Second)))
	at := c.link.lastAt.Add(c.link.latency)
	c.link.mu.Unlock()
	c.queue = append(c.queue, chaosChunk{data: append([]byte(nil), p...), at: at})
	c.queued += len(p)
	c.cond.Broadcast()
	return len(p), nil
}

func (c *chaosConn) pump() {
	for {
		c.mu.Lock()
		for len(c.queue) == 0 && !c.closed {
			c.cond.Wait()
		}
		if c.closed {
			c.mu.Unlock()
			return
		}
		chunk := c.queue[0]
		c.mu.Unlock()
		for {
			c.link.mu.Lock()
			silent, wake, until := c.link.silent, c.link.wake, c.link.stallUntil
			c.link.mu.Unlock()
			if silent {
				select {
				case <-wake:
					continue
				case <-c.done:
					return
				}
			}
			if until.Before(chunk.at) {
				until = chunk.at
			}
			if wait := time.Until(until); wait > 0 {
				select {
				case <-time.After(wait):
					continue
				case <-c.done:
					return
				}
			}
			break
		}
		if _, err := c.Conn.Write(chunk.data); err != nil {
			c.Close()
			return
		}
		c.mu.Lock()
		c.queue = c.queue[1:]
		c.queued -= len(chunk.data)
		c.cond.Broadcast()
		c.mu.Unlock()
	}
}

func (c *chaosConn) Close() error {
	c.once.Do(func() {
		c.mu.Lock()
		c.closed = true
		c.cond.Broadcast()
		c.mu.Unlock()
		close(c.done)
	})
	return c.Conn.Close()
}

// chaosLeg is a leg between the two cores; up holds its live ends.
type chaosLeg struct {
	// attach serialises attaching and breaking the leg (attachLock). A
	// channel, not a mutex: attaching may wait for the leg's slot
	// (awaitLegSlot), and in a synctest bubble a goroutine blocked on a
	// mutex would keep the fake clock from advancing meanwhile.
	attach       chan struct{}
	id           uint8
	links        [2]*chaosLink // left→right, right→left
	conns        [2]*chaosConn
	udp          bool
	udpLoss      float64
	generation   int
	disconnected bool
}

type chaosRun struct {
	t      *testing.T
	rng    *rand.Rand
	rngMu  sync.Mutex
	mu     sync.Mutex
	legs   []*chaosLeg
	cores  [2]*mpCore
	events []string
	start  time.Time
	logAll bool
	stuck  string // a leg could not attach, and why
	// policy, when set, is the shared health check's verdict for both
	// sides, which faults then change (exclusionFault).
	policy *chaosPolicy
}

// chaosPolicy is a shared health check's verdict as the faults set it: the
// client's at once, the server's, which follows it, up to a second later
// (it learns each verdict from the client's next control request, packet or
// hello), so that the two sides disagree for a while.
type chaosPolicy struct {
	client, server *recoveryPolicy
	epoch          atomic.Uint64
	mu             sync.Mutex
	rng            *rand.Rand
}

func newChaosPolicy(seed uint64) *chaosPolicy {
	c := &chaosPolicy{client: &recoveryPolicy{}, server: &recoveryPolicy{}, rng: rand.New(rand.NewPCG(seed, 0x6c6167))}
	state := recoveryState{epoch: c.epoch.Add(1), mask: 1<<maxLegs - 1, udpMask: 1<<maxLegs - 1}
	c.client.update(state)
	c.server.update(state)
	return c
}

// set makes mask the legs the check allows. Late verdicts reaching the
// server out of order are dropped there by their epoch, as in production.
func (c *chaosPolicy) set(mask uint8) {
	state := recoveryState{epoch: c.epoch.Add(1), mask: mask, udpMask: 1<<maxLegs - 1}
	c.client.update(state)
	c.mu.Lock()
	lag := time.Duration(c.rng.IntN(1000)) * time.Millisecond
	c.mu.Unlock()
	time.AfterFunc(lag, func() { c.server.update(state) })
}

var chaosAttachInit sync.Mutex

func (l *chaosLeg) attachLock() {
	chaosAttachInit.Lock()
	if l.attach == nil {
		l.attach = make(chan struct{}, 1)
	}
	attach := l.attach
	chaosAttachInit.Unlock()
	attach <- struct{}{}
}

func (l *chaosLeg) attachUnlock() { <-l.attach }

func (r *chaosRun) intN(n int) int {
	r.rngMu.Lock()
	defer r.rngMu.Unlock()
	return r.rng.IntN(n)
}

func (r *chaosRun) float() float64 {
	r.rngMu.Lock()
	defer r.rngMu.Unlock()
	return r.rng.Float64()
}

func (r *chaosRun) duration(lo, hi time.Duration) time.Duration {
	return lo + time.Duration(r.float()*float64(hi-lo))
}

func (r *chaosRun) logf(format string, args ...any) {
	line := fmt.Sprintf("%8.3fs ", time.Since(r.start).Seconds()) + fmt.Sprintf(format, args...)
	r.mu.Lock()
	r.events = append(r.events, line)
	r.mu.Unlock()
	if r.logAll {
		r.t.Log(line)
	}
}

// connect attaches leg to both cores, retrying while a previous
// incarnation drains. It returns false once the run is over, or when the
// leg could not attach for 30 s.
func (r *chaosRun) connect(leg *chaosLeg, over <-chan struct{}) bool {
	giveUp := time.Now().Add(30 * time.Second)
	var lastErr error
	for {
		// Another reconnection of the same leg (a break during a silence)
		// may have attached it meanwhile.
		r.mu.Lock()
		attached := !leg.disconnected
		r.mu.Unlock()
		if attached {
			return true
		}
		if time.Now().After(giveUp) {
			r.logf("leg%d could not attach for 30 s: %v", leg.id, lastErr)
			r.mu.Lock()
			r.stuck = fmt.Sprintf("leg%d: %v", leg.id, lastErr)
			r.mu.Unlock()
			return false
		}
		select {
		case <-over:
			return false
		default:
		}
		leg.attachLock()
		r.mu.Lock()
		attached = !leg.disconnected
		r.mu.Unlock()
		if attached {
			leg.attachUnlock()
			return true
		}
		a, b := net.Pipe()
		left := newChaosConn(a, leg.links[0], 256<<10)
		right := newChaosConn(b, leg.links[1], 256<<10)
		_, err := r.cores[0].addLeg(leg.id, left, nil)
		if err != nil {
			lastErr = fmt.Errorf("left: %w", err)
		} else {
			_, err = r.cores[1].addLeg(leg.id, right, nil)
			if err != nil {
				lastErr = fmt.Errorf("right: %w", err)
			}
			if err == nil {
				r.mu.Lock()
				leg.conns = [2]*chaosConn{left, right}
				leg.generation++
				leg.disconnected = false
				r.mu.Unlock()
				leg.attachUnlock()
				r.logf("leg%d connected (incarnation %d)", leg.id, leg.generation)
				return true
			}
		}
		left.Close()
		right.Close()
		leg.attachUnlock()
		select {
		case <-over:
			return false
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func (r *chaosRun) disconnect(leg *chaosLeg) {
	leg.attachLock()
	defer leg.attachUnlock()
	r.mu.Lock()
	conns := leg.conns
	leg.disconnected = true
	r.mu.Unlock()
	for _, conn := range conns {
		if conn != nil {
			conn.Close()
		}
	}
}

// sendDatagram delivers a datagram of core side to the other core, maybe
// lost, repeated or late.
func (r *chaosRun) sendDatagram(side int, kind, legID byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
	if int(legID) >= len(r.legs) {
		return false
	}
	leg := r.legs[legID]
	r.mu.Lock()
	udp, loss := leg.udp, leg.udpLoss
	r.mu.Unlock()
	if r.float() < 0.02 {
		return false // the local queue is full
	}
	if !udp || r.float() < loss {
		return true
	}
	copies := 1
	if r.float() < 0.03 {
		copies = 2
	}
	link := leg.links[side]
	link.mu.Lock()
	latency := link.latency
	link.mu.Unlock()
	peer := r.cores[1-side]
	payload := append([]byte(nil), data...)
	for range copies {
		delay := latency + r.duration(0, latency/2+time.Millisecond)
		time.AfterFunc(delay, func() {
			switch kind {
			case recoveryUDPSegment:
				peer.receiveDatagram(legID, pn, seq, int(index), int(total), append([]byte(nil), payload...))
			case recoveryUDPParity:
				peer.receiveParity(legID, pn, seq, int(index), int(total), append([]byte(nil), payload...))
			case recoveryUDPAck:
				peer.receiveDatagramFeedback(append([]byte(nil), payload...))
			}
		})
	}
	return true
}

func (r *chaosRun) udpLegs() byte {
	r.mu.Lock()
	defer r.mu.Unlock()
	var mask byte
	for _, leg := range r.legs {
		if leg.udp {
			mask |= 1 << leg.id
		}
	}
	return mask
}

// faults injects faults until over closes, then heals every leg.
func (r *chaosRun) faults(over <-chan struct{}, maintain *sync.WaitGroup) {
	for {
		select {
		case <-over:
			return
		case <-time.After(r.duration(50*time.Millisecond, 700*time.Millisecond)):
		}
		if r.policy != nil && r.intN(5) == 0 {
			r.exclusionFault(over, maintain)
			continue
		}
		leg := r.legs[r.intN(len(r.legs))]
		dir := r.intN(2)
		switch kind := r.intN(10); {
		case kind < 3:
			d := r.duration(20*time.Millisecond, 1500*time.Millisecond)
			link := leg.links[dir]
			link.mu.Lock()
			link.stallUntil = time.Now().Add(d)
			link.mu.Unlock()
			r.logf("leg%d dir%d stalls %v", leg.id, dir, d.Round(time.Millisecond))
		case kind < 4:
			d := r.duration(200*time.Millisecond, 6*time.Second)
			breakAfter := r.intN(2) == 0
			r.logf("leg%d silent %v (then breaks: %v)", leg.id, d.Round(time.Millisecond), breakAfter)
			for _, link := range leg.links {
				link.setSilent(true)
			}
			maintain.Add(1)
			go func() {
				defer maintain.Done()
				select {
				case <-over:
				case <-time.After(d):
				}
				if breakAfter {
					r.disconnect(leg)
				}
				for _, link := range leg.links {
					link.setSilent(false)
				}
				if breakAfter {
					r.reconnectLater(leg, over)
				}
			}()
		case kind < 6:
			r.mu.Lock()
			down := leg.disconnected
			r.mu.Unlock()
			if down {
				continue
			}
			r.logf("leg%d breaks", leg.id)
			r.disconnect(leg)
			maintain.Add(1)
			go func() {
				defer maintain.Done()
				r.reconnectLater(leg, over)
			}()
		case kind < 8:
			loss := []float64{0, 0.05, 0.3, 0.7, 1}[r.intN(5)]
			r.mu.Lock()
			leg.udp = !leg.udp
			leg.udpLoss = loss
			udp := leg.udp
			r.mu.Unlock()
			r.logf("leg%d udp %v loss %.2f", leg.id, udp, loss)
		default:
			link := leg.links[dir]
			link.mu.Lock()
			link.latency = r.duration(time.Millisecond, 150*time.Millisecond)
			link.bytesPS = []float64{256 << 10, 2 << 20, 20 << 20}[r.intN(3)]
			r.logf("leg%d dir%d latency %v rate %.0f KiB/s", leg.id, dir, link.latency.Round(time.Millisecond), link.bytesPS/1024)
			link.mu.Unlock()
		}
	}
}

// exclusionFault has the shared health check exclude some legs, or all,
// for a while, mostly shorter than excludedLegSilence, sometimes longer,
// and allow them again; whatever the legs' paths do meanwhile. Once the
// faults are over, every leg is allowed.
func (r *chaosRun) exclusionFault(over <-chan struct{}, maintain *sync.WaitGroup) {
	excluded := uint8(1 + r.intN(1<<len(r.legs)-1))
	d := r.duration(50*time.Millisecond, 4*time.Second)
	if r.intN(5) == 0 {
		d = r.duration(excludedLegSilence+time.Second, excludedLegSilence+5*time.Second)
	}
	r.logf("check excludes legs %03b for %v", excluded, d.Round(time.Millisecond))
	r.policy.set(1<<maxLegs - 1&^excluded)
	maintain.Add(1)
	go func() {
		defer maintain.Done()
		select {
		case <-over:
		case <-time.After(d):
		}
		r.logf("check allows every leg")
		r.policy.set(1<<maxLegs - 1)
	}()
}

func (r *chaosRun) reconnectLater(leg *chaosLeg, over <-chan struct{}) {
	select {
	case <-over:
	case <-time.After(r.duration(0, 2*time.Second)):
	}
	r.connect(leg, make(chan struct{}))
}

// chaosTraffic writes a random mix of requests, bulk and pauses; the
// returned stream is what it wrote.
func chaosPlan(rng *rand.Rand, total int) (ops []chaosOp, stream []byte) {
	stream = auditStream(rng.IntN(1<<20), total)
	at := 0
	for at < total {
		switch rng.IntN(5) {
		case 4:
			// Messages of a few to 32 KiB with pauses: small flows whose
			// datagrams form FEC batches of many pieces.
			for range 1 + rng.IntN(8) {
				n := min(total-at, 2048+rng.IntN(30<<10))
				ops = append(ops, chaosOp{n: n, pause: time.Duration(50+rng.IntN(200)) * time.Millisecond})
				at += n
				if at == total {
					break
				}
			}
		case 0, 1:
			for range 1 + rng.IntN(20) {
				n := min(total-at, 1+rng.IntN(1500))
				ops = append(ops, chaosOp{n: n, pause: time.Duration(rng.IntN(60)) * time.Millisecond})
				at += n
				if at == total {
					break
				}
			}
		case 2:
			size := min(total-at, 16<<10+rng.IntN(512<<10))
			for size > 0 {
				n := min(size, 1+rng.IntN(64<<10))
				ops = append(ops, chaosOp{n: n})
				at += n
				size -= n
			}
		case 3:
			ops = append(ops, chaosOp{pause: time.Duration(100+rng.IntN(2500)) * time.Millisecond})
		}
	}
	return ops, stream
}

type chaosOp struct {
	n     int
	pause time.Duration
}

func chaosSeeds(t *testing.T) []uint64 {
	if s := os.Getenv("MP_CHAOS_SEED"); s != "" {
		seed, err := strconv.ParseUint(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return []uint64{seed}
	}
	if testing.Short() {
		t.Skip("chaos sessions are long")
	}
	count, from := uint64(6), uint64(1)
	if s := os.Getenv("MP_CHAOS_SEEDS"); s != "" {
		count, _ = strconv.ParseUint(s, 10, 64)
	}
	if s := os.Getenv("MP_CHAOS_FROM"); s != "" {
		from, _ = strconv.ParseUint(s, 10, 64)
	}
	var seeds []uint64
	for seed := from; seed < from+count; seed++ {
		seeds = append(seeds, seed)
	}
	return seeds
}

func TestChaosSessions(t *testing.T) {
	for _, seed := range chaosSeeds(t) {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { runChaos(t, seed, nil) })
		})
	}
}

// chaosShared is what the sessions of one node share in
// TestChaosSharedNode: each side's memory budget and datagram leg state,
// and the paths (latency, bandwidth, stalls, silences) under the legs.
type chaosShared struct {
	memory  [2]*memoryBudget
	dgState [2]*datagramLegState
	links   [maxLegs][2]*chaosLink
	policy  *chaosPolicy // nil: no shared health check
}

// runChaos runs one randomised session pair; with shared, one of several
// on the same node, which checks the shared budgets once all have ended.
func runChaos(t *testing.T, seed uint64, shared *chaosShared) {
	rng := rand.New(rand.NewPCG(seed, 0x6d70617468))
	r := &chaosRun{t: t, rng: rng, start: time.Now(), logAll: os.Getenv("MP_CHAOS_LOG") != ""}
	// Half the runs have a shared health check, drawn apart from rng so
	// that the others keep their scenarios.
	if shared != nil {
		r.policy = shared.policy
	} else if rand.New(rand.NewPCG(seed, 0x706f6c)).IntN(2) == 0 {
		r.policy = newChaosPolicy(seed)
	}
	legCount := 2 + rng.IntN(2)
	datagrams := rng.IntN(3) // 0 streams only, 1 pure, 2 FEC
	var describe []string
	base := testCoreConfig()
	base.FrameSize = []int{1024, 4096, 16384}[rng.IntN(3)]
	base.ReceiveWindowBytes = []int64{16 << 10, 256 << 10, 4 << 20}[rng.IntN(3)]
	base.PathStallTimeoutMin = []time.Duration{200 * time.Millisecond, time.Second}[rng.IntN(2)]
	smallRate := []uint64{0, 3 << 20, 1 << 40}[rng.IntN(3)]
	if datagrams > 0 && smallRate == 0 {
		smallRate = 3 << 20
	}
	var cfgs [2]coreConfig
	var masks [2][2]uint8 // full, small per side
	for side := range 2 {
		cfg := base
		cfg.Memory = newMemoryBudget([]int64{2 << 20, 64 << 20}[rng.IntN(2)], false)
		if shared != nil {
			cfg.Memory = shared.memory[side]
		}
		cfg.SmallRate, cfg.PeerSmallRate = smallRate, smallRate
		cfg.Server = side == 1
		if r.policy != nil {
			cfg.Recovery = r.policy.client
			if cfg.Server {
				cfg.Recovery = r.policy.server
			}
		}
		if rng.IntN(2) == 0 {
			// Leg modes: leg 0 carries all flows, the others any mode.
			full, small := uint8(1), uint8(0)
			for id := 1; id < legCount; id++ {
				switch rng.IntN(3) {
				case 0:
					full |= 1 << id
				case 1:
					small |= 1 << id
				}
			}
			masks[side] = [2]uint8{full, small}
			cfg.FullMask, cfg.SmallMask = full, small
		}
		if datagrams > 0 {
			cfg.DatagramData, cfg.DatagramFeedback = true, true
			cfg.DatagramFEC = datagrams == 2
			cfg.PeerDatagramFEC = cfg.DatagramFEC
			cfg.DatagramLegMask = 1<<legCount - 1
			cfg.DatagramLegs = r.udpLegs
			cfg.DatagramState = &datagramLegState{}
			if shared != nil {
				cfg.DatagramState = shared.dgState[side]
			}
			s := side
			cfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
				return r.sendDatagram(s, kind, leg, pn, seq, index, total, data)
			}
		}
		cfgs[side] = cfg
	}
	for side := range 2 {
		if m := masks[1-side]; m[0]|m[1] != 0 {
			cfgs[side].PeerMask = m[0] | m[1]
		}
	}
	describe = append(describe, fmt.Sprintf("legs=%d datagrams=%d frame=%d window=%d stall=%v small=%d masks=%v check=%v", legCount, datagrams, base.FrameSize, base.ReceiveWindowBytes, base.PathStallTimeoutMin, smallRate, masks, r.policy != nil))
	for id := range legCount {
		leg := &chaosLeg{id: uint8(id), udp: true, disconnected: true}
		for dir := range 2 {
			leg.links[dir] = &chaosLink{latency: r.duration(time.Millisecond, 80*time.Millisecond), bytesPS: []float64{256 << 10, 2 << 20, 20 << 20}[rng.IntN(3)]}
		}
		if shared != nil {
			leg.links = shared.links[id]
		}
		r.legs = append(r.legs, leg)
	}
	// Drawn before the cores start: their datagrams draw from rng too
	// (sendDatagram), under rngMu, which these draws do not take.
	var plans [2][]chaosOp
	var streams [2][]byte
	for side := range 2 {
		plans[side], streams[side] = chaosPlan(rng, 64<<10+rng.IntN(3<<20))
	}
	readerPace := [2]time.Duration{time.Duration(rng.IntN(3)) * time.Millisecond, time.Duration(rng.IntN(3)) * time.Millisecond}
	var apps [2]net.Conn
	r.cores[0], apps[0] = newCore(context.Background(), cfgs[0])
	r.cores[1], apps[1] = newCore(context.Background(), cfgs[1])
	never := make(chan struct{})
	for _, leg := range r.legs {
		r.connect(leg, never)
	}
	describe = append(describe, fmt.Sprintf("bytes=%d/%d reader pauses=%v", len(streams[0]), len(streams[1]), readerPace))
	t.Logf("seed %d: %s", seed, strings.Join(describe, "; "))

	faultTime := r.duration(5*time.Second, 25*time.Second)
	over := make(chan struct{})
	var overOnce sync.Once
	endFaults := func() { overOnce.Do(func() { close(over) }) }
	var maintain sync.WaitGroup
	maintain.Add(1)
	go func() {
		defer maintain.Done()
		r.faults(over, &maintain)
	}()
	faultTimer := time.AfterFunc(faultTime, endFaults)

	// The cores' invariants hold throughout.
	var violation error
	var violationMu sync.Mutex
	stopChecks, checksDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(checksDone)
		for {
			select {
			case <-stopChecks:
				return
			case <-time.After(50 * time.Millisecond):
			}
			for side, core := range r.cores {
				if err := coreInvariants(core); err != nil {
					violationMu.Lock()
					violation = fmt.Errorf("core %d at %.3fs: %w", side, time.Since(r.start).Seconds(), err)
					violationMu.Unlock()
					return
				}
			}
		}
	}()

	// A leg a core dropped by itself (a stall check, a protocol error) is
	// dialled again, as the client's maintainLeg does.
	stopMaintainer, maintainerDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(maintainerDone)
		for {
			select {
			case <-stopMaintainer:
				return
			case <-time.After(250 * time.Millisecond):
			}
			for _, leg := range r.legs {
				r.mu.Lock()
				down := leg.disconnected
				r.mu.Unlock()
				if down || r.cores[0].getLeg(leg.id) != nil && r.cores[1].getLeg(leg.id) != nil {
					continue
				}
				r.logf("leg%d dropped by a core", leg.id)
				r.disconnect(leg)
				r.connect(leg, stopMaintainer)
			}
		}
	}()

	type result struct {
		side int
		err  error
	}
	results := make(chan result, 4)
	// Writers pause between operations; stop ends them early when the run
	// fails before they finished, and traffic waits for them and the
	// readers.
	stop := make(chan struct{})
	var traffic sync.WaitGroup
	var progress [2]atomic.Int64
	finished := make(chan struct{})
	defer close(finished)
	if r.logAll {
		go func() {
			for {
				select {
				case <-time.After(5 * time.Second):
					r.logf("progress: left→right %d/%d, right→left %d/%d", progress[0].Load(), len(streams[0]), progress[1].Load(), len(streams[1]))
				case <-finished:
					return
				}
			}
		}()
	}
	for side := range 2 {
		// The writer of side sends plans[side]; the other side reads it.
		traffic.Add(2)
		go func() {
			defer traffic.Done()
			app := apps[side]
			at := 0
			for _, op := range plans[side] {
				if op.n > 0 {
					if _, err := app.Write(streams[side][at : at+op.n]); err != nil {
						results <- result{side, fmt.Errorf("write at %d: %w", at, err)}
						return
					}
					at += op.n
				}
				if op.pause > 0 {
					select {
					case <-time.After(op.pause):
					case <-stop:
						return
					}
				}
			}
			results <- result{side, app.(closeWriter).CloseWrite()}
		}()
		go func() {
			defer traffic.Done()
			app := apps[1-side]
			want := streams[side]
			got := make([]byte, 0, len(want))
			buffer := make([]byte, 512+r.intN(64<<10))
			for {
				n, err := app.Read(buffer)
				if n > 0 {
					if len(got)+n > len(want) || !bytes.Equal(buffer[:n], want[len(got):len(got)+n]) {
						results <- result{side + 2, fmt.Errorf("wrong bytes at %d (+%d) of %d", len(got), n, len(want))}
						return
					}
					got = append(got, buffer[:n]...)
					progress[side].Store(int64(len(got)))
				}
				if errors.Is(err, io.EOF) {
					if len(got) != len(want) {
						err = fmt.Errorf("EOF after %d of %d bytes", len(got), len(want))
					} else {
						err = nil
					}
					results <- result{side + 2, err}
					return
				}
				if err != nil {
					results <- result{side + 2, fmt.Errorf("read after %d of %d bytes: %w", len(got), len(want), err)}
					return
				}
				if readerPace[1-side] > 0 {
					time.Sleep(readerPace[1-side])
				}
			}
		}()
	}
	deadline := time.After(faultTime + 90*time.Second)
	var failure error
	for pending := 4; pending > 0 && failure == nil; pending-- {
		select {
		case res := <-results:
			if res.err != nil {
				failure = fmt.Errorf("%s: %w", []string{"left writer", "right writer", "right reader (left→right)", "left reader (right→left)"}[res.side], res.err)
			}
		case <-deadline:
			failure = errors.New("not finished by the deadline")
		}
	}
	if failure != nil {
		for side, core := range r.cores {
			t.Logf("core %d: %s", side, chaosState(core))
		}
		r.mu.Lock()
		for _, line := range r.events {
			t.Log(line)
		}
		r.mu.Unlock()
		t.Errorf("seed %d (%s): %v", seed, strings.Join(describe, "; "), failure)
	} else {
		assertFlowAlive(t, r.cores[0], r.cores[1])
	}
	r.mu.Lock()
	if r.stuck != "" {
		t.Errorf("seed %d: a leg could not attach for 30 s (%s)", seed, r.stuck)
		for side, core := range r.cores {
			t.Logf("core %d: %s", side, chaosState(core))
		}
	}
	r.mu.Unlock()
	close(stopMaintainer)
	<-maintainerDone
	close(stopChecks)
	<-checksDone
	violationMu.Lock()
	if violation != nil {
		t.Errorf("seed %d (%s): invariant violated: %v", seed, strings.Join(describe, "; "), violation)
	}
	violationMu.Unlock()
	faultTimer.Stop()
	endFaults()
	maintain.Wait()
	close(stop)
	for _, app := range apps {
		app.Close()
	}
	traffic.Wait()
	closeFlowCores(r.cores[0], r.cores[1])
	for _, leg := range r.legs {
		r.disconnect(leg)
	}
	if shared != nil {
		return
	}
	synctest.Wait()
	for side, core := range r.cores {
		if s := core.memory.snapshot(); s.UsedBytes != s.CachedBytes && failure == nil {
			t.Errorf("seed %d: core %d holds %d bytes of memory after close (%d cached)", seed, side, s.UsedBytes, s.CachedBytes)
		}
	}
}

// Several randomised session pairs at once on one node: they share each
// side's memory budget and datagram leg state, and the paths under their
// legs, as the sessions of a client and its server do. Each must deliver
// its bytes as alone; at the end the shared budgets hold nothing.
// MP_CHAOS_SEED / MP_CHAOS_SEEDS / MP_CHAOS_FROM as for TestChaosSessions;
// MP_CHAOS_SHARED sets the number of session pairs (default 3).
func TestChaosSharedNode(t *testing.T) {
	sessions := 3
	if s := os.Getenv("MP_CHAOS_SHARED"); s != "" {
		sessions, _ = strconv.Atoi(s)
	}
	for _, seed := range chaosSeeds(t) {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 0x6e6f6465))
				limit := []int64{8 << 20, 64 << 20}[rng.IntN(2)]
				shared := &chaosShared{
					memory:  [2]*memoryBudget{newMemoryBudget(limit, false), newMemoryBudget(limit, false)},
					dgState: [2]*datagramLegState{{}, {}},
				}
				for id := range shared.links {
					for dir := range 2 {
						shared.links[id][dir] = &chaosLink{latency: time.Duration(1+rng.IntN(80)) * time.Millisecond, bytesPS: []float64{1 << 20, 4 << 20, 20 << 20}[rng.IntN(3)]}
					}
				}
				if rng.IntN(2) == 0 {
					shared.policy = newChaosPolicy(seed)
				}
				t.Logf("seed %d: %d session pairs, memory %d per side", seed, sessions, limit)
				var wg sync.WaitGroup
				for i := range sessions {
					wg.Add(1)
					go func() {
						defer wg.Done()
						runChaos(t, seed*1000+uint64(i), shared)
					}()
				}
				wg.Wait()
				synctest.Wait()
				for side, budget := range shared.memory {
					if s := budget.snapshot(); s.UsedBytes != s.CachedBytes && !t.Failed() {
						t.Errorf("seed %d: side %d holds %d bytes of memory after every session closed (%d cached)", seed, side, s.UsedBytes, s.CachedBytes)
					}
				}
			})
		})
	}
}

func chaosState(c *mpCore) string {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	now := time.Now()
	var legs []string
	for _, leg := range c.availableLegs() {
		legs = append(legs, fmt.Sprintf("leg%d ready=%v busy=%v gen=%d sent=%d received=%d stale=%v rto=%v mirror=%d mode=%v",
			leg.id, leg.ready.Load(), leg.busy, leg.path.Generation, leg.path.Sent, leg.path.Received, leg.path.Stale,
			leg.path.RTO(c.cfg.PathStallTimeoutMin), leg.mirrorNext, c.txMode(leg.id)))
	}
	var mappings []string
	for i := c.mappingHead; i < len(c.mappings) && len(mappings) < 6; i++ {
		m := c.mappings[i]
		mappings = append(mappings, fmt.Sprintf("[%d,%d) leg%d gen=%d pathEnd=%d sent %v ago repaired %v ago", m.seq, m.end, m.path, m.generation, m.pathEnd, now.Sub(m.sentAt).Round(time.Millisecond), now.Sub(m.repairedAt).Round(time.Millisecond)))
	}
	return fmt.Sprintf("tx una=%d next=%d write=%d window=%d fin=%v/%v; rx next=%d window=%d fin=%v; active=%v tier=%03b; pieces=%d; legs %s; mappings %d from head: %s; done=%v",
		c.tx.Una, c.tx.Next, c.tx.WriteNext, c.tx.WindowEnd, c.tx.HasFIN, c.tx.FINSent, c.rx.Next, c.rx.WindowEnd, c.rx.HasFIN, c.active.Load(), c.currentTierLocked(),
		len(c.datagramPieces)-c.datagramHead, strings.Join(legs, "; "), len(c.mappings)-c.mappingHead, strings.Join(mappings, " | "), c.isDone())
}

// Data in flight on a leg that breaks are repaired on the leg's next
// incarnation when no other leg of the tier exists: the repair avoids only
// the incarnation that stalled, not the leg id.
func TestRepairOnReconnectedLeg(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cfg := flowTestConfig()
		left, app := newCore(context.Background(), cfg)
		cfg.Memory = newMemoryBudget(1<<20, false)
		right, peer := newCore(context.Background(), cfg)
		r := &chaosRun{t: t, start: time.Now(), cores: [2]*mpCore{left, right}}
		leg := &chaosLeg{disconnected: true, links: [2]*chaosLink{{latency: 20 * time.Millisecond, bytesPS: 2 << 20}, {latency: 20 * time.Millisecond, bytesPS: 2 << 20}}}
		r.connect(leg, nil)
		synctest.Wait()
		payload := auditStream(7, 6<<10)
		sent := flowSend(app, payload, false)
		time.Sleep(5 * time.Millisecond) // sent, not yet delivered
		r.disconnect(leg)
		r.connect(leg, nil)
		_ = peer.SetReadDeadline(time.Now().Add(10 * time.Second))
		got := make([]byte, len(payload))
		if _, err := io.ReadFull(peer, got); err != nil || !bytes.Equal(got, payload) {
			t.Errorf("payload after reconnect: %v", err)
		}
		if err := <-sent; err != nil {
			t.Error(err)
		}
		app.Close()
		peer.Close()
		closeFlowCores(left, right)
		r.disconnect(leg)
	})
}
