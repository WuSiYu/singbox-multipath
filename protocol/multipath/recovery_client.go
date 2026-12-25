package multipath

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

const recoveryControlSize = 30

// recoveryReadQueue is how many datagrams a leg's UDP reader holds while
// they wait to be handled: a 128 KiB burst of a session's data with its
// parity at heavy loss fits.
const recoveryReadQueue = 256

type recoveryReadPacket struct {
	buffer *[]byte
	n      int
	at     time.Time
}

var recoveryReadBuffers = sync.Pool{New: func() any { buffer := make([]byte, 2048); return &buffer }}

type recoveryClient struct {
	attempts       [maxLegs]atomic.Uint64
	o              *Outbound
	id             [16]byte
	ctx            context.Context
	cancel         context.CancelFunc
	policy         recoveryPolicy
	timeout, delay time.Duration
	startedAt      time.Time
	mu             sync.Mutex
	health         [maxLegs]recoveryHealth // TCP control replies
	udpHealth      [maxLegs]recoveryHealth // UDP replies
	udpRTT         [maxLegs]time.Duration  // moving average of UDP round trips
	udpBestRTT     atomic.Int64            // the shortest of udpRTT, for sessions without a datagram estimate
	dgState        datagramLegState        // per-leg datagram round trips, loss and burst rates
	udpRTTNow      [maxLegs]atomic.Int64   // udpRTT, readable without mu
	probeLoss      [maxLegs]atomic.Uint64  // math.Float64bits of the challenges' round-trip loss, smoothed
	probeCount     [maxLegs]atomic.Uint64  // challenges counted into probeLoss
	udpCapable     [maxLegs]bool           // the child relays UDP
	udpEver        bool                    // some leg answered a UDP challenge
	udpUp, udpDown udpChoice
	udp            [maxLegs]net.Conn
	control        [maxLegs]net.Conn
	udpWrite       [maxLegs]sync.Mutex
	udpChallenges  [maxLegs]map[uint64]time.Time
	udpProbes      [maxLegs]probeOutcomes // reporting only: answered and lost challenges
	packets        map[[16]byte]*recoveryPacketConn
	tcpSessions    map[[16]byte]*mpCore      // nil until the core exists
	out            [maxLegs]chan recoveryOut // non-blocking sends, per leg; see queueOn
	outLow         [maxLegs]chan recoveryOut // datagram copies of TCP sessions, after out
	ctl            [maxLegs]chan recoveryOut // challenges and closes, before out
	pingSeq        atomic.Uint64             // challenge sequence: increasing, not the wall clock
	outDrops       [maxLegs]atomic.Uint64    // datagrams dropped by a full out queue
	readDrops      [maxLegs]atomic.Uint64    // datagrams dropped by a full read queue
	changed        chan struct{}
	closed         bool
	workers        sync.WaitGroup
}

func newRecoveryClient(o *Outbound) (*recoveryClient, error) {
	id, err := newSessionID()
	if err != nil {
		return nil, err
	}
	if !o.cfg.Memory.reservePage(128<<10, true) {
		return nil, errMemoryLimit
	}
	ctx, cancel := context.WithCancel(o.ctx)
	r := &recoveryClient{o: o, id: id, ctx: ctx, cancel: cancel, timeout: o.failoverTimeout, delay: o.failbackDelay, startedAt: time.Now(), packets: make(map[[16]byte]*recoveryPacketConn), tcpSessions: make(map[[16]byte]*mpCore), changed: make(chan struct{})}
	for index, child := range o.children {
		r.udpCapable[index] = slices.Contains(child.Network(), N.NetworkUDP)
	}
	r.policy.update(recoveryState{epoch: 1})
	// The server takes a leg's UDP source from a challenge newer than the
	// last; starting from the wall clock keeps a restarted client newer.
	r.pingSeq.Store(uint64(time.Now().UnixNano()))
	for id := byte(0); id < maxLegs; id++ {
		r.udpChallenges[id] = make(map[uint64]time.Time)
		r.out[id] = make(chan recoveryOut, outQueue)
		r.outLow[id] = make(chan recoveryOut, outLowQueue)
		r.ctl[id] = make(chan recoveryOut, ctlQueue)
	}
	return r, nil
}

func (r *recoveryClient) start() {
	for id := byte(0); id < byte(len(r.o.children)); id++ {
		r.workers.Add(1)
		go func(id byte) { defer r.workers.Done(); r.runControl(id) }(id)
		if r.udpCapable[id] {
			r.workers.Add(2)
			go func(id byte) { defer r.workers.Done(); r.runUDP(id) }(id)
			go func(id byte) { defer r.workers.Done(); r.runOut(id) }(id)
		}
	}
	r.workers.Add(1)
	go func() { defer r.workers.Done(); r.runPolicy() }()
}

func recoveryWait(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
func (r *recoveryClient) close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	r.cancel()
	close(r.changed)
	var conns []net.Conn
	for _, c := range r.control {
		if c != nil {
			conns = append(conns, c)
		}
	}
	for _, c := range r.udp {
		if c != nil {
			conns = append(conns, c)
		}
	}
	var packets []*recoveryPacketConn
	for _, c := range r.packets {
		packets = append(packets, c)
	}
	r.mu.Unlock()
	for _, c := range conns {
		c.Close()
	}
	for _, c := range packets {
		c.Close()
	}
	r.workers.Wait()
	r.o.cfg.Memory.releaseSession(128 << 10)
}

func (r *recoveryClient) controlMessage() [recoveryControlSize]byte {
	var b [recoveryControlSize]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixNano()))
	state := r.policy.snapshot()
	binary.BigEndian.PutUint64(b[8:16], state.epoch)
	b[16], b[17] = state.mask, state.udp
	binary.BigEndian.PutUint64(b[18:26], uint64(max(2*time.Minute, 4*r.timeout+r.delay)))
	b[26], b[27] = state.udpMask, state.udpDown
	return b
}

func (r *recoveryClient) runControl(id byte) {
	for r.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(r.ctx, r.timeout)
		conn, err := r.o.children[id].DialContext(ctx, N.NetworkTCP, r.o.aggregation)
		if err == nil {
			conn = r.o.status.countLeg(id, conn)
			r.mu.Lock()
			if r.closed {
				r.mu.Unlock()
				conn.Close()
				cancel()
				return
			}
			r.control[id] = conn
			r.mu.Unlock()
			err = r.o.clientHandshake(ctx, conn, helloMessage{Session: r.id, Group: r.id, Recovery: true, Control: true, LegID: id, FrameSize: 1, Destination: r.o.aggregation.String(), PSK: r.o.psk, Clock: r.o.clock, Policy: r.o.policy})
		}
		cancel()
		if err == nil {
			var queries recoverySessionQueries
			for r.ctx.Err() == nil {
				message := r.controlMessage()
				started := time.Now()
				_ = conn.SetDeadline(started.Add(r.timeout))
				if err = writeRecoveryRequest(conn, message, r.absentSessions(queries)); err != nil {
					break
				}
				var response [recoveryControlSize]byte
				response, queries, err = readRecoveryResponse(conn)
				if err != nil {
					break
				}
				if response != message || time.Since(started) >= r.timeout {
					break
				}
				r.o.noteLegRTT(id, time.Since(started))
				r.mu.Lock()
				r.health[id].last = time.Now()
				r.mu.Unlock()
				if !recoveryWait(r.ctx, min(time.Second, r.timeout/3)) {
					break
				}
			}
		}
		if conn != nil {
			conn.Close()
		}
		r.mu.Lock()
		if r.control[id] == conn {
			r.control[id] = nil
		}
		r.mu.Unlock()
		if !recoveryWait(r.ctx, 250*time.Millisecond) {
			return
		}
	}
}

func (r *recoveryClient) runUDP(id byte) {
	for r.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(r.ctx, r.timeout)
		conn, err := r.o.children[id].DialContext(ctx, N.NetworkUDP, r.o.aggregation)
		cancel()
		if err != nil {
			if !recoveryWait(r.ctx, time.Second) {
				return
			}
			continue
		}
		conn = r.o.status.countLeg(id, conn)
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			conn.Close()
			return
		}
		r.udp[id] = conn
		r.mu.Unlock()
		readDone := make(chan struct{})
		// One goroutine only reads, into a queue a burst of datagrams
		// fits, and another handles them: the child keeps few of them
		// (a Hysteria2 client 64 per association, dropping the rest), and
		// a burst of a session's datagrams arrives faster than they are
		// handled one by one.
		packets := make(chan recoveryReadPacket, recoveryReadQueue)
		go func() {
			defer close(packets)
			for {
				buffer := recoveryReadBuffers.Get().(*[]byte)
				n, err := conn.Read(*buffer)
				if err != nil {
					recoveryReadBuffers.Put(buffer)
					return
				}
				select {
				case packets <- recoveryReadPacket{buffer: buffer, n: n, at: time.Now()}:
				default:
					r.readDrops[id].Add(1)
					recoveryReadBuffers.Put(buffer)
				}
			}
		}()
		handle := func(raw []byte, now time.Time) {
			d, err := decodeRecoveryDatagram(raw)
			if err != nil || d.group != r.id || d.leg != id {
				return
			}
			if d.kind == recoveryUDPPong && r.o.psk != "" && !verifyRecoveryUDPAuth(raw, r.o.psk, time.Time{}, false) {
				return
			}
			r.mu.Lock()
			if d.kind == recoveryUDPPong {
				if sent, ok := r.udpChallenges[id][d.seq]; ok && now.Sub(sent) < r.timeout {
					r.udpHealth[id].last, r.udpEver = now, true
					if rtt := now.Sub(sent); r.udpRTT[id] == 0 {
						r.udpRTT[id] = rtt
					} else {
						r.udpRTT[id] = (7*r.udpRTT[id] + rtt) / 8
					}
					best := r.udpRTT[id]
					for _, rtt := range r.udpRTT {
						if rtt > 0 {
							best = min(best, rtt)
						}
					}
					r.udpBestRTT.Store(int64(best))
					r.udpRTTNow[id].Store(int64(r.udpRTT[id]))
					r.udpProbes[id].record(false)
					r.noteProbe(int(id), false)
				} else if ok {
					r.udpProbes[id].record(true) // too late to prove anything
					r.noteProbe(int(id), true)
				}
				delete(r.udpChallenges[id], d.seq)
			}
			packet := r.packets[d.session]
			session := r.tcpSessions[d.session]
			r.mu.Unlock()
			if countedKind(d.kind) {
				r.dgState.burst[d.leg].observe(len(raw), now)
			}
			if d.kind == recoveryUDPSegment || d.kind == recoveryUDPParity {
				r.o.status.countDatagramData(id, true, len(d.data))
			}
			if session != nil {
				switch d.kind {
				case recoveryUDPSegment:
					session.receiveDatagram(d.leg, d.counter, d.seq, int(d.offset), int(d.total), d.data)
				case recoveryUDPParity:
					session.receiveParity(d.leg, d.counter, d.seq, int(d.offset), int(d.total), d.data)
				case recoveryUDPAck:
					session.receiveDatagramFeedback(d.data)
				}
			}
			if d.kind == recoveryUDPData && packet != nil {
				packet.deliver(d, now)
			}
			if d.kind == recoveryUDPClose && packet != nil {
				packet.Close()
			}
		}
		go func() {
			defer close(readDone)
			for packet := range packets {
				handle((*packet.buffer)[:packet.n], packet.at)
				recoveryReadBuffers.Put(packet.buffer)
			}
		}()
		interval := min(time.Second, r.timeout/3)
		timer := time.NewTimer(interval)
		connectedAt := time.Now()
		alive := true
		for alive {
			now := time.Now()
			sequence := r.pingSeq.Add(1)
			r.mu.Lock()
			for seq, sent := range r.udpChallenges[id] {
				if now.Sub(sent) >= r.timeout {
					delete(r.udpChallenges[id], seq)
					r.udpProbes[id].record(true)
					r.noteProbe(int(id), true)
				}
			}
			r.udpChallenges[id][sequence] = now
			last := r.udpHealth[id].last
			r.mu.Unlock()
			// A socket that answered no challenge for two failover timeouts
			// is redialed: a UDP stream relayed over TCP behind a NAT
			// timeout can stay half open, its reads blocked for minutes.
			if now.Sub(connectedAt) >= 2*r.timeout && (last.Before(connectedAt) || now.Sub(last) >= 2*r.timeout) {
				break
			}
			// Challenges are queued, ahead of copies: a write blocked in a
			// congested child must not stop them, nor this check.
			r.queueControl(id, recoveryDatagram{kind: recoveryUDPPing, seq: sequence})
			select {
			case <-r.ctx.Done():
				alive = false
			case <-readDone:
				alive = false
			case <-timer.C:
			}
			// Once a reply is overdue, challenges go four times as often:
			// under heavy loss a single lost exchange per second would
			// otherwise reach failover_timeout by chance (at 30% loss each
			// way, about once a minute) and take the leg off UDP, its copies
			// with it, exactly when they matter.
			next := interval
			r.mu.Lock()
			if last := r.udpHealth[id].last; time.Since(last) > interval+interval/2 {
				next = interval / 4
			}
			r.mu.Unlock()
			timer.Reset(next)
		}
		timer.Stop()
		conn.Close()
		<-readDone
		r.mu.Lock()
		if r.udp[id] == conn {
			r.udp[id] = nil
		}
		r.mu.Unlock()
		if !recoveryWait(r.ctx, 250*time.Millisecond) {
			return
		}
	}
}

func (r *recoveryClient) sendOn(id byte, d recoveryDatagram) error {
	return r.send(id, d, false)
}

// send sends d on leg id; duplicate marks a copy of a small association's
// datagram, counted as such.
func (r *recoveryClient) send(id byte, d recoveryDatagram, duplicate bool) error {
	r.udpWrite[id].Lock()
	defer r.udpWrite[id].Unlock()
	r.mu.Lock()
	conn := r.udp[id]
	closed := r.closed
	r.mu.Unlock()
	if closed {
		return net.ErrClosed
	}
	if conn == nil {
		return nil
	}
	d.group = r.id
	d.leg = id
	d.state = r.policy.snapshot()
	var p []byte
	var err error
	if d.kind == recoveryUDPPing && r.o.psk != "" {
		now := time.Now()
		if r.o.clock != nil {
			now = r.o.clock.now()
		}
		p, err = d.encodeAuthenticated(r.o.psk, now)
	} else {
		p, err = d.encode()
	}
	if err != nil {
		return err
	}
	_ = conn.SetWriteDeadline(time.Now().Add(r.timeout))
	_, err = conn.Write(p)
	if err == nil {
		switch d.kind {
		case recoveryUDPData:
			r.o.status.countRecoveryUDP(id, false, int64(len(d.data)), duplicate)
		case recoveryUDPSegment, recoveryUDPParity:
			r.o.status.countDatagramData(id, false, len(d.data))
		}
	}
	// A transient datagram transport error is packet loss, not closure of the
	// logical association. Health checks decide which socket is used next.
	return nil
}

// datagramLegs is the legs on which datagram copies of TCP sessions
// (small_flow_datagrams) can go now: their UDP answers and is open.
func (r *recoveryClient) datagramLegs() byte {
	state := r.policy.snapshot()
	r.mu.Lock()
	defer r.mu.Unlock()
	var legs byte
	for id := byte(0); id < maxLegs; id++ {
		if state.udpMask&(1<<id) != 0 && r.udp[id] != nil {
			legs |= 1 << id
		}
	}
	return legs
}

// noteProbe counts a UDP challenge's outcome into the smoothed round-trip
// loss of leg id.
func (r *recoveryClient) noteProbe(id int, lost bool) {
	x := 0.0
	if lost {
		x = 1
	}
	old := math.Float64frombits(r.probeLoss[id].Load())
	if r.probeCount[id].Add(1) == 1 {
		old = x
	}
	r.probeLoss[id].Store(math.Float64bits(old + (x-old)/16))
}

// probeOneWay is leg id's one-way loss from its UDP challenges, once eight
// of them counted.
func (r *recoveryClient) probeOneWay(id int) (float64, bool) {
	if r.probeCount[id].Load() < 8 {
		return 0, false
	}
	return oneWayLoss(math.Float64frombits(r.probeLoss[id].Load())), true
}

// datagramPaths is what the client's sessions send by: each leg's loss and
// round trip as the sessions measured them, else the UDP challenges'.
func (r *recoveryClient) datagramPaths() [maxLegs]datagramPath {
	var paths [maxLegs]datagramPath
	for id := range paths {
		if loss, ok := r.dgState.lossEstimate(id); ok {
			paths[id].loss = loss
		} else if loss, ok := r.probeOneWay(id); ok {
			paths[id].loss = loss
		}
		if paths[id].rtt = r.dgState.rtt[id].get().srtt; paths[id].rtt == 0 {
			paths[id].rtt = time.Duration(r.udpRTTNow[id].Load())
		}
	}
	return paths
}

// datagramReport is what the client tells the server about the legs: the
// rate each delivers the server's bursts at, where measured.
func (r *recoveryClient) datagramReport() ([maxLegs]legReport, byte) {
	var reports [maxLegs]legReport
	var present byte
	now := time.Now()
	for id := 0; id < len(r.o.tags) && id < maxLegs; id++ {
		if rate := r.dgState.burstRate(id, now); rate > 0 {
			reports[id] = legReport{rate: rate}
			present |= 1 << id
		}
	}
	return reports, present
}

// outQueue bounds the datagrams waiting for each leg on the non-blocking
// path. A child datagram transport may block when its own queue is full
// (quic-go's holds 32): a small association's copies and the datagram copies
// of TCP sessions are dropped then, as plain UDP would drop them, rather
// than holding back the copies on the other legs or the session itself.
const outQueue = 256

// outLowQueue bounds the datagram copies of TCP sessions per leg. They go
// after small UDP associations, challenges and closes, which they must not
// crowd out: a page load bursts many of them.
const outLowQueue = 128

// ctlQueue bounds the challenges and closes waiting for each leg. They go
// first, so a leg whose queue is full of copies of a small association that
// outruns it still answers its health check: otherwise its own copies would
// make the leg look lost and take it off UDP.
const ctlQueue = 16

type recoveryOut struct {
	d         recoveryDatagram
	duplicate bool
}

// queueOn queues d for leg id without blocking, and reports whether it was
// queued; a full queue drops it and counts the drop. d.data must not be
// reused by the caller.
func (r *recoveryClient) queueOn(id byte, d recoveryDatagram, duplicate bool) bool {
	select {
	case r.out[id] <- recoveryOut{d, duplicate}:
		return true
	default:
		r.outDrops[id].Add(1)
		return false
	}
}

// queueControl queues a challenge or close for leg id ahead of everything
// else, without blocking.
func (r *recoveryClient) queueControl(id byte, d recoveryDatagram) bool {
	select {
	case r.ctl[id] <- recoveryOut{d: d}:
		return true
	default:
		r.outDrops[id].Add(1)
		return false
	}
}

func (r *recoveryClient) runOut(id byte) {
	for {
		select {
		case o := <-r.ctl[id]:
			_ = r.send(id, o.d, o.duplicate)
			continue
		default:
		}
		select {
		case o := <-r.out[id]:
			_ = r.send(id, o.d, o.duplicate)
			continue
		default:
		}
		select {
		case <-r.ctx.Done():
			return
		case o := <-r.ctl[id]:
			_ = r.send(id, o.d, o.duplicate)
		case o := <-r.out[id]:
			_ = r.send(id, o.d, o.duplicate)
		case o := <-r.outLow[id]:
			_ = r.send(id, o.d, o.duplicate)
		}
	}
}

// sendSession queues a datagram of a TCP session's data, parity or feedback
// with packet number pn on leg, and reports whether it was queued.
func (r *recoveryClient) sendSession(session [16]byte, kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
	if leg >= maxLegs || r.datagramLegs()&(1<<leg) == 0 {
		return false
	}
	d := recoveryDatagram{kind: kind, session: session, counter: pn, seq: seq, offset: index, total: total, data: slices.Clone(data)}
	select {
	case r.outLow[leg] <- recoveryOut{d: d}:
		return true
	default:
		r.outDrops[leg].Add(1)
		return false
	}
}

func (r *recoveryClient) runPolicy() {
	for recoveryWait(r.ctx, 100*time.Millisecond) {
		now := time.Now()
		r.mu.Lock()
		// close() may run between the timer and this lock. It already
		// closed r.changed, which must not be closed again.
		if r.closed {
			r.mu.Unlock()
			return
		}
		var lost, recovered [][]any
		for id := range r.health {
			for _, kind := range [...]struct {
				name   string
				health *recoveryHealth
			}{{"TCP", &r.health[id]}, {"UDP", &r.udpHealth[id]}} {
				if kind.name == "UDP" && !r.udpCapable[id] {
					continue
				}
				switch kind.health.refresh(now, r.timeout, r.delay) {
				case healthLost:
					lost = append(lost, []any{"multipath leg", id, " (", r.o.tags[id], ") ", kind.name, " unavailable: no reply for ", kind.health.age(now)})
				case healthRecovered:
					recovered = append(recovered, []any{"multipath leg", id, " (", r.o.tags[id], ") ", kind.name, " healthy again after ", kind.health.lastOutage(now).Round(100 * time.Millisecond), " unavailable"})
				}
			}
		}
		legs := len(r.o.tags)
		current := r.policy.snapshot()
		next := recoveryState{
			mask:    healthMask(&r.health, legs, now, r.delay, current.mask),
			udpMask: healthMask(&r.udpHealth, legs, now, r.delay, current.udpMask),
		}
		next.udp = r.udpUp.update(next.udpMask, r.o.uploadMode, r.udpRTT, now)
		next.udpDown = r.udpDown.update(next.udpMask, r.o.downloadMode, r.udpRTT, now)
		next.epoch = current.epoch
		changed := next != current
		if changed {
			next.epoch++
			r.policy.update(next)
			close(r.changed)
			r.changed = make(chan struct{})
		}
		var packets []*recoveryPacketConn
		for _, c := range r.packets {
			packets = append(packets, c)
		}
		r.mu.Unlock()
		for _, c := range packets {
			c.expire(now)
		}
		// One line per health change; the sessions' own leg losses that it
		// causes are logged at debug level.
		for _, event := range lost {
			r.o.logger.Warn(event...)
		}
		for _, event := range recovered {
			r.o.logger.Info(event...)
		}
		if changed {
			r.o.logger.Info("multipath recovery: TCP legs mask=", next.mask, " UDP legs mask=", next.udpMask, " bulk UDP up leg", next.udp, " down leg", next.udpDown)
		}
	}
}

// tcpPath is the leg new sessions start on: see Outbound.createLeg.
func (r *recoveryClient) tcpPath() byte {
	return r.o.createLeg()
}

func (r *recoveryClient) waitReady(ctx context.Context) (byte, error) {
	for {
		r.mu.Lock()
		changed := r.changed
		closed := r.closed
		r.mu.Unlock()
		if closed {
			return 0, net.ErrClosed
		}
		if r.policy.mask.Load() != 0 {
			return r.tcpPath(), nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-r.ctx.Done():
			return 0, net.ErrClosed
		case <-changed:
		}
	}
}

// waitUDP waits until some leg relays UDP. It reports false, at once, when
// no leg has ever answered a UDP challenge for a whole failover timeout:
// the server's UDP port is unreachable, and UDP goes direct.
func (r *recoveryClient) waitUDP(ctx context.Context) (bool, error) {
	for {
		r.mu.Lock()
		changed, closed, direct := r.changed, r.closed, r.udpDirectLocked(time.Now())
		r.mu.Unlock()
		if closed {
			return false, net.ErrClosed
		}
		if r.policy.udpMask.Load() != 0 {
			return true, nil
		}
		if direct {
			return false, nil
		}
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-r.ctx.Done():
			timer.Stop()
			return false, net.ErrClosed
		case <-changed:
		case <-timer.C:
		}
		timer.Stop()
	}
}

// udpDirectLocked reports whether new UDP associations go directly through
// a child: no leg ever reached the server's UDP port within the failover
// timeout of startup, or none has answered for two failover timeouts since
// (the server's UDP was blocked later). Without the second case every new
// association would wait for the handshake timeout and fail. Caller holds
// r.mu.
func (r *recoveryClient) udpDirectLocked(now time.Time) bool {
	if !r.udpEver {
		return now.Sub(r.startedAt) >= r.timeout
	}
	var last time.Time
	for id := range r.udpHealth {
		if r.udpHealth[id].last.After(last) {
			last = r.udpHealth[id].last
		}
	}
	return r.policy.udpMask.Load() == 0 && now.Sub(last) >= 2*r.timeout
}

func (r *recoveryClient) listenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	ctx, cancel := context.WithTimeout(ctx, r.o.handshakeTimeout)
	defer cancel()
	relayed, err := r.waitUDP(ctx)
	if err != nil {
		return nil, err
	}
	if !relayed {
		return r.o.directPacket(ctx, destination)
	}
	id, err := newSessionID()
	if err != nil {
		return nil, err
	}
	duplicate := newDuplicateBudget(r.o.policy.Upload.SmallBytesPS, r.o.policy.Upload.BulkFallback)
	active := r.o.policy.Upload.activeMask()
	c, err := newRecoveryPacketConn(id, r.o.cfg.Memory, func(d recoveryDatagram) error {
		return r.sendAssociation(d, duplicate, active)
	}, func() {
		r.mu.Lock()
		delete(r.packets, id)
		r.mu.Unlock()
		// Queued on every usable leg: this may run on a leg's UDP reader
		// (a close from the server), which must never block on a write.
		closeMessage := recoveryDatagram{kind: recoveryUDPClose, session: id}
		state := r.policy.snapshot()
		for leg := byte(0); leg < maxLegs; leg++ {
			if state.udpMask&(1<<leg) != 0 || leg == state.udp {
				r.queueControl(leg, closeMessage)
			}
		}
	})
	if err != nil {
		return nil, err
	}
	c.duplicate = duplicate
	c.onCopy = func(leg byte, first bool) {
		if r.o.status != nil {
			r.o.status.countRecoveryCopy(leg, first)
		}
	}
	c.onReceive = func(id byte, n int) {
		if r.o.status != nil {
			r.o.status.countRecoveryUDP(id, true, int64(n), false)
		}
	}
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		c.Close()
		return nil, net.ErrClosed
	}
	r.packets[id] = c
	r.mu.Unlock()
	return c, nil
}

// sendAssociation sends a datagram of a UDP association. A small
// association's datagram goes on the bulk UDP leg and on the other usable
// legs carrying small flows (active); the receiver drops later copies by
// sequence. Each copy is queued for its leg without blocking, so a leg whose
// child transport is congested drops its copy instead of delaying the
// others. A bulk association uses one leg and keeps the child's
// backpressure.
func (r *recoveryClient) sendAssociation(d recoveryDatagram, duplicate *duplicateBudget, active byte) error {
	state := r.policy.snapshot()
	if legs := duplicateLegs(state.udp, state.udpMask, active); len(legs) > 0 && duplicate.allow(len(d.data)) {
		if r.ctx.Err() != nil {
			return net.ErrClosed
		}
		d.data = slices.Clone(d.data)
		r.queueOn(state.udp, d, false)
		for _, leg := range legs {
			r.queueOn(leg, d, true)
		}
		return nil
	}
	return r.sendOn(state.udp, d)
}

var errRecoveryNotReady = errors.New("multipath recovery group is not established")

// udpStatus counts the relayed associations and how many are small (their
// datagrams duplicated) in the upload direction.
func (r *recoveryClient) udpStatus(now time.Time) statusUDP {
	r.mu.Lock()
	defer r.mu.Unlock()
	status := statusUDP{Associations: len(r.packets), Direct: r.udpDirectLocked(now)}
	for _, packet := range r.packets {
		if packet.duplicate.isBulk() {
			status.BulkUp++
		} else {
			status.SmallUp++
		}
	}
	return status
}
