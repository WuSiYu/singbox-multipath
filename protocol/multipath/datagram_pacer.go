package multipath

import (
	"net/netip"
	"sync"
	"sync/atomic"
	"time"
)

// legPacer paces a server group's session datagrams on one leg.
//
// The server writes them to the leg's relay socket: a Hysteria2 inbound,
// for example, relays the client's UDP through an ordinary socket, which it
// reads only as fast as it sends on the leg, and the kernel drops what the
// socket's buffer (about 90 such datagrams by default) cannot hold. A
// 128 KiB burst at once overflowed it now and then even at 450 Mbit/s; on
// a slower leg it would every time, and the drops look like loss to the
// server's loss estimate, which then sends more parity.
//
// So after a burst of pacerBurst the pacer writes at a quarter above the
// rate the client measured the leg delivering bursts at (burstMeter), and
// queues the rest: the queue drains about as fast as the leg would anyway,
// so pacing costs little time. Without a measured rate it writes at once.
type legPacer struct {
	mu      sync.Mutex
	rate    func() float64 // bytes/s the leg delivers bursts at, zero when unknown
	write   func([]byte, netip.AddrPort) error
	queue   []pacedDatagram
	head    int
	bytes   int
	tokens  float64
	at      time.Time
	running bool
	closed  bool
	drops   atomic.Uint64
}

type pacedDatagram struct {
	packet []byte
	to     netip.AddrPort
}

const (
	pacerBurst    = 64 << 10
	pacerHeadroom = 1.25
	pacerQueue    = 1 << 20 // bytes; beyond, datagrams are dropped
	pacerMinSleep = 200 * time.Microsecond
)

// init sets how the pacer learns the leg's rate and writes; the first call
// wins.
func (p *legPacer) init(rate func() float64, write func([]byte, netip.AddrPort) error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.write == nil {
		p.rate, p.write = rate, write
	}
}

// refillLocked adds the tokens earned since the last call at a quarter
// above rate; without a rate the bucket is always full.
func (p *legPacer) refillLocked(rate float64, now time.Time) {
	if p.at.IsZero() || rate <= 0 {
		p.tokens = pacerBurst
	} else {
		p.tokens = min(pacerBurst, p.tokens+rate*pacerHeadroom*now.Sub(p.at).Seconds())
	}
	p.at = now
}

// send writes packet to `to` at once or queues it, and reports whether it
// did either. The caller does not reuse packet.
func (p *legPacer) send(packet []byte, to netip.AddrPort) bool {
	now := time.Now()
	p.mu.Lock()
	if p.closed || p.write == nil {
		p.mu.Unlock()
		return false
	}
	rate := p.rate()
	p.refillLocked(rate, now)
	if p.head == len(p.queue) && p.tokens >= float64(len(packet)) {
		p.tokens -= float64(len(packet))
		write := p.write
		p.mu.Unlock()
		return write(packet, to) == nil
	}
	if p.bytes+len(packet) > pacerQueue {
		p.mu.Unlock()
		p.drops.Add(1)
		return false
	}
	if p.head > 0 && p.head*2 >= len(p.queue) {
		// A backlog that never drains would otherwise grow the slice.
		n := copy(p.queue, p.queue[p.head:])
		clear(p.queue[n:])
		p.queue, p.head = p.queue[:n], 0
	}
	p.queue = append(p.queue, pacedDatagram{packet, to})
	p.bytes += len(packet)
	if !p.running {
		p.running = true
		go p.run()
	}
	p.mu.Unlock()
	return true
}

// run writes the queue out as the tokens allow, and ends when it is empty.
func (p *legPacer) run() {
	var batch []pacedDatagram
	for {
		p.mu.Lock()
		if p.closed || p.head == len(p.queue) {
			clear(p.queue)
			p.queue, p.head, p.bytes, p.running = p.queue[:0], 0, 0, false
			p.mu.Unlock()
			return
		}
		rate := p.rate()
		p.refillLocked(rate, time.Now())
		if need := float64(len(p.queue[p.head].packet)); p.tokens < need {
			wait := time.Duration((need - p.tokens) / (rate * pacerHeadroom) * float64(time.Second))
			p.mu.Unlock()
			time.Sleep(max(wait, pacerMinSleep))
			continue
		}
		batch = batch[:0]
		for p.head < len(p.queue) {
			n := len(p.queue[p.head].packet)
			if len(batch) > 0 && p.tokens < float64(n) {
				break
			}
			p.tokens -= float64(n)
			p.bytes -= n
			batch = append(batch, p.queue[p.head])
			p.queue[p.head] = pacedDatagram{}
			p.head++
		}
		if p.head == len(p.queue) {
			p.queue, p.head = p.queue[:0], 0
		}
		write := p.write
		p.mu.Unlock()
		for i, d := range batch {
			_ = write(d.packet, d.to)
			batch[i] = pacedDatagram{}
		}
	}
}

// close drops what the pacer holds; it sends nothing more.
func (p *legPacer) close() {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.closed = true
}
