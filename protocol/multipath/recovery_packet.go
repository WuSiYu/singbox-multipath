package multipath

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/pipe"
)

const (
	recoveryUDPHeader = 64
	recoveryFragment  = 900
	recoveryUDPPing   = 1
	recoveryUDPPong   = 2
	recoveryUDPData   = 3
	recoveryUDPClose  = 4
	// Kinds 5 and 6 were the datagram copies of v16b-dev.3, no longer
	// sent since dev.4 and no longer accepted.
	// small_flow_datagrams. Their payload starts with the session's
	// packet number on the leg (zero for an ack), which the receiving
	// session acknowledges (datagram_ack.go). A segment is TCP session data (seq its
	// connection sequence number; offset and total its FEC batch's index
	// and length, or zero); an ack is a feedback frame with SACKs and leg
	// reports; a parity shard belongs to the FEC batch of length total
	// starting at seq, offset is its index.
	recoveryUDPSegment = 8
	recoveryUDPAck     = 9
	recoveryUDPParity  = 10
	datagramCounter    = 4
	// An authenticated UDP challenge (UDPPing / UDPPong when psk is set)
	// carries an 8-byte Unix timestamp and a 16-byte truncated HMAC-SHA256
	// over the 64-byte SMU8 header plus timestamp.
	recoveryUDPAuthTagSize = 16
	recoveryUDPAuthSize    = 8 + recoveryUDPAuthTagSize
	// maxFeedbackDatagram is a feedback frame with its SACKs, per-leg
	// acknowledgements and leg reports.
	maxFeedbackDatagram = maxFlowSize + 1 + maxFlowSACKs*flowNACKSize + 1 + maxLegs*ackBlockSize + 1 + maxLegs*legReportSize
)

// countedKind reports a session datagram kind that carries the leg counter.
func countedKind(kind byte) bool { return kind >= recoveryUDPSegment && kind <= recoveryUDPParity }

// duplicateBudget classifies a UDP association, per direction, as small or
// bulk, like a TCP flow: a token bucket refilled at the small flow rate with
// a burst of udpSmallBurst. A small association's datagrams go on every leg
// carrying small flows; once it sends faster it is bulk and goes on one leg,
// for good or, with fallback, until it slowed down again: games and voice
// stay small, a QUIC download does not.
type duplicateBudget struct {
	access   sync.Mutex
	rate     float64 // bytes/s
	fallback bool
	at       time.Time
	tokens   float64
	bulk     atomic.Bool
	lowSince time.Time
	lowBytes int
}

const udpSmallBurst = 64 << 10

func newDuplicateBudget(rate uint64, fallback bool) *duplicateBudget {
	if rate == 0 {
		return nil
	}
	return &duplicateBudget{rate: float64(rate), fallback: fallback}
}

// allow reports whether a datagram of n bytes is duplicated: the
// association is still small.
func (b *duplicateBudget) allow(n int) bool {
	if b == nil {
		return false
	}
	b.access.Lock()
	defer b.access.Unlock()
	now := time.Now()
	if b.at.IsZero() {
		b.at, b.tokens = now, udpSmallBurst
	}
	b.tokens = min(udpSmallBurst, b.tokens+b.rate*now.Sub(b.at).Seconds())
	b.at = now
	if b.bulk.Load() {
		if !b.fallback {
			return false
		}
		if b.lowSince.IsZero() {
			b.lowSince, b.lowBytes = now, 0
		}
		b.lowBytes += n
		if elapsed := now.Sub(b.lowSince); elapsed >= fallbackWindow {
			if float64(b.lowBytes)/elapsed.Seconds()*2 < b.rate {
				b.bulk.Store(false)
				b.tokens = udpSmallBurst
			}
			b.lowSince, b.lowBytes = now, 0
		}
		if b.bulk.Load() {
			return false
		}
	}
	b.tokens -= float64(n)
	if b.tokens < 0 {
		b.bulk.Store(true)
		b.lowSince = time.Time{}
		return false
	}
	return true
}

// isBulk reports an association classified bulk; nil budgets (no small
// flow rate) make every association bulk.
func (b *duplicateBudget) isBulk() bool {
	return b == nil || b.bulk.Load()
}

// duplicateLegs are the legs a small association's datagram sent on path is
// duplicated on: every other usable leg carrying small flows.
func duplicateLegs(path, usable, active byte) []byte {
	var out []byte
	for id := byte(0); id < maxLegs; id++ {
		if id != path && usable&active&(1<<id) != 0 {
			out = append(out, id)
		}
	}
	return out
}

// recoveryAssemblySlots bounds incomplete datagrams per association.
const recoveryAssemblySlots = 4

// Recovery UDP is datagram transport, never a reliable MP DATA stream. Small
// fragments avoid depending on outer IP fragmentation; incomplete packets are
// discarded without retransmission or head-of-line blocking.
type recoveryDatagram struct {
	kind, leg      byte
	group, session [16]byte
	state          recoveryState
	seq            uint64
	offset, total  uint16
	address        M.Socksaddr
	counter        uint32 // countedKind only: the sender's datagram counter on the leg
	data           []byte
}

func (d recoveryDatagram) encode() ([]byte, error) {
	address := ""
	if d.kind == recoveryUDPData {
		address = d.address.String()
	}
	feedback := d.kind == recoveryUDPAck
	limit := recoveryFragment
	if feedback {
		limit = maxFeedbackDatagram
	} else if countedKind(d.kind) {
		limit = datagramPayload
	}
	if len(address) > 256 || len(d.data) > limit {
		return nil, errors.New("invalid recovery datagram length")
	}
	if d.kind != recoveryUDPData && !countedKind(d.kind) {
		authOK := (d.kind == recoveryUDPPing || d.kind == recoveryUDPPong) && len(d.data) == recoveryUDPAuthSize
		if d.kind < recoveryUDPPing || d.kind > recoveryUDPClose || (len(d.data) != 0 && !authOK) || d.offset != 0 || d.total != 0 {
			return nil, errors.New("invalid recovery control")
		}
	}
	counter := 0
	if countedKind(d.kind) {
		counter = datagramCounter
	}
	p := make([]byte, recoveryUDPHeader+len(address)+counter+len(d.data))
	copy(p, "SMU8")
	p[4], p[5] = d.kind, d.leg
	copy(p[6:22], d.group[:])
	copy(p[22:38], d.session[:])
	binary.BigEndian.PutUint64(p[38:46], d.state.epoch)
	p[46], p[47], p[62], p[63] = d.state.mask, d.state.udp, d.state.udpMask, d.state.udpDown
	binary.BigEndian.PutUint64(p[48:56], d.seq)
	binary.BigEndian.PutUint16(p[56:58], d.offset)
	binary.BigEndian.PutUint16(p[58:60], d.total)
	binary.BigEndian.PutUint16(p[60:62], uint16(len(address)))
	copy(p[64:], address)
	if !d.state.valid() {
		return nil, errors.New("invalid recovery state")
	}
	if counter > 0 {
		binary.BigEndian.PutUint32(p[64:68], d.counter)
	}
	copy(p[64+len(address)+counter:], d.data)
	return p, nil
}

func (d recoveryDatagram) encodeAuthenticated(psk string, now time.Time) ([]byte, error) {
	if d.kind != recoveryUDPPing && d.kind != recoveryUDPPong {
		return nil, errors.New("invalid authenticated recovery datagram kind")
	}
	var auth [recoveryUDPAuthSize]byte
	binary.BigEndian.PutUint64(auth[:8], uint64(now.Unix()))
	d.data = auth[:]
	p, err := d.encode()
	if err != nil {
		return nil, err
	}
	var sum [sha256.Size]byte
	mac := hmac.New(sha256.New, []byte(psk))
	mac.Write(p[:recoveryUDPHeader+8])
	mac.Sum(sum[:0])
	copy(p[recoveryUDPHeader+8:], sum[:recoveryUDPAuthTagSize])
	return p, nil
}

func verifyRecoveryUDPAuth(raw []byte, psk string, now time.Time, checkSkew bool) bool {
	if len(raw) != recoveryUDPHeader+recoveryUDPAuthSize {
		return false
	}
	var sum [sha256.Size]byte
	mac := hmac.New(sha256.New, []byte(psk))
	mac.Write(raw[:recoveryUDPHeader+8])
	mac.Sum(sum[:0])
	if !hmac.Equal(sum[:recoveryUDPAuthTagSize], raw[recoveryUDPHeader+8:]) {
		return false
	}
	if checkSkew {
		at := time.Unix(int64(binary.BigEndian.Uint64(raw[recoveryUDPHeader:recoveryUDPHeader+8])), 0)
		if skew := now.Sub(at); skew > helloAuthSkew || skew < -helloAuthSkew {
			return false
		}
	}
	return true
}

func decodeRecoveryDatagram(p []byte) (d recoveryDatagram, err error) {
	if len(p) < recoveryUDPHeader || string(p[:4]) != "SMU8" || p[5] >= maxLegs {
		return d, errors.New("invalid recovery datagram")
	}
	d.kind, d.leg = p[4], p[5]
	copy(d.group[:], p[6:22])
	copy(d.session[:], p[22:38])
	d.state = recoveryState{epoch: binary.BigEndian.Uint64(p[38:46]), mask: p[46], udp: p[47], udpMask: p[62], udpDown: p[63]}
	if !d.state.valid() {
		return d, errors.New("invalid recovery datagram")
	}
	d.seq = binary.BigEndian.Uint64(p[48:56])
	d.offset = binary.BigEndian.Uint16(p[56:58])
	d.total = binary.BigEndian.Uint16(p[58:60])
	n := int(binary.BigEndian.Uint16(p[60:62]))
	if n > 256 || 64+n > len(p) {
		return d, errors.New("invalid recovery address")
	}
	d.data = p[64+n:]
	if countedKind(d.kind) {
		if n != 0 || len(d.data) <= datagramCounter {
			return d, errors.New("invalid recovery session datagram")
		}
		d.counter = binary.BigEndian.Uint32(d.data)
		d.data = d.data[datagramCounter:]
		total, index := int(d.total), int(d.offset)
		switch d.kind {
		case recoveryUDPSegment:
			if len(d.data) > datagramPayload || total == 0 && index != 0 || total > fecMaxBatch {
				return d, errors.New("invalid recovery session datagram")
			}
			if total > 0 {
				if size, k := batchGeometry(total); index >= k || len(d.data) != min(size, total-index*size) {
					return d, errors.New("invalid recovery batch piece")
				}
			}
		case recoveryUDPAck:
			if len(d.data) > maxFeedbackDatagram || total != 0 || index != 0 {
				return d, errors.New("invalid recovery session datagram")
			}
		case recoveryUDPParity:
			if size, _ := batchGeometry(max(total, 1)); total == 0 || total > fecMaxBatch || index >= fecMaxShards || len(d.data) != size {
				return d, errors.New("invalid recovery parity shard")
			}
		}
		return d, nil
	}
	if d.kind != recoveryUDPData {
		authOK := (d.kind == recoveryUDPPing || d.kind == recoveryUDPPong) && len(d.data) == recoveryUDPAuthSize
		if d.kind < recoveryUDPPing || d.kind > recoveryUDPClose || n != 0 || (len(d.data) != 0 && !authOK) || d.offset != 0 || d.total != 0 {
			return d, errors.New("invalid recovery control")
		}
		return d, nil
	}
	d.address = M.ParseSocksaddr(string(p[64 : 64+n]))
	if !d.address.IsValid() || d.address.Port == 0 || d.total > 65507 || int(d.offset) > int(d.total) || int(d.offset)%recoveryFragment != 0 || len(d.data) != min(recoveryFragment, int(d.total)-int(d.offset)) || (d.total > 0 && d.offset == d.total) {
		return d, errors.New("invalid recovery fragment")
	}
	return d, nil
}

type recoveryAssembly struct {
	data      []byte
	address   M.Socksaddr
	seen      [73]bool
	remaining int
	at        time.Time
	legBytes  [maxLegs]int
}

type recoveryPacketConn struct {
	id                          [16]byte
	memory                      *memoryBudget
	mu                          sync.Mutex
	parts                       map[uint64]*recoveryAssembly
	recent                      [128]uint64
	highest                     uint64
	queue                       chan *recoveryAssembly
	done                        chan struct{}
	once                        sync.Once
	readDeadline, writeDeadline pipe.Deadline
	send                        func(recoveryDatagram) error
	onClose                     func()
	onReceive                   func(byte, int)
	onCopy                      func(leg byte, first bool) // every arriving fragment copy; first: it completed its datagram
	duplicate                   *duplicateBudget           // small or bulk, this side's direction
	sequence                    atomic.Uint64
	lastActivity                atomic.Int64
}

// recoveryRestartGap is a sequence distance no association covers by
// itself (one datagram per number); see deliver.
const recoveryRestartGap = 1 << 32

func newRecoveryPacketConn(id [16]byte, memory *memoryBudget, send func(recoveryDatagram) error, closeFunc func()) (*recoveryPacketConn, error) {
	if !memory.reservePage(4096, true) {
		return nil, errMemoryLimit
	}
	c := &recoveryPacketConn{id: id, memory: memory, parts: make(map[uint64]*recoveryAssembly), queue: make(chan *recoveryAssembly, 32), done: make(chan struct{}), readDeadline: pipe.MakeDeadline(), writeDeadline: pipe.MakeDeadline(), send: send, onClose: closeFunc}
	// Sequences start from the wall clock, not 1: an association the
	// server recreates (after its restart, an idle expiry or a lost close)
	// keeps numbering above the old one, which the receiver's duplicate
	// window would otherwise discard until the counts met.
	c.sequence.Store(uint64(time.Now().UnixNano()))
	c.lastActivity.Store(monoNanos(time.Now()))
	return c, nil
}

func (c *recoveryPacketConn) deliver(d recoveryDatagram, now time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	select {
	case <-c.done:
		return
	default:
	}
	// recent remembers one sequence per slot, so only the last 128 numbers
	// can be told apart; highest-128 already shares highest's slot.
	if c.onCopy != nil && d.leg < maxLegs {
		c.onCopy(d.leg, false)
	}
	// Far below the window, it comes from an association the server
	// recreated after its clock went back: the numbering starts over.
	if d.seq < c.highest && c.highest-d.seq > recoveryRestartGap {
		c.highest, c.recent = 0, [128]uint64{}
	}
	if d.seq == 0 || c.recent[d.seq%128] == d.seq || (c.highest >= 128 && d.seq <= c.highest-128) {
		return
	}
	c.expireLocked(now)
	p := c.parts[d.seq]
	if p == nil {
		// A datagram that fits one fragment completes at once and needs no
		// slot. Otherwise the oldest incomplete datagram gives way: one whose
		// fragment was lost must not block later datagrams until it expires.
		if len(c.parts) >= recoveryAssemblySlots && (d.offset != 0 || len(d.data) != int(d.total)) {
			c.evictOldestLocked()
		}
		storage := c.memory.tryAcquireOther(max(1, int(d.total)) + 512)
		if storage == nil {
			return
		}
		p = &recoveryAssembly{data: storage[:int(d.total)], address: d.address, remaining: max(1, (int(d.total)+recoveryFragment-1)/recoveryFragment), at: now}
		c.parts[d.seq] = p
	}
	if len(p.data) != int(d.total) || p.address != d.address {
		return
	}
	index := int(d.offset) / recoveryFragment
	if p.seen[index] {
		return
	}
	p.seen[index] = true
	p.remaining--
	p.legBytes[d.leg] += len(d.data)
	copy(p.data[int(d.offset):], d.data)
	if p.remaining != 0 {
		return
	}
	delete(c.parts, d.seq)
	if c.onCopy != nil && d.leg < maxLegs {
		c.onCopy(d.leg, true)
	}
	c.highest = max(c.highest, d.seq)
	c.recent[d.seq%128] = d.seq
	c.lastActivity.Store(monoNanos(now))
	select {
	case c.queue <- p:
		if c.onReceive != nil {
			for id, n := range p.legBytes {
				c.onReceive(byte(id), n)
			}
		}
	default:
		c.memory.releaseOther(p.data)
	}
}

func (c *recoveryPacketConn) evictOldestLocked() {
	var oldest uint64
	var found *recoveryAssembly
	for seq, p := range c.parts {
		if found == nil || p.at.Before(found.at) || p.at.Equal(found.at) && seq < oldest {
			oldest, found = seq, p
		}
	}
	if found != nil {
		c.memory.releaseOther(found.data)
		delete(c.parts, oldest)
	}
}

func (c *recoveryPacketConn) expireLocked(now time.Time) {
	for id, p := range c.parts {
		if now.Sub(p.at) >= 5*time.Second {
			c.memory.releaseOther(p.data)
			delete(c.parts, id)
		}
	}
}
func (c *recoveryPacketConn) expire(now time.Time) { c.mu.Lock(); c.expireLocked(now); c.mu.Unlock() }

func (c *recoveryPacketConn) read() (*recoveryAssembly, error) {
	select {
	case <-c.done:
		return nil, net.ErrClosed
	default:
	}
	select {
	case p := <-c.queue:
		return p, nil
	case <-c.done:
		return nil, net.ErrClosed
	case <-c.readDeadline.Wait():
		return nil, os.ErrDeadlineExceeded
	}
}
func (c *recoveryPacketConn) ReadFrom(b []byte) (int, net.Addr, error) {
	p, err := c.read()
	if err != nil {
		return 0, nil, err
	}
	defer c.memory.releaseOther(p.data)
	return copy(b, p.data), p.address.UDPAddr(), nil
}
func (c *recoveryPacketConn) ReadPacket(b *buf.Buffer) (M.Socksaddr, error) {
	p, err := c.read()
	if err != nil {
		return M.Socksaddr{}, err
	}
	defer c.memory.releaseOther(p.data)
	if b.FreeLen() < len(p.data) {
		return M.Socksaddr{}, io.ErrShortBuffer
	}
	_, err = b.Write(p.data)
	return p.address, err
}
func (c *recoveryPacketConn) WriteTo(p []byte, addr net.Addr) (int, error) {
	if len(p) > 65507 {
		return 0, errors.New("UDP payload exceeds 65507 bytes")
	}
	select {
	case <-c.done:
		return 0, net.ErrClosed
	case <-c.writeDeadline.Wait():
		return 0, os.ErrDeadlineExceeded
	default:
	}
	d := recoveryDatagram{kind: recoveryUDPData, session: c.id, seq: c.sequence.Add(1), total: uint16(len(p)), address: M.SocksaddrFromNet(addr)}
	if !d.address.IsValid() || d.address.Port == 0 {
		return 0, errors.New("invalid UDP destination")
	}
	for offset := 0; ; offset += recoveryFragment {
		d.offset = uint16(offset)
		d.data = p[offset:min(len(p), offset+recoveryFragment)]
		if err := c.send(d); err != nil {
			return 0, err
		}
		if offset+recoveryFragment >= len(p) {
			break
		}
	}
	c.lastActivity.Store(monoNanos(time.Now()))
	return len(p), nil
}
func (c *recoveryPacketConn) WritePacket(b *buf.Buffer, addr M.Socksaddr) error {
	defer b.Release()
	_, err := c.WriteTo(b.Bytes(), addr)
	return err
}
func (c *recoveryPacketConn) Close() error {
	c.once.Do(func() {
		c.mu.Lock()
		close(c.done)
		for _, p := range c.parts {
			c.memory.releaseOther(p.data)
		}
		clear(c.parts)
		for {
			select {
			case p := <-c.queue:
				c.memory.releaseOther(p.data)
			default:
				c.mu.Unlock()
				c.memory.releaseSession(4096)
				if c.onClose != nil {
					c.onClose()
				}
				return
			}
		}
	})
	return nil
}
func (c *recoveryPacketConn) LocalAddr() net.Addr                { return &net.UDPAddr{} }
func (c *recoveryPacketConn) SetReadDeadline(t time.Time) error  { c.readDeadline.Set(t); return nil }
func (c *recoveryPacketConn) SetWriteDeadline(t time.Time) error { c.writeDeadline.Set(t); return nil }
func (c *recoveryPacketConn) SetDeadline(t time.Time) error {
	c.readDeadline.Set(t)
	c.writeDeadline.Set(t)
	return nil
}
