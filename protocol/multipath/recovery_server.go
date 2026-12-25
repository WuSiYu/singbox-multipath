package multipath

import (
	"container/list"
	"context"
	"encoding/binary"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

type recoveryServerGroup struct {
	i              *Inbound
	id             [16]byte
	policy         recoveryPolicy
	dgState        datagramLegState  // per-leg datagram round trips, loss and the client's reports
	pacers         [maxLegs]legPacer // the sessions' datagrams per leg (datagram_pacer.go)
	mu             sync.Mutex
	controls       [maxLegs]net.Conn
	sources        [maxLegs]M.Socksaddr
	sourceSequence [maxLegs]uint64
	packets        map[[16]byte]*recoveryPacketConn
	closedPackets  map[[16]byte]time.Time
	closedTCP      map[[16]byte]time.Time
	tcpSessions    list.List // round-robin ownership queries; protected by mu
	lastSeen       time.Time
	lease          time.Duration
	closed         bool
	udpPolicy      directionPolicy // download policy of the latest control hello
}

func (i *Inbound) recoveryGroup(id [16]byte) *recoveryServerGroup {
	i.recoveryMu.Lock()
	defer i.recoveryMu.Unlock()
	return i.recoveryGroups[id]
}

func (i *Inbound) serveRecoveryControl(conn net.Conn, h helloMessage, onClose N.CloseHandlerFunc) {
	if !h.Recovery || h.Group == [16]byte{} || h.Group != h.Session || h.Create || h.FrameSize != 1 {
		i.rejectHello(conn, onClose, helloRejectSessionMismatch, errors.New("invalid multipath recovery control hello"), h.Version)
		return
	}
	i.recoveryMu.Lock()
	g := i.recoveryGroups[h.Group]
	if g == nil {
		if i.recoveryClosed || !i.cfg.Memory.reservePage(32768, true) {
			i.recoveryMu.Unlock()
			i.rejectHello(conn, onClose, helloRejectLegUnavailable, errMemoryLimit, h.Version)
			return
		}
		g = &recoveryServerGroup{i: i, id: h.Group, packets: make(map[[16]byte]*recoveryPacketConn), closedPackets: make(map[[16]byte]time.Time), closedTCP: make(map[[16]byte]time.Time), lastSeen: time.Now(), lease: 2 * time.Minute}
		g.initPacers()
		i.recoveryGroups[h.Group] = g
	}
	i.recoveryMu.Unlock()
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
		return
	}
	previous := g.controls[h.LegID]
	g.controls[h.LegID] = conn
	g.udpPolicy = h.Policy.Download
	g.mu.Unlock()
	if previous != nil {
		previous.Close()
	}
	defer func() {
		conn.Close()
		g.mu.Lock()
		if g.controls[h.LegID] == conn {
			g.controls[h.LegID] = nil
		}
		g.mu.Unlock()
		if onClose != nil {
			onClose(nil)
		}
	}()
	if err := writeHelloResponse(conn, helloResponse{Status: helloStatusOK, FrameSize: 1, PolicyDigest: h.Policy.digest(), Version: h.Version}); err != nil {
		return
	}
	var queries recoverySessionQueries
	for {
		g.mu.Lock()
		lease := g.lease
		g.mu.Unlock()
		_ = conn.SetDeadline(time.Now().Add(lease))
		message, absent, err := readRecoveryRequest(conn)
		if err != nil || (queries.count < 64 && absent>>queries.count != 0) {
			return
		}
		lease = time.Duration(binary.BigEndian.Uint64(message[18:26]))
		state := recoveryState{epoch: binary.BigEndian.Uint64(message[8:16]), mask: message[16], udp: message[17], udpMask: message[26], udpDown: message[27]}
		if lease < 2*time.Minute || lease > 2*time.Hour || !state.valid() || binary.BigEndian.Uint16(message[28:]) != 0 {
			return
		}
		now := time.Now()
		g.mu.Lock()
		g.lease = lease
		g.lastSeen = now
		g.mu.Unlock()
		g.policy.update(state)
		g.releaseAbsentSessions(queries, absent, now)
		queries = g.sessionQueries(now)
		if err := writeRecoveryResponse(conn, message, queries); err != nil {
			return
		}
	}
}

func (i *Inbound) NewPacket(buffer *buf.Buffer, source M.Socksaddr) {
	defer buffer.Release()
	// allowed_ips covers the recovery UDP relay as well as TCP legs.
	if !i.sourceAllowed(source) {
		return
	}
	raw := buffer.Bytes()
	d, err := decodeRecoveryDatagram(raw)
	if err != nil {
		return
	}
	g := i.recoveryGroup(d.group)
	if g == nil {
		return
	}
	if d.kind == recoveryUDPPong {
		return
	}
	var authNow time.Time
	if d.kind == recoveryUDPPing && i.psk != "" {
		authNow = time.Now()
		if i.clock != nil {
			authNow = i.clock()
		}
		if !verifyRecoveryUDPAuth(raw, i.psk, authNow, true) {
			return
		}
	}
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.lastSeen = time.Now()
	if d.kind == recoveryUDPPing && d.seq > g.sourceSequence[d.leg] {
		g.sources[d.leg] = source
		g.sourceSequence[d.leg] = d.seq
	}
	// Native UDP addresses are established only by a challenge on that leg.
	// Old packets cannot retarget server replies after rebinding or failback.
	known := g.sources[d.leg] == source
	g.mu.Unlock()
	if !known {
		return
	}
	g.policy.update(d.state)
	switch d.kind {
	case recoveryUDPPing:
		reply := d
		reply.kind = recoveryUDPPong
		reply.data = nil
		if i.psk != "" {
			_ = g.writeAuthenticatedTo(reply, source, i.psk, authNow)
		} else {
			_ = g.writeTo(reply, source)
		}
	case recoveryUDPData:
		g.receive(d, source)
	case recoveryUDPClose:
		g.mu.Lock()
		c := g.packets[d.session]
		g.mu.Unlock()
		if c != nil {
			c.Close()
		}
	case recoveryUDPSegment, recoveryUDPAck, recoveryUDPParity:
		g.i.access.Lock()
		session := g.i.sessions[d.session]
		g.i.access.Unlock()
		if session == nil || session.group != g {
			return
		}
		switch d.kind {
		case recoveryUDPSegment:
			session.core.receiveDatagram(d.leg, d.counter, d.seq, int(d.offset), int(d.total), d.data)
		case recoveryUDPParity:
			session.core.receiveParity(d.leg, d.counter, d.seq, int(d.offset), int(d.total), d.data)
		default:
			session.core.receiveDatagramFeedback(d.data)
		}
	}
}

// datagramLegs is the legs on which datagram copies of TCP sessions
// (small_flow_datagrams) can go now: the client's UDP works on them and
// their native address is known.
func (g *recoveryServerGroup) datagramLegs() byte {
	state := g.policy.snapshot()
	g.mu.Lock()
	defer g.mu.Unlock()
	var legs byte
	for id := byte(0); id < maxLegs; id++ {
		if state.udpMask&(1<<id) != 0 && g.sources[id].IsValid() && !g.closed {
			legs |= 1 << id
		}
	}
	return legs
}

// sendSession sends a datagram of a TCP session's data, parity or feedback
// with packet number pn on leg, through the leg's pacer, and reports
// whether it was queued.
func (g *recoveryServerGroup) sendSession(session [16]byte, kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
	state := g.policy.snapshot()
	g.mu.Lock()
	source := g.sources[leg%maxLegs]
	closed := g.closed
	g.mu.Unlock()
	if closed || leg >= maxLegs || state.udpMask&(1<<leg) == 0 || !source.IsValid() {
		return false
	}
	d := recoveryDatagram{kind: kind, leg: leg, group: g.id, session: session, state: state, counter: pn, seq: seq, offset: index, total: total, data: data}
	return g.writePaced(leg, d, source) == nil
}

// datagramPaths is what the server's sessions send by: each leg's loss and
// round trip as the group's sessions measured them.
func (g *recoveryServerGroup) datagramPaths() [maxLegs]datagramPath {
	var paths [maxLegs]datagramPath
	for id := range paths {
		paths[id].loss, _ = g.dgState.lossEstimate(id)
		paths[id].rtt = g.dgState.rtt[id].get().srtt
	}
	return paths
}

var errPacerFull = errors.New("multipath datagram pacer full")

// initPacers sets each leg's pacer up to write to the listener's socket at
// the rate the client reports for the leg.
func (g *recoveryServerGroup) initPacers() {
	for id := range g.pacers {
		g.pacers[id].init(func() float64 {
			// The client counts what arrived; what the leg lost was sent too.
			loss, _ := g.dgState.lossEstimate(id)
			return g.dgState.peerBurstRate(id, time.Now()) / (1 - min(loss, 0.5))
		}, func(p []byte, to netip.AddrPort) error {
			conn := g.i.listener.UDPConn()
			if conn == nil {
				return net.ErrClosed
			}
			_, err := conn.WriteToUDPAddrPort(p, to)
			return err
		})
	}
}

// writePaced writes a session datagram on leg id through its pacer.
func (g *recoveryServerGroup) writePaced(id byte, d recoveryDatagram, source M.Socksaddr) error {
	if g.i.listener.UDPConn() == nil || !source.IsIP() {
		return g.writeTo(d, source)
	}
	p, err := d.encode()
	if err != nil {
		return err
	}
	if !g.pacers[id].send(p, source.AddrPort()) {
		return errPacerFull
	}
	return nil
}

func (g *recoveryServerGroup) writeTo(d recoveryDatagram, source M.Socksaddr) error {
	p, err := d.encode()
	if err != nil {
		return err
	}
	return g.writeRawTo(p, source)
}

func (g *recoveryServerGroup) writeAuthenticatedTo(d recoveryDatagram, source M.Socksaddr, psk string, now time.Time) error {
	p, err := d.encodeAuthenticated(psk, now)
	if err != nil {
		return err
	}
	return g.writeRawTo(p, source)
}

func (g *recoveryServerGroup) writeRawTo(p []byte, source M.Socksaddr) error {
	// Written to the socket directly: the listener's packet writer queues
	// 64 datagrams for all clients and silently drops the rest, which a
	// burst of copies (fragments times legs) or of relay replies overflows,
	// taking challenge replies with it.
	if conn := g.i.listener.UDPConn(); conn != nil && source.IsIP() {
		_, err := conn.WriteToUDPAddrPort(p, source.AddrPort())
		return err
	}
	return g.i.listener.PacketWriter().WritePacket(buf.As(p), source)
}

func (g *recoveryServerGroup) receive(d recoveryDatagram, source M.Socksaddr) {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	if _, closed := g.closedPackets[d.session]; closed {
		g.mu.Unlock()
		_ = g.writeTo(recoveryDatagram{kind: recoveryUDPClose, group: g.id, session: d.session, leg: d.leg}, source)
		return
	}
	c := g.packets[d.session]
	created := false
	if c == nil {
		if !g.i.cfg.Memory.reservePage(128, true) {
			g.mu.Unlock()
			return
		}
		var err error
		duplicate := newDuplicateBudget(g.udpPolicy.SmallBytesPS, g.udpPolicy.BulkFallback)
		active := g.udpPolicy.activeMask()
		c, err = newRecoveryPacketConn(d.session, g.i.cfg.Memory, func(reply recoveryDatagram) error {
			reply.group = g.id
			reply.state = g.policy.snapshot()
			reply.leg = reply.state.udpDown
			g.mu.Lock()
			address := g.sources[reply.leg]
			closed := g.closed
			g.mu.Unlock()
			if closed {
				return net.ErrClosed
			}
			if !address.IsValid() {
				return nil
			}
			// An outer send error does not destroy the target-side UDP socket.
			_ = g.writeTo(reply, address)
			// A small association's replies also go on the other usable
			// legs carrying small flows.
			if legs := duplicateLegs(reply.leg, reply.state.udpMask, active); len(legs) > 0 && duplicate.allow(len(reply.data)) {
				for _, leg := range legs {
					g.mu.Lock()
					other := g.sources[leg]
					g.mu.Unlock()
					if other.IsValid() {
						reply.leg = leg
						_ = g.writeTo(reply, other)
					}
				}
			}
			return nil
		}, func() {
			g.mu.Lock()
			delete(g.packets, d.session)
			if !g.closed {
				g.closedPackets[d.session] = time.Now()
			}
			closed := g.closed
			path := byte(g.policy.udpDown.Load())
			address := g.sources[path]
			g.mu.Unlock()
			if !closed && address.IsValid() {
				_ = g.writeTo(recoveryDatagram{kind: recoveryUDPClose, group: g.id, session: d.session, leg: path}, address)
			}
		})
		if err != nil {
			g.i.cfg.Memory.releaseSession(128)
			g.mu.Unlock()
			return
		}
		c.duplicate = duplicate
		g.packets[d.session] = c
		created = true
	}
	g.mu.Unlock()
	c.deliver(d, time.Now())
	if created {
		metadata := adapter.InboundContext{Inbound: g.i.Tag(), InboundType: g.i.Type(), Source: source, Destination: d.address, Network: N.NetworkUDP}
		go g.i.router.RoutePacketConnectionEx(log.ContextWithNewID(g.i.ctx), c, metadata, func(error) { c.Close() })
	}
}

func (g *recoveryServerGroup) close() {
	g.mu.Lock()
	if g.closed {
		g.mu.Unlock()
		return
	}
	g.closed = true
	for id := range g.pacers {
		g.pacers[id].close()
	}
	recordBytes := int64(len(g.closedPackets)+len(g.packets)+len(g.closedTCP)) * 128
	var packets []*recoveryPacketConn
	for _, c := range g.packets {
		packets = append(packets, c)
	}
	controls := g.controls
	g.mu.Unlock()
	for _, c := range controls {
		if c != nil {
			c.Close()
		}
	}
	for _, c := range packets {
		c.Close()
	}
	g.i.access.Lock()
	var cores []*mpCore
	for _, s := range g.i.sessions {
		if s.group == g {
			cores = append(cores, s.core)
		}
	}
	g.i.access.Unlock()
	for _, c := range cores {
		c.Close()
	}
	g.i.cfg.Memory.releaseSession(32768 + recordBytes)
}

func (i *Inbound) recoveryMaintenance(ctx context.Context) {
	for recoveryWait(ctx, time.Second) {
		now := time.Now()
		i.expireClosedSessions(now)
		i.recoveryMu.Lock()
		var expired []*recoveryServerGroup
		var live []*recoveryServerGroup
		for id, g := range i.recoveryGroups {
			g.mu.Lock()
			stale := now.Sub(g.lastSeen) >= g.lease
			g.mu.Unlock()
			if stale {
				delete(i.recoveryGroups, id)
				expired = append(expired, g)
			} else {
				live = append(live, g)
			}
		}
		i.recoveryMu.Unlock()
		for _, g := range expired {
			g.close()
		}
		for _, g := range live {
			g.mu.Lock()
			if g.closed {
				g.mu.Unlock()
				continue
			}
			for id, at := range g.closedTCP {
				if !at.IsZero() && now.Sub(at) >= 2*time.Minute {
					delete(g.closedTCP, id)
					g.i.cfg.Memory.releaseSession(128)
				}
			}
			var packets []*recoveryPacketConn
			for _, c := range g.packets {
				packets = append(packets, c)
			}
			for id, at := range g.closedPackets {
				if now.Sub(at) >= 2*time.Minute {
					delete(g.closedPackets, id)
					g.i.cfg.Memory.releaseSession(128)
				}
			}
			g.mu.Unlock()
			for _, c := range packets {
				c.expire(now)
				if now.Sub(monoTime(c.lastActivity.Load())) >= 5*time.Minute {
					c.Close()
				}
			}
		}
	}
}
