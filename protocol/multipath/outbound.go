package multipath

import (
	"context"
	"errors"
	"net"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/outbound"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common"
	"github.com/sagernet/sing/common/bufio"
	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"
	"github.com/sagernet/sing/service"
)

func RegisterOutbound(registry *outbound.Registry) {
	outbound.Register[option.MultipathOutboundOptions](registry, C.TypeMultipath, NewOutbound)
}

type Outbound struct {
	outbound.Adapter
	ctx              context.Context
	manager          adapter.OutboundManager
	logger           log.ContextLogger
	tags             []string
	children         []adapter.Outbound
	aggregation      M.Socksaddr
	tcpFastOpen      bool
	connectTime      [maxLegs]atomic.Int64 // moving average, nanoseconds
	legRTT           [maxLegs]atomic.Int64 // moving average of control and probe round trips, ns
	confirmed        atomic.Bool           // a hello was accepted
	versionMismatch  atomic.Bool           // the server refused our protocol version
	cfg              coreConfig
	policy           sessionPolicy
	handshakeTimeout time.Duration
	statusFile       string
	status           *outboundStatus
	failoverTimeout  time.Duration
	failbackDelay    time.Duration
	recovery         *recoveryClient
	psk              string
	clock            *helloClock // NTP time for hello timestamps; nil: the system clock
	legAttempts      [maxLegs]atomic.Uint64

	// Sessions outlive the loss of their legs, so Close ends them itself
	// instead of leaving them to redial through closed children.
	sessionsMu sync.Mutex
	sessions   map[*mpCore]struct{}
	closed     bool
}

func NewOutbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.MultipathOutboundOptions) (adapter.Outbound, error) {
	if err := replacedError(options.MultipathReplacedOptions); err != nil {
		return nil, err
	}
	if len(options.Legs) < 2 || len(options.Legs) > maxLegs {
		return nil, E.New("multipath requires 2 to ", maxLegs, " legs")
	}
	if options.Server == "" || options.ServerPort == 0 {
		return nil, E.New("missing multipath server/server_port")
	}
	smallMbps := uint32(defaultSmallFlowMbps)
	if options.SmallFlowMbps != nil {
		smallMbps = *options.SmallFlowMbps
	}
	smallFEC := options.SmallFlowDatagrams
	if options.SmallFlowFEC != nil {
		smallFEC = *options.SmallFlowFEC
	}
	base := directionPolicy{
		QueueFrames: options.QueueFrames, SmallBytesPS: uint64(smallMbps) * 1_000_000 / 8, BulkFallback: options.BulkFallback,
		SmallDatagrams: options.SmallFlowDatagrams, SmallFEC: smallFEC,
		SendBufferBytes: options.SendBufferBytes.Value(), ReceiveWindowBytes: options.ReceiveWindowBytes.Value(),
		PathStallTimeoutMin: time.Duration(options.PathStallTimeoutMin),
	}
	policy := sessionPolicy{Upload: base, Download: base}
	tags := make([]string, len(options.Legs))
	for index, leg := range options.Legs {
		if leg.Outbound == "" {
			return nil, E.New("multipath leg ", index, " has no outbound")
		}
		if slices.Contains(tags[:index], leg.Outbound) {
			return nil, E.New("multipath legs must use different outbounds: ", leg.Outbound)
		}
		tags[index] = leg.Outbound
		for _, direction := range [...]struct {
			value  string
			policy *directionPolicy
		}{{leg.Upload, &policy.Upload}, {leg.Download, &policy.Download}} {
			mode, err := parseLegMode(direction.value)
			if err != nil {
				return nil, err
			}
			switch mode {
			case legModeAll:
				direction.policy.FullMask |= 1 << index
			case legModeSmall:
				direction.policy.SmallMask |= 1 << index
			}
		}
	}
	if policy.Upload.FullMask == 0 || policy.Download.FullMask == 0 {
		return nil, E.New("no multipath leg carries all flows: set upload and download of at least one leg to all")
	}
	failoverTimeout, failbackDelay, err := recoveryDurations(time.Duration(options.FailoverTimeout), time.Duration(options.FailbackDelay))
	if err != nil {
		return nil, err
	}
	frameSize := options.FrameSize.Value()
	if frameSize == 0 {
		// 32 KiB: same throughput as 64 KiB, less memory per session and
		// shorter waits for interactive frames on a busy CPU.
		frameSize = 32 * 1024
	}
	if frameSize < 1024 || frameSize > maxFramePayload {
		return nil, E.New("invalid frame_size")
	}
	if err := policy.validate(int(frameSize)); err != nil {
		return nil, err
	}
	memoryLimit, automaticMemoryLimit, memoryErr := resolveMemoryLimit(options.MemoryLimit.Value())
	if memoryErr != nil {
		logger.Warn("detect available memory for multipath: ", memoryErr, "; using 256 MiB fallback")
	}
	memory := newMemoryBudget(memoryLimit, automaticMemoryLimit)
	cfg, err := configForPolicy(memory, int(frameSize), policy.Upload, policy.Download)
	if err != nil {
		return nil, err
	}
	handshakeTimeout := time.Duration(options.HandshakeTimeout)
	if handshakeTimeout <= 0 {
		handshakeTimeout = 10 * time.Second
	}
	if handshakeTimeout < time.Second || handshakeTimeout > time.Minute {
		return nil, E.New("invalid handshake_timeout")
	}
	return &Outbound{
		Adapter:          outbound.NewAdapter(C.TypeMultipath, tag, []string{N.NetworkTCP, N.NetworkUDP}, append([]string(nil), tags...)),
		ctx:              ctx,
		manager:          service.FromContext[adapter.OutboundManager](ctx),
		logger:           logger,
		tags:             tags,
		aggregation:      M.ParseSocksaddrHostPort(options.Server, options.ServerPort),
		tcpFastOpen:      options.TCPFastOpen == nil || *options.TCPFastOpen,
		handshakeTimeout: handshakeTimeout,
		statusFile:       options.StatusFile,
		failoverTimeout:  failoverTimeout,
		failbackDelay:    failbackDelay,
		psk:              options.PSK,
		clock:            newHelloClock(ntp.TimeFuncFromContext(ctx)),
		cfg:              cfg,
		policy:           policy}, nil
}

func (o *Outbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	o.children = make([]adapter.Outbound, len(o.tags))
	for index, tag := range o.tags {
		child, loaded := o.manager.Outbound(tag)
		if !loaded {
			return E.New("multipath child outbound not found: ", tag)
		}
		if !slices.Contains(child.Network(), N.NetworkTCP) {
			return E.New("multipath child does not support TCP: ", tag)
		}
		if !slices.Contains(child.Network(), N.NetworkUDP) {
			o.logger.Warn("multipath child ", tag, " does not relay UDP: UDP uses the other legs")
		}
		o.children[index] = child
	}
	// Datagram copies of TCP data help only where the child relays UDP
	// natively; a UDP stream relayed over TCP (Trojan, VLESS, VMess,
	// Shadowsocks UoT) has the head-of-line blocking they avoid. The mask
	// travels in the policy, so the server copies on the same legs.
	if o.policy.Upload.SmallDatagrams {
		var legs uint8
		for index, child := range o.children {
			if nativeUDPChild(child.Type()) {
				legs |= 1 << index
			}
		}
		if legs == 0 {
			o.logger.Warn("multipath small_flow_datagrams: no leg relays UDP natively (Hysteria2, TUIC, WireGuard, direct or SOCKS); no datagram copies are sent")
		}
		o.policy.Upload.DatagramLegs, o.policy.Download.DatagramLegs = legs, legs
		o.cfg.DatagramLegMask = legs
	}
	scope.Add(o.Close)
	var err error
	o.recovery, err = newRecoveryClient(o)
	if err != nil {
		return err
	}
	o.cfg.Recovery = &o.recovery.policy
	if o.statusFile != "" {
		var legTypes [maxLegs]string
		for index, child := range o.children {
			legTypes[index] = child.Type()
		}
		o.status = newOutboundStatus(o.statusFile, outboundStatusConfig{
			tag:              o.Tag(),
			aggregation:      o.aggregation.String(),
			tcpFastOpen:      o.tcpFastOpen,
			handshakeTimeout: o.handshakeTimeout,
			legTags:          legTagArray(o.tags),
			legTypes:         legTypes,
			cfg:              o.cfg,
			policy:           o.policy,
			recovery:         o.recovery,
			serverProtocol:   o.serverProtocol,
			attempts:         func(index int) uint64 { return o.legAttempts[index].Load() },
		})
		o.status.start(o.ctx, func(err error) {
			o.logger.Warn("write multipath status: ", err)
		})
	}
	o.cfg.Memory.startLogging(o.ctx, o.logger, "client")
	o.recovery.start()
	return nil
}

func (o *Outbound) Close() error {
	o.cfg.Memory.stopLogging()
	o.sessionsMu.Lock()
	o.closed = true
	sessions := make([]*mpCore, 0, len(o.sessions))
	for core := range o.sessions {
		sessions = append(sessions, core)
	}
	o.sessionsMu.Unlock()
	for _, core := range sessions {
		core.Close()
	}
	if o.recovery != nil {
		o.recovery.close()
	}
	return o.status.close()
}

// trackSession registers a live session until it is released, or reports
// false once the outbound is closed.
func (o *Outbound) trackSession(core *mpCore) bool {
	o.sessionsMu.Lock()
	defer o.sessionsMu.Unlock()
	if o.closed {
		return false
	}
	if o.sessions == nil {
		o.sessions = make(map[*mpCore]struct{})
	}
	o.sessions[core] = struct{}{}
	go func() {
		<-core.released
		o.sessionsMu.Lock()
		delete(o.sessions, core)
		o.sessionsMu.Unlock()
	}()
	return true
}

func (o *Outbound) DialContext(ctx context.Context, network string, destination M.Socksaddr) (net.Conn, error) {
	switch N.NetworkName(network) {
	case N.NetworkUDP:
		if o.recovery == nil {
			return nil, E.New("multipath outbound is not started")
		}
		conn, err := o.recovery.listenPacket(ctx, destination)
		if err != nil {
			return nil, err
		}
		return bufio.NewBindPacketConn(conn, destination), nil
	case N.NetworkTCP:
	default:
		return nil, E.Extend(N.ErrUnknownNetwork, network)
	}
	if len(o.children) < 2 {
		return nil, E.New("multipath outbound is not started")
	}
	return o.dialSession(ctx, destination)
}

func (o *Outbound) connectionCoreConfig(ctx context.Context, destination M.Socksaddr, sessionID [16]byte) coreConfig {
	cfg := o.cfg
	cfg.HandshakeTimeout = o.handshakeTimeout
	cfg.LegAbsentTimeout = legAbsentTimeout(o.handshakeTimeout)
	cfg.OnProtocolError = func(err error) {
		o.logger.ErrorContext(ctx, "multipath protocol error for ", destination, ": ", err)
	}
	cfg.OnBulk = func(info activationInfo, bulk bool) {
		if bulk {
			o.logger.DebugContext(ctx, "multipath upload to ", destination, " is bulk: ", info.String())
		} else {
			o.logger.DebugContext(ctx, "multipath upload to ", destination, " is small again")
		}
	}
	cfg.OnLegRTT = o.noteLegRTT
	cfg.OnLegFailure = func(legID uint8, stage legFailureStage, err error) {
		if o.status != nil {
			o.status.recordLegError(legID, string(stage), destination.String(), statusSessionID(sessionID), 0, err, time.Now())
		}
	}
	return cfg
}

func (o *Outbound) registerStatusSession(sessionID [16]byte, destination string, core *mpCore) *statusSession {
	if o.status == nil {
		return nil
	}
	return o.status.addSession(sessionID, destination, core)
}

func (o *Outbound) clientHandshake(ctx context.Context, conn net.Conn, message helloMessage) (err error) {
	if err = ctx.Err(); err != nil {
		return err
	}
	defer func() { o.noteHandshake(message, err) }()
	// A socket deadline does not observe early context cancellation. Close a
	// pending hello immediately when its owner disappears, but detach the
	// callback before handing an established connection back to the caller.
	canceled := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		_ = conn.Close()
		close(canceled)
	})
	defer func() {
		if !stop() {
			<-canceled
			err = ctx.Err()
		}
	}()
	deadline := o.clientHandshakeDeadline(ctx)
	deadlineSet, err := setClientHandshakeDeadline(conn, deadline)
	if err != nil {
		return err
	}
	if err = writeHello(conn, message); err != nil {
		return err
	}
	if !deadlineSet {
		if err = conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	response, err := readHelloResponse(conn)
	if err != nil {
		return err
	}
	if response.FrameSize != message.FrameSize || response.PolicyDigest != message.Policy.digest() {
		return E.New("multipath server did not confirm the requested frame size and directional policy")
	}
	return conn.SetDeadline(time.Time{})
}

func (o *Outbound) clientHandshakeDeadline(ctx context.Context) time.Time {
	deadline := time.Now().Add(o.handshakeTimeout)
	if contextDeadline, loaded := ctx.Deadline(); loaded && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	return deadline
}

func setClientHandshakeDeadline(conn net.Conn, deadline time.Time) (bool, error) {
	err := conn.SetDeadline(deadline)
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrInvalid) && needsHandshakeForWrite(conn) {
		return false, nil
	}
	return false, err
}

func needsHandshakeForWrite(conn net.Conn) bool {
	if N.NeedHandshakeForWrite(conn) {
		return true
	}
	// slowOpenConn exposes its lazy state through NeedHandshake. Trackers hide
	// that method on the outer net.Conn but expose it through Upstream.
	earlyConn, loaded := common.Cast[interface{ NeedHandshake() bool }](conn)
	return loaded && earlyConn.NeedHandshake()
}

func (o *Outbound) ListenPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	if o.recovery == nil {
		return nil, E.New("multipath outbound is not started")
	}
	return o.recovery.listenPacket(ctx, destination)
}

// directPacket sends UDP through the child of the leg new sessions start on,
// not through the multipath server: no leg has ever relayed UDP to it.
func (o *Outbound) directPacket(ctx context.Context, destination M.Socksaddr) (net.PacketConn, error) {
	id := o.createLeg()
	if !slices.Contains(o.children[id].Network(), N.NetworkUDP) {
		for index, other := range o.children {
			if slices.Contains(other.Network(), N.NetworkUDP) {
				id = byte(index)
				break
			}
		}
	}
	conn, err := o.children[id].ListenPacket(ctx, destination)
	if err != nil {
		return conn, err
	}
	return o.trackUDPPacketConnection(id, conn), nil
}

// trackUDPPacketConnection counts direct UDP on leg id as the node's UDP
// and as the leg's data and wire traffic.
func (o *Outbound) trackUDPPacketConnection(id byte, conn net.PacketConn) net.PacketConn {
	s := o.status
	if s == nil || id >= maxLegs {
		return conn
	}
	return bufio.NewNetPacketConn(bufio.NewCounterPacketConn(
		bufio.NewPacketConn(conn),
		[]N.CountFunc{func(n int64) {
			s.countUDPRX(n)
			s.udpLegCounters[id].rxBytes.Add(uint64(n))
			s.legWire[id].rx.Add(uint64(n))
		}},
		[]N.CountFunc{func(n int64) {
			s.countUDPTX(n)
			s.udpLegCounters[id].txBytes.Add(uint64(n))
			s.legWire[id].tx.Add(uint64(n))
		}},
	))
}

// legTagArray copies leg tags into the status array.
func legTagArray(tags []string) (out [maxLegs]string) {
	copy(out[:], tags)
	return
}

// noteHandshake learns from a hello result whether the server speaks this
// protocol version.
func (o *Outbound) noteHandshake(message helloMessage, err error) {
	if err == nil {
		o.confirmed.Store(true)
		o.versionMismatch.Store(false)
		return
	}
	var versionErr *helloVersionError
	reason, rejected := helloRejectReasonFromError(err)
	if errors.As(err, &versionErr) || rejected && reason == helloRejectVersion {
		if !o.versionMismatch.Swap(true) {
			o.logger.Error("multipath server speaks another protocol version: upgrade client and server together (", err, ")")
		}
	}
}

// serverProtocol is the server's protocol version for the status page:
// this one once a hello was accepted, -1 after a version refusal, 0 before
// any handshake.
func (o *Outbound) serverProtocol() int {
	switch {
	case o.versionMismatch.Load():
		return -1
	case o.confirmed.Load():
		return int(helloVersion)
	}
	return 0
}

func (o *Outbound) uploadMode(id byte) legMode   { return o.policy.Upload.mode(id) }
func (o *Outbound) downloadMode(id byte) legMode { return o.policy.Download.mode(id) }

// noteLegRTT keeps a moving average of a leg's round trip, measured by the
// recovery control exchange and by the sessions' probes.
func (o *Outbound) noteLegRTT(id byte, rtt time.Duration) {
	if int(id) >= maxLegs || rtt <= 0 {
		return
	}
	for {
		old := o.legRTT[id].Load()
		next := int64(rtt)
		if old > 0 {
			next = (7*old + int64(rtt)) / 8
		}
		if o.legRTT[id].CompareAndSwap(old, next) {
			return
		}
	}
}

// createLeg is the leg a new session is created on: among the legs the
// health check allows, those carrying all uploads first, then small ones,
// then backups, each by shortest measured round trip (unmeasured last,
// then in leg order).
func (o *Outbound) createLeg() byte {
	best, bestTier, bestRTT := byte(0), legMode(255), int64(0)
	for id := byte(0); id < byte(len(o.tags)); id++ {
		if o.recovery != nil && !o.recovery.policy.allows(id) {
			continue
		}
		tier, rtt := o.uploadMode(id), o.legRTT[id].Load()
		better := tier < bestTier || tier == bestTier && rtt > 0 && (bestRTT == 0 || rtt < bestRTT)
		if better {
			best, bestTier, bestRTT = id, tier, rtt
		}
	}
	return best
}

// nativeUDPChild reports whether an outbound type relays UDP as datagrams,
// not inside a TCP stream.
func nativeUDPChild(outboundType string) bool {
	switch outboundType {
	case C.TypeHysteria2, C.TypeHysteria, C.TypeTUIC, C.TypeWireGuard, C.TypeDirect, C.TypeSOCKS:
		return true
	}
	return false
}
