package multipath

import (
	"container/list"
	"context"
	"errors"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/sagernet/sing-box/adapter"
	"github.com/sagernet/sing-box/adapter/inbound"
	"github.com/sagernet/sing-box/common/listener"
	C "github.com/sagernet/sing-box/constant"
	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	E "github.com/sagernet/sing/common/exceptions"
	"github.com/sagernet/sing/common/json/badoption"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
	"github.com/sagernet/sing/common/ntp"
)

func RegisterInbound(registry *inbound.Registry) {
	inbound.Register[option.MultipathInboundOptions](registry, C.TypeMultipath, NewInbound)
}

type serverSession struct {
	group         *recoveryServerGroup
	recoveryEntry *list.Element
	id            [16]byte
	destination   M.Socksaddr
	frameSize     uint32
	policy        sessionPolicy
	requestStatus bool
	core          *mpCore
	appConn       net.Conn
	// tombstone (Inbound.access): the closed-session record reserved at
	// admission, so that the ID is remembered even when memory is short.
	tombstone bool
	// verifiedAt (Inbound.access): when a control reply last confirmed the
	// client still holds this session while its data legs are silent.
	verifiedAt time.Time
}

type Inbound struct {
	inbound.Adapter
	ctx              context.Context
	router           adapter.ConnectionRouterEx
	logger           log.ContextLogger
	listener         *listener.Listener
	cfg              coreConfig
	handshakeTimeout time.Duration

	access         sync.Mutex
	sessions       map[[16]byte]*serverSession
	statusWake     chan struct{}
	recoveryMu     sync.Mutex
	recoveryGroups map[[16]byte]*recoveryServerGroup
	recoveryClosed bool
	recoveryCancel context.CancelFunc

	// closed (access) stops new sessions and joins once Close starts;
	// handshakes (access) are accepted connections still before their hello
	// response, which Close shuts so none can complete afterwards.
	closed     bool
	handshakes map[net.Conn]struct{}

	psk        string
	clock      func() time.Time // NTP time for hello timestamps; nil: the system clock
	allowedIPs []netip.Prefix
	// Closed session IDs (access) reject delayed creates and joins; seen
	// nonces (nonceMu) reject replayed authenticated hellos.
	closedSessions map[[16]byte]time.Time
	nonceMu        sync.Mutex
	nonces         map[[16]byte]time.Time
	nonceOrder     [][16]byte // nonceMu; nonces in arrival order from nonceHead
	nonceHead      int
}

const (
	closedSessionRetention = 2 * time.Minute
	closedSessionCharge    = 128
	maxHelloNonces         = 1 << 16
	nonceCharge            = 64 // budget charge of one remembered hello nonce
)

func NewInbound(ctx context.Context, router adapter.Router, logger log.ContextLogger, tag string, options option.MultipathInboundOptions) (adapter.Inbound, error) {
	warnDeprecated(logger, options.MultipathDeprecatedFlatOptions, "")
	memoryLimit, automaticMemoryLimit, memoryErr := resolveMemoryLimit(options.MemoryLimit.Value())
	if memoryErr != nil {
		logger.Warn("detect available memory for multipath: ", memoryErr, "; using 256 MiB fallback")
	}
	memory := newMemoryBudget(memoryLimit, automaticMemoryLimit)
	if memoryLimit < minimumSessionMemory(coreConfig{FrameSize: 1024}) {
		return nil, E.New("memory_limit is too small for one multipath session")
	}
	handshakeTimeout := time.Duration(options.HandshakeTimeout)
	if handshakeTimeout <= 0 {
		handshakeTimeout = 10 * time.Second
	}
	if handshakeTimeout < time.Second || handshakeTimeout > time.Minute {
		return nil, E.New("invalid handshake_timeout")
	}
	i := &Inbound{
		Adapter:          inbound.NewAdapter(C.TypeMultipath, tag),
		ctx:              ctx,
		router:           router,
		logger:           logger,
		sessions:         make(map[[16]byte]*serverSession),
		statusWake:       make(chan struct{}, 1),
		handshakeTimeout: handshakeTimeout,
		recoveryGroups:   make(map[[16]byte]*recoveryServerGroup),
		psk:              options.PSK,
		clock:            ntp.TimeFuncFromContext(ctx),
		allowedIPs:       allowedPrefixes(options.AllowedIPs),
		closedSessions:   make(map[[16]byte]time.Time),
		nonces:           make(map[[16]byte]time.Time),
		cfg:              coreConfig{Memory: memory, HandshakeTimeout: handshakeTimeout}}
	if i.psk == "" && len(i.allowedIPs) == 0 && !listenIsPrivate(options.ListenOptions) {
		logger.Warn("multipath listener has neither psk nor allowed_ips and is not bound to a private address; anyone who can reach it can relay through this server")
	}
	i.listener = listener.New(listener.Options{
		Context:           ctx,
		Logger:            logger,
		Network:           []string{N.NetworkTCP, N.NetworkUDP},
		Listen:            options.ListenOptions,
		ConnectionHandler: i,
		PacketHandler:     i,
	})
	return i, nil
}

// endpointClosedNormally reports whether the target connection ended in a
// way sing-box treats as an ordinary close: EOF, a reset or broken pipe, a
// timeout or cancellation. The session then finishes as for EOF, delivering
// what the target sent and a DATA_FIN, as a single-path proxy relays a
// target reset as an orderly close. Other errors, such as a refused dial,
// end the session at once.
func endpointClosedNormally(err error) bool {
	return err == nil || E.IsClosedOrCanceled(err)
}

func (i *Inbound) Start(stage adapter.StartStage, scope *adapter.Scope) error {
	if stage != adapter.StartStateStart {
		return nil
	}
	if err := i.listener.Start(); err != nil {
		return err
	}
	scope.Add(i.Close)
	ctx, cancel := context.WithCancel(i.ctx)
	i.recoveryCancel = cancel
	i.cfg.Memory.startLogging(ctx, i.logger, "server")
	go i.senderStatusLoop(ctx)
	go i.recoveryMaintenance(ctx)
	return nil
}

func (i *Inbound) Close() error {
	if i.recoveryCancel != nil {
		i.recoveryCancel()
	}
	i.cfg.Memory.stopLogging()
	i.recoveryMu.Lock()
	i.recoveryClosed = true
	var groups []*recoveryServerGroup
	for _, g := range i.recoveryGroups {
		groups = append(groups, g)
	}
	clear(i.recoveryGroups)
	i.recoveryMu.Unlock()
	for _, g := range groups {
		g.close()
	}
	listenerErr := i.listener.Close()
	i.access.Lock()
	i.closed = true
	sessions := make([]*serverSession, 0, len(i.sessions))
	for _, session := range i.sessions {
		sessions = append(sessions, session)
	}
	i.sessions = make(map[[16]byte]*serverSession)
	handshakes := make([]net.Conn, 0, len(i.handshakes))
	for conn := range i.handshakes {
		handshakes = append(handshakes, conn)
	}
	clear(i.handshakes)
	i.access.Unlock()
	for _, conn := range handshakes {
		_ = conn.Close()
	}
	for _, session := range sessions {
		session.core.Close()
	}
	return listenerErr
}

// trackHandshake registers an accepted connection until its hello is
// answered, or reports false once the inbound is closed.
func (i *Inbound) trackHandshake(conn net.Conn) bool {
	i.access.Lock()
	defer i.access.Unlock()
	if i.closed {
		return false
	}
	if i.handshakes == nil {
		i.handshakes = make(map[net.Conn]struct{})
	}
	i.handshakes[conn] = struct{}{}
	return true
}

func (i *Inbound) untrackHandshake(conn net.Conn) {
	i.access.Lock()
	delete(i.handshakes, conn)
	i.access.Unlock()
}

func (i *Inbound) NewConnection(ctx context.Context, conn net.Conn, metadata adapter.InboundContext, onClose N.CloseHandlerFunc) {
	if !i.sourceAllowed(metadata.Source) {
		N.CloseOnHandshakeFailure(conn, onClose, E.New("multipath client ", metadata.Source, " is not in allowed_ips"))
		return
	}
	if !i.trackHandshake(conn) {
		N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
		return
	}
	defer i.untrackHandshake(conn)
	_ = conn.SetDeadline(time.Now().Add(i.handshakeTimeout))
	hello, auth, err := readHelloWithAuth(conn)
	if err != nil {
		var versionErr *helloVersionError
		if errors.As(err, &versionErr) {
			i.rejectHello(conn, onClose, helloRejectVersion, err, hello.Version)
			return
		}
		N.CloseOnHandshakeFailure(conn, onClose, E.Cause(err, "read multipath hello"))
		return
	}
	if i.psk != "" {
		// The timestamp is checked against NTP time when configured; nonces
		// are kept by the system clock, as they are pruned by it.
		now := time.Now()
		if i.clock != nil {
			now = i.clock()
		}
		remember := func(nonce [16]byte, _ time.Time) error { return i.rememberNonce(nonce, time.Now()) }
		if err = verifyHelloAuth(auth, i.psk, now, remember); err != nil {
			reason := helloRejectAuthentication
			if errors.Is(err, errHelloNonceStorage) {
				// Memory, not authentication: like every other rejection
				// for lack of memory, the client retries this leg later
				// and keeps its session.
				reason = helloRejectLegUnavailable
			}
			i.rejectHello(conn, onClose, reason, err, hello.Version)
			return
		}
	}
	if hello.LegID >= maxLegs {
		i.rejectHello(conn, onClose, helloRejectInvalidLegID, E.New("invalid multipath leg id: ", hello.LegID), hello.Version)
		return
	}
	if hello.Control {
		// Recovery groups own control connections and close them on Close.
		i.untrackHandshake(conn)
		i.serveRecoveryControl(conn, hello, onClose)
		return
	}
	var group *recoveryServerGroup
	if hello.Recovery {
		group = i.recoveryGroup(hello.Group)
		if group == nil {
			i.rejectHello(conn, onClose, helloRejectSessionMismatch, errRecoveryNotReady, hello.Version)
			return
		}
		group.policy.update(hello.RecoveryState)
	}
	destination := M.ParseSocksaddr(hello.Destination)
	if !destination.IsValid() || destination.Port == 0 {
		i.rejectHello(conn, onClose, helloRejectInvalidDestination, E.New("invalid multipath destination: ", hello.Destination), hello.Version)
		return
	}

	i.access.Lock()
	if i.closed {
		i.access.Unlock()
		N.CloseOnHandshakeFailure(conn, onClose, net.ErrClosed)
		return
	}
	session := i.sessions[hello.Session]
	if session != nil {
		if session.destination.String() != destination.String() || session.frameSize != hello.FrameSize || session.policy != hello.Policy || session.requestStatus != hello.RequestStatus || session.group != group {
			i.access.Unlock()
			i.rejectHello(conn, onClose, helloRejectSessionMismatch, E.New("multipath session parameters mismatch"), hello.Version)
			return
		}
		// Any leg may (re)join while its slot is free.
		err = session.core.reserveLeg(hello.LegID)
		i.access.Unlock()
		if err != nil {
			err = session.core.awaitLegSlot(hello.LegID, err)
		}
		if err != nil {
			// The leg attached in the slot is probably stale; it is retired
			// unless it proves alive (see retireIfSilent), and the client's
			// next attempt finds the slot free.
			if errors.Is(err, errDuplicateLeg) {
				if old := session.core.getLeg(hello.LegID); old != nil {
					go session.core.retireIfSilent(old)
				}
			}
			i.rejectHello(conn, onClose, helloRejectLegUnavailable, err, hello.Version)
			return
		}
		if err = writeHelloResponse(conn, helloResponse{Status: helloStatusOK, FrameSize: session.frameSize, PolicyDigest: session.policy.digest(), Version: hello.Version}); err != nil {
			session.core.cancelLegReservation(hello.LegID)
			N.CloseOnHandshakeFailure(conn, onClose, E.Cause(err, "write multipath hello response"))
			return
		}
		_ = conn.SetDeadline(time.Time{})
		if _, err = session.core.commitLeg(hello.LegID, conn, onClose); err != nil {
			N.CloseOnHandshakeFailure(conn, onClose, err)
			return
		}
		i.logger.InfoContext(ctx, "multipath leg ", hello.LegID, " joined session for ", destination)
		return
	}
	if _, closed := i.closedSessions[hello.Session]; !hello.Create || closed {
		i.access.Unlock()
		i.rejectHello(conn, onClose, helloRejectSessionUnavailable, E.New("multipath session is not established or already closed"), hello.Version)
		return
	}
	if group != nil {
		group.mu.Lock()
		_, closed := group.closedTCP[hello.Session]
		unavailable := group.closed || closed
		group.mu.Unlock()
		if unavailable {
			i.access.Unlock()
			i.rejectHello(conn, onClose, helloRejectSessionUnavailable, errCoreClosed, hello.Version)
			return
		}
	}
	if err = hello.Policy.validate(int(hello.FrameSize)); err != nil {
		i.access.Unlock()
		i.rejectHello(conn, onClose, helloRejectPolicy, err, hello.Version)
		return
	}
	cfg, err := configForPolicy(i.cfg.Memory, int(hello.FrameSize), hello.Policy.Download, hello.Policy.Upload)
	if err != nil {
		i.access.Unlock()
		i.rejectHello(conn, onClose, helloRejectPolicy, err, hello.Version)
		return
	}
	cfg.Server = true
	cfg.HandshakeTimeout = i.handshakeTimeout
	cfg.LegAbsentTimeout = legAbsentTimeout(i.handshakeTimeout)
	if group != nil {
		cfg.Recovery = &group.policy
		if cfg.DatagramData || cfg.DatagramFeedback {
			id := hello.Session
			cfg.DatagramLegs = group.datagramLegs
			cfg.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
				return group.sendSession(id, kind, leg, pn, seq, index, total, data)
			}
			cfg.DatagramState = &group.dgState
			cfg.DatagramPaths = group.datagramPaths
			cfg.OnPeerReport = func(reports [maxLegs]legReport, present byte) {
				group.dgState.storeReport(reports, present, time.Now())
			}
		}
	}
	cfg.OnProtocolError = func(err error) {
		i.logger.ErrorContext(ctx, "multipath protocol error for ", destination, ": ", err)
	}
	if hello.RequestStatus {
		cfg.OnStatusEvent = i.wakeSenderStatus
		cfg.SendStatus = true
	}
	cfg.OnBulk = func(info activationInfo, bulk bool) {
		if bulk {
			i.logger.DebugContext(ctx, "multipath download to ", destination, " is bulk: ", info.String())
		} else {
			i.logger.DebugContext(ctx, "multipath download to ", destination, " is small again")
		}
	}
	// Reserve the closed-session record now: a client that missed this
	// reply may retry Create with the same ID, which must be refused even if
	// memory is short when the session ends.
	if !i.cfg.Memory.reservePage(closedSessionCharge, true) {
		i.access.Unlock()
		i.rejectHello(conn, onClose, helloRejectLegUnavailable, errMemoryLimit, hello.Version)
		return
	}
	if group != nil {
		group.mu.Lock()
		if group.closed || !i.cfg.Memory.reservePage(128, true) {
			group.mu.Unlock()
			i.access.Unlock()
			i.cfg.Memory.releaseSession(closedSessionCharge)
			i.rejectHello(conn, onClose, helloRejectLegUnavailable, errMemoryLimit, hello.Version)
			return
		}
		group.closedTCP[hello.Session] = time.Time{}
		group.mu.Unlock()
	}
	core, appConn, err := newCoreWithError(i.ctx, cfg)
	if err != nil {
		if group != nil {
			group.mu.Lock()
			if !group.closed {
				group.closedTCP[hello.Session] = time.Now()
			}
			group.mu.Unlock()
		}
		i.access.Unlock()
		i.cfg.Memory.releaseSession(closedSessionCharge)
		i.rejectHello(conn, onClose, helloRejectLegUnavailable, E.Cause(err, "create multipath session"), hello.Version)
		return
	}
	session = &serverSession{
		group:         group,
		id:            hello.Session,
		destination:   destination,
		frameSize:     uint32(cfg.FrameSize),
		policy:        hello.Policy,
		requestStatus: hello.RequestStatus,
		core:          core,
		appConn:       appConn,
		tombstone:     true,
	}
	if err = core.reserveLeg(hello.LegID); err != nil {
		i.access.Unlock()
		appConn.Close()
		i.cfg.Memory.releaseSession(closedSessionCharge)
		i.rejectHello(conn, onClose, helloRejectLegUnavailable, err, hello.Version)
		return
	}
	i.sessions[hello.Session] = session
	if group != nil {
		group.mu.Lock()
		if !group.closed {
			session.recoveryEntry = group.tcpSessions.PushBack(hello.Session)
		}
		group.mu.Unlock()
	}
	i.access.Unlock()
	if err = writeHelloResponse(conn, helloResponse{Status: helloStatusOK, FrameSize: session.frameSize, PolicyDigest: session.policy.digest(), Version: hello.Version}); err != nil {
		core.cancelLegReservation(hello.LegID)
		core.fail(err)
		i.removeSession(hello.Session, session)
		N.CloseOnHandshakeFailure(conn, onClose, E.Cause(err, "write multipath hello response"))
		return
	}
	_ = conn.SetDeadline(time.Time{})
	if _, err = core.commitLeg(hello.LegID, conn, onClose); err != nil {
		core.fail(err)
		i.removeSession(hello.Session, session)
		N.CloseOnHandshakeFailure(conn, onClose, E.Cause(err, "commit multipath control leg"))
		return
	}

	metadata.Inbound = i.Tag()
	metadata.InboundType = i.Type()
	metadata.Destination = destination
	i.logger.InfoContext(ctx, "multipath session established to ", destination, " on leg ", hello.LegID)
	logicalOnClose := N.OnceClose(func(closeErr error) {
		// The router can report a target dial/early-write failure before it
		// calls Close on appConn. A prior MP failure is already frozen and
		// cannot be reclassified by this application-side cleanup callback.
		core.noteCloseSource(closeSourceLocalEndpoint)
		if endpointClosedNormally(closeErr) {
			_ = appConn.Close()
		} else {
			core.fail(closeErr)
		}
	})
	go func() {
		<-core.released
		i.removeSession(hello.Session, session)
		if summary := core.datagramSummary(); summary != "" {
			i.logger.InfoContext(ctx, summary, " to ", destination)
		}
	}()
	i.untrackHandshake(conn)
	i.router.RouteConnectionEx(ctx, appConn, metadata, logicalOnClose)
}

func (i *Inbound) rejectHello(conn net.Conn, onClose N.CloseHandlerFunc, reason helloRejectReason, err error, version ...byte) {
	response := helloResponse{Status: helloStatusRejected, RejectReason: reason}
	if len(version) > 0 {
		response.Version = version[0]
	}
	_ = writeHelloResponse(conn, response)
	N.CloseOnHandshakeFailure(conn, onClose, err)
}

func (i *Inbound) removeSession(id [16]byte, session *serverSession) {
	i.access.Lock()
	if current := i.sessions[id]; current == session {
		delete(i.sessions, id)
		if i.closedSessions == nil {
			i.closedSessions = make(map[[16]byte]time.Time)
		}
		if _, exists := i.closedSessions[id]; exists {
			if session.tombstone {
				i.cfg.Memory.releaseSession(closedSessionCharge)
			}
		} else if session.tombstone || i.cfg.Memory.reservePage(closedSessionCharge, true) {
			i.closedSessions[id] = time.Now()
		}
		session.tombstone = false
		if session.group != nil {
			session.group.mu.Lock()
			if session.recoveryEntry != nil {
				session.group.tcpSessions.Remove(session.recoveryEntry)
				session.recoveryEntry = nil
			}
			if !session.group.closed {
				session.group.closedTCP[id] = time.Now()
			}
			session.group.mu.Unlock()
		}
	}
	i.access.Unlock()
}

// allowedPrefixes accepts prefixes and single addresses (a /32 or /128).
func allowedPrefixes(values []badoption.Prefixable) []netip.Prefix {
	prefixes := make([]netip.Prefix, 0, len(values))
	for _, value := range values {
		prefixes = append(prefixes, netip.Prefix(value))
	}
	return prefixes
}

func (i *Inbound) sourceAllowed(source M.Socksaddr) bool {
	if len(i.allowedIPs) == 0 {
		return true
	}
	address := source.Addr.Unmap()
	for _, prefix := range i.allowedIPs {
		if prefix.Contains(address) {
			return true
		}
	}
	return false
}

var (
	errHelloReplayed     = errors.New("multipath hello replayed")
	errHelloNonceStorage = errors.New("multipath hello nonce cannot be recorded within the memory limit")
)

// rememberNonce records a hello nonce for the replay window. Each entry is
// charged to the memory budget; a nonce that cannot be recorded is refused
// like a replay, never accepted unrecorded.
func (i *Inbound) rememberNonce(nonce [16]byte, now time.Time) error {
	i.nonceMu.Lock()
	defer i.nonceMu.Unlock()
	if i.nonces == nil {
		i.nonces = make(map[[16]byte]time.Time)
	}
	if _, seen := i.nonces[nonce]; seen {
		return errHelloReplayed
	}
	i.pruneNoncesLocked(now)
	// A full table evicts its oldest nonce instead of refusing the hello.
	// Refusing would lock every client out, control connections included,
	// for the retention period (a busy node reaches the limit with a few
	// hundred hellos a second); an evicted nonce only matters to a replay of
	// a hello that old, still within the timestamp skew.
	if len(i.nonces) >= maxHelloNonces {
		i.dropOldestNonceLocked()
	}
	if !i.cfg.Memory.reservePage(nonceCharge, false) {
		return errHelloNonceStorage
	}
	i.nonces[nonce] = now
	i.nonceOrder = append(i.nonceOrder, nonce)
	return nil
}

// pruneNoncesLocked forgets nonces older than any acceptable hello
// timestamp, oldest first.
func (i *Inbound) pruneNoncesLocked(now time.Time) {
	for i.nonceHead < len(i.nonceOrder) {
		at, exists := i.nonces[i.nonceOrder[i.nonceHead]]
		if exists && now.Sub(at) < 2*helloAuthSkew {
			break
		}
		i.dropOldestNonceLocked()
	}
}

func (i *Inbound) dropOldestNonceLocked() {
	if i.nonceHead >= len(i.nonceOrder) {
		return
	}
	nonce := i.nonceOrder[i.nonceHead]
	i.nonceOrder[i.nonceHead] = [16]byte{}
	i.nonceHead++
	if _, exists := i.nonces[nonce]; exists {
		delete(i.nonces, nonce)
		i.cfg.Memory.releaseSession(nonceCharge)
	}
	if i.nonceHead == len(i.nonceOrder) {
		i.nonceOrder, i.nonceHead = i.nonceOrder[:0], 0
	} else if i.nonceHead >= 4096 && i.nonceHead*2 >= len(i.nonceOrder) {
		n := copy(i.nonceOrder, i.nonceOrder[i.nonceHead:])
		i.nonceOrder, i.nonceHead = i.nonceOrder[:n], 0
	}
}

// expireClosedSessions forgets tombstones and nonces after their retention.
func (i *Inbound) expireClosedSessions(now time.Time) {
	i.access.Lock()
	for id, at := range i.closedSessions {
		if now.Sub(at) >= closedSessionRetention {
			delete(i.closedSessions, id)
			i.cfg.Memory.releaseSession(closedSessionCharge)
		}
	}
	i.access.Unlock()
	i.nonceMu.Lock()
	i.pruneNoncesLocked(now)
	i.nonceMu.Unlock()
}

func listenIsPrivate(options option.ListenOptions) bool {
	if options.Listen == nil {
		return false
	}
	address := netip.Addr(*options.Listen)
	return address.IsLoopback() || address.IsPrivate() || address.IsLinkLocalUnicast()
}

func (i *Inbound) wakeSenderStatus() {
	select {
	case i.statusWake <- struct{}{}:
	default:
	}
}

func (i *Inbound) sendSenderStatus(now time.Time, dirtyOnly bool) {
	i.access.Lock()
	sessions := make([]*serverSession, 0, len(i.sessions))
	for _, session := range i.sessions {
		if !session.core.cfg.SendStatus {
			continue
		}
		if dirtyOnly && !session.core.statusDirty.Swap(false) {
			continue
		}
		sessions = append(sessions, session)
	}
	i.access.Unlock()
	if len(sessions) == 0 {
		return
	}
	memory, idleShare := i.cfg.Memory.snapshotWithIdleShare(now)
	for _, session := range sessions {
		if !dirtyOnly {
			session.core.statusDirty.Store(false)
		}
		session.core.queueSenderStatusWithMemory(now, dirtyOnly, memory, idleShare)
	}
}

func (i *Inbound) senderStatusLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			i.sendSenderStatus(now, false)
		case <-i.statusWake:
			timer := time.NewTimer(100 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
				i.sendSenderStatus(time.Now(), true)
			}
		}
	}
}
