package multipath

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	E "github.com/sagernet/sing/common/exceptions"
	M "github.com/sagernet/sing/common/metadata"
	N "github.com/sagernet/sing/common/network"
)

// sessionHello describes one leg of a logical session. Every session may be
// created by whichever leg reaches the server first; later legs join it.
func (o *Outbound) sessionHello(session [16]byte, id byte, destination string, create bool) helloMessage {
	h := helloMessage{
		Session: session, LegID: id, RequestStatus: o.statusFile != "", FrameSize: uint32(o.cfg.FrameSize),
		Destination: destination, Policy: o.policy, Create: create, PSK: o.psk, Clock: o.clock,
	}
	if o.recovery != nil {
		h.Recovery, h.Group = true, o.recovery.id
		h.RecoveryState = o.recovery.policy.snapshot()
	}
	return h
}

// dialSession creates a logical session on the fastest leg (createLeg), or
// on another if that one cannot reach the server, and then keeps the other
// legs attached for the session's lifetime: all at once, except legs that
// are backups in both directions, which attach only when needed. Losing any
// single leg is not fatal.
func (o *Outbound) dialSession(ctx context.Context, destination M.Socksaddr) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(ctx, o.handshakeTimeout)
	retainDialContext := false
	defer func() {
		if !retainDialContext {
			cancel()
		}
	}()
	id := byte(0)
	if o.recovery != nil {
		var err error
		if id, err = o.recovery.waitReady(ctx); err != nil {
			return nil, err
		}
	}
	session, err := newSessionID()
	if err != nil {
		return nil, err
	}
	if o.recovery != nil {
		// Publish ownership before any transport can create the server session,
		// including an early-write hello. Keep it until the logical core terminates.
		if err = o.recovery.registerTCP(session); err != nil {
			return nil, err
		}
	}
	retainedSession := false
	defer func() {
		if !retainedSession && o.recovery != nil {
			o.recovery.unregisterTCP(session)
		}
	}()
	attemptTimeout := o.handshakeTimeout / 2
	if o.recovery != nil {
		attemptTimeout = min(o.failoverTimeout, attemptTimeout)
	}
	var lazyCancel context.CancelFunc
	fastOpen := o.tcpFastOpen
	winner, err := o.connectLeg(ctx, session, id, destination, attemptTimeout, fastOpen)
	if err != nil {
		return nil, err
	}
	id, conn := winner.id, winner.conn
	message := o.sessionHello(session, id, destination.String(), true)
	if fastOpen {
		lazyCancel = winner.cancel
	} else {
		winner.cancel()
	}
	var confirmed atomic.Bool
	var early *clientFastOpenConn
	var preamble func(net.Conn) error
	if fastOpen {
		early, err = newClientFastOpenConn(conn, message, o.clientHandshakeDeadline(ctx))
		if err != nil {
			conn.Close()
			lazyCancel()
			return nil, err
		}
		conn = early
		preamble = func(conn net.Conn) error {
			if err := early.waitStarted(); err != nil {
				return err
			}
			response, err := readHelloResponse(conn)
			o.noteHandshake(message, err)
			if err != nil {
				return err
			}
			if response.FrameSize != message.FrameSize || response.PolicyDigest != message.Policy.digest() {
				return errPolicyNotConfirmed
			}
			confirmed.Store(true)
			return conn.SetDeadline(time.Time{})
		}
	} else {
		confirmed.Store(true)
	}
	coreConfig := o.connectionCoreConfig(ctx, destination, session)
	if o.recovery != nil && (coreConfig.DatagramData || coreConfig.DatagramFeedback) {
		coreConfig.DatagramLegs = o.recovery.datagramLegs
		coreConfig.SendDatagram = func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool {
			return o.recovery.sendSession(session, kind, leg, pn, seq, index, total, data)
		}
		coreConfig.DatagramState = &o.recovery.dgState
		coreConfig.DatagramPaths = o.recovery.datagramPaths
		coreConfig.DatagramReport = o.recovery.datagramReport
		coreConfig.OnPeerReport = func(reports [maxLegs]legReport, present byte) {
			o.recovery.dgState.storeReport(reports, present, time.Now())
		}
	}
	core, app, err := newCoreWithError(ctx, coreConfig)
	if err != nil {
		conn.Close()
		if lazyCancel != nil {
			lazyCancel()
		}
		return nil, err
	}
	if !o.trackSession(core) {
		err = net.ErrClosed
	} else {
		_, err = core.addLegWithReadPreamble(id, conn, nil, preamble)
	}
	if err != nil {
		core.Close()
		conn.Close()
		if lazyCancel != nil {
			lazyCancel()
		}
		return nil, err
	}
	status := o.registerStatusSession(session, destination.String(), core)
	o.logger.InfoContext(ctx, "multipath connection to ", destination, " created via leg", id, " ", o.tags[id])
	if o.recovery != nil {
		o.recovery.attachTCP(session, core)
		stop := context.AfterFunc(o.recovery.ctx, func() { core.Close() })
		retainedSession = true
		go func() {
			<-core.Done()
			stop()
			o.recovery.unregisterTCP(session)
		}()
	}
	// Joining before the first write would defeat lazy TFO. After it starts,
	// either path may complete session creation; a server tombstone prevents a
	// late retry from creating a second target connection for the same ID.
	if early != nil {
		retainDialContext = true
	}
	if !core.startWorkers(func() {
		if early != nil {
			_ = early.waitStarted()
			lazyCancel()
			cancel()
		}
		createDeadline := time.Now().Add(o.handshakeTimeout)
		for id := byte(0); id < byte(len(o.tags)); id++ {
			core.startWorkers(func() { o.maintainLeg(core, session, id, destination.String(), &confirmed, createDeadline, status) })
		}
	}) && early != nil {
		lazyCancel()
		cancel()
	}
	if early != nil {
		return &earlyLogicalConn{Conn: app, core: core, primary: early}, nil
	}
	return app, nil
}

type legAttempt struct {
	id     byte
	conn   net.Conn
	cancel context.CancelFunc
	err    error
}

// connectLeg reaches the server for a new session, starting on the leg
// chosen for it. The next leg is tried at once when one fails, and
// alongside a leg still connecting after raceDelay: a child that dials a new
// TCP connection per session otherwise waits out SYN retransmissions on a
// lossy path. Legs the failover policy excludes are not tried. The first
// leg to connect (and, without early write, to complete its hello) creates
// the session; a later one is closed. Either hello may create it: the server
// joins a second one to the session.
func (o *Outbound) connectLeg(ctx context.Context, session [16]byte, first byte, destination M.Socksaddr, timeout time.Duration, fastOpen bool) (legAttempt, error) {
	candidates := []byte{first}
	for _, id := range o.createOrder() {
		if id != first && (o.recovery == nil || o.recovery.policy.allows(id)) {
			candidates = append(candidates, id)
		}
	}
	results := make(chan legAttempt, len(candidates))
	start := func(id byte) {
		attemptCtx, cancel := context.WithTimeout(ctx, timeout)
		o.legAttempts[id].Add(1)
		started := time.Now()
		conn, err := o.children[id].DialContext(attemptCtx, N.NetworkTCP, o.aggregation)
		if err == nil {
			conn = o.status.countLeg(id, conn)
		}
		if err == nil && !fastOpen {
			err = o.clientHandshake(attemptCtx, conn, o.sessionHello(session, id, destination.String(), true))
		}
		if err == nil {
			o.noteConnectTime(id, time.Since(started))
		}
		results <- legAttempt{id: id, conn: conn, cancel: cancel, err: err}
	}
	next, pending := 0, 0
	launch := func() {
		go start(candidates[next])
		next, pending = next+1, pending+1
	}
	launch()
	timer := time.NewTimer(min(o.raceDelay(first), timeout))
	defer timer.Stop()
	var lastErr error
	var lastID byte
	for pending > 0 {
		select {
		case <-timer.C:
			if next < len(candidates) && ctx.Err() == nil {
				launch()
				timer.Reset(min(o.raceDelay(candidates[next-1]), timeout))
			}
		case result := <-results:
			pending--
			if result.err == nil {
				for ; pending > 0; pending-- {
					go func() {
						loser := <-results
						if loser.conn != nil {
							loser.conn.Close()
						}
						loser.cancel()
					}()
				}
				return result, nil
			}
			if result.conn != nil {
				result.conn.Close()
			}
			result.cancel()
			lastErr, lastID = result.err, result.id
			if o.status != nil {
				o.status.recordLegError(result.id, "dial", destination.String(), statusSessionID(session), 0, result.err, time.Now())
			}
			// Another leg cannot overcome a version refusal.
			if next < len(candidates) && ctx.Err() == nil && !o.versionMismatch.Load() {
				launch()
			}
		}
	}
	return legAttempt{}, E.Cause(lastErr, "dial multipath leg", lastID)
}

// raceDelay is how long a new session waits for a leg to connect before also
// trying the next one: twice that leg's recent connect time, at least
// 100 ms, or 250 ms before any sample.
func (o *Outbound) raceDelay(id byte) time.Duration {
	if typical := time.Duration(o.connectTime[id].Load()); typical > 0 {
		return max(100*time.Millisecond, 2*typical)
	}
	return 250 * time.Millisecond
}

// noteConnectTime keeps a moving average of how long a leg takes to connect
// (and, without early write, to answer its hello).
func (o *Outbound) noteConnectTime(id byte, elapsed time.Duration) {
	for {
		old := o.connectTime[id].Load()
		next := int64(elapsed)
		if old > 0 {
			next = (3*old + int64(elapsed)) / 4
		}
		if o.connectTime[id].CompareAndSwap(old, next) {
			return
		}
	}
}

// createOrder is the order a new session tries legs after the first:
// legs carrying all uploads, then small ones, then backups, each in leg
// order.
func (o *Outbound) createOrder() []byte {
	order := make([]byte, 0, len(o.tags))
	for _, mode := range [...]legMode{legModeAll, legModeSmall, legModeBackup} {
		for id := byte(0); id < byte(len(o.tags)); id++ {
			if o.uploadMode(id) == mode {
				order = append(order, id)
			}
		}
	}
	return order
}

// backupOnly reports a leg that is a backup in both directions: it attaches
// to a session only when the session needs it.
func (o *Outbound) backupOnly(id byte) bool {
	return o.uploadMode(id) == legModeBackup && o.downloadMode(id) == legModeBackup
}

// maintainLeg keeps one leg attached: it redials after any loss, with
// exponential backoff, until the logical session ends.
func (o *Outbound) maintainLeg(core *mpCore, session [16]byte, id byte, destination string, confirmed *atomic.Bool, createDeadline time.Time, status *statusSession) {
	backoff := time.Duration(0)
	// attachFailed handles a join that failed or was refused: it reports
	// whether the session is over, and otherwise grows the backoff.
	attachFailed := func(err error, stage string) bool {
		reason, rejected := helloRejectReasonFromError(err)
		if rejected && reason == helloRejectSessionUnavailable && confirmed.Load() {
			// The server has ended the session. Its session close, which says
			// why, may still be on the way over the other leg.
			if other := core.otherLeg(id); other != nil {
				timer := time.NewTimer(peerCloseGrace)
				select {
				case <-core.Done():
				case <-other.Done():
				case <-timer.C:
				}
				timer.Stop()
			}
			core.peerSessionGone(err, 0)
			return true
		}
		if rejected && reason.fatal(confirmed.Load()) {
			core.fail(err)
			return true
		}
		if !rejected || reason != helloRejectLegUnavailable {
			// A session that ends cancels its context, interrupting an attach
			// in progress. Like other leg close errors, that is attributed to
			// what ended the session, so an endpoint close stays hidden.
			status.recordLegError(id, "secondary_"+stage, core.sourcedLegError(err))
			o.logger.DebugContext(core.ctx, "multipath leg", id, " attach failed: ", err)
		}
		backoff = nextLegBackoff(backoff, o.recovery != nil)
		return false
	}
	for !core.isDone() && o.ctx.Err() == nil {
		if core.isClosing() {
			// Shutdown closes the legs before it reports done. None of that
			// is a leg loss, and the session needs no new leg.
			<-core.Done()
			return
		}
		if leg := core.getLeg(id); leg != nil {
			attached := time.Now()
			select {
			case <-leg.Done():
			case <-core.Done():
				return
			case <-o.ctx.Done():
				core.Close()
				return
			}
			if core.isClosing() {
				continue
			}
			if !leg.ready.Load() {
				// An early-write join (below) whose hello the server refused
				// or never answered: like any failed attach, it backs off
				// instead of redialing at once, and a refusal that ends the
				// session ends it.
				if attachFailed(leg.closeErr, "attach") {
					return
				}
				continue
			}
			// A leg that stayed attached starts over; one lost soon after
			// attaching backs off like a failed attach.
			if time.Since(attached) >= legBackoffMax || o.recovery != nil && time.Since(attached) >= legBackoffRecoveryMax {
				backoff = 0
			} else {
				backoff = nextLegBackoff(backoff, o.recovery != nil)
			}
			if errors.Is(leg.closeErr, errPathUnavailable) {
				o.logger.DebugContext(core.ctx, "multipath leg", id, " closed by the shared health check; reconnecting via ", o.tags[id])
			} else {
				o.logger.WarnContext(core.ctx, "multipath leg", id, " lost (", leg.closeErr, "); reconnecting via ", o.tags[id])
			}
			continue
		}
		if !confirmed.Load() && time.Now().After(createDeadline) {
			core.fail(errRecoveryNotReady)
			return
		}
		if o.recovery != nil && !o.recovery.policy.allows(id) || o.backupOnly(id) && !core.needsBackup() {
			if !recoveryWait(core.ctx, 100*time.Millisecond) {
				return
			}
			continue
		}
		if backoff > 0 && !recoveryWait(core.ctx, backoff) {
			return
		}
		timeout := o.handshakeTimeout
		if o.recovery != nil {
			timeout = min(timeout, o.failoverTimeout)
		}
		ctx, cancel := context.WithTimeout(core.ctx, timeout)
		o.legAttempts[id].Add(1)
		stage := "dial"
		conn, err := o.children[id].DialContext(ctx, N.NetworkTCP, o.aggregation)
		if err == nil {
			conn = o.status.countLeg(id, conn)
		}
		if err == nil && o.tcpFastOpen && core.cfg.SmallRate > 0 {
			// A session with small flows joins like the creating leg, with
			// early write: copies travel with the hello instead of a round
			// trip after it. The reader confirms or rejects the hello.
			stage = "attach"
			err = o.attachEarlyLeg(core, conn, o.sessionHello(session, id, destination, !confirmed.Load()), confirmed, timeout)
			cancel()
			if err == nil {
				continue
			}
		} else {
			if err == nil {
				stage = "handshake"
				err = o.clientHandshake(ctx, conn, o.sessionHello(session, id, destination, !confirmed.Load()))
				if err == nil {
					confirmed.Store(true)
				}
			}
			if err == nil {
				stage = "attach"
				_, err = core.addLeg(id, conn, nil)
			}
			cancel()
		}
		if err == nil {
			continue
		}
		if conn != nil {
			conn.Close()
		}
		if attachFailed(err, stage) {
			return
		}
	}
}

// attachEarlyLeg attaches a joining leg whose hello waits for its first frame. If no frame comes soon, the hello goes out alone.
func (o *Outbound) attachEarlyLeg(core *mpCore, conn net.Conn, message helloMessage, confirmed *atomic.Bool, timeout time.Duration) error {
	early, err := newClientFastOpenConn(conn, message, time.Now().Add(timeout))
	if err != nil {
		return err
	}
	preamble := func(conn net.Conn) error {
		if err := early.waitStarted(); err != nil {
			return err
		}
		response, err := readHelloResponse(conn)
		o.noteHandshake(message, err)
		if err != nil {
			return err
		}
		if response.FrameSize != message.FrameSize || response.PolicyDigest != message.Policy.digest() {
			return errPolicyNotConfirmed
		}
		confirmed.Store(true)
		return conn.SetDeadline(time.Time{})
	}
	if _, err = core.addLegWithReadPreamble(message.LegID, early, nil, preamble); err != nil {
		return err
	}
	wakeFlow(core.pumpWake)
	time.AfterFunc(20*time.Millisecond, func() { _ = early.writeHelloOnly() })
	return nil
}

const (
	legBackoffMin         = time.Second
	legBackoffMax         = 30 * time.Second
	legBackoffRecoveryMin = 250 * time.Millisecond
	legBackoffRecoveryMax = 5 * time.Second
	// peerCloseGrace bounds the wait for a session close that may trail a
	// join rejected because the server has already ended the session.
	peerCloseGrace = 2 * time.Second
)

// nextLegBackoff doubles the redial interval up to legBackoffMax. Failover
// sessions start quickly because shared health checks gate the attempts,
// but double up to legBackoffRecoveryMax: a join the server keeps refusing
// (a slot not yet free, memory) must not become a storm of dials and
// authenticated hellos from every session.
func nextLegBackoff(current time.Duration, recovery bool) time.Duration {
	if recovery {
		if current < legBackoffRecoveryMin {
			return legBackoffRecoveryMin
		}
		return min(legBackoffRecoveryMax, current*2)
	}
	if current < legBackoffMin {
		return legBackoffMin
	}
	return min(legBackoffMax, current*2)
}

var errPolicyNotConfirmed = E.New("multipath server did not confirm the requested frame size and directional policy")

// legAbsentTimeout bounds how long a session without failover waits with no
// attached leg for the client to redial one.
func legAbsentTimeout(handshakeTimeout time.Duration) time.Duration {
	return max(30*time.Second, 3*handshakeTimeout)
}
