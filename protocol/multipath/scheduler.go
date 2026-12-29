package multipath

import (
	"cmp"
	"errors"
	"math"
	"slices"
	"time"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// pumpLoop is the only assignment owner. Transport workers may block, but they
// never hold stateMu and cannot block feedback, application reads or reinjection.
func (c *mpCore) pumpLoop() {
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	var lastFeedback, lastStreamFeedback time.Time
	var lastFeedbackSeen uint64
	var received flowRate // what arrives in order, for the feedback datagrams
	streamOwed, lastStreamPressure := false, false
	var copyDue time.Time // a feedback copy was skipped for spacing; it is due then
	var dgFeedbackAt [maxLegs]time.Time
	var lastDgFeedbackAt, dgCopyDue time.Time
	// excludedSince is, per leg id, when the shared health check was first
	// seen excluding it; zero while it allows it.
	var excludedSince [maxLegs]time.Time
	// A verdict of the shared health check is acted on at once: the channel
	// is taken before the mask is read, so that a change after the read
	// wakes the next wait.
	var verdict <-chan struct{}
	if c.cfg.Recovery != nil {
		verdict = c.cfg.Recovery.changes()
	}
	for {
		select {
		case <-c.done:
			return
		case <-c.pumpWake:
		case <-timer.C:
		case <-verdict:
		}
		if c.cfg.Recovery != nil {
			verdict = c.cfg.Recovery.changes()
		}
		now := time.Now()
		newlyExcluded := false
		if c.cfg.Recovery != nil {
			var attached [maxLegs]*mpLeg
			for _, leg := range c.availableLegs() {
				attached[leg.id] = leg
			}
			for id := range uint8(maxLegs) {
				leg := attached[id]
				if c.cfg.Recovery.allows(id) {
					// Allowed again, a leg that was attached when the check
					// excluded it closes, and is dialed again: its connection
					// may have died with the path while the check's own came
					// back, and a fresh one inherits no backed-off
					// retransmission timer. One that joined since is fresh.
					if leg != nil && !excludedSince[id].IsZero() && leg.addedAt.Before(excludedSince[id]) {
						c.legFailed(leg, legFailureReadData, errPathUnavailable)
					}
					excludedSince[id] = time.Time{}
					continue
				}
				if excludedSince[id].IsZero() {
					excludedSince[id] = now
					newlyExcluded = newlyExcluded || leg != nil
				}
				if leg != nil && now.Sub(leg.lastHeard()) >= excludedLegSilence {
					c.legFailed(leg, legFailureReadData, errPathUnavailable)
				}
			}
		}
		// Taken before stateMu: they consult the recovery state.
		datagramData, datagramFeedback := c.datagramLegs(false), c.datagramLegs(true)
		var paths [maxLegs]datagramPath
		if datagramData != 0 {
			paths = c.datagramPaths()
		}
		var reports [maxLegs]legReport
		var reported byte
		if datagramFeedback != 0 && c.cfg.DatagramReport != nil {
			reports, reported = c.cfg.DatagramReport()
		}
		c.stateMu.Lock()
		if c.isDone() {
			c.stateMu.Unlock()
			return
		}
		if newlyExcluded {
			// As when a leg fails: the peer's path receipts may have gone
			// only on the excluded leg, so the others carry the current
			// feedback at once. What the leg holds is repaired once it
			// stalls, as on any leg.
			c.feedbackDirty = true
			c.dgFeedbackDirty = true
		}
		c.dgPaths = paths
		wait := time.Second
		primary := c.pickControlLegLocked(now)
		// Feedback goes out at least once a second while data arrive; an
		// idle session repeats its unchanged feedback only every
		// idleFeedbackInterval. The shared health checks, not these frames,
		// find dead legs, and a thousand idle connections must not keep
		// every radio awake.
		if c.cfg.Recovery != nil && now.Sub(lastFeedback) >= time.Second && (c.rx.MaxSeen != lastFeedbackSeen || now.Sub(lastFeedback) >= idleFeedbackInterval) {
			c.feedbackDirty = true
		}
		// The last feedback of a burst often comes within feedbackCopyInterval
		// of the previous copy and went on the control leg alone. If that leg
		// failed silently, the peer would miss the path receipts of the other
		// legs, take them for stalled and wait for idle feedback; so a copy
		// skipped for spacing goes out once the spacing allows.
		if !copyDue.IsZero() {
			if now.Before(copyDue) {
				wait = min(wait, copyDue.Sub(now))
			} else {
				copyDue, c.feedbackDirty = time.Time{}, true
			}
		}
		// The node asked for the receive window to be recomputed: another
		// session waits for memory this one may not use. Only the control
		// leg carries such feedback: it is not urgent, and an idle
		// connection should not touch a secondary path.
		controlOnly := false
		if c.windowReview.Swap(false) {
			c.receiveReviewed = true
			if !c.feedbackDirty {
				c.feedbackDirty, controlOnly = true, true
			}
		}
		// A sender paused by our "full" report must learn promptly when room
		// returns, even if nothing arrives or is read meanwhile. While the
		// node stays full there is nothing new to tell (arrivals and reads
		// send feedback themselves), so every session on a crowded node
		// does not repeat it.
		if c.reportedFull {
			if now.Sub(lastFeedback) >= 20*time.Millisecond && c.memory.receiveRoom() >= 2*int64(c.cfg.FrameSize) {
				c.feedbackDirty = true
				c.dgFeedbackDirty = true
			}
			wait = min(wait, 20*time.Millisecond)
		}
		// Feedback skipped on the streams while datagrams carried it is
		// sent there within datagramStreamFeedback, so the session and the
		// path receipts never depend on datagrams alone. The deadline holds
		// across wakeups that send no feedback.
		if streamOwed && primary != nil {
			if due := datagramStreamFeedback - now.Sub(lastStreamFeedback); due <= 0 {
				c.feedbackDirty = true
			} else {
				wait = min(wait, due)
			}
		}
		// Data arriving by datagram prove that the peer has the session, so
		// their feedback goes as datagrams before any leg is ready: a
		// client's first leg is not until the hello's reply arrives on its
		// stream, which a lossy leg delays by round trips, and meanwhile
		// the peer would resend everything it sent as datagrams and wait
		// for a window update.
		dgCopyReady := !dgCopyDue.IsZero() && !now.Before(dgCopyDue)
		datagramOnly := primary == nil && datagramFeedback != 0 && !c.datagramRXAt.IsZero()
		throttled := false
		if (primary != nil || datagramOnly) && (c.feedbackDirty || dgCopyReady) {
			streamDirty := c.feedbackDirty
			if !streamDirty || now.Sub(lastFeedback) >= 5*time.Millisecond || c.rx.Complete() {
				c.legsMu.RLock()
				feedback := c.feedbackLockedWithoutLegs()
				c.legsMu.RUnlock()
				frame := wireFrame{typ: frameTypeWindow, flow: feedback}
				// With datagram feedback (small_flow_datagrams), feedback for
				// a small flow goes on the streams only now and then: each
				// copy there is one more packet whose loss holds back the
				// data behind it on that stream.
				// This applies only while the peer's data copies actually
				// arrive by datagram; a change of the pressure flag (a paused
				// sender learning that room returned) always takes the streams.
				onStreams := streamDirty
				pressure := feedback.Flags&flowFlagPressure != 0
				// Feedback goes as datagrams for a small flow: unless its data
				// arrive at a quarter of the peer's small flow rate or more,
				// the rate at which the peer moves a flow to the streams.
				// A bulk flow's feedback stays on the streams, as with
				// datagrams off. Data arriving as datagrams, which their
				// acknowledgements recover, and a session no stream can
				// carry feedback for yet always have it. Like the streams'
				// copies, none on backups unless only backups carry small
				// flows now: they may be metered. Idle repeats and periodic
				// stream-sync wakeups carry no new receive state and send no
				// datagram copies; when the peer sends FEC parity, secondary
				// UDP legs space their redundant copies by feedbackCopyInterval
				// and flush the trailing copy once the spacing allows.
				active := !c.datagramRXAt.IsZero() && now.Sub(c.datagramRXAt) < datagramActiveWindow
				dgDirty := c.dgFeedbackDirty
				var feedbackLegs byte
				if !controlOnly && datagramFeedback != 0 {
					bulk := received.update(c.rx.Ack(), now)*bottleneckShare >= float64(c.cfg.PeerSmallRate)
					if (dgDirty || dgCopyReady) && (active || primary == nil || !bulk) {
						feedbackLegs = c.datagramTierLocked(datagramFeedback)
					}
				}
				dgCopyDue = time.Time{}
				var sendDgLegs byte
				if feedbackLegs != 0 {
					if !c.cfg.PeerDatagramFEC {
						sendDgLegs = feedbackLegs
					} else {
						dgPrimary := c.bestDatagramFeedbackLegLocked(feedbackLegs)
						if dgDirty {
							lastDgFeedbackAt = now
						}
						for id := uint8(0); id < maxLegs; id++ {
							if feedbackLegs&(1<<id) == 0 {
								continue
							}
							if dgDirty && (int(id) == dgPrimary || c.rx.Complete() || newlyExcluded || now.Sub(dgFeedbackAt[id]) >= feedbackCopyInterval) ||
								!dgDirty && dgFeedbackAt[id].Before(lastDgFeedbackAt) && now.Sub(dgFeedbackAt[id]) >= feedbackCopyInterval {
								sendDgLegs |= 1 << id
								dgFeedbackAt[id] = now
							} else if dgDirty || dgFeedbackAt[id].Before(lastDgFeedbackAt) {
								if due := dgFeedbackAt[id].Add(feedbackCopyInterval); dgCopyDue.IsZero() || due.Before(dgCopyDue) {
									dgCopyDue = due
								}
							}
						}
					}
				}
				if sendDgLegs != 0 {
					var sacks []stream.Range
					if active {
						sacks = c.rx.ReceivedRanges(maxFlowSACKs, sackSpan)
					}
					c.queueDatagramFeedbackLocked(frame, sacks, active, reports, reported, sendDgLegs)
					if streamDirty {
						onStreams = !active || pressure != lastStreamPressure || c.reportedFull || c.rx.Complete() || now.Sub(lastStreamFeedback) >= datagramStreamFeedback
					}
				}
				c.dgFeedbackDirty = false
				if primary == nil {
					onStreams = false // the streams take it once a leg is ready
				}
				if onStreams {
					blocked := primary.blockedFor(now)
					if !controlOnly {
						copyDue = time.Time{}
					}
					for _, leg := range c.availableLegs() {
						// Feedback goes on the least blocked leg. The other leg
						// carries a copy at least every 20 ms, or immediately when
						// the chosen leg's writer is stuck, so ACKs, windows and
						// path receipts never depend on a single path.
						// Backups carry no copies: they may be metered. Nor do
						// legs the health check excludes.
						copies := leg != primary && !controlOnly && leg.ready.Load() && c.txMode(leg.id) != legModeBackup && c.legAllowed(leg)
						if leg == primary || copies && (now.Sub(leg.feedbackAt) >= feedbackCopyInterval || blocked >= max(10*time.Millisecond, leg.path.SRTT/2)) {
							leg.queueFeedback(frame, now)
						} else if copies {
							if due := leg.feedbackAt.Add(feedbackCopyInterval); copyDue.IsZero() || due.Before(copyDue) {
								copyDue = due
							}
						}
					}
					lastStreamFeedback, streamOwed, lastStreamPressure = now, false, pressure
				} else if streamDirty {
					streamOwed = true
					wait = min(wait, datagramStreamFeedback-now.Sub(lastStreamFeedback))
				}
				if streamDirty {
					c.feedbackDirty = false
					lastFeedback, lastFeedbackSeen = now, c.rx.MaxSeen
				}
			} else {
				wait = 5*time.Millisecond - now.Sub(lastFeedback)
				throttled = true
			}
		}
		if !copyDue.IsZero() && !throttled {
			wait = min(wait, max(0, copyDue.Sub(now)))
		}
		if !dgCopyDue.IsZero() && (primary != nil || datagramOnly) && datagramFeedback != 0 && !throttled {
			wait = min(wait, max(0, dgCopyDue.Sub(now)))
		}
		legs := c.availableLegs()
		// Failover sessions are owned through the shared control channel and
		// its lease instead; others end after a bounded leg-less period.
		if c.cfg.Recovery == nil && len(legs) == 0 && !c.joiningLegs() {
			if c.legsAbsentSince.IsZero() {
				c.legsAbsentSince = now
			} else if now.Sub(c.legsAbsentSince) >= c.cfg.LegAbsentTimeout {
				c.stateMu.Unlock()
				c.fail(errNoLegs)
				return
			}
		} else {
			c.legsAbsentSince = time.Time{}
		}
		var dead []*mpLeg
		for _, leg := range legs {
			if leg.path.Stalled(now, c.cfg.PathStallTimeoutMin) && !leg.path.Stale {
				leg.path.Stale = true
				c.repairScan = true
				c.replayTO.Add(1)
			}
			// A leg without any progress for this long is closed so its
			// manager can redial, but only while the session keeps running
			// on the other leg; a sole leg is left to the session timeouts.
			if leg.path.Stale && leg.path.Stalled(now, deadLegTimeout) && c.otherUsableLeg(leg.id) != nil {
				dead = append(dead, leg)
			}
			if leg.path.Outstanding() != 0 {
				wait = min(wait, 50*time.Millisecond)
			}
		}
		var pumpErr error
		for attempts := 0; attempts < 2; attempts++ {
			if sent, err := c.reinjectLocked(now); err != nil {
				pumpErr = err
				break
			} else if sent {
				continue
			}
			// Pieces that went as datagrams only are repaired before new
			// data go out.
			if sent, err := c.repairDatagramsLocked(datagramData, now); err != nil {
				pumpErr = err
				break
			} else if sent {
				continue
			}
			if c.redundantLocked() {
				if sent, err := c.mirrorLocked(now); err != nil {
					pumpErr = err
					break
				} else if sent {
					continue
				}
				// A small flow's new data go as datagrams only where UDP
				// works; mirrorLocked copies them to the other legs.
				if datagramData != 0 && c.sendDatagramDataLocked(datagramData, now) {
					attempts--
					continue
				}
			}
			segment, ok := c.tx.NextRange(c.cfg.FrameSize)
			if !ok {
				break
			}
			leg := c.choosePathLocked(segment.Length)
			if leg == nil {
				break
			}
			if pumpErr = c.submitLocked(leg, segment, false, now); pumpErr != nil {
				break
			}
		}
		if next := c.nextDatagramDeadlineLocked(now); !next.IsZero() {
			wait = min(wait, max(next.Sub(now), time.Millisecond))
		}
		if primary != nil && c.tx.SendFIN() {
			if !primary.tryQueueControl(wireFrame{typ: frameTypeFIN, seq: c.tx.FIN}) {
				// A full control channel is transient. Do not lose the FIN.
				c.tx.FINSent = false
				c.tx.Next--
			} else {
				c.finPath, c.finSentAt = primary, now
			}
		}
		// DATA_FIN carries its sequence number, so any leg may repeat it. Resend
		// when its leg disappeared or it stayed unacknowledged for an RTO.
		if primary != nil && c.tx.FINSent && !c.tx.FINAcked && c.finPath != nil {
			gone := c.getLeg(c.finPath.id) != c.finPath
			if gone || now.Sub(c.finSentAt) >= c.finPath.path.RTO(c.cfg.PathStallTimeoutMin) {
				target := primary
				if !gone && primary == c.finPath {
					for _, leg := range c.availableLegs() {
						if leg != c.finPath && leg.ready.Load() && c.legAllowed(leg) {
							target = leg
						}
					}
				}
				if target.tryQueueControl(wireFrame{typ: frameTypeFIN, seq: c.tx.FIN}) {
					c.finPath, c.finSentAt = target, now
				}
			}
			wait = min(wait, 50*time.Millisecond)
		}
		c.updateStateCountersLocked()
		datagrams := c.takeDatagramsLocked()
		c.stateMu.Unlock()
		c.sendDatagrams(datagrams)
		for _, leg := range dead {
			c.legFailed(leg, legFailureReplay, errLegStalled)
		}
		if errors.Is(pumpErr, errMemoryLimit) {
			pumpErr = nil
			wait = min(wait, 50*time.Millisecond)
		}
		if pumpErr != nil {
			c.protocolFail(pumpErr)
			return
		}
		c.finishApplicationClose()
		// Do not let a probe initiate an otherwise lazy TFO connection.
		if primary != nil && primary.ready.Load() && c.carriedData() {
			c.scheduleProbes(now)
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(max(time.Millisecond, wait))
	}
}

const (
	idleFeedbackInterval = 15 * time.Second
	feedbackCopyInterval = 20 * time.Millisecond
	deadLegTimeout       = 15 * time.Second
	// excludedLegSilence is how long a leg the shared health check excludes
	// stays attached with nothing arriving on it. Excluded, it carries
	// nothing but probes at once (legAllowed); it closes once the check
	// allows it again, to be dialed afresh, or once it falls silent this
	// long: the verdict can land just after the path came back, while the
	// peer is delivering on the leg, whose copies would be lost with it.
	excludedLegSilence = deadLegTimeout
)

// lastHeard is when the latest whole frame arrived on the leg, or when it
// joined if none has.
func (l *mpLeg) lastHeard() time.Time {
	if at := l.readAt.Load(); at != 0 {
		return monoTime(at)
	}
	return l.addedAt
}

// heardRecently reports whether any attached leg of the session received a
// frame (or joined) within window of now.
func (c *mpCore) heardRecently(now time.Time, window time.Duration) bool {
	for _, leg := range c.availableLegs() {
		if now.Sub(leg.lastHeard()) < window {
			return true
		}
	}
	return false
}

var (
	errNoLegs     = errors.New("multipath session lost every leg")
	errLegStalled = errors.New("multipath leg made no progress")
)

// pickControlLeg chooses the ready leg whose writer is least blocked for
// connection-level control (feedback, FIN, status), a backup only when no
// other leg is ready. Ties prefer lower leg numbers.
func (c *mpCore) pickControlLeg(now time.Time) *mpLeg {
	return c.pickControlLegFrom(now, false)
}

// pickControlLegLocked is pickControlLeg that also passes over legs whose
// data this side sent went unacknowledged (stale) while another qualifies:
// such a leg may have failed silently. Caller holds stateMu.
func (c *mpCore) pickControlLegLocked(now time.Time) *mpLeg {
	return c.pickControlLegFrom(now, true)
}

func (c *mpCore) pickControlLegFrom(now time.Time, avoidStale bool) *mpLeg {
	var best *mpLeg
	var bestBlocked time.Duration
	bestRank := 0
	for _, leg := range c.availableLegs() {
		if !leg.ready.Load() || !c.legAllowed(leg) {
			continue
		}
		rank := 0 // lower is better: a backup last, a stale leg before it
		if c.txMode(leg.id) == legModeBackup {
			rank = 2
		}
		if avoidStale && leg.path.Stale {
			rank++
		}
		if blocked := leg.blockedFor(now); best == nil || rank < bestRank || rank == bestRank && blocked < bestBlocked {
			best, bestBlocked, bestRank = leg, blocked, rank
		}
	}
	return best
}

// carriedData reports whether any leg has carried data, so that a probe
// does not start an otherwise lazy early-write connection.
func (c *mpCore) carriedData() bool {
	for index := range c.legCounters {
		if c.legCounters[index].txBytes.Load() > 0 || c.legCounters[index].rxBytes.Load() > 0 {
			return true
		}
	}
	return false
}

// Caller holds both stateMu and legsMu. Feedback contains whole-path receipt
// frontiers, not local transport send completions and not application reads.
func (c *mpCore) feedbackLockedWithoutLegs() flowMessage {
	target := c.receiveTargetLocked(time.Now())
	c.feedbackSeq++
	message := flowMessage{Next: c.rx.Ack(), Limit: c.rx.Advertise(target), Seq: c.feedbackSeq}
	// The receiver is full: it refused data since the last feedback or has
	// room for less than two frames. The sender then pauses new data and only
	// repairs holes, so stored out-of-order data drain instead of growing.
	full := c.rx.Dropped > c.droppedReported || c.memory.receiveRoom() < 2*int64(c.cfg.FrameSize)
	c.droppedReported = c.rx.Dropped
	if full {
		message.Flags |= flowFlagPressure
	}
	c.reportedFull = full
	// Ask only for dropped bytes that can be stored: while full, those near
	// the next expected byte, whose repair advances in-order delivery and
	// releases memory; a repair sent beyond them would just be dropped again.
	limit := uint64(math.MaxUint64)
	if full {
		limit = c.rx.HeadPageEnd() + (stream.NearHeadPages-1)*stream.PageSize
	}
	message.NACKs = c.rx.DroppedRanges(maxFlowNACKs, limit)
	for id, leg := range c.legs {
		message.Paths[id] = leg.received
	}
	return message
}

// receiveTargetLocked returns the window to advertise: the configured ceiling
// capped by this session's fair share of the node's receive region. Storage is
// allocated only as data arrive, but an open window is a promise: the sender
// may fill all of it, in any order across paths. Every session, idle or not,
// therefore holds its open window in the region, and the windows of all
// sessions stay within it, so out-of-order data cannot fill it. Limits may
// shrink, so a window that is not used can be given back:
//   - a session's first window is half of what no other session holds, so a
//     response on a new connection is not held back a round trip, and at
//     least a small window when others hold the whole region; only the
//     small one while other transfers are growing;
//   - while the window limits the sender it grows to the max-min share, into
//     what the other sessions do not hold;
//   - otherwise it keeps its size, within the share, until another session
//     waits for the memory: then it follows what arrives, down to one frame
//     for an idle connection. With memory to spare, an idle connection that
//     resumes a transfer is not held back.
//
// It never falls below one frame: the peer may send a whole frame before any
// feedback, and a smaller window would turn that first frame into an error.
func (c *mpCore) receiveTargetLocked(now time.Time) uint64 {
	// Receiving means data arrived since the last feedback or still wait to
	// be read; periodic feedback for an idle direction does not count.
	buffered, _, _ := c.rx.Buffered()
	active := c.rx.MaxSeen != c.receivedSeen || buffered > 0
	c.receivedSeen = c.rx.MaxSeen
	window := c.rx.Limit - min(c.rx.ReadNext, c.rx.Limit)
	recent, arrived := c.recentArrivalsLocked(now)
	first := c.receiveGrant == 0
	grant := c.receiveGrant
	if first {
		grant = window
	}
	// The window limits the sender when unread data fill three quarters of
	// it, or when it is less than 4/3 of what arrived in about the last
	// second. A window-limited transfer delivers one window per round trip;
	// with an application that reads at once, the edge alone cannot show
	// that once the round trip exceeds the feedback interval. A keep-alive
	// connection never comes close to either. Arrivals are not extrapolated
	// here: a slow connection's burst early in a second would look like a
	// transfer many times its rate and claim a share it never uses.
	wanting := c.rx.MaxSeen+window/4 >= c.rx.Limit || 3*grant < 4*arrived
	reviewed := c.receiveReviewed
	c.receiveReviewed = false
	// The window is chosen and recorded in one budget critical section, so
	// sessions computing theirs at once never grant the same space twice.
	c.memory.grantReceive(c, now, active, c.receiveHeldLocked(window), wanting, first, func(room receiveRoom) int64 {
		c.receiveGrant = c.decideReceiveGrantLocked(room, now, recent, wanting, first, reviewed)
		return c.receiveHeldLocked(c.receiveGrant)
	})
	return c.receiveGrant
}

// decideReceiveGrantLocked applies the policy above to the room the node
// offers. It runs under the node's budget lock.
func (c *mpCore) decideReceiveGrantLocked(room receiveRoom, now time.Time, recent uint64, wanting, first, reviewed bool) uint64 {
	share, free, frame := uint64(room.share), uint64(room.free), uint64(c.cfg.FrameSize)
	switch {
	case first && room.busy:
		// Transfers are growing into the region: a new connection does
		// not take half of what they are about to use.
		share = min(share, uint64(room.start))
		free = max(free, uint64(room.start))
	case first:
		share = min(share, max(free/2, uint64(room.start)))
		free = max(free, uint64(room.start))
	case !wanting && reviewed && (c.rx.MaxSeen > 0 || now.Sub(c.startedAt) >= activityWindow):
		// Another session waits for memory: keep what the sender uses,
		// twice the arrivals of about a second, so that the window stays
		// clear of the rule above and a slow connection does not want
		// more at its next burst. A new connection that has received
		// nothing yet may be waiting for its first response, and keeps
		// its window for a second.
		share = min(share, max(frame, 2*recent))
	case !wanting:
		share = min(share, c.receiveGrant)
	}
	// The share says who should grow and who should give way; growth only
	// takes what the others no longer hold, since a session above its share
	// lowers its limit only at its own next feedback.
	return max(frame, min(uint64(c.cfg.ReceiveWindowBytes), share, max(c.receiveGrant, free)))
}

// receiveHeldLocked is the region storage a window of the given size may
// need: its pages beyond the first frame, or the pages already stored beyond
// the head page the session prepaid. One frame per session is not counted,
// so idle connections hold nothing; the spare quarter of the region covers
// them.
func (c *mpCore) receiveHeldLocked(window uint64) int64 {
	window -= min(window, uint64(c.cfg.FrameSize))
	stored := c.rx.Pages()
	if c.headPages > 0 {
		stored--
	}
	return max(int64(stored), int64((window+stream.PageSize-1)/stream.PageSize)) * stream.PageCharge
}

// reviewReceiveWindow asks the pump to send feedback with a recomputed
// receive window, so a window above this session's share is given back.
func (c *mpCore) reviewReceiveWindow() {
	c.windowReview.Store(true)
	wakeFlow(c.pumpWake)
}

// recentArrivalsLocked returns the bytes that arrive in about a second: the
// larger of the previous second and the current one so far, extrapolated to a
// second (over at least 100 ms), so a transfer that has just started is not
// taken for an idle one. It also returns what actually arrived in about the
// last second, without extrapolation: the burst of a slow connection that
// happens to arrive early in a second must not look like a fast transfer.
func (c *mpCore) recentArrivalsLocked(now time.Time) (uint64, uint64) {
	elapsed := now.Sub(c.arrivalAt)
	if elapsed >= activityWindow {
		c.arrivalPrev = c.rx.MaxSeen - c.arrivalBase
		if elapsed >= 2*activityWindow {
			c.arrivalPrev = 0
		}
		c.arrivalAt, c.arrivalBase, elapsed = now, c.rx.MaxSeen, 0
	}
	arrived := c.rx.MaxSeen - c.arrivalBase
	current := float64(arrived) * float64(activityWindow) / float64(max(elapsed, 100*time.Millisecond))
	return max(c.arrivalPrev, uint64(current)), max(c.arrivalPrev, arrived)
}

// repairBudgetLocked limits receiver-requested repairs to a quarter of the
// carrying paths' delivery rate per RTT, so repairs never crowd out new data.
func (c *mpCore) repairBudgetLocked(now time.Time) bool {
	rate, rtt := c.carryingRateLocked()
	interval := max(rtt, 10*time.Millisecond)
	if now.Sub(c.repairWindowAt) >= interval {
		c.repairWindowAt, c.repairWindowBytes = now, 0
	}
	return c.repairWindowBytes < max(uint64(rate*interval.Seconds()/4), 2*uint64(c.cfg.FrameSize))
}

func (c *mpCore) handleWindow(message flowMessage) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	// Datagram copies of feedback may arrive after the session released
	// its state.
	if c.isDone() {
		return nil
	}
	// Copies of feedback travel on both legs and may arrive out of order.
	// The acknowledgement only advances; the rest, the window limit included,
	// only applies when newer.
	newest := message.Seq > c.peerFeedbackSeq
	if err := c.tx.Acknowledge(message.Next, message.Limit, newest); err != nil {
		return err
	}
	now := time.Now()
	if newest {
		c.peerFeedbackSeq = message.Seq
		c.peerPressure = message.Flags&flowFlagPressure != 0
		c.queueRepairsLocked(message.NACKs, now)
	}
	c.ackDatagramsLocked(message.SACKs, message.acks, message.ackLegs, now)
	for _, leg := range c.availableLegs() {
		if err := leg.path.Feedback(message.Paths[leg.id], now); err != nil {
			return err
		}
		leg.inflight.Store(int64(leg.path.Outstanding()))
	}
	for c.mappingHead < len(c.mappings) && c.mappings[c.mappingHead].end <= c.tx.Una {
		c.mappings[c.mappingHead] = dataMapping{}
		c.mappingHead++
	}
	if c.mappingHead < len(c.mappings) {
		c.mappings[c.mappingHead].seq = max(c.mappings[c.mappingHead].seq, c.tx.Una)
	}
	if c.mappingHead == len(c.mappings) {
		c.mappings = c.mappings[:0]
		if cap(c.mappings) > 1024 {
			c.mappings = nil
		}
		c.mappingHead = 0
	} else if c.mappingHead >= 1024 && c.mappingHead*2 >= len(c.mappings) {
		n := copy(c.mappings, c.mappings[c.mappingHead:])
		clear(c.mappings[n:])
		c.mappings = c.mappings[:n]
		c.mappingHead = 0
	}
	c.updateStateCountersLocked()
	wakeFlow(c.txWake)
	wakeFlow(c.pumpWake)
	return nil
}

// provisionalLocked returns what an unmeasured path borrows: the best measured
// delivery rate and the longest measured round-trip time.
func (c *mpCore) provisionalLocked() (float64, time.Duration) {
	rate, delay := float64(0), time.Duration(0)
	for _, leg := range c.availableLegs() {
		rate = max(rate, leg.path.Rate)
		if leg.path.MinimumRTT > 0 {
			delay = max(delay, leg.path.MinimumRTT)
		} else {
			delay = max(delay, leg.path.SRTT)
		}
	}
	return rate, delay
}

// initialPipeline bounds a path until its first delivery-rate sample.
// Thereafter the connection-level byte window and memory, not an extra
// per-path cwnd, bound lookahead.
func (c *mpCore) initialPipeline() uint64 {
	return min(uint64(c.cfg.QueueBytes), uint64(c.cfg.FrameSize)*4)
}

// maxSkewRTTs bounds, in the slower path's propagation round trips, how much
// later than the best path a segment handed to it may arrive.
const maxSkewRTTs = 8

// choosePathLocked implements earliest-completion-first scheduling (ECF, as in
// BLEST and Linux MPTCP's linger-time rule): each path's completion time is
// its queued work over its delivery rate plus its one-way delay. The best
// available path is used. While the application keeps the connection
// backlogged, a slower path that is free takes data too, as long as the
// receive window can hold what the best path delivers before the slower
// segment arrives (BLEST) and the segment arrives within maxSkewRTTs of the
// slower path's round trips after the best path's; every path then stays
// busy, as with MPTCP's default scheduler. A lossy or high-latency path is not
// starved because its completion estimate is far behind: data waiting there
// for retransmissions delay in-order delivery only within those bounds. Once
// the application has finished (DATA_FIN queued) or handed over everything it
// has for now, the rule is strict ECF: a slower path only takes a segment it
// delivers before the best path could deliver all pending data, so the tail
// of a transfer is not left on a slow or starting path.
func (c *mpCore) choosePathLocked(length int) *mpLeg {
	legs := c.availableLegs()
	provisionalRate, provisionalDelay := c.provisionalLocked()
	// A full receiver asked for a pause: keep at most two frames of new data
	// in flight until it reports room again; repairs continue meanwhile.
	if c.peerPressure && c.tx.Next-c.tx.Una >= 2*uint64(c.cfg.FrameSize) {
		return nil
	}
	now := time.Now()
	// A small flow sends new data on whichever leg of its tier is free
	// first; mirrorLocked copies it to the others. Early-write legs that
	// are not ready yet take copies with their hello.
	if !c.active.Load() {
		if leg := c.bestIdleLegLocked(nil, uint64(length), false); leg != nil {
			return leg
		}
		return nil
	}
	var chosen, best *mpLeg
	chosenTime, bestTime := math.Inf(1), math.Inf(1)
	initial := c.initialPipeline()
	tier := c.tierMaskLocked(true)
	// Legs still waiting for their early-write hello response take bulk
	// data only while no leg of the tier is ready.
	anyReady := false
	for _, leg := range legs {
		if tier&(1<<leg.id) != 0 && leg.ready.Load() {
			anyReady = true
		}
	}
	var completion [maxLegs]float64
	for _, leg := range legs {
		if tier&(1<<leg.id) == 0 || anyReady && !leg.ready.Load() {
			continue
		}
		completion[leg.id] = leg.path.CompletionTime(length, provisionalRate, provisionalDelay, now)
		if completion[leg.id] < bestTime {
			best, bestTime = leg, completion[leg.id]
		}
	}
	for _, leg := range legs {
		if tier&(1<<leg.id) == 0 || anyReady && !leg.ready.Load() {
			continue
		}
		// A penalized path recently held the connection head back; it takes
		// no new data until its penalty (one of its RTTs) expires.
		if leg.busy || leg.penaltyUntil.After(now) {
			continue
		}
		// Until some leg has a rate sample, the best leg is not held to an
		// initial window: a new connection starts at full speed on it, as
		// on a single path, while the others are probed with one window.
		if (provisionalRate > 0 || leg != best) && leg.path.Outstanding()+uint64(length) > leg.path.Pipeline(initial, uint64(c.cfg.SendBufferBytes)) {
			continue
		}
		if completion[leg.id] < chosenTime {
			chosen, chosenTime = leg, completion[leg.id]
		}
	}
	if chosen == nil || chosen == best {
		return chosen
	}
	bestRate := best.path.Rate
	if bestRate <= 0 {
		bestRate = provisionalRate
	}
	// BLEST: the receiver cannot deliver past a segment still on the slower
	// path, so the window must hold what the best path sends meanwhile, or
	// the best path stalls behind it.
	if room := c.tx.WindowEnd - min(c.tx.WindowEnd, c.tx.Next+uint64(length)); bestRate*(chosenTime-bestTime) > float64(room) {
		return nil
	}
	// A large window alone would let a slower path hold seconds of data, as
	// in the send buffer of a TCP child whose window collapsed after loss,
	// stalling in-order delivery that long. The segment may arrive at most
	// maxSkewRTTs of the slower path's own round trips after the best path
	// could deliver it: enough for a lossy QUIC child, whose data wait a few
	// round trips for retransmissions while it still has capacity to spare.
	rtt := chosen.path.MinimumRTT
	if rtt == 0 {
		rtt = max(chosen.path.SRTT, provisionalDelay)
	}
	if chosenTime-bestTime > maxSkewRTTs*rtt.Seconds() {
		return nil
	}
	pending := c.tx.WriteNext - min(c.tx.Next, c.tx.WriteNext)
	backlogged := c.writerBacklogged(now) || pending+uint64(c.cfg.FrameSize) > c.unsentLimitLocked()
	if c.tx.HasFIN || !backlogged {
		drain := bestTime + float64(pending-min(pending, uint64(length)))/max(bestRate, 1)
		if chosenTime > drain+0.002 {
			return nil
		}
	}
	return chosen
}

func (c *mpCore) submitLocked(leg *mpLeg, segment stream.Segment, repair bool, now time.Time) error {
	prepaid := false
	// Legs of the current tier may prepay a few frames under memory
	// pressure, so that the flow always progresses.
	essential := c.currentTierLocked()&(1<<leg.id) != 0
	if !c.memory.reservePage(128, essential) {
		if !essential || leg.prepaidFlights >= 16 {
			return errMemoryLimit
		}
		leg.prepaidFlights++
		prepaid = true
	}
	pathSeq, err := leg.path.Submitted(segment.Length, now, prepaid)
	if err != nil {
		leg.path.ReleaseFlight(prepaid)
		return err
	}
	if !repair {
		if err = c.tx.Sent(segment); err != nil {
			return err
		}
		wakeFlow(c.txWake)
		c.mappings = append(c.mappings, dataMapping{
			seq: segment.Seq, end: segment.End(), path: leg.id, generation: leg.path.Generation,
			pathEnd: pathSeq + uint64(segment.Length), sentAt: now,
		})
	}
	leg.mirrorNext = max(leg.mirrorNext, segment.End())
	segment.Buffer.Retain()
	frame := wireFrame{typ: frameTypeData, seq: segment.Seq, pathSeq: pathSeq, generation: leg.path.Generation, data: segment.Data(), buffer: segment.Buffer, replay: repair}
	leg.busy = true
	leg.queuedBytes.Add(int64(segment.Length))
	leg.inflight.Store(int64(leg.path.Outstanding()))
	updateAtomicPeak(&c.legPeak[leg.id], int64(leg.path.Outstanding()))
	select {
	case leg.send <- frame:
		return nil
	default:
		segment.Buffer.Release()
		leg.queuedBytes.Add(-int64(segment.Length))
		leg.busy = false
		return errors.New("multipath assignment invariant violated")
	}
}

// Reinjection borrows data from the same queue used by first transmission. It
// neither consumes new window space nor needs a new payload allocation. There
// is no separate leg1 replay map, idle-credit epoch, or reconnect-on-RTO state.
func (c *mpCore) reinjectLocked(now time.Time) (bool, error) {
	if sent, err := c.repairDroppedLocked(now); sent || err != nil {
		return sent, err
	}
	if sent, err := c.repairMappingsLocked(now); sent || err != nil {
		return sent, err
	}
	if sent, err := c.opportunisticLocked(now); sent || err != nil {
		return sent, err
	}
	return c.tailReinjectLocked(now)
}

// tailReinjectLocked resends, on an idle path, data near the connection head
// that a slower path would deliver later than the idle path can, once there
// is no new data left to send. At the end of a transfer the receiver waits for
// the last byte; frames still queued on a slower or still-starting path would
// otherwise set the completion time. Whichever copy arrives first is used.
func (c *mpCore) tailReinjectLocked(now time.Time) (bool, error) {
	if c.mappingHead >= len(c.mappings) || !c.active.Load() {
		return false, nil
	}
	if c.tx.Next < c.tx.WriteNext || !c.tx.HasFIN && c.writerBacklogged(now) {
		return false, nil
	}
	provisionalRate, provisionalDelay := c.provisionalLocked()
	for i := c.mappingHead; i < len(c.mappings) && i < c.mappingHead+64; i++ {
		mapping := &c.mappings[i]
		if !mapping.repairedAt.IsZero() || mapping.end <= c.tx.Una {
			continue
		}
		slow := c.getLeg(mapping.path)
		if slow == nil || slow.path.Generation != mapping.generation || mapping.pathEnd <= slow.path.Received {
			continue
		}
		length := mapping.end - max(mapping.seq, c.tx.Una)
		fast := c.bestIdleLegLocked(slow, length, false)
		if fast == nil {
			return false, nil
		}
		fastArrival := fast.path.CompletionTime(int(length), provisionalRate, provisionalDelay, now)
		if fastArrival+0.002 >= slow.path.RemainingDelivery(mapping.pathEnd, mapping.sentAt, provisionalDelay, now) {
			continue
		}
		segment, ok := c.tx.Range(max(mapping.seq, c.tx.Una), int(length))
		if !ok {
			continue
		}
		if err := c.submitLocked(fast, segment, true, now); err != nil {
			return false, err
		}
		mapping.repaired(fast, now)
		c.tailE.Add(1)
		c.tailB.Add(uint64(segment.Length))
		return true, nil
	}
	return false, nil
}

// repairDroppedLocked resends byte ranges the receiver reported as dropped
// for lack of memory. Several holes are repaired per round trip.
func (c *mpCore) repairDroppedLocked(now time.Time) (bool, error) {
	for len(c.repairQueue) > 0 && c.repairBudgetLocked(now) {
		r := &c.repairQueue[0]
		start, end := max(r.Start, c.tx.Una), min(r.End, c.tx.Next)
		if start >= end {
			c.repairQueue = c.repairQueue[1:]
			continue
		}
		target := c.bestIdleLegLocked(nil, end-start, false)
		if target == nil {
			return false, nil
		}
		segment, ok := c.tx.Range(start, int(min(end-start, uint64(c.cfg.FrameSize))))
		if !ok {
			c.repairQueue = c.repairQueue[1:]
			continue
		}
		if err := c.submitLocked(target, segment, true, now); err != nil {
			return false, err
		}
		r.Start = segment.End()
		if len(c.repairSent) >= maxRepairRecords {
			c.repairSent = c.repairSent[1:]
		}
		c.repairSent = append(c.repairSent, repairRecord{Range: stream.Range{Start: segment.Seq, End: segment.End()}, at: now})
		c.repairWindowBytes += uint64(segment.Length)
		c.fallbackB.Add(uint64(segment.Length))
		c.fallbackF.Add(1)
		c.fallbackE.Add(1)
		return true, nil
	}
	return false, nil
}

// repairRecord is a repair sent at a time: the receiver keeps reporting its
// range until the repair arrives, which must not queue it again.
type repairRecord struct {
	stream.Range
	at time.Time
}

// maxRepairRecords bounds queued and recently sent repairs. Ranges beyond it
// are reported again by later feedback.
const maxRepairRecords = 64

// uncoveredRanges returns the parts of r that no range in covered overlaps.
func uncoveredRanges(r stream.Range, covered []stream.Range) []stream.Range {
	slices.SortFunc(covered, func(a, b stream.Range) int { return cmp.Compare(a.Start, b.Start) })
	var out []stream.Range
	cursor := r.Start
	for _, c := range covered {
		if c.End <= cursor {
			continue
		}
		if c.Start >= r.End {
			break
		}
		if c.Start > cursor {
			out = append(out, stream.Range{Start: cursor, End: c.Start})
		}
		cursor = c.End
	}
	if cursor < r.End {
		out = append(out, stream.Range{Start: cursor, End: r.End})
	}
	return out
}

// queueRepairsLocked accepts the receiver's dropped ranges. Bytes already
// waiting in the queue, or sent within a retransmission timeout, are not
// queued again: a writer that cannot send repairs yet must not let repeated
// feedback pile up copies of the same work. The rest of a range is queued,
// so a gap that moved after a partial repair is repaired at once.
func (c *mpCore) queueRepairsLocked(nacks []stream.Range, now time.Time) {
	timeout := c.repairTimeoutLocked()
	sent := c.repairSent[:0]
	for _, record := range c.repairSent {
		if record.End > c.tx.Una && now.Sub(record.at) < timeout {
			sent = append(sent, record)
		}
	}
	clear(c.repairSent[len(sent):])
	c.repairSent = sent
	for _, r := range nacks {
		r.Start, r.End = max(r.Start, c.tx.Una), min(r.End, c.tx.Next)
		if r.Start >= r.End {
			continue
		}
		covered := make([]stream.Range, 0, len(c.repairQueue)+len(c.repairSent))
		covered = append(covered, c.repairQueue...)
		for _, record := range c.repairSent {
			covered = append(covered, record.Range)
		}
		for _, piece := range uncoveredRanges(r, covered) {
			if len(c.repairQueue) >= maxRepairRecords {
				break
			}
			c.repairQueue = append(c.repairQueue, piece)
		}
	}
	if len(c.repairQueue) > 0 {
		wakeFlow(c.pumpWake)
	}
}

func (c *mpCore) repairTimeoutLocked() time.Duration {
	timeout := time.Duration(0)
	for _, leg := range c.availableLegs() {
		timeout = max(timeout, leg.path.RTO(c.cfg.PathStallTimeoutMin))
	}
	return max(timeout, 200*time.Millisecond)
}

// bestIdleLegLocked returns the idle leg of the current tier with the
// earliest completion time, excluding avoid. For a small flow it may be an
// early-write leg still waiting for its hello response, unless ready.
func (c *mpCore) bestIdleLegLocked(avoid *mpLeg, length uint64, ready bool) *mpLeg {
	now := time.Now()
	provisional, provisionalDelay := c.provisionalLocked()
	var best *mpLeg
	bestTime := math.Inf(1)
	tier := c.currentTierLocked()
	for _, leg := range c.availableLegs() {
		if leg == avoid || leg.busy || tier&(1<<leg.id) == 0 || !leg.ready.Load() && (ready || leg.readPreamble == nil || c.active.Load()) {
			continue
		}
		if t := leg.path.CompletionTime(int(length), provisional, provisionalDelay, now); t < bestTime {
			best, bestTime = leg, t
		}
	}
	return best
}

// repairMappingsLocked reinjects mappings whose leg failed (lost generation)
// or stalled, and the connection head when a path receipt shows it arrived
// but the Data ACK did not move (receiver eviction). The full scan only runs
// after a leg failed or stalled; otherwise only the head is examined.
func (c *mpCore) repairMappingsLocked(now time.Time) (bool, error) {
	last := len(c.mappings)
	if !c.repairScan {
		last = min(last, c.mappingHead+1)
	}
	candidates := false
	for i := c.mappingHead; i < last; i++ {
		mapping := &c.mappings[i]
		owner := c.getLeg(mapping.path)
		lost := owner == nil || owner.path.Generation != mapping.generation
		stale := !lost && owner.path.Stale
		// A receipt for data ABOVE snd_una is ordinary reordering, not loss.
		// Only the missing connection head can have been pruned after receipt.
		pruned := i == c.mappingHead && mapping.seq == c.tx.Una && !lost && owner.path.Received >= mapping.pathEnd
		if !lost && !stale && !pruned {
			continue
		}
		candidates = true
		// A path receipt with no corresponding Data ACK may indicate receive
		// pruning. Allow normal coalescing/reordering before repairing it.
		if pruned && !stale && now.Sub(mapping.sentAt) < owner.path.RTO(c.cfg.PathStallTimeoutMin) {
			continue
		}
		// Repair on a different, healthy path whenever one exists. The
		// mapping's leg itself took the data, so it must be ready: an
		// early-write leg would hold the repair until its hello is
		// answered, while another leg could take it now.
		// A lost mapping's incarnation is gone: the leg now under its id
		// is a new one and may carry it, which matters when it is the only
		// leg of the tier.
		var avoid *mpLeg
		if stale {
			avoid = owner
		}
		target := c.bestIdleLegLocked(avoid, mapping.end-max(mapping.seq, c.tx.Una), true)
		if target == nil {
			continue
		}
		// A repair or reinjection is given the timeout of the leg that took
		// it to arrive, unless that leg is gone: its copy went with it.
		if !mapping.repairedAt.IsZero() {
			if copyLeg := c.getLeg(mapping.repairPath); copyLeg != nil && copyLeg.path.Generation == mapping.repairGen && now.Sub(mapping.repairedAt) < copyLeg.path.RTO(c.cfg.PathStallTimeoutMin) {
				continue
			}
		}
		segment, ok := c.tx.Range(max(mapping.seq, c.tx.Una), int(mapping.end-max(mapping.seq, c.tx.Una)))
		if !ok {
			continue
		}
		if err := c.submitLocked(target, segment, true, now); err != nil {
			return false, err
		}
		mapping.path, mapping.generation = target.id, target.path.Generation
		mapping.pathEnd = target.path.Sent
		mapping.sentAt = now
		mapping.repaired(target, now)
		c.fallbackB.Add(uint64(segment.Length))
		c.fallbackF.Add(1)
		c.fallbackE.Add(1)
		return true, nil
	}
	if c.repairScan && !candidates {
		c.repairScan = false
	}
	return false, nil
}

// opportunisticLocked implements opportunistic reinjection with penalization
// (as in MPTCP): when new data are blocked by the receive window or the send
// history while data near the connection head wait on a path that has
// delivered nothing for a whole RTT, or that would deliver them later than an
// idle path can now, the idle path resends them in order, and the slow path
// takes no new data for one of its RTTs.
func (c *mpCore) opportunisticLocked(now time.Time) (bool, error) {
	if c.mappingHead >= len(c.mappings) || !c.active.Load() {
		return false, nil
	}
	frame := uint64(c.cfg.FrameSize)
	windowBlocked := c.tx.WriteNext > c.tx.Next && c.tx.Next >= c.tx.WindowEnd
	historyBlocked := c.tx.Buffered()+frame > c.historyLimitLocked(now)
	if !windowBlocked && !historyBlocked {
		return false, nil
	}
	head := &c.mappings[c.mappingHead]
	slow := c.getLeg(head.path)
	if slow == nil || slow.path.Generation != head.generation {
		return false, nil
	}
	fast := c.bestIdleLegLocked(slow, frame, false)
	if fast == nil || fast.path.SRTT == 0 || slow.path.SRTT == 0 {
		return false, nil
	}
	// A path that delivered nothing for a whole RTT of its own holds the head
	// back; so does one whose remaining data arrive later than a resend on
	// the idle path. Ordinary RTT differences are left to ECF scheduling.
	stuck := now.Sub(slow.path.LastProgress) >= max(slow.path.SRTT, 2*fast.path.SRTT)
	_, provisionalDelay := c.provisionalLocked()
	limit := c.tx.Una + uint64(fast.path.Rate*slow.path.SRTT.Seconds())
	for i := c.mappingHead; i < len(c.mappings) && i < c.mappingHead+64; i++ {
		mapping := &c.mappings[i]
		if mapping.seq >= limit && i > c.mappingHead {
			break
		}
		if mapping.path != slow.id || mapping.generation != slow.path.Generation || mapping.end <= c.tx.Una {
			continue
		}
		if !mapping.repairedAt.IsZero() && now.Sub(mapping.repairedAt) < fast.path.SRTT {
			continue
		}
		length := mapping.end - max(mapping.seq, c.tx.Una)
		late := fast.path.CompletionTime(int(length), 0, provisionalDelay, now)+0.002 < slow.path.RemainingDelivery(mapping.pathEnd, mapping.sentAt, provisionalDelay, now)
		if !late && (!stuck || now.Sub(mapping.sentAt) < fast.path.SRTT) {
			continue
		}
		segment, ok := c.tx.Range(max(mapping.seq, c.tx.Una), int(mapping.end-max(mapping.seq, c.tx.Una)))
		if !ok {
			continue
		}
		if err := c.submitLocked(fast, segment, true, now); err != nil {
			return false, err
		}
		// The original copy stays in flight on the slow path; whichever
		// arrives first is used. Only the repair time is recorded. The slow
		// path takes no new data for one of its RTTs: its smoothed RTT if it
		// stopped delivering, otherwise its propagation RTT. A lossy path's
		// smoothed RTT includes its retransmission waits, and idling it that
		// long would leave its capacity unused.
		mapping.repaired(fast, now)
		penalty := slow.path.SRTT
		if !stuck && slow.path.MinimumRTT > 0 {
			penalty = slow.path.MinimumRTT
		}
		slow.penaltyUntil = now.Add(penalty)
		c.opportunisticE.Add(1)
		c.fallbackB.Add(uint64(segment.Length))
		c.fallbackF.Add(1)
		return true, nil
	}
	return false, nil
}

// redundantLocked reports whether the flow is small: every leg of its tier
// carries every byte. A flow below the small flow rate does not need
// another path's capacity: a copy on it serves the flow better than
// aggregation would.
func (c *mpCore) redundantLocked() bool {
	if c.cfg.SmallRate == 0 || c.active.Load() {
		return false
	}
	// Rate-limited, as a token bucket of redundantBurst refilled at the
	// rate: once a flow sends faster for longer than the burst covers, it
	// becomes bulk. A fast download thus leaves after about a burst, rather
	// than after a sampling period in which it could have sent megabytes,
	// every one copied; an idle connection saves no more than one burst for
	// a later transfer.
	now := time.Now()
	if c.redundantAt.IsZero() {
		c.redundantAt, c.redundantTokens, c.redundantNext = now, redundantBurst, c.tx.Next
	}
	c.redundantTokens = min(redundantBurst, c.redundantTokens+float64(c.cfg.SmallRate)*now.Sub(c.redundantAt).Seconds())
	c.redundantTokens -= float64(c.tx.Next - c.redundantNext)
	c.redundantAt, c.redundantNext = now, c.tx.Next
	if c.redundantTokens < 0 {
		c.enterBulk(activationInfo{Reason: activationReasonThroughput, ThresholdBytesPS: c.cfg.SmallRate})
		return false
	}
	return true
}

// redundantBurst is how much a rate-limited redundant flow may send beyond
// its rate: a page's first responses fit.
const redundantBurst = 256 << 10

// mirrorLocked sends, on an idle ready leg, the oldest bytes not yet
// acknowledged that this leg has not carried. Each leg thus streams the whole
// unacknowledged queue in order and the receiver keeps the first copy; a slow
// leg skips what was acknowledged meanwhile and never holds the others back.
func (c *mpCore) mirrorLocked(now time.Time) (bool, error) {
	tier := c.tierMaskLocked(false)
	for _, leg := range c.availableLegs() {
		// A joining early-write leg sends its hello with its first copy.
		if leg.busy || tier&(1<<leg.id) == 0 || c.mirrorBackloggedLocked(leg) {
			continue
		}
		start, end := c.mirrorRangeLocked(leg.id, max(leg.mirrorNext, c.tx.Una), c.tx.Next)
		if start >= end {
			continue
		}
		segment, ok := c.tx.Range(start, int(min(end-start, uint64(c.cfg.FrameSize))))
		if !ok {
			continue
		}
		if err := c.submitLocked(leg, segment, true, now); err != nil {
			return false, err
		}
		c.mirrorE.Add(1)
		c.mirrorB.Add(uint64(segment.Length))
		c.legCounters[leg.id].copyBytes.Add(uint64(segment.Length))
		return true, nil
	}
	return false, nil
}

// mirrorQueueFloor and mirrorQueueRTTs bound how much of a small flow a leg
// may hold that it has not delivered yet, as time at the leg's own delivery
// rate: max(floor, RTTs × its minimum RTT).
const (
	mirrorQueueFloor = 250 * time.Millisecond
	mirrorQueueRTTs  = 3
)

// mirrorBackloggedLocked reports whether a leg already holds more of the
// flow than it delivers within its mirror queue bound. A copy only helps
// while it can still arrive in time: a slow leg copying a faster small flow
// (a 5 Mbit/s backup copying 20 Mbit/s) whose writes go into deep buffers
// (the server's leg sockets, a TCP child's send buffer) would otherwise
// queue seconds of copies the other legs deliver first, and when those legs
// fail, the receiver waits for the stale copies before anything new
// arrives. Such a leg takes no more copies until it catches up; its cursor
// then resumes at the oldest unacknowledged byte. Caller holds stateMu.
func (c *mpCore) mirrorBackloggedLocked(leg *mpLeg) bool {
	outstanding := leg.path.Outstanding()
	if outstanding == 0 {
		return false
	}
	// Without a delivery sample there is nothing to judge by yet: a new
	// session's fast leg must not be held back while its first frames are
	// in flight.
	rate := leg.path.Rate
	if rate <= 0 {
		return false
	}
	rtt := leg.path.MinimumRTT
	if rtt == 0 {
		rtt = leg.path.SRTT
	}
	limit := max(mirrorQueueFloor, mirrorQueueRTTs*rtt).Seconds()
	// The delivery rate follows what the flow sends, so a fast leg carrying
	// a slow flow may briefly look slow; its recent deliveries still arrive
	// at its propagation delay. A leg holding stale copies shows both.
	return float64(outstanding)/rate > limit && leg.path.ObservedDelay() > limit
}

// dataModeLocked is how the flow sends new data now: small (a copy on every
// leg of its tier), bulk (aggregated over the legs carrying all flows), or
// failover (a lower tier took over because no leg of the usual one is
// usable). Caller holds stateMu.
func (c *mpCore) dataModeLocked() uint64 {
	bulk := c.active.Load()
	tier := c.tierMaskLocked(bulk)
	usual := legModeAll
	for id := uint8(0); id < maxLegs; id++ {
		if tier&(1<<id) != 0 && c.txMode(id) > usual && !(c.txMode(id) == legModeSmall && !bulk) {
			usual = c.txMode(id)
		}
	}
	switch {
	case tier != 0 && usual != legModeAll:
		return dataModeFailover
	case bulk:
		return dataModeBulk
	default:
		return dataModeSmall
	}
}

const (
	dataModeSmall    uint64 = 1
	dataModeBulk     uint64 = 2
	dataModeFailover uint64 = 3
)

func dataModeName(mode uint64) string {
	switch mode {
	case dataModeSmall:
		return "small"
	case dataModeBulk:
		return "bulk"
	case dataModeFailover:
		return "failover"
	default:
		return "unknown"
	}
}
