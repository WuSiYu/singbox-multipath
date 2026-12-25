package multipath

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"time"
)

const (
	senderStatusSchemaVersion byte = 6                     // leg modes, copies
	senderStatusPayloadSize        = 4 + (25+13*maxLegs)*8 // largest payload
	senderStatusHeaderSize         = 3

	senderStatusFlagActive byte = 1 << iota
	senderStatusFlagLeg0Present
	senderStatusFlagLeg1Present
	senderStatusFlagMemoryPressure
)

type senderStatus struct {
	DataMode                 uint64
	SendBufferLimit          uint64
	ReceiveWindowLimit       uint64
	LegDeliveryRate          [maxLegs]uint64
	LegDeliveryRTT           [maxLegs]uint64
	LegMinimumRTT            [maxLegs]uint64
	LegPipeline              [maxLegs]uint64 // in-flight limit
	LegOutstanding           [maxLegs]uint64 // bytes in flight
	UnsentLimit              uint64          // current effective limits
	HistoryLimit             uint64
	OpportunisticEvents      uint64
	TailEvents               uint64
	TailBytes                uint64
	Sequence                 uint64
	Flags                    byte
	LogicalTX                uint64
	LegTX                    [maxLegs]uint64
	LegTXFrames              [maxLegs]uint64
	LegBacklog               [maxLegs]uint64
	LegWriting               [maxLegs]uint64
	LegWriteBlockedNanos     [maxLegs]uint64
	LegPeakBacklog           [maxLegs]uint64
	SendBufferBytes          uint64
	ReplayPeakBytes          uint64
	FallbackBytes            uint64
	FallbackFrames           uint64
	FallbackEvents           uint64
	ReplayTimeouts           uint64
	BackpressureEvents       uint64
	BackpressureNanos        uint64
	MemoryUsed               uint64
	MemoryPeakUsed           uint64
	MemoryPressureEvents     uint64
	MemoryBackpressureEvents uint64
	LegFailures              [maxLegs]uint64
	LegCopyTX                [maxLegs]uint64 // redundant copies of small flows
	BulkEntries              uint64
	BulkExits                uint64
	LastFailureLeg           byte
	LastFailureStage         byte
}

func senderStatusStageCode(stage legFailureStage) byte {
	switch stage {
	case legFailureWriteControl:
		return 1
	case legFailureWriteData:
		return 2
	case legFailureHandshake:
		return 3
	case legFailureReadData:
		return 4
	case legFailureReplay:
		return 5
	default:
		return 0
	}
}

func senderStatusStage(code byte) legFailureStage {
	switch code {
	case 1:
		return legFailureWriteControl
	case 2:
		return legFailureWriteData
	case 3:
		return legFailureHandshake
	case 4:
		return legFailureReadData
	case 5:
		return legFailureReplay
	default:
		return ""
	}
}

// senderStatusSize is the payload of a sender status covering legs legs.
func senderStatusSize(legs int) int { return 4 + (25+13*legs)*8 }

// encodeSenderStatus writes per-leg values for the legs that have any, at
// least two (variable length).
func encodeSenderStatus(status senderStatus) []byte {
	legs := 2
	for id := 2; id < maxLegs; id++ {
		if status.LegTX[id] != 0 || status.LegOutstanding[id] != 0 || status.LegFailures[id] != 0 {
			legs = id + 1
		}
	}
	payload := make([]byte, senderStatusSize(legs))
	payload[0] = senderStatusSchemaVersion
	payload[1] = status.Flags
	payload[2] = status.LastFailureLeg
	payload[3] = status.LastFailureStage
	offset := 4
	put := func(value uint64) {
		binary.BigEndian.PutUint64(payload[offset:offset+8], value)
		offset += 8
	}
	put(status.Sequence)
	put(status.LogicalTX)
	put(uint64(legs))
	for _, values := range senderStatusLegArrays(&status) {
		for id := range legs {
			put(values[id])
		}
	}
	for _, value := range senderStatusScalars(&status) {
		put(*value)
	}
	for id := range legs {
		put(status.LegFailures[id])
	}
	return payload
}

func senderStatusLegArrays(status *senderStatus) []*[maxLegs]uint64 {
	return []*[maxLegs]uint64{
		&status.LegTX, &status.LegTXFrames, &status.LegBacklog, &status.LegWriting,
		&status.LegWriteBlockedNanos, &status.LegPeakBacklog, &status.LegDeliveryRate,
		&status.LegDeliveryRTT, &status.LegMinimumRTT, &status.LegPipeline, &status.LegOutstanding,
		&status.LegCopyTX,
	}
}

func senderStatusScalars(status *senderStatus) []*uint64 {
	return []*uint64{
		&status.SendBufferBytes, &status.ReplayPeakBytes, &status.FallbackBytes, &status.FallbackFrames,
		&status.FallbackEvents, &status.ReplayTimeouts, &status.BackpressureEvents, &status.BackpressureNanos,
		&status.MemoryUsed, &status.MemoryPeakUsed, &status.MemoryPressureEvents, &status.MemoryBackpressureEvents,
		&status.DataMode, &status.SendBufferLimit, &status.ReceiveWindowLimit,
		&status.UnsentLimit, &status.HistoryLimit,
		&status.OpportunisticEvents, &status.TailEvents, &status.TailBytes,
		&status.BulkEntries, &status.BulkExits,
	}
}

func decodeSenderStatus(payload []byte) (senderStatus, error) {
	var status senderStatus
	if len(payload) < senderStatusSize(1) || payload[0] != senderStatusSchemaVersion {
		return status, errors.New("invalid multipath sender status")
	}
	status.Flags = payload[1]
	status.LastFailureLeg = payload[2]
	status.LastFailureStage = payload[3]
	offset := 4
	read := func() uint64 {
		value := binary.BigEndian.Uint64(payload[offset : offset+8])
		offset += 8
		return value
	}
	status.Sequence = read()
	status.LogicalTX = read()
	legs := read()
	if legs == 0 || legs > maxLegs || len(payload) != senderStatusSize(int(legs)) {
		return status, errors.New("invalid multipath sender status length")
	}
	for _, values := range senderStatusLegArrays(&status) {
		for id := range legs {
			values[id] = read()
		}
	}
	for _, value := range senderStatusScalars(&status) {
		*value = read()
	}
	for id := range legs {
		status.LegFailures[id] = read()
	}
	return status, nil
}

func writeSenderStatus(conn net.Conn, status senderStatus) error {
	payload := encodeSenderStatus(status)
	frame := make([]byte, senderStatusHeaderSize+len(payload))
	frame[0] = frameTypeSenderStatus
	binary.BigEndian.PutUint16(frame[1:3], uint16(len(payload)))
	copy(frame[senderStatusHeaderSize:], payload)
	return writeAll(conn, frame)
}

func readSenderStatus(conn net.Conn) (senderStatus, error) {
	var length [2]byte
	if _, err := io.ReadFull(conn, length[:]); err != nil {
		return senderStatus{}, err
	}
	size := int(binary.BigEndian.Uint16(length[:]))
	if size < senderStatusSize(1) || size > senderStatusPayloadSize {
		return senderStatus{}, errors.New("invalid multipath sender status length")
	}
	payload := make([]byte, size)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return senderStatus{}, err
	}
	return decodeSenderStatus(payload)
}

type peerSenderStatus struct {
	status     senderStatus
	receivedAt time.Time
	// legSentAt is when a report last showed the peer's bytes on a leg
	// advance; a leg idle since then keeps its last, outdated estimates.
	legSentAt [maxLegs]time.Time
}

type legRTTSnapshot struct {
	Latest       time.Duration
	Total        time.Duration
	EWMA         time.Duration
	Minimum      time.Duration
	Maximum      time.Duration
	Jitter       time.Duration
	Samples      uint64
	ProbeSent    uint64
	ProbeTimeout uint64
}

type pendingProbe struct {
	id     uint64
	sentAt time.Time
}

func (c *mpCore) buildSenderStatus(now time.Time) senderStatus {
	memory, idleShare := c.memory.snapshotWithIdleShare(now)
	return c.buildSenderStatusWithMemory(now, memory, idleShare)
}

func (c *mpCore) buildSenderStatusWithMemory(now time.Time, memory memorySnapshot, idleShare int64) senderStatus {
	status := senderStatus{
		LogicalTX:       c.ingressBytes.Load(),
		SendBufferLimit: uint64(c.cfg.SendBufferBytes), ReceiveWindowLimit: uint64(c.cfg.ReceiveWindowBytes),
		SendBufferBytes:     uint64(max(0, c.replayBytesSnapshot())),
		ReplayPeakBytes:     uint64(max(0, c.replayPeak.Load())),
		FallbackBytes:       c.fallbackB.Load(),
		FallbackFrames:      c.fallbackF.Load(),
		FallbackEvents:      c.fallbackE.Load(),
		ReplayTimeouts:      c.replayTO.Load(),
		BackpressureEvents:  c.backpressE.Load(),
		BackpressureNanos:   c.backpressNS.Load(),
		OpportunisticEvents: c.opportunisticE.Load(),
		TailEvents:          c.tailE.Load(),
		TailBytes:           c.tailB.Load(),
		BulkEntries:         c.bulkEntries.Load(),
		BulkExits:           c.bulkExits.Load(),
	}
	if c.active.Load() {
		status.Flags |= senderStatusFlagActive
	}
	c.stateMu.Lock()
	status.DataMode = c.dataModeLocked()
	status.UnsentLimit = c.unsentLimitLocked()
	status.HistoryLimit = c.historyLimitSnapshotLocked(now, idleShare)
	for index := range status.LegTX {
		status.LegTX[index] = c.legCounters[index].txBytes.Load()
		status.LegTXFrames[index] = c.legCounters[index].txFrames.Load()
		status.LegCopyTX[index] = c.legCounters[index].copyBytes.Load()
		status.LegPeakBacklog[index] = uint64(max(0, c.legPeak[index].Load()))
		leg := c.getLeg(uint8(index))
		if leg == nil {
			continue
		}
		if index == 0 {
			status.Flags |= senderStatusFlagLeg0Present
		} else {
			status.Flags |= senderStatusFlagLeg1Present
		}
		status.LegDeliveryRate[index] = uint64(leg.path.Rate)
		status.LegDeliveryRTT[index] = uint64(leg.path.SRTT)
		status.LegMinimumRTT[index] = uint64(leg.path.MinimumRTT)
		status.LegPipeline[index] = leg.path.Pipeline(c.initialPipeline(), uint64(c.cfg.SendBufferBytes))
		status.LegOutstanding[index] = leg.path.Outstanding()
		status.LegBacklog[index] = uint64(max(0, leg.backlogBytes()))
		writing, blocked := leg.writingSnapshot(now)
		status.LegWriting[index] = uint64(max(0, writing))
		status.LegWriteBlockedNanos[index] = uint64(max(0, blocked))
	}
	c.stateMu.Unlock()
	status.MemoryUsed = uint64(max(0, memory.UsedBytes))
	status.MemoryPeakUsed = uint64(max(0, memory.PeakUsedBytes))
	status.MemoryPressureEvents = memory.PressureEvents
	status.MemoryBackpressureEvents = memory.BackpressureEvents
	if memory.Pressure {
		status.Flags |= senderStatusFlagMemoryPressure
	}
	c.legFailureMu.Lock()
	status.LegFailures = c.legFailures
	status.LastFailureLeg = c.lastFailLeg
	status.LastFailureStage = senderStatusStageCode(c.lastFailStage)
	c.legFailureMu.Unlock()
	return status
}

func (c *mpCore) replayBytesSnapshot() int64 {
	return c.replayBytes.Load()
}

// An unchanged sender status is repeated every senderStatusRepeat; the
// peer counts it current for senderStatusFresh.
const (
	senderStatusRepeat = 10 * time.Second
	senderStatusFresh  = senderStatusRepeat + 2*time.Second
)

func (c *mpCore) queueSenderStatus(now time.Time, force bool) bool {
	if !c.cfg.SendStatus {
		return false
	}
	memory, idleShare := c.memory.snapshotWithIdleShare(now)
	return c.queueSenderStatusWithMemory(now, force, memory, idleShare)
}

func (c *mpCore) queueSenderStatusWithMemory(now time.Time, force bool, memory memorySnapshot, idleShare int64) bool {
	if !c.cfg.SendStatus {
		return false
	}
	leg0 := c.pickControlLeg(now)
	if leg0 == nil {
		return false
	}
	status := c.buildSenderStatusWithMemory(now, memory, idleShare)
	c.statusMu.Lock()
	comparable := status
	comparable.Sequence = 0
	previous := c.lastStatus
	previous.Sequence = 0
	if !force && comparable == previous && now.Sub(c.lastStatusAt) < senderStatusRepeat {
		c.statusMu.Unlock()
		return false
	}
	c.statusSeq++
	status.Sequence = c.statusSeq
	c.lastStatus = status
	c.lastStatusAt = now
	c.statusMu.Unlock()
	return leg0.queueLatestTelemetry(wireFrame{typ: frameTypeSenderStatus, status: &status})
}

func (c *mpCore) nextSenderStatus(now time.Time) senderStatus {
	status := c.buildSenderStatus(now)
	c.statusMu.Lock()
	c.statusSeq++
	status.Sequence = c.statusSeq
	c.lastStatus = status
	c.lastStatusAt = now
	c.statusMu.Unlock()
	return status
}

func (c *mpCore) handlePeerSenderStatus(status senderStatus, receivedAt time.Time) {
	c.peerStatusMu.Lock()
	if status.Sequence > c.peerStatus.status.Sequence {
		legSentAt := c.peerStatus.legSentAt
		for index := range legSentAt {
			if status.LegTX[index] > c.peerStatus.status.LegTX[index] {
				legSentAt[index] = receivedAt
			}
		}
		c.peerStatus = peerSenderStatus{status: status, receivedAt: receivedAt, legSentAt: legSentAt}
	}
	c.peerStatusMu.Unlock()
}

func (c *mpCore) peerSenderStatusSnapshot() peerSenderStatus {
	c.peerStatusMu.Lock()
	status := c.peerStatus
	c.peerStatusMu.Unlock()
	return status
}

func (c *mpCore) scheduleProbes(now time.Time) {
	c.probeMu.Lock()
	defer c.probeMu.Unlock()
	interval := 10 * time.Second
	if c.active.Load() {
		interval = 2 * time.Second
	}
	for index := range c.probePending {
		// Backups may be metered: they are probed only while carrying data.
		if c.txMode(uint8(index)) == legModeBackup && c.legCounters[index].txBytes.Load() == 0 {
			continue
		}
		pending := c.probePending[index]
		if pending.id != 0 && !pending.sentAt.IsZero() && now.Sub(pending.sentAt) >= 5*time.Second {
			c.probeRTT[index].ProbeTimeout++
			c.probePending[index] = pendingProbe{}
		}
		if c.probePending[index].id != 0 || now.Sub(c.probeLast[index]) < interval {
			continue
		}
		leg := c.getLeg(uint8(index))
		if leg == nil {
			continue
		}
		c.probeNext++
		if c.probeNext == 0 {
			c.probeNext++
		}
		probeID := c.probeNext
		if leg.tryQueueControl(wireFrame{typ: frameTypePing, seq: probeID}) {
			c.probePending[index] = pendingProbe{id: probeID}
			c.probeLast[index] = now
		}
	}
}

func (c *mpCore) markProbeSent(legID uint8, probeID uint64, sentAt time.Time) {
	if legID >= maxLegs || probeID == 0 { // 0: a liveness ping (retireIfSilent)
		return
	}
	c.probeMu.Lock()
	pending := &c.probePending[legID]
	if pending.id == probeID && pending.sentAt.IsZero() {
		pending.sentAt = sentAt
		c.probeRTT[legID].ProbeSent++
	}
	c.probeMu.Unlock()
}

func (c *mpCore) cancelProbe(legID uint8, probeID uint64) {
	if legID >= maxLegs {
		return
	}
	c.probeMu.Lock()
	if c.probePending[legID].id == probeID {
		c.probePending[legID] = pendingProbe{}
	}
	c.probeMu.Unlock()
}

func (c *mpCore) cancelLegProbe(legID uint8) {
	if legID >= maxLegs {
		return
	}
	c.probeMu.Lock()
	c.probePending[legID] = pendingProbe{}
	c.probeMu.Unlock()
}

func (c *mpCore) handlePong(legID uint8, probeID uint64, receivedAt time.Time) {
	if legID >= maxLegs || probeID == 0 {
		return
	}
	c.probeMu.Lock()
	pending := c.probePending[legID]
	if pending.id != probeID || pending.sentAt.IsZero() {
		c.probeMu.Unlock()
		return
	}
	c.probePending[legID] = pendingProbe{}
	rtt := receivedAt.Sub(pending.sentAt)
	stats := &c.probeRTT[legID]
	if stats.Samples == 0 {
		stats.EWMA = rtt
		stats.Minimum = rtt
		stats.Maximum = rtt
	} else {
		delta := rtt - stats.Latest
		if delta < 0 {
			delta = -delta
		}
		stats.EWMA = (stats.EWMA*7 + rtt) / 8
		stats.Jitter = (stats.Jitter*7 + delta) / 8
		if rtt < stats.Minimum {
			stats.Minimum = rtt
		}
		if rtt > stats.Maximum {
			stats.Maximum = rtt
		}
	}
	stats.Latest = rtt
	stats.Total += rtt
	stats.Samples++
	c.probeMu.Unlock()
	if c.cfg.OnLegRTT != nil {
		c.cfg.OnLegRTT(legID, rtt)
	}
}

func (c *mpCore) rttSnapshot() [maxLegs]legRTTSnapshot {
	c.probeMu.Lock()
	stats := c.probeRTT
	c.probeMu.Unlock()
	return stats
}
