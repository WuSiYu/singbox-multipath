package multipath

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	statusSchemaVersion = 6
	statusTopFlowCount  = 10
)

type coreTrafficCounters struct {
	logicalTX uint64
	logicalRX uint64
	legJoins  [maxLegs]uint64
	legTX     [maxLegs]uint64
	legRX     [maxLegs]uint64
	legTXF    [maxLegs]uint64
	legRXF    [maxLegs]uint64
	legFBTX   [maxLegs]uint64 // WINDOW frames
	legFBRX   [maxLegs]uint64
	legCopyTX [maxLegs]uint64 // redundant copies of small flows
	// small_flow_datagrams: copies sent (all legs), copies received, and
	// received bytes no other copy had delivered yet; also per leg.
	datagramTX, datagramRX, datagramUsed uint64
	legDatagramRX, legDatagramUsed       [maxLegs]uint64
	// Data sent as datagrams only (once, not per leg), pieces resent as
	// datagrams and their bytes, and bytes whose repair took a stream.
	datagramData, datagramRepairs, datagramRepairBytes, datagramStream uint64
	// Parity sent and received, bytes recovered from it; pieces that
	// needed a repair, their total and longest wait from first
	// transmission (ns), and repairs that were not needed.
	datagramParity, datagramParityRX, datagramDecoded      uint64
	datagramAckTX, datagramAckRX                           uint64
	datagramRepaired, datagramRepairWait, datagramSpurious uint64
	datagramRepairMax                                      int64
}

type senderTotals struct {
	logicalTX          uint64
	legTX              [maxLegs]uint64
	legTXF             [maxLegs]uint64
	legCopyTX          [maxLegs]uint64
	fallbackBytes      uint64
	fallbackFrames     uint64
	fallbackEvents     uint64
	replayTimeouts     uint64
	backpressureEvents uint64
	backpressureNanos  uint64
	legFailures        [maxLegs]uint64
	opportunistic      uint64
	tailEvents         uint64
	tailBytes          uint64
	bulkEntries        uint64
	bulkExits          uint64
}

func (t *senderTotals) add(other senderTotals) {
	t.logicalTX += other.logicalTX
	t.fallbackBytes += other.fallbackBytes
	t.fallbackFrames += other.fallbackFrames
	t.fallbackEvents += other.fallbackEvents
	t.replayTimeouts += other.replayTimeouts
	t.backpressureEvents += other.backpressureEvents
	t.backpressureNanos += other.backpressureNanos
	t.opportunistic += other.opportunistic
	t.tailEvents += other.tailEvents
	t.tailBytes += other.tailBytes
	t.bulkEntries += other.bulkEntries
	t.bulkExits += other.bulkExits
	for index := range t.legTX {
		t.legTX[index] += other.legTX[index]
		t.legTXF[index] += other.legTXF[index]
		t.legCopyTX[index] += other.legCopyTX[index]
		t.legFailures[index] += other.legFailures[index]
	}
}

func (s coreStatusSnapshot) localSenderTotals() senderTotals {
	return senderTotals{
		logicalTX:          s.counters.logicalTX,
		legTX:              s.counters.legTX,
		legTXF:             s.counters.legTXF,
		legCopyTX:          s.counters.legCopyTX,
		fallbackBytes:      s.fallbackBytes,
		fallbackFrames:     s.fallbackFrames,
		fallbackEvents:     s.fallbackEvents,
		replayTimeouts:     s.replayTimeouts,
		backpressureEvents: s.backpressureEvents,
		backpressureNanos:  s.backpressureNanos,
		legFailures:        s.legFailures,
		opportunistic:      s.opportunistic,
		tailEvents:         s.tailEvents,
		tailBytes:          s.tailBytes,
		bulkEntries:        s.bulkEntries,
		bulkExits:          s.bulkExits,
	}
}

func senderTotalsFromPeer(status senderStatus) senderTotals {
	return senderTotals{
		logicalTX:          status.LogicalTX,
		legTX:              status.LegTX,
		legTXF:             status.LegTXFrames,
		legCopyTX:          status.LegCopyTX,
		fallbackBytes:      status.FallbackBytes,
		fallbackFrames:     status.FallbackFrames,
		fallbackEvents:     status.FallbackEvents,
		replayTimeouts:     status.ReplayTimeouts,
		backpressureEvents: status.BackpressureEvents,
		backpressureNanos:  status.BackpressureNanos,
		legFailures:        status.LegFailures,
		opportunistic:      status.OpportunisticEvents,
		tailEvents:         status.TailEvents,
		tailBytes:          status.TailBytes,
		bulkEntries:        status.BulkEntries,
		bulkExits:          status.BulkExits,
	}
}

func (c *coreTrafficCounters) add(other coreTrafficCounters) {
	c.logicalTX += other.logicalTX
	c.logicalRX += other.logicalRX
	c.datagramTX += other.datagramTX
	c.datagramRX += other.datagramRX
	c.datagramUsed += other.datagramUsed
	c.datagramData += other.datagramData
	c.datagramRepairs += other.datagramRepairs
	c.datagramRepairBytes += other.datagramRepairBytes
	c.datagramStream += other.datagramStream
	c.datagramParity += other.datagramParity
	c.datagramParityRX += other.datagramParityRX
	c.datagramDecoded += other.datagramDecoded
	c.datagramAckTX += other.datagramAckTX
	c.datagramAckRX += other.datagramAckRX
	c.datagramRepaired += other.datagramRepaired
	c.datagramRepairWait += other.datagramRepairWait
	c.datagramSpurious += other.datagramSpurious
	c.datagramRepairMax = max(c.datagramRepairMax, other.datagramRepairMax)
	for index := range c.legDatagramRX {
		c.legDatagramRX[index] += other.legDatagramRX[index]
		c.legDatagramUsed[index] += other.legDatagramUsed[index]
	}
	for index := range c.legTX {
		c.legJoins[index] += other.legJoins[index]
		c.legTX[index] += other.legTX[index]
		c.legRX[index] += other.legRX[index]
		c.legTXF[index] += other.legTXF[index]
		c.legRXF[index] += other.legRXF[index]
		c.legFBTX[index] += other.legFBTX[index]
		c.legFBRX[index] += other.legFBRX[index]
		c.legCopyTX[index] += other.legCopyTX[index]
	}
}

type coreStatusSnapshot struct {
	dataMode           uint64
	counters           coreTrafficCounters
	active             bool
	activation         activationInfo
	activationAt       time.Time
	bulkEntries        uint64
	bulkExits          uint64
	legPresent         [maxLegs]bool
	legBacklog         [maxLegs]int64
	legWriting         [maxLegs]int64
	legWriteBlock      [maxLegs]time.Duration
	legPeak            [maxLegs]int64
	replayBytes        int64
	replayPeak         int64
	reorderBytes       int64
	reorderFrames      int64
	reorderPeak        int64
	reorderFPeak       int64
	fallbackBytes      uint64
	fallbackFrames     uint64
	fallbackEvents     uint64
	replayTimeouts     uint64
	backpressureEvents uint64
	backpressureNanos  uint64
	legFailures        [maxLegs]uint64
	opportunistic      uint64
	tailEvents         uint64
	tailBytes          uint64
	unsentLimit        uint64
	historyLimit       uint64
	legOutstanding     [maxLegs]uint64
	legPipeline        [maxLegs]uint64
	peerSender         peerSenderStatus
	rtt                [maxLegs]legRTTSnapshot
	failure            string
	failureAt          time.Time
	send               statusFlowSend
	receive            statusFlowReceive
}

func (c *mpCore) statusSnapshot() coreStatusSnapshot {
	return c.statusSnapshotAt(time.Now(), -1, true)
}

func (c *mpCore) statusSnapshotAt(now time.Time, idleShare int64, includePipeline bool) coreStatusSnapshot {
	snapshot := coreStatusSnapshot{
		active:             c.active.Load(),
		bulkEntries:        c.bulkEntries.Load(),
		bulkExits:          c.bulkExits.Load(),
		replayBytes:        c.replayBytes.Load(),
		reorderBytes:       c.reorderBytes.Load(),
		reorderFrames:      c.reorderCount.Load(),
		replayPeak:         c.replayPeak.Load(),
		reorderPeak:        c.reorderPeak.Load(),
		reorderFPeak:       c.reorderFPeak.Load(),
		fallbackBytes:      c.fallbackB.Load(),
		fallbackFrames:     c.fallbackF.Load(),
		fallbackEvents:     c.fallbackE.Load(),
		replayTimeouts:     c.replayTO.Load(),
		backpressureEvents: c.backpressE.Load(),
		backpressureNanos:  c.backpressNS.Load(),
		opportunistic:      c.opportunisticE.Load(),
		tailEvents:         c.tailE.Load(),
		tailBytes:          c.tailB.Load(),
		peerSender:         c.peerSenderStatusSnapshot(),
		rtt:                c.rttSnapshot(),
		counters: coreTrafficCounters{
			logicalTX: c.ingressBytes.Load(),
			logicalRX: c.egressBytes.Load(),
		},
	}
	c.stateMu.Lock()
	snapshot.dataMode = c.dataModeLocked()
	snapshot.unsentLimit = c.unsentLimitLocked()
	snapshot.historyLimit = c.historyLimitSnapshotLocked(now, idleShare)
	if includePipeline {
		snapshot.send, snapshot.receive = c.flowPipelineWithShareLocked(now, idleShare)
	}
	for index := range snapshot.legOutstanding {
		if leg := c.getLeg(uint8(index)); leg != nil {
			snapshot.legOutstanding[index] = leg.path.Outstanding()
			snapshot.legPipeline[index] = leg.path.Pipeline(c.initialPipeline(), uint64(c.cfg.SendBufferBytes))
		}
	}
	c.stateMu.Unlock()
	for index := range snapshot.legPresent {
		snapshot.counters.legJoins[index] = c.legCounters[index].joins.Load()
		leg := c.getLeg(uint8(index))
		snapshot.legPresent[index] = leg != nil
		if leg != nil {
			snapshot.legBacklog[index] = leg.backlogBytes()
			snapshot.legWriting[index], snapshot.legWriteBlock[index] = leg.writingSnapshot(now)
		}
		snapshot.legPeak[index] = c.legPeak[index].Load()
		snapshot.counters.legTX[index] = c.legCounters[index].txBytes.Load()
		snapshot.counters.legRX[index] = c.legCounters[index].rxBytes.Load()
		snapshot.counters.legTXF[index] = c.legCounters[index].txFrames.Load()
		snapshot.counters.legRXF[index] = c.legCounters[index].rxFrames.Load()
		snapshot.counters.legFBTX[index] = c.legCounters[index].feedbackTX.Load()
		snapshot.counters.legFBRX[index] = c.legCounters[index].feedbackRX.Load()
		snapshot.counters.legCopyTX[index] = c.legCounters[index].copyBytes.Load()
		snapshot.counters.legDatagramRX[index] = c.legCounters[index].datagramRX.Load()
		snapshot.counters.legDatagramUsed[index] = c.legCounters[index].datagramUsed.Load()
	}
	snapshot.counters.datagramTX = c.datagramTX.Load()
	snapshot.counters.datagramRX = c.datagramRX.Load()
	snapshot.counters.datagramUsed = c.datagramUsed.Load()
	snapshot.counters.datagramData = c.datagramOnlyB.Load()
	snapshot.counters.datagramRepairs = c.datagramRepairE.Load()
	snapshot.counters.datagramRepairBytes = c.datagramRepairB.Load()
	snapshot.counters.datagramStream = c.datagramStreamB.Load()
	snapshot.counters.datagramParity = c.datagramParityB.Load()
	snapshot.counters.datagramParityRX = c.datagramParityRX.Load()
	snapshot.counters.datagramDecoded = c.datagramDecodedB.Load()
	snapshot.counters.datagramAckTX = c.datagramAckTX.Load()
	snapshot.counters.datagramAckRX = c.datagramAckRX.Load()
	snapshot.counters.datagramRepaired = c.datagramRepaired.Load()
	snapshot.counters.datagramRepairWait = c.datagramRepairWait.Load()
	snapshot.counters.datagramSpurious = c.datagramSpurious.Load()
	snapshot.counters.datagramRepairMax = c.datagramRepairMax.Load()
	c.activationMu.Lock()
	snapshot.activation = c.activation
	snapshot.activationAt = c.activationAt
	c.activationMu.Unlock()
	c.legFailureMu.Lock()
	snapshot.legFailures = c.legFailures
	c.legFailureMu.Unlock()
	c.failureMu.Lock()
	snapshot.failure = c.failure
	snapshot.failureAt = c.failureAt
	c.failureMu.Unlock()
	return snapshot
}

type statusSession struct {
	parent      *outboundStatus
	id          string
	destination string
	startedAt   time.Time
	core        *mpCore
}

// remoteDeliveryActiveWindow is how long after its bytes on a leg last
// advanced a connection's remote estimates still describe that leg. Remote
// reports arrive every second while they change.
const remoteDeliveryActiveWindow = 3 * time.Second

func statusSessionID(id [16]byte) string {
	return hex.EncodeToString(id[:4])
}

func (s *statusSession) recordLegError(legID uint8, stage string, err error) {
	if s == nil || err == nil {
		return
	}
	s.parent.recordLegError(legID, stage, s.destination, s.id[:8], 0, err, time.Now())
}

type outboundStatusConfig struct {
	recovery         *recoveryClient
	tag              string
	aggregation      string
	tcpFastOpen      bool
	handshakeTimeout time.Duration
	legTags          [maxLegs]string
	legTypes         [maxLegs]string
	cfg              coreConfig
	policy           sessionPolicy
	serverProtocol   func() int
	attempts         func(int) uint64
}

type statusErrorEvent struct {
	message     string
	source      string
	category    string
	stage       string
	destination string
	sessionID   string
	attempt     uint64
	count       uint64
	transient   bool
	harmless    bool
	at          time.Time
}

func (e statusErrorEvent) visible() bool {
	return !e.at.IsZero() && !e.harmless &&
		e.source != closeSourceLocalEndpoint.String() && e.source != closeSourceRemoteEndpoint.String()
}

type udpTrafficCounters struct {
	txBytes  atomic.Uint64
	rxBytes  atomic.Uint64
	copyTX   atomic.Uint64 // duplicates of small associations
	rxCopies atomic.Uint64 // datagram fragments received on this leg, copies included
	rxFirst  atomic.Uint64 // of those, fragments that completed their datagram
}

// byteCounters counts the bytes of one leg, per direction.
type byteCounters struct {
	tx, rx atomic.Uint64
}

func (b *byteCounters) load() statusTraffic {
	return statusTraffic{TXBytes: b.tx.Load(), RXBytes: b.rx.Load()}
}

// countedConn counts every byte Multipath writes to and reads from a child
// connection of a leg: hellos, frame headers, control frames, health checks
// and datagrams as well as data. The child's own protocol (encryption,
// headers, retransmissions) lies below it.
type countedConn struct {
	net.Conn
	counter *byteCounters
}

func (c *countedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 {
		c.counter.rx.Add(uint64(n))
	}
	return n, err
}

func (c *countedConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	if n > 0 {
		c.counter.tx.Add(uint64(n))
	}
	return n, err
}

// Upstream and ReaderReplaceable let N.CastReader and common.Cast reach the
// child connection (setLegLowWatermark, early-write detection). Writes stay
// counted here; CloseWrite half-closes the child at session shutdown.
func (c *countedConn) Upstream() any           { return c.Conn }
func (c *countedConn) ReaderReplaceable() bool { return true }
func (c *countedConn) CloseWrite() error       { return closeWrite(c.Conn) }

// countLeg returns conn, a child connection of leg id, counting its bytes
// for the status page.
func (s *outboundStatus) countLeg(id byte, conn net.Conn) net.Conn {
	if s == nil || conn == nil || id >= maxLegs {
		return conn
	}
	return &countedConn{Conn: conn, counter: &s.legWire[id]}
}

// countDatagramData counts the payload of a datagram of TCP session data,
// or of its FEC parity, sent or received on leg id: without loss, parity
// takes the place of the copies the other legs would carry.
func (s *outboundStatus) countDatagramData(id byte, rx bool, bytes int) {
	if s == nil || id >= maxLegs || bytes <= 0 {
		return
	}
	if rx {
		s.legDatagram[id].rx.Add(uint64(bytes))
	} else {
		s.legDatagram[id].tx.Add(uint64(bytes))
	}
}

// countRecoveryCopy counts a relayed UDP fragment arriving on leg; first
// marks the one that completed its datagram, before any other copy.
func (s *outboundStatus) countRecoveryCopy(leg byte, first bool) {
	if s == nil || leg >= maxLegs {
		return
	}
	if first {
		s.udpLegCounters[leg].rxFirst.Add(1)
	} else {
		s.udpLegCounters[leg].rxCopies.Add(1)
	}
}

type outboundStatus struct {
	file      string
	startedAt time.Time
	config    outboundStatusConfig

	access          sync.Mutex
	sessions        map[string]*statusSession
	closed          coreTrafficCounters
	closedSender    senderTotals
	closedRemote    senderTotals
	connectionsMade uint64
	legErrors       [maxLegs]statusErrorEvent
	udpCounters     udpTrafficCounters
	udpLegCounters  [maxLegs]udpTrafficCounters
	previousUDPLegs [maxLegs]statusTraffic
	// legDatagram is the TCP data that went as datagrams on each leg
	// (small_flow_datagrams), FEC parity included, payload only; legWire
	// every byte Multipath wrote to or read from the leg's child
	// connections.
	legDatagram          [maxLegs]byteCounters
	previousDatagramLegs [maxLegs]statusTraffic
	legWire              [maxLegs]byteCounters

	sampleAccess      sync.Mutex
	lastSample        time.Time
	previous          coreTrafficCounters
	previousUDP       statusTraffic
	previousSessions  map[string]coreTrafficCounters
	peakLogical       statusPeakRate
	peakLeg           [maxLegs]statusPeakRate
	peakReplayLocal   int64
	peakReplayRemote  int64
	peakLegBacklog    [maxLegs]int64
	peakRemoteBacklog [maxLegs]int64

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
}

func newOutboundStatus(file string, config outboundStatusConfig) *outboundStatus {
	return &outboundStatus{
		file:             file,
		startedAt:        time.Now(),
		config:           config,
		sessions:         make(map[string]*statusSession),
		previousSessions: make(map[string]coreTrafficCounters),
		stop:             make(chan struct{}),
		done:             make(chan struct{}),
	}
}

func (s *outboundStatus) addSession(id [16]byte, destination string, core *mpCore) *statusSession {
	session := &statusSession{
		parent:      s,
		id:          hex.EncodeToString(id[:]),
		destination: destination,
		startedAt:   time.Now(),
		core:        core,
	}
	s.access.Lock()
	s.sessions[session.id] = session
	s.connectionsMade++
	s.access.Unlock()
	go func() {
		<-core.released
		s.removeSession(session)
	}()
	return session
}

func (s *outboundStatus) removeSession(session *statusSession) {
	finalSnapshot := session.core.statusSnapshotAt(time.Now(), 0, false)
	s.access.Lock()
	if current := s.sessions[session.id]; current == session {
		delete(s.sessions, session.id)
		s.closed.add(finalSnapshot.counters)
		s.closedSender.add(finalSnapshot.localSenderTotals())
		if finalSnapshot.peerSender.status.Sequence > 0 {
			s.closedRemote.add(senderTotalsFromPeer(finalSnapshot.peerSender.status))
		}
	}
	s.access.Unlock()
}

func classifyStatusError(err error) (category string, transient bool, harmless bool) {
	if err == nil {
		return "unknown", false, false
	}
	message := strings.ToLower(err.Error())
	if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
		return "peer_closed", true, true
	}
	if errors.Is(err, io.ErrUnexpectedEOF) {
		return "peer_closed", true, false
	}
	if reason, rejected := helloRejectReasonFromError(err); rejected {
		harmless = reason == helloRejectSessionUnavailable || reason == helloRejectLegUnavailable
		return "hello_rejected", harmless, harmless
	}
	if errors.Is(err, errLegStalled) {
		return "replay_timeout", true, false
	}
	if errors.Is(err, context.DeadlineExceeded) || strings.Contains(message, "timeout") {
		return "timeout", true, false
	}
	return "transport_error", false, false
}

func (s *outboundStatus) recordLegError(legID uint8, stage string, destination string, sessionID string, attempt uint64, err error, at time.Time) {
	if s == nil || err == nil || legID >= maxLegs {
		return
	}
	category, transient, harmless := classifyStatusError(err)
	source := closeSourceUnknown
	var sourced *sourcedLegError
	if errors.As(err, &sourced) {
		source = sourced.source
	}
	s.access.Lock()
	count := s.legErrors[legID].count
	if !isEndpointLegError(err) {
		count++
	}
	// Each leg shows its latest event worth showing. A harmless event, or
	// one an endpoint caused, is still counted but never replaces a visible
	// event: short connections end all the time, and their events would
	// otherwise clear a real failure within seconds.
	if (harmless || isEndpointLegError(err)) && s.legErrors[legID].visible() {
		s.legErrors[legID].count = count
		s.access.Unlock()
		return
	}
	s.legErrors[legID] = statusErrorEvent{
		message:     err.Error(),
		source:      source.String(),
		category:    category,
		stage:       stage,
		destination: destination,
		sessionID:   sessionID,
		attempt:     attempt,
		count:       count,
		transient:   transient,
		harmless:    harmless,
		at:          at,
	}
	s.access.Unlock()
}

func (s *outboundStatus) countUDPTX(bytes int64) {
	if s != nil && bytes > 0 {
		s.udpCounters.txBytes.Add(uint64(bytes))
	}
}

// countRecoveryUDP counts a relayed datagram on a leg. A sent duplicate of
// a small association counts on its leg, as a copy, but not as UDP traffic
// of the node.
func (s *outboundStatus) countRecoveryUDP(id byte, rx bool, bytes int64, duplicate bool) {
	if s == nil || id >= maxLegs || bytes <= 0 {
		return
	}
	switch {
	case rx:
		s.countUDPRX(bytes)
		s.udpLegCounters[id].rxBytes.Add(uint64(bytes))
	case duplicate:
		s.udpLegCounters[id].txBytes.Add(uint64(bytes))
		s.udpLegCounters[id].copyTX.Add(uint64(bytes))
	default:
		s.countUDPTX(bytes)
		s.udpLegCounters[id].txBytes.Add(uint64(bytes))
	}
}

func (s *outboundStatus) countUDPRX(bytes int64) {
	if s != nil && bytes > 0 {
		s.udpCounters.rxBytes.Add(uint64(bytes))
	}
}

func (s *outboundStatus) udpSnapshot() statusTraffic {
	return statusTraffic{
		TXBytes: s.udpCounters.txBytes.Load(),
		RXBytes: s.udpCounters.rxBytes.Load(),
	}
}

type statusTraffic struct {
	TXBytes uint64 `json:"tx_bytes"`
	RXBytes uint64 `json:"rx_bytes"`
}

type statusRate struct {
	TXBytesPS uint64 `json:"tx_bytes_per_second"`
	RXBytesPS uint64 `json:"rx_bytes_per_second"`
}

type statusPeakRate struct {
	TXBytesPS uint64 `json:"tx_bytes_per_second"`
	RXBytesPS uint64 `json:"rx_bytes_per_second"`
	TXAt      string `json:"tx_at,omitempty"`
	RXAt      string `json:"rx_at,omitempty"`
}

type statusFrames struct {
	TX uint64 `json:"tx"`
	RX uint64 `json:"rx"`
}

// statusActivation is the latest time a flow became bulk.
type statusActivation struct {
	Reason             string `json:"reason"`
	At                 string `json:"at"`
	ThresholdBytesPS   uint64 `json:"threshold_bytes_per_second,omitempty"`
	ElapsedMS          int64  `json:"elapsed_ms,omitempty"`
	BacklogBytes       int64  `json:"backlog_bytes,omitempty"`
	QueueBytes         int64  `json:"queue_bytes,omitempty"`
	RequiredDurationMS int64  `json:"required_duration_ms,omitempty"`
}

type statusParameters struct {
	FrameSize             int    `json:"frame_size"`
	MemoryLimitBytes      int64  `json:"memory_limit_bytes"`
	HandshakeTimeoutMS    int64  `json:"handshake_timeout_ms"`
	SmallFlowMbps         uint64 `json:"small_flow_mbps"`
	BulkFallback          bool   `json:"bulk_fallback"`
	QueueFrames           uint32 `json:"queue_frames"`
	QueueBytes            uint64 `json:"queue_bytes"`
	SendBufferBytes       uint64 `json:"send_buffer_bytes"`
	ReceiveWindowBytes    uint64 `json:"receive_window_bytes"`
	PathStallTimeoutMinMS int64  `json:"path_stall_timeout_min_ms"`
	// Effective limits: local ones, and the server's from its latest report.
	UploadSendBufferBytes      uint64  `json:"upload_send_buffer_bytes"`
	DownloadReceiveWindowBytes uint64  `json:"download_receive_window_bytes"`
	DownloadSendBufferBytes    *uint64 `json:"download_send_buffer_bytes,omitempty"`
	UploadReceiveWindowBytes   *uint64 `json:"upload_receive_window_bytes,omitempty"`
}

type statusMemory struct {
	LimitBytes             int64  `json:"limit_bytes"`
	UsedBytes              int64  `json:"used_bytes"`
	CachedBytes            int64  `json:"cached_bytes"`
	TXBytes                int64  `json:"tx_bytes"`
	RXBytes                int64  `json:"rx_bytes"`
	ReservedBytes          int64  `json:"reserved_bytes"`
	PressureThresholdBytes int64  `json:"pressure_threshold_bytes"`
	ActiveSenders          int    `json:"active_senders"`
	ActiveReceivers        int    `json:"active_receivers"`
	ReceiveShareBytes      int64  `json:"receive_share_bytes"`
	PeakTXBytes            int64  `json:"peak_tx_bytes"`
	PeakRXBytes            int64  `json:"peak_rx_bytes"`
	Automatic              bool   `json:"automatic"`
	Pressure               bool   `json:"pressure"`
	PressureSince          string `json:"pressure_since,omitempty"`
	PressureEvents         uint64 `json:"pressure_events"`
	BackpressureEvents     uint64 `json:"backpressure_events"`
	PeakUsedBytes          int64  `json:"peak_used_bytes"`
	PeakCachedBytes        int64  `json:"peak_cached_bytes"`
}

type statusSenderDiagnostics struct {
	Available                bool   `json:"available"`
	Stale                    bool   `json:"stale"`
	UpdatedAt                string `json:"updated_at,omitempty"`
	StaleConnections         int    `json:"stale_connections"`
	SendBufferBytes          int64  `json:"replay_bytes"`
	ReplayPeakBytes          int64  `json:"replay_peak_bytes"`
	FallbackBytes            uint64 `json:"fallback_bytes"`
	FallbackFrames           uint64 `json:"fallback_frames"`
	FallbackEvents           uint64 `json:"fallback_events"`
	CopyBytes                uint64 `json:"copy_bytes"`
	BulkEntries              uint64 `json:"bulk_entries"`
	BulkExits                uint64 `json:"bulk_exits"`
	ReplayTimeouts           uint64 `json:"replay_timeouts"`
	BackpressureEvents       uint64 `json:"backpressure_events"`
	BackpressureDurationMS   uint64 `json:"backpressure_duration_ms"`
	MemoryPressure           bool   `json:"memory_pressure"`
	MemoryUsedBytes          uint64 `json:"memory_used_bytes"`
	MemoryPeakUsedBytes      uint64 `json:"memory_peak_used_bytes"`
	MemoryPressureEvents     uint64 `json:"memory_pressure_events"`
	MemoryBackpressureEvents uint64 `json:"memory_backpressure_events"`
	// Largest current effective limits among open sessions.
	UnsentLimitBytes          uint64 `json:"unsent_limit_bytes"`
	HistoryLimitBytes         uint64 `json:"history_limit_bytes"`
	OpportunisticReinjections uint64 `json:"opportunistic_reinjections"`
	TailReinjections          uint64 `json:"tail_reinjections"`
	TailReinjectionBytes      uint64 `json:"tail_reinjection_bytes"`
}

// statusDatagrams describes the TCP data sent as datagrams
// (small_flow_datagrams). TXBytes counts every leg's data datagrams,
// repairs included; DataBytes the data sent this way, once. RepairBytes
// were resent as datagrams (Repairs pieces), StreamBytes resent on a stream
// after the datagrams failed. UsedBytes are received bytes no other copy
// had delivered yet.
type statusDatagrams struct {
	TXBytes     uint64 `json:"tx_bytes"`
	RXBytes     uint64 `json:"rx_bytes"`
	UsedBytes   uint64 `json:"used_bytes"`
	DataBytes   uint64 `json:"data_bytes"`
	Repairs     uint64 `json:"repairs"`
	RepairBytes uint64 `json:"repair_bytes"`
	StreamBytes uint64 `json:"stream_bytes"`
	// ParityBytes were sent (small_flow_fec, every leg), ParityRXBytes
	// received, DecodedBytes recovered from parity. Repaired pieces were acknowledged after a repair,
	// RepairWaitMS on average and RepairWaitMaxMS at most after their
	// first transmission; Spurious of them were acknowledged too soon for
	// the repair to have arrived.
	ParityBytes     uint64  `json:"parity_bytes"`
	ParityRXBytes   uint64  `json:"parity_rx_bytes"`
	DecodedBytes    uint64  `json:"decoded_bytes"`
	AckTXBytes      uint64  `json:"ack_tx_bytes,omitempty"`
	AckRXBytes      uint64  `json:"ack_rx_bytes,omitempty"`
	Repaired        uint64  `json:"repaired"`
	RepairWaitMS    float64 `json:"repair_wait_ms"`
	RepairWaitMaxMS float64 `json:"repair_wait_max_ms"`
	Spurious        uint64  `json:"spurious"`
}

// statusUDP describes the relayed UDP associations: small ones are
// duplicated on every leg carrying small flows, bulk ones use one leg.
type statusUDP struct {
	Associations int  `json:"associations"`
	SmallUp      int  `json:"small_up"`
	BulkUp       int  `json:"bulk_up"`
	Direct       bool `json:"direct"`
}

type statusLogical struct {
	UploadStates     map[string]int `json:"upload_states"`
	DownloadStates   map[string]int `json:"download_states"`
	State            string         `json:"state"`
	Connections      int            `json:"connections"`
	ConnectionsTotal uint64         `json:"connections_total"`
	Current          statusRate     `json:"current"`
	Peak             statusPeakRate `json:"peak"`
	Cumulative       statusTraffic  `json:"cumulative"`
	CopyCumulative   statusTraffic  `json:"copy_cumulative"`
	// Datagrams counts this node's datagram copies of TCP data
	// (small_flow_datagrams); absent while none were sent or received.
	Datagrams        *statusDatagrams        `json:"datagrams,omitempty"`
	UDP              statusUDP               `json:"udp"`
	SendBufferBytes  int64                   `json:"replay_bytes"`
	ReorderBytes     int64                   `json:"reorder_bytes"`
	ReorderFrames    int64                   `json:"reorder_pages"`
	ReorderPeakBytes int64                   `json:"reorder_peak_bytes"`
	ReorderPeakPages int64                   `json:"reorder_peak_pages"`
	LocalSender      statusSenderDiagnostics `json:"local_sender"`
	RemoteSender     statusSenderDiagnostics `json:"remote_sender"`
	LastBulk         *statusActivation       `json:"last_bulk,omitempty"`
	TopFlows         []statusFlow            `json:"top_flows"`
}

// statusFlow is one TCP connection: its state in each direction (small,
// bulk, failover, unknown) and its traffic on each leg.
type statusFlow struct {
	SessionID     string              `json:"session_id"`
	Destination   string              `json:"destination"`
	StartedAt     string              `json:"started_at"`
	AgeSeconds    int64               `json:"age_seconds"`
	UploadState   string              `json:"upload_state"`
	DownloadState string              `json:"download_state"`
	BulkExits     uint64              `json:"bulk_exits"`
	Current       statusRate          `json:"current"`
	Cumulative    statusTraffic       `json:"cumulative"`
	Legs          [maxLegs]statusRate `json:"legs"`
	LegsPresent   [maxLegs]bool       `json:"legs_present"`
	BacklogBytes  int64               `json:"backlog_bytes"`
	// Send and Receive are this end's buffers of the connection and its
	// legs' send pointers and lags (see status_flow.go).
	Send    statusFlowSend    `json:"send"`
	Receive statusFlowReceive `json:"receive"`
}

type statusLeg struct {
	RemoteDeliveryRate     uint64         `json:"remote_delivery_bytes_per_second"`
	RemoteDeliveryRTT      uint64         `json:"remote_delivery_rtt_max_ms"`
	RemoteMinimumRTT       uint64         `json:"remote_delivery_rtt_min_ms"`
	RemotePipelineLimit    uint64         `json:"remote_pipeline_limit_bytes"`
	RemoteOutstanding      uint64         `json:"remote_outstanding_bytes"`
	PipelineLimit          uint64         `json:"pipeline_limit_bytes"`
	Outstanding            uint64         `json:"outstanding_bytes"`
	FeedbackFramesSent     uint64         `json:"feedback_frames_sent"`
	FeedbackFramesReceived uint64         `json:"feedback_frames_received"`
	ID                     int            `json:"id"`
	Tag                    string         `json:"tag"`
	Type                   string         `json:"type"`
	UploadMode             string         `json:"upload_mode"`
	DownloadMode           string         `json:"download_mode"`
	OnDemand               bool           `json:"on_demand"` // a backup in both directions: attaches when needed
	State                  string         `json:"state"`
	Connections            int            `json:"connections"`
	CarryingConnections    int            `json:"carrying_connections"`
	Current                statusRate     `json:"current"`
	Peak                   statusPeakRate `json:"peak"`
	// Cumulative is the application data on this leg: TCP data on its
	// streams and as datagrams, and relayed UDP, copies and FEC parity
	// included.
	// WireCumulative is every byte Multipath sent and received on it: also
	// hellos, frame headers, control frames, feedback, health checks and
	// datagram headers.
	Cumulative     statusTraffic `json:"cumulative"`
	WireCumulative statusTraffic `json:"wire_cumulative"`
	// Copies of small flows within Cumulative: sent by this side (TX) and
	// by the server (RX, from its reports).
	CopyCumulative         statusTraffic `json:"copy_cumulative"`
	Frames                 statusFrames  `json:"frames"`
	BacklogBytes           int64         `json:"backlog_bytes"`
	WritingBytes           int64         `json:"writing_bytes"`
	WriteBlockedMS         int64         `json:"write_blocked_ms"`
	PeakBacklogBytes       int64         `json:"peak_backlog_bytes"`
	RemoteBacklogBytes     int64         `json:"remote_backlog_bytes"`
	RemoteWritingBytes     int64         `json:"remote_writing_bytes"`
	RemoteWriteBlockedMS   int64         `json:"remote_write_blocked_ms"`
	RemotePeakBacklogBytes int64         `json:"remote_peak_backlog_bytes"`
	JoinCount              uint64        `json:"join_count"`
	AttemptCount           uint64        `json:"attempt_count"`
	UDPUp                  bool          `json:"udp_up"`   // bulk UDP of the client goes here
	UDPDown                bool          `json:"udp_down"` // bulk UDP of the server goes here
	UDPCurrent             statusRate    `json:"udp_current"`
	UDPCumulative          statusTraffic `json:"udp_cumulative"`
	UDPCopyTX              uint64        `json:"udp_copy_tx_bytes"`
	// UDPQueueDrops counts datagrams (small associations' copies, datagram
	// copies of TCP sessions) dropped because this leg's send queue was full.
	UDPQueueDrops uint64 `json:"udp_queue_drops"`
	// UDPReadDrops counts datagrams received on this leg and dropped because
	// the queue between its reader and their handling was full.
	UDPReadDrops uint64 `json:"udp_read_drops,omitempty"`
	// UDPRXCopies counts relayed UDP fragments received on this leg, copies
	// included; UDPRXFirst those that arrived before any other copy. For
	// small associations, copies over the node's total first arrivals is
	// the share this leg delivered, and its first share is how often it won.
	UDPRXCopies uint64 `json:"udp_rx_copies"`
	UDPRXFirst  uint64 `json:"udp_rx_first"`
	// DatagramRX and DatagramUsed: payload bytes of datagram copies of TCP
	// data received on this leg (small_flow_datagrams), and of those, bytes
	// no other copy had delivered yet.
	DatagramRX             uint64  `json:"datagram_rx_bytes,omitempty"`
	DatagramUsed           uint64  `json:"datagram_used_bytes,omitempty"`
	LastError              string  `json:"last_error,omitempty"`
	LastErrorSource        string  `json:"last_error_source,omitempty"`
	LastErrorAt            string  `json:"last_error_at,omitempty"`
	LastErrorCategory      string  `json:"last_error_category,omitempty"`
	LastErrorStage         string  `json:"last_error_stage,omitempty"`
	LastErrorDestination   string  `json:"last_error_destination,omitempty"`
	LastErrorSessionID     string  `json:"last_error_session_id,omitempty"`
	LastErrorAttempt       uint64  `json:"last_error_attempt,omitempty"`
	ErrorCount             uint64  `json:"error_count"`
	RemoteFailureCount     uint64  `json:"remote_failure_count"`
	RemoteLastFailureStage string  `json:"remote_last_failure_stage,omitempty"`
	RTTLatestMS            float64 `json:"rtt_latest_ms"`
	RTTAverageMS           float64 `json:"rtt_average_ms"`
	RTTEWMAMS              float64 `json:"rtt_ewma_ms"`
	RTTMinMS               float64 `json:"rtt_min_ms"`
	RTTMaxMS               float64 `json:"rtt_max_ms"`
	RTTJitterMS            float64 `json:"rtt_jitter_ms"`
	RTTSamples             uint64  `json:"rtt_samples"`
	ProbeSent              uint64  `json:"probe_sent"`
	ProbeTimeout           uint64  `json:"probe_timeout"`
	LastErrorTransient     bool    `json:"last_error_transient"`
	LastErrorHarmless      bool    `json:"last_error_harmless"`
}

type statusNode struct {
	Recovery    *recoveryStatus `json:"recovery,omitempty"`
	Tag         string          `json:"tag"`
	Type        string          `json:"type"`
	Aggregation string          `json:"aggregation_server"`
	TCPFastOpen bool            `json:"tcp_fast_open"`
	// ServerProtocol is the server's protocol version once a hello was
	// accepted, -1 after it refused ours, absent before any handshake.
	ServerProtocol int              `json:"server_protocol,omitempty"`
	Parameters     statusParameters `json:"parameters"`
	Memory         statusMemory     `json:"memory"`
	Logical        statusLogical    `json:"logical"`
	Legs           []statusLeg      `json:"legs"`
}

type statusDocument struct {
	SchemaVersion    int        `json:"schema_version"`
	GeneratedAt      string     `json:"generated_at"`
	ProcessStartedAt string     `json:"process_started_at"`
	Node             statusNode `json:"node"`
}

type sampledSession struct {
	session  *statusSession
	snapshot coreStatusSnapshot
	rates    [maxLegs]statusRate
	logical  statusRate
}

func counterRate(current, previous uint64, elapsed time.Duration) uint64 {
	if current < previous || elapsed <= 0 {
		return 0
	}
	return uint64(float64(current-previous) / elapsed.Seconds())
}

func trafficRate(current, previous coreTrafficCounters, elapsed time.Duration) (statusRate, [maxLegs]statusRate) {
	logical := statusRate{
		TXBytesPS: counterRate(current.logicalTX, previous.logicalTX, elapsed),
		RXBytesPS: counterRate(current.logicalRX, previous.logicalRX, elapsed),
	}
	var legs [maxLegs]statusRate
	for index := range legs {
		legs[index] = statusRate{
			TXBytesPS: counterRate(current.legTX[index], previous.legTX[index], elapsed),
			RXBytesPS: counterRate(current.legRX[index], previous.legRX[index], elapsed),
		}
	}
	return logical, legs
}

func updatePeakRate(peak *statusPeakRate, current statusRate, now time.Time) {
	if current.TXBytesPS > peak.TXBytesPS {
		peak.TXBytesPS = current.TXBytesPS
		peak.TXAt = now.Format(time.RFC3339Nano)
	}
	if current.RXBytesPS > peak.RXBytesPS {
		peak.RXBytesPS = current.RXBytesPS
		peak.RXAt = now.Format(time.RFC3339Nano)
	}
}

func durationMilliseconds(value time.Duration) float64 {
	return float64(value) / float64(time.Millisecond)
}

// flowLegRate is what a flow moves on all legs, copies included.
func flowLegRate(flow statusFlow) (rate uint64) {
	for _, leg := range flow.Legs {
		rate += leg.TXBytesPS + leg.RXBytesPS
	}
	return rate
}

func activationStatus(info activationInfo, at time.Time) *statusActivation {
	if at.IsZero() || info.Reason == activationReasonAlways {
		return nil
	}
	return &statusActivation{
		Reason:             string(info.Reason),
		At:                 at.Format(time.RFC3339Nano),
		ThresholdBytesPS:   info.ThresholdBytesPS,
		ElapsedMS:          info.Elapsed.Milliseconds(),
		BacklogBytes:       info.BacklogBytes,
		QueueBytes:         info.QueueBytes,
		RequiredDurationMS: info.RequiredDuration.Milliseconds(),
	}
}

func (s *outboundStatus) buildDocument(now time.Time) statusDocument {
	s.sampleAccess.Lock()
	defer s.sampleAccess.Unlock()

	s.access.Lock()
	sessions := make([]*statusSession, 0, len(s.sessions))
	for _, session := range s.sessions {
		sessions = append(sessions, session)
	}
	totals := s.closed
	localSenderTotals := s.closedSender
	remoteSenderTotals := s.closedRemote
	connectionsMade := s.connectionsMade
	legErrors := s.legErrors
	s.access.Unlock()

	memorySnapshot, idleShare := s.config.cfg.Memory.snapshotWithIdleShare(now)
	snapshots := make([]sampledSession, 0, len(sessions))
	for _, session := range sessions {
		snapshot := session.core.statusSnapshotAt(now, idleShare, false)
		totals.add(snapshot.counters)
		localSenderTotals.add(snapshot.localSenderTotals())
		if snapshot.peerSender.status.Sequence > 0 {
			remoteSenderTotals.add(senderTotalsFromPeer(snapshot.peerSender.status))
		}
		snapshots = append(snapshots, sampledSession{session: session, snapshot: snapshot})
	}

	elapsed := now.Sub(s.lastSample)
	firstSample := s.lastSample.IsZero()
	logicalRate, legRates := trafficRate(totals, s.previous, elapsed)
	udpTotals := s.udpSnapshot()
	udpRate := statusRate{
		TXBytesPS: counterRate(udpTotals.TXBytes, s.previousUDP.TXBytes, elapsed),
		RXBytesPS: counterRate(udpTotals.RXBytes, s.previousUDP.RXBytes, elapsed),
	}
	if firstSample {
		logicalRate = statusRate{}
		legRates = [maxLegs]statusRate{}
		udpRate = statusRate{}
	}
	logicalRate.TXBytesPS += udpRate.TXBytesPS
	logicalRate.RXBytesPS += udpRate.RXBytesPS

	nextPreviousSessions := make(map[string]coreTrafficCounters, len(snapshots))
	for index := range snapshots {
		item := &snapshots[index]
		previous, loaded := s.previousSessions[item.session.id]
		item.logical, item.rates = trafficRate(item.snapshot.counters, previous, elapsed)
		if !loaded || firstSample {
			item.logical, item.rates = statusRate{}, [maxLegs]statusRate{}
		}
		nextPreviousSessions[item.session.id] = item.snapshot.counters
	}
	s.lastSample = now
	s.previous = totals
	s.previousUDP = udpTotals
	s.previousSessions = nextPreviousSessions

	policy := s.config.policy.Upload.normalized(s.config.cfg.FrameSize)
	parameters := statusParameters{
		FrameSize: s.config.cfg.FrameSize, MemoryLimitBytes: memorySnapshot.LimitBytes, HandshakeTimeoutMS: s.config.handshakeTimeout.Milliseconds(),
		SmallFlowMbps: policy.SmallBytesPS * 8 / 1_000_000, BulkFallback: policy.BulkFallback,
		QueueFrames: policy.QueueFrames, QueueBytes: uint64(policy.QueueFrames) * uint64(s.config.cfg.FrameSize),
		SendBufferBytes: policy.SendBufferBytes, ReceiveWindowBytes: policy.ReceiveWindowBytes, PathStallTimeoutMinMS: policy.PathStallTimeoutMin.Milliseconds(),
		UploadSendBufferBytes: uint64(s.config.cfg.SendBufferBytes), DownloadReceiveWindowBytes: uint64(s.config.cfg.ReceiveWindowBytes),
	}

	memory := statusMemory{
		LimitBytes:             memorySnapshot.LimitBytes,
		UsedBytes:              memorySnapshot.UsedBytes,
		CachedBytes:            memorySnapshot.CachedBytes,
		TXBytes:                memorySnapshot.TXBytes,
		RXBytes:                memorySnapshot.RXBytes,
		ReservedBytes:          memorySnapshot.ReservedBytes,
		PressureThresholdBytes: memorySnapshot.PressureThreshold,
		ActiveSenders:          memorySnapshot.ActiveSenders,
		ActiveReceivers:        memorySnapshot.ActiveReceivers,
		ReceiveShareBytes:      memorySnapshot.ReceiveShareBytes,
		PeakTXBytes:            memorySnapshot.PeakTXBytes,
		PeakRXBytes:            memorySnapshot.PeakRXBytes,
		Automatic:              memorySnapshot.Automatic,
		Pressure:               memorySnapshot.Pressure,
		PressureEvents:         memorySnapshot.PressureEvents,
		BackpressureEvents:     memorySnapshot.BackpressureEvents,
		PeakUsedBytes:          memorySnapshot.PeakUsedBytes,
		PeakCachedBytes:        memorySnapshot.PeakCachedBytes,
	}
	if !memorySnapshot.PressureSince.IsZero() {
		memory.PressureSince = memorySnapshot.PressureSince.Format(time.RFC3339Nano)
	}
	sum := func(values [maxLegs]uint64) (total uint64) {
		for _, value := range values {
			total += value
		}
		return
	}
	logical := statusLogical{
		UploadStates: make(map[string]int), DownloadStates: make(map[string]int),
		Connections:      len(snapshots),
		ConnectionsTotal: connectionsMade,
		Current:          logicalRate,
		Cumulative: statusTraffic{
			TXBytes: totals.logicalTX + udpTotals.TXBytes,
			RXBytes: totals.logicalRX + udpTotals.RXBytes,
		},
		CopyCumulative: statusTraffic{TXBytes: sum(localSenderTotals.legCopyTX), RXBytes: sum(remoteSenderTotals.legCopyTX)},
		Datagrams:      datagramStatus(totals),
		TopFlows:       []statusFlow{},
		LocalSender: statusSenderDiagnostics{
			Available:                 true,
			FallbackBytes:             localSenderTotals.fallbackBytes,
			FallbackFrames:            localSenderTotals.fallbackFrames,
			FallbackEvents:            localSenderTotals.fallbackEvents,
			CopyBytes:                 sum(localSenderTotals.legCopyTX),
			BulkEntries:               localSenderTotals.bulkEntries,
			BulkExits:                 localSenderTotals.bulkExits,
			ReplayTimeouts:            localSenderTotals.replayTimeouts,
			BackpressureEvents:        localSenderTotals.backpressureEvents,
			BackpressureDurationMS:    localSenderTotals.backpressureNanos / uint64(time.Millisecond),
			OpportunisticReinjections: localSenderTotals.opportunistic,
			TailReinjections:          localSenderTotals.tailEvents,
			TailReinjectionBytes:      localSenderTotals.tailBytes,
			MemoryPressure:            memorySnapshot.Pressure,
			MemoryUsedBytes:           uint64(max(0, memorySnapshot.UsedBytes)),
			MemoryPeakUsedBytes:       uint64(max(0, memorySnapshot.PeakUsedBytes)),
			MemoryPressureEvents:      memorySnapshot.PressureEvents,
			MemoryBackpressureEvents:  memorySnapshot.BackpressureEvents,
		},
		RemoteSender: statusSenderDiagnostics{
			Available:                 remoteSenderTotals.logicalTX > 0 || sum(remoteSenderTotals.legFailures) > 0,
			FallbackBytes:             remoteSenderTotals.fallbackBytes,
			FallbackFrames:            remoteSenderTotals.fallbackFrames,
			FallbackEvents:            remoteSenderTotals.fallbackEvents,
			CopyBytes:                 sum(remoteSenderTotals.legCopyTX),
			BulkEntries:               remoteSenderTotals.bulkEntries,
			BulkExits:                 remoteSenderTotals.bulkExits,
			ReplayTimeouts:            remoteSenderTotals.replayTimeouts,
			BackpressureEvents:        remoteSenderTotals.backpressureEvents,
			BackpressureDurationMS:    remoteSenderTotals.backpressureNanos / uint64(time.Millisecond),
			OpportunisticReinjections: remoteSenderTotals.opportunistic,
			TailReinjections:          remoteSenderTotals.tailEvents,
			TailReinjectionBytes:      remoteSenderTotals.tailBytes,
		},
	}
	var legs []statusLeg
	for index := 0; index < maxLegs && (index < 2 || s.config.legTags[index] != ""); index++ {
		id := uint8(index)
		up, down := s.config.policy.Upload.mode(id), s.config.policy.Download.mode(id)
		leg := statusLeg{
			ID: index, Tag: s.config.legTags[index], Type: s.config.legTypes[index],
			UploadMode: up.String(), DownloadMode: down.String(), OnDemand: up == legModeBackup && down == legModeBackup,
			Current:                legRates[index],
			Cumulative:             statusTraffic{TXBytes: totals.legTX[index], RXBytes: totals.legRX[index]},
			CopyCumulative:         statusTraffic{TXBytes: localSenderTotals.legCopyTX[index], RXBytes: remoteSenderTotals.legCopyTX[index]},
			Frames:                 statusFrames{TX: totals.legTXF[index], RX: totals.legRXF[index]},
			JoinCount:              totals.legJoins[index],
			FeedbackFramesSent:     totals.legFBTX[index],
			FeedbackFramesReceived: totals.legFBRX[index],
			DatagramRX:             totals.legDatagramRX[index],
			DatagramUsed:           totals.legDatagramUsed[index],
			RemoteFailureCount:     remoteSenderTotals.legFailures[index],
		}
		if s.config.attempts != nil {
			leg.AttemptCount = s.config.attempts(index)
		}
		if r := s.config.recovery; r != nil {
			total := statusTraffic{TXBytes: s.udpLegCounters[index].txBytes.Load(), RXBytes: s.udpLegCounters[index].rxBytes.Load()}
			current := statusRate{TXBytesPS: counterRate(total.TXBytes, s.previousUDPLegs[index].TXBytes, elapsed), RXBytesPS: counterRate(total.RXBytes, s.previousUDPLegs[index].RXBytes, elapsed)}
			if firstSample {
				current = statusRate{}
			}
			s.previousUDPLegs[index] = total
			state := r.policy.snapshot()
			leg.UDPUp, leg.UDPDown = state.udpMask&(1<<index) != 0 && int(state.udp) == index, state.udpMask&(1<<index) != 0 && int(state.udpDown) == index
			leg.UDPCurrent, leg.UDPCumulative = current, total
			leg.UDPCopyTX = s.udpLegCounters[index].copyTX.Load()
			leg.UDPQueueDrops = r.outDrops[index].Load()
			leg.UDPReadDrops = r.readDrops[index].Load()
			leg.UDPRXCopies = s.udpLegCounters[index].rxCopies.Load()
			leg.UDPRXFirst = s.udpLegCounters[index].rxFirst.Load()
			leg.Current.TXBytesPS += current.TXBytesPS
			leg.Current.RXBytesPS += current.RXBytesPS
			leg.Cumulative.TXBytes += total.TXBytes
			leg.Cumulative.RXBytes += total.RXBytes
			leg.CopyCumulative.TXBytes += leg.UDPCopyTX
			leg.AttemptCount += r.attempts[index].Load()
		}
		datagrams := s.legDatagram[index].load()
		if !firstSample {
			leg.Current.TXBytesPS += counterRate(datagrams.TXBytes, s.previousDatagramLegs[index].TXBytes, elapsed)
			leg.Current.RXBytesPS += counterRate(datagrams.RXBytes, s.previousDatagramLegs[index].RXBytes, elapsed)
		}
		s.previousDatagramLegs[index] = datagrams
		leg.Cumulative.TXBytes += datagrams.TXBytes
		leg.Cumulative.RXBytes += datagrams.RXBytes
		leg.WireCumulative = s.legWire[index].load()
		if event := legErrors[index]; !event.at.IsZero() {
			leg.LastError = event.message
			leg.LastErrorSource = event.source
			leg.LastErrorAt = event.at.Format(time.RFC3339Nano)
			leg.LastErrorCategory = event.category
			leg.LastErrorStage = event.stage
			leg.LastErrorDestination = event.destination
			leg.LastErrorSessionID = event.sessionID
			leg.LastErrorAttempt = event.attempt
			leg.ErrorCount = event.count
			leg.LastErrorTransient = event.transient
			leg.LastErrorHarmless = event.harmless
		}
		legs = append(legs, leg)
	}
	if r := s.config.recovery; r != nil {
		logical.UDP = r.udpStatus(now)
	}
	type topFlowCandidate struct {
		flow statusFlow
		core *mpCore
	}
	var topCandidates []topFlowCandidate
	var latestActivation time.Time
	var latestRemote time.Time
	var latestRemoteFailure [maxLegs]time.Time
	failover := false
	for _, item := range snapshots {
		snapshot := item.snapshot
		uploadMode := dataModeName(snapshot.dataMode)
		remote := snapshot.peerSender
		remoteFresh := remote.status.Sequence > 0 && now.Sub(remote.receivedAt) <= senderStatusFresh
		downloadMode := "unknown"
		if remoteFresh {
			downloadMode = dataModeName(remote.status.DataMode)
		}
		failover = failover || uploadMode == "failover" || downloadMode == "failover"
		logical.UploadStates[uploadMode]++
		logical.DownloadStates[downloadMode]++
		logical.SendBufferBytes += snapshot.replayBytes
		logical.LocalSender.SendBufferBytes += snapshot.replayBytes
		logical.LocalSender.UnsentLimitBytes = max(logical.LocalSender.UnsentLimitBytes, snapshot.unsentLimit)
		logical.LocalSender.HistoryLimitBytes = max(logical.LocalSender.HistoryLimitBytes, snapshot.historyLimit)
		s.peakReplayLocal = max(s.peakReplayLocal, snapshot.replayPeak)
		logical.ReorderBytes += snapshot.reorderBytes
		logical.ReorderFrames += snapshot.reorderFrames
		logical.ReorderPeakBytes = max(logical.ReorderPeakBytes, snapshot.reorderPeak)
		logical.ReorderPeakPages = max(logical.ReorderPeakPages, snapshot.reorderFPeak)
		if remote.status.Sequence > 0 {
			logical.RemoteSender.Available = true
			logical.RemoteSender.SendBufferBytes += int64(remote.status.SendBufferBytes)
			logical.RemoteSender.UnsentLimitBytes = max(logical.RemoteSender.UnsentLimitBytes, remote.status.UnsentLimit)
			logical.RemoteSender.HistoryLimitBytes = max(logical.RemoteSender.HistoryLimitBytes, remote.status.HistoryLimit)
			s.peakReplayRemote = max(s.peakReplayRemote, int64(remote.status.ReplayPeakBytes))
			if now.Sub(remote.receivedAt) > senderStatusFresh {
				logical.RemoteSender.StaleConnections++
			}
			if remote.receivedAt.After(latestRemote) {
				latestRemote = remote.receivedAt
				remoteSend, remoteReceive := remote.status.SendBufferLimit, remote.status.ReceiveWindowLimit
				parameters.DownloadSendBufferBytes = &remoteSend
				parameters.UploadReceiveWindowBytes = &remoteReceive
				logical.RemoteSender.UpdatedAt = remote.receivedAt.Format(time.RFC3339Nano)
				logical.RemoteSender.MemoryPressure = remote.status.Flags&senderStatusFlagMemoryPressure != 0
				logical.RemoteSender.MemoryUsedBytes = remote.status.MemoryUsed
				logical.RemoteSender.MemoryPeakUsedBytes = remote.status.MemoryPeakUsed
				logical.RemoteSender.MemoryPressureEvents = remote.status.MemoryPressureEvents
				logical.RemoteSender.MemoryBackpressureEvents = remote.status.MemoryBackpressureEvents
			}
		}
		if snapshot.activationAt.After(latestActivation) && snapshot.activation.Reason != activationReasonAlways {
			latestActivation = snapshot.activationAt
			logical.LastBulk = activationStatus(snapshot.activation, snapshot.activationAt)
		}
		flow := statusFlow{
			SessionID:     item.session.id[:8],
			Destination:   item.session.destination,
			StartedAt:     item.session.startedAt.Format(time.RFC3339Nano),
			AgeSeconds:    int64(now.Sub(item.session.startedAt).Seconds()),
			UploadState:   uploadMode,
			DownloadState: downloadMode,
			BulkExits:     snapshot.bulkExits,
			Current:       item.logical,
			Cumulative:    statusTraffic{TXBytes: snapshot.counters.logicalTX, RXBytes: snapshot.counters.logicalRX},
			Legs:          item.rates,
			LegsPresent:   snapshot.legPresent,
		}
		for legIndex := range legs {
			leg := &legs[legIndex]
			flow.BacklogBytes += snapshot.legBacklog[legIndex]
			leg.BacklogBytes += snapshot.legBacklog[legIndex]
			s.peakLegBacklog[legIndex] = max(s.peakLegBacklog[legIndex], snapshot.legPeak[legIndex])
			leg.WritingBytes += snapshot.legWriting[legIndex]
			leg.WriteBlockedMS = max(leg.WriteBlockedMS, snapshot.legWriteBlock[legIndex].Milliseconds())
			leg.PipelineLimit += snapshot.legPipeline[legIndex]
			leg.Outstanding += snapshot.legOutstanding[legIndex]
			if remote.status.Sequence > 0 {
				// An estimate is kept, unchanged, while its connection is idle.
				// Summing those of idle keep-alive connections multiplies the
				// path rate, so only connections now sending on this leg count.
				if remote.status.LegOutstanding[legIndex] > 0 || now.Sub(remote.legSentAt[legIndex]) <= remoteDeliveryActiveWindow {
					leg.RemoteDeliveryRate += remote.status.LegDeliveryRate[legIndex]
					leg.RemoteDeliveryRTT = max(leg.RemoteDeliveryRTT, remote.status.LegDeliveryRTT[legIndex]/uint64(time.Millisecond))
					rtt := remote.status.LegMinimumRTT[legIndex] / uint64(time.Millisecond)
					if rtt > 0 && (leg.RemoteMinimumRTT == 0 || rtt < leg.RemoteMinimumRTT) {
						leg.RemoteMinimumRTT = rtt
					}
				}
				leg.RemotePipelineLimit += remote.status.LegPipeline[legIndex]
				leg.RemoteOutstanding += remote.status.LegOutstanding[legIndex]
				leg.RemoteBacklogBytes += int64(remote.status.LegBacklog[legIndex])
				leg.RemoteWritingBytes += int64(remote.status.LegWriting[legIndex])
				leg.RemoteWriteBlockedMS = max(leg.RemoteWriteBlockedMS, int64(remote.status.LegWriteBlockedNanos[legIndex]/uint64(time.Millisecond)))
				s.peakRemoteBacklog[legIndex] = max(s.peakRemoteBacklog[legIndex], int64(remote.status.LegPeakBacklog[legIndex]))
				if int(remote.status.LastFailureLeg) == legIndex && remote.receivedAt.After(latestRemoteFailure[legIndex]) {
					leg.RemoteLastFailureStage = string(senderStatusStage(remote.status.LastFailureStage))
					latestRemoteFailure[legIndex] = remote.receivedAt
				}
			}
			rtt := snapshot.rtt[legIndex]
			if rtt.Samples > 0 {
				leg.RTTLatestMS += durationMilliseconds(rtt.Latest) * float64(rtt.Samples)
				leg.RTTAverageMS += durationMilliseconds(rtt.Total)
				leg.RTTEWMAMS += durationMilliseconds(rtt.EWMA) * float64(rtt.Samples)
				leg.RTTJitterMS += durationMilliseconds(rtt.Jitter) * float64(rtt.Samples)
				if leg.RTTMinMS == 0 || durationMilliseconds(rtt.Minimum) < leg.RTTMinMS {
					leg.RTTMinMS = durationMilliseconds(rtt.Minimum)
				}
				leg.RTTMaxMS = max(leg.RTTMaxMS, durationMilliseconds(rtt.Maximum))
				leg.RTTSamples += rtt.Samples
			}
			leg.ProbeSent += rtt.ProbeSent
			leg.ProbeTimeout += rtt.ProbeTimeout
			flowRate := item.rates[legIndex]
			if snapshot.legPresent[legIndex] {
				leg.Connections++
				if flowRate.TXBytesPS+flowRate.RXBytesPS > 0 {
					leg.CarryingConnections++
				}
			}
		}
		if flow.Current.TXBytesPS+flow.Current.RXBytesPS > 0 || flowLegRate(flow) > 0 {
			topCandidates = append(topCandidates, topFlowCandidate{flow: flow, core: item.session.core})
		}
	}
	sort.Slice(topCandidates, func(left, right int) bool {
		return flowLegRate(topCandidates[left].flow) > flowLegRate(topCandidates[right].flow)
	})
	if len(topCandidates) > statusTopFlowCount {
		topCandidates = topCandidates[:statusTopFlowCount]
	}
	for _, candidate := range topCandidates {
		candidate.flow.Send, candidate.flow.Receive = candidate.core.flowPipeline(now, idleShare)
		logical.TopFlows = append(logical.TopFlows, candidate.flow)
	}
	logical.RemoteSender.Stale = logical.RemoteSender.StaleConnections > 0
	s.peakReplayLocal = max(s.peakReplayLocal, logical.LocalSender.SendBufferBytes)
	s.peakReplayRemote = max(s.peakReplayRemote, logical.RemoteSender.SendBufferBytes)
	logical.LocalSender.ReplayPeakBytes = s.peakReplayLocal
	logical.RemoteSender.ReplayPeakBytes = s.peakReplayRemote
	updatePeakRate(&s.peakLogical, logical.Current, now)
	logical.Peak = s.peakLogical
	for index := range legs {
		leg := &legs[index]
		updatePeakRate(&s.peakLeg[index], leg.Current, now)
		leg.Peak = s.peakLeg[index]
		s.peakLegBacklog[index] = max(s.peakLegBacklog[index], leg.BacklogBytes)
		s.peakRemoteBacklog[index] = max(s.peakRemoteBacklog[index], leg.RemoteBacklogBytes)
		leg.PeakBacklogBytes = s.peakLegBacklog[index]
		leg.RemotePeakBacklogBytes = s.peakRemoteBacklog[index]
		if leg.RTTSamples > 0 {
			weight := float64(leg.RTTSamples)
			leg.RTTLatestMS /= weight
			leg.RTTAverageMS /= weight
			leg.RTTEWMAMS /= weight
			leg.RTTJitterMS /= weight
		}
		healthy := true
		if r := s.config.recovery; r != nil {
			healthy = r.policy.allows(uint8(index))
		}
		switch {
		case !healthy:
			leg.State = "unavailable"
		case leg.Current.TXBytesPS+leg.Current.RXBytesPS > 0 || leg.CarryingConnections > 0:
			leg.State = "carrying"
		case leg.Connections > 0:
			leg.State = "standby"
		case leg.OnDemand && len(snapshots) > 0:
			leg.State = "on_demand"
		default:
			leg.State = "idle"
		}
	}
	bulk := logical.UploadStates["bulk"] + logical.DownloadStates["bulk"]
	switch {
	case s.config.recovery != nil && s.config.recovery.policy.mask.Load() == 0:
		logical.State = "unavailable"
	case failover:
		logical.State = "failover"
	case len(snapshots) == 0 && udpRate.TXBytesPS+udpRate.RXBytesPS == 0:
		logical.State = "idle"
	case bulk > 0:
		logical.State = "bulk"
	default:
		logical.State = "small"
	}
	return statusDocument{
		SchemaVersion:    statusSchemaVersion,
		GeneratedAt:      now.Format(time.RFC3339Nano),
		ProcessStartedAt: s.startedAt.Format(time.RFC3339Nano),
		Node: statusNode{
			Recovery:    s.config.recovery.snapshot(now),
			Tag:         s.config.tag,
			Type:        "multipath",
			Aggregation: s.config.aggregation,
			TCPFastOpen: s.config.tcpFastOpen,
			ServerProtocol: func() int {
				if s.config.serverProtocol == nil {
					return 0
				}
				return s.config.serverProtocol()
			}(),
			Parameters: parameters,
			Memory:     memory,
			Logical:    logical,
			Legs:       legs,
		},
	}
}

func writeStatusDocument(path string, document statusDocument) error {
	content, err := json.Marshal(document)
	if err != nil {
		return err
	}
	directory := filepath.Dir(path)
	if err = os.MkdirAll(directory, 0o755); err != nil {
		return err
	}
	temporary, err := os.CreateTemp(directory, ".multipath-status-*")
	if err != nil {
		return err
	}
	temporaryPath := temporary.Name()
	defer os.Remove(temporaryPath)
	if err = temporary.Chmod(0o644); err == nil {
		_, err = temporary.Write(content)
	}
	closeErr := temporary.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	return os.Rename(temporaryPath, path)
}

func (s *outboundStatus) start(ctx context.Context, reportError func(error)) {
	go func() {
		defer close(s.done)
		defer os.Remove(s.file)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		lastError := ""
		write := func(now time.Time) {
			err := writeStatusDocument(s.file, s.buildDocument(now))
			if err == nil {
				lastError = ""
				return
			}
			if message := err.Error(); message != lastError {
				lastError = message
				reportError(err)
			}
		}
		write(time.Now())
		for {
			select {
			case <-ctx.Done():
				return
			case <-s.stop:
				return
			case now := <-ticker.C:
				write(now)
			}
		}
	}()
}

func (s *outboundStatus) close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() { close(s.stop) })
	<-s.done
	if err := os.Remove(s.file); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

func datagramStatus(totals coreTrafficCounters) *statusDatagrams {
	if totals.datagramTX == 0 && totals.datagramRX == 0 && totals.datagramAckTX == 0 && totals.datagramAckRX == 0 {
		return nil
	}
	out := &statusDatagrams{
		TXBytes: totals.datagramTX, RXBytes: totals.datagramRX, UsedBytes: totals.datagramUsed,
		DataBytes: totals.datagramData, Repairs: totals.datagramRepairs, RepairBytes: totals.datagramRepairBytes, StreamBytes: totals.datagramStream,
		ParityBytes: totals.datagramParity, ParityRXBytes: totals.datagramParityRX, DecodedBytes: totals.datagramDecoded,
		AckTXBytes: totals.datagramAckTX, AckRXBytes: totals.datagramAckRX,
		Repaired: totals.datagramRepaired, RepairWaitMaxMS: durationMilliseconds(time.Duration(totals.datagramRepairMax)), Spurious: totals.datagramSpurious,
	}
	if totals.datagramRepaired > 0 {
		out.RepairWaitMS = durationMilliseconds(time.Duration(totals.datagramRepairWait / totals.datagramRepaired))
	}
	return out
}
