package multipath

import (
	"context"
	"fmt"
	"github.com/sagernet/sing-box/protocol/multipath/stream"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

type coreConfig struct {
	Recovery *recoveryPolicy
	// FullMask and SmallMask are what this side's legs carry in the
	// direction it sends (see legMode); the other legs are backups. Both
	// zero means every leg carries all flows.
	FullMask  uint8
	SmallMask uint8
	// PeerMask is the legs the peer sends on, backups excluded.
	PeerMask uint8
	// SmallRate is the rate (bytes/s) below which a flow is small: every
	// leg that carries small flows sends a copy of it. Faster flows, or
	// flows backlogged on their legs, are bulk. Zero makes every flow bulk.
	SmallRate uint64
	// PeerSmallRate is the peer's SmallRate for the direction this side
	// receives.
	PeerSmallRate uint64
	// BulkFallback lets a bulk flow that slowed down become small again.
	BulkFallback bool
	// Experimental small_flow_datagrams (see datagram.go). DatagramData
	// sends a small flow's new data as datagrams only, on every leg of its
	// tier with working UDP, and repairs them itself; DatagramFeedback
	// receives them and sends feedback as datagrams too, which then goes
	// on the legs' ordered streams only every datagramStreamFeedback while
	// the peer's data arrive by datagram. SendDatagram reports whether the
	// datagram was queued; DatagramLegs the legs whose UDP works now. DatagramState
	// holds the legs' round trips and loss that the sessions of a client
	// or a server group share (one of its own when nil).
	DatagramData     bool
	DatagramFeedback bool
	DatagramLegMask  uint8 // legs whose child relays UDP natively; datagrams go only there
	// SendDatagram sends data as a datagram of kind on leg with packet
	// number pn (zero for feedback); index and total are an FEC batch's
	// index and length (zero outside batches).
	SendDatagram  func(kind, leg byte, pn uint32, seq uint64, index, total uint16, data []byte) bool
	DatagramLegs  func() byte
	DatagramState *datagramLegState
	// DatagramFEC (small_flow_fec) adds Reed-Solomon parity to the data
	// sent as datagrams (datagram_fec.go); PeerDatagramFEC reports whether
	// the peer sends parity in the direction this side receives.
	// DatagramPaths is the legs' loss and round trip in the direction this
	// side sends; DatagramReport what this side tells the peer about the
	// direction it receives; OnPeerReport receives the peer's.
	DatagramFEC         bool
	PeerDatagramFEC     bool
	DatagramPaths       func() [maxLegs]datagramPath
	DatagramReport      func() ([maxLegs]legReport, byte)
	OnPeerReport        func([maxLegs]legReport, byte)
	FrameSize           int
	QueueFrames         int
	QueueBytes          int64
	ActivationWindow    time.Duration
	ReceiveWindowBytes  int64
	SendBufferBytes     int64
	PathStallTimeoutMin time.Duration
	Memory              *memoryBudget
	// OnBulk reports a flow becoming bulk, or with false small again.
	OnBulk          func(activationInfo, bool)
	OnLegFailure    func(uint8, legFailureStage, error)
	OnStatusEvent   func()
	OnProtocolError func(error)
	SendStatus      bool
	Server          bool // inbound side; names the peer in close errors
	// OnLegRTT, when set, receives every probe round trip.
	OnLegRTT         func(uint8, time.Duration)
	HandshakeTimeout time.Duration
	// LegAbsentTimeout ends a session that has had no attached leg this long.
	LegAbsentTimeout time.Duration
}

// legLowWatermark is the unsent bytes a leg's kernel TCP socket may hold
// (see setLegLowWatermark): enough to keep a Gbit/s leg busy between writer
// wakeups, far below an autotuned send buffer.
const legLowWatermark = 128 << 10

// maxLegs bounds the legs of a session.
const maxLegs = 3

type legFailureStage string

const (
	legFailureWriteControl legFailureStage = "write_control"
	legFailureWriteData    legFailureStage = "write_data"
	legFailureHandshake    legFailureStage = "handshake_response"
	legFailureReadData     legFailureStage = "read_data"
	legFailureReplay       legFailureStage = "replay_timeout"
)

type activationReason string

const (
	// activationReasonThroughput: the flow sent faster than the small
	// flow rate.
	activationReasonThroughput activationReason = "throughput"
	// activationReasonQueue: the legs carrying the small flow are its
	// bottleneck.
	activationReasonQueue activationReason = "queue"
	// activationReasonAlways: without a small flow rate every flow is bulk.
	activationReasonAlways activationReason = "always"
)

type activationInfo struct {
	Reason           activationReason
	RateBytesPS      uint64
	ThresholdBytesPS uint64
	Elapsed          time.Duration
	BacklogBytes     int64
	QueueBytes       int64
	RequiredDuration time.Duration
}

func (i activationInfo) String() string {
	switch i.Reason {
	case activationReasonThroughput:
		return fmt.Sprintf("reason=%s small_flow_mbps=%.2f", i.Reason, float64(i.ThresholdBytesPS)*8/1_000_000)
	case activationReasonQueue:
		ratio := float64(0)
		if i.QueueBytes > 0 {
			ratio = float64(i.BacklogBytes) * 100 / float64(i.QueueBytes)
		}
		return fmt.Sprintf(
			"reason=%s backlog_bytes=%d queue_bytes=%d ratio=%.1f%% duration=%s required_duration=%s",
			i.Reason, i.BacklogBytes, i.QueueBytes, ratio, i.Elapsed.Round(time.Millisecond), i.RequiredDuration,
		)
	default:
		return fmt.Sprintf("reason=%s", i.Reason)
	}
}

type mpLegCounters struct {
	joins      atomic.Uint64 // Successfully attached transports, independent of TX activation.
	txBytes    atomic.Uint64
	rxBytes    atomic.Uint64
	txFrames   atomic.Uint64
	rxFrames   atomic.Uint64
	feedbackTX atomic.Uint64 // WINDOW frames
	feedbackRX atomic.Uint64
	// small_flow_datagrams: payload bytes of datagram copies received on
	// this leg, and of those, bytes no other copy had delivered yet.
	datagramRX, datagramUsed atomic.Uint64
	copyBytes                atomic.Uint64 // redundant copies of small flows
}

type legShutdownRequest struct {
	err       error
	frameType byte
	status    *senderStatus
}

type mpLeg struct {
	id                    uint8
	ctx                   context.Context
	cancel                context.CancelFunc
	conn                  net.Conn
	readPreamble          func(net.Conn) error
	send                  chan wireFrame
	queueMu               sync.Mutex
	ready                 atomic.Bool
	control               chan wireFrame
	telemetry             chan struct{}
	telemetryMu           sync.Mutex
	telemetryFrame        wireFrame
	telemetryPending      bool
	shutdown              chan legShutdownRequest
	onClose               func(error)
	done                  chan struct{}
	writerDone            chan struct{}
	readerDone            chan struct{}
	closeOne              sync.Once
	closeErr              error // set before done is closed
	queuedBytes           atomic.Int64
	writingBytes          atomic.Int64
	writeStarted          atomic.Int64
	transportWriteStarted atomic.Int64
	feedback              chan wireFrame
	startupFeedback       *wireFrame
	path                  stream.Path
	busy                  bool
	received              stream.Receipt
	inflight              atomic.Int64
	prepaidFlights        int
	feedbackAt            time.Time    // stateMu; last feedback queued on this leg
	penaltyUntil          time.Time    // stateMu; no new data while it held the head back
	mirrorNext            uint64       // stateMu; logical bytes this leg has carried a copy of
	readAt                atomic.Int64 // monoNanos of the latest whole frame read
	verifying             atomic.Bool  // retireIfSilent is checking this leg
	addedAt               time.Time    // when the leg joined the session (its hello left about then)
}

type mpCore struct {
	finPath            *mpLeg         // stateMu; leg that carried the latest DATA_FIN copy
	finSentAt          time.Time      // stateMu
	legsAbsentSince    time.Time      // stateMu; zero while any leg is attached or joining
	repairQueue        []stream.Range // stateMu; receiver-dropped ranges to resend
	repairSent         []repairRecord // stateMu; repairs sent within a retransmission timeout
	repairScan         bool           // stateMu; a leg failed or stalled: scan all mappings
	repairWindowAt     time.Time      // stateMu
	repairWindowBytes  uint64         // stateMu
	droppedReported    uint64         // stateMu; receiver drops already reported
	reportedFull       bool           // stateMu; last feedback asked the sender to pause
	receivedSeen       uint64         // stateMu; rx.MaxSeen at the last feedback
	receiveGrant       uint64         // stateMu; window size granted at the last feedback; 0 before the first
	windowReview       atomic.Bool    // the node asked for the receive window to be recomputed
	receiveReviewed    bool           // stateMu; the next window is computed for a review
	arrivalAt          time.Time      // stateMu; start of the current arrival second
	arrivalBase        uint64         // stateMu; rx.MaxSeen at arrivalAt
	arrivalPrev        uint64         // stateMu; bytes that arrived in the previous second
	txHeld             atomic.Int64   // transmit payload this session holds in the node budget
	opportunisticE     atomic.Uint64
	tailE              atomic.Uint64 // tail reinjections
	tailB              atomic.Uint64
	mirrorE            atomic.Uint64 // redundant copies
	mirrorB            atomic.Uint64
	datagramOut        []pendingDatagram   // stateMu; sent once the pump releases stateMu
	sendRate           atomic.Uint64       // bytes/s over the last flowRateWindow while small
	datagramTX         atomic.Uint64       // payload bytes sent as datagram copies, all legs
	datagramRX         atomic.Uint64       // payload bytes of datagram copies received
	datagramUsed       atomic.Uint64       // of those, bytes no other copy had delivered yet
	datagramRXAt       time.Time           // stateMu; when a datagram of data last arrived
	datagramPieces     []datagramPiece     // stateMu; data sent as datagrams only, until acknowledged
	datagramHead       int                 // stateMu; first piece still tracked
	datagramBudget     datagramBudget      // stateMu; new data sent as datagrams
	dgFlight           [maxLegs][]dgPacket // stateMu; packets in flight per leg, by number
	dgNextPN           [maxLegs]uint32     // stateMu; last packet number sent per leg
	dgLargestAcked     [maxLegs]uint32     // stateMu
	dgLastSent         [maxLegs]time.Time  // stateMu; when each leg's latest packet left
	dgAckAt            [maxLegs]time.Time  // stateMu; when the leg last acknowledged a packet
	dgSuspect          [maxLegs]bool       // stateMu; silent: see runDatagramTimersLocked
	dgProbed           [maxLegs]dgPacket   // stateMu; the packet a probe timeout took for lost whose acknowledgement may still sample the round trip
	dgCounted          [maxLegs]uint32     // stateMu; packets counted for the loss so far (countLossLocked)
	dgLate             [maxLegs][]dgPacket // stateMu; packets lost to the loss delay whose acknowledgement may still come (countLossLocked)
	dgSeen             [maxLegs]pnAck      // stateMu; what the peer's acknowledgements showed arrived
	dgDropped          [maxLegs]pnAck      // stateMu; packets queued on no leg
	rxAcks             [maxLegs]pnAck      // stateMu; packets received per leg, for feedback
	rxAckLegs          byte                // stateMu
	datagramOnlyB      atomic.Uint64       // payload bytes first sent as datagrams only (once, not per leg)
	datagramRepairE    atomic.Uint64       // pieces resent as datagrams
	datagramRepairB    atomic.Uint64
	datagramStreamB    atomic.Uint64           // bytes of pieces whose repair took a stream
	lastDatagramLegs   byte                    // stateMu; legs that took the latest new data as datagrams
	datagramSkip       [maxLegs][]stream.Range // stateMu; new data each leg took as datagrams, which its stream does not copy (mirrorRangeLocked)
	dgPaths            [maxLegs]datagramPath   // stateMu; DatagramPaths as of the pump's latest round
	fecBatches         map[uint64]*fecBatch    // stateMu; FEC batches being received
	datagramParityB    atomic.Uint64           // parity bytes sent, all legs
	datagramParityRX   atomic.Uint64           // parity bytes received
	datagramDecodedB   atomic.Uint64           // bytes recovered from parity
	datagramAckTX      atomic.Uint64           // feedback datagram payload bytes sent, all legs
	datagramAckRX      atomic.Uint64           // feedback datagram payload bytes received
	datagramRepaired   atomic.Uint64           // pieces acknowledged after a repair
	datagramRepairWait atomic.Uint64           // their total time from first transmission, ns
	datagramRepairMax  atomic.Int64            // the longest of them, ns
	datagramSpurious   atomic.Uint64           // of them, acknowledged too soon for the repair to have arrived
	rxHoleAt           time.Time               // stateMu; since when rx.Next has held later arrivals back
	rxHoleNext         uint64                  // stateMu; rx.Next at rxHoleAt
	legRxEnd           [maxLegs]uint64         // stateMu; highest byte end that arrived on each leg
	legRxAt            [maxLegs]int64          // stateMu; microseconds since startedAt of the latest arrival
	redundantAt        time.Time               // stateMu; redundancy token bucket
	redundantNext      uint64                  // stateMu
	redundantTokens    float64                 // stateMu
	feedbackSeq        uint64                  // stateMu; sequence of the feedback this side sends
	peerFeedbackSeq    uint64                  // stateMu; newest feedback sequence received
	peerPressure       bool                    // stateMu; suppress speculative secondary assignments
	cfg                coreConfig
	ctx                context.Context
	cancel             context.CancelFunc
	appConn            *logicalConn
	legsMu             sync.RWMutex
	legs               map[uint8]*mpLeg
	reserved           map[uint8]bool
	retiring           map[uint8]*mpLeg
	done               chan struct{}
	released           chan struct{}
	closeOne           sync.Once
	txSeq              atomic.Uint64
	ingressBytes       atomic.Uint64
	egressBytes        atomic.Uint64
	legCounters        [maxLegs]mpLegCounters
	active             atomic.Bool
	activationMu       sync.Mutex
	activation         activationInfo
	activationAt       time.Time
	bulkEntries        atomic.Uint64 // small to bulk transitions
	bulkExits          atomic.Uint64 // bulk to small transitions
	localFIN           atomic.Bool
	remoteFIN          atomic.Bool
	receivedFIN        atomic.Bool
	ackedFIN           atomic.Bool
	localClosing       atomic.Bool
	closeSource        atomic.Uint32
	localReadClosed    atomic.Bool
	ackedNext          atomic.Uint64
	rxExpected         atomic.Uint64
	replayBytes        atomic.Int64
	reorderBytes       atomic.Int64
	reorderCount       atomic.Int64
	replayPeak         atomic.Int64
	reorderPeak        atomic.Int64
	reorderFPeak       atomic.Int64
	legPeak            [maxLegs]atomic.Int64
	fallbackB          atomic.Uint64
	fallbackF          atomic.Uint64
	fallbackE          atomic.Uint64
	replayTO           atomic.Uint64
	backpressE         atomic.Uint64
	writerWaiting      atomic.Bool  // an application Write waits for send space
	writerReleasedAt   atomic.Int64 // unix nanos when the last such wait ended
	backpressNS        atomic.Uint64
	legFailureMu       sync.Mutex
	legFailures        [maxLegs]uint64
	lastFailLeg        uint8
	lastFailStage      legFailureStage
	failureMu          sync.Mutex
	failure            string
	failureAt          time.Time
	memory             *memoryBudget
	sessionBytes       int64
	txReserve          chan []byte
	peerStatusMu       sync.Mutex
	peerStatus         peerSenderStatus
	statusDirty        atomic.Bool
	statusMu           sync.Mutex
	statusSeq          uint64
	lastStatus         senderStatus
	lastStatusAt       time.Time
	probeMu            sync.Mutex
	probeNext          uint64
	probePending       [maxLegs]pendingProbe
	probeLast          [maxLegs]time.Time
	probeRTT           [maxLegs]legRTTSnapshot
	workerMu           sync.Mutex
	workerGroup        sync.WaitGroup
	workerClosed       bool
	stateMu            sync.Mutex
	tx                 *stream.Sender
	rx                 *stream.Receiver
	headPages          int
	historyGrant       uint64    // stateMu
	historyAt          time.Time // stateMu
	historyGrownAt     time.Time // stateMu
	nextGeneration     uint64
	pumpWake           chan struct{}
	txWake             chan struct{}
	rxReady            chan struct{} // stateMu; closed by the next delivery to readers
	rxClosed           bool          // stateMu; receive pages released
	drained            chan struct{} // receive half no longer needs to outlive termination
	drainOne           sync.Once
	startedAt          time.Time
	mappings           []dataMapping
	mappingHead        int
	feedbackDirty      bool
	dgFeedbackDirty    bool // stateMu; new receive state not yet sent as a datagram feedback

	closeProgressAt  time.Time // stateMu; full Close drain only, never CloseWrite
	closeProgressACK uint64
}

type dataMapping struct {
	seq, end            uint64
	path                uint8
	generation, pathEnd uint64
	sentAt              time.Time
	repairedAt          time.Time
	// repairPath, repairGen: the leg, and its incarnation, that took the
	// latest repair or reinjection, at repairedAt.
	repairPath uint8
	repairGen  uint64
}

// repaired notes that leg took a repair or reinjection of the mapping at
// now. Caller holds stateMu.
func (m *dataMapping) repaired(leg *mpLeg, now time.Time) {
	m.repairedAt, m.repairPath, m.repairGen = now, leg.id, leg.path.Generation
}

func (l *mpLeg) Done() <-chan struct{} {
	return l.done
}

func (l *mpLeg) close(err error) {
	l.closeOne.Do(func() {
		l.closeErr = err
		l.queueMu.Lock()
		close(l.done)
		l.queueMu.Unlock()
		l.cancel()
		// Closing a child may block (a TLS close_notify on a stalled leg
		// waits for its write deadline); the caller may be the session's
		// pump.
		go l.conn.Close()
		if l.onClose != nil {
			l.onClose(err)
		}
	})
}

func (l *mpLeg) requestShutdown(err error, frameType byte, status *senderStatus) {
	select {
	case <-l.done:
	case l.shutdown <- legShutdownRequest{err: err, frameType: frameType, status: status}:
	default:
		l.close(err)
	}
}

// blockedFor reports how long the current transport write has been pending.
func (l *mpLeg) blockedFor(now time.Time) time.Duration {
	started := l.transportWriteStarted.Load()
	if started <= 0 {
		return 0
	}
	return max(0, now.Sub(monoTime(started)))
}

// queueFeedback replaces any feedback still waiting for this leg's writer.
func (l *mpLeg) queueFeedback(frame wireFrame, now time.Time) {
	select {
	case <-l.feedback:
	default:
	}
	select {
	case l.feedback <- frame:
		l.feedbackAt = now
	default:
	}
}

func (l *mpLeg) backlogBytes() int64 {
	return max(l.inflight.Load(), l.queuedBytes.Load()+l.writingBytes.Load())
}

func (l *mpLeg) writingSnapshot(now time.Time) (int64, time.Duration) {
	writing := l.writingBytes.Load()
	started := l.writeStarted.Load()
	if writing <= 0 || started <= 0 {
		return writing, 0
	}
	return writing, max(0, now.Sub(monoTime(started)))
}

func (l *mpLeg) queueControl(coreDone <-chan struct{}, frame wireFrame) error {
	select {
	case <-coreDone:
		return errCoreClosed
	case <-l.done:
		return errCoreClosed
	case l.control <- frame:
		return nil
	}
}

func (l *mpLeg) tryQueueControl(frame wireFrame) bool {
	select {
	case <-l.done:
		return false
	case l.control <- frame:
		return true
	default:
		return false
	}
}

func (l *mpLeg) queueLatestTelemetry(frame wireFrame) bool {
	select {
	case <-l.done:
		return false
	default:
	}
	l.telemetryMu.Lock()
	l.telemetryFrame = frame
	l.telemetryPending = true
	l.telemetryMu.Unlock()
	select {
	case l.telemetry <- struct{}{}:
	default:
	}
	return true
}

func (l *mpLeg) takeTelemetry() (wireFrame, bool) {
	l.telemetryMu.Lock()
	frame := l.telemetryFrame
	pending := l.telemetryPending
	l.telemetryPending = false
	l.telemetryMu.Unlock()
	return frame, pending
}
