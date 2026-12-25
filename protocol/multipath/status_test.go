package multipath

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
)

func waitForStatus(t *testing.T, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for status counters")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestStatusPoliciesAndModes(t *testing.T) {
	p := sessionPolicy{Upload: directionPolicy{FullMask: 1, SmallMask: 2, SmallBytesPS: 1 << 20}, Download: directionPolicy{FullMask: 2, SmallMask: 1, SmallBytesPS: 1 << 20}}
	clientCfg, err := configForPolicy(newMemoryBudget(64<<20, false), 65536, p.Upload, p.Download)
	if err != nil {
		t.Fatal(err)
	}
	serverCfg, err := configForPolicy(newMemoryBudget(128<<20, false), 65536, p.Download, p.Upload)
	if err != nil {
		t.Fatal(err)
	}
	serverCfg.SendStatus = true
	left, _ := newCore(context.Background(), clientCfg)
	right, _ := newCore(context.Background(), serverCfg)
	defer left.Close()
	defer right.Close()
	for id := uint8(0); id < 2; id++ {
		a, b := net.Pipe()
		connectTestLeg(t, left, right, id, a, b)
	}
	right.enterBulk(activationInfo{Reason: activationReasonQueue})
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		tag: "status", aggregation: "10.66.67.1:39000", cfg: clientCfg, policy: p,
		legTags: [maxLegs]string{"leg0", "leg1"}, legTypes: [maxLegs]string{"direct", "hysteria2"},
	})
	status.addSession([16]byte{1}, "example.com:443", left)
	waitForStatus(t, func() bool {
		right.queueSenderStatus(time.Now(), true)
		return left.peerSenderStatusSnapshot().status.DataMode == dataModeBulk
	})
	now := time.Now()
	doc := status.buildDocument(now)
	params := doc.Node.Parameters
	if params.SmallFlowMbps != 8 || params.UploadSendBufferBytes != maxReplayBytes || params.DownloadReceiveWindowBytes != maxReorderBytes || *params.DownloadSendBufferBytes != maxReplayBytes || *params.UploadReceiveWindowBytes != maxReorderBytes {
		t.Fatalf("incorrect parameters: %+v", params)
	}
	if doc.Node.Logical.UploadStates["small"] != 1 || doc.Node.Logical.DownloadStates["bulk"] != 1 || doc.Node.Logical.State != "bulk" {
		t.Fatalf("incorrect modes: %+v", doc.Node.Logical)
	}
	if doc.Node.Logical.RemoteSender.BulkEntries != 1 {
		t.Fatalf("bulk transition missing: %+v", doc.Node.Logical)
	}
	encoded, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("STATUS %s", encoded)
	doc = status.buildDocument(time.Now().Add(senderStatusFresh + time.Second))
	if doc.Node.Logical.DownloadStates["unknown"] != 1 || doc.Node.Logical.DownloadStates["bulk"] != 0 {
		t.Fatal("stale remote mode was treated as current")
	}
}

func TestCoreStatusCounters(t *testing.T) {
	left, leftApp := newCore(context.Background(), testCoreConfig())
	right, rightApp := newCore(context.Background(), testCoreConfig())
	defer left.Close()
	defer right.Close()
	leftWire, rightWire := net.Pipe()
	connectTestLeg(t, left, right, 0, leftWire, rightWire)

	payload := bytes.Repeat([]byte("status-counter"), 4096)
	writeDone := make(chan error, 1)
	go func() {
		_, err := leftApp.Write(payload)
		writeDone <- err
	}()
	received := make([]byte, len(payload))
	if _, err := io.ReadFull(rightApp, received); err != nil {
		t.Fatal(err)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(received, payload) {
		t.Fatal("payload mismatch")
	}
	// A leg counts its bytes after the child write returns, which may be
	// after the peer has already read them.
	waitForStatus(t, func() bool {
		return right.statusSnapshot().counters.logicalRX == uint64(len(payload)) && left.statusSnapshot().counters.legTX[0] == uint64(len(payload))
	})

	leftSnapshot := left.statusSnapshot()
	rightSnapshot := right.statusSnapshot()
	if leftSnapshot.counters.logicalTX != uint64(len(payload)) {
		t.Fatalf("unexpected logical TX: %d", leftSnapshot.counters.logicalTX)
	}
	if leftSnapshot.counters.legTX[0] != uint64(len(payload)) {
		t.Fatalf("unexpected leg0 TX: %d", leftSnapshot.counters.legTX[0])
	}
	if rightSnapshot.counters.logicalRX != uint64(len(payload)) {
		t.Fatalf("unexpected logical RX: %d", rightSnapshot.counters.logicalRX)
	}
	if rightSnapshot.counters.legRX[0] != uint64(len(payload)) {
		t.Fatalf("unexpected leg0 RX: %d", rightSnapshot.counters.legRX[0])
	}
}

func TestOutboundStatusDocument(t *testing.T) {
	cfg := testCoreConfig()
	cfg.Memory = newMemoryBudget(8<<20, true)
	left, leftApp := newCore(context.Background(), cfg)
	rightConfig := cfg
	rightConfig.SendStatus = true
	right, rightApp := newCore(context.Background(), rightConfig)
	defer left.Close()
	defer right.Close()
	leg0Left, leg0Right := net.Pipe()
	connectTestLeg(t, left, right, 0, leg0Left, leg0Right)
	leg1Left, leg1Right := net.Pipe()
	connectTestLeg(t, left, right, 1, leg1Left, leg1Right)

	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		tag:              "mp-out",
		aggregation:      "10.0.0.1:39000",
		handshakeTimeout: 10 * time.Second,
		legTags:          [maxLegs]string{"leg0", "leg1"},
		legTypes:         [maxLegs]string{"direct", "hysteria2"},
		cfg:              cfg,
	})
	var id [16]byte
	id[0] = 0x42
	status.addSession(id, "1.1.1.1:443", left)
	status.buildDocument(time.Now())

	payload := bytes.Repeat([]byte("multipath-status"), 8192)
	writeDone := make(chan error, 1)
	go func() {
		_, err := leftApp.Write(payload)
		writeDone <- err
	}()
	received := make([]byte, len(payload))
	if _, err := io.ReadFull(rightApp, received); err != nil {
		t.Fatal(err)
	}
	if err := <-writeDone; err != nil {
		t.Fatal(err)
	}
	waitForStatus(t, func() bool {
		snapshot := left.statusSnapshot()
		return snapshot.counters.legTX[0]+snapshot.counters.legTX[1] == uint64(len(payload))
	})
	right.fallbackB.Store(2048)
	right.fallbackF.Store(2)
	right.fallbackE.Store(1)
	if !right.queueSenderStatus(time.Now(), true) {
		t.Fatal("remote sender status was not queued")
	}
	waitForStatus(t, func() bool {
		return left.peerSenderStatusSnapshot().status.FallbackBytes == 2048
	})

	document := status.buildDocument(time.Now().Add(time.Second))
	if document.SchemaVersion != 6 {
		t.Fatalf("unexpected status schema: %d", document.SchemaVersion)
	}
	if document.Node.Parameters.MemoryLimitBytes != 8<<20 || document.Node.Memory.LimitBytes != 8<<20 || !document.Node.Memory.Automatic {
		t.Fatalf("unexpected memory status: %+v", document.Node.Memory)
	}
	if document.Node.Logical.Connections != 1 {
		t.Fatalf("unexpected connection count: %d", document.Node.Logical.Connections)
	}
	if document.Node.Logical.Cumulative.TXBytes != uint64(len(payload)) {
		t.Fatalf("unexpected cumulative TX: %d", document.Node.Logical.Cumulative.TXBytes)
	}
	if document.Node.Logical.Current.TXBytesPS == 0 {
		t.Fatal("logical TX rate was not sampled")
	}
	if document.Node.Logical.Peak.TXBytesPS == 0 || document.Node.Memory.PeakUsedBytes == 0 {
		t.Fatalf("peak statistics were not sampled: logical=%+v memory=%+v", document.Node.Logical.Peak, document.Node.Memory)
	}
	if !document.Node.Logical.RemoteSender.Available || document.Node.Logical.RemoteSender.FallbackBytes != 2048 {
		t.Fatalf("remote sender status missing: %+v", document.Node.Logical.RemoteSender)
	}
	if document.Node.Legs[0].Cumulative.TXBytes+document.Node.Legs[1].Cumulative.TXBytes != uint64(len(payload)) {
		t.Fatal("leg traffic does not add up to logical traffic")
	}
	if len(document.Node.Logical.TopFlows) != 1 {
		t.Fatal("active flow missing from Top 10")
	}
}

func TestWriteStatusDocument(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nested", "status.json")
	expected := statusDocument{
		SchemaVersion: statusSchemaVersion,
		GeneratedAt:   time.Now().Format(time.RFC3339Nano),
		Node:          statusNode{Tag: "mp-out", Type: "multipath"},
	}
	if err := writeStatusDocument(path, expected); err != nil {
		t.Fatal(err)
	}
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var actual statusDocument
	if err = json.Unmarshal(content, &actual); err != nil {
		t.Fatal(err)
	}
	if actual.SchemaVersion != statusSchemaVersion || actual.Node.Tag != expected.Node.Tag {
		t.Fatalf("unexpected status document: %+v", actual)
	}
}

func TestOutboundStatusPreservesClosedSessionCounters(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags:  [maxLegs]string{"leg0", "leg1"},
		cfg:      testCoreConfig(),
		attempts: func(int) uint64 { return 3 },
	})
	var id [16]byte
	id[0] = 1
	status.addSession(id, "1.1.1.1:443", core)
	core.legCounters[1].joins.Store(2)
	if err := appConn.Close(); err != nil {
		t.Fatal(err)
	}
	waitForStatus(t, func() bool {
		status.access.Lock()
		defer status.access.Unlock()
		return len(status.sessions) == 0
	})

	document := status.buildDocument(time.Now())
	if document.Node.Legs[1].JoinCount != 2 {
		t.Fatalf("unexpected closed-session join count: %d", document.Node.Legs[1].JoinCount)
	}
	if document.Node.Legs[1].AttemptCount != 3 {
		t.Fatalf("unexpected closed-session attempt count: %d", document.Node.Legs[1].AttemptCount)
	}
}

func TestOutboundStatusWriterLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "multipath", "status.json")
	status := newOutboundStatus(path, outboundStatusConfig{
		tag:     "mp-out",
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	errors := make(chan error, 1)
	status.start(context.Background(), func(err error) { errors <- err })
	waitForStatus(t, func() bool {
		_, err := os.Stat(path)
		return err == nil
	})
	select {
	case err := <-errors:
		t.Fatal(err)
	default:
	}
	if err := status.close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("status file still exists after close: %v", err)
	}
}

func TestOutboundStatusCountsAttachmentsWithoutTXActivation(t *testing.T) {
	cfg := testCoreConfig()
	cfg.FullMask, cfg.SmallRate = 1, 1<<20
	left, _ := newCore(context.Background(), cfg)
	right, _ := newCore(context.Background(), cfg)
	defer left.Close()
	defer right.Close()
	status := newOutboundStatus("", outboundStatusConfig{cfg: cfg})
	status.addSession([16]byte{1}, "example.org:443", left)
	primaryLeft, primaryRight := net.Pipe()
	connectTestLeg(t, left, right, 0, primaryLeft, primaryRight)
	secondaryLeft, secondaryRight := net.Pipe()
	connectTestLeg(t, left, right, 1, secondaryLeft, secondaryRight)
	document := status.buildDocument(time.Now())
	if left.active.Load() || document.Node.Legs[0].JoinCount != 1 || document.Node.Legs[1].JoinCount != 1 {
		t.Fatalf("attachments must not depend on local TX activation: %+v", document.Node.Legs)
	}
	duplicate, peer := net.Pipe()
	_, err := left.addLeg(1, duplicate, nil)
	duplicate.Close()
	peer.Close()
	if err == nil || left.statusSnapshot().counters.legJoins[1] != 1 {
		t.Fatal("failed attachment changed the join counter")
	}
	oldLeft, oldRight := left.getLeg(1), right.getLeg(1)
	left.legFailed(oldLeft, legFailureReadData, io.ErrUnexpectedEOF)
	closed := func(ch <-chan struct{}) bool {
		select {
		case <-ch:
			return true
		default:
			return false
		}
	}
	waitForStatus(t, func() bool {
		return right.getLeg(1) == nil && closed(oldLeft.readerDone) && closed(oldLeft.writerDone) && closed(oldRight.readerDone) && closed(oldRight.writerDone)
	})
	secondaryLeft, secondaryRight = net.Pipe()
	connectTestLeg(t, left, right, 1, secondaryLeft, secondaryRight)
	document = status.buildDocument(time.Now())
	if document.Node.Legs[1].JoinCount != 2 || left.active.Load() {
		t.Fatalf("reattachment was not counted independently: %+v", document.Node.Legs[1])
	}
	left.Close()
	waitForStatus(t, func() bool {
		status.access.Lock()
		defer status.access.Unlock()
		return len(status.sessions) == 0
	})
	document = status.buildDocument(time.Now())
	if document.Node.Legs[0].JoinCount != 1 || document.Node.Legs[1].JoinCount != 2 {
		t.Fatalf("closed attachment counters were lost: %+v", document.Node.Legs)
	}
}

func TestOutboundStatusRemoteFailuresRemainCumulative(t *testing.T) {
	cfg := testCoreConfig()
	core, _ := newCore(context.Background(), cfg)
	defer core.Close()
	status := newOutboundStatus("", outboundStatusConfig{cfg: cfg})
	status.addSession([16]byte{1}, "example.org:443", core)
	core.handlePeerSenderStatus(senderStatus{Sequence: 1, LegFailures: [maxLegs]uint64{2, 3}}, time.Now())
	for range 2 {
		document := status.buildDocument(time.Now())
		if document.Node.Legs[0].RemoteFailureCount != 2 || document.Node.Legs[1].RemoteFailureCount != 3 {
			t.Fatalf("active remote failures were double counted: %+v", document.Node.Legs)
		}
	}
	core.Close()
	waitForStatus(t, func() bool {
		status.access.Lock()
		defer status.access.Unlock()
		return len(status.sessions) == 0
	})
	document := status.buildDocument(time.Now())
	if !document.Node.Logical.RemoteSender.Available || document.Node.Legs[0].RemoteFailureCount != 2 || document.Node.Legs[1].RemoteFailureCount != 3 {
		t.Fatalf("closed remote failures were lost: %+v", document.Node.Legs)
	}
	other, _ := newCore(context.Background(), cfg)
	defer other.Close()
	status.addSession([16]byte{2}, "example.org:443", other)
	other.handlePeerSenderStatus(senderStatus{Sequence: 1, LegFailures: [maxLegs]uint64{1, 4}}, time.Now())
	document = status.buildDocument(time.Now())
	if document.Node.Legs[0].RemoteFailureCount != 3 || document.Node.Legs[1].RemoteFailureCount != 7 {
		t.Fatalf("active and closed remote failures were not summed: %+v", document.Node.Legs)
	}
}

func TestOutboundStatusDoesNotCountFailedLegAsCarrying(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	defer appConn.Close()
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	var id [16]byte
	status.addSession(id, "1.1.1.1:443", core)
	now := time.Now()
	status.buildDocument(now)
	core.legCounters[1].txBytes.Add(1024)

	document := status.buildDocument(now.Add(time.Second))
	leg1 := document.Node.Legs[1]
	if leg1.Connections != 0 || leg1.CarryingConnections != 0 {
		t.Fatalf("failed leg reported impossible connection counts: %+v", leg1)
	}
	if flows := document.Node.Logical.TopFlows; len(flows) != 1 || flows[0].Legs[1].TXBytesPS == 0 || flows[0].LegsPresent[1] {
		t.Fatal("failed leg's traffic from the latest sample should remain visible")
	}
}

func TestOutboundStatusErrorDetails(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	defer appConn.Close()
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	var id [16]byte
	copy(id[:], []byte{0x12, 0x34, 0x56, 0x78})
	session := status.addSession(id, "1.1.1.1:443", core)
	err := &helloRejectedError{reason: helloRejectSessionUnavailable}
	session.recordLegError(1, "secondary_handshake", err)
	session.recordLegError(1, "secondary_handshake", err)

	document := status.buildDocument(time.Now())
	leg := document.Node.Legs[1]
	if leg.LastErrorCategory != "hello_rejected" || leg.LastErrorStage != "secondary_handshake" {
		t.Fatalf("unexpected error classification: %+v", leg)
	}
	if !leg.LastErrorTransient {
		t.Fatal("late secondary hello rejection should be transient")
	}
	if !leg.LastErrorHarmless {
		t.Fatal("late secondary hello rejection should be harmless")
	}
	if leg.LastErrorDestination != "1.1.1.1:443" || leg.LastErrorSessionID != "12345678" {
		t.Fatalf("unexpected error context: %+v", leg)
	}
	if leg.ErrorCount != 2 {
		t.Fatalf("unexpected error counters: %+v", leg)
	}
}

func TestClassifyStatusError(t *testing.T) {
	tests := []struct {
		name      string
		err       error
		category  string
		transient bool
		harmless  bool
	}{
		{"eof", io.EOF, "peer_closed", true, true},
		{"unexpected eof", io.ErrUnexpectedEOF, "peer_closed", true, false},
		{"unavailable session", &helloRejectedError{reason: helloRejectSessionUnavailable}, "hello_rejected", true, true},
		{"leg unavailable", &helloRejectedError{reason: helloRejectLegUnavailable}, "hello_rejected", true, true},
		{"replay timeout", errLegStalled, "replay_timeout", true, false},
		{"dial timeout", errors.New("dial tcp: i/o timeout"), "timeout", true, false},
		{"transport", errors.New("connection reset by peer"), "transport_error", false, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			category, transient, harmless := classifyStatusError(test.err)
			if category != test.category || transient != test.transient || harmless != test.harmless {
				t.Fatalf("classifyStatusError(%v) = %q, transient=%v, harmless=%v", test.err, category, transient, harmless)
			}
		})
	}
}

func TestOutboundStatusIncludesUDPInLogical(t *testing.T) {
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	now := time.Now()
	status.buildDocument(now)
	status.countUDPTX(1500)
	status.countUDPRX(3000)

	document := status.buildDocument(now.Add(time.Second))
	logical := document.Node.Logical
	if logical.Current.TXBytesPS != 1500 || logical.Current.RXBytesPS != 3000 {
		t.Fatalf("unexpected logical UDP rate: %+v", logical.Current)
	}
	if logical.Cumulative.TXBytes != 1500 || logical.Cumulative.RXBytes != 3000 {
		t.Fatalf("unexpected logical UDP cumulative traffic: %+v", logical.Cumulative)
	}
	if logical.State != "small" {
		t.Fatalf("UDP activity did not update the state: %s", logical.State)
	}
	status.countRecoveryUDP(1, false, 700, true)
	if status.udpSnapshot().TXBytes != 1500 || status.udpLegCounters[1].copyTX.Load() != 700 || status.udpLegCounters[1].txBytes.Load() != 700 {
		t.Fatal("a UDP duplicate counts on its leg only")
	}
}

func TestOutboundStatusCountsLegDataAndWire(t *testing.T) {
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	now := time.Now()
	status.buildDocument(now)

	// Every byte through a counted child connection is wire traffic.
	a, b := net.Pipe()
	defer b.Close()
	conn := status.countLeg(1, a)
	defer conn.Close()
	go func() {
		buffer := make([]byte, 100)
		_, _ = io.ReadFull(b, buffer)
		_, _ = b.Write(make([]byte, 40))
	}()
	if _, err := conn.Write(make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(conn, make([]byte, 40)); err != nil {
		t.Fatal(err)
	}
	if upstream, ok := conn.(interface{ Upstream() any }); !ok || upstream.Upstream() != a {
		t.Fatal("the counted connection hides its child")
	}
	// TCP data sent as datagrams is application data of the leg.
	status.countDatagramData(1, false, 1000)
	status.countDatagramData(1, true, 3000)

	document := status.buildDocument(now.Add(time.Second))
	leg := document.Node.Legs[1]
	if leg.WireCumulative != (statusTraffic{TXBytes: 100, RXBytes: 40}) {
		t.Fatalf("unexpected wire traffic: %+v", leg.WireCumulative)
	}
	if leg.Cumulative != (statusTraffic{TXBytes: 1000, RXBytes: 3000}) || leg.Current.TXBytesPS != 1000 || leg.Current.RXBytesPS != 3000 {
		t.Fatalf("datagram data missing from the leg's data: %+v %+v", leg.Cumulative, leg.Current)
	}
	if other := document.Node.Legs[0]; other.WireCumulative != (statusTraffic{}) || other.Cumulative != (statusTraffic{}) {
		t.Fatalf("traffic counted on the wrong leg: %+v", other)
	}
	if status.countLeg(maxLegs, a) != a || (*outboundStatus)(nil).countLeg(0, a) != a {
		t.Fatal("countLeg wraps without a status or leg")
	}
}

func TestConnectionCoreConfigAttributesPreferredFailureToLeg0(t *testing.T) {
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     testCoreConfig(),
	})
	outbound := &Outbound{status: status}
	var id [16]byte
	id[0] = 0x42
	cfg := outbound.connectionCoreConfig(context.Background(), M.ParseSocksaddr("1.1.1.1:443"), id)
	cfg.OnLegFailure(0, legFailureHandshake, io.EOF)

	document := status.buildDocument(time.Now())
	if document.Node.Legs[0].ErrorCount != 1 || document.Node.Legs[0].LastErrorStage != "handshake_response" {
		t.Fatalf("preferred failure missing from leg0: %+v", document.Node.Legs[0])
	}
	if document.Node.Legs[1].ErrorCount != 0 {
		t.Fatalf("preferred failure was incorrectly attributed to leg1: %+v", document.Node.Legs[1])
	}
}

func TestSenderStatusCodecRoundTrip(t *testing.T) {
	status := senderStatus{
		DataMode: 3, SendBufferLimit: 1, ReceiveWindowLimit: 2,
		LegDeliveryRate: [maxLegs]uint64{3, 4}, LegDeliveryRTT: [maxLegs]uint64{5, 6}, LegMinimumRTT: [maxLegs]uint64{7, 8},
		LegPipeline: [maxLegs]uint64{9, 10}, LegOutstanding: [maxLegs]uint64{11, 12},
		UnsentLimit: 13, HistoryLimit: 14, OpportunisticEvents: 15, TailEvents: 16, TailBytes: 17,
		Sequence: 18, Flags: senderStatusFlagActive | senderStatusFlagLeg1Present, LogicalTX: 19, LegCopyTX: [maxLegs]uint64{46, 47}, BulkEntries: 48, BulkExits: 49,
		LegTX: [maxLegs]uint64{20, 21}, LegTXFrames: [maxLegs]uint64{22, 23}, LegBacklog: [maxLegs]uint64{24, 25},
		LegWriting: [maxLegs]uint64{26, 27}, LegWriteBlockedNanos: [maxLegs]uint64{28, 29}, LegPeakBacklog: [maxLegs]uint64{30, 31},
		SendBufferBytes: 32, ReplayPeakBytes: 33, FallbackBytes: 34, FallbackFrames: 35, FallbackEvents: 36,
		ReplayTimeouts: 37, BackpressureEvents: 38, BackpressureNanos: 39, MemoryUsed: 40, MemoryPeakUsed: 41,
		MemoryPressureEvents: 42, MemoryBackpressureEvents: 43, LegFailures: [maxLegs]uint64{44, 45},
		LastFailureLeg: 1, LastFailureStage: 2,
	}
	a, b := net.Pipe()
	go func() { defer a.Close(); _ = writeSenderStatus(a, status) }()
	var typ [1]byte
	if _, err := io.ReadFull(b, typ[:]); err != nil || typ[0] != frameTypeSenderStatus {
		t.Fatal("sender status frame type", err)
	}
	got, err := readSenderStatus(b)
	b.Close()
	if err != nil {
		t.Fatal(err)
	}
	if got != status {
		t.Fatalf("round trip mismatch:\n got %+v\nwant %+v", got, status)
	}
}

// A connection keeps its delivery estimate while idle. The node's remote
// scheduler estimate sums only connections sending on the leg, not the stale
// estimates of idle keep-alive connections.
func TestRemoteDeliveryEstimateCountsSendingConnections(t *testing.T) {
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{cfg: testCoreConfig()})
	now := time.Now()
	report := func(core *mpCore, sequence uint64, at time.Duration, tx, outstanding, rate uint64, rtt time.Duration) {
		core.handlePeerSenderStatus(senderStatus{
			Sequence: sequence, LegTX: [maxLegs]uint64{tx, tx}, LegOutstanding: [maxLegs]uint64{outstanding, outstanding},
			LegDeliveryRate: [maxLegs]uint64{rate, rate}, LegDeliveryRTT: [maxLegs]uint64{uint64(rtt), uint64(rtt)}, LegMinimumRTT: [maxLegs]uint64{uint64(rtt), uint64(rtt)},
		}, now.Add(at))
	}
	sessions := make([]*mpCore, 3)
	for index := range sessions {
		core, appConn := newCore(context.Background(), testCoreConfig())
		t.Cleanup(func() { appConn.Close(); core.Close() })
		status.addSession([16]byte{byte(index + 1)}, "example.com:443", core)
		sessions[index] = core
	}
	// Sending: its bytes advanced a second ago.
	report(sessions[0], 1, -2*time.Second, 100, 0, 1000, 40*time.Millisecond)
	report(sessions[0], 2, -time.Second, 200, 0, 1000, 40*time.Millisecond)
	// Idle: its last estimate predates ten seconds without bytes.
	report(sessions[1], 1, -10*time.Second, 50, 0, 900000, 800*time.Millisecond)
	report(sessions[1], 2, -time.Second, 50, 0, 900000, 800*time.Millisecond)
	// Stalled: no new bytes, but data are still in flight on the leg.
	report(sessions[2], 1, -10*time.Second, 70, 7, 500, 20*time.Millisecond)
	report(sessions[2], 2, -time.Second, 70, 7, 500, 20*time.Millisecond)
	for _, leg := range status.buildDocument(now).Node.Legs {
		if leg.RemoteDeliveryRate != 1500 || leg.RemoteDeliveryRTT != 40 || leg.RemoteMinimumRTT != 20 {
			t.Fatalf("leg%d estimate rate=%d rtt=%d min=%d, want 1500/40/20", leg.ID, leg.RemoteDeliveryRate, leg.RemoteDeliveryRTT, leg.RemoteMinimumRTT)
		}
	}
}

// A leg keeps showing its latest visible event. Harmless events and those an
// endpoint caused arrive constantly from short connections; they are counted
// (endpoint ones are not) but never replace a visible event.
func TestLegErrorKeepsVisibleEvent(t *testing.T) {
	status := newOutboundStatus(filepath.Join(t.TempDir(), "status.json"), outboundStatusConfig{legTags: [maxLegs]string{"leg0", "leg1"}, cfg: testCoreConfig()})
	now := time.Now()
	record := func(at time.Duration, err error) {
		status.recordLegError(1, "secondary_handshake", "example.com:443", "1", 0, err, now.Add(at))
	}
	leg := func() statusLeg { return status.buildDocument(now.Add(time.Minute)).Node.Legs[1] }
	endpoint := &sourcedLegError{error: context.Canceled, source: closeSourceLocalEndpoint}
	record(0, endpoint)
	if got := leg(); got.LastErrorSource != "local_endpoint" || got.ErrorCount != 0 {
		t.Fatalf("hidden event with nothing to keep: %+v", got)
	}
	record(time.Second, context.DeadlineExceeded)
	record(2*time.Second, endpoint)
	record(3*time.Second, io.EOF)
	if got := leg(); got.LastError != context.DeadlineExceeded.Error() || got.LastErrorHarmless || got.ErrorCount != 2 ||
		got.LastErrorAt != now.Add(time.Second).Format(time.RFC3339Nano) {
		t.Fatalf("visible event was replaced or miscounted: error=%q harmless=%v count=%d at=%s", got.LastError, got.LastErrorHarmless, got.ErrorCount, got.LastErrorAt)
	}
	record(4*time.Second, errors.New("invalid multipath data mapping"))
	if got := leg(); got.LastError != "invalid multipath data mapping" || got.ErrorCount != 3 {
		t.Fatalf("a newer visible event did not replace the old one: %+v", got)
	}
}

// A sender status carries every leg with data, and
// stays short when only two legs have any.
func TestSenderStatusCodecCarriesExtraLegs(t *testing.T) {
	for _, legs := range []int{2, maxLegs} {
		var status senderStatus
		status.Sequence = 7
		for id := 0; id < legs; id++ {
			status.LegTX[id], status.LegOutstanding[id], status.LegFailures[id] = uint64(100+id), uint64(10+id), uint64(id+1)
		}
		encoded := encodeSenderStatus(status)
		if len(encoded) != senderStatusSize(legs) {
			t.Fatalf("legs=%d: %d bytes, want %d", legs, len(encoded), senderStatusSize(legs))
		}
		got, err := decodeSenderStatus(encoded)
		if err != nil || got != status {
			t.Fatalf("legs=%d: round trip %v\n got %+v\nwant %+v", legs, err, got, status)
		}
	}
}

func TestInboundDirtySenderStatusAndTopFlows(t *testing.T) {
	budget := newMemoryBudget(64<<20, false)
	in := &Inbound{
		cfg:        coreConfig{Memory: budget},
		sessions:   make(map[[16]byte]*serverSession),
		statusWake: make(chan struct{}, 1),
	}
	makePair := func(key byte) (*mpCore, *mpCore) {
		clientCfg := testCoreConfig()
		clientCfg.Memory = budget
		serverCfg := testCoreConfig()
		serverCfg.Memory = budget
		serverCfg.SendStatus = true
		serverCfg.OnStatusEvent = in.wakeSenderStatus
		left, leftApp := newCore(context.Background(), clientCfg)
		right, rightApp := newCore(context.Background(), serverCfg)
		t.Cleanup(func() {
			leftApp.Close()
			rightApp.Close()
			left.Close()
			right.Close()
		})
		for id := uint8(0); id < 2; id++ {
			a, b := net.Pipe()
			connectTestLeg(t, left, right, id, a, b)
		}
		var sid [16]byte
		sid[0] = key
		in.sessions[sid] = &serverSession{id: sid, core: right, appConn: rightApp, requestStatus: true}
		return left, right
	}

	c1, s1 := makePair(1)
	c2, _ := makePair(2)
	now := time.Now()
	in.sendSenderStatus(now, false)
	waitForStatus(t, func() bool {
		return c1.peerSenderStatusSnapshot().status.Sequence == 1 && c2.peerSenderStatusSnapshot().status.Sequence == 1
	})

	// Failing a leg on s1 marks only s1 dirty; dirty-only push leaves s2 quiet.
	s1.legFailed(s1.getLeg(1), legFailureReadData, io.ErrUnexpectedEOF)
	in.sendSenderStatus(now.Add(100*time.Millisecond), true)
	waitForStatus(t, func() bool {
		return c1.peerSenderStatusSnapshot().status.Sequence == 2
	})
	if got := c1.peerSenderStatusSnapshot().status; got.LegFailures[1] != 1 {
		t.Fatalf("dirty session failure count missing: %+v", got)
	}
	if seq := c2.peerSenderStatusSnapshot().status.Sequence; seq != 1 {
		t.Fatalf("unrelated idle session received forced SenderStatus: seq=%d", seq)
	}

	// Outbound status computes pipeline details for the Top 10 active flows.
	status := newOutboundStatus("", outboundStatusConfig{
		legTags: [maxLegs]string{"leg0", "leg1"},
		cfg:     coreConfig{Memory: budget, FrameSize: 16384, SendBufferBytes: maxReplayBytes, ReceiveWindowBytes: maxReorderBytes},
	})
	for idx := range statusTopFlowCount + 4 {
		cfg := testCoreConfig()
		cfg.Memory = budget
		core, app := newCore(context.Background(), cfg)
		t.Cleanup(func() { app.Close(); core.Close() })
		var sid [16]byte
		sid[0] = byte(idx + 10)
		status.addSession(sid, "example.com:443", core)
	}
	status.buildDocument(now)
	status.access.Lock()
	for _, sess := range status.sessions {
		rate := uint64(sess.id[1]+1) * 4096
		sess.core.ingressBytes.Add(rate)
		sess.core.legCounters[0].txBytes.Add(rate)
	}
	status.access.Unlock()
	doc := status.buildDocument(now.Add(time.Second))
	if len(doc.Node.Logical.TopFlows) != statusTopFlowCount {
		t.Fatalf("TopFlows = %d, want %d", len(doc.Node.Logical.TopFlows), statusTopFlowCount)
	}
	for idx, flow := range doc.Node.Logical.TopFlows {
		if flow.Send.HistoryLimitBytes == 0 || flow.Receive.WindowBytes == 0 {
			t.Fatalf("TopFlows[%d] pipeline not populated: send=%+v recv=%+v", idx, flow.Send, flow.Receive)
		}
		if idx > 0 && flowLegRate(doc.Node.Logical.TopFlows[idx-1]) < flowLegRate(flow) {
			t.Fatal("TopFlows not sorted descending by leg rate")
		}
	}
}
