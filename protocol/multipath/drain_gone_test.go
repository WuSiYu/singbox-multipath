package multipath

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// The receive half is complete (all data and DATA_FIN arrived and were
// acknowledged), the application has not read it yet, and the peer's
// session close frame is lost with the legs. The session then ends through
// a fallback path, which keeps the complete buffered data readable.
func completeReceiveCore(t *testing.T) (*mpCore, net.Conn, []byte) {
	cfg := testCoreConfig()
	core, app := newCore(context.Background(), cfg)
	a, b := net.Pipe()
	if _, err := core.addLeg(0, a, nil); err != nil {
		t.Fatal(err)
	}
	go io.Copy(io.Discard, b)
	want := auditStream(7, 3*1024)
	for i := 0; i < 3; i++ {
		if err := writeWireFrame(b, wireFrame{typ: frameTypeData, seq: uint64(i) * 1024, generation: 1, pathSeq: uint64(i) * 1024, data: want[i*1024 : (i+1)*1024]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writeWireFrame(b, wireFrame{typ: frameTypeFIN, seq: 3 * 1024}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for !core.receiveComplete() {
		if time.Now().After(deadline) {
			t.Fatal("receive half did not complete")
		}
		time.Sleep(time.Millisecond)
	}
	// Path failure: the only leg dies before any session close arrives.
	b.Close()
	for len(core.availableLegs()) != 0 {
		time.Sleep(time.Millisecond)
	}
	return core, app, want
}

func readCompleteReceive(t *testing.T, app net.Conn, want []byte) {
	_ = app.SetReadDeadline(time.Now().Add(2 * time.Second))
	got, err := io.ReadAll(app)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("complete receive half lost: read %d of %d bytes, err=%v", len(got), len(want), err)
	}
}

// Baseline: the close frame's own path keeps the data readable.
func TestDrainAfterSessionCloseFrame(t *testing.T) {
	core, app, want := completeReceiveCore(t)
	defer core.Close()
	core.peerSessionClosed(&sessionCloseError{})
	readCompleteReceive(t, app, want)
}

// Client: the rejoin is refused because the server already ended the session
// (recovery_tcp.go maintainLeg).
func TestDrainAfterRejoinRefused(t *testing.T) {
	core, app, want := completeReceiveCore(t)
	defer core.Close()
	core.peerSessionGone(&helloRejectedError{reason: helloRejectSessionUnavailable}, 0)
	readCompleteReceive(t, app, want)
}

// Server: the client reports the session gone on the control channel
// (recovery_sessions.go releaseAbsentSessions).
func TestDrainAfterOwnershipGone(t *testing.T) {
	core, app, want := completeReceiveCore(t)
	defer core.Close()
	core.peerSessionGone(net.ErrClosed, frameTypeSessionClose)
	readCompleteReceive(t, app, want)
}
