package multipath

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sagernet/sing-box/adapter"
	L "github.com/sagernet/sing/common/logger"
)

func TestCoreCloseWritesSessionCloseOnEveryLeg(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	t.Cleanup(func() { appConn.Close() })
	peers := make([]net.Conn, 0, 2)
	for legID := uint8(0); legID < 2; legID++ {
		coreConn, peerConn := net.Pipe()
		if _, err := core.addLeg(legID, coreConn, nil); err != nil {
			t.Fatal(err)
		}
		peers = append(peers, peerConn)
		t.Cleanup(func() { peerConn.Close() })
	}

	startedAt := time.Now()
	if err := core.Close(); err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(startedAt); elapsed > 100*time.Millisecond {
		t.Fatalf("logical close waited for physical leg drain: %s", elapsed)
	}
	for legID, peerConn := range peers {
		if err := peerConn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		var frameType [1]byte
		if _, err := io.ReadFull(peerConn, frameType[:]); err != nil {
			t.Fatalf("leg%d did not receive session-close: %v", legID, err)
		}
		if legID == 0 && frameType[0] == frameTypeWindow {
			if _, err := readFlow(peerConn); err != nil {
				t.Fatal(err)
			}
			if _, err := io.ReadFull(peerConn, frameType[:]); err != nil {
				t.Fatal(err)
			}
		}
		if frameType[0] != frameTypeSessionClose {
			t.Fatalf("leg%d received frame type %d instead of session-close", legID, frameType[0])
		}
		var reason [1]byte
		if _, err := io.ReadFull(peerConn, reason[:]); err != nil || reason[0] != closeReasonShutdown {
			t.Fatalf("leg%d close reason: %v %v", legID, reason, err)
		}
	}
}

// Session close is sent only when the peer terminates, after its DATA_FIN was
// acknowledged on a normal close, so it is ordered by the byte stream and ends
// the session from any leg.
func TestSessionCloseOnAnyLegEndsSession(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	t.Cleanup(func() { core.Close() })
	t.Cleanup(func() { appConn.Close() })
	peers := make([]net.Conn, 0, 2)
	for legID := uint8(0); legID < 2; legID++ {
		coreConn, peerConn := net.Pipe()
		if _, err := core.addLeg(legID, coreConn, nil); err != nil {
			t.Fatal(err)
		}
		peers = append(peers, peerConn)
		t.Cleanup(func() { peerConn.Close() })
	}
	go func() { _, _ = io.Copy(io.Discard, peers[0]) }()
	if err := writeWireFrame(peers[1], wireFrame{typ: frameTypeSessionClose}); err != nil {
		t.Fatal(err)
	}
	select {
	case <-core.Done():
	case <-time.After(time.Second):
		t.Fatal("session close on leg1 was ignored")
	}
}

// A session close that arrives before the peer's FIN truncates the stream.
// The application still reads an unexpected EOF, now naming the side that
// failed; after a complete stream it reads a plain EOF.
func TestSessionCloseTruncationNamesPeerReason(t *testing.T) {
	for _, test := range []struct {
		server bool
		reason byte
		fin    bool
		want   string
	}{
		{false, closeReasonEndpoint, false, "multipath server closed the session before the end of data: the server's connection to the destination failed"},
		{false, closeReasonTransport, false, "multipath server closed the session before the end of data: multipath transport failure on the server"},
		{false, closeReasonShutdown, false, "multipath server closed the session before the end of data: the server is shutting down"},
		{false, closeReasonUnknown, false, "multipath server closed the session before the end of data"},
		{true, closeReasonEndpoint, false, "multipath client closed the session before the end of data: the client's application connection failed"},
		{false, closeReasonEndpoint, true, ""},
	} {
		cfg := testCoreConfig()
		cfg.Server = test.server
		core, appConn := newCore(context.Background(), cfg)
		coreConn, peerConn := net.Pipe()
		if _, err := core.addLeg(0, coreConn, nil); err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, peerConn) }()
		if test.fin {
			if err := writeWireFrame(peerConn, wireFrame{typ: frameTypeFIN}); err != nil {
				t.Fatal(err)
			}
		}
		if err := writeWireFrame(peerConn, wireFrame{typ: frameTypeSessionClose, closeReason: test.reason}); err != nil {
			t.Fatal(err)
		}
		select {
		case <-core.Done():
		case <-time.After(time.Second):
			t.Fatal("session close was ignored")
		}
		_, err := appConn.Read(make([]byte, 1))
		if test.fin {
			if err != io.EOF {
				t.Fatalf("complete stream read %v, want EOF", err)
			}
		} else if !errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF) || err.Error() != test.want {
			t.Fatalf("server=%v reason=%d: read %q, want unexpected EOF %q", test.server, test.reason, err, test.want)
		}
		appConn.Close()
		peerConn.Close()
		waitCoreRelease(t, core)
	}
}

type warnCountingLogger struct {
	L.ContextLogger
	warnings atomic.Int64
}

func (l *warnCountingLogger) WarnContext(context.Context, ...any) { l.warnings.Add(1) }

// A session that ends closes its legs before it reports done. A leg that
// closes while still attached is that shutdown, not a leg loss: the leg
// manager neither reports it nor spins on it until the session is done.
func TestMaintainLegIgnoresSessionShutdown(t *testing.T) {
	core, appConn := newCore(context.Background(), testCoreConfig())
	t.Cleanup(func() { appConn.Close() })
	for legID := uint8(0); legID < 2; legID++ {
		coreConn, peerConn := net.Pipe()
		if _, err := core.addLeg(legID, coreConn, nil); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { peerConn.Close() })
		go func() { _, _ = io.Copy(io.Discard, peerConn) }()
	}
	logger := &warnCountingLogger{ContextLogger: L.NOP()}
	outbound := &Outbound{
		ctx:              context.Background(),
		logger:           logger,
		tags:             []string{"primary", "secondary"},
		children:         []adapter.Outbound{nil, nil},
		handshakeTimeout: time.Second,
		cfg:              testCoreConfig(),
	}
	var confirmed atomic.Bool
	confirmed.Store(true)
	done := make(chan struct{})
	go func() {
		outbound.maintainLeg(core, [16]byte{1}, 1, "example.com:443", &confirmed, time.Now().Add(time.Second), nil)
		close(done)
	}()
	// Hold open the window between closing the legs and closing done. A
	// redial here would dereference the absent child outbound.
	core.stopWorkerAdmission()
	core.getLeg(1).close(errCoreClosed)
	time.Sleep(20 * time.Millisecond)
	if warnings := logger.warnings.Load(); warnings != 0 {
		t.Fatalf("session shutdown reported as %d leg losses", warnings)
	}
	core.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("leg manager outlived the session")
	}
	waitCoreRelease(t, core)
}

// A confirmed session that the server reports as unavailable has ended there;
// the leg manager closes the local session instead of retrying forever. The
// server's session close, which names why, may trail the rejection over the
// other leg; the application reads that reason when it arrives in time.
func TestMaintainLegEndsSessionClosedByServer(t *testing.T) {
	for _, trailing := range []bool{false, true} {
		core, appConn := newCore(context.Background(), testCoreConfig())
		primaryConn, primaryPeer := net.Pipe()
		if _, err := core.addLeg(0, primaryConn, nil); err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = io.Copy(io.Discard, primaryPeer) }()

		var dialCount atomic.Uint64
		rejected := make(chan struct{})
		secondary := &tfoMatrixChild{
			tag: "secondary",
			dial: func(context.Context) (net.Conn, error) {
				dialCount.Add(1)
				clientConn, serverConn := net.Pipe()
				go func() {
					defer serverConn.Close()
					if _, err := readHello(serverConn); err == nil {
						_ = writeHelloResponse(serverConn, helloResponse{Status: helloStatusRejected, RejectReason: helloRejectSessionUnavailable})
						close(rejected)
					}
				}()
				return clientConn, nil
			},
		}
		outbound := &Outbound{
			ctx:              context.Background(),
			logger:           L.NOP(),
			tags:             []string{"primary", secondary.tag},
			children:         []adapter.Outbound{nil, secondary},
			handshakeTimeout: time.Second,
			cfg:              testCoreConfig(),
		}
		var confirmed atomic.Bool
		confirmed.Store(true)
		done := make(chan struct{})
		go func() {
			outbound.maintainLeg(core, [16]byte{1}, 1, "example.com:443", &confirmed, time.Now().Add(time.Second), nil)
			close(done)
		}()
		<-rejected
		if trailing {
			time.Sleep(50 * time.Millisecond)
			if core.isDone() {
				t.Fatal("rejection ended the session before its trailing close")
			}
			if err := writeWireFrame(primaryPeer, wireFrame{typ: frameTypeSessionClose, closeReason: closeReasonEndpoint}); err != nil {
				t.Fatal(err)
			}
		}
		select {
		case <-done:
		case <-time.After(peerCloseGrace + time.Second):
			t.Fatal("leg manager kept retrying a closed session")
		}
		if !core.isDone() || dialCount.Load() != 1 {
			t.Fatalf("closed session: done=%v dials=%d", core.isDone(), dialCount.Load())
		}
		_, err := appConn.Read(make([]byte, 1))
		if want := "the server's connection to the destination failed"; trailing != strings.Contains(fmt.Sprint(err), want) {
			t.Fatalf("trailing=%v: read %v", trailing, err)
		}
		appConn.Close()
		primaryPeer.Close()
		waitCoreRelease(t, core)
	}
}

// An endpoint that ends a session while its secondary leg is still attaching
// cancels the attach; that is no leg fault and stays hidden. An attach that
// times out on a live session remains a visible, counted event.
func TestSecondaryAttachEndpointAttribution(t *testing.T) {
	for _, endpoint := range []bool{true, false} {
		core, appConn := newCore(context.Background(), testCoreConfig())
		hello := make(chan struct{}, 4)
		secondary := &tfoMatrixChild{
			tag: "secondary",
			dial: func(context.Context) (net.Conn, error) {
				clientConn, serverConn := net.Pipe()
				go func() {
					defer serverConn.Close()
					if _, err := readHello(serverConn); err == nil {
						hello <- struct{}{}
						_, _ = io.Copy(io.Discard, serverConn) // never answers
					}
				}()
				return clientConn, nil
			},
		}
		timeout := time.Minute
		if !endpoint {
			timeout = 50 * time.Millisecond
		}
		outbound := &Outbound{
			ctx:              context.Background(),
			logger:           L.NOP(),
			tags:             []string{"primary", secondary.tag},
			children:         []adapter.Outbound{nil, secondary},
			handshakeTimeout: timeout,
			cfg:              testCoreConfig(),
		}
		status := newOutboundStatus("", outboundStatusConfig{})
		session := status.addSession([16]byte{1}, "example.com:443", core)
		var confirmed atomic.Bool
		confirmed.Store(true)
		done := make(chan struct{})
		go func() {
			outbound.maintainLeg(core, [16]byte{1}, 1, "example.com:443", &confirmed, time.Now().Add(time.Minute), session)
			close(done)
		}()
		legEvent := func() statusErrorEvent {
			status.access.Lock()
			defer status.access.Unlock()
			return status.legErrors[1]
		}
		if endpoint {
			select {
			case <-hello:
			case <-time.After(2 * time.Second):
				t.Fatal("secondary hello was not sent")
			}
			core.noteCloseSource(closeSourceLocalEndpoint)
			core.Close()
			select {
			case <-done:
			case <-time.After(2 * time.Second):
				t.Fatal("leg manager outlived the session")
			}
			if event := legEvent(); event.stage != "secondary_handshake" || event.source != "local_endpoint" || event.count != 0 {
				t.Fatalf("endpoint-ended attach: stage=%q source=%q count=%d (%s)", event.stage, event.source, event.count, event.message)
			}
		} else {
			deadline := time.Now().Add(2 * time.Second)
			for legEvent().count == 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if event := legEvent(); event.stage != "secondary_handshake" || event.source != "unknown" || event.count != 1 {
				t.Fatalf("timed-out attach: stage=%q source=%q count=%d (%s)", event.stage, event.source, event.count, event.message)
			}
			core.Close()
			<-done
		}
		appConn.Close()
		waitCoreRelease(t, core)
	}
}

func TestLegBackoff(t *testing.T) {
	backoff := time.Duration(0)
	var got []time.Duration
	for range 7 {
		backoff = nextLegBackoff(backoff, false)
		got = append(got, backoff)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("backoff %v, want %v", got, want)
		}
	}
	// Failover sessions start quickly (shared health checks gate the
	// attempts) but back off when the server keeps refusing a join.
	backoff, got = 0, nil
	for range 7 {
		backoff = nextLegBackoff(backoff, true)
		got = append(got, backoff)
	}
	want = []time.Duration{250 * time.Millisecond, 500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second, 5 * time.Second, 5 * time.Second}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("failover backoff %v, want %v", got, want)
		}
	}
}

func TestInitialFrameEncoderSupportsSessionClose(t *testing.T) {
	encoded, err := encodeWireFrame(wireFrame{typ: frameTypeSessionClose})
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) != 2 || encoded[0] != frameTypeSessionClose || encoded[1] != closeReasonUnknown {
		t.Fatalf("unexpected encoded session-close frame: %v", encoded)
	}
}
