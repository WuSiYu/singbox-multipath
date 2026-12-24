package multipath

import (
	"context"
	"net"
	"testing"
	"time"
)

// An always-bulk session (small_flow_mbps 0) created with early write: the
// first application Write may come more than one RTO after the leg was
// attached, with nothing that sent the hello before. The leg's response is
// not overdue before its hello left, so the pump still hands it the frame
// that carries the hello.
func earlyFirstWrite(t *testing.T, delay time.Duration) (helloSeen bool, writeErr error) {
	cfg := testCoreConfig() // SmallRate 0: every flow is bulk
	clientCore, clientApp := newCore(context.Background(), cfg)
	defer clientCore.Close()
	clientWire, serverWire := net.Pipe()
	defer serverWire.Close()
	message := helloMessage{Session: [16]byte{9}, FrameSize: uint32(cfg.FrameSize), Destination: "example.com:443"}
	early, err := newClientFastOpenConn(clientWire, message, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	preamble := func(conn net.Conn) error {
		if err := early.waitStarted(); err != nil {
			return err
		}
		if _, err := readHelloResponse(conn); err != nil {
			return err
		}
		return conn.SetDeadline(time.Time{})
	}
	if _, err = clientCore.addLegWithReadPreamble(0, early, nil, preamble); err != nil {
		t.Fatal(err)
	}
	app := &earlyLogicalConn{Conn: clientApp, core: clientCore, primary: early}
	seen := make(chan bool, 1)
	go func() {
		_ = serverWire.SetReadDeadline(time.Now().Add(delay + 3*time.Second))
		_, err := readHello(serverWire)
		seen <- err == nil
		if err == nil {
			_ = serverWire.SetReadDeadline(time.Time{})
			// net.Pipe is synchronous: keep reading while the response is written.
			go func() {
				buffer := make([]byte, 64<<10)
				for {
					if _, err := serverWire.Read(buffer); err != nil {
						return
					}
				}
			}()
			_ = writeHelloResponse(serverWire, helloResponse{Status: helloStatusOK, FrameSize: message.FrameSize, PolicyDigest: message.Policy.digest()})
		}
	}()
	time.Sleep(delay)
	_ = app.SetWriteDeadline(time.Now().Add(2 * time.Second))
	_, writeErr = app.Write([]byte("first request"))
	return <-seen, writeErr
}

func TestEarlyFirstWritePrompt(t *testing.T) {
	if seen, err := earlyFirstWrite(t, 0); !seen || err != nil {
		t.Fatalf("hello seen=%v write err=%v", seen, err)
	}
}

func TestEarlyFirstWriteAfterRTO(t *testing.T) {
	if seen, err := earlyFirstWrite(t, 1200*time.Millisecond); !seen || err != nil {
		t.Fatalf("hello seen=%v write err=%v", seen, err)
	}
}
