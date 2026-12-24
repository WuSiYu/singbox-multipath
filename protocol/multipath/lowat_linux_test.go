//go:build linux

package multipath

import (
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// writeUntilBlocked writes 16 KiB chunks until a write would block, with
// the peer reading nothing, and returns how much it wrote.
func writeUntilBlocked(t *testing.T, lowat bool) int {
	return writeUntilBlockedWrapped(t, lowat, func(conn net.Conn) net.Conn { return conn })
}

func writeUntilBlockedWrapped(t *testing.T, lowat bool, wrap func(net.Conn) net.Conn) int {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	peer, err := net.Dial("tcp", listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	conn, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn = wrap(conn)
	if lowat {
		setLegLowWatermark(conn)
	}
	chunk := make([]byte, 16<<10)
	written := 0
	for written < 64<<20 {
		_ = conn.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
		n, err := conn.Write(chunk)
		written += n
		if err != nil {
			break
		}
	}
	return written
}

// A leg socket stops accepting data once its unsent bytes exceed the low
// watermark, instead of filling an autotuned send buffer.
func TestLegLowWatermarkBoundsUnsent(t *testing.T) {
	plain, bounded := writeUntilBlocked(t, false), writeUntilBlocked(t, true)
	t.Logf("written before blocking: plain %d KiB, with TCP_NOTSENT_LOWAT %d KiB", plain>>10, bounded>>10)
	if bounded >= plain {
		t.Fatalf("the low watermark did not reduce buffering: %d >= %d", bounded, plain)
	}
}

// The status page's byte counter on a leg's child connection leaves the
// socket reachable for the low watermark.
func TestLegLowWatermarkThroughCountedConn(t *testing.T) {
	counter := new(byteCounters)
	wrap := func(conn net.Conn) net.Conn { return &countedConn{Conn: conn, counter: counter} }
	plain, bounded := writeUntilBlockedWrapped(t, false, wrap), writeUntilBlockedWrapped(t, true, wrap)
	if bounded >= plain {
		t.Fatalf("the low watermark did not reach the counted socket: %d >= %d", bounded, plain)
	}
	if counter.tx.Load() != uint64(plain+bounded) {
		t.Fatalf("counted %d bytes, wrote %d", counter.tx.Load(), plain+bounded)
	}
}

// The wrappers a client leg's child connection gets (status counting, early
// write) still let the leg set the low watermark and half-close the socket.
func TestLegWrappersReachSocket(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		for {
			c, err := listener.Accept()
			if err != nil {
				return
			}
			go io.Copy(io.Discard, c)
		}
	}()
	dial := func() *net.TCPConn {
		c, err := net.Dial("tcp", listener.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		return c.(*net.TCPConn)
	}
	hello := helloMessage{FrameSize: 4096, Destination: "example.com:80", Create: true}
	early := func(conn net.Conn) net.Conn {
		c, err := newClientFastOpenConn(conn, hello, time.Now().Add(time.Second))
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	counted := func(conn net.Conn) net.Conn { return &countedConn{Conn: conn, counter: new(byteCounters)} }
	for _, c := range []struct {
		name string
		wrap func(net.Conn) net.Conn
	}{
		{"counted", counted},
		{"early write", early},
		{"early write over counted", func(conn net.Conn) net.Conn { return early(counted(conn)) }},
	} {
		raw := dial()
		conn := c.wrap(raw)
		setLegLowWatermark(conn)
		control, err := raw.SyscallConn()
		if err != nil {
			t.Fatal(err)
		}
		value := 0
		_ = control.Control(func(fd uintptr) {
			value, err = unix.GetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT)
		})
		if err != nil || value != legLowWatermark {
			t.Errorf("%s: low watermark %d, %v", c.name, value, err)
		}
		if err := closeWrite(conn); err != nil {
			t.Errorf("%s: half-close: %v", c.name, err)
		}
	}
}
