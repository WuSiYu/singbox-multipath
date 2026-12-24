//go:build linux

package multipath

import (
	"io"
	"net"
	"syscall"

	N "github.com/sagernet/sing/common/network"

	"golang.org/x/sys/unix"
)

// setLegLowWatermark bounds the unsent bytes a leg's TCP socket accepts
// (TCP_NOTSENT_LOWAT), when the leg is, or wraps, a kernel TCP socket: the
// server's leg sockets toward the child server, or a TCP child's socket on
// the client. Without it a Write returns as soon as the bytes fit the
// autotuned send buffer, which holds megabytes, so a slow leg reports no
// backpressure: its frame slot stays free and it accepts copies and new
// data it can only deliver seconds later. In-process QUIC children (the
// client's Hysteria2 legs) already block once their congestion window is
// full and are left alone.
func setLegLowWatermark(conn net.Conn) {
	sc, ok := N.CastReader[interface {
		io.Reader
		syscall.Conn
	}](conn)
	if !ok {
		return
	}
	if _, isTCP := sc.(*net.TCPConn); !isTCP {
		if _, isTCPReader := any(sc).(interface{ SetNoDelay(bool) error }); !isTCPReader {
			return
		}
	}
	raw, err := sc.SyscallConn()
	if err != nil {
		return
	}
	_ = raw.Control(func(fd uintptr) {
		_ = unix.SetsockoptInt(int(fd), unix.IPPROTO_TCP, unix.TCP_NOTSENT_LOWAT, legLowWatermark)
	})
}
