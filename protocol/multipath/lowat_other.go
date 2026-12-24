//go:build !linux

package multipath

import "net"

func setLegLowWatermark(net.Conn) {}
