package main

import (
	"fmt"
	"testing"

	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing-shadowsocks/shadowaead"
)

func TestMultipathReceiveWindows(t *testing.T) {
	for _, limit := range []uint32{4096, 8192} {
		for _, fastOpen := range []bool{false, true} {
			name := fmt.Sprintf("window=%d/tfo=%t", limit, fastOpen)
			t.Run(name, func(t *testing.T) {
				leg0 := multipathTestLeg{tag: "leg0", kind: multipathTestLegDirect, tfo: fastOpen}
				leg1 := multipathTestLeg{tag: "leg1", kind: multipathTestLegProxy, tfo: fastOpen, proxyPort: otherClientPort}
				options := multipathTFOTestOptions(fastOpen, leg0, leg1, shadowaead.List[0], mkBase64(t, 16))
				// The client selects the window for the receivers of both directions.
				options.Outbounds[len(options.Outbounds)-1].Options.(*option.MultipathOutboundOptions).ReceiveWindowBytes = multipathMemoryBytes(fmt.Sprint(uint64(limit) * 16384))
				startInstance(t, options)
				testTCP(t, clientPort, testPort)
			})
		}
	}
}
