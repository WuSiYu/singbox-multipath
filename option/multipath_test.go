package option

import (
	"strings"
	"testing"

	"github.com/sagernet/sing/common/byteformats"
	"github.com/sagernet/sing/common/json"
)

// Protocol v16 replaced the client's failover switch, which the outbound
// parses only to name its replacement; the server never had it.
func TestMultipathFailoverClientOnly(t *testing.T) {
	for _, value := range []string{"true", "false"} {
		data := []byte(`{"failover_enabled":` + value + `}`)
		var outbound MultipathOutboundOptions
		if err := json.UnmarshalDisallowUnknownFields(data, &outbound); err != nil {
			t.Fatal(err)
		}
		if string(outbound.ReplacedFailoverEnabled) != value {
			t.Fatalf("replaced field not kept for its error: %s", value)
		}
		var inbound MultipathInboundOptions
		if err := json.UnmarshalDisallowUnknownFields(data, &inbound); err == nil || !strings.Contains(err.Error(), "failover_enabled") {
			t.Fatalf("server must reject the removed field (%s): %v", value, err)
		}
	}
	var inbound MultipathInboundOptions
	if err := json.UnmarshalDisallowUnknownFields([]byte(`{}`), &inbound); err != nil {
		t.Fatal(err)
	}
}

func TestMultipathLegAndByteOptions(t *testing.T) {
	var outbound MultipathOutboundOptions
	if err := json.UnmarshalDisallowUnknownFields([]byte(`{
		"legs": [{"outbound": "leg0"}, {"outbound": "leg1", "upload": "small", "download": "backup"}],
		"server": "127.0.0.1",
		"server_port": 39000,
		"small_flow_mbps": 0,
		"bulk_fallback": true,
		"send_buffer_bytes": "2MB",
		"memory_limit": "64MB"
	}`), &outbound); err != nil {
		t.Fatal(err)
	}
	if len(outbound.Legs) != 2 || outbound.Legs[1].Upload != "small" || outbound.Legs[1].Download != "backup" || outbound.Legs[0].Upload != "" {
		t.Fatalf("unexpected legs: %+v", outbound.Legs)
	}
	if outbound.SmallFlowMbps == nil || *outbound.SmallFlowMbps != 0 || !outbound.BulkFallback {
		t.Fatal("explicit zero small flow rate or fallback lost")
	}
	if outbound.SendBufferBytes.Value() != 2*byteformats.MiByte || outbound.MemoryLimit.Value() != 64*byteformats.MiByte {
		t.Fatalf("unexpected sizes: %d %d", outbound.SendBufferBytes.Value(), outbound.MemoryLimit.Value())
	}
	// Fields removed before v16 are unknown to the client.
	for _, data := range []string{`{"aggregation_enabled": false}`, `{"activation_after_bytes": "2MB"}`, `{"leg0_traffic_saving": true}`} {
		var old MultipathOutboundOptions
		if err := json.UnmarshalDisallowUnknownFields([]byte(data), &old); err == nil {
			t.Fatalf("client accepted a removed field: %s", data)
		}
	}

	var inbound MultipathInboundOptions
	if err := json.Unmarshal([]byte(`{
		"activation_after_bytes": 4096,
		"memory_limit": 8388608
	}`), &inbound); err != nil {
		t.Fatal(err)
	}
	if len(inbound.DeprecatedActivationAfterBytes) == 0 {
		t.Fatalf("missing ignored activation_after_bytes: %s", inbound.DeprecatedActivationAfterBytes)
	}
	if inbound.MemoryLimit.Value() != 8388608 {
		t.Fatalf("unexpected numeric memory_limit: %d", inbound.MemoryLimit.Value())
	}
}
