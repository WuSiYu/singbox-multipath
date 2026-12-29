package multipath

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/sagernet/sing-box/log"
	"github.com/sagernet/sing-box/option"
	"github.com/sagernet/sing/common/json"
)

func testPolicyOutbound(t *testing.T, data string, logger log.ContextLogger) (*Outbound, error) {
	t.Helper()
	var o option.MultipathOutboundOptions
	decoder := json.NewDecoder(strings.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&o); err != nil {
		return nil, err
	}
	encoded, err := json.Marshal(o)
	if err != nil {
		return nil, err
	}
	o = option.MultipathOutboundOptions{}
	if err = json.Unmarshal(encoded, &o); err != nil {
		return nil, err
	}
	if o.Legs == nil {
		o.Legs = []option.MultipathLegOptions{{Outbound: "leg0"}, {Outbound: "leg1"}}
	}
	o.Server, o.ServerPort = "127.0.0.1", 39000
	v, err := NewOutbound(context.Background(), nil, logger, "out", o)
	if err != nil {
		return nil, err
	}
	return v.(*Outbound), nil
}

func TestOptionsLegModes(t *testing.T) {
	o, err := testPolicyOutbound(t, `{"legs":[{"outbound":"a"},{"outbound":"b","upload":"small","download":"all"},{"outbound":"c","upload":"backup","download":"backup"}],
 "small_flow_mbps":8,"bulk_fallback":true,"memory_limit":"512MB","frame_size":"16KB","queue_frames":32,"send_buffer_bytes":"4MB","receive_window_bytes":"8MB","path_stall_timeout_min":"300ms"}`, log.NewNOPFactory().Logger())
	if err != nil {
		t.Fatal(err)
	}
	if o.tags[0] != "a" || o.tags[2] != "c" {
		t.Fatalf("legs reordered: %v", o.tags)
	}
	up, down := o.policy.Upload, o.policy.Download
	if up.FullMask != 1 || up.SmallMask != 2 || down.FullMask != 3 || down.SmallMask != 0 {
		t.Fatalf("modes: %+v %+v", up, down)
	}
	if !o.backupOnly(2) || o.backupOnly(1) {
		t.Fatal("leg2 is a backup in both directions")
	}
	if up.SmallBytesPS != 1_000_000 || !up.BulkFallback || down.SmallBytesPS != 1_000_000 || !down.BulkFallback {
		t.Fatalf("small flow rate: %+v", up)
	}
	remote, err := configForPolicy(newMemoryBudget(64<<20, false), o.cfg.FrameSize, o.policy.Download, o.policy.Upload)
	if err != nil {
		t.Fatal(err)
	}
	if o.cfg.FrameSize != 16<<10 || o.cfg.QueueFrames != 32 || o.cfg.SendBufferBytes != 4<<20 || o.cfg.ReceiveWindowBytes != 8<<20 || o.cfg.FullMask != 1 || o.cfg.SmallMask != 2 || o.cfg.PeerMask != 3 {
		t.Fatalf("client: %+v", o.cfg)
	}
	if remote.FullMask != 3 || remote.PeerMask != 3 || remote.SendBufferBytes != 4<<20 || remote.PathStallTimeoutMin != 300*time.Millisecond {
		t.Fatalf("server: %+v", remote)
	}
	if order := o.createOrder(); !bytes.Equal(order, []byte{0, 1, 2}) {
		t.Fatalf("create order %v", order)
	}
}

func TestOptionsDefaults(t *testing.T) {
	o, err := testPolicyOutbound(t, `{"memory_limit":"512MB"}`, log.NewNOPFactory().Logger())
	if err != nil {
		t.Fatal(err)
	}
	if o.policy.Upload.SmallBytesPS != defaultSmallFlowMbps*1_000_000/8 || o.policy.Upload.BulkFallback || o.cfg.FrameSize != 32<<10 || !o.tcpFastOpen {
		t.Fatalf("defaults: %+v", o.policy.Upload)
	}
	if o.policy.Upload.FullMask != 3 || o.policy.Download.FullMask != 3 {
		t.Fatal("legs default to all flows")
	}
	if o.cfg.SendBufferBytes != maxReplayBytes || o.cfg.ReceiveWindowBytes != maxReorderBytes {
		t.Fatal("automatic limits are not the protocol ceilings")
	}
	zero, err := testPolicyOutbound(t, `{"small_flow_mbps":0}`, log.NewNOPFactory().Logger())
	if err != nil || zero.cfg.SmallRate != 0 {
		t.Fatalf("explicit zero: %v", err)
	}
	dgDefaultFEC, err := testPolicyOutbound(t, `{"small_flow_datagrams":true}`, log.NewNOPFactory().Logger())
	if err != nil || !dgDefaultFEC.cfg.DatagramData || !dgDefaultFEC.cfg.DatagramFEC || !dgDefaultFEC.cfg.PeerDatagramFEC {
		t.Fatalf("small_flow_datagrams without explicit small_flow_fec must enable FEC by default: %+v %v", dgDefaultFEC, err)
	}
	dgPure, err := testPolicyOutbound(t, `{"small_flow_datagrams":true,"small_flow_fec":false}`, log.NewNOPFactory().Logger())
	if err != nil || !dgPure.cfg.DatagramData || dgPure.cfg.DatagramFEC || dgPure.cfg.PeerDatagramFEC {
		t.Fatalf("explicit small_flow_fec:false must keep pure datagram mode: %+v %v", dgPure, err)
	}
	dgOffExplicitFalse, err := testPolicyOutbound(t, `{"small_flow_fec":false}`, log.NewNOPFactory().Logger())
	if err != nil || dgOffExplicitFalse.cfg.DatagramData || dgOffExplicitFalse.cfg.DatagramFEC {
		t.Fatalf("small_flow_fec:false with datagrams off must succeed: %+v %v", dgOffExplicitFalse, err)
	}
	if _, err := testPolicyOutbound(t, `{"small_flow_fec":true}`, log.NewNOPFactory().Logger()); err == nil {
		t.Fatal("small_flow_fec:true without small_flow_datagrams must fail")
	}
}

func TestOptionsInvalid(t *testing.T) {
	for _, data := range []string{
		`{"unknown":true}`, `{"frame_size":512}`, `{"queue_frames":1}`,
		`{"receive_window_bytes":"1KB"}`, `{"path_stall_timeout_min":"1ms"}`,
		`{"legs":[{"outbound":"a"}]}`,
		`{"legs":[{"outbound":"a"},{"outbound":"a"}]}`,
		`{"legs":[{"outbound":"a"},{"outbound":"b"},{"outbound":"c"},{"outbound":"d"}]}`,
		`{"legs":[{"outbound":"a","upload":"fast"},{"outbound":"b"}]}`,
		`{"legs":[{"outbound":"a","upload":"small"},{"outbound":"b","upload":"backup"}]}`,
		`{"legs":[{"outbound":"a","download":"backup"},{"outbound":"b","download":"backup"}]}`,
		`{"legs":[{"outbound":""},{"outbound":"b"}]}`,
	} {
		if _, err := testPolicyOutbound(t, data, log.NewNOPFactory().Logger()); err == nil {
			t.Fatalf("invalid config accepted: %s", data)
		}
	}
}

func TestOptionsReplacedFieldsRejected(t *testing.T) {
	for _, field := range []string{`"outbounds":["a","b"]`, `"preferred":"a"`, `"udp_outbound":"a"`, `"saving_outbounds":["b"]`,
		`"udp_redundancy_mbps":4`, `"failover_enabled":true`, `"upload":{}`, `"download":{"queue_frames":64}`} {
		_, err := testPolicyOutbound(t, `{`+field+`}`, log.NewNOPFactory().Logger())
		if err == nil || !strings.Contains(err.Error(), "protocol v16") {
			t.Fatalf("%s: %v", field, err)
		}
	}
}

func TestInboundObsoleteFieldsWarn(t *testing.T) {
	for _, name := range []string{"aggregation_enabled", "activation_window", "chunk_size", "queue_frames", "bandwidth_mbps"} {
		data := `{"memory_limit":"512MB","` + name + `":true}`
		var output bytes.Buffer
		factory, err := log.New(log.Options{Context: context.Background(), Options: option.LogOptions{Level: "warn", DisableColor: true}, DefaultWriter: &output})
		if err != nil {
			t.Fatal(err)
		}
		var options option.MultipathInboundOptions
		decoder := json.NewDecoder(strings.NewReader(data))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&options); err != nil {
			t.Fatal(err)
		}
		in, err := NewInbound(context.Background(), nil, factory.NewLogger("test"), "in", options)
		if err != nil {
			t.Fatal(err)
		}
		if in.(*Inbound).cfg.Memory.limit != 512<<20 {
			t.Fatal("budget changed")
		}
		if err := factory.Start(); err != nil {
			t.Fatal(err)
		}
		if strings.Count(output.String(), "obsolete server field "+name+" is ignored") != 1 {
			t.Fatalf("missing warning: %s", output.String())
		}
		factory.Close()
	}
}
