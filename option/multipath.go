package option

import (
	"github.com/sagernet/sing/common/byteformats"
	"github.com/sagernet/sing/common/json"
	"github.com/sagernet/sing/common/json/badoption"
)

// MultipathLegOptions is one leg of a multipath outbound. Legs are equal:
// none is preferred. Upload and Download set what the leg carries in that
// direction (client perspective): "all" (default) carries small flows,
// which every such leg carries a copy of, and bulk flows, which are
// aggregated over these legs; "small" carries copies of small flows only;
// "backup" carries data only while no other leg can.
type MultipathLegOptions struct {
	Outbound string `json:"outbound"`
	Upload   string `json:"upload,omitempty"`
	Download string `json:"download,omitempty"`
}

// Parsing tombstones, never aliases. Any valid old JSON value is warned about
// and ignored, without type validation or participation in the effective policy.
type MultipathDeprecatedNames struct {
	DeprecatedChunkSize         json.RawMessage `json:"chunk_size,omitempty"`
	DeprecatedMaxReorderFrames  json.RawMessage `json:"max_reorder_frames,omitempty"`
	DeprecatedMaxReorderBytes   json.RawMessage `json:"max_reorder_bytes,omitempty"`
	DeprecatedLeg1ReplayBytes   json.RawMessage `json:"leg1_replay_bytes,omitempty"`
	DeprecatedLeg1ReplayTimeout json.RawMessage `json:"leg1_replay_timeout,omitempty"`
	DeprecatedBandwidthMbps     json.RawMessage `json:"bandwidth_mbps,omitempty"`
}

type MultipathDeprecatedFlatOptions struct {
	MultipathDeprecatedNames
	DeprecatedAggregationEnabled          json.RawMessage `json:"aggregation_enabled,omitempty"`
	DeprecatedActivationOnQueue           json.RawMessage `json:"activation_on_queue,omitempty"`
	DeprecatedActivationThresholdMbps     json.RawMessage `json:"activation_threshold_mbps,omitempty"`
	DeprecatedActivationAfterBytes        json.RawMessage `json:"activation_after_bytes,omitempty"`
	DeprecatedActivationAfterBytesMinMbps json.RawMessage `json:"activation_after_bytes_min_mbps,omitempty"`
	DeprecatedActivationWindow            json.RawMessage `json:"activation_window,omitempty"`
	DeprecatedQueueFrames                 json.RawMessage `json:"queue_frames,omitempty"`
}

// MultipathReplacedOptions are client fields of protocol v15 and earlier.
// Their presence is an error naming the replacement, not a silent change.
type MultipathReplacedOptions struct {
	ReplacedOutbounds         json.RawMessage `json:"outbounds,omitempty"`
	ReplacedPreferred         json.RawMessage `json:"preferred,omitempty"`
	ReplacedUDPOutbound       json.RawMessage `json:"udp_outbound,omitempty"`
	ReplacedSavingOutbounds   json.RawMessage `json:"saving_outbounds,omitempty"`
	ReplacedUDPRedundancyMbps json.RawMessage `json:"udp_redundancy_mbps,omitempty"`
	ReplacedFailoverEnabled   json.RawMessage `json:"failover_enabled,omitempty"`
	ReplacedUpload            json.RawMessage `json:"upload,omitempty"`
	ReplacedDownload          json.RawMessage `json:"download,omitempty"`
}

type MultipathOutboundOptions struct {
	Legs       []MultipathLegOptions `json:"legs"`
	Server     string                `json:"server"`
	ServerPort uint16                `json:"server_port"`
	PSK        string                `json:"psk,omitempty"`
	// SmallFlowMbps is the rate below which a flow (per direction, TCP
	// connection or UDP association) is small and every leg that carries
	// small flows sends a copy of it. Faster flows are bulk. Omitted means
	// 24; zero makes every flow bulk.
	SmallFlowMbps *uint32 `json:"small_flow_mbps,omitempty"`
	// BulkFallback lets a bulk flow become small again once it has stayed
	// well below SmallFlowMbps for a while.
	BulkFallback bool `json:"bulk_fallback,omitempty"`
	// SmallFlowDatagrams (experimental) sends small flows' TCP data, and
	// the feedback of every TCP connection, as datagrams over the UDP of
	// each leg whose outbound relays it natively (Hysteria2, TUIC,
	// WireGuard) instead of on that leg's stream, and resends what is lost
	// itself, so that a packet lost on a leg no longer holds back the data
	// behind it. Legs without native UDP keep their copies.
	SmallFlowDatagrams bool `json:"small_flow_datagrams,omitempty"`
	// SmallFlowFEC (experimental, with SmallFlowDatagrams; enabled by default
	// when SmallFlowDatagrams is true) sends those datagrams on the fastest
	// leg only and adds Reed-Solomon parity on every leg, sized to its
	// measured loss, so that most losses need no resend.
	SmallFlowFEC *bool `json:"small_flow_fec,omitempty"`
	TCPFastOpen  *bool `json:"tcp_fast_open,omitempty"`

	FailoverTimeout     badoption.Duration       `json:"failover_timeout,omitempty"`
	FailbackDelay       badoption.Duration       `json:"failback_delay,omitempty"`
	FrameSize           *byteformats.MemoryBytes `json:"frame_size,omitempty"`
	MemoryLimit         *byteformats.MemoryBytes `json:"memory_limit,omitempty"`
	HandshakeTimeout    badoption.Duration       `json:"handshake_timeout,omitempty"`
	QueueFrames         uint32                   `json:"queue_frames,omitempty"`
	SendBufferBytes     *byteformats.MemoryBytes `json:"send_buffer_bytes,omitempty"`
	ReceiveWindowBytes  *byteformats.MemoryBytes `json:"receive_window_bytes,omitempty"`
	PathStallTimeoutMin badoption.Duration       `json:"path_stall_timeout_min,omitempty"`
	StatusFile          string                   `json:"status_file,omitempty"`
	MultipathReplacedOptions
}

type MultipathInboundOptions struct {
	ListenOptions
	MemoryLimit      *byteformats.MemoryBytes                 `json:"memory_limit,omitempty"`
	HandshakeTimeout badoption.Duration                       `json:"handshake_timeout,omitempty"`
	PSK              string                                   `json:"psk,omitempty"`
	AllowedIPs       badoption.Listable[badoption.Prefixable] `json:"allowed_ips,omitempty"`
	MultipathDeprecatedFlatOptions
}
