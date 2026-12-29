package multipath

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/sagernet/sing-box/log"
	E "github.com/sagernet/sing/common/exceptions"
)

// legMode is what a leg carries in one direction.
type legMode uint8

const (
	// legModeAll carries a copy of every small flow and a share of bulk
	// flows.
	legModeAll legMode = iota
	// legModeSmall carries copies of small flows only.
	legModeSmall
	// legModeBackup carries data only while no other leg can.
	legModeBackup
)

func parseLegMode(value string) (legMode, error) {
	switch value {
	case "", "all":
		return legModeAll, nil
	case "small":
		return legModeSmall, nil
	case "backup":
		return legModeBackup, nil
	}
	return 0, E.New("invalid multipath leg mode ", value, ": use all, small or backup")
}

func (m legMode) String() string {
	switch m {
	case legModeSmall:
		return "small"
	case legModeBackup:
		return "backup"
	default:
		return "all"
	}
}

// Policies are immutable for a session, including joins and recovery reattaches.
// Zero buffer limits mean automatic on the host actually owning the buffer.
type directionPolicy struct {
	FullMask            uint8 // legs carrying small and bulk flows
	SmallMask           uint8 // legs carrying copies of small flows only; the others are backups
	BulkFallback        bool  // a bulk flow that slowed down becomes small again
	SmallDatagrams      bool  // experimental: small data and feedback also go as datagrams
	DatagramLegs        uint8 // with SmallDatagrams: legs whose child relays UDP natively
	SmallFEC            bool  // with SmallDatagrams: the data datagrams carry FEC parity
	QueueFrames         uint32
	SmallBytesPS        uint64 // below this rate a flow is small; zero makes every flow bulk
	SendBufferBytes     uint64
	ReceiveWindowBytes  uint64
	PathStallTimeoutMin time.Duration
}

// mode is what leg id carries in this direction. Both masks zero means
// every leg carries all flows.
func (p directionPolicy) mode(id uint8) legMode {
	switch {
	case p.FullMask|p.SmallMask == 0 || p.FullMask&(1<<id) != 0:
		return legModeAll
	case p.SmallMask&(1<<id) != 0:
		return legModeSmall
	default:
		return legModeBackup
	}
}

// activeMask is the legs that are not backups.
func (p directionPolicy) activeMask() uint8 {
	if p.FullMask|p.SmallMask == 0 {
		return 1<<maxLegs - 1
	}
	return p.FullMask | p.SmallMask
}

type sessionPolicy struct{ Upload, Download directionPolicy }

const (
	directionPolicySize = 39
	sessionPolicySize   = directionPolicySize * 2
	// defaultSmallFlowMbps is the small flow rate when the option is omitted.
	defaultSmallFlowMbps = 24
)

// normalized fills in the default queue: 256 frames, fewer when that
// would exceed maxQueueBytes at frameSize.
func (p directionPolicy) normalized(frameSize int) directionPolicy {
	if p.QueueFrames == 0 {
		p.QueueFrames = 256
		if frameSize > 0 {
			p.QueueFrames = uint32(min(256, maxQueueBytes/frameSize))
		}
	}
	return p
}

func (p directionPolicy) validate(frameSize int) error {
	p = p.normalized(frameSize)
	if p.QueueFrames < 8 || p.QueueFrames > 4096 || uint64(p.QueueFrames)*uint64(frameSize) > maxQueueBytes {
		return errors.New("invalid queue_frames or queue_frames * frame_size exceeds 64 MiB")
	}
	// Rates originate as uint32 Mbps; validate the same range on the wire.
	if p.SmallBytesPS > uint64(^uint32(0))*1_000_000/8 {
		return errors.New("invalid small_flow_mbps")
	}
	for _, size := range []uint64{p.SendBufferBytes, p.ReceiveWindowBytes} {
		if size != 0 && (size < uint64(frameSize) || size > maxReplayBytes) {
			return errors.New("send_buffer_bytes and receive_window_bytes must be between frame_size and 512 MiB, or zero for automatic")
		}
	}
	if p.FullMask >= 1<<maxLegs || p.SmallMask >= 1<<maxLegs || p.FullMask&p.SmallMask != 0 {
		return errors.New("invalid multipath leg modes")
	}
	if p.FullMask == 0 && p.SmallMask != 0 {
		return errors.New("no leg carries all flows: at least one leg must in each direction")
	}
	if p.PathStallTimeoutMin != 0 && (p.PathStallTimeoutMin < 100*time.Millisecond || p.PathStallTimeoutMin > 5*time.Minute) {
		return errors.New("invalid path_stall_timeout_min")
	}
	if p.SmallFEC && !p.SmallDatagrams {
		return errors.New("small_flow_fec needs small_flow_datagrams")
	}
	return nil
}

func (p sessionPolicy) validate(frameSize int) error {
	if frameSize < 1024 || frameSize > maxFramePayload {
		return errors.New("invalid frame_size")
	}
	if err := p.Upload.validate(frameSize); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	if err := p.Download.validate(frameSize); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	return nil
}

func (p directionPolicy) encode(out []byte) {
	if p.BulkFallback {
		out[0] |= 1
	}
	if p.SmallDatagrams {
		out[0] |= 2
	}
	out[0] |= (p.DatagramLegs & (1<<maxLegs - 1)) << 2
	if p.SmallFEC {
		out[0] |= 0x20
	}
	out[1], out[2] = p.FullMask, p.SmallMask
	binary.BigEndian.PutUint32(out[3:7], p.QueueFrames)
	values := [...]uint64{p.SmallBytesPS, p.SendBufferBytes, p.ReceiveWindowBytes, uint64(p.PathStallTimeoutMin)}
	for i, v := range values {
		binary.BigEndian.PutUint64(out[7+i*8:15+i*8], v)
	}
}

func decodeDirectionPolicy(in []byte) (directionPolicy, error) {
	if in[0]&^byte(0x3f) != 0 {
		return directionPolicy{}, errors.New("invalid multipath policy flags")
	}
	var values [4]uint64
	for i := range values {
		values[i] = binary.BigEndian.Uint64(in[7+i*8 : 15+i*8])
	}
	return directionPolicy{
		BulkFallback: in[0]&1 != 0, SmallDatagrams: in[0]&2 != 0, DatagramLegs: in[0] >> 2 & (1<<maxLegs - 1), SmallFEC: in[0]&0x20 != 0,
		FullMask: in[1], SmallMask: in[2],
		QueueFrames: binary.BigEndian.Uint32(in[3:7]), SmallBytesPS: values[0],
		SendBufferBytes: values[1], ReceiveWindowBytes: values[2], PathStallTimeoutMin: time.Duration(values[3]),
	}, nil
}

func (p sessionPolicy) encode() [sessionPolicySize]byte {
	var data [sessionPolicySize]byte
	p.Upload.encode(data[:directionPolicySize])
	p.Download.encode(data[directionPolicySize:])
	return data
}

func (p sessionPolicy) digest() [32]byte { data := p.encode(); return sha256.Sum256(data[:]) }

func decodeSessionPolicy(data []byte) (p sessionPolicy, err error) {
	p.Upload, err = decodeDirectionPolicy(data[:directionPolicySize])
	if err == nil {
		p.Download, err = decodeDirectionPolicy(data[directionPolicySize:])
	}
	return
}

func configForPolicy(memory *memoryBudget, frameSize int, tx, rx directionPolicy) (coreConfig, error) {
	tx, rx = tx.normalized(frameSize), rx.normalized(frameSize)
	cfg := coreConfig{
		Memory: memory, FrameSize: frameSize,
		FullMask: tx.FullMask, SmallMask: tx.SmallMask, PeerMask: rx.activeMask(),
		SmallRate: tx.SmallBytesPS, PeerSmallRate: rx.SmallBytesPS, BulkFallback: tx.BulkFallback,
		DatagramData: tx.SmallDatagrams, DatagramFeedback: rx.SmallDatagrams, DatagramLegMask: tx.DatagramLegs | rx.DatagramLegs,
		DatagramFEC:      tx.SmallDatagrams && tx.SmallFEC,
		PeerDatagramFEC:  rx.SmallDatagrams && rx.SmallFEC,
		ActivationWindow: defaultActivationWindow, QueueFrames: int(tx.QueueFrames), QueueBytes: int64(tx.QueueFrames) * int64(frameSize),
		SendBufferBytes: int64(tx.SendBufferBytes), ReceiveWindowBytes: int64(rx.ReceiveWindowBytes), PathStallTimeoutMin: tx.PathStallTimeoutMin,
	}
	if cfg.SendBufferBytes == 0 {
		cfg.SendBufferBytes = maxReplayBytes
	}
	if cfg.ReceiveWindowBytes == 0 {
		cfg.ReceiveWindowBytes = maxReorderBytes
	}
	if minimumSessionMemory(cfg) > memory.limit {
		return coreConfig{}, errors.New("memory_limit is too small for this multipath session")
	}
	return cfg, nil
}

// Keep deprecated parsing separate from all policy calculations. Each old field
// produces one actionable warning per node, including its complete JSON path.
func warnDeprecated(logger log.ContextLogger, options any, prefix string) {
	value := reflect.ValueOf(options)
	typ := value.Type()
	for n := 0; n < value.NumField(); n++ {
		field := typ.Field(n)
		if field.Anonymous {
			warnDeprecated(logger, value.Field(n).Interface(), prefix)
			continue
		}
		name := strings.Split(field.Tag.Get("json"), ",")[0]
		if !strings.HasPrefix(field.Name, "Deprecated") || value.Field(n).Len() == 0 {
			continue
		}
		logger.Warn("multipath obsolete server field ", prefix, name, " is ignored: the client sets the policy of each session")
	}
}

// replacedError rejects client fields of protocol v15 and earlier, naming
// what replaced them.
func replacedError(options any) error {
	value := reflect.ValueOf(options)
	typ := value.Type()
	for n := 0; n < value.NumField(); n++ {
		if value.Field(n).Len() == 0 {
			continue
		}
		name := strings.Split(typ.Field(n).Tag.Get("json"), ",")[0]
		replacement := "legs"
		switch name {
		case "udp_redundancy_mbps":
			replacement = "small_flow_mbps (UDP and TCP share it)"
		case "failover_enabled":
			replacement = "nothing: failover is always on (remove the field)"
		case "upload", "download":
			replacement = "legs[].upload / legs[].download and top-level small_flow_mbps, bulk_fallback and buffer fields"
		}
		return E.New("multipath field ", name, " was replaced by ", replacement, " in protocol v16; client and server must both be upgraded")
	}
	return nil
}
