package multipath

import (
	"math"
	"sync"
	"time"

	"github.com/klauspost/reedsolomon"
)

// Forward error correction for small_flow_datagrams (small_flow_fec).
//
// A batch is up to fecMaxPieces pieces of a small flow's new data sent
// together. Its data pieces go on the fastest leg. Reed-Solomon parity
// shards go on every leg (Cauchy matrix: a parity row depends only on its
// index, so the receiver needs no count of them). The fastest leg carries
// enough that it delivers some k of the batch's shards on its own with
// fecLegTarget probability at its measured loss, so that it delivers a
// message alone even when it loses pieces of it. Each other leg carries
// enough to deliver k on its own with fecBackupTarget probability: it
// stands in for the fastest when that one loses more than its parity
// covers, or fails. Without loss every leg carries one batch's worth, as
// copies would; with loss each carries what its loss needs.
//
// For a one-piece message parity shards are copies. Two legs losing 20%
// thus carry 3 (2 and 1), 35% 5 (3 and 2), and one in a hundred is
// repaired.

const (
	fecMaxPieces    = 32
	fecMaxBatch     = fecMaxPieces * datagramPayload
	fecLegTarget    = 0.95
	fecBackupTarget = 0.8
	fecMaxShards    = 256 // data and parity shards of a batch (GF(2^8))
	// A leg losing more than fecMaxLoss carries no share of the parity
	// (see fecPlanLocked): it is better left to repairs than flooded with
	// parity, which would have to be more than two and a half times the
	// data for the leg to deliver a batch alone and, should the loss come
	// from an overflowing queue on the way, would only feed it.
	fecMaxLoss    = 0.6
	fecBatchLimit = 8 // incomplete batches a receiving session keeps
	fecBatchAge   = 3 * time.Second
)

// fecShards returns how many distinct shards of a k-piece batch a leg with
// one-way loss p carries so that k of them arrive with probability target.
func fecShards(k int, p, target float64) int {
	if p < 0.005 {
		return k
	}
	for n := k; n < fecMaxShards; n++ {
		if binomialTail(n, k, 1-p) >= target {
			return n
		}
	}
	return fecMaxShards
}

// binomialTail is P(X >= k) for X ~ Binomial(n, q).
func binomialTail(n, k int, q float64) float64 {
	if k <= 0 || q >= 1 {
		return 1
	}
	if q <= 0 {
		return 0
	}
	lq, lp := math.Log(q), math.Log(1-q)
	ln, _ := math.Lgamma(float64(n + 1))
	sum := 0.0
	for i := k; i <= n; i++ {
		li, _ := math.Lgamma(float64(i + 1))
		lni, _ := math.Lgamma(float64(n - i + 1))
		sum += math.Exp(ln - li - lni + float64(i)*lq + float64(n-i)*lp)
	}
	return min(sum, 1)
}

// fecPlanLocked chooses the legs of a k-piece batch's data pieces and each
// leg's parity shards. Caller holds stateMu.
func (c *mpCore) fecPlanLocked(legs byte, k int) (byte, [maxLegs]uint8) {
	var parity [maxLegs]uint8
	fastest := c.fastestLegLocked(legs)
	if fastest < 0 {
		return 0, parity
	}
	total := k
	for id := 0; id < maxLegs; id++ {
		if legs&(1<<id) == 0 {
			continue
		}
		var n int
		loss := c.dgPaths[id].loss
		switch {
		case loss > fecMaxLoss && id == fastest:
			continue
		case loss > fecMaxLoss:
			// No share of the parity on a leg this lossy, but one shard
			// per batch: its loss estimate changes only with packets on
			// it, and it gets its share again once it recovers.
			n = 1
		case id == fastest:
			n = fecShards(k, loss, fecLegTarget) - k
		default:
			n = fecShards(k, loss, fecBackupTarget)
		}
		n = max(0, min(n, fecMaxShards-total, math.MaxUint8))
		parity[id] = uint8(n)
		total += n
	}
	return 1 << fastest, parity
}

// fecCodec is a cached encoder; its lock serialises its users, as the
// library does not promise concurrent use.
type fecCodec struct {
	mu  sync.Mutex
	enc reedsolomon.Encoder
}

func (f *fecCodec) encode(shards [][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.enc.Encode(shards)
}

func (f *fecCodec) reconstructData(shards [][]byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.enc.ReconstructData(shards)
}

var fecEncoders struct {
	sync.Mutex
	m map[[2]int]*fecCodec
}

// fecEncoder returns a cached Cauchy codec for k data and m parity shards.
func fecEncoder(k, m int) (*fecCodec, error) {
	key := [2]int{k, m}
	fecEncoders.Lock()
	defer fecEncoders.Unlock()
	if codec := fecEncoders.m[key]; codec != nil {
		return codec, nil
	}
	// No inversion cache: it keeps a matrix for every pattern of missing
	// shards, without bound, and inverting at most 32×32 is cheap.
	enc, err := reedsolomon.New(k, m, reedsolomon.WithCauchyMatrix(), reedsolomon.WithInversionCache(false))
	if err != nil {
		return nil, err
	}
	if fecEncoders.m == nil || len(fecEncoders.m) >= 512 {
		fecEncoders.m = make(map[[2]int]*fecCodec)
	}
	codec := &fecCodec{enc: enc}
	fecEncoders.m[key] = codec
	return codec, nil
}

// batchGeometry is a batch's data shard count and shard size: its length
// split evenly into pieces of at most datagramPayload, so that parity
// shards are no larger than the pieces need.
func batchGeometry(length int) (size, k int) {
	k = (length + datagramPayload - 1) / datagramPayload
	return (length + k - 1) / k, k
}

// sendBatch sends a batch's data pieces on d.legs and its parity shards on
// the legs d.parity names, with the packet numbers d holds. It returns the
// packets queued on no leg. Called without stateMu.
func (c *mpCore) sendBatch(d pendingDatagram) (failed []datagramDrop) {
	length := len(d.data)
	size, k := batchGeometry(length)
	for leg := byte(0); leg < maxLegs; leg++ {
		if d.legs&(1<<leg) == 0 {
			continue
		}
		for i := 0; i < k; i++ {
			piece := d.data[i*size : min(length, (i+1)*size)]
			pn := d.firstPN[leg] + uint32(i)
			if c.cfg.SendDatagram(recoveryUDPSegment, leg, pn, d.seq+uint64(i*size), uint16(i), uint16(length), piece) {
				c.datagramTX.Add(uint64(len(piece)))
			} else {
				failed = append(failed, datagramDrop{leg, pn})
			}
		}
	}
	m := 0
	for _, n := range d.parity {
		m += int(n)
	}
	if m == 0 {
		return failed
	}
	unsent := func() []datagramDrop {
		for id := byte(0); id < maxLegs; id++ {
			for j := 0; j < int(d.parity[id]); j++ {
				failed = append(failed, datagramDrop{id, d.parityPN[id] + uint32(j)})
			}
		}
		return failed
	}
	enc, err := fecEncoder(k, m)
	if err != nil {
		return unsent()
	}
	shards := make([][]byte, k+m)
	for i := 0; i < k; i++ {
		piece := d.data[i*size : min(length, (i+1)*size)]
		if len(piece) < size {
			padded := make([]byte, size)
			copy(padded, piece)
			piece = padded
		}
		shards[i] = piece
	}
	for i := k; i < k+m; i++ {
		shards[i] = make([]byte, size)
	}
	if enc.encode(shards) != nil {
		return unsent()
	}
	index := 0
	for id := byte(0); id < maxLegs; id++ {
		for j := 0; j < int(d.parity[id]); j++ {
			pn := d.parityPN[id] + uint32(j)
			if c.cfg.SendDatagram(recoveryUDPParity, id, pn, d.seq, uint16(index), uint16(length), shards[k+index]) {
				c.datagramParityB.Add(uint64(size))
			} else {
				failed = append(failed, datagramDrop{id, pn})
			}
			index++
		}
	}
	return failed
}

// fecBatch is a batch being received: copies of its shards until it is
// complete or decoded. Buffers come from the node's memoryBudget (other)
// at datagramPayload capacity so they share one cache size class.
type fecBatch struct {
	length, size, k int
	shards          [][]byte // data shards, then parity shards by index
	buffers         [][]byte // backing buffers charged to c.memory (other)
	have, data      int
	at              time.Time
}

func (c *mpCore) deleteFECBatchLocked(base uint64) {
	b := c.fecBatches[base]
	if b == nil {
		return
	}
	delete(c.fecBatches, base)
	for _, buf := range b.buffers {
		c.memory.releaseOther(buf)
	}
	b.buffers = nil
}

func (c *mpCore) clearFECBatchesLocked() {
	for base := range c.fecBatches {
		c.deleteFECBatchLocked(base)
	}
	c.fecBatches = nil
}

// fecReceiveLocked keeps a shard of the batch starting at base and decodes
// the batch once k shards arrived; the data pieces it recovers are
// inserted. Caller holds stateMu.
func (c *mpCore) fecReceiveLocked(base uint64, length, index int, parity bool, shard []byte, now time.Time) {
	if c.isDone() || c.rxClosed {
		return
	}
	size, k := batchGeometry(length)
	if size <= 0 || size > datagramPayload || base+uint64(length) <= c.rx.Next {
		return
	}
	b := c.fecBatches[base]
	if b == nil {
		c.expireBatchesLocked(now)
		if c.fecBatches == nil {
			c.fecBatches = make(map[uint64]*fecBatch)
		}
		b = &fecBatch{length: length, size: size, k: k, shards: make([][]byte, k), at: now}
		c.fecBatches[base] = b
	}
	slot := index
	if parity {
		slot = k + index
	}
	if b.length != length || slot >= fecMaxShards {
		return
	}
	for len(b.shards) <= slot {
		b.shards = append(b.shards, nil)
	}
	if b.shards[slot] != nil {
		return
	}
	raw := c.memory.tryAcquireOther(datagramPayload)
	if raw == nil {
		if b.have == 0 {
			delete(c.fecBatches, base)
		}
		return
	}
	b.buffers = append(b.buffers, raw)
	stored := raw[:size]
	n := copy(stored, shard)
	clear(stored[n:])
	b.shards[slot] = stored
	b.have++
	if !parity {
		b.data++
	}
	if b.data == k {
		c.deleteFECBatchLocked(base)
		return
	}
	if b.have < k {
		return
	}
	var missing []int
	for i := 0; i < k; i++ {
		if b.shards[i] == nil {
			missing = append(missing, i)
		}
	}
	enc, err := fecEncoder(k, len(b.shards)-k)
	if err == nil && enc.reconstructData(b.shards) == nil {
		for _, i := range missing {
			piece := b.shards[i][:min(size, length-i*size)]
			if accepted, err := c.rx.Insert(base+uint64(i*size), piece); err == nil {
				c.datagramDecodedB.Add(uint64(accepted))
			}
		}
	}
	c.deleteFECBatchLocked(base)
}

// expireBatchesLocked drops batches already delivered or too old, and the
// oldest beyond fecBatchLimit. Caller holds stateMu.
func (c *mpCore) expireBatchesLocked(now time.Time) {
	var oldest uint64
	var oldestAt time.Time
	for base, b := range c.fecBatches {
		if base+uint64(b.length) <= c.rx.Next || now.Sub(b.at) >= fecBatchAge {
			c.deleteFECBatchLocked(base)
			continue
		}
		if oldestAt.IsZero() || b.at.Before(oldestAt) {
			oldest, oldestAt = base, b.at
		}
	}
	if len(c.fecBatches) >= fecBatchLimit {
		c.deleteFECBatchLocked(oldest)
	}
}
