package stream

import (
	"bytes"
	"math/rand"
	"testing"
)

type randomMemory struct {
	rng        *rand.Rand
	head, used int
	limit      int
	// headUnlimited admits every near-head page (a node with memory to
	// spare); otherwise near-head pages share limit with the others, as
	// they share the node budget in mpCore.Acquire.
	headUnlimited bool
}

func (m *randomMemory) Acquire(head bool) bool {
	if head && m.head == 0 {
		m.head++
		return true
	}
	if m.used >= m.limit && !(head && m.headUnlimited) || !head && m.rng.Intn(4) == 0 {
		return false
	}
	m.used++
	if head {
		m.head++
	}
	return true
}

func (m *randomMemory) Release(head bool) {
	if head {
		m.head--
		if m.head == 0 {
			return
		}
	}
	m.used--
}

// Random overlapping, duplicated, corrupted-duplicate and refused arrivals
// must still deliver exactly the stream, and the FIN only after every byte.
func TestReceiverRandomIntegrity(t *testing.T) {
	receiverRandom(t, true)
}

// With the node budget exhausted, only the one prepaid head page is left:
// the stream must still progress, although a near-head page that arrived
// first may hold it.
func TestReceiverRandomHeadOnly(t *testing.T) {
	receiverRandom(t, false)
}

func receiverRandom(t *testing.T, headUnlimited bool) {
	for seed := int64(1); seed <= 300; seed++ {
		rng := rand.New(rand.NewSource(seed))
		total := 1 + rng.Intn(600<<10)
		want := make([]byte, total)
		rng.Read(want)
		mem := &randomMemory{rng: rng, limit: 2 + rng.Intn(40), headUnlimited: headUnlimited}
		r := NewReceiver(uint64(64<<10+rng.Intn(1<<20)), mem)
		var got []byte
		finSent := false
		for step := 0; step < 2_000_000 && !r.EOF(); step++ {
			limit := r.Advertise(uint64(PageSize + rng.Intn(512<<10)))
			_ = limit
			windowEnd := r.WindowEnd
			var seq uint64
			switch rng.Intn(4) {
			case 0:
				seq = r.Next
			case 1:
				if d := r.DroppedRanges(4, ^uint64(0)); len(d) > 0 {
					seq = d[rng.Intn(len(d))].Start
				} else {
					seq = r.Next
				}
			default:
				lo := uint64(0)
				if r.Next > 70000 {
					lo = r.Next - 70000
				}
				hi := min(windowEnd, uint64(total))
				if hi <= lo {
					continue
				}
				seq = lo + uint64(rng.Int63n(int64(hi-lo)))
			}
			if seq >= uint64(total) {
				if !finSent || rng.Intn(8) == 0 {
					if uint64(total) < windowEnd {
						if err := r.SetFIN(uint64(total)); err != nil {
							t.Fatalf("seed %d: SetFIN: %v", seed, err)
						}
						finSent = true
					}
				}
				goto read
			}
			{
				length := 1 + rng.Intn(40000)
				if rng.Intn(3) == 0 {
					length = 1 + rng.Intn(200)
				}
				end := min(seq+uint64(length), uint64(total), windowEnd)
				if end <= seq {
					goto read
				}
				data := append([]byte(nil), want[seq:end]...)
				before := r.Next
				var err error
				if rng.Intn(5) == 0 {
					_, err = r.InsertOptional(seq, data)
				} else {
					_, err = r.Insert(seq, data)
				}
				if err != nil {
					t.Fatalf("seed %d: insert [%d,%d) next=%d: %v", seed, seq, end, r.Next, err)
				}
				if r.Next < before {
					t.Fatalf("seed %d: Next went back", seed)
				}
				if rng.Intn(6) == 0 && uint64(total) < r.WindowEnd && r.Next <= uint64(total) {
					if err := r.SetFIN(uint64(total)); err != nil {
						t.Fatalf("seed %d: SetFIN: %v", seed, err)
					}
					finSent = true
				}
			}
		read:
			if rng.Intn(3) == 0 {
				for {
					data := r.Readable()
					if len(data) == 0 {
						break
					}
					n := 1 + rng.Intn(len(data))
					got = append(got, data[:n]...)
					r.Consume(n)
					if rng.Intn(2) == 0 {
						break
					}
				}
			}
			if r.Complete() && r.Next != uint64(total) {
				t.Fatalf("seed %d: complete at %d of %d", seed, r.Next, total)
			}
		}
		for data := r.Readable(); len(data) > 0; data = r.Readable() {
			got = append(got, data...)
			r.Consume(len(data))
		}
		if !r.EOF() {
			t.Fatalf("seed %d: no EOF: next=%d read=%d total=%d fin=%v pages=%d used=%d head=%d", seed, r.Next, r.ReadNext, total, r.HasFIN, r.Pages(), mem.used, mem.head)
		}
		if !bytes.Equal(got, want) {
			t.Fatalf("seed %d: stream differs (%d vs %d)", seed, len(got), len(want))
		}
		r.Close()
		if mem.used != 0 || mem.head != 0 {
			t.Fatalf("seed %d: memory leak used=%d head=%d", seed, mem.used, mem.head)
		}
	}
}
