package multipath

import (
	"fmt"
	"sort"

	"github.com/sagernet/sing-box/protocol/multipath/stream"
)

// coreInvariants checks what must hold of a live core at any moment: the
// sequence numbers keep their order, every byte sent and not yet
// acknowledged is tracked by a mapping or a datagram piece (or nothing
// would ever resend it), packets in flight and pieces are in order, and the
// memory budget holds. It takes stateMu.
func coreInvariants(c *mpCore) error {
	if err := coreStateInvariants(c); err != nil {
		return err
	}
	if s := c.memory.snapshot(); s.UsedBytes > s.LimitBytes || s.UsedBytes < 0 {
		return fmt.Errorf("memory used %d of %d", s.UsedBytes, s.LimitBytes)
	}
	return nil
}

func coreStateInvariants(c *mpCore) error {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.isDone() || c.rxClosed {
		return nil
	}
	tx, rx := c.tx, c.rx
	if tx.Una > tx.Next || tx.Next > tx.WriteNext+1 || tx.Next > tx.WriteNext && !tx.FINSent {
		return fmt.Errorf("tx una %d next %d write %d fin sent %v", tx.Una, tx.Next, tx.WriteNext, tx.FINSent)
	}
	if rx.ReadNext > rx.Next || rx.Next > rx.WindowEnd || rx.HasFIN && rx.Next > rx.FIN {
		return fmt.Errorf("rx read %d next %d window %d fin %v/%d", rx.ReadNext, rx.Next, rx.WindowEnd, rx.HasFIN, rx.FIN)
	}
	if c.headPages < 0 {
		return fmt.Errorf("head pages %d", c.headPages)
	}
	// Every unacknowledged byte sent is tracked.
	var spans []stream.Range
	for _, m := range c.mappings[c.mappingHead:] {
		if m.seq > m.end {
			return fmt.Errorf("mapping [%d,%d)", m.seq, m.end)
		}
		spans = append(spans, stream.Range{Start: m.seq, End: m.end})
	}
	pieces := c.datagramPieces[c.datagramHead:]
	for i := range pieces {
		if i > 0 && pieces[i].seq < pieces[i-1].end() {
			return fmt.Errorf("pieces out of order: [%d,%d) after [%d,%d)", pieces[i].seq, pieces[i].end(), pieces[i-1].seq, pieces[i-1].end())
		}
		spans = append(spans, stream.Range{Start: pieces[i].seq, End: pieces[i].end()})
	}
	sort.Slice(spans, func(i, j int) bool { return spans[i].Start < spans[j].Start })
	end := min(tx.Next, tx.WriteNext)
	cursor := tx.Una
	for _, r := range spans {
		if cursor >= end {
			break
		}
		if r.Start > cursor {
			return fmt.Errorf("bytes [%d,%d) sent, unacknowledged and tracked by nothing (una %d next %d)", cursor, min(r.Start, end), tx.Una, tx.Next)
		}
		cursor = max(cursor, r.End)
	}
	if cursor < end {
		return fmt.Errorf("bytes [%d,%d) sent, unacknowledged and tracked by nothing (una %d next %d)", cursor, end, tx.Una, tx.Next)
	}
	for leg := range c.dgFlight {
		flight := c.dgFlight[leg]
		for i, p := range flight {
			if p.pn == 0 || p.pn > c.dgNextPN[leg] || i > 0 && p.pn <= flight[i-1].pn {
				return fmt.Errorf("leg %d flight out of order at %d: pn %d (next %d)", leg, i, p.pn, c.dgNextPN[leg])
			}
		}
	}
	return nil
}
