package multipath

import "time"

// monoBase anchors monoNanos; time.Now carries a monotonic reading.
var monoBase = time.Now()

// monoNanos is t in nanoseconds since process start on the monotonic clock.
// Unlike UnixNano it does not jump when the wall clock is stepped, so the
// write-stall, backlog, memory-share and idle timers it feeds do not freeze
// or fire early.
func monoNanos(t time.Time) int64 { return int64(t.Sub(monoBase)) }

// monoTime converts monoNanos back.
func monoTime(nanos int64) time.Time { return monoBase.Add(time.Duration(nanos)) }
