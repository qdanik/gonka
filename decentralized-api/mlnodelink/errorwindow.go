package mlnodelink

import "time"

// errorWindow holds the times of counted errors from the last [errorWindowSpan], at most one per [errorCoalesce].
// It is a value: methods return the updated window and leave the receiver untouched.
type errorWindow struct {
	times []time.Time
}

// record adds an error at now, unless it falls within [errorCoalesce] of the last recorded one.
func (w errorWindow) record(now time.Time) errorWindow {
	kept := w.within(now)
	if n := len(kept); n > 0 && now.Sub(kept[n-1]) < errorCoalesce {
		return errorWindow{times: kept}
	}
	return errorWindow{times: append(kept, now)}
}

// count returns the errors recorded less than [errorWindowSpan] before now.
func (w errorWindow) count(now time.Time) int {
	return len(w.within(now))
}

func (w errorWindow) within(now time.Time) []time.Time {
	var kept []time.Time
	for _, at := range w.times {
		if now.Sub(at) < errorWindowSpan {
			kept = append(kept, at)
		}
	}
	return kept
}
