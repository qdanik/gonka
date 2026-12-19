package mlnodelink

import (
	"testing"
	"time"
)

// Test flow:
// 1. Record errors at the given offsets.
// 2. Count the window at the last offset.
// 3. Assert three errors inside 15 s are counted as three, and an error 16 s old has left the window.
func TestErrorWindowCountsErrorsInsideFifteenSeconds(t *testing.T) {
	cases := []struct {
		name    string
		offsets []float64
		want    int
	}{
		{"three errors in 14 s", []float64{0, 5, 14}, 3},
		{"first error 16 s old", []float64{0, 5, 16}, 2},
		{"first error exactly 15 s old", []float64{0, 5, 15}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var window errorWindow
			var last time.Time
			for _, offset := range tc.offsets {
				last = at(seconds(offset))
				window = window.record(last)
			}
			if got := window.count(last); got != tc.want {
				t.Fatalf("count = %d, want %d", got, tc.want)
			}
		})
	}
}

// Test flow:
// 1. Record ten errors 100 ms apart, all inside one second.
// 2. Record one more exactly one second after the first.
// 3. Assert the first ten count once and the later one counts separately.
func TestErrorWindowCoalescesErrorsWithinOneSecond(t *testing.T) {
	var window errorWindow
	for i := 0; i < 10; i++ {
		window = window.record(at(time.Duration(i) * 100 * time.Millisecond))
	}
	if got := window.count(at(time.Second - time.Millisecond)); got != 1 {
		t.Fatalf("count after ten errors in one second = %d, want 1", got)
	}

	window = window.record(at(time.Second))

	if got := window.count(at(time.Second)); got != 2 {
		t.Fatalf("count after an error one second later = %d, want 2", got)
	}
}

// Test flow:
// 1. Record an error and keep the returned window.
// 2. Record another error on a copy taken before.
// 3. Assert the original window did not change.
func TestErrorWindowRecordLeavesReceiverUntouched(t *testing.T) {
	original := errorWindow{}.record(at(0))

	_ = original.record(at(seconds(5)))

	if got := original.count(at(seconds(5))); got != 1 {
		t.Fatalf("original window count = %d, want 1", got)
	}
}
