package mlnodelink

import "time"

var epoch = time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)

func at(offset time.Duration) time.Time {
	return epoch.Add(offset)
}

func seconds(n float64) time.Duration {
	return time.Duration(n * float64(time.Second))
}
