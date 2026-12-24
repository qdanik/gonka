package images

import (
	"fmt"
	"io"
	"strings"
)

const (
	percent       = 100
	blindAccuracy = 1.0 / 3
)

// Report writes a line for each verdict and returns the share of right answers.
func Report(output io.Writer, verdicts []Verdict) (accuracy float64, err error) {
	var text strings.Builder
	right := 0
	for _, verdict := range verdicts {
		mark := "FAIL"
		if verdict.IsRight() {
			mark = "ok  "
			right++
		}
		names := make([]string, 0, len(verdict.Example.Pictures))
		for _, picture := range verdict.Example.Pictures {
			names = append(names, picture.Name)
		}
		fmt.Fprintf(&text, "%s %-22s want %-13s got %-13s %s\n", mark, verdict.Example.Group, verdict.Example.Want, verdict.Got, strings.Join(names, ", "))
		if verdict.Problem != noProblem {
			fmt.Fprintf(&text, "     %s\n", verdict.Problem)
		}
	}
	accuracy = float64(right) / float64(max(len(verdicts), 1))
	fmt.Fprintf(&text, "%d of %d right (%.0f%%); a model that does not see the pictures gets %.0f%%\n", right, len(verdicts), accuracy*percent, blindAccuracy*percent)
	_, err = io.WriteString(output, text.String())
	return accuracy, err
}
