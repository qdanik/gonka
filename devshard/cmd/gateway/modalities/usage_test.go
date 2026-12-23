package modalities

import "testing"

// Test flow:
//  1. Count images of several sizes against a model that spends at most 4096 tokens on one.
//  2. Assert each is one token per 28x28 pixels, rounded up, and never past the model's cap.
//  3. Assert the images of one request add up, each held to the cap on its own.
func TestAnImageIsEstimatedByItsPixels(t *testing.T) {
	settings := openSettings().Images
	var together Usage
	var wantTogether uint64
	for name, testCase := range map[string]struct {
		width, height int
		want          uint64
	}{
		"one pixel":              {1, 1, 1},
		"one patch":              {28, 28, 1},
		"a pixel past a patch":   {785, 1, 2},
		"a thumbnail":            {448, 448, 256},
		"a screenshot":           {1920, 1080, 2645},
		"exactly the cap":        {1792, 1792, 4096},
		"a photo is scaled down": {4000, 3000, 4096},
	} {
		alone, err := Usage{}.withImage(settings, testCase.width*testCase.height, 0)
		if err != nil || alone.EstimatedTokens() != testCase.want {
			t.Errorf("%s: estimated %d tokens, error %v; want %d", name, alone.EstimatedTokens(), err, testCase.want)
		}
		if together, err = together.withImage(settings, testCase.width*testCase.height, 0); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		wantTogether += testCase.want
	}
	if together.EstimatedTokens() != wantTogether {
		t.Errorf("together: estimated %d tokens, want %d", together.EstimatedTokens(), wantTogether)
	}
}
