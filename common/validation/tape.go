package validation

import (
	"math"
	"strconv"
	"strings"
)

// The tape is the sampling noise that vLLM generates from the request seed.

// maskedLogprob is at or above what the engine reports for a token its sampler masked out.
const maskedLogprob = -9000.0

// minTemperature: vLLM samples a temperature under 0.01 at 0.01, and only a temperature of 0 greedily.
const minTemperature = 0.01

// endGapLimit bounds, in logits, how far behind the winner of its position the token that ends an answer may sit.
const endGapLimit = 10.0

// lag is how far token x sits behind the best other candidate under the seed's noise, without noise when greedy, and whether the sampler masked x out.
func lag(candidates map[int]float64, x int, seed uint64, step uint32, greedy bool) (float64, bool) {
	scoreX, ok := candidates[x]
	if !ok || scoreX <= maskedLogprob {
		return 0, true
	}
	if !greedy {
		scoreX += TapeNoise(seed, step, x)
	}
	gap := 0.0
	for token, score := range candidates {
		if token == x || score <= maskedLogprob {
			continue
		}
		if !greedy {
			score += TapeNoise(seed, step, token)
		}
		gap = math.Max(gap, score-scoreX)
	}
	return gap, false
}

// tokenID reads a token the engine wrote as its id, bare or as "token_id:N".
func tokenID(s string) (int, bool) {
	id, err := strconv.Atoi(strings.TrimPrefix(s, "token_id:"))
	return id, err == nil && id >= 0
}
