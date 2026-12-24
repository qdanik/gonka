package videos

import (
	"fmt"
	"strings"
	"testing"

	"devshard/cmd/gateway/modalities"
)

// Test flow:
//  1. Price videos at the sizes the host's own test prices, from the smallest that rounds up to the largest a host takes, which is also the most a model's setting may allow.
//  2. Assert every price is the host's: a lower one is refused by the host, a higher one overpays.
func TestAVideoCostsWhatTheHostCharges(t *testing.T) {
	for _, testCase := range []struct{ width, height, seconds, fps, want uint64 }{
		{1280, 720, 5, 24, 108_000},
		{832, 480, 4, 16, 24_960},
		{1920, 1080, 10, 24, 486_000},
		{100, 100, 1, 1, 10},
		{maxSide, maxSide, maxSeconds, maxFPS, modalities.MaxVideoTokens},
	} {
		request := Request{Width: testCase.width, Height: testCase.height, Seconds: testCase.seconds, FPS: testCase.fps}
		if got := request.Tokens(); got != testCase.want {
			t.Errorf("%dx%d, %d s at %d fps: Tokens() = %d, want %d", testCase.width, testCase.height, testCase.seconds, testCase.fps, got, testCase.want)
		}
	}
}

// Test flow:
//  1. Parse a request that names only a prompt, one in OpenAI's form with seconds as text, and one with every field.
//  2. Assert the body for the host: the defaults filled in, the size split, the price as max_tokens, and only the fields the client gave.
func TestTheHostGetsAWholeRequestInItsOwnFields(t *testing.T) {
	for _, testCase := range []struct{ body, want string }{
		{
			`{"model":"wan","prompt":"a cat"}`,
			`{"model":"wan","prompt":"a cat","width":1280,"height":720,"seconds":4,"fps":24,"max_tokens":86400}`,
		},
		{
			`{"model":"wan","prompt":"a cat","size":"720x1280","seconds":"8"}`,
			`{"model":"wan","prompt":"a cat","width":720,"height":1280,"seconds":8,"fps":24,"max_tokens":172800}`,
		},
		{
			`{"model":"wan","prompt":"a cat","negative_prompt":"rain","size":"832x480","seconds":4,"fps":16,"num_inference_steps":30,"guidance_scale":0,"seed":-9007199254740991}`,
			`{"model":"wan","prompt":"a cat","negative_prompt":"rain","width":832,"height":480,"seconds":4,"fps":16,"num_inference_steps":30,"guidance_scale":0,"seed":-9007199254740991,"max_tokens":24960}`,
		},
	} {
		request, err := ParseRequest([]byte(testCase.body))
		if err != nil {
			t.Errorf("%s: ParseRequest() = %v", testCase.body, err)
			continue
		}
		if got, err := request.hostBody(); err != nil || string(got) != testCase.want {
			t.Errorf("%s: host body = %s, %v; want %s", testCase.body, got, err, testCase.want)
		}
	}
}

// Test flow:
//  1. Parse requests with no prompt, a malformed or oversized size, a length, a frame rate, steps, a scale or a seed out of range, a link to a file, and bytes that are not JSON.
//  2. Assert each is refused and the refusal names what is wrong without repeating a long value.
func TestARequestNoHostWouldTakeIsRefused(t *testing.T) {
	const template = `{"model":"wan","prompt":"a cat",%s}`
	tooLong := strings.Repeat("m", 300)
	for body, want := range map[string]string{
		`{"model":"wan"}`:                                     "prompt",
		`{"model":"wan","prompt":"  "}`:                       "prompt",
		`{"prompt":"a cat"}`:                                  "model",
		`{"model":"` + tooLong + `","prompt":"a cat"}`:        "model",
		`{"model":"wan\nother","prompt":"a cat"}`:             "model",
		fmt.Sprintf(template, `"size":"1280"`):                "size",
		fmt.Sprintf(template, `"size":"-1x720"`):              "size",
		fmt.Sprintf(template, `"size":"`+tooLong+`"`):         "size",
		fmt.Sprintf(template, `"size":"5000x720"`):            "width",
		fmt.Sprintf(template, `"size":"1280x8"`):              "height",
		fmt.Sprintf(template, `"seconds":"four"`):             "whole number",
		fmt.Sprintf(template, `"seconds":0`):                  "seconds",
		fmt.Sprintf(template, `"seconds":121`):                "seconds",
		fmt.Sprintf(template, `"fps":0`):                      "fps",
		fmt.Sprintf(template, `"num_inference_steps":101`):    "num_inference_steps",
		fmt.Sprintf(template, `"num_inference_steps":2`):      "num_inference_steps",
		fmt.Sprintf(template, `"guidance_scale":20.5`):        "guidance_scale",
		fmt.Sprintf(template, `"seed":9007199254740992`):      "seed",
		fmt.Sprintf(template, `"seed":-9007199254740992`):     "seed",
		fmt.Sprintf(template, `"image_reference":"http://a"`): "image_reference",
		`{"model":"wan","prompt":`:                            "invalid JSON",
	} {
		if _, err := ParseRequest([]byte(body)); err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), tooLong) {
			t.Errorf("%s: ParseRequest() = %v, want an error naming %s and no long value", body, err, want)
		}
	}
}
