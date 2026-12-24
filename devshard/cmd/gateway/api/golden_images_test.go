package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"devshard/cmd/gateway/modalities/evals/images"
	"devshard/user"
)

// Test flow:
//  1. Turn images on and send every example of the golden image set: PNG, JPEG, WebP and GIF, and some with two pictures.
//  2. Assert the hosts receive the pictures byte for byte, in the order sent, with the statement after them.
func TestGoldenImagesReachTheHostsUnchanged(t *testing.T) {
	examples, err := images.Load()
	if err != nil {
		t.Fatal(err)
	}
	live := newHarness(t)
	patchFilters(t, live, mediaChatModel, `{"filters":{"images":"allow"}}`)
	for _, example := range examples {
		t.Run(example.Group+"/"+string(example.Want), func(t *testing.T) {
			sent, err := json.Marshal(images.Question(example))
			if err != nil {
				t.Fatal(err)
			}
			body := `{"model":"` + mediaChatModel + `","messages":[{"role":"user","content":` + string(sent) + `}]}`

			recorder := live.request(t, http.MethodPost, "/v1/chat/completions", body, nil)

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, body %s", recorder.Code, recorder.Body.String())
			}
			var raced struct {
				Messages []struct {
					Content []struct {
						Text     string `json:"text"`
						ImageURL struct {
							URL string `json:"url"`
						} `json:"image_url"`
					} `json:"content"`
				} `json:"messages"`
			}
			prompt := live.inference.raced.Load().Params.(user.InferenceParams).Prompt
			if err := json.Unmarshal(prompt, &raced); err != nil {
				t.Fatal(err)
			}
			parts, pictures := raced.Messages[0].Content, example.Pictures
			if len(parts) != len(pictures)+1 {
				t.Fatalf("raced %d parts, want %d", len(parts), len(pictures)+1)
			}
			for index, picture := range pictures {
				if parts[index].ImageURL.URL != picture.URL {
					t.Errorf("%s reached the hosts changed or out of order", picture.Name)
				}
			}
			if parts[len(pictures)].Text == "" {
				t.Error("the statement did not reach the hosts")
			}
		})
	}
}
