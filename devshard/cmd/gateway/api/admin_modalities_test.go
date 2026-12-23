package api

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
)

const (
	modalitiesListPath  = "/v1/admin/modalities"
	modalitiesModelPath = "/v1/admin/modalities/"

	imagesOffJSON = `{"enabled":false,"max_files":600,"max_pixels":178956970,"tokens_cap":4096}`
	videosOffJSON = `{"enabled":false,"max_files":10,"tokens_estimate":8192}`
	audioOffJSON  = videosOffJSON
	filesOffJSON  = `{"enabled":false,"max_files":10}`
)

type modalityEntryResponse struct {
	Model            string          `json:"model"`
	OnChain          bool            `json:"on_chain"`
	InputModalities  []string        `json:"input_modalities"`
	OutputModalities []string        `json:"output_modalities"`
	Image            json.RawMessage `json:"image"`
	Video            json.RawMessage `json:"video"`
	Audio            json.RawMessage `json:"audio"`
	File             json.RawMessage `json:"file"`
	VideoGeneration  json.RawMessage `json:"video_generation"`
}

func modalitiesOf(t *testing.T, live *harness, method, model, body string) modalityEntryResponse {
	t.Helper()
	recorder := live.request(t, method, modalitiesModelPath+model, body, adminHeaders())
	if recorder.Code != http.StatusOK {
		t.Fatalf("%s %s: status = %d, body %s", method, body, recorder.Code, recorder.Body.String())
	}
	return decodeInto[modalityEntryResponse](t, recorder)
}

// Test flow:
//  1. Read a model's modalities, turn images on with a file limit, then turn them off again.
//  2. Assert each answer shows the whole effective setting: text alone and the defaults first, the switch and the limit after, and the limit kept once the switch is off.
func TestModalitiesAreSwitchedPerModel(t *testing.T) {
	live := newFiltersHarness(t)
	for _, step := range []struct {
		method, body, image string
		input               []string
	}{
		{http.MethodGet, "", imagesOffJSON, []string{"text"}},
		{http.MethodPatch, `{"image":{"enabled":true,"max_files":8}}`, `{"enabled":true,"max_files":8,"max_pixels":178956970,"tokens_cap":4096}`, []string{"text", "image"}},
		{http.MethodPatch, `{"image":{"enabled":false}}`, `{"enabled":false,"max_files":8,"max_pixels":178956970,"tokens_cap":4096}`, []string{"text"}},
	} {
		entry := modalitiesOf(t, live, step.method, filtersQwenModel, step.body)
		if entry.Model != filtersQwenModel || !entry.OnChain || !slices.Equal(entry.InputModalities, step.input) || string(entry.Image) != step.image || string(entry.Video) != videosOffJSON {
			t.Errorf("%s %s: entry = %+v, image %s, video %s", step.method, step.body, entry, entry.Image, entry.Video)
		}
	}
}

// Test flow:
//  1. Read a model's audio and file settings, turn each on with its own limits, then turn both off again.
//  2. Assert each answer shows the defaults, the switches and the limits, and names a kind as an input exactly while it is on.
//  3. Assert the filters API shows the same values as the model's effective filters.
func TestAudioAndFilesAreSwitchedPerModel(t *testing.T) {
	live := newFiltersHarness(t)
	for _, step := range []struct {
		method, body, audio, file string
		input                     []string
	}{
		{http.MethodGet, "", audioOffJSON, filesOffJSON, []string{"text"}},
		{http.MethodPatch, `{"audio":{"enabled":true,"max_files":3,"tokens_estimate":5000}}`, `{"enabled":true,"max_files":3,"tokens_estimate":5000}`, filesOffJSON, []string{"text", "audio"}},
		{http.MethodPatch, `{"file":{"enabled":true,"max_files":4}}`, `{"enabled":true,"max_files":3,"tokens_estimate":5000}`, `{"enabled":true,"max_files":4}`, []string{"text", "audio", "file"}},
		{http.MethodPatch, `{"audio":{"enabled":false},"file":{"enabled":false}}`, `{"enabled":false,"max_files":3,"tokens_estimate":5000}`, `{"enabled":false,"max_files":4}`, []string{"text"}},
	} {
		entry := modalitiesOf(t, live, step.method, filtersQwenModel, step.body)
		if !slices.Equal(entry.InputModalities, step.input) || string(entry.Audio) != step.audio || string(entry.File) != step.file {
			t.Errorf("%s %s: input %v, audio %s, file %s; want %v, %s, %s", step.method, step.body, entry.InputModalities, entry.Audio, entry.File, step.input, step.audio, step.file)
		}
	}
	filters := live.request(t, http.MethodGet, "/v1/admin/filters/"+filtersQwenModel, "", adminHeaders()).Body.String()
	for _, want := range []string{`"audio":"reject"`, `"audio_max_count":3`, `"audio_tokens_estimate":5000`, `"files":"reject"`, `"files_max_count":4`} {
		if strings.Count(filters, want) != 2 {
			t.Errorf("filters answer = %s, want %s both stored and effective", filters, want)
		}
	}
}

// Test flow:
//  1. Read a model's video generation, turn it on with its own limits, then turn it off again.
//  2. Assert each answer shows the switch and both limits, starting from two videos a host, and names video as an output exactly while it is on.
//  3. Assert the public model list names the same outputs.
func TestVideoGenerationIsSwitchedPerModel(t *testing.T) {
	live := newFiltersHarness(t)
	live.escrows.models = []string{filtersQwenModel}
	for _, step := range []struct {
		method, body, generation, modality string
		output                             []string
	}{
		{http.MethodGet, "", `{"enabled":false,"max_running_per_host":2,"max_tokens":500000}`, "text->text", []string{"text"}},
		{http.MethodPatch, `{"video_generation":{"enabled":true,"max_running_per_host":4,"max_tokens":108000}}`, `{"enabled":true,"max_running_per_host":4,"max_tokens":108000}`, "text->text+video", []string{"text", "video"}},
		{http.MethodPatch, `{"video_generation":{"enabled":false}}`, `{"enabled":false,"max_running_per_host":4,"max_tokens":108000}`, "text->text", []string{"text"}},
	} {
		entry := modalitiesOf(t, live, step.method, filtersQwenModel, step.body)
		if string(entry.VideoGeneration) != step.generation || !slices.Equal(entry.OutputModalities, step.output) {
			t.Errorf("%s %s: output %v, video generation %s", step.method, step.body, entry.OutputModalities, entry.VideoGeneration)
		}
		models := decodeInto[modelListResponse](t, live.request(t, http.MethodGet, "/v1/models", "", adminHeaders()))
		if architecture := models.Data[0].Architecture; architecture.Modality != step.modality || !slices.Equal(architecture.OutputModalities, step.output) {
			t.Errorf("%s %s: model list architecture = %+v", step.method, step.body, architecture)
		}
	}
}

// Test flow:
//  1. Store a preset with a floor for Kimi through the filters API, then set every video field through the modalities API.
//  2. Assert the filters API shows both, with images untouched: the two APIs write one stored setting.
func TestModalitiesAndFiltersAreOneSetting(t *testing.T) {
	live := newFiltersHarness(t)
	if recorder := putFilters(t, live, filtersRoutePath+filtersKimiModel, `{"preset":"kimi","filters":{"output_tokens_floor":32}}`); recorder.Code != http.StatusOK {
		t.Fatalf("PUT status = %d, body %s", recorder.Code, recorder.Body.String())
	}

	modalitiesOf(t, live, http.MethodPatch, filtersKimiModel, `{"video":{"enabled":true,"max_files":2,"tokens_estimate":4096}}`)

	recorder := live.request(t, http.MethodGet, filtersRoutePath+filtersKimiModel, "", adminHeaders())
	entry := decodeInto[filterEntryResponse](t, recorder)
	want := map[string]any{"output_tokens_floor": float64(32), "videos": "allow", "videos_max_count": float64(2), "video_tokens_estimate": float64(4096), "images": "reject"}
	for knob, value := range want {
		if entry.Effective[knob] != value {
			t.Errorf("%s = %v, want %v", knob, entry.Effective[knob], value)
		}
	}
	if entry.Preset != "kimi" {
		t.Errorf("preset = %q, want kimi", entry.Preset)
	}
}

// Test flow:
//  1. Read the modalities of a model with no known context length, then of one pinned at 128 000 tokens.
//  2. Assert the first names no window and the second what its window leaves to images.
func TestModalitiesShowWhatTheContextWindowLeavesToImages(t *testing.T) {
	window := func(live *harness) string {
		recorder := live.request(t, http.MethodGet, modalitiesModelPath+mediaChatModel, "", adminHeaders())
		return string(decodeInto[struct {
			ContextWindow json.RawMessage `json:"context_window"`
		}](t, recorder).ContextWindow)
	}
	if got := window(newHarness(t)); got != "" {
		t.Errorf("without a context length: context_window = %s, want none", got)
	}
	if got, want := window(newHarness(t, pinContextLength(128_000))), `{"tokens":128000,"max_images":64,"max_pixels_per_image":40960000}`; got != want {
		t.Errorf("context_window = %s, want %s", got, want)
	}
}

// Test flow:
//  1. Turn images on for one model and list every model's modalities.
//  2. Assert the list names each model the filters list names, and only that one takes images.
func TestTheModalitiesListNamesEveryModel(t *testing.T) {
	live := newFiltersHarness(t)
	modalitiesOf(t, live, http.MethodPatch, filtersQwenModel, `{"image":{"enabled":true}}`)

	listed := decodeInto[struct {
		Models []modalityEntryResponse `json:"models"`
	}](t, live.request(t, http.MethodGet, modalitiesListPath, "", adminHeaders())).Models
	filtered := decodeInto[struct {
		Models []filterEntryResponse `json:"models"`
	}](t, live.request(t, http.MethodGet, filtersListPath, "", adminHeaders())).Models

	if len(listed) == 0 || len(listed) != len(filtered) {
		t.Fatalf("modalities list %d models, filters %d", len(listed), len(filtered))
	}
	for index, entry := range listed {
		if entry.Model != filtered[index].Model || slices.Contains(entry.InputModalities, "image") != (entry.Model == filtersQwenModel) {
			t.Errorf("entry %d = %+v, want %s", index, entry, filtered[index].Model)
		}
	}
}

// Test flow:
//  1. PATCH bodies that name nothing, an unknown modality, an unknown field or a limit past its ceiling; PATCH a model off chain, and a stored row the gateway could not read; use another method; send no admin key.
//  2. Assert each is refused with its own status and nothing is stored.
func TestModalityPatchRefusals(t *testing.T) {
	live := newFiltersHarness(t)
	live.filters.records[filtersChainOnly] = ModelFilterRecord{Problem: "decoding filters"}
	for name, testCase := range map[string]struct {
		method, model, body string
		headers             map[string]string
		want                int
	}{
		"empty body":     {http.MethodPatch, filtersQwenModel, ``, adminHeaders(), http.StatusBadRequest},
		"nothing named":  {http.MethodPatch, filtersQwenModel, `{"image":{}}`, adminHeaders(), http.StatusBadRequest},
		"unknown kind":   {http.MethodPatch, filtersQwenModel, `{"speech":{"enabled":true}}`, adminHeaders(), http.StatusBadRequest},
		"unknown field":  {http.MethodPatch, filtersQwenModel, `{"video":{"max_pixels":1}}`, adminHeaders(), http.StatusBadRequest},
		"past a ceiling": {http.MethodPatch, filtersQwenModel, `{"image":{"max_files":1000}}`, adminHeaders(), http.StatusBadRequest},
		"no videos":      {http.MethodPatch, filtersQwenModel, `{"video_generation":{"max_running_per_host":0}}`, adminHeaders(), http.StatusBadRequest},
		"off chain":      {http.MethodPatch, filtersOffChain, `{"image":{"enabled":true}}`, adminHeaders(), http.StatusNotFound},
		"unreadable row": {http.MethodPatch, filtersChainOnly, `{"image":{"enabled":true}}`, adminHeaders(), http.StatusConflict},
		"another method": {http.MethodPut, filtersQwenModel, `{"image":{"enabled":true}}`, adminHeaders(), http.StatusMethodNotAllowed},
		"no admin key":   {http.MethodPatch, filtersQwenModel, `{"image":{"enabled":true}}`, nil, http.StatusUnauthorized},
	} {
		recorder := live.request(t, testCase.method, modalitiesModelPath+testCase.model, testCase.body, testCase.headers)
		if recorder.Code != testCase.want {
			t.Errorf("%s: status = %d, body %s, want %d", name, recorder.Code, recorder.Body.String(), testCase.want)
		}
	}
	if len(live.filters.records) != 1 {
		t.Errorf("stored settings = %d, want the unreadable one alone", len(live.filters.records))
	}
}
