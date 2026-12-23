package api

import (
	"encoding/json"
	"errors"
	"net/http"

	"devshard/cmd/gateway/chain"
	"devshard/cmd/gateway/config"
	"devshard/cmd/gateway/filters"
	"devshard/cmd/gateway/modalities"
)

type modalityEntry struct {
	Model            string                  `json:"model"`
	OnChain          bool                    `json:"on_chain"`
	InputModalities  []string                `json:"input_modalities"`
	OutputModalities []string                `json:"output_modalities"`
	ContextWindow    *imagesWindow           `json:"context_window,omitempty"`
	Image            imageModality           `json:"image"`
	Video            videoModality           `json:"video"`
	Audio            audioModality           `json:"audio"`
	File             fileModality            `json:"file"`
	VideoGeneration  videoGenerationModality `json:"video_generation"`
}

type imagesWindow struct {
	Tokens            uint64 `json:"tokens"`
	MaxImages         int    `json:"max_images"`
	MaxPixelsPerImage int    `json:"max_pixels_per_image"`
}

type modalitiesPatch struct {
	Image           *imageModality           `json:"image,omitempty"`
	Video           *videoModality           `json:"video,omitempty"`
	Audio           *audioModality           `json:"audio,omitempty"`
	File            *fileModality            `json:"file,omitempty"`
	VideoGeneration *videoGenerationModality `json:"video_generation,omitempty"`
}

type imageModality struct {
	Enabled   *bool   `json:"enabled,omitempty"`
	MaxFiles  *int    `json:"max_files,omitempty"`
	MaxPixels *int    `json:"max_pixels,omitempty"`
	TokensCap *uint64 `json:"tokens_cap,omitempty"`
}

type videoModality struct {
	Enabled        *bool   `json:"enabled,omitempty"`
	MaxFiles       *int    `json:"max_files,omitempty"`
	TokensEstimate *uint64 `json:"tokens_estimate,omitempty"`
}

type audioModality struct {
	Enabled        *bool   `json:"enabled,omitempty"`
	MaxFiles       *int    `json:"max_files,omitempty"`
	TokensEstimate *uint64 `json:"tokens_estimate,omitempty"`
}

type fileModality struct {
	Enabled  *bool `json:"enabled,omitempty"`
	MaxFiles *int  `json:"max_files,omitempty"`
}

type videoGenerationModality struct {
	Enabled           *bool   `json:"enabled,omitempty"`
	MaxRunningPerHost *int    `json:"max_running_per_host,omitempty"`
	MaxTokens         *uint64 `json:"max_tokens,omitempty"`
}

var errEmptyModalitiesPatch = errors.New("name a field of image, video, audio, file or video_generation")

func (s *Server) handleAdminModalities(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodGet) {
		return
	}
	snapshot := s.snapshots.Snapshot()
	records, profiles := s.modelFilters.Snapshot()
	models := configurableModels(records, snapshot)
	entries := make([]modalityEntry, 0, len(models))
	for _, model := range models {
		entries = append(entries, s.modalityEntryFor(model, profiles, snapshot))
	}
	writeJSON(w, http.StatusOK, map[string]any{"models": entries})
}

func (s *Server) handleAdminModelModalities(w http.ResponseWriter, r *http.Request) {
	if !allowMethods(w, r, http.MethodGet, http.MethodPatch) {
		return
	}
	model, named := modelFromPath(w, r)
	if !named {
		return
	}
	if r.Method == http.MethodPatch && !s.patchModelModalities(w, r, model) {
		return
	}
	_, profiles := s.modelFilters.Snapshot()
	writeJSON(w, http.StatusOK, s.modalityEntryFor(model, profiles, s.snapshots.Snapshot()))
}

func (s *Server) patchModelModalities(w http.ResponseWriter, r *http.Request, model string) (stored bool) {
	var patch modalitiesPatch
	if err := decodeAdminBodyStrictly(w, r, &patch); err != nil {
		s.writeErrorFor(w, badRequestUnlessOversized(err))
		return false
	}
	setting := filters.ModelSetting{Filters: patch.knobs()}
	if setting.IsEmpty() {
		writeError(w, http.StatusBadRequest, errEmptyModalitiesPatch.Error())
		return false
	}
	merge, err := json.Marshal(setting)
	if err != nil {
		s.writeErrorFor(w, err)
		return false
	}
	return s.mergeModelFilter(w, r, model, merge)
}

func (patch modalitiesPatch) knobs() filters.FilterKnobs {
	var knobs filters.FilterKnobs
	if image := patch.Image; image != nil {
		knobs.Images, knobs.ImagesMaxCount = policyFor(image.Enabled), image.MaxFiles
		knobs.ImagesMaxPixels, knobs.ImageTokensCap = image.MaxPixels, image.TokensCap
	}
	if video := patch.Video; video != nil {
		knobs.Videos, knobs.VideosMaxCount, knobs.VideoTokensEstimate = policyFor(video.Enabled), video.MaxFiles, video.TokensEstimate
	}
	if audio := patch.Audio; audio != nil {
		knobs.Audio, knobs.AudioMaxCount, knobs.AudioTokensEstimate = policyFor(audio.Enabled), audio.MaxFiles, audio.TokensEstimate
	}
	if file := patch.File; file != nil {
		knobs.Files, knobs.FilesMaxCount = policyFor(file.Enabled), file.MaxFiles
	}
	if generation := patch.VideoGeneration; generation != nil {
		knobs.VideoGeneration, knobs.VideoGenerationMaxPerHost, knobs.VideoGenerationMaxTokens = policyFor(generation.Enabled), generation.MaxRunningPerHost, generation.MaxTokens
	}
	return knobs
}

func policyFor(enabled *bool) *modalities.Policy {
	if enabled == nil {
		return nil
	}
	policy := modalities.Reject
	if *enabled {
		policy = modalities.Allow
	}
	return &policy
}

func (s *Server) modalityEntryFor(model string, profiles *filters.ProfileSet, snapshot chain.PhaseSnapshot) modalityEntry {
	settings := profiles.For(model).ModalitySettings()
	images, videos, audio, files, generation := settings.Images, settings.Videos, settings.Audio, settings.Files, settings.VideoGeneration
	imagesOn, videosOn, audioOn := images.Policy == modalities.Allow, videos.Policy == modalities.Allow, audio.Policy == modalities.Allow
	filesOn, generationOn := files.Policy == modalities.Allow, generation.Policy == modalities.Allow
	registered, onChain := snapshot.Models[model]
	return modalityEntry{
		Model:            model,
		OnChain:          onChain,
		InputModalities:  settings.Input(),
		OutputModalities: settings.Output(),
		ContextWindow:    imagesWindowOf(s.config.Load().For(model).Limits.ContextLength(registered.MaxModelLen)),
		Image:            imageModality{Enabled: &imagesOn, MaxFiles: &images.MaxCount, MaxPixels: &images.MaxPixels, TokensCap: &images.TokensCap},
		Video:            videoModality{Enabled: &videosOn, MaxFiles: &videos.MaxCount, TokensEstimate: &videos.TokensEstimate},
		Audio:            audioModality{Enabled: &audioOn, MaxFiles: &audio.MaxCount, TokensEstimate: &audio.TokensEstimate},
		File:             fileModality{Enabled: &filesOn, MaxFiles: &files.MaxCount},
		VideoGeneration:  videoGenerationModality{Enabled: &generationOn, MaxRunningPerHost: &generation.MaxPerHost, MaxTokens: &generation.MaxTokens},
	}
}

func imagesWindowOf(contextLength uint64) *imagesWindow {
	if contextLength == config.NoContextLength {
		return nil
	}
	limits := modalities.LimitsInWindow(contextLength)
	return &imagesWindow{Tokens: contextLength, MaxImages: limits.MaxImages, MaxPixelsPerImage: limits.MaxImagePixels}
}
