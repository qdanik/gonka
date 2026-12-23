package modalities

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"slices"
	"strings"
)

// How a media part's URL is written. See README.md, "Parts".
const (
	dataURLScheme       = "data:"
	dataURLBase64Marker = ";base64,"
	base64LineBreaks    = "\r\n"
	mediaTypeSeparator  = ", "
)

var (
	errNotBase64 = errors.New("is not valid base64")

	imageDetails = map[string]struct{}{"auto": {}, "low": {}, "high": {}}

	imageFiles = fileKind{
		supported: "PNG, JPEG, WebP or GIF", check: checkImageFile,
		mediaTypes: []string{"image/png", "image/jpeg", "image/jpg", "image/webp", "image/gif"},
	}
	videoFiles = fileKind{supported: "MP4 or WebM", check: checkVideoFile, mediaTypes: []string{"video/mp4", "video/webm"}}
)

// Part is a checked image or video content part, rebuilt from its known fields alone.
type Part map[string]any

type fileKind struct {
	mediaTypes []string
	supported  string
	check      func(file []byte) (pixels int, err error)
}

// MentionedIn reports a raw request body that seems to carry a file, for a caller that must not keep one.
func MentionedIn(body []byte) bool {
	return slices.ContainsFunc([]string{partTypeImage, partTypeVideo, dataURLBase64Marker}, func(marker string) bool {
		return bytes.Contains(body, []byte(marker))
	})
}

// Accept checks one content part of a user message and counts its file into the request's usage. A part of another type, or of a kind the model does not take, is left for the text rules.
func (settings Settings) Accept(part map[string]any, usage *Usage) (accepted Part, isMedia bool, err error) {
	switch {
	case part["type"] == partTypeImage && settings.Images.Policy == Allow:
		accepted, err = settings.acceptImage(part, usage)
	case part["type"] == partTypeVideo && settings.Videos.Policy == Allow:
		accepted, err = settings.acceptVideo(part, usage)
	default:
		return nil, false, nil
	}
	return accepted, true, err
}

func (settings Settings) acceptImage(part map[string]any, usage *Usage) (Part, error) {
	source, url, pixels, err := imageFiles.read(part, partTypeImage)
	if err != nil {
		return nil, err
	}
	accepted := map[string]any{"url": url}
	if detail := source["detail"]; detail != nil {
		name, _ := detail.(string)
		if _, known := imageDetails[name]; !known {
			return nil, fmt.Errorf("%s.detail must be auto, low or high", partTypeImage)
		}
		accepted["detail"] = name
	}
	*usage, err = usage.withImage(settings.Images, pixels, len(url))
	return Part{"type": partTypeImage, partTypeImage: accepted}, err
}

func (settings Settings) acceptVideo(part map[string]any, usage *Usage) (Part, error) {
	_, url, _, err := videoFiles.read(part, partTypeVideo)
	if err != nil {
		return nil, err
	}
	*usage, err = usage.withVideo(settings.Videos, len(url))
	return Part{"type": partTypeVideo, partTypeVideo: map[string]any{"url": url}}, err
}

func (kind fileKind) read(part map[string]any, partType string) (source map[string]any, url string, pixels int, err error) {
	source, isObject := part[partType].(map[string]any)
	if !isObject {
		return nil, "", noPixels, fmt.Errorf("%s must be an object with a url", partType)
	}
	url, isText := source["url"].(string)
	if !isText {
		return nil, "", noPixels, fmt.Errorf("%s.url must be a string", partType)
	}
	pixels, err = kind.checkURL(url)
	if err != nil {
		return nil, "", noPixels, fmt.Errorf("%s.url %w", partType, err)
	}
	return source, url, pixels, nil
}

func (kind fileKind) checkURL(url string) (pixels int, err error) {
	described, isDataURL := strings.CutPrefix(url, dataURLScheme)
	if !isDataURL {
		return noPixels, errors.New("must be a base64 data: URL; remote URLs are not supported")
	}
	mediaType, payload, isBase64 := strings.Cut(described, dataURLBase64Marker)
	if !isBase64 || !slices.Contains(kind.mediaTypes, strings.ToLower(mediaType)) {
		return noPixels, fmt.Errorf("must start with data:<type>;base64, where <type> is one of %s", strings.Join(kind.mediaTypes, mediaTypeSeparator))
	}
	if strings.ContainsAny(payload, base64LineBreaks) {
		return noPixels, errNotBase64
	}
	file, err := base64.StdEncoding.DecodeString(payload)
	if err != nil {
		return noPixels, errNotBase64
	}
	pixels, err = kind.check(file)
	if errors.Is(err, errUnsupportedFile) {
		return noPixels, fmt.Errorf("%w: send %s", err, kind.supported)
	}
	return pixels, err
}
