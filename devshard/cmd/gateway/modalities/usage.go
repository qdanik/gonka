package modalities

import "fmt"

// NoTokens is the estimate of a request without media.
const NoTokens uint64 = 0

// Usage is the media one request carries: how many files of each kind, the pixels of its images, the bytes of the files' URLs and the prompt tokens each kind is estimated at. See README.md, "Tokens".
type Usage struct {
	Images             int
	Videos             int
	Pixels             int
	LargestImagePixels int
	URLBytes           int
	ImageTokens        uint64
	VideoTokens        uint64
}

// EstimatedTokens is the estimate of all the media together, NoTokens without any.
func (usage Usage) EstimatedTokens() uint64 { return usage.ImageTokens + usage.VideoTokens }

// IsEmpty reports a request that carries text alone.
func (usage Usage) IsEmpty() bool { return usage == Usage{} }

func (usage Usage) withImage(settings ImageSettings, pixels, urlBytes int) (Usage, error) {
	usage.Images++
	usage.Pixels += pixels
	usage.LargestImagePixels = max(usage.LargestImagePixels, pixels)
	usage.URLBytes += urlBytes
	usage.ImageTokens += min(tokensOf(pixels), settings.TokensCap)
	if usage.Images > settings.MaxCount {
		return usage, fmt.Errorf("%s is past the %d images this model takes in one request", partTypeImage, settings.MaxCount)
	}
	if usage.Pixels > settings.MaxPixels {
		return usage, fmt.Errorf("%s brings the images to %d pixels together; this model takes at most %d in one request", partTypeImage, usage.Pixels, settings.MaxPixels)
	}
	return usage, nil
}

func tokensOf(pixels int) uint64 {
	return uint64((pixels + pixelsPerToken - 1) / pixelsPerToken)
}

func (usage Usage) withVideo(settings VideoSettings, urlBytes int) (Usage, error) {
	usage.Videos++
	usage.URLBytes += urlBytes
	usage.VideoTokens += settings.TokensEstimate
	if usage.Videos > settings.MaxCount {
		return usage, fmt.Errorf("%s is past the %d videos this model takes in one request", partTypeVideo, settings.MaxCount)
	}
	return usage, nil
}
