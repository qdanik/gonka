package video

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net"
	"net/http"
	"net/url"
	"strconv"
)

const (
	committedPath = "/v1/videos/committed"

	maxVideoSize     = 512 << 20
	maxMessageLength = 500
)

var (
	errVideoGone     = errors.New("the ML node does not know the video")
	errVideoTooLarge = errors.New("the video is larger than a host keeps")
	errVideoEmpty    = errors.New("the ML node returned an empty video")
)

// node is the ML node's video plugin: it makes a video in one call that lasts until it is done, hands over the file, opens a step for another host, and checks another host's video.
type node struct {
	client   *http.Client
	endpoint string
}

// Commitment names a finished video on the ML node that made it. Root is a hash over every step of the generation, the request and the file.
type Commitment struct {
	ID   string `json:"id"`
	Root string `json:"root"`
}

// committed is the ML node's answer to a finished video. Request stays the node's own JSON: a check compares it by value, and 24.0 is not 24 there.
type committed struct {
	Request    json.RawMessage `json:"request"`
	Commitment Commitment      `json:"commitment"`
}

// create returns the raw response, so the caller can tell whether the node began the video.
func (n node) create(ctx context.Context, request Request) (*http.Response, error) {
	var body bytes.Buffer
	form := multipart.NewWriter(&body)
	for _, field := range request.formFields() {
		if err := form.WriteField(field[0], field[1]); err != nil {
			return nil, fmt.Errorf("encode video request: %w", err)
		}
	}
	if err := form.Close(); err != nil {
		return nil, fmt.Errorf("encode video request: %w", err)
	}
	return n.call(ctx, http.MethodPost, committedPath, form.FormDataContentType(), &body)
}

func (r Request) formFields() [][2]string {
	fields := [][2]string{
		{"model", r.Model},
		{"prompt", r.Prompt},
		{"size", fmt.Sprintf("%dx%d", r.Width, r.Height)},
		{"aspect_ratio", r.closestAspectRatio()},
		{"seconds", strconv.FormatUint(r.Seconds, 10)},
		{"fps", strconv.FormatUint(r.FPS, 10)},
	}
	if r.NegativePrompt != "" {
		fields = append(fields, [2]string{"negative_prompt", r.NegativePrompt})
	}
	if r.NumInferenceSteps != nil {
		fields = append(fields, [2]string{"num_inference_steps", strconv.FormatUint(*r.NumInferenceSteps, 10)})
	}
	if r.GuidanceScale != nil {
		fields = append(fields, [2]string{"guidance_scale", strconv.FormatFloat(*r.GuidanceScale, 'g', -1, 64)})
	}
	if r.Seed != nil {
		fields = append(fields, [2]string{"seed", strconv.FormatInt(*r.Seed, 10)})
	}
	return fields
}

func (n node) download(ctx context.Context, videoID string, destination io.Writer) (int64, error) {
	response, err := n.call(ctx, http.MethodGet, committedPath+"/"+url.PathEscape(videoID)+contentSuffix, "", nil)
	if err != nil {
		return 0, fmt.Errorf("download the video: %w", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode == http.StatusNotFound {
		return 0, errVideoGone
	}
	if response.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("download the video: the ML node answered %d", response.StatusCode)
	}
	size, err := io.Copy(destination, io.LimitReader(response.Body, maxVideoSize+1))
	switch {
	case err != nil:
		return 0, fmt.Errorf("download the video: %w", err)
	case size == 0:
		return 0, errVideoEmpty
	case size > maxVideoSize:
		return 0, errVideoTooLarge
	}
	return size, nil
}

func (n node) call(ctx context.Context, method, path, contentType string, body io.Reader) (*http.Response, error) {
	request, err := http.NewRequestWithContext(ctx, method, n.endpoint+path, body)
	if err != nil {
		return nil, err
	}
	if contentType != "" {
		request.Header.Set("Content-Type", contentType)
	}
	return n.client.Do(request)
}

// tookNoVideo reports a node that cannot have begun the video: it was not reached, or it answered 503, which comes before the generation.
func tookNoVideo(answered *http.Response, err error) bool {
	if err != nil {
		var network *net.OpError
		return errors.As(err, &network) && network.Op == "dial"
	}
	return answered.StatusCode == http.StatusServiceUnavailable
}

func readCommitted(body io.Reader) (committed, error) {
	var made committed
	if err := json.NewDecoder(io.LimitReader(body, maxRecordSize)).Decode(&made); err != nil {
		return committed{}, fmt.Errorf("read the ML node's commitment: %w", err)
	}
	if made.Commitment.ID == "" || made.Commitment.Root == "" {
		return committed{}, errors.New("the ML node committed to no video")
	}
	return made, nil
}

// readNodeMessage takes the message out of an error answer; FastAPI and OpenAI-style bodies both occur.
func readNodeMessage(body io.Reader) string {
	raw, err := io.ReadAll(io.LimitReader(body, maxRecordSize))
	if err != nil {
		return ""
	}
	var answer struct {
		Detail  any    `json:"detail"`
		Message string `json:"message"`
		Error   struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if json.Unmarshal(raw, &answer) != nil {
		return ""
	}
	for _, message := range []string{answer.Error.Message, answer.Message, detailText(answer.Detail)} {
		if message != "" {
			return shortMessage(message)
		}
	}
	return ""
}

func detailText(detail any) string {
	if detail == nil {
		return ""
	}
	if text, isText := detail.(string); isText {
		return text
	}
	encoded, err := json.Marshal(detail)
	if err != nil {
		return ""
	}
	return string(encoded)
}

func shortMessage(message string) string {
	if characters := []rune(message); len(characters) > maxMessageLength {
		return string(characters[:maxMessageLength])
	}
	return message
}
