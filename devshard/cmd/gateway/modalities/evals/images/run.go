package images

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
)

const (
	chatPath              = "/v1/chat/completions"
	maxReplyBytes         = 4 << 20
	maxReportedReplyBytes = 300
	noAPIKey              = ""
	noProblem             = ""
	questionTemplate      = "Statement: %q\n\nDecide by the picture alone how it relates to the statement:\n- entailment: the picture shows that the statement is true;\n- contradiction: the picture shows that the statement is false;\n- neutral: the picture does not show enough to tell.\n\nAnswer with one word: entailment, contradiction or neutral."
	labelBoundaryChars    = " \t\r\n.,:;!?*_`\"'()[]"
)

// Options is one run: the gateway and the model to ask, and how many questions to have in flight.
type Options struct {
	Gateway   string
	APIKey    string
	Model     string
	MaxTokens int
	Parallel  int
	Client    *http.Client
}

// Verdict is the model's answer to one example; Problem says why there is none to read.
type Verdict struct {
	Example Example
	Got     Label
	Problem string
}

// IsRight reports an answer that names the gold label.
func (verdict Verdict) IsRight() bool { return verdict.Got == verdict.Example.Want }

type chatRequest struct {
	Model       string        `json:"model"`
	Messages    []chatMessage `json:"messages"`
	MaxTokens   int           `json:"max_tokens"`
	Temperature float64       `json:"temperature"`
}

type chatMessage struct {
	Role    string        `json:"role"`
	Content []ContentPart `json:"content"`
}

// ContentPart is one part of the user message a question is asked in.
type ContentPart struct {
	Type     string    `json:"type"`
	Text     string    `json:"text,omitempty"`
	ImageURL *imageURL `json:"image_url,omitempty"`
}

type imageURL struct {
	URL string `json:"url"`
}

type chatReply struct {
	Choices []struct {
		Message struct {
			Content string `json:"content"`
		} `json:"message"`
	} `json:"choices"`
}

// Ask puts every example to the model and returns the verdicts in the examples' order.
func Ask(ctx context.Context, options Options, examples []Example) []Verdict {
	verdicts := make([]Verdict, len(examples))
	slots := make(chan struct{}, max(options.Parallel, 1))
	var questions sync.WaitGroup
	for index, example := range examples {
		questions.Go(func() {
			slots <- struct{}{}
			defer func() { <-slots }()
			verdicts[index] = askOne(ctx, options, example)
		})
	}
	questions.Wait()
	return verdicts
}

func askOne(ctx context.Context, options Options, example Example) Verdict {
	answer, err := chat(ctx, options, example)
	if err != nil {
		return Verdict{Example: example, Got: Unreadable, Problem: err.Error()}
	}
	label := ReadLabel(answer)
	if label == Unreadable {
		return Verdict{Example: example, Got: label, Problem: fmt.Sprintf("the answer names no single label: %q", shortened(answer))}
	}
	return Verdict{Example: example, Got: label}
}

func chat(ctx context.Context, options Options, example Example) (string, error) {
	body, err := json.Marshal(chatRequest{
		Model:     options.Model,
		Messages:  []chatMessage{{Role: roleUser, Content: Question(example)}},
		MaxTokens: options.MaxTokens,
	})
	if err != nil {
		return "", err
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(options.Gateway, "/")+chatPath, bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Cache-Control", "no-cache")
	if options.APIKey != noAPIKey {
		request.Header.Set("Authorization", "Bearer "+options.APIKey)
	}
	response, err := options.Client.Do(request)
	if err != nil {
		return "", err
	}
	defer func() { _ = response.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxReplyBytes))
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("HTTP %d: %q", response.StatusCode, shortened(string(raw)))
	}
	var reply chatReply
	if err := json.Unmarshal(raw, &reply); err != nil {
		return "", fmt.Errorf("decoding the reply: %w", err)
	}
	if len(reply.Choices) == 0 {
		return "", fmt.Errorf("the reply has no choices")
	}
	return reply.Choices[0].Message.Content, nil
}

// Question is the content of the user message an example is asked in: its pictures in order, then the statement.
func Question(example Example) []ContentPart {
	parts := make([]ContentPart, 0, len(example.Pictures)+1)
	for _, picture := range example.Pictures {
		parts = append(parts, ContentPart{Type: partTypeImage, ImageURL: &imageURL{URL: picture.URL}})
	}
	return append(parts, ContentPart{Type: partTypeText, Text: fmt.Sprintf(questionTemplate, example.Hypothesis)})
}

// ReadLabel finds the one label an answer names; an answer that names none, or two different ones, is Unreadable.
func ReadLabel(answer string) Label {
	found := Unreadable
	for word := range strings.FieldsFuncSeq(strings.ToLower(answer), func(char rune) bool { return strings.ContainsRune(labelBoundaryChars, char) }) {
		label := Label(word)
		if label != Entailment && label != Contradiction && label != Neutral {
			continue
		}
		if found != Unreadable && found != label {
			return Unreadable
		}
		found = label
	}
	return found
}

func shortened(text string) string {
	if len(text) <= maxReportedReplyBytes {
		return text
	}
	return strings.ToValidUTF8(text[:maxReportedReplyBytes], "") + "..."
}
