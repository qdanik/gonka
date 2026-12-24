package images

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"devshard/cmd/gateway/internal/leakcheck"
)

const imagesTestParallel = 4

func TestMain(m *testing.M) { leakcheck.VerifyTestMain(m) }

func loadExamples(t *testing.T) []Example {
	t.Helper()
	examples, err := Load()
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	return examples
}

func askTestGateway(t *testing.T, examples []Example, answer func(request chatRequest) (int, string)) []Verdict {
	t.Helper()
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request chatRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Errorf("decoding the request: %v", err)
		}
		status, content := answer(request)
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]any{"choices": []any{map[string]any{"message": map[string]any{"content": content}}}})
	}))
	defer gateway.Close()
	return Ask(t.Context(), Options{Gateway: gateway.URL + "/", Model: "m", MaxTokens: 16, Parallel: imagesTestParallel, Client: gateway.Client()}, examples)
}

func accuracyOf(t *testing.T, verdicts []Verdict) float64 {
	t.Helper()
	accuracy, err := Report(io.Discard, verdicts)
	if err != nil {
		t.Fatalf("Report(): %v", err)
	}
	return accuracy
}

// Test flow:
//  1. Load the golden set and group its examples by statement.
//  2. Assert each statement comes with all three labels, each over different pictures: only the pictures tell the answers apart.
func TestEveryStatementHasAllThreeLabels(t *testing.T) {
	premises := map[string]map[string]Label{}
	for _, example := range loadExamples(t) {
		names := make([]string, 0, len(example.Pictures))
		for _, picture := range example.Pictures {
			names = append(names, picture.Name)
		}
		if premises[example.Hypothesis] == nil {
			premises[example.Hypothesis] = map[string]Label{}
		}
		premises[example.Hypothesis][strings.Join(names, "+")] = example.Want
	}
	for hypothesis, labels := range premises {
		got := make([]Label, 0, len(labels))
		for _, label := range labels {
			got = append(got, label)
		}
		slices.Sort(got)
		if !slices.Equal(got, []Label{Contradiction, Entailment, Neutral}) {
			t.Errorf("%q has labels %v over distinct pictures, want one of each", hypothesis, got)
		}
	}
}

// Test flow:
//  1. Put the golden set to a gateway whose model answers from the question's words alone, always the same label for the same words.
//  2. Assert it scores exactly one third, whichever label it prefers.
func TestAModelThatDoesNotSeeThePicturesScoresAThird(t *testing.T) {
	examples := loadExamples(t)
	for _, label := range []Label{Entailment, Contradiction, Neutral} {
		verdicts := askTestGateway(t, examples, func(chatRequest) (int, string) { return http.StatusOK, string(label) })
		if got := accuracyOf(t, verdicts); got != blindAccuracy {
			t.Errorf("always %s: accuracy = %v, want a third", label, got)
		}
	}
}

// Test flow:
//  1. Put the golden set to a gateway whose model recognises each question by its pictures and its statement.
//  2. Assert every verdict is right, in the examples' order: the pictures arrive whole and in order, before the statement.
func TestAModelThatSeesThePicturesScoresFully(t *testing.T) {
	examples := loadExamples(t)
	verdicts := askTestGateway(t, examples, func(request chatRequest) (int, string) {
		for _, example := range examples {
			asked, _ := json.Marshal(request.Messages[0].Content)
			expected, _ := json.Marshal(Question(example))
			if string(asked) == string(expected) {
				return http.StatusOK, "**" + strings.ToUpper(string(example.Want)) + "**."
			}
		}
		return http.StatusBadRequest, ""
	})
	for index, verdict := range verdicts {
		if !verdict.IsRight() || verdict.Example.Group != examples[index].Group {
			t.Errorf("verdict %d = %s %s, problem %q", index, verdict.Example.Group, verdict.Got, verdict.Problem)
		}
	}
}

// Test flow:
//  1. Put one example to a gateway that refuses it, and to one whose model answers in prose.
//  2. Assert both verdicts are wrong and carry the reason.
func TestAFailedQuestionIsWrongAndSaysWhy(t *testing.T) {
	example := loadExamples(t)[:1]
	for want, answer := range map[string]func(chatRequest) (int, string){
		"HTTP 400":        func(chatRequest) (int, string) { return http.StatusBadRequest, "images are off" },
		"no single label": func(chatRequest) (int, string) { return http.StatusOK, "I see an orange cat" },
	} {
		verdict := askTestGateway(t, example, answer)[0]
		if verdict.IsRight() || verdict.Got != Unreadable || !strings.Contains(verdict.Problem, want) {
			t.Errorf("verdict = %+v, want unreadable with %q", verdict.Got, want)
		}
	}
}

// Test flow:
//  1. Read labels from answers in several shapes.
//  2. Assert one named label is found whatever surrounds it, and none or two different ones are unreadable.
func TestReadLabel(t *testing.T) {
	for answer, want := range map[string]Label{
		"entailment":                         Entailment,
		"Answer: **Contradiction**.":         Contradiction,
		"\nneutral\n":                        Neutral,
		"Neutral. The label is neutral.":     Neutral,
		"entailment or contradiction":        Unreadable,
		"":                                   Unreadable,
		"The picture shows a cat.":           Unreadable,
		"neutrality is not one of the words": Unreadable,
	} {
		if got := ReadLabel(answer); got != want {
			t.Errorf("ReadLabel(%q) = %s, want %s", answer, got, want)
		}
	}
}
