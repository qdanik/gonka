// Package images is a golden set of visual entailment examples and the run that asks a gateway about them. See README.md.
package images

import (
	"embed"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"path"
)

var (
	//go:embed golden.json files
	goldenFiles embed.FS

	mediaTypes = map[string]string{".png": "image/png", ".jpg": "image/jpeg", ".webp": "image/webp", ".gif": "image/gif"}
)

type goldenGroup struct {
	ID            string   `json:"id"`
	Hypothesis    string   `json:"hypothesis"`
	Entailment    []string `json:"entailment"`
	Contradiction []string `json:"contradiction"`
	Neutral       []string `json:"neutral"`
}

// Example is one visual entailment question: the pictures are the premise, Hypothesis the statement and Want its gold label.
type Example struct {
	Group      string
	Hypothesis string
	Want       Label
	Pictures   []Picture
}

// Picture is one file of the premise, with the data: URL a chat request carries it in.
type Picture struct {
	Name string
	URL  string
}

// Load reads the golden set, three examples a statement.
func Load() ([]Example, error) {
	raw, err := goldenFiles.ReadFile("golden.json")
	if err != nil {
		return nil, fmt.Errorf("reading the golden set: %w", err)
	}
	var groups []goldenGroup
	if err := json.Unmarshal(raw, &groups); err != nil {
		return nil, fmt.Errorf("decoding the golden set: %w", err)
	}
	var examples []Example
	for _, group := range groups {
		for _, premise := range []struct {
			label Label
			names []string
		}{{Entailment, group.Entailment}, {Contradiction, group.Contradiction}, {Neutral, group.Neutral}} {
			pictures, err := loadPictures(premise.names)
			if err != nil {
				return nil, fmt.Errorf("%s, %s: %w", group.ID, premise.label, err)
			}
			examples = append(examples, Example{Group: group.ID, Hypothesis: group.Hypothesis, Want: premise.label, Pictures: pictures})
		}
	}
	return examples, nil
}

func loadPictures(names []string) ([]Picture, error) {
	if len(names) == 0 {
		return nil, fmt.Errorf("no pictures")
	}
	pictures := make([]Picture, 0, len(names))
	for _, name := range names {
		mediaType, known := mediaTypes[path.Ext(name)]
		if !known {
			return nil, fmt.Errorf("%s is not a PNG, JPEG, WebP or GIF file", name)
		}
		raw, err := goldenFiles.ReadFile(path.Join("files", name))
		if err != nil {
			return nil, fmt.Errorf("reading a picture: %w", err)
		}
		pictures = append(pictures, Picture{Name: name, URL: "data:" + mediaType + ";base64," + base64.StdEncoding.EncodeToString(raw)})
	}
	return pictures, nil
}
