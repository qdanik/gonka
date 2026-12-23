package filters

import (
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"devshard"
	"devshard/cmd/gateway/modalities"
)

const cuttableBytes = 6000

func paddedImageURL(t testing.TB, bytes int) string {
	return mediaDataURL("image/png", pngSample(t)+strings.Repeat("\xfb\xff\x3e\x17", bytes/4))
}

func exactImageURL(t testing.TB, length int) string {
	prefix, payload, _ := strings.Cut(paddedImageURL(t, cuttableBytes), ",")
	return prefix + "," + payload[:length-len(prefix)-1]
}

func imagePart(url string) string {
	return `{"type":"image_url","image_url":{"url":"` + url + `","detail":"low"}}`
}

func askingAbout(role, content string) string {
	return `{"model":"qwen","temperature":0.70,"max_tokens":100,"seed":12345678901234567, "messages":[{"role":"system","content":"a <b> & \u2028 \u00e9 é"},{"role":"` + role + `","content":` + content + `}]}`
}

func mediaOptions(t testing.TB, images modalities.Policy) Options {
	profile := composeForTest(t, presetsTestQwenModel, ModelSetting{Filters: mediaKnobs(images, images)})
	return Options{Profiles: NewProfileSet(map[string]*Profile{"qwen": profile}), DefaultMaxTokens: 100, MaxTokensCap: 1000}
}

func sameAsTheWholeBody(t *testing.T, body string, options Options) (answeredByTheCut bool) {
	t.Helper()
	want, wantErr := normalizeWhole([]byte(body), options)
	got, gotErr := NormalizeRequest([]byte(body), options)
	require.Equal(t, wantErr, gotErr)
	require.Equal(t, string(want.Body), string(got.Body))
	if gotErr == nil {
		wantHash, err := devshard.CanonicalPromptHash(want.Body)
		require.NoError(t, err)
		gotHash, err := got.PromptHash()
		require.NoError(t, err)
		require.Equal(t, wantHash, gotHash)
		wantText, wantTextErr := PromptText(want.Body)
		gotText, gotTextErr := PromptText(got.TextBody())
		require.Equal(t, wantTextErr, gotTextErr)
		require.Equal(t, wantText, gotText)
	}
	answeredByTheCut = got.promptHash != nil
	require.True(t, !answeredByTheCut || modalities.CarriesFile(got.Body), "a body with a file is seen as one")
	got.promptHash, got.textBody = nil, nil
	require.Equal(t, want, got)
	return answeredByTheCut
}

// Test flow:
//  1. Normalise a body of each shape twice: as the gateway does, and with today's rules over the whole body.
//  2. Assert the body, the hash, the prompt text, the error and the counted fields are equal.
//  3. Assert which shapes the cut answered, so a row that silently took the other path is seen.
func TestACutBodyNormalisesAsTheWholeOne(t *testing.T) {
	url, other := paddedImageURL(t, cuttableBytes), paddedImageURL(t, 2*cuttableBytes)
	text := `{"type":"text","text":"what <is> it \"q\" ABCDEFGHIJKLMNOPQRSTUVWXYZ0000"}`

	for name, testCase := range map[string]struct {
		body  string
		isCut bool
	}{
		"one file":                    {askingAbout("user", "["+text+","+imagePart(url)+"]"), true},
		"several files":               {askingAbout("user", "["+imagePart(url)+","+text+","+imagePart(other)+"]"), true},
		"the same file twice":         {askingAbout("user", "["+imagePart(url)+","+imagePart(url)+"]"), true},
		"a small file beside":         {askingAbout("user", "["+imagePart(paddedImageURL(t, 0))+","+imagePart(url)+"]"), true},
		"an unknown field beside":     {askingAbout("user", `[{"type":"image_url","x":1,"image_url":{"url":"`+url+`","y":2}}]`), true},
		"an upper case type":          {askingAbout("user", "["+imagePart(strings.Replace(url, "image/png", "IMAGE/PNG", 1))+"]"), true},
		"in extra_body":               {`{"model":"qwen","extra_body":` + askingAbout("user", "["+imagePart(url)+"]") + `}`, true},
		"trailing data":               {askingAbout("user", "["+imagePart(url)+"]") + ` {"a":1}`, true},
		"a file in the trailing data": {askingAbout("user", "["+imagePart(url)+"]") + `"` + url + `"`, false},
		"just over the threshold":     {askingAbout("user", "["+imagePart(exactImageURL(t, mediaCutFloor+2))+"]"), true},
		"just under the threshold":    {askingAbout("user", "["+imagePart(exactImageURL(t, mediaCutFloor-2))+"]"), false},
		"repeated url keys":           {askingAbout("user", `[{"type":"image_url","image_url":{"url":"`+url+`","url":"`+other+`"}}]`), false},
		"repeated messages keys":      {strings.Replace(askingAbout("user", "["+imagePart(url)+"]"), `"messages"`, `"messages":[{"role":"user","content":[`+imagePart(other)+`]}],"messages"`, 1), false},
		"as an object key":            {askingAbout("user", `[{"`+url+`":1,"type":"text","text":"a"}]`), false},
		"a whole text":                {askingAbout("user", `"`+url+`"`), false},
		"a text part":                 {askingAbout("user", `[{"type":"text","text":"`+url+`"},`+imagePart(url)+"]"), false},
		"quoted inside a text":        {askingAbout("user", `"see \"`+url+`\" and \"`+url+`"`), false},
		"in a system message":         {askingAbout("system", "["+imagePart(url)+"]"), false},
		"in an assistant message":     {askingAbout("assistant", "["+imagePart(url)+"]"), false},
		"in a tool result":            {askingAbout("tool", "["+imagePart(url)+"]"), false},
		"escaped slashes":             {askingAbout("user", "["+imagePart(strings.ReplaceAll(url, "/", `\/`))+"]"), false},
		"an unsupported file":         {askingAbout("user", "["+imagePart(strings.Replace(url, "image/png", "image/tiff", 1))+"]"), false},
		"another type than the file":  {askingAbout("user", "["+imagePart(strings.Replace(url, "image/png", "video/mp4", 1))+"]"), false},
		"broken base64":               {askingAbout("user", "["+imagePart(url[:len(url)-1]+"=A")+"]"), false},
		"no file in the base64":       {askingAbout("user", "["+imagePart("data:image/png;base64,"+strings.Repeat("QUJD", cuttableBytes))+"]"), false},
		"an unknown parameter":        {strings.Replace(askingAbout("user", "["+imagePart(url)+"]"), `"seed"`, `"sead"`, 1), false},
		"cut short":                   {askingAbout("user", "["+imagePart(url)+"]")[:len(url)+200], false},
		"cut inside the file":         {askingAbout("user", "["+imagePart(url)+"]")[:len(url)], false},
		"over the size limit":         {askingAbout("user", "["+imagePart(paddedImageURL(t, MaxBodyBytes))+"]"), false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, testCase.isCut, sameAsTheWholeBody(t, testCase.body, mediaOptions(t, modalities.Allow)))
			require.False(t, sameAsTheWholeBody(t, testCase.body, mediaOptions(t, modalities.Reject)), "a model that takes no files")
		})
	}
}

// Test flow:
//  1. Take the request of every corpus case and the normalised body of every golden, each as it is and with a message that holds a file put first.
//  2. Normalise each both ways, for a model with the case's own profile that also takes files.
//  3. Assert both ways answer alike, and that the cut answered every one that holds a file and is accepted.
func TestTheCorpusNormalisesAlikeWithAndWithoutTheCut(t *testing.T) {
	names, err := filepath.Glob("testdata/corpus/*.json")
	require.NoError(t, err)
	fileMessage := `{"role":"user","content":[` + imagePart(paddedImageURL(t, cuttableBytes)) + `]},`
	messages := regexp.MustCompile(`^(\s*\{(?s:.*?)"messages":\s*\[)`)
	bodies, cut := 0, 0
	for _, name := range names {
		var testCase parityCase
		var golden parityGolden
		readJSON(t, name, &testCase)
		readJSON(t, strings.Replace(name, "corpus", "goldens", 1), &golden)
		normalised, err := base64.StdEncoding.DecodeString(golden.BodyBase64)
		require.NoError(t, err)
		profile := composeForTest(t, testCase.RoutedModel, ModelSetting{Filters: mediaKnobs(modalities.Allow, modalities.Allow)})
		options := Options{
			Admin: testCase.Admin, DefaultMaxTokens: testCase.DefaultMaxTokens, MaxTokensCap: testCase.MaxTokensCap, RoutedModel: testCase.RoutedModel,
			Profiles: NewProfileSet(map[string]*Profile{testCase.RoutedModel: profile}),
		}
		for _, body := range []string{string(testCase.Body), string(normalised)} {
			require.False(t, sameAsTheWholeBody(t, body, options), name)
			withFile := messages.ReplaceAllString(body, "${1}"+fileMessage)
			_, refused := normalizeWhole([]byte(withFile), options)
			answeredByTheCut := sameAsTheWholeBody(t, withFile, options)
			require.Equal(t, refused == nil && withFile != body, answeredByTheCut, name)
			bodies += 2
			if answeredByTheCut {
				cut++
			}
		}
	}
	t.Logf("%d bodies, %d answered by the cut", bodies, cut)
	require.NotZero(t, cut)
}

func readJSON(t *testing.T, name string, target any) {
	t.Helper()
	raw, err := os.ReadFile(name)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(raw, target))
}

// Test flow:
//  1. Take a request body with @ where a long file stands, and let the fuzzer change everything around it.
//  2. Assert the gateway answers as it does for the whole body.
func FuzzACutBodyNormalisesAsTheWholeOne(f *testing.F) {
	for _, content := range []string{
		"[" + imagePart("@") + "]",
		`[{"type":"text","text":"a"},` + imagePart("@") + "," + imagePart("@") + "]",
		`"@"`, `"\"@\""`, `[{"type":"image_url","image_url":{"url":"@","url":"@"}}]`,
	} {
		f.Add(askingAbout("user", content))
		f.Add(`{"model":"qwen","extra_body":` + askingAbout("assistant", content) + `}`)
	}
	url := paddedImageURL(f, cuttableBytes)
	options := mediaOptions(f, modalities.Allow)
	f.Fuzz(func(t *testing.T, template string) {
		sameAsTheWholeBody(t, strings.ReplaceAll(template, "@", url), options)
	})
}
