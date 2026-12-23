package modalities

import (
	"encoding/base64"
	"encoding/binary"
	"maps"
	"strings"
	"testing"
)

const (
	streamedLength = "\xff\xff\xff\xff"
	mp3Frame128    = 417
)

func wavChunk(name, content string) string {
	return name + string(binary.LittleEndian.AppendUint32(nil, uint32(len(content)))) + content + strings.Repeat("\x00", len(content)%2)
}

func riffWave(chunks string) string { return wavChunk("RIFF", "WAVE"+chunks) }

func wavFormatChunk(channels uint16, rate uint32) string {
	format := binary.LittleEndian.AppendUint16([]byte("\x01\x00"), channels)
	return wavChunk("fmt ", string(binary.LittleEndian.AppendUint32(format, rate))+"\x00\x00\x00\x00\x02\x00\x10\x00")
}

func wavFile() string { return riffWave(wavFormatChunk(1, 16_000) + wavChunk("data", "samples!")) }

func mp3File() string { return "\xff\xfb\x90\x00" + strings.Repeat("\x00", mp3Frame128-4) }

func audioPart(format, file string) map[string]any {
	return map[string]any{"type": "input_audio", "input_audio": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(file)), "format": format}}
}

// Test flow:
//  1. Check WAV and MP3 files as encoders write them: extra chunks, an odd chunk, open lengths, a RIFF length that is the file's or a placeholder, the rate bounds, a first frame cut short, tags with and without a footer, each MPEG version.
//  2. Assert each is accepted.
func TestAudioFilesAHostCanOpenAreAccepted(t *testing.T) {
	samples := wavChunk("data", "samples!")
	for name, testCase := range map[string]struct{ format, file string }{
		"wav":                       {"wav", wavFile()},
		"wav with a note first":     {"wav", riffWave(wavChunk("LIST", "odd") + wavFormatChunk(2, 44_100) + samples)},
		"wav with a note last":      {"wav", riffWave(wavFormatChunk(1, 16_000) + samples + wavChunk("LIST", "note"))},
		"wav from a stream":         {"wav", "RIFF" + streamedLength + "WAVE" + wavFormatChunk(1, 16_000) + "data" + streamedLength + "samples!"},
		"wav at the lowest rate":    {"wav", riffWave(wavFormatChunk(1, 8_000) + samples)},
		"wav at the highest rate":   {"wav", riffWave(wavFormatChunk(1, 192_000) + samples)},
		"wav of the file's length":  {"wav", "RIFF\x34\x00\x00\x00" + wavFile()[8:]},
		"wav of a placeholder":      {"wav", "RIFF\xff\xff\xff\x7f" + wavFile()[8:]},
		"wav of no length":          {"wav", "RIFF\x00\x00\x00\x00" + wavFile()[8:]},
		"wav without final padding": {"wav", "RIFF" + streamedLength + "WAVE" + wavFormatChunk(1, 16_000) + "data\x03\x00\x00\x00odd"},
		"mp3":                       {"mp3", mp3File()},
		"mp3 cut in its frame":      {"mp3", mp3File()[:mp3Frame128-1]},
		"mp3 with a tag":            {"mp3", "ID3\x04\x00\x00\x00\x00\x01\x00" + strings.Repeat("t", 128) + mp3File()},
		"mp3 with a tag and footer": {"mp3", "ID3\x04\x00\x10\x00\x00\x00\x02tt" + strings.Repeat("f", 10) + mp3File()},
		"mp3 of version 2":          {"mp3", "\xff\xf3\x80\x00" + strings.Repeat("\x00", 208-4)},
		"mp3 of version 2.5":        {"mp3", "\xff\xe3\x18\x00" + strings.Repeat("\x00", 72-4)},
	} {
		if err := audioFormats[testCase.format]([]byte(testCase.file)); err != nil {
			t.Errorf("%s: check = %v, want nil", name, err)
		}
	}
}

// Test flow:
//  1. Check files of another format, cut short, without a needed chunk, or with a rate or a header field no decoder should be given.
//  2. Assert each is refused for its own reason.
func TestAudioFilesAHostCannotOpenAreRefused(t *testing.T) {
	const unsupported, broken = "not a supported", "cut-off"
	format, samples := wavFormatChunk(1, 16_000), wavChunk("data", "samples!")
	for name, testCase := range map[string]struct{ format, file, want string }{
		"wav of nothing":            {"wav", "", unsupported},
		"wav that is a webp":        {"wav", "RIFF\x04\x00\x00\x00WEBP", unsupported},
		"wav cut short":             {"wav", wavFile()[:40], broken},
		"wav stream cut in a chunk": {"wav", "RIFF" + streamedLength + "WAVE" + format + "data\xff\x00\x00\x00short", broken},
		"wav without samples":       {"wav", riffWave(format), broken},
		"wav of empty samples":      {"wav", riffWave(format + wavChunk("data", "")), broken},
		"wav stream of no samples":  {"wav", "RIFF" + streamedLength + "WAVE" + format + "data" + streamedLength, broken},
		"wav without a format":      {"wav", riffWave(samples + format), broken},
		"wav of a short format":     {"wav", riffWave(wavChunk("fmt ", "\x01\x00\x01\x00") + samples), broken},
		"wav without channels":      {"wav", riffWave(wavFormatChunk(0, 16_000) + samples), broken},
		"wav below the lowest rate": {"wav", riffWave(wavFormatChunk(1, 7_999) + samples), "7999 samples a second"},
		"wav past the highest rate": {"wav", riffWave(wavFormatChunk(1, 192_001) + samples), "192001 samples a second"},
		"mp3 of nothing":            {"mp3", "", unsupported},
		"mp3 of text":               {"mp3", "just a few words", unsupported},
		"mp3 of layer II":           {"mp3", "\xff\xfd" + mp3File()[2:], unsupported},
		"mp3 of a reserved version": {"mp3", "\xff\xeb" + mp3File()[2:], unsupported},
		"mp3 of a reserved bitrate": {"mp3", "\xff\xfb\xf0" + mp3File()[3:], unsupported},
		"mp3 of an open bitrate":    {"mp3", "\xff\xfb\x00" + mp3File()[3:], unsupported},
		"mp3 of a reserved rate":    {"mp3", "\xff\xfb\x9c" + mp3File()[3:], unsupported},
		"mp3 tag alone":             {"mp3", "ID3\x04\x00\x00", broken},
		"mp3 tag past the end":      {"mp3", "ID3\x04\x00\x00\x7f\x7f\x7f\x7f" + mp3File(), broken},
	} {
		if err := audioFormats[testCase.format]([]byte(testCase.file)); err == nil || !strings.Contains(err.Error(), testCase.want) {
			t.Errorf("%s: check = %v, want an error containing %q", name, err, testCase.want)
		}
	}
}

// Test flow:
//  1. Accept an audio part with fields a client must not send on, for a model that takes exactly one clip.
//  2. Assert the part keeps its data and format alone, and the usage counts one clip, its base64 bytes and the flat estimate.
func TestAnAudioPartIsRebuiltAndCounted(t *testing.T) {
	part := audioPart("wav", wavFile())
	source := part["input_audio"].(map[string]any)
	want := maps.Clone(source)
	part["uuid"], source["uuid"] = "shared", "shared"
	settings := openSettings()
	settings.Audio.MaxCount = 1
	var usage Usage

	accepted, isMedia, err := settings.Accept(part, &usage, wholeURL)

	if err != nil || !isMedia {
		t.Fatalf("Accept() = media %t, error %v; want an accepted part", isMedia, err)
	}
	if fields, _ := accepted["input_audio"].(map[string]any); len(accepted) != 2 || accepted["type"] != "input_audio" || !maps.Equal(fields, want) {
		t.Errorf("accepted = %v, want type and %v alone", accepted, want)
	}
	if wantUsage := (Usage{AudioClips: 1, EncodedBytes: len(want["data"].(string)), AudioTokens: 8192}); usage != wantUsage || usage.IsEmpty() || usage.EstimatedTokens() != 8192 {
		t.Errorf("usage = %+v, want %+v", usage, wantUsage)
	}
}

// Test flow:
//  1. Accept audio parts whose shape, encoding, format name or content is wrong, and one clip past the model's count.
//  2. Assert each refusal's whole text.
func TestBrokenAudioPartsAreRefused(t *testing.T) {
	settings := openSettings()
	settings.Audio.MaxCount = 1
	valid := audioPart("wav", wavFile())["input_audio"].(map[string]any)["data"]
	for name, testCase := range map[string]struct {
		source any
		want   string
	}{
		"no object":        {"UklGRg==", "input_audio must be an object with data and format"},
		"no data":          {map[string]any{"format": "wav"}, "input_audio.data must be a string"},
		"no format":        {map[string]any{"data": valid}, "input_audio.format must be wav or mp3"},
		"another format":   {map[string]any{"data": valid, "format": "flac"}, "input_audio.format must be wav or mp3"},
		"a data URL":       {map[string]any{"data": "data:audio/wav;base64," + valid.(string), "format": "wav"}, "input_audio.data is not valid base64"},
		"base64 with a CR": {map[string]any{"data": "UklG\nRg==", "format": "wav"}, "input_audio.data is not valid base64"},
		"wav sent as mp3":  {map[string]any{"data": valid, "format": "mp3"}, "input_audio.data does not hold the mp3 file its format names"},
		"cut-off wav":      {audioPart("wav", wavFile()[:40])["input_audio"], "input_audio.data is a broken or cut-off file"},
		"one too many":     {map[string]any{"data": valid, "format": "wav"}, "input_audio is past the 1 audio clips this model takes in one request"},
	} {
		usage := Usage{AudioClips: 1}
		_, isMedia, err := settings.Accept(map[string]any{"type": "input_audio", "input_audio": testCase.source}, &usage, wholeURL)
		if !isMedia || err == nil || err.Error() != testCase.want {
			t.Errorf("%s: Accept() error = %v, want %q", name, err, testCase.want)
		}
	}
}
