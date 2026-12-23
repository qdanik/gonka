package filters

import "devshard/cmd/gateway/modalities"

const textPartSeparator = "\n"

func acceptMedia(document *Document, settings modalities.Settings) (modalities.Usage, error) {
	var usage modalities.Usage
	if !settings.AllowAny() {
		return usage, nil
	}
	messages, _ := document.Array("messages")
	for messageIndex, rawMessage := range messages {
		message, isObject := rawMessage.(map[string]any)
		if !isObject || message["role"] != roleUser {
			continue
		}
		parts, _ := message["content"].([]any)
		for partIndex, rawPart := range parts {
			part, _ := rawPart.(map[string]any)
			accepted, isMedia, err := settings.Accept(part, &usage)
			if err != nil {
				return usage, Reject("messages[%d].content[%d].%v", messageIndex, partIndex, err)
			}
			if isMedia {
				parts[partIndex] = accepted
			}
		}
	}
	return usage, nil
}

func isMediaPart(part any) bool {
	_, isMedia := part.(modalities.Part)
	return isMedia
}

func rebuildTextBesideMedia(parts []any) error {
	for partIndex, rawPart := range parts {
		if isMediaPart(rawPart) {
			continue
		}
		text, err := requiredTextContentPart(rawPart, partIndex)
		if err != nil {
			return err
		}
		parts[partIndex] = map[string]any{"type": partTypeText, "text": text}
	}
	return nil
}
