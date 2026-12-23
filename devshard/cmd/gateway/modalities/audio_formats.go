package modalities

import (
	"encoding/binary"
	"fmt"
)

// The bytes that open and frame a file of each audio format, and the fields a decoder needs. See README.md, "Files".
const (
	wavSignature         = "WAVE"
	wavFormat            = "fmt "
	wavFormatBytes       = 16
	wavChannelsOffset    = 2
	wavSampleRateOffset  = 4
	wavSamples           = "data"
	wavUnknownLength     = 0xffffffff
	wavLowestSampleRate  = 8_000
	wavHighestSampleRate = 192_000

	mp3TagSignature    = "ID3"
	mp3TagHeader       = 10
	mp3TagFlagsOffset  = 5
	mp3TagHasFooter    = 0x10
	mp3TagSizeOffset   = 6
	mp3TagSizeBits     = 7
	mp3FrameHeader     = 4
	mp3SyncShift       = 21
	mp3Sync            = 0x7ff
	mp3VersionShift    = 19
	mp3VersionMask     = 0x3
	mp3NoVersion       = 1
	mp3LayerShift      = 17
	mp3LayerMask       = 0x3
	mp3LayerIII        = 1
	mp3BitrateShift    = 12
	mp3BitrateMask     = 0xf
	mp3OpenBitrate     = 0
	mp3NoBitrate       = 0xf
	mp3SampleRateShift = 10
	mp3SampleRateMask  = 0x3
	mp3NoSampleRate    = 3
)

var audioFormats = map[string]func(file []byte) error{audioFormatWAV: checkWAV, audioFormatMP3: checkMP3}

func checkWAV(file []byte) error {
	if !hasAt(file, 0, riffSignature) || !hasAt(file, riffFormOffset, wavSignature) {
		return errUnsupportedFile
	}
	hasFormat := false
	for chunks := file[riffChunksOffset:]; len(chunks) >= riffChunkHeader; {
		length, content := binary.LittleEndian.Uint32(chunks[riffSizeOffset:]), chunks[riffChunkHeader:]
		if hasAt(chunks, 0, wavSamples) && length == wavUnknownLength {
			length = uint32(len(content))
		}
		if uint64(length) > uint64(len(content)) {
			return errBrokenFile
		}
		switch {
		case hasAt(chunks, 0, wavSamples):
			if !hasFormat || length == 0 {
				return errBrokenFile
			}
			return nil
		case hasAt(chunks, 0, wavFormat):
			if err := checkWAVFormat(content[:length]); err != nil {
				return err
			}
			hasFormat = true
		}
		chunks = skip(content, int(length)+int(length)%riffChunkAlignment)
	}
	return errBrokenFile
}

func checkWAVFormat(format []byte) error {
	if len(format) < wavFormatBytes || binary.LittleEndian.Uint16(format[wavChannelsOffset:]) == 0 {
		return errBrokenFile
	}
	rate := binary.LittleEndian.Uint32(format[wavSampleRateOffset:])
	if rate < wavLowestSampleRate || rate > wavHighestSampleRate {
		return fmt.Errorf("has %d samples a second; send between %d and %d", rate, wavLowestSampleRate, wavHighestSampleRate)
	}
	return nil
}

func checkMP3(file []byte) error {
	isTagged := hasAt(file, 0, mp3TagSignature)
	if isTagged {
		if len(file) < mp3TagHeader {
			return errBrokenFile
		}
		file = skip(file, mp3TagBytes(file))
	}
	switch {
	case opensWithMP3Frame(file):
		return nil
	case isTagged:
		return errBrokenFile
	default:
		return errUnsupportedFile
	}
}

func mp3TagBytes(tag []byte) int {
	size := 0
	for _, sevenBits := range tag[mp3TagSizeOffset:mp3TagHeader] {
		size = size<<mp3TagSizeBits | int(sevenBits)
	}
	if tag[mp3TagFlagsOffset]&mp3TagHasFooter != 0 {
		size += mp3TagHeader
	}
	return mp3TagHeader + size
}

func opensWithMP3Frame(file []byte) bool {
	if len(file) < mp3FrameHeader {
		return false
	}
	header := binary.BigEndian.Uint32(file)
	bitrate := header >> mp3BitrateShift & mp3BitrateMask
	return header>>mp3SyncShift == mp3Sync && header>>mp3VersionShift&mp3VersionMask != mp3NoVersion &&
		header>>mp3LayerShift&mp3LayerMask == mp3LayerIII && bitrate != mp3OpenBitrate && bitrate != mp3NoBitrate &&
		header>>mp3SampleRateShift&mp3SampleRateMask != mp3NoSampleRate
}
