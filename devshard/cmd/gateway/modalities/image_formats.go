package modalities

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"image"
	"image/gif"
	"image/jpeg"
	"image/png"
)

// The bytes that open, frame, size and close a file of each image format. See README.md, "Files".
const (
	pngSignature        = "\x89PNG\r\n\x1a\n"
	pngHeader           = "IHDR"
	pngPixels           = "IDAT"
	pngEnd              = "IEND"
	pngLengthBytes      = 4
	pngChunkHeaderBytes = 8
	pngChecksumBytes    = 4

	jpegSignature       = "\xff\xd8\xff"
	jpegEnding          = "\xff\xd9"
	jpegOpeningBytes    = 2
	jpegMarkerBytes     = 2
	jpegSegmentHeader   = 4
	jpegMarkerPrefix    = 0xff
	jpegScanMarker      = 0xda
	jpegFirstFrame      = 0xc0
	jpegLastFrame       = 0xcf
	jpegHuffmanTables   = 0xc4
	jpegExtension       = 0xc8
	jpegArithmeticTable = 0xcc
	jpegFirstStandalone = 0xd0
	jpegLastStandalone  = 0xd9
	jpegTemporary       = 0x01
	jpegStuffedByte     = 0x00
	jpegNoFrames        = 0

	gif87Opening         = "GIF87a"
	gif89Opening         = "GIF89a"
	gifEnding            = ";"
	gifPadding           = "\x00"
	gifFlagsOffset       = 10
	gifHeaderBytes       = 13
	gifHasPalette        = 0x80
	gifPaletteSizeMask   = 0x07
	gifSmallestPalette   = 6
	gifExtension         = 0x21
	gifExtensionHeader   = 2
	gifFrame             = 0x2c
	gifFrameHeader       = 10
	gifFrameLeftOffset   = 1
	gifFrameTopOffset    = 3
	gifFrameWidthOffset  = 5
	gifFrameHeightOffset = 7

	riffSignature            = "RIFF"
	riffSizeOffset           = 4
	riffSizeExcludes         = 8
	riffChunkHeader          = 8
	riffChunkAlignment       = 2
	webpSignature            = "WEBP"
	webpSignatureOffset      = 8
	webpLayoutOffset         = 12
	webpFrameOffset          = 20
	webpSmallestFile         = 30
	webpLossy                = "VP8 "
	webpLossyKeyFrame        = "\x9d\x01\x2a"
	webpLossyKeyOffset       = 23
	webpLossyInterFrame      = 0x01
	webpLossyWidthOffset     = 26
	webpLossyHeightOffset    = 28
	webpLossless             = "VP8L"
	webpLosslessOpening      = "\x2f"
	webpLosslessSidesOffset  = 21
	webpExtended             = "VP8X"
	webpAnimationFrame       = "ANMF"
	webpExtendedWidthOffset  = 24
	webpExtendedHeightOffset = 26
	webpSideBits             = 14
	webpSideMask             = 1<<webpSideBits - 1
	webpExtendedSideMask     = 1<<24 - 1
	webpExtendedShift        = 8
)

func readPNGSize(file []byte) (image.Config, error) {
	headers, hasPixels := 0, false
	for chunks := file[len(pngSignature):]; len(chunks) >= pngChunkHeaderBytes+pngChecksumBytes; {
		contentBytes := uint64(binary.BigEndian.Uint32(chunks))
		if contentBytes > uint64(len(chunks)-pngChunkHeaderBytes-pngChecksumBytes) {
			return image.Config{}, errBrokenFile
		}
		checksumOffset := pngChunkHeaderBytes + int(contentBytes)
		if crc32.ChecksumIEEE(chunks[pngLengthBytes:checksumOffset]) != binary.BigEndian.Uint32(chunks[checksumOffset:]) {
			return image.Config{}, errBrokenFile
		}
		switch string(chunks[pngLengthBytes:pngChunkHeaderBytes]) {
		case pngHeader:
			headers++
		case pngPixels:
			hasPixels = true
		case pngEnd:
			if headers != 1 || !hasPixels {
				return image.Config{}, errBrokenFile
			}
			return png.DecodeConfig(bytes.NewReader(file))
		}
		chunks = chunks[checksumOffset+pngChecksumBytes:]
	}
	return image.Config{}, errBrokenFile
}

func readJPEGSize(file []byte) (image.Config, error) {
	if frames, scans := jpegFramesBeforeScan(file[jpegOpeningBytes:]); frames != 1 || !bytes.Contains(scans, []byte(jpegEnding)) {
		return image.Config{}, errBrokenFile
	}
	return jpeg.DecodeConfig(bytes.NewReader(file))
}

func jpegFramesBeforeScan(segments []byte) (frames int, scans []byte) {
	for len(segments) >= jpegSegmentHeader {
		marker := segments[1]
		switch {
		case segments[0] != jpegMarkerPrefix || marker == jpegMarkerPrefix:
			segments = segments[1:]
			continue
		case marker == jpegScanMarker:
			return frames, segments
		case marker == jpegStuffedByte || marker == jpegTemporary || marker >= jpegFirstStandalone && marker <= jpegLastStandalone:
			segments = segments[jpegMarkerBytes:]
			continue
		case marker >= jpegFirstFrame && marker <= jpegLastFrame && marker != jpegHuffmanTables && marker != jpegExtension && marker != jpegArithmeticTable:
			frames++
		}
		segmentBytes := jpegMarkerBytes + int(binary.BigEndian.Uint16(segments[jpegMarkerBytes:]))
		if segmentBytes > len(segments) {
			return jpegNoFrames, nil
		}
		segments = segments[segmentBytes:]
	}
	return jpegNoFrames, nil
}

func readGIFSize(file []byte) (image.Config, error) {
	if !bytes.HasSuffix(bytes.TrimRight(file, gifPadding), []byte(gifEnding)) {
		return image.Config{}, errBrokenFile
	}
	screen, err := gif.DecodeConfig(bytes.NewReader(file))
	if err != nil {
		return image.Config{}, err
	}
	if frame := firstGIFFrame(file); frame.Empty() || !frame.In(image.Rect(0, 0, screen.Width, screen.Height)) {
		return image.Config{}, errBrokenFile
	}
	return screen, nil
}

func firstGIFFrame(file []byte) image.Rectangle {
	blocks := file[gifHeaderBytes:]
	if flags := file[gifFlagsOffset]; flags&gifHasPalette != 0 {
		blocks = skip(blocks, gifSmallestPalette<<(flags&gifPaletteSizeMask))
	}
	for len(blocks) >= gifFrameHeader {
		switch blocks[0] {
		case gifFrame:
			left, top := littleEndianSide(blocks, gifFrameLeftOffset), littleEndianSide(blocks, gifFrameTopOffset)
			return image.Rect(left, top, left+littleEndianSide(blocks, gifFrameWidthOffset), top+littleEndianSide(blocks, gifFrameHeightOffset))
		case gifExtension:
			blocks = skipGIFSubBlocks(skip(blocks, gifExtensionHeader))
		default:
			return image.Rectangle{}
		}
	}
	return image.Rectangle{}
}

func skipGIFSubBlocks(blocks []byte) []byte {
	for len(blocks) > 0 {
		contentBytes := int(blocks[0])
		blocks = skip(blocks, 1+contentBytes)
		if contentBytes == 0 {
			break
		}
	}
	return blocks
}

func skip(content []byte, count int) []byte { return content[min(count, len(content)):] }

func littleEndianSide(content []byte, offset int) int {
	return int(binary.LittleEndian.Uint16(content[offset:]))
}

func opensAsWebP(file []byte) bool {
	return hasAt(file, 0, riffSignature) && hasAt(file, webpSignatureOffset, webpSignature)
}

func readWebPSize(file []byte) (image.Config, error) {
	if len(file) < webpSmallestFile || uint64(binary.LittleEndian.Uint32(file[riffSizeOffset:]))+riffSizeExcludes > uint64(len(file)) {
		return image.Config{}, errBrokenFile
	}
	var width, height uint32
	switch {
	case hasAt(file, webpLayoutOffset, webpLossy) && hasAt(file, webpLossyKeyOffset, webpLossyKeyFrame) && file[webpFrameOffset]&webpLossyInterFrame == 0:
		width = uint32(binary.LittleEndian.Uint16(file[webpLossyWidthOffset:])) & webpSideMask
		height = uint32(binary.LittleEndian.Uint16(file[webpLossyHeightOffset:])) & webpSideMask
	case hasAt(file, webpLayoutOffset, webpLossless) && hasAt(file, webpFrameOffset, webpLosslessOpening):
		sides := binary.LittleEndian.Uint32(file[webpLosslessSidesOffset:])
		width, height = sides&webpSideMask+1, sides>>webpSideBits&webpSideMask+1
	case hasAt(file, webpLayoutOffset, webpExtended) && webpCanvasHasFrame(file[webpSmallestFile:]):
		width = binary.LittleEndian.Uint32(file[webpExtendedWidthOffset:])&webpExtendedSideMask + 1
		height = binary.LittleEndian.Uint32(file[webpExtendedHeightOffset:])>>webpExtendedShift + 1
	default:
		return image.Config{}, errBrokenFile
	}
	return image.Config{Width: int(width), Height: int(height)}, nil
}

func webpCanvasHasFrame(chunks []byte) bool {
	for len(chunks) >= riffChunkHeader {
		if hasAt(chunks, 0, webpLossy) || hasAt(chunks, 0, webpLossless) || hasAt(chunks, 0, webpAnimationFrame) {
			return true
		}
		contentBytes := uint64(binary.LittleEndian.Uint32(chunks[riffSizeOffset:]))
		paddedBytes := riffChunkHeader + contentBytes + contentBytes%riffChunkAlignment
		if paddedBytes > uint64(len(chunks)) {
			return false
		}
		chunks = chunks[paddedBytes:]
	}
	return false
}
