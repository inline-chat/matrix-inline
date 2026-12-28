package connector

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"image"
	"image/jpeg"
	"image/png"
	"path"
	"strings"
	"sync"

	_ "image/gif" // recognized so GIFs go as files instead of losing animation

	"github.com/gen2brain/avif"
	"github.com/gen2brain/heic"
	_ "golang.org/x/image/bmp"
	_ "golang.org/x/image/tiff"
	_ "golang.org/x/image/webp"
)

// Inline takes JPEG and PNG photos only, and its own apps remove camera and
// location metadata before uploading. preparePhoto does the same for images
// from Matrix:
//
//   - JPEG and PNG keep their pixels and colour profile and lose everything
//     else. A rotated photo keeps a minimal EXIF block with just the
//     orientation, which Inline's server and apps apply.
//   - HEIC, AVIF, WebP, BMP and TIFF become JPEG, or PNG when transparent,
//     rotated upright and with the source's colour profile.
//
// ok is false when the image can't be prepared (GIF, SVG, a broken or very
// large file); the caller then sends the original bytes as a file.
type preparedPhoto struct {
	Data          []byte
	MimeType      string
	FileName      string
	Width, Height int
}

const (
	// Inline's photo upload limits.
	maxPhotoBytes        = 40_000_000
	maxPhotoDimensionSum = 15_000
	maxPhotoAspectRatio  = 20

	// maxConvertPixels bounds decoding memory; 50 MP covers 48 MP phone photos.
	maxConvertPixels = 50_000_000
)

// fitsInline reports whether Inline takes this as a photo rather than a file.
func (p preparedPhoto) fitsInline() bool {
	long, short := max(p.Width, p.Height), min(p.Width, p.Height)
	return len(p.Data) <= maxPhotoBytes && long+short <= maxPhotoDimensionSum && long <= maxPhotoAspectRatio*short
}

// One conversion at a time keeps peak memory to a single decoded image.
var convertMu sync.Mutex

func preparePhoto(data []byte, fileName string) (preparedPhoto, bool) {
	cfg, format, err := image.DecodeConfig(bytes.NewReader(data))
	if err != nil {
		return preparedPhoto{}, false
	}
	switch format {
	case "jpeg":
		out, err := stripJPEG(data)
		if err != nil {
			return preparedPhoto{}, false
		}
		return preparedPhoto{Data: out, MimeType: "image/jpeg", FileName: photoFileName(fileName, ".jpg"), Width: cfg.Width, Height: cfg.Height}, true
	case "png":
		out, err := stripPNG(data)
		if err != nil {
			return preparedPhoto{}, false
		}
		return preparedPhoto{Data: out, MimeType: "image/png", FileName: photoFileName(fileName, ".png"), Width: cfg.Width, Height: cfg.Height}, true
	case "heic", "avif", "webp", "bmp", "tiff":
		if cfg.Width <= 0 || cfg.Height <= 0 || cfg.Width*cfg.Height > maxConvertPixels {
			return preparedPhoto{}, false
		}
		return convertPhoto(data, format, fileName)
	default:
		return preparedPhoto{}, false
	}
}

func convertPhoto(data []byte, format, fileName string) (photo preparedPhoto, ok bool) {
	convertMu.Lock()
	defer convertMu.Unlock()
	defer func() {
		// A decoder bug must cost one photo, not the bridge.
		if recover() != nil {
			photo, ok = preparedPhoto{}, false
		}
	}()
	var img image.Image
	var err error
	switch format {
	case "heic":
		img, err = heic.Decode(bytes.NewReader(data)) // applies irot/imir
	case "avif":
		img, err = avif.Decode(bytes.NewReader(data), avif.Options{AutoRotate: true})
	default:
		img, _, err = image.Decode(bytes.NewReader(data))
	}
	if err != nil || img == nil || img.Bounds().Empty() {
		return preparedPhoto{}, false
	}
	var icc []byte
	switch format {
	case "heic", "avif":
		icc = isobmffICC(data)
	case "webp":
		icc = webpICC(data)
	}
	var out bytes.Buffer
	if isOpaque(img) {
		if err := jpeg.Encode(&out, opaqueRGBA(img), &jpeg.Options{Quality: 90}); err != nil {
			return preparedPhoto{}, false
		}
		photo = preparedPhoto{Data: jpegWithICC(out.Bytes(), icc), MimeType: "image/jpeg", FileName: photoFileName(fileName, ".jpg")}
	} else {
		if err := png.Encode(&out, img); err != nil {
			return preparedPhoto{}, false
		}
		photo = preparedPhoto{Data: pngWithICC(out.Bytes(), icc), MimeType: "image/png", FileName: photoFileName(fileName, ".png")}
	}
	photo.Width, photo.Height = img.Bounds().Dx(), img.Bounds().Dy()
	return photo, true
}

func isOpaque(img image.Image) bool {
	if o, ok := img.(interface{ Opaque() bool }); ok {
		return o.Opaque()
	}
	return true
}

// opaqueRGBA lets the JPEG encoder take its fast path: an opaque NRGBA image
// has the same bytes as RGBA.
func opaqueRGBA(img image.Image) image.Image {
	if n, ok := img.(*image.NRGBA); ok {
		return &image.RGBA{Pix: n.Pix, Stride: n.Stride, Rect: n.Rect}
	}
	return img
}

func photoFileName(name, ext string) string {
	base := strings.TrimSuffix(name, path.Ext(name))
	if strings.TrimSpace(base) == "" {
		base = "image"
	}
	return base + ext
}

var errBadImage = errors.New("malformed image")

// stripJPEG copies a JPEG without its metadata segments. It keeps JFIF
// (APP0), the ICC profile (APP2 ICC_PROFILE), Adobe colour info (APP14) and
// all image data, and drops EXIF, XMP, IPTC, comments, other APPn segments and
// anything after the end of the image (such as MPF gain maps).
func stripJPEG(data []byte) ([]byte, error) {
	if len(data) < 4 || data[0] != 0xFF || data[1] != 0xD8 {
		return nil, errBadImage
	}
	out := make([]byte, 0, len(data))
	out = append(out, 0xFF, 0xD8)
	orientation := 1
	insertAt := len(out)
	i := 2
	for {
		for i < len(data) && data[i] == 0xFF && i+1 < len(data) && data[i+1] == 0xFF {
			i++ // fill bytes
		}
		if i+1 >= len(data) || data[i] != 0xFF {
			return nil, errBadImage
		}
		marker := data[i+1]
		if marker == 0xD9 {
			out = append(out, 0xFF, 0xD9)
			break
		}
		if marker == 0x01 || (marker >= 0xD0 && marker <= 0xD7) {
			out = append(out, data[i:i+2]...)
			i += 2
			continue
		}
		if i+4 > len(data) {
			return nil, errBadImage
		}
		end := i + 2 + int(binary.BigEndian.Uint16(data[i+2:]))
		if end > len(data) || end < i+4 {
			return nil, errBadImage
		}
		segment, payload := data[i:end], data[i+4:end]
		switch {
		case marker == 0xE0:
			out = append(out, segment...)
			if insertAt == 2 {
				insertAt = len(out)
			}
		case marker == 0xE1:
			if bytes.HasPrefix(payload, []byte("Exif\x00\x00")) {
				orientation = tiffOrientation(payload[6:])
			}
		case marker == 0xE2 && bytes.HasPrefix(payload, []byte("ICC_PROFILE\x00")), marker == 0xEE:
			out = append(out, segment...)
		case marker >= 0xE0 && marker <= 0xEF, marker == 0xFE:
			// dropped
		case marker == 0xDA:
			out = append(out, segment...)
			// Entropy-coded data runs to the next marker that isn't a
			// stuffed 0xFF00 or a restart marker.
			j := end
			for j+1 < len(data) && !(data[j] == 0xFF && data[j+1] != 0x00 && (data[j+1] < 0xD0 || data[j+1] > 0xD7)) {
				j++
			}
			if j+1 >= len(data) {
				return nil, errBadImage
			}
			out = append(out, data[end:j]...)
			end = j
		default:
			out = append(out, segment...)
		}
		i = end
	}
	if orientation != 1 {
		exif := append([]byte("Exif\x00\x00"), orientationTIFF(orientation)...)
		segment := append([]byte{0xFF, 0xE1, 0, 0}, exif...)
		binary.BigEndian.PutUint16(segment[2:], uint16(len(exif)+2))
		out = append(out[:insertAt], append(segment, out[insertAt:]...)...)
	}
	return out, nil
}

var pngSignature = []byte("\x89PNG\r\n\x1a\n")

// stripPNG drops text, time and EXIF chunks and keeps everything else,
// including the colour profile. A rotated image keeps an orientation-only eXIf.
func stripPNG(data []byte) ([]byte, error) {
	if !bytes.HasPrefix(data, pngSignature) {
		return nil, errBadImage
	}
	out := append(make([]byte, 0, len(data)), pngSignature...)
	orientation := 1
	insertAt := -1
	for i := len(pngSignature); ; {
		if i+12 > len(data) {
			return nil, errBadImage
		}
		length := int(binary.BigEndian.Uint32(data[i:]))
		end := i + 12 + length
		if length < 0 || end > len(data) {
			return nil, errBadImage
		}
		kind := string(data[i+4 : i+8])
		switch kind {
		case "tEXt", "zTXt", "iTXt", "tIME":
		case "eXIf":
			orientation = tiffOrientation(data[i+8 : i+8+length])
		default:
			out = append(out, data[i:end]...)
		}
		if kind == "IHDR" {
			insertAt = len(out)
		}
		i = end
		if kind == "IEND" {
			break
		}
	}
	if insertAt < 0 {
		return nil, errBadImage
	}
	if orientation != 1 {
		chunk := pngChunk("eXIf", orientationTIFF(orientation))
		out = append(out[:insertAt], append(chunk, out[insertAt:]...)...)
	}
	return out, nil
}

func pngChunk(kind string, payload []byte) []byte {
	chunk := make([]byte, 8, 12+len(payload))
	binary.BigEndian.PutUint32(chunk, uint32(len(payload)))
	copy(chunk[4:], kind)
	chunk = append(chunk, payload...)
	return binary.BigEndian.AppendUint32(chunk, crc32.ChecksumIEEE(chunk[4:]))
}

// tiffOrientation reads the orientation tag from IFD0 of an EXIF TIFF block,
// or 1 when there is none.
func tiffOrientation(tiff []byte) int {
	if len(tiff) < 8 {
		return 1
	}
	var order binary.ByteOrder
	switch string(tiff[:2]) {
	case "II":
		order = binary.LittleEndian
	case "MM":
		order = binary.BigEndian
	default:
		return 1
	}
	ifd := int(order.Uint32(tiff[4:]))
	if ifd < 8 || ifd+2 > len(tiff) {
		return 1
	}
	count := int(order.Uint16(tiff[ifd:]))
	for n := 0; n < count; n++ {
		entry := ifd + 2 + n*12
		if entry+12 > len(tiff) {
			return 1
		}
		if order.Uint16(tiff[entry:]) == 0x0112 && order.Uint16(tiff[entry+2:]) == 3 {
			if value := int(order.Uint16(tiff[entry+8:])); value >= 1 && value <= 8 {
				return value
			}
			return 1
		}
	}
	return 1
}

// orientationTIFF is an EXIF TIFF block holding only the orientation tag.
func orientationTIFF(orientation int) []byte {
	tiff := []byte("MM\x00\x2a\x00\x00\x00\x08") // big-endian, IFD0 at 8
	tiff = append(tiff, 0, 1)                    // one entry
	tiff = append(tiff, 0x01, 0x12, 0, 3, 0, 0, 0, 1, 0, byte(orientation), 0, 0)
	return append(tiff, 0, 0, 0, 0) // no next IFD
}

// isobmffICC finds the ICC profile in a HEIF or AVIF colour box (colr with
// prof or rICC), checked by its acsp signature.
func isobmffICC(data []byte) []byte {
	for offset := 0; ; {
		at := bytes.Index(data[offset:], []byte("colr"))
		if at < 0 {
			return nil
		}
		at += offset
		offset = at + 4
		if at < 4 || at+8 > len(data) {
			continue
		}
		kind := string(data[at+4 : at+8])
		if kind != "prof" && kind != "rICC" {
			continue
		}
		size := int(binary.BigEndian.Uint32(data[at-4:]))
		start, end := at+8, at-4+size
		if size < 16 || end > len(data) || end-start < 40 || string(data[start+36:start+40]) != "acsp" {
			continue
		}
		return data[start:end]
	}
}

// webpICC returns the ICCP chunk of an extended WebP file.
func webpICC(data []byte) []byte {
	if len(data) < 12 || string(data[:4]) != "RIFF" || string(data[8:12]) != "WEBP" {
		return nil
	}
	for i := 12; i+8 <= len(data); {
		size := int(binary.LittleEndian.Uint32(data[i+4:]))
		end := i + 8 + size
		if size < 0 || end > len(data) {
			return nil
		}
		if string(data[i:i+4]) == "ICCP" {
			return data[i+8 : end]
		}
		i = end + size%2
	}
	return nil
}

// jpegWithICC inserts an ICC profile as APP2 ICC_PROFILE segments after SOI.
func jpegWithICC(jpegData, icc []byte) []byte {
	const maxChunk = 65519 // 65535 - 2 (length) - 14 (header)
	if len(icc) == 0 || len(jpegData) < 2 {
		return jpegData
	}
	chunks := (len(icc) + maxChunk - 1) / maxChunk
	if chunks > 255 {
		return jpegData
	}
	out := make([]byte, 0, len(jpegData)+len(icc)+chunks*18)
	out = append(out, jpegData[:2]...)
	for n := 0; n < chunks; n++ {
		part := icc[n*maxChunk : min((n+1)*maxChunk, len(icc))]
		out = append(out, 0xFF, 0xE2)
		out = binary.BigEndian.AppendUint16(out, uint16(2+14+len(part)))
		out = append(out, "ICC_PROFILE\x00"...)
		out = append(out, byte(n+1), byte(chunks))
		out = append(out, part...)
	}
	return append(out, jpegData[2:]...)
}

// pngWithICC inserts an iCCP chunk after IHDR.
func pngWithICC(pngData, icc []byte) []byte {
	const ihdrEnd = 8 + 12 + 13
	if len(icc) == 0 || len(pngData) < ihdrEnd {
		return pngData
	}
	var compressed bytes.Buffer
	writer := zlib.NewWriter(&compressed)
	if _, err := writer.Write(icc); err != nil || writer.Close() != nil {
		return pngData
	}
	payload := append([]byte("ICC Profile\x00\x00"), compressed.Bytes()...)
	chunk := pngChunk("iCCP", payload)
	out := make([]byte, 0, len(pngData)+len(chunk))
	out = append(out, pngData[:ihdrEnd]...)
	out = append(out, chunk...)
	return append(out, pngData[ihdrEnd:]...)
}
