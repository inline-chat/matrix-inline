package connector

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/gif"
	"image/jpeg"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"golang.org/x/image/bmp"
	"golang.org/x/image/tiff"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
)

func readPhotoFixture(t *testing.T, name string) []byte {
	t.Helper()
	data, err := os.ReadFile("testdata/photos/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// jpegSegments lists APPn and COM segments up to the first scan.
func jpegSegments(t *testing.T, data []byte) map[byte][][]byte {
	t.Helper()
	segments := map[byte][][]byte{}
	for i := 2; i+4 <= len(data) && data[i] == 0xFF && data[i+1] != 0xDA; {
		end := i + 2 + int(binary.BigEndian.Uint16(data[i+2:]))
		segments[data[i+1]] = append(segments[data[i+1]], data[i+4:end])
		i = end
	}
	return segments
}

func assertNoMetadata(t *testing.T, data []byte, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		if bytes.Contains(data, []byte(secret)) {
			t.Fatalf("output still contains %q", secret)
		}
	}
}

func TestStripJPEGFromImageIOKeepsPixelsOrientationAndProfile(t *testing.T) {
	original := readPhotoFixture(t, "rot6.jpg") // progressive, with GPS, camera and IPTC
	photo, ok := preparePhoto(original, "IMG_0001.JPG")
	if !ok || photo.MimeType != "image/jpeg" || photo.FileName != "IMG_0001.jpg" {
		t.Fatalf("preparePhoto() = %q %q %v", photo.MimeType, photo.FileName, ok)
	}
	assertNoMetadata(t, photo.Data, "iPhone Test", "Photoshop", "GPS")
	segments := jpegSegments(t, photo.Data)
	if exif := segments[0xE1]; len(exif) != 1 || tiffOrientation(exif[0][6:]) != 6 || len(exif[0]) != 6+26 {
		t.Fatalf("EXIF segments = %d, want one orientation-only block", len(exif))
	}
	if icc := segments[0xE2]; len(icc) != 1 || !bytes.HasPrefix(icc[0], []byte("ICC_PROFILE\x00")) {
		t.Fatal("ICC profile dropped")
	}
	before, err := jpeg.Decode(bytes.NewReader(original))
	if err != nil {
		t.Fatal(err)
	}
	after, err := jpeg.Decode(bytes.NewReader(photo.Data))
	if err != nil {
		t.Fatalf("stripped JPEG doesn't decode: %v", err)
	}
	if before.Bounds() != after.Bounds() || before.At(50, 50) != after.At(50, 50) {
		t.Fatal("stripping changed the pixels")
	}
}

func jpegSegment(marker byte, payload string) []byte {
	out := []byte{0xFF, marker, 0, 0}
	binary.BigEndian.PutUint16(out[2:], uint16(len(payload)+2))
	return append(out, payload...)
}

func TestStripJPEGDropsTrailersAndNeedsNoExifWhenUpright(t *testing.T) {
	var encoded bytes.Buffer
	if err := jpeg.Encode(&encoded, image.NewGray(image.Rect(0, 0, 16, 8)), nil); err != nil {
		t.Fatal(err)
	}
	data := append([]byte{0xFF, 0xD8}, jpegSegment(0xE1, "http://ns.adobe.com/xap/1.0/\x00<exif:GPSLatitude>12,34N</exif:GPSLatitude>")...)
	data = append(data, jpegSegment(0xFE, "secret comment")...)
	data = append(data, jpegSegment(0xE2, "MPF\x00gain map")...)
	data = append(data, encoded.Bytes()[2:]...)
	data = append(data, "trailing gain map"...)

	out, err := stripJPEG(data)
	if err != nil {
		t.Fatal(err)
	}
	assertNoMetadata(t, out, "GPSLatitude", "secret comment", "MPF", "trailing")
	if len(jpegSegments(t, out)[0xE1]) != 0 {
		t.Fatal("upright photo got an EXIF block")
	}
	if !bytes.HasSuffix(out, []byte{0xFF, 0xD9}) {
		t.Fatal("output doesn't end at EOI")
	}
	if _, err := jpeg.Decode(bytes.NewReader(out)); err != nil {
		t.Fatalf("stripped JPEG doesn't decode: %v", err)
	}
	if _, err := stripJPEG(data[:len(data)/2]); err == nil {
		t.Fatal("truncated JPEG accepted")
	}

	t.Run("zero height", func(t *testing.T) {
		// The baseline frame header stores the height after the sample precision.
		frame := jpegSegments(t, data)[0xC0][0]
		binary.BigEndian.PutUint16(frame[1:], 0)
		photo, ok := preparePhoto(data, "zero.jpg")
		if !ok {
			t.Fatal("zero-height JPEG would be sent with its location intact")
		}
		assertNoMetadata(t, photo.Data, "GPSLatitude")
	})
}

func TestStripPNGKeepsProfileAndOrientation(t *testing.T) {
	var encoded bytes.Buffer
	if err := png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 4, 2))); err != nil {
		t.Fatal(err)
	}
	ihdrEnd := 8 + 12 + 13
	exif := append(orientationTIFF(6), "Make Canon GPS"...)
	extra := append(pngChunk("tEXt", []byte("Comment\x00secret")), pngChunk("eXIf", exif)...)
	extra = append(extra, pngChunk("tIME", make([]byte, 7))...)
	data := append(append(append([]byte{}, encoded.Bytes()[:ihdrEnd]...), extra...), encoded.Bytes()[ihdrEnd:]...)
	data = pngWithICC(data, bytes.Repeat([]byte{7}, 64))

	photo, ok := preparePhoto(data, "shot.png")
	if !ok || photo.MimeType != "image/png" || photo.FileName != "shot.png" {
		t.Fatalf("preparePhoto() = %q %q %v", photo.MimeType, photo.FileName, ok)
	}
	if photo.Width != 4 || photo.Height != 2 {
		t.Fatalf("size = %dx%d, want 4x2", photo.Width, photo.Height)
	}
	assertNoMetadata(t, photo.Data, "secret", "Canon", "tIME")
	if !bytes.Contains(photo.Data, []byte("iCCP")) {
		t.Fatal("iCCP dropped")
	}
	at := bytes.Index(photo.Data, []byte("eXIf"))
	if at < 0 || tiffOrientation(photo.Data[at+4:]) != 6 {
		t.Fatal("orientation dropped")
	}
	if _, err := png.Decode(bytes.NewReader(photo.Data)); err != nil {
		t.Fatalf("stripped PNG doesn't decode (CRC?): %v", err)
	}
}

func TestConvertHEICAndAVIFToUprightJPEGWithProfile(t *testing.T) {
	for _, name := range []string{"rot6.heic", "rot6.avif"} {
		t.Run(name, func(t *testing.T) {
			data := readPhotoFixture(t, name)
			if name == "rot6.avif" {
				// ImageIO writes AVIF with irot 0; make it the quarter turn
				// (3 x 90° anticlockwise) the HEIC fixture has.
				at := bytes.Index(data, []byte("irot"))
				data[at+4] = 3
			}
			photo, ok := preparePhoto(data, "IMG_0002."+name[5:])
			if !ok || photo.MimeType != "image/jpeg" || photo.FileName != "IMG_0002.jpg" {
				t.Fatalf("preparePhoto() = %q %q %v", photo.MimeType, photo.FileName, ok)
			}
			if photo.Width != 100 || photo.Height != 200 {
				t.Fatalf("size = %dx%d, want rotated 100x200", photo.Width, photo.Height)
			}
			assertNoMetadata(t, photo.Data, "iPhone Test", "Exif")
			icc := jpegSegments(t, photo.Data)[0xE2]
			if len(icc) != 1 || !bytes.Contains(icc[0], []byte("acsp")) {
				t.Fatal("source colour profile not carried over")
			}
			img, err := jpeg.Decode(bytes.NewReader(photo.Data))
			if err != nil {
				t.Fatal(err)
			}
			// The fixture is red on the left, blue on the right, turned a quarter.
			if r, _, b, _ := img.At(50, 10).RGBA(); r < b {
				t.Fatalf("top isn't the red half: r=%d b=%d", r>>8, b>>8)
			}
		})
	}
}

func TestConvertTransparentImageToPNG(t *testing.T) {
	src := image.NewNRGBA(image.Rect(0, 0, 4, 4))
	src.Set(0, 0, color.NRGBA{R: 255, A: 128})
	var encoded bytes.Buffer
	if err := tiff.Encode(&encoded, src, nil); err != nil {
		t.Fatal(err)
	}
	photo, ok := preparePhoto(encoded.Bytes(), "scan.tiff")
	if !ok || photo.MimeType != "image/png" || photo.FileName != "scan.png" {
		t.Fatalf("preparePhoto() = %q %q %v", photo.MimeType, photo.FileName, ok)
	}
	img, err := png.Decode(bytes.NewReader(photo.Data))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, a := img.At(0, 0).RGBA(); a>>8 != 128 {
		t.Fatalf("alpha = %d, want 128", a>>8)
	}
}

func TestPhotoSizeLimit(t *testing.T) {
	for size, want := range map[int]bool{maxPhotoBytes: true, maxPhotoBytes + 1: false} {
		if got := (preparedPhoto{Data: make([]byte, size), Width: 100, Height: 100}).fitsInline(); got != want {
			t.Errorf("%d bytes fit = %v, want %v", size, got, want)
		}
	}
}

func TestMatrixImageUploadDimensions(t *testing.T) {
	for _, test := range []struct {
		width, height int
		msgType       event.MessageType
		want          string
	}{
		{14285, 715, event.MsgImage, "photo"},
		{14286, 715, event.MsgImage, "document"},
		{14286, 715, event.MsgFile, "document"},
		{20, 1, event.MsgImage, "photo"},
		{1, 21, event.MsgImage, "document"},
	} {
		t.Run(fmt.Sprintf("%dx%d/%s", test.width, test.height, test.msgType), func(t *testing.T) {
			b := newThreadBridge(t)
			must := mustNoError(t)
			var data bytes.Buffer
			must(jpeg.Encode(&data, image.NewGray(image.Rect(0, 0, test.width, test.height)), nil))
			gps := jpegSegment(0xE1, "http://ns.adobe.com/xap/1.0/\x00<exif:GPSLatitude>12,34N</exif:GPSLatitude>")
			original := append([]byte{0xFF, 0xD8}, gps...)
			original = append(original, data.Bytes()[2:]...)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/_matrix/client/v1/media/download/test/file" {
					_, _ = w.Write(original)
					return
				}
				var upload sidecar.UploadRequest
				if err := json.Unmarshal([]byte(r.FormValue("metadata")), &upload); err != nil {
					t.Error(err)
				} else if upload.Kind != test.want {
					t.Errorf("upload kind = %q, want %q", upload.Kind, test.want)
				}
				file, _, err := r.FormFile("file")
				if err != nil {
					t.Error(err)
					return
				}
				defer file.Close()
				got, err := io.ReadAll(file)
				if err != nil {
					t.Error(err)
				} else if !bytes.Equal(got, data.Bytes()) {
					t.Error("expected the JPEG without its GPS tag")
				}
				writeConnectorSidecarResult(t, w, "message", sidecar.MessageMutation{State: sidecar.TransactionCompleted, MessageID: int64Ptr(42)})
			}))
			t.Cleanup(server.Close)
			mx, err := mautrix.NewClient(server.URL, "@bridge:test", "test-token")
			must(err)
			b.room.Bridge.Bot = &fakeAppserviceIntent{MatrixAPI: b.room.Bridge.Bot, api: &appservice.IntentAPI{Client: mx}}
			b.Sidecar = sidecar.NewClient(server.URL)
			msg := b.matrixReply("$image", nil)
			msg.ThreadRoot = nil
			msg.Content = &event.MessageEventContent{MsgType: test.msgType, Body: "image.jpg", URL: "mxc://test/file", Info: &event.FileInfo{MimeType: "image/jpeg"}}
			_, err = b.HandleMatrixMessage(t.Context(), msg)
			must(err)
		})
	}
}

func TestImagesThatCantBePhotosGoAsFiles(t *testing.T) {
	var animated bytes.Buffer
	if err := gif.Encode(&animated, image.NewPaletted(image.Rect(0, 0, 2, 2), color.Palette{color.Black, color.White}), nil); err != nil {
		t.Fatal(err)
	}
	var huge bytes.Buffer
	if err := bmp.Encode(&huge, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	header := huge.Bytes()
	binary.LittleEndian.PutUint32(header[18:], 10000) // claims 10000x10000
	binary.LittleEndian.PutUint32(header[22:], 10000)
	for name, data := range map[string][]byte{
		"gif":     animated.Bytes(),
		"svg":     []byte(`<svg xmlns="http://www.w3.org/2000/svg"/>`),
		"garbage": []byte("not an image"),
		"huge":    header,
	} {
		if _, ok := preparePhoto(data, "x"); ok {
			t.Fatalf("%s prepared as a photo, want a file", name)
		}
	}
}

func TestWebPProfileIsFound(t *testing.T) {
	chunk := func(kind string, payload []byte) []byte {
		out := append([]byte(kind), 0, 0, 0, 0)
		binary.LittleEndian.PutUint32(out[4:], uint32(len(payload)))
		out = append(out, payload...)
		if len(payload)%2 == 1 {
			out = append(out, 0)
		}
		return out
	}
	body := append([]byte("WEBP"), chunk("VP8X", make([]byte, 10))...)
	body = append(body, chunk("ICCP", []byte("profile"))...)
	data := append([]byte("RIFF\x00\x00\x00\x00"), body...)
	if got := string(webpICC(data)); got != "profile" {
		t.Fatalf("webpICC() = %q", got)
	}
}

func TestUnplayableVideoGoesAsFile(t *testing.T) {
	for _, test := range []struct{ name, mime, want string }{
		{"clip.MP4", "video/mp4", "video"},
		{"clip.mp4", "video/quicktime", "document"},
		{"clip.mp4", "video/webm", "document"},
		{"clip.mp4", "", "video"},
		{"clip.mov", "video/mp4", "video"},
		{"clip", "video/mp4", "video"},
	} {
		content := &event.MessageEventContent{MsgType: event.MsgVideo, FileName: test.name, Info: &event.FileInfo{MimeType: test.mime}}
		if got := sidecarUploadKindForMatrix(content); got != test.want {
			t.Errorf("kind for %q (%q) = %q, want %q", test.name, test.mime, got, test.want)
		}
	}
}
