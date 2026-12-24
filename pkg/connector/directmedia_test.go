package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func (*identityMatrixConnector) GenerateContentURI(_ context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	return id.ContentURIString("mxc://direct/" + string(mediaID)), nil
}

type mediaIntent struct {
	bridgev2.MatrixAPI
	uploaded []byte
}

func (m *mediaIntent) UploadMedia(_ context.Context, _ id.RoomID, data []byte, _, _ string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	m.uploaded = data
	return "mxc://test/upload", nil, nil
}

func TestDirectMediaConversion(t *testing.T) {
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		_, _ = io.WriteString(w, "photo")
	}))
	defer server.Close()
	br, _ := identityTestBridge(t, testBridgeDatabase(t))
	portal := &bridgev2.Portal{Bridge: br, Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "7", Receiver: "42"}}}
	size, width, height := uint64(5), uint32(30), uint32(20)
	message := sidecar.MessageRecord{ChatID: 7, MessageID: 11, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "123", URL: server.URL, SizeBytes: &size, Width: &width, Height: &height}}
	for _, direct := range []bool{false, true} {
		intent := &mediaIntent{}
		downloads.Store(0)
		if direct {
			br.Network.(*InlineConnector).SetUseDirectMedia()
		}
		converted, err := convertedContentFromInline(t.Context(), portal, intent, message)
		if err != nil {
			t.Fatal(err)
		}
		content := converted.Parts[0].Content
		if content.MsgType != event.MsgImage || content.Info.Size != 5 || content.Info.Width != 30 || content.Info.Height != 20 || content.Info.MimeType != "image/jpeg" {
			t.Fatalf("photo = %+v, info = %+v", content, content.Info)
		}
		if direct {
			if content.URL != "mxc://direct/42/7/11/photo/123" || downloads.Load() != 0 || intent.uploaded != nil {
				t.Fatalf("direct URL %s, downloads %d, upload %q", content.URL, downloads.Load(), intent.uploaded)
			}
		} else if content.URL != "mxc://test/upload" || downloads.Load() != 1 || string(intent.uploaded) != "photo" {
			t.Fatalf("upload URL %s, downloads %d, upload %q", content.URL, downloads.Load(), intent.uploaded)
		}
	}
}

func TestDirectMediaDownload(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/fresh" {
			_, _ = io.WriteString(w, "photo")
			return
		}
		var req sidecar.HistoryRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		if r.URL.Path != "/rpc/history" || req.Limit == nil || *req.Limit != 1 || req.BeforeMessageID == nil || req.AfterMessageID != nil {
			t.Errorf("history = %+v", req)
			return
		}
		if req.ChatID == 8 {
			writeConnectorSidecarError(t, w, "PermissionDenied", "refused")
			return
		}
		if req.ChatID != 7 || (*req.BeforeMessageID != 2 && *req.BeforeMessageID != 3) {
			t.Errorf("history = %+v", req)
		}
		message := sidecar.MessageRecord{ChatID: 7, MessageID: 1, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "123", URL: "http://" + r.Host + "/fresh"}}
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{message}})
	}))
	defer server.Close()
	db := testBridgeDatabase(t)
	br, _ := identityTestBridge(t, db)
	if err := db.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}); err != nil {
		t.Fatal(err)
	}
	if err := db.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{SidecarURL: server.URL}}); err != nil {
		t.Fatal(err)
	}
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	if err != nil || login == nil {
		t.Fatalf("load login: %v", err)
	}
	t.Cleanup(login.BridgeState.Destroy)
	network := br.Network.(*InlineConnector)
	response, err := network.Download(t.Context(), networkid.MediaID("42/7/1/photo/123"), nil)
	if err != nil {
		t.Fatal(err)
	}
	file, err := os.CreateTemp(t.TempDir(), "download")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	meta, err := response.(*mediaproxy.GetMediaResponseFile).Callback(file)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(file.Name())
	if err != nil || string(data) != "photo" || meta.ContentType != "image/jpeg" {
		t.Fatalf("download = %q, %+v, %v", data, meta, err)
	}
	for _, key := range []string{"43/7/1/photo/123", "bad", "42/x/1/photo/123", "42/7/2/photo/123", "42/7/1/photo/124", "42/8/1/photo/123"} {
		if _, err := network.Download(t.Context(), networkid.MediaID(key), nil); !errors.Is(err, mautrix.MNotFound) {
			t.Errorf("%s: %v", key, err)
		}
	}
}

func TestCopyInlineURLLimit(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chunked" {
			w.(http.Flusher).Flush()
		} else {
			w.Header().Set("Content-Length", "5")
		}
		_, _ = io.WriteString(w, "photo")
	}))
	defer server.Close()
	for _, path := range []string{"/chunked", "/known"} {
		if err := copyInlineURL(t.Context(), io.Discard, server.URL+path, 4, "media"); !isPermanentMediaFailure(err) {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestBoundedMatrixMediaFLOE(t *testing.T) {
	file := attachment.NewFLOEFile()
	encrypted, err := file.Encrypt([]byte("photo"))
	if err != nil {
		t.Fatal(err)
	}
	downloader := fidelityDownloadFunc(func(context.Context, id.ContentURI) (*http.Response, error) {
		return &http.Response{StatusCode: 200, ContentLength: int64(len(encrypted)), Body: io.NopCloser(bytes.NewReader(encrypted))}, nil
	})
	content := &event.MessageEventContent{File: &event.EncryptedFileInfo{EncryptedFile: *file.ToStandard(), URL: "mxc://test/file"}}
	data, err := downloadBoundedMatrixMedia(t.Context(), downloader, content, int64(len(encrypted)))
	if err != nil || string(data) != "photo" {
		t.Fatalf("download = %q, %v", data, err)
	}
}
