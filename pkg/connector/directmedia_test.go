package connector

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"

	"sync/atomic"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/federation"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func (*identityMatrixConnector) GenerateContentURIWithCrypto(_ context.Context, roomID id.RoomID, mediaID networkid.MediaID) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	mxc := id.ContentURIString("mxc://direct/" + string(mediaID))
	if roomID == "!encrypted:test" {
		return "", &event.EncryptedFileInfo{URL: mxc, EncryptedFile: *attachment.NewEncryptedFile()}, nil
	}
	return mxc, nil, nil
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
	for _, mode := range []string{"upload", "direct", "encrypted"} {
		direct := mode != "upload"
		if mode == "encrypted" {
			portal.MXID = "!encrypted:test"
		}
		intent := &recordingIntent{}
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
			url := content.URL
			if mode == "encrypted" {
				if content.File == nil || content.URL != "" {
					t.Fatalf("encrypted photo = %+v", content)
				}
				url = content.File.URL
			}
			if url != "mxc://direct/42/7/11/photo/123" || downloads.Load() != 0 || intent.uploaded != nil {
				t.Fatalf("direct URL %s, downloads %d, upload %q", url, downloads.Load(), intent.uploaded)
			}
		} else if content.URL != "mxc://test/upload" || downloads.Load() != 1 || string(intent.uploaded) != "photo" {
			t.Fatalf("upload URL %s, downloads %d, upload %q", content.URL, downloads.Load(), intent.uploaded)
		}
	}
}

func TestDirectMediaDownload(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/failed" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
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
		if req.ChatID == 9 {
			writeConnectorSidecarError(t, w, "Network", "offline")
			return
		}
		if req.ChatID != 7 || (*req.BeforeMessageID != 2 && *req.BeforeMessageID != 3 && *req.BeforeMessageID != 4) {
			t.Errorf("history = %+v", req)
		}
		message := sidecar.MessageRecord{ChatID: 7, MessageID: 1, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "123", URL: "http://" + r.Host + "/fresh"}}
		if *req.BeforeMessageID == 4 {
			message.MessageID = 3
			message.Content.URL = "http://" + r.Host + "/failed"
		}
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{message}})
	}))
	defer server.Close()
	db := testBridgeDatabase(t)
	br, _ := identityTestBridge(t, db)
	insertTestLogin(t, br, &UserLoginMetadata{SidecarURL: server.URL})
	network := br.Network.(*InlineConnector)
	proxy, err := mediaproxy.New("direct", federation.GenerateSigningKey().SynapseString(), func(ctx context.Context, key string, params map[string]string) (mediaproxy.GetMediaResponse, error) {
		mediaID, err := base64.RawURLEncoding.DecodeString(key)
		if err != nil {
			return nil, err
		}
		return network.Download(ctx, mediaID, params)
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key    string
		status int
	}{
		{"42/7/1/photo/123", http.StatusOK},
		{"43/7/1/photo/123", http.StatusNotFound},
		{"bad", http.StatusNotFound},
		{"42/x/1/photo/123", http.StatusNotFound},
		{"42/7/2/photo/123", http.StatusNotFound},
		{"42/7/1/photo/124", http.StatusNotFound},
		{"42/8/1/photo/123", http.StatusNotFound},
		{"42/9/1/photo/123", http.StatusBadGateway},
		{"42/7/3/photo/123", http.StatusBadGateway},
	} {
		req := httptest.NewRequest(http.MethodGet, "/download/direct/"+base64.RawURLEncoding.EncodeToString([]byte(tc.key)), nil)
		res := httptest.NewRecorder()
		proxy.ClientMediaRouter.ServeHTTP(res, req)
		if res.Code != tc.status {
			t.Errorf("%s: got %d (%s), want %d", tc.key, res.Code, res.Body, tc.status)
		} else if res.Code == http.StatusOK && (res.Body.String() != "photo" || res.Header().Get("Content-Type") != "image/jpeg") {
			t.Errorf("%s: got %q, %s", tc.key, res.Body, res.Header())
		}
	}
}

func TestReadInlineURLLimit(t *testing.T) {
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
		if _, err := downloadInlineURL(t.Context(), server.URL+path, 4, "media"); !isPermanentMediaFailure(err) {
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
