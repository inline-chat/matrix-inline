package connector

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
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
		return "", &event.EncryptedFileInfo{URL: mxc, EncryptedFile: *attachment.NewFLOEFile().ToStandard()}, nil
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
			// A direct link requires no upload to the homeserver.
			br.Network.(*InlineConnector).SetMaxFileSize(1)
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
		if r.URL.Path == "/refused" {
			w.WriteHeader(http.StatusForbidden)
			return
		}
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
			writeConnectorSidecarError(t, w, "NotFound", "refused")
			return
		}
		if req.ChatID == 9 {
			writeConnectorSidecarError(t, w, "Network", "offline")
			return
		}
		if req.ChatID != 7 || *req.BeforeMessageID < 2 || *req.BeforeMessageID > 5 {
			t.Errorf("history = %+v", req)
		}
		message := sidecar.MessageRecord{ChatID: 7, MessageID: 1, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "123", URL: "http://" + r.Host + "/fresh"}}
		if *req.BeforeMessageID == 4 {
			message.MessageID = 3
			message.Content.URL = "http://" + r.Host + "/failed"
		} else if *req.BeforeMessageID == 5 {
			message.MessageID = 4
			message.Content.URL = "http://" + r.Host + "/refused"
		}
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{message}})
	}))
	defer server.Close()
	db := testBridgeDatabase(t)
	br, _ := identityTestBridge(t, db)
	login := insertTestLogin(t, br, &UserLoginMetadata{SidecarURL: server.URL})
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
		{"42/7/4/photo/123", http.StatusNotFound},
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
	client := login.Client.(*InlineClient)
	for _, session := range []string{"logged out", "removed"} {
		client.setLoggedIn(session == "removed")
		if session == "removed" {
			login.Metadata.(*UserLoginMetadata).RemovedChats = map[int64]bool{7: true}
		}
		if result, err := network.Download(t.Context(), []byte("42/7/1/photo/123"), nil); result != nil || err == nil {
			t.Errorf("%s served a download", session)
		}
	}

}

func TestDirectMediaRequiresStableIDAndPreservesEncryption(t *testing.T) {
	br, _ := identityTestBridge(t, testBridgeDatabase(t))
	br.Network.(*InlineConnector).SetUseDirectMedia()
	portal := &bridgev2.Portal{Bridge: br, Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: "7", Receiver: "42"}, MXID: "!encrypted:test"}}
	message := sidecar.MessageRecord{ChatID: 7, MessageID: 11, Content: sidecar.MessageContent{Type: "media", Kind: "photo", URL: "https://example.org/photo"}}
	if media := directMediaID(t.Context(), portal, message); media != nil {
		t.Fatalf("URL became a public media ID")
	}
	cfg := &bridgeconfig.Config{}
	cfg.Encryption.Require = true
	br.Matrix = &matrix.Connector{Config: cfg}
	message.Content.FileID = "123"
	if media := directMediaID(t.Context(), portal, message); media != nil {
		t.Fatal("unencrypted direct media in encrypted room")
	}
	cfg.DirectMedia.Encrypted = true
	if media := directMediaID(t.Context(), portal, message); media == nil {
		t.Fatal("explicit encrypted direct media disabled")
	}
}
