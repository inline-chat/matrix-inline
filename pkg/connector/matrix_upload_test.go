package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Record Matrix messages as usual, but exercise the actual ASIntent size
// check, encryption and HTTP upload, including non-JSON proxy refusals.
type matrixUploadIntent struct {
	bridgev2.MatrixAPI
	uploader bridgev2.MatrixAPI
}

func (m *matrixUploadIntent) UploadMedia(ctx context.Context, room id.RoomID, data []byte, name, mime string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	return m.uploader.UploadMedia(ctx, room, data, name, mime)
}

func acknowledgeTestEvent(t *testing.T, w http.ResponseWriter, r *http.Request, ack *atomic.Uint64) {
	t.Helper()
	var req sidecar.EventAckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		t.Error(err)
	}
	ack.Store(req.Sequence)
	json.NewEncoder(w).Encode(sidecar.EventAckResponse{Generation: "test", AcknowledgedSequence: req.Sequence})
}

func TestUploadLimitDoesNotBlockLiveEvents(t *testing.T) {
	const payload = "abcd"
	for _, tc := range []struct {
		name   string
		limit  int64
		status int
		code   string
		retry  bool
	}{
		{"at limit", 4, 200, "", false},
		{"library refusal", 3, 200, "", false},
		{"homeserver refusal", 4, 413, "M_TOO_LARGE", false},
		{"proxy refusal", 4, 413, "", false},
		{"temporary refusal", 4, 413, "M_TOO_LARGE", true},
		{"rate limit", 4, 429, "M_LIMIT_EXCEEDED", true},
		{"server failure", 4, 503, "M_UNKNOWN", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newThreadBridge(t)
			ctx := t.Context()
			b.storeNamespace, b.sidecarEventGeneration = "fixture", "test"
			var downloads, uploads atomic.Int32
			var ack atomic.Uint64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/file":
					downloads.Add(1)
					io.WriteString(w, payload)
				case "/_matrix/media/v3/upload":
					data, err := io.ReadAll(r.Body)
					if err != nil || len(data) != len(payload) || r.Method != "POST" {
						t.Errorf("wrong upload: %d bytes, %v", len(data), err)
					}
					if (uploads.Add(1) == 1 || !tc.retry) && tc.status != 200 {
						if tc.retry && tc.status == 413 {
							w.Header().Set("Retry-After", "1")
						}
						w.WriteHeader(tc.status)
						if tc.code == "" {
							io.WriteString(w, "request body exceeded proxy limit")
						} else {
							fmt.Fprintf(w, `{"errcode":%q,"error":"private upload details"}`, tc.code)
						}
						return
					}
					io.WriteString(w, `{"content_uri":"mxc://example.org/file"}`)
				case "/rpc/events/ack":
					acknowledgeTestEvent(t, w, r, &ack)
				default:
					b.inline.ServeHTTP(w, r)
				}
			}))
			defer srv.Close()
			b.Sidecar = sidecar.NewClient(srv.URL).WithSessionNamespace("fixture")
			mx, err := mautrix.NewClient(srv.URL, "@bot:example.org", "fixture")
			mustNoError(t)(err)
			mx.DefaultHTTPRetries = 0
			cfg := &bridgeconfig.Config{}
			cfg.Encryption.Require = true
			app := &matrix.Connector{
				Config:      cfg,
				MediaConfig: mautrix.RespMediaConfig{UploadSize: tc.limit},
				Bot:         &appservice.IntentAPI{Client: mx, UserID: mx.UserID, Registered: true},
			}
			ghost, err := b.UserLogin.Bridge.GetGhostByID(ctx, "7")
			mustNoError(t)(err)
			ghost.Intent = &matrixUploadIntent{MatrixAPI: ghost.Intent, uploader: app.BotIntent()}
			receive := func(seq uint64, m sidecar.MessageRecord) error {
				return b.handleSequencedSidecarEvent(ctx, &sidecar.EventEnvelope{
					SessionNamespace: "fixture", Generation: "test", Reliability: sidecar.EventLossless, Sequence: &seq,
					Event: sidecar.ClientEvent{Type: "MessageStored", MessageStored: &sidecar.MessageStoredEvent{Message: m}},
				})
			}
			file := textMessage(7, 12, 2000)
			file.Content = sidecar.MessageContent{Type: "media", Kind: "document", FileName: stringPtr("report.pdf"), Caption: stringPtr("Quarterly report"), URL: srv.URL + "/file"}
			err = receive(1, file)
			if tc.retry {
				if err == nil || ack.Load() != 0 || b.lastSidecarSequence != 0 {
					t.Fatalf("temporary refusal advanced delivery: %v / %d", err, ack.Load())
				}
				b.matrix.out.take()
				err = receive(1, file)
			}
			mustNoError(t)(err)
			if ack.Load() != 1 {
				t.Fatal("missing media acknowledgement")
			}
			b.stored(file)
			mustNoError(t)(receive(2, textMessage(7, 13, 2001)))
			sent := b.matrix.out.take()
			if len(sent) != 2 || sent[1].message.Body != "7/13" || ack.Load() != 2 || b.lastSidecarSequence != 2 {
				t.Fatalf("got %d events, cursor %d, ack %d", len(sent), b.lastSidecarSequence, ack.Load())
			}
			first := sent[0].message
			if tc.limit < 4 || (!tc.retry && tc.status == 413) {
				if first.MsgType != event.MsgNotice || first.Body != "[Inline media unavailable: report.pdf]\nQuarterly report" || first.File != nil || first.URL != "" {
					t.Fatalf("wrong unavailable notice: %+v", first)
				}
			} else if first.File == nil || first.File.URL != "mxc://example.org/file" || first.Body != "Quarterly report" {
				t.Fatalf("expected encrypted upload with caption: %+v", first)
			}
			row, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, "42", "7/12")
			if err != nil || row == nil || row.MXID != sent[0].id || !row.Metadata.(*MessageMetadata).MediaHandled {
				t.Fatalf("missing durable mapping, %v", err)
			}
			want := int32(1)
			if tc.retry {
				want++
			}
			if downloads.Load() != want || (tc.limit >= 4 && uploads.Load() != want) || (tc.limit < 4 && uploads.Load() != 0) {
				t.Fatalf("downloads=%d, uploads=%d", downloads.Load(), uploads.Load())
			}
		})
	}
}

func TestAdvertisedUploadLimitAndRestart(t *testing.T) {
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		io.WriteString(w, "data")
	}))
	defer server.Close()
	ctx := t.Context()
	file := textMessage(7, 12, 2000)
	file.Content = sidecar.MessageContent{Type: "media", Kind: "document", FileID: "99", FileName: stringPtr("report.pdf"), Caption: stringPtr("caption"), SizeBytes: uint64Ptr(4), URL: server.URL}
	path := filepath.Join(t.TempDir(), "bridge.db")
	b := openThreadBridge(t, openTestBridgeDatabase(t, path), true)
	network := &InlineConnector{}
	b.UserLogin.Bridge.Network = network
	network.SetMaxFileSize(3)
	// Even a permanent upload refusal is not delivered until the notice is.
	b.matrix.out.failRoom = b.room.MXID
	if result := b.queueInlineMessage(ctx, file); historyDeliveryAccepted(result) {
		t.Fatal("accepted a notice the homeserver couldn't deliver")
	}
	b.matrix.out.failRoom = ""
	b.stored(file)
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].message.MsgType != event.MsgNotice || !strings.HasSuffix(sent[0].message.Body, "\ncaption") || downloads.Load() != 0 {
		t.Fatalf("expected one notice without fetching known oversize file, %d events, %d downloads", len(sent), downloads.Load())
	}
	mustNoError(t)(b.UserLogin.Bridge.DB.RawDB.Close())
	restarted := openThreadBridge(t, openTestBridgeDatabase(t, path), false)
	restarted.stored(file)
	row, err := restarted.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, "42", "7/12")
	if err != nil || row == nil || row.MXID != sent[0].id || len(restarted.matrix.out.take()) != 0 || downloads.Load() != 0 {
		t.Fatalf("lost or repeated notice after restart, %v", err)
	}
}

func TestUploadLimitChecksActualBytes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chunked" {
			w.(http.Flusher).Flush()
		}
		io.WriteString(w, "data")
	}))
	defer server.Close()
	portal := testPortal("7")
	network := &InlineConnector{}
	portal.Bridge = &bridgev2.Bridge{Network: network}
	for _, path := range []string{"/known", "/chunked"} {
		for _, limit := range []int64{0, 3, 4, 5} {
			network.SetMaxFileSize(limit)
			data, err := downloadInlineMedia(t.Context(), portal, sidecar.MessageContent{URL: server.URL + path, SizeBytes: uint64Ptr(1)})
			if limit == 3 {
				if !isPermanentMediaFailure(err) || len(data) != 0 {
					t.Errorf("%s accepted over-limit bytes, %v", path, err)
				}
			} else if err != nil || string(data) != "data" {
				t.Errorf("%s failed at limit %d, %v", path, limit, err)
			}
		}
	}
}

func TestMatrixUploadSizeErrors(t *testing.T) {
	for _, tc := range []struct {
		err       error
		permanent bool
	}{
		{fmt.Errorf("during upload: %w", bridgev2.ErrMediaTooLarge), true},
		{fmt.Errorf("during upload: %w", mautrix.MTooLarge), true},
		{mautrix.MTooLarge.WithCanRetry(true), false},
		{errors.New("M_TOO_LARGE"), false},
		{context.DeadlineExceeded, false},
		{mautrix.MForbidden, false},
		{mautrix.HTTPError{Response: &http.Response{StatusCode: 503}, RespError: &mautrix.MTooLarge}, false},
		{mautrix.HTTPError{Response: &http.Response{StatusCode: 413}, RespError: &mautrix.RespError{ErrCode: "M_TOO_LARGE", CanRetry: true}}, false},
	} {
		if matrixUploadTooLarge(tc.err) != tc.permanent {
			t.Errorf("wrong upload classification for %v", tc.err)
		}
	}
}
