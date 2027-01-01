package connector

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func fidelityInt(v int64) *int64      { return &v }
func fidelityString(v string) *string { return &v }

func TestMatrixRichTextUsesUTF16AndVerifiedMentions(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "fallback", Format: event.FormatHTML, FormattedBody: `<p>😀 <strong>bold <em>and italic</em></strong> <code>*literal*</code> <a href="https://example.com/?a=1&amp;b=2">link</a> <a href="https://matrix.to/#/@known:test">Known</a> <a href="javascript:alert(1)">unsafe</a></p><pre><code class="language-go">x &lt; y</code></pre>`}
	text, entities, err := matrixTextToInline(content, false, func(mxid id.UserID) *int64 {
		if mxid == "@known:test" {
			return fidelityInt(42)
		}
		return nil
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(text, "😀 bold and italic *literal* link Known unsafe\n") {
		t.Fatalf("text = %q", text)
	}
	kinds := map[string]sidecar.MessageEntityRecord{}
	for _, entity := range entities {
		kinds[entity.Kind] = entity
	}
	if kinds["TYPE_BOLD"].Offset != 3 || kinds["TYPE_BOLD"].Length != 15 {
		t.Fatalf("bold range = %+v", kinds["TYPE_BOLD"])
	}
	if kinds["TYPE_ITALIC"].Offset != 8 {
		t.Fatalf("italic = %+v", kinds["TYPE_ITALIC"])
	}
	if kinds["TYPE_MENTION"].UserID == nil || *kinds["TYPE_MENTION"].UserID != 42 {
		t.Fatalf("mention = %+v", kinds["TYPE_MENTION"])
	}
	if kinds["TYPE_PRE"].Value == nil || *kinds["TYPE_PRE"].Value != "go" {
		t.Fatalf("pre = %+v", kinds["TYPE_PRE"])
	}
	if len(entities) != 6 {
		t.Fatalf("entities = %#v", entities)
	}
}

func TestInlineRichTextEscapesCrossingsAndMalformedRanges(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "😀 <ab>&"}
	applyInlineEntities(content, content.Body, []sidecar.MessageEntityRecord{
		{Kind: "TYPE_BOLD", Offset: 0, Length: 5},
		{Kind: "TYPE_ITALIC", Offset: 3, Length: 4}, // crosses bold
		{Kind: "TYPE_CODE", Offset: 1, Length: 1},   // half surrogate, ignored
		{Kind: "TYPE_PRE", Offset: -1, Length: 2},
		{Kind: "TYPE_BOLD", Offset: 0, Length: 1 << 62},
		{Kind: "TYPE_TEXT_URL", Offset: 3, Length: 2, Value: fidelityString("javascript:alert(1)")},
	}, nil, nil)
	if content.Format != event.FormatHTML || strings.Contains(content.FormattedBody, "<ab>") || strings.Contains(content.FormattedBody, "javascript") || strings.Contains(content.FormattedBody, "<code>") {
		t.Fatalf("HTML = %q", content.FormattedBody)
	}
	roundTrip, entities, err := matrixTextToInline(content, false, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if roundTrip != content.Body {
		t.Fatalf("round trip = %q, want %q", roundTrip, content.Body)
	}
	if len(entities) < 2 {
		t.Fatalf("lost formatting: %+v", entities)
	}
	if content.Mentions == nil || content.Mentions.Room {
		t.Fatalf("mentions = %+v", content.Mentions)
	}
}

func TestInlineMentionsDoNotEscalateBroadcastOrUnknownIdentities(t *testing.T) {
	content := &event.MessageEventContent{Body: "Alice @room Unknown"}
	applyInlineEntities(content, content.Body, []sidecar.MessageEntityRecord{
		{Kind: "TYPE_MENTION", Offset: 0, Length: 5, UserID: fidelityInt(42)},
		{Kind: "TYPE_MENTION", Offset: 6, Length: 5, GroupID: fidelityInt(1)},
		{Kind: "TYPE_MENTION", Offset: 12, Length: 7, UserID: fidelityInt(99)},
	}, func(userID int64) id.UserID {
		if userID == 42 {
			return "@alice:test"
		}
		return ""
	}, nil)
	if content.Mentions.Room || len(content.Mentions.UserIDs) != 1 || content.Mentions.UserIDs[0] != "@alice:test" {
		t.Fatalf("mentions = %+v", content.Mentions)
	}
	if strings.Count(content.FormattedBody, "<a ") != 1 || !strings.Contains(content.FormattedBody, "Unknown") {
		t.Fatalf("HTML = %q", content.FormattedBody)
	}
}

func TestInlineEditOnlyNotifiesNewMentions(t *testing.T) {
	target := textMessage(7, 12, 101)
	target.SenderID = 8
	plain := textMessage(7, 13, 102)
	mentioned := plain
	mentioned.Content.Text = "Alice"
	mentioned.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "TYPE_MENTION", Length: 5, UserID: fidelityInt(8)}}
	reply := plain
	reply.ReplyToMessageID = &target.MessageID
	mentionedReply := mentioned
	mentionedReply.ReplyToMessageID = &target.MessageID
	retained := mentioned
	retained.Content.Text = "Alice!"
	self := plain
	self.Content.Text = "Me"
	self.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "TYPE_MENTION", Length: 2, UserID: fidelityInt(42)}}
	both := self
	both.Content.Text = "Me Alice"
	both.Metadata.Entities = []sidecar.MessageEntityRecord{
		self.Metadata.Entities[0],
		{Kind: "TYPE_MENTION", Offset: 3, Length: 5, UserID: fidelityInt(8)},
	}

	for _, test := range []struct {
		name   string
		before []sidecar.MessageRecord
		edit   sidecar.MessageRecord
		notify bool
	}{
		{"added", []sidecar.MessageRecord{plain}, mentioned, true},
		{"retained", []sidecar.MessageRecord{mentioned}, retained, false},
		{"retained and added", []sidecar.MessageRecord{self}, both, true},
		{"no saved content", nil, mentioned, false},
		{"reply to mentioned person", []sidecar.MessageRecord{target, reply}, mentionedReply, false},
		{"removed then re-added", []sidecar.MessageRecord{target, mentionedReply, reply}, mentionedReply, true},
		{"reply bridged before its target", []sidecar.MessageRecord{reply, target}, mentionedReply, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.users = map[int64]sidecar.UserRecord{8: {UserID: 8}}
			for _, msg := range test.before {
				b.stored(msg)
			}
			if test.before == nil {
				b.stored(plain)
				messages := b.UserLogin.Bridge.DB.Message
				row, err := messages.GetFirstPartByID(t.Context(), b.UserLogin.ID, makeMessageID(7, 13))
				mustNoError(t)(err)
				row.Metadata.(*MessageMetadata).MatrixContent = nil
				mustNoError(t)(messages.Update(t.Context(), row))
			}
			b.matrix.out.take()
			b.stored(test.edit)
			sent := b.matrix.out.take()
			if len(sent) != 1 || sent[0].message == nil || sent[0].message.NewContent == nil {
				t.Fatalf("want one edit, got %+v", sent)
			}
			edit := sent[0].message
			alice := []id.UserID{b.matrix.GhostIntent("8").GetMXID()}
			var wantTop []id.UserID
			if test.notify {
				wantTop = alice
			}
			wantInner := alice
			if len(test.edit.Metadata.Entities) == 2 {
				wantInner = []id.UserID{b.UserLogin.UserMXID, alice[0]}
			}
			if !slices.Equal(edit.Mentions.UserIDs, wantTop) || !slices.Equal(edit.NewContent.Mentions.UserIDs, wantInner) {
				t.Fatalf("top %v, inner %v, want top %v, inner %v", edit.Mentions.UserIDs, edit.NewContent.Mentions.UserIDs, wantTop, wantInner)
			}
		})
	}
}

func TestFormattingOnlyEditAndStaleSourceRevision(t *testing.T) {
	portal := testPortal("7")
	original := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, Content: sidecar.MessageContent{Type: "text", Text: "same"}, Metadata: sidecar.MessageMetadata{Revision: fidelityInt(3), EditTimestamp: fidelityInt(100)}}
	converted, err := convertInlineMessage(t.Context(), portal, nil, original)
	if err != nil {
		t.Fatal(err)
	}
	row := &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey, Metadata: converted.Parts[0].DBMetadata}
	changed := original
	changed.Metadata.Revision = fidelityInt(4)
	changed.Metadata.EditTimestamp = fidelityInt(101)
	changed.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "TYPE_BOLD", Offset: 0, Length: 4}}
	result, err := upsertExistingInlineMessage(t.Context(), portal, nil, []*database.Message{row}, changed)
	if err != nil || len(result.SubEvents) != 1 {
		t.Fatalf("format-only edit = %+v, %v", result, err)
	}
	edit, err := convertInlineMessageEdit(t.Context(), portal, nil, []*database.Message{row}, changed)
	if err != nil || len(edit.ModifiedParts) != 1 || edit.ModifiedParts[0].Content.Format != event.FormatHTML {
		t.Fatalf("converted edit = %+v, %v", edit, err)
	}
	conflict := original
	conflict.Content.Text = "different content at the same accepted revision"
	result, err = upsertExistingInlineMessage(t.Context(), portal, nil, []*database.Message{row}, conflict)
	if err != nil || len(result.SubEvents) != 0 {
		t.Fatalf("same-revision conflict = %+v, %v", result, err)
	}
	stale := original
	stale.Metadata.Revision = fidelityInt(2)
	stale.Content.Text = "older"
	result, err = upsertExistingInlineMessage(t.Context(), portal, nil, []*database.Message{row}, stale)
	if err != nil || len(result.SubEvents) != 0 {
		t.Fatalf("stale result = %+v, %v", result, err)
	}
	unversioned := original
	unversioned.Metadata = sidecar.MessageMetadata{}
	result, err = upsertExistingInlineMessage(t.Context(), portal, nil, []*database.Message{row}, unversioned)
	if err != nil || len(result.SubEvents) != 0 {
		t.Fatalf("unversioned replay = %+v, %v", result, err)
	}
}

func TestMessageTargetRejectsOtherChatAndReceiver(t *testing.T) {
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "account-a"}}}
	portal := testPortal("7")
	portal.Receiver = "account-a"
	for _, target := range []*database.Message{
		{ID: makeMessageID(8, 11), Room: portal.PortalKey},
		{ID: makeMessageID(7, 11), Room: networkid.PortalKey{ID: "7", Receiver: "account-b"}},
	} {
		if _, _, err := client.validatedTarget(portal, target); err == nil {
			t.Fatalf("accepted foreign target %+v", target)
		}
		if _, err := client.quotedMessage(&bridgev2.MatrixMessage{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{Portal: portal}, ReplyTo: target}, 7); err == nil {
			t.Fatalf("accepted foreign reply %+v", target)
		}
	}
	correct := &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey}
	if _, _, err := client.validatedTarget(portal, correct); err != nil {
		t.Fatal(err)
	}
	portal.Receiver = "account-b"
	if _, _, err := client.validatedTarget(portal, correct); err == nil {
		t.Fatal("accepted other login's portal")
	}
}

func TestCaptionEditReloadReusesMatrixMediaEnvelope(t *testing.T) {
	portal := testPortal("7")
	source := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "native-1", URL: "https://must-not-download.invalid/file", Caption: fidelityString("new caption")}, Metadata: sidecar.MessageMetadata{Revision: fidelityInt(2), Entities: []sidecar.MessageEntityRecord{{Kind: "TYPE_BOLD", Offset: 0, Length: 3}}}}
	saved := MessageMetadata{MediaHandled: true, MediaIdentity: inlineMediaIdentity(source.Content), MatrixContent: &event.MessageEventContent{MsgType: event.MsgImage, Body: "old caption", FileName: "image.jpg", URL: "mxc://test/stable", Info: &event.FileInfo{MimeType: "image/jpeg", Size: 123}}}
	path := filepath.Join(t.TempDir(), "caption.db")
	db := openTestBridgeDatabase(t, path)
	if err := db.Portal.Insert(t.Context(), &database.Portal{PortalKey: portal.PortalKey, MXID: "!media:test"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Ghost.Insert(t.Context(), &database.Ghost{ID: "42"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey, SenderID: "42", MXID: "$media", Timestamp: time.Now(), Metadata: &saved}); err != nil {
		t.Fatal(err)
	}
	if err := db.RawDB.Close(); err != nil {
		t.Fatal(err)
	}
	db = openTestBridgeDatabase(t, path)
	rows, err := db.Message.GetAllPartsByID(t.Context(), portal.Receiver, makeMessageID(7, 11))
	if err != nil || len(rows) != 1 {
		t.Fatalf("reload caption mapping: %+v, %v", rows, err)
	}
	row := rows[0]

	converted, err := convertInlineMessageEdit(t.Context(), portal, nil, []*database.Message{row}, source)
	if err != nil {
		t.Fatal(err)
	}
	content := converted.ModifiedParts[0].Content
	if content.URL != "mxc://test/stable" || content.Body != "new caption" || !strings.Contains(content.FormattedBody, "<strong>new</strong>") {
		t.Fatalf("caption edit = %+v", content)
	}
	replacement := cloneMatrixContent(content)
	replacement.URL = "mxc://test/replacement"
	if err := validateCaptionEdit(content, replacement); err == nil {
		t.Fatal("accepted attachment replacement")
	}
	textOnly := &event.MessageEventContent{MsgType: event.MsgText, Body: "replace attachment"}
	if err := validateCaptionEdit(content, textOnly); err == nil {
		t.Fatal("accepted attachment-to-text replacement")
	}
}

func TestCompletedMatrixUploadEchoReusesOriginalMedia(t *testing.T) {
	portal := testPortal("7")
	source := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, IsOutgoing: true, Content: sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "native", URL: "https://must-not-download.invalid"}}
	row := &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey, SenderID: makeUserID("42"), Metadata: &MessageMetadata{MatrixContent: &event.MessageEventContent{MsgType: event.MsgImage, Body: "picture.jpg", URL: "mxc://test/original"}}}
	edit, err := convertInlineMessageEdit(t.Context(), portal, nil, []*database.Message{row}, source)
	if err != nil {
		t.Fatal(err)
	}
	if edit.ModifiedParts[0].Content.URL != "mxc://test/original" || edit.ModifiedParts[0].Content.Body != "picture.jpg" {
		t.Fatalf("echo = %+v", edit)
	}
}

func TestAuthenticatedMatrixMediaTransportBoundsAndClassifies(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    int
		length    int64
		data      string
		max       int64
		permanent bool
		wantErr   bool
	}{
		{"small", 200, 4, "data", 8, false, false},
		{"declared oversize", 200, 100, "data", 8, true, true},
		{"chunked oversize", 200, -1, strings.Repeat("x", 33), 8, true, true},
		{"throttle", 429, 0, "", 8, false, true},
		{"server", 503, 0, "", 8, false, true},
		{"invalid", 404, 0, "", 8, true, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer secret-test-token" {
					t.Errorf("missing authenticated media request")
				}
				if r.URL.Path != "/_matrix/client/v1/media/download/test/file" {
					t.Errorf("media route = %s", r.URL.Path)
				}
				if test.length >= 0 {
					w.Header().Set("Content-Length", fmt.Sprint(test.length))
				}
				w.WriteHeader(test.status)
				if test.length < 0 {
					w.(http.Flusher).Flush()
				}
				_, _ = io.WriteString(w, test.data)
			}))
			defer server.Close()
			client, err := mautrix.NewClient(server.URL, "@bridge:test", "secret-test-token")
			if err != nil {
				t.Fatal(err)
			}
			client.DefaultHTTPRetries = 0
			data, err := downloadBoundedMatrixMedia(t.Context(), client, &event.MessageEventContent{URL: "mxc://test/file"}, test.max)
			if (err != nil) != test.wantErr {
				t.Fatalf("download bytes %q, error %v", data, err)
			}
			if err != nil && isPermanentMediaFailure(err) != test.permanent {
				t.Fatalf("error classification = %v: %v", isPermanentMediaFailure(err), err)
			}
		})
	}
}

type fidelityDownloadFunc func(context.Context, id.ContentURI) (*http.Response, error)

func (f fidelityDownloadFunc) Download(ctx context.Context, uri id.ContentURI) (*http.Response, error) {
	return f(ctx, uri)
}
func TestBoundedMatrixMediaEncryptedAttachments(t *testing.T) {
	file := attachment.NewEncryptedFile()
	encrypted := file.Encrypt([]byte("plaintext"))
	encrypted[0] ^= 0xff
	downloader := fidelityDownloadFunc(func(context.Context, id.ContentURI) (*http.Response, error) {
		return &http.Response{StatusCode: 200, ContentLength: 1, Body: io.NopCloser(strings.NewReader(string(encrypted)))}, nil
	})
	content := &event.MessageEventContent{File: &event.EncryptedFileInfo{EncryptedFile: *file, URL: "mxc://test/file"}}
	if _, err := downloadBoundedMatrixMedia(t.Context(), downloader, content, 64); err == nil || !isPermanentMediaFailure(err) {
		t.Fatalf("hash mismatch = %v", err)
	}
	if _, err := downloadBoundedMatrixMedia(t.Context(), downloader, content, 2); err == nil || !isPermanentMediaFailure(err) {
		t.Fatalf("lying Content-Length = %v", err)
	}
	floe := attachment.NewFLOEFile()
	encrypted, err := floe.Encrypt([]byte("photo"))
	if err != nil {
		t.Fatal(err)
	}
	content.File.EncryptedFile = *floe.ToStandard()
	data, err := downloadBoundedMatrixMedia(t.Context(), downloader, content, int64(len(encrypted)))
	if err != nil || string(data) != "photo" {
		t.Fatalf("FLOE download = %q, %v", data, err)
	}

	content.Info = &event.FileInfo{Size: 100}
	calls := 0
	neverDownload := fidelityDownloadFunc(func(context.Context, id.ContentURI) (*http.Response, error) {
		calls++
		return nil, fmt.Errorf("unexpected download")
	})
	if _, err := downloadBoundedMatrixMedia(t.Context(), neverDownload, content, 2); err == nil || calls != 0 {
		t.Fatalf("declared size = %v, calls %d", err, calls)
	}
}

func TestBoundedMatrixMediaNetworkFailureIsRetryable(t *testing.T) {
	downloader := fidelityDownloadFunc(func(context.Context, id.ContentURI) (*http.Response, error) { return nil, context.DeadlineExceeded })
	if _, err := downloadBoundedMatrixMedia(t.Context(), downloader, &event.MessageEventContent{URL: "mxc://test/file"}, 8); err == nil || isPermanentMediaFailure(err) {
		t.Fatalf("network error = %v", err)
	}
}

type matrixEditCase struct {
	name, text string
	before     string
	fromMatrix bool
	stored     *event.MessageEventContent
	refuse     bool
}

func (test matrixEditCase) target(t *testing.T, client *InlineClient, portal *bridgev2.Portal) *database.Message {
	t.Helper()
	target := &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey}
	if test.stored != nil {
		target.Metadata = &MessageMetadata{MatrixContent: test.stored, MediaHandled: true}
		return target
	}
	if test.fromMatrix {
		msg := &bridgev2.MatrixMessage{}
		msg.Content = &event.MessageEventContent{MsgType: event.MsgText, Body: "1" + test.text}
		sent, err := client.matrixSendResponse(msg, 7, &sidecar.MessageMutation{State: sidecar.TransactionCompleted, MessageID: fidelityInt(11)}, msg.Content.Body)
		if err != nil {
			t.Fatal(err)
		}
		sent.DB.Room = portal.PortalKey
		return sent.DB
	}
	source := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 1, Content: sidecar.MessageContent{Type: "text", Text: "1" + test.text}}
	if test.before != "" {
		source.Content.Text = "1" + test.before
	}
	if test.name == "formatting dropped" {
		source.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "TYPE_BOLD", Offset: 0, Length: 1}}
	}
	converted, err := convertInlineMessage(t.Context(), portal, nil, source)
	if err != nil {
		t.Fatal(err)
	}
	target.Metadata = converted.Parts[0].DBMetadata
	if test.before != "" {
		source.Content.Text = "1" + test.text
		if _, err := convertInlineMessageEdit(t.Context(), portal, nil, []*database.Message{target}, source); err != nil {
			t.Fatal(err)
		}
	}
	return target
}

func TestMatrixEditOfConvertedInlineText(t *testing.T) {
	const literal = " copied text\n\n… (message cut off, open Inline to read the rest)"
	long := strings.Repeat("x", 36_840)
	for _, test := range []matrixEditCase{
		{name: "plain", text: long, refuse: true},
		{name: "escaped", text: strings.Repeat("<tag>", 3_848), refuse: true},
		{name: "formatting dropped", text: strings.Repeat("x", 19_240)},
		{name: "literal notice from Inline", text: literal},
		{name: "literal notice from Matrix", text: literal, fromMatrix: true},
		{name: "Inline edit grows", before: literal, text: long, refuse: true},
		{name: "Inline edit shrinks", before: long, text: literal},
		{name: "cut caption stored before upgrade", stored: &event.MessageEventContent{
			MsgType: event.MsgImage, FileName: "photo.jpg", URL: "mxc://test/photo",
			Body: "1 visible caption\n\n… (message cut off, open Inline to read the rest)",
		}, refuse: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := optionsTestClient()
			adapter, paths, bodies := countingSidecar(t)
			client.Sidecar = adapter
			portal := testPortal("7")
			portal.Receiver = client.UserLogin.ID
			target := test.target(t, client, portal)
			original := target.Metadata.(*MessageMetadata).MatrixContent
			replacement := cloneMatrixContent(original)
			replacement.Body = "2" + original.Body[1:]
			err := client.HandleMatrixEdit(t.Context(), &bridgev2.MatrixEdit{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{Portal: portal, Content: replacement}, EditTarget: target})
			calls := paths()
			if test.refuse {
				if err == nil || !strings.Contains(err.Error(), "edit it in Inline") || len(calls) != 0 {
					t.Fatalf("edit = %v, adapter calls = %v, want refusal directing user to Inline and no calls", err, calls)
				}
				return
			}
			if err != nil || len(calls) != 1 || calls[0] != "/rpc/edit" {
				t.Fatalf("edit = %v, adapter calls = %v, want one successful edit", err, calls)
			}
			if got, _ := bodies()[0]["text"].(string); got != "2"+test.text {
				t.Fatalf("adapter did not receive the complete replacement (%d bytes sent, want %d)", len(got), 1+len(test.text))
			}
		})
	}
}

func TestMatrixEditRejectsAttachmentReplacementBeforeSourceMutation(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "unexpected source mutation", 500)
	}))
	defer server.Close()
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "42"}}, Sidecar: sidecar.NewClient(server.URL)}
	portal := testPortal("7")
	portal.Receiver = "42"
	original := &event.MessageEventContent{MsgType: event.MsgImage, Body: "picture.jpg", URL: "mxc://test/file", Info: &event.FileInfo{MimeType: "image/jpeg"}}
	target := &database.Message{ID: makeMessageID(7, 11), Room: portal.PortalKey, Metadata: &MessageMetadata{MatrixContent: original}}
	replacements := []*event.MessageEventContent{
		{MsgType: event.MsgText, Body: "replace with text"},
		{MsgType: event.MsgImage, Body: "new caption", FileName: "picture.jpg", URL: "mxc://test/replacement"},
	}
	for _, replacement := range replacements {
		err := client.HandleMatrixEdit(t.Context(), &bridgev2.MatrixEdit{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{Portal: portal, Content: replacement}, EditTarget: target})
		if err == nil {
			t.Fatal("accepted attachment replacement")
		}
	}
	if calls != 0 {
		t.Fatalf("source mutations before validation: %d", calls)
	}
	legitimate := cloneMatrixContent(original)
	legitimate.Body = "caption"
	legitimate.FileName = "picture.jpg"
	if err := validateCaptionEdit(original, legitimate); err != nil {
		t.Fatalf("caption with original filename rejected: %v", err)
	}
}

func TestMatrixTableCellsAndEmojiRetainTextAndOffsets(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "Build :failed: Mon Tue 1 20", Format: event.FormatHTML,
		FormattedBody: `<p>Build <img data-mx-emoticon src="mxc://example/one" alt=":failed:"></p><table>
          <thead><tr><th>Mon</th> <th>Tue</th></tr></thead>
          <tbody><tr><td>1</td><td><strong>20</strong></td></tr>
          <tr><td></td><td><img data-mx-emoticon alt="🟢" src="mxc://example/two"><i>ok</i></td></tr></tbody>
        </table><p>End</p>`}
	text, entities, err := matrixTextToInline(content, false, nil, nil)
	const want = "Build :failed:\nMon\tTue\n1\t20\n\t🟢ok\nEnd"
	if err != nil || text != want {
		t.Fatalf("table and emoji %q, err=%v", text, err)
	}
	if len(entities) != 2 {
		t.Fatalf("entities: %+v", entities)
	}
	for i, label := range []string{"20", "ok"} {
		if e := entities[i]; e.Offset != int64(utf16Length(text[:strings.Index(text, label)])) || e.Length != 2 {
			t.Fatalf("entity %s moved: %+v", label, e)
		}
	}
}

func TestMatrixEmojiCaptionAndTableSections(t *testing.T) {
	for html, want := range map[string]string{
		`12<table><tr><td>34</td></tr></table>56`:                        "12\n34\n56",
		"<table><tr><td>1</td></tr></table>\t<b>2</b>":                   "1\n\t2",
		`<img data-mx-emoticon src="mxc://example/one">`:                 ":unnamed-emoji:",
		`<img data-mx-emoticon src="mxc://example/one" alt=":success:">`: ":success:",
		`<img data-mx-emoticon title=":retry:" src="mxc://example/one">`: ":retry:",
		`<img alt="&lt;img&gt;" src="https://invalid.example/photo">`:    "<img>",
		`<table><tr><td><p>1</p></td><td> <b>2</b></td></tr></table>`:    "1\t 2",
		`<table><caption>Amounts</caption><tr><td><p>1</p></td><td><p>2</p></td><td></td></tr><tfoot><tr><td>Total</td><td>3</td></tr></tfoot></table>`: "Amounts\n1\t2\t\nTotal\t3",
		`<mx-reply><img data-mx-emoticon alt=":quoted:"></mx-reply><b>hello</b> <img data-mx-emoticon alt=":new:">`:                                     "hello :new:",
	} {
		content := &event.MessageEventContent{MsgType: event.MsgImage, Body: "caption", FileName: "photo.png", Format: event.FormatHTML, FormattedBody: html}
		text, _, err := matrixTextToInline(content, true, nil, nil)
		if err != nil || text != want {
			t.Errorf("%s => %q (want %q), err=%v", html, text, want, err)
		}
	}
}

func TestMatrixSuperscriptsReachInline(t *testing.T) {
	for _, tc := range []struct{ html, body, want string }{
		{`2<sup>10</sup> rows`, "2^10 rows", "2¹⁰ rows"},
		{`10<sup>-3</sup> g`, "10^-3 g", "10⁻³ g"},
		{`4 m<sup>2</sup>`, "4 m²", "4 m²"},
		{`CO<sub>2</sub>`, "CO2", "CO2"},
		{`2<sup>n</sup>`, "2^n", "2^n"},
		{`2<sup><b>1</b>0</sup>`, "2^10", "2¹⁰"},
		{`2<sup>2<i>n</i></sup>`, "2^2n", "2^(2n)"},
		{`2<sup>n+1</sup>`, "2^(n+1)", "2^(n+1)"},
		{`2<sup>(n+1)/2</sup>`, "2^((n+1)/2)", "2^((n+1)/2)"},
		{`2<sup>(n+1)</sup>`, "2^(n+1)", "2^(n+1)"},
		{`note<sup>[1]</sup>`, "note[1]", "note^[1]"},
		{`m<sup>²</sup> Acme<sup>™</sup>`, "m² Acme™", "m² Acme™"},
		{`1<sup>º</sup> 2<sup>ⁿ</sup> 1<sup>ˢᵗ</sup>`, "1º 2ⁿ 1ˢᵗ", "1º 2ⁿ 1ˢᵗ"},
		{`1<sup>ST</sup> 2<sup>nd</sup> 3<sup>rd</sup> n<sup>th</sup>`, "1ST 2nd 3rd nth", "1ST 2nd 3rd nth"},
		{`<b>1</b><sup>st</sup>`, "1st", "1st"},
		{`1<sup>er</sup> 1<sup>re</sup> 1<sup>ère</sup> 2<sup>ÈME</sup>`, "1er 1re 1ère 2ÈME", "1er 1re 1ère 2ÈME"},
		{`e<sup>st</sup>`, "e^st", "e^(st)"},
		{`Acme<sup>TM</sup> Acme<sup>℠</sup> Acme<sup>SM</sup> Acme<sup>©</sup>`, "AcmeTM Acme℠ AcmeSM Acme©", "AcmeTM Acme℠ AcmeSM Acme©"},
		{`2<sup>2<sup>3</sup></sup>`, "2^(2^3)", "2^(2³)"},
		{`2<sup>1<img alt="0"></sup>`, "2^10", "2^(10)"},
		{`2<sup>3&nbsp;</sup>rows`, "2³ rows", "2³\u00a0rows"},
		{"10<sup>\n-3\n</sup>g", "10^-3 g", "10\n⁻³\ng"},
		{"2<sup>\n</sup>rows", "2 rows", "2\nrows"},
		{`2<sup> 1 0 </sup>rows`, "2 1 0 rows", "2 ¹ ⁰ rows"},
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Body: tc.body, Format: event.FormatHTML, FormattedBody: tc.html}
		text, entities, err := matrixTextToInline(content, false, nil, nil)
		if err != nil || text != tc.want {
			t.Errorf("%s => %q (want %q), err=%v", tc.html, text, tc.want, err)
		}
		if strings.Contains(tc.html, "<sup><b>") && (len(entities) != 1 || entities[0].Kind != "TYPE_BOLD" || entities[0].Offset != 1 || entities[0].Length != 1) {
			t.Errorf("bold exponent digit: %+v", entities)
		}
	}
}

func TestMatrixTableAndEmojiSentToInline(t *testing.T) {
	b := newThreadBridge(t)
	msg := b.matrixReply("$formatted", nil)
	msg.ThreadRoot, msg.Content.RelatesTo = nil, nil
	msg.Content.Body = "Build :failed: Mon Tue 1 20"
	msg.Content.Format = event.FormatHTML
	msg.Content.FormattedBody = `Build <img data-mx-emoticon src="mxc://example/one" alt=":failed:"><table><tr><th>Mon</th><th>Tue</th></tr><tr><td>1</td><td>20</td></tr></table>`
	_, err := b.HandleMatrixMessage(t.Context(), msg)
	mustNoError(t)(err)
	if len(b.inline.sends) != 1 || b.inline.sends[0].Text != "Build :failed:\nMon\tTue\n1\t20" {
		t.Fatalf("sent %+v", b.inline.sends)
	}
}

func TestMatrixEmotesSentToInline(t *testing.T) {
	b := newThreadBridge(t)
	msg := b.matrixReply("$wave", nil)
	msg.ThreadRoot, msg.Content.RelatesTo = nil, nil
	msg.Content.MsgType, msg.Content.Body = event.MsgEmote, "👋 waves @alice"
	msg.Content.Format, msg.Content.FormattedBody = event.FormatHTML, "👋 <b>waves</b> @alice"
	resp, err := b.HandleMatrixMessage(t.Context(), msg)
	mustNoError(t)(err)
	want := []sidecar.MessageEntityRecord{{Kind: "TYPE_BOLD", Offset: 3, Length: 5}}
	if len(b.inline.sends) != 1 || b.inline.sends[0].Text != "👋 waves @alice" || !slices.Equal(b.inline.sends[0].Entities, want) {
		t.Fatalf("sent %+v", b.inline.sends)
	}
	if resp.DB.Metadata.(*MessageMetadata).MediaHandled {
		t.Fatal("text marked as media")
	}
}

func TestMatrixEmoteEditSentToInline(t *testing.T) {
	b := newThreadBridge(t)
	edit := b.matrixReply("$edit", nil)
	edit.Content = &event.MessageEventContent{MsgType: event.MsgEmote, Body: "smiles"}
	edit.ThreadRoot.Metadata = &MessageMetadata{MatrixContent: &event.MessageEventContent{MsgType: event.MsgEmote, Body: "waves"}}
	mustNoError(t)(b.HandleMatrixEdit(t.Context(), &bridgev2.MatrixEdit{MatrixEventBase: edit.MatrixEventBase, EditTarget: edit.ThreadRoot}))
	if len(b.inline.edits) != 1 || b.inline.edits[0].Text != "smiles" || len(b.inline.edits[0].Entities) != 0 {
		t.Fatalf("edits = %+v", b.inline.edits)
	}
}

// Inline signs a file's link again each time it sends the message, and adds a
// preview for a link in the caption later. Neither shows in Matrix.
func TestFileIsEditedOnlyWhenItsCaptionChanges(t *testing.T) {
	portal := testPortal("7")
	file := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, Metadata: sidecar.MessageMetadata{Revision: fidelityInt(0)}, Content: sidecar.MessageContent{
		Type: "media", Kind: "document", FileID: "5", FileName: stringPtr("plan.pdf"), Caption: stringPtr("see https://inline.chat"), URL: "https://r2.example/plan.pdf?X-Amz-Signature=a",
	}}
	existing := func() []*database.Message {
		return []*database.Message{{ID: makeMessageID(7, 11), Room: portal.PortalKey, Metadata: &MessageMetadata{
			InlineFingerprint: inlineMessageFingerprint(file), MediaHandled: true, SourceRevision: fidelityInt(0), MediaIdentity: inlineMediaIdentity(file.Content), PreviewDigest: inlinePreviewDigest(file),
			MatrixContent: &event.MessageEventContent{MsgType: event.MsgFile, Body: "see https://inline.chat", FileName: "plan.pdf", URL: "mxc://example.org/plan"},
		}}}
	}
	signAgain := func(now *sidecar.MessageRecord) { now.Content.URL = "https://r2.example/plan.pdf?X-Amz-Signature=b" }
	addPreview := func(now *sidecar.MessageRecord) {
		now.Metadata.Attachments = []sidecar.MessageAttachmentRecord{{Kind: "url_preview", URL: stringPtr("https://inline.chat"), Title: stringPtr("Inline")}}
	}
	for _, tc := range []struct {
		name    string
		changes []func(*sidecar.MessageRecord)
		edited  bool
	}{
		{"link signed again", []func(*sidecar.MessageRecord){signAgain}, false},
		{"preview added", []func(*sidecar.MessageRecord){addPreview}, false},
		{"both", []func(*sidecar.MessageRecord){signAgain, addPreview}, false},
		{"caption edited", []func(*sidecar.MessageRecord){signAgain, addPreview, func(now *sidecar.MessageRecord) {
			now.Content.Caption, now.Metadata.Revision = stringPtr("new plan"), fidelityInt(1)
		}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := file
			for _, change := range tc.changes {
				change(&now)
			}
			result, err := upsertExistingInlineMessage(t.Context(), portal, nil, existing(), now)
			if err != nil || (len(result.SubEvents) == 1) != tc.edited {
				t.Fatalf("edits = %d, want an edit: %t, %v", len(result.SubEvents), tc.edited, err)
			}
			if !tc.edited {
				return
			}
			edit, err := convertInlineMessageEdit(t.Context(), portal, nil, existing(), now)
			if err != nil || len(edit.ModifiedParts) != 1 {
				t.Fatalf("edit = %+v, %v", edit, err)
			}
			if content := edit.ModifiedParts[0].Content; content.URL != "mxc://example.org/plan" || content.Body != "new plan" {
				t.Fatalf("edit sent %q with %q", content.URL, content.Body)
			}
		})
	}
}
