package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// redactingMatrix records the events the bridge bot redacts.
type redactingMatrix struct {
	recordingMatrix
	intent redactingIntent
}

func (m *redactingMatrix) BotIntent() bridgev2.MatrixAPI { return &m.intent }

func (m *redactingMatrix) NewUserIntent(context.Context, id.UserID, string) (bridgev2.MatrixAPI, string, error) {
	return nil, "", nil
}

func (m *redactingMatrix) GhostIntent(networkid.UserID) bridgev2.MatrixAPI { return &m.intent }

func (m *redactingMatrix) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{}
}

func (m *redactingMatrix) ParseGhostMXID(id.UserID) (networkid.UserID, bool) { return "", false }

type redactingIntent struct {
	recordingIntent
	mu       sync.Mutex
	redacted []id.EventID
}

func (*redactingIntent) GetMXID() id.UserID { return "@inlinebot:example.org" }

func (*redactingIntent) IsDoublePuppet() bool { return false }

func (*redactingIntent) SetDisplayName(context.Context, string) error { return nil }

func (*redactingIntent) SetAvatarURL(context.Context, id.ContentURIString) error { return nil }

func (*redactingIntent) SetExtraProfileMeta(context.Context, any) error { return nil }

func (i *redactingIntent) SendMessage(_ context.Context, _ id.RoomID, evtType event.Type, content *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if redaction, ok := content.Parsed.(*event.RedactionEventContent); ok && evtType == event.EventRedaction {
		i.redacted = append(i.redacted, redaction.Redacts)
	}
	return &mautrix.RespSendEvent{EventID: "$sent"}, nil
}

func (i *redactingIntent) takeRedacted() []id.EventID {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := i.redacted
	i.redacted = nil
	return out
}

// hiddenChatClient has chat 8 hidden in Inline, with message 8/11 and a 👍 from
// user 7 already bridged to Matrix.
func hiddenChatClient(t *testing.T) (*InlineClient, *redactingMatrix) {
	t.Helper()
	db := testBridgeDatabase(t)
	matrix := &redactingMatrix{}
	br := bridgev2.NewBridge(db.BridgeID, db.Database, zerolog.Nop(), &bridgeconfig.BridgeConfig{SplitPortals: true}, matrix, &deliveryTestNetwork{}, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return nil })
	br.BackgroundCtx = t.Context()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(db.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}))
	must(db.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{}}))
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	must(err)
	t.Cleanup(login.BridgeState.Destroy)
	hidden := true
	ic := &InlineClient{UserLogin: login, AccountID: "42", dialogs: map[int64]sidecar.DialogRecord{8: {ChatID: 8, ChatListHidden: &hidden}}}
	key := ic.portalKeyForChat(8)
	must(db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: "!room:example.org", Metadata: &PortalMetadata{}}))
	must(db.Ghost.Insert(t.Context(), &database.Ghost{ID: "7"}))
	must(db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(8, 11), Room: key, SenderID: "7", SenderMXID: "@inline_7:example.org", MXID: "$msg", Timestamp: time.Unix(100, 0), Metadata: &MessageMetadata{}}))
	must(db.Reaction.Upsert(t.Context(), &database.Reaction{Room: key, MessageID: makeMessageID(8, 11), SenderID: "7", SenderMXID: "@inline_7:example.org", EmojiID: networkid.EmojiID(normalizeReaction("👍")), Emoji: normalizeReaction("👍"), MXID: "$reaction", Timestamp: time.Unix(101, 0)}))
	return ic, matrix
}

// #61: a hidden chat gets no new traffic, but deletions still reach the copies
// Matrix already has.
func TestHiddenChatStillAppliesDeletions(t *testing.T) {
	for name, test := range map[string]struct {
		event sidecar.ClientEvent
		want  id.EventID
	}{
		"message deleted":  {sidecar.ClientEvent{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 8, MessageID: 11}}, "$msg"},
		"history cleared":  {sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 8}}, "$msg"},
		"reaction removed": {sidecar.ClientEvent{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 8, MessageID: 11, UserID: 7, Reaction: "👍", Removed: true}}, "$reaction"},
	} {
		t.Run(name, func(t *testing.T) {
			ic, matrix := hiddenChatClient(t)
			if err := ic.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: test.event}); err != nil {
				t.Fatal(err)
			}
			if got := matrix.intent.takeRedacted(); len(got) != 1 || got[0] != test.want {
				t.Fatalf("redacted %v, want [%s]", got, test.want)
			}
		})
	}
}

// Deleting a whole chat's history has no cutoff date. It used to match nothing.
func TestFullHistoryClearReachesVisibleChat(t *testing.T) {
	ic, matrix := hiddenChatClient(t)
	ic.dialogs[8] = sidecar.DialogRecord{ChatID: 8}
	if err := ic.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 8}}}); err != nil {
		t.Fatal(err)
	}
	if got := matrix.intent.takeRedacted(); len(got) != 1 || got[0] != "$msg" {
		t.Fatalf("redacted %v, want [$msg]", got)
	}
}

func TestHiddenChatCutoffClearKeepsNewerMessages(t *testing.T) {
	ic, matrix := hiddenChatClient(t)
	before := int64(50)
	if err := ic.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 8, BeforeDate: &before}}}); err != nil {
		t.Fatal(err)
	}
	if got := matrix.intent.takeRedacted(); len(got) != 0 {
		t.Fatalf("redacted %v, want none after the cutoff", got)
	}
}

func TestHiddenChatNeverBridgedCreatesNoPortalOnDelete(t *testing.T) {
	ic, matrix := hiddenChatClient(t)
	hidden := true
	ic.dialogs[9] = sidecar.DialogRecord{ChatID: 9, ChatListHidden: &hidden}
	for _, evt := range []sidecar.ClientEvent{
		{Type: "MessageStored", MessageStored: &sidecar.MessageStoredEvent{Message: textMessage(9, 11, 100)}},
		{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 9, MessageID: 11}},
		{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 9}},
		{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 9, MessageID: 11, UserID: 7, Reaction: "👍", Removed: true}},
	} {
		if err := ic.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: evt}); err != nil {
			t.Fatal(err)
		}
		portal, err := ic.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), ic.portalKeyForChat(9))
		if err != nil || portal != nil {
			t.Fatalf("%s created a portal for a never-bridged chat: %+v, %v", evt.Type, portal, err)
		}
	}
	if got := matrix.intent.takeRedacted(); len(got) != 0 {
		t.Fatalf("redacted %v in another chat", got)
	}
}

// A deletion missed while offline reaches a hidden chat's room on reconnect,
// and nothing else from that chat does.
func TestReconcileAppliesMissedDeletionsToHiddenChat(t *testing.T) {
	ic, matrix := hiddenChatClient(t)
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		writeConnectorSidecarResult(t, w, "chat_state", sidecar.ChatStateSnapshot{ChatID: 8, DeletedMessageIDs: []int64{11, 12}})
	}))
	t.Cleanup(server.Close)
	ic.Sidecar = sidecar.NewClient(server.URL)
	if err := ic.reconcileDialogState(t.Context(), ic.dialogs[8]); err != nil {
		t.Fatal(err)
	}
	if got := matrix.intent.takeRedacted(); len(got) != 1 || got[0] != "$msg" {
		t.Fatalf("redacted %v, want [$msg]", got)
	}
	if len(paths) != 1 || paths[0] != "/rpc/state/chat" {
		t.Fatalf("adapter calls = %v, want only the chat state", paths)
	}
}

func (b *threadBridge) setParentHidden(hidden bool) {
	b.t.Helper()
	dialog := b.inline.dialogs[7]
	dialog.ChatListHidden = &hidden
	b.inline.dialogs[7] = dialog
	b.handle(sidecar.ClientEvent{Type: "ChatUpserted", ChatUpserted: &sidecar.ChatIDEvent{ChatID: 7}})
}

func hiddenChatWithEdit(t *testing.T) *threadBridge {
	t.Helper()
	b := newThreadBridge(t)
	hidden := true
	dialog := b.inline.dialogs[7]
	dialog.ChatListHidden = &hidden
	b.inline.dialogs[7] = dialog
	b.rememberDialog(dialog)
	edited := textMessage(7, 11, 100)
	edited.Content.Text, edited.Metadata.Revision = "Use gate B", int64Ptr(2)
	b.inline.messages[7] = []sidecar.MessageRecord{edited}
	return b
}

func TestHiddenChatMissedEdit(t *testing.T) {
	b := hiddenChatWithEdit(t)
	b.stored(b.inline.messages[7][0])
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("sent while hidden: %+v", sent)
	}

	b.inline.messages[7] = append(b.inline.messages[7], textMessage(7, 12, 101))
	dialog := b.inline.dialogs[7]
	dialog.LastMessageID = int64Ptr(12)
	b.inline.dialogs[7] = dialog
	b.setParentHidden(false)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	sent := b.matrix.out.take()
	if len(sent) != 2 || sent[1].message == nil || sent[1].message.Body != "7/12" {
		t.Fatalf("sent %+v, want an edit followed by 7/12", sent)
	}
	b.wantEdit(sent[:1], "$root", "Use gate B")

	b.wantNoEditRetry()
}

func (b *threadBridge) wantNoEditRetry() {
	t := b.t
	t.Helper()
	b.inline.takeCalls()
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("repeated delivery: %+v", sent)
	}
	if slices.Contains(b.inline.takeCalls(), "/rpc/state/chat/history") {
		t.Fatal("read saved history again after delivering the edit")
	}
}

func TestHiddenChatMissedEditAfterRestart(t *testing.T) {
	b := hiddenChatWithEdit(t)
	b.handle(sidecar.ClientEvent{Type: "MessageUpserted", MessageUpserted: &sidecar.MessageIDEvent{ChatID: 7, MessageID: 11}})
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("sent while hidden: %+v", sent)
	}

	// Reopen with the chat already visible. The omitted edits_current field
	// is also what a room saved before the upgrade contains.
	reopened := openThreadBridge(t, b.UserLogin.Bridge.DB, false)
	reopened.inline.messages = b.inline.messages
	mustNoError(t)(reopened.syncDialogs(t.Context(), false))
	reopened.wantEdit(reopened.matrix.out.take(), "$root", "Use gate B")
}

func TestHiddenParentMissedEditInThread(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	hidden := true
	b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70, ChatListHidden: &hidden}
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.setParentHidden(true)
	edited := &b.inline.messages[70][0]
	edited.Content.Text, edited.Metadata.Revision = "Use gate B", int64Ptr(2)
	b.stored(*edited)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("sent while parent hidden: %+v", sent)
	}
	b.setParentHidden(false)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$sent1", "Use gate B")
}

func TestReconcileHiddenChatMissedEdit(t *testing.T) {
	b := hiddenChatWithEdit(t)
	mustNoError(t)(b.reconcileDialogState(t.Context(), b.inline.dialogs[7]))
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("sent while hidden: %+v", sent)
	}
	b.setParentHidden(false)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$root", "Use gate B")
}

func twoMissedEdits(t *testing.T) (*threadBridge, id.EventID) {
	t.Helper()
	b := newThreadBridge(t)
	later := textMessage(7, 12, 101)
	b.stored(later)
	target := b.matrix.out.take()[0].id
	b.setParentHidden(true)
	earlier := textMessage(7, 11, 100)
	earlier.Content.Text, earlier.Metadata.Revision = "Use gate B", int64Ptr(2)
	later.Content.Text, later.Metadata.Revision = "See you there", int64Ptr(2)
	b.inline.messages[7] = []sidecar.MessageRecord{earlier, later}
	b.stored(earlier)
	b.stored(later)
	b.setParentHidden(false)

	return b, target
}

func TestHiddenChatMissedEditContinuesAfterFailure(t *testing.T) {
	b, target := twoMissedEdits(t)
	b.matrix.out.failEdit = "$root"
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), target, "See you there")
	b.matrix.out.failEdit = ""
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$root", "Use gate B")
}

func TestHiddenChatStopsSendingMissedEditsWhenHiddenAgain(t *testing.T) {
	b, target := twoMissedEdits(t)
	b.matrix.out.afterEdit = func() { b.setParentHidden(true) }
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	sent := b.matrix.out.take()
	if len(sent) != 1 {
		t.Fatalf("sent %d edits, want only the first before the chat was hidden", len(sent))
	}
	b.wantEdit(sent, "$root", "Use gate B")
	b.matrix.out.afterEdit = nil
	b.setParentHidden(false)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), target, "See you there")
}

func unavailablePhotoEdit(t *testing.T) (sidecar.MessageRecord, *atomic.Bool) {
	t.Helper()
	var available atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !available.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.Write([]byte("photo"))
	}))
	t.Cleanup(server.Close)
	edited := textMessage(7, 11, 100)
	edited.Content = sidecar.MessageContent{Type: "media", Kind: "photo", URL: server.URL + "/photo.jpg", FileName: stringPtr("photo.jpg")}
	edited.Metadata.Revision = int64Ptr(2)
	return edited, &available
}

func TestHiddenChatMissedEditsRetryWithoutNotices(t *testing.T) {
	b, target := twoMissedEdits(t)
	b.inline.takeCalls()
	b.inline.historyError = func(sidecar.HistoryRequest) string { return "Unavailable" }
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	if sent := b.matrix.out.take(); len(sent) != 0 || !slices.Contains(b.inline.takeCalls(), "/rpc/state/chat/history") {
		t.Fatalf("expected a failed saved history read, sent %+v", sent)
	}
	b.inline.historyError = nil

	photo, available := unavailablePhotoEdit(t)
	b.inline.messages[7][0] = photo
	b.matrix.out.failEdit = target
	for range 3 {
		mustNoError(t)(b.syncDialogs(t.Context(), false))
	}
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("sent %d events during three failed syncs, want no notices", len(sent))
	}
	b.matrix.out.failEdit = ""
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), target, "See you there")
	available.Store(true)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	sent := b.matrix.out.take()
	b.wantEdit(sent, "$root", "photo.jpg")
	if sent[0].message.NewContent.URL != "mxc://test/upload" {
		t.Fatal("missing uploaded photo")
	}
}

func TestLiveEditDownloadFailurePostsNotice(t *testing.T) {
	b := newThreadBridge(t)
	edited, _ := unavailablePhotoEdit(t)
	b.queueInlineMessage(t.Context(), edited)
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].message == nil || sent[0].message.MsgType != event.MsgNotice || sent[0].message.Body != "An error occurred while processing an incoming edit" {
		t.Fatalf("sent %+v, want one edit error notice", sent)
	}
}

func TestHiddenAgainDuringMissedEdit(t *testing.T) {
	b := hiddenChatWithEdit(t)
	b.stored(b.inline.messages[7][0])
	b.setParentHidden(false)
	visible := b.inline.dialogs[7]
	b.matrix.out.afterEdit = func() {
		b.setParentHidden(true)
		edited := &b.inline.messages[7][0]
		edited.Content.Text, edited.Metadata.Revision = "Use gate C", int64Ptr(3)
		b.stored(*edited)
		b.inline.dialogs[7] = visible
		b.rememberDialog(visible)
	}
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$root", "Use gate B")
	b.matrix.out.afterEdit = nil
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$root", "Use gate C")
}

func TestHiddenParentStopsMissedThreadEdits(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.reply(72, 2001)
	b.stored(b.original())
	b.wantReplies(71, 72)
	hidden := true
	b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70, ChatListHidden: &hidden}
	b.setParentHidden(true)
	for i, body := range []string{"Use gate B", "See you there"} {
		edited := &b.inline.messages[70][i]
		edited.Content.Text, edited.Metadata.Revision = body, int64Ptr(2)
		b.stored(*edited)
	}
	b.setParentHidden(false)
	b.matrix.out.afterEdit = func() { b.setParentHidden(true) }
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$sent1", "Use gate B")
	b.matrix.out.afterEdit = nil
	b.setParentHidden(false)
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$sent2", "See you there")
}

func TestHiddenChatDuringEarlierMissedEdit(t *testing.T) {
	b := newThreadBridge(t)
	must := mustNoError(t)
	// The dialogs page lists chat 6 before chat 7.
	must(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: b.portalKeyForChat(6), MXID: "!other:example.org", Metadata: &PortalMetadata{}}))
	b.inline.dialogs[6] = sidecar.DialogRecord{ChatID: 6, StructureKnown: true, LastMessageID: int64Ptr(11)}
	first := textMessage(6, 11, 100)
	b.stored(first)
	b.matrix.out.take()
	first.Content.Text, first.Metadata.Revision = "First edit", int64Ptr(2)
	b.inline.messages[6] = []sidecar.MessageRecord{first}
	b.matrix.out.afterEdit = func() {
		b.matrix.out.afterEdit = nil
		b.setParentHidden(true)
		edited := textMessage(7, 11, 100)
		edited.Content.Text, edited.Metadata.Revision = "Use gate B", int64Ptr(2)
		b.inline.messages[7] = []sidecar.MessageRecord{edited}
		b.stored(edited)
	}
	must(b.syncDialogs(t.Context(), false))
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].room != "!other:example.org" {
		t.Fatalf("sent %+v, want only the edit in chat 6", sent)
	}
	b.setParentHidden(false)
	must(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$root", "Use gate B")
}

// Rows written before 0.3.0 have a fingerprint of the content alone and no
// revision. The first comparison after an upgrade must not edit all of them.
func TestUpgradeDoesNotEditUnchangedMessages(t *testing.T) {
	b := newThreadBridge(t)
	must := mustNoError(t)
	db := b.UserLogin.Bridge.DB
	photo := func(id int64, url string) sidecar.MessageRecord {
		msg := textMessage(7, id, id)
		msg.Content = sidecar.MessageContent{Type: "media", Kind: "photo", FileID: "file", URL: url}
		return msg
	}
	formatted := textMessage(7, 23, 23)
	formatted.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "bold", Length: 1}}
	edited, shown := textMessage(7, 24, 24), textMessage(7, 27, 27)
	b.inline.messages[7] = nil
	for _, row := range []struct {
		saved, now sidecar.MessageRecord
		metadata   *MessageMetadata
	}{
		{saved: textMessage(7, 21, 21), now: textMessage(7, 21, 21)},
		{saved: photo(22, "https://cdn.example/a?exp=1"), now: photo(22, "https://cdn.example/a?exp=2")},
		{saved: textMessage(7, 23, 23), now: formatted},
		{saved: edited, now: edited},
		{saved: textMessage(7, 25, 25), now: textMessage(7, 25, 25), metadata: &MessageMetadata{}}, // sent from Matrix
		{saved: shown, now: shown},                                                                 // edited before the upgrade, and Matrix shows it
	} {
		meta := row.metadata
		if meta == nil {
			meta = &MessageMetadata{InlineFingerprint: legacyInlineMessageFingerprint(row.saved), MediaHandled: row.saved.Content.Type == "media"}
		}
		must(db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, row.now.MessageID), Room: b.room.PortalKey, SenderID: "7", SenderMXID: b.matrix.out.GetMXID(), MXID: id.EventID("$" + row.now.Content.Text + row.now.Content.URL), Timestamp: time.Unix(row.now.Timestamp, 0), Metadata: meta}))
		row.now.Metadata.Revision = int64Ptr(1)
		if row.now.MessageID == edited.MessageID {
			row.now.Content.Text, row.now.Metadata.Revision, row.now.Metadata.EditTimestamp = "changed", int64Ptr(2), int64Ptr(200)
		}
		if row.now.MessageID == shown.MessageID {
			row.now.Metadata.EditTimestamp = int64Ptr(100)
		}
		b.inline.messages[7] = append(b.inline.messages[7], row.now)
	}
	// This row was saved by 0.3.1; only its link has been signed again.
	current := photo(26, "https://cdn.example/b?exp=1")
	current.Metadata.Revision = int64Ptr(1)
	must(db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 26), Room: b.room.PortalKey, SenderID: "7", SenderMXID: b.matrix.out.GetMXID(), MXID: "$current", Timestamp: time.Unix(26, 0), Metadata: &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(current), MediaHandled: true, SourceRevision: int64Ptr(1), MediaIdentity: inlineMediaIdentity(current.Content)}}))
	current.Content.URL = "https://cdn.example/b?exp=2"
	b.inline.messages[7] = append(b.inline.messages[7], current)

	must(b.updateThreadMetadata(t.Context(), 7, func(meta *PortalMetadata) bool {
		meta.EditsCurrent = false
		return true
	}))
	must(b.syncDialogs(t.Context(), false))
	b.wantEdit(b.matrix.out.take(), "$7/24", "changed")
}

// Inline deletes a message while its missed edit waits for the same room.
func TestMissedEditDoesNotRestoreDeletedMessage(t *testing.T) {
	b := newThreadBridge(t)
	must := mustNoError(t)
	edited := textMessage(7, 11, 100)
	edited.Content.Text, edited.Metadata.Revision, edited.Metadata.EditTimestamp = "changed", int64Ptr(2), int64Ptr(200)
	b.inline.messages[7] = []sidecar.MessageRecord{edited}
	must(b.updateThreadMetadata(t.Context(), 7, func(meta *PortalMetadata) bool {
		meta.EditsCurrent = false
		return true
	}))
	compared := make(chan error, 1)
	b.matrix.out.onRedact = func() {
		// The deletion holds the room here, and its row still exists.
		go func() { compared <- b.sendMissedEdits(t.Context(), 7) }()
		time.Sleep(50 * time.Millisecond)
	}
	b.handle(sidecar.ClientEvent{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 7, MessageID: 11}})
	must(<-compared)
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].kind != event.EventRedaction {
		t.Fatalf("sent %+v, want one deletion", sent)
	}
	if row, err := b.bridgedMessage(t.Context(), "7/11"); err != nil || row != nil {
		t.Fatalf("deleted message is back: %v, %v", row, err)
	}
}
