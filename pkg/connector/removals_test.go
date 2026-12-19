package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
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
		{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 9, MessageID: 11}},
		{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 9}},
		{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 9, MessageID: 11, UserID: 7, Reaction: "👍", Removed: true}},
	} {
		if err := ic.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: evt}); err != nil {
			t.Fatal(err)
		}
	}
	if got := matrix.intent.takeRedacted(); len(got) != 0 {
		t.Fatalf("redacted %v in another chat", got)
	}
	portal, err := ic.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), ic.portalKeyForChat(9))
	if err != nil || portal != nil {
		t.Fatalf("deletion created a portal for a never-bridged chat: %+v, %v", portal, err)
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
