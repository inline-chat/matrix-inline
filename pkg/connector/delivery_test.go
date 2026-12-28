package connector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	_ "github.com/mattn/go-sqlite3"
	"github.com/rs/zerolog"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/sqlstatestore"
)

func openTestBridgeDatabase(t *testing.T, path string) *database.Database {
	t.Helper()
	raw, err := sql.Open("sqlite3", path+"?_foreign_keys=on")
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	wrapped, err := dbutil.NewWithDB(raw, "sqlite3")
	if err != nil {
		t.Fatal(err)
	}
	db := database.New("inline-test", (&InlineConnector{}).GetDBMetaTypes(), wrapped)
	if err := db.Upgrade(t.Context()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { raw.Close() })
	return db
}
func testBridgeDatabase(t *testing.T) *database.Database {
	return openTestBridgeDatabase(t, filepath.Join(t.TempDir(), "bridge.db"))
}
func testDeliveryClient(db *database.Database) *InlineClient {
	return &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "42"}, Bridge: &bridgev2.Bridge{ID: db.BridgeID, DB: db, BackgroundCtx: context.Background()}}, storeNamespace: "account-42"}
}
func TestDeliveryMappingSurvivesReopenAndRejectsMissingOrForeign(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	db := openTestBridgeDatabase(t, path)
	client := testDeliveryClient(db)
	if err := client.verifyMessageDelivery(t.Context(), 7, 11); err == nil {
		t.Fatal("unmapped delivery accepted")
	}
	key := client.portalKeyForChat(7)
	if err := db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: "!room:example.org"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Ghost.Insert(t.Context(), &database.Ghost{ID: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 11), Room: key, SenderID: "1", MXID: "$message", Timestamp: time.Now(), Metadata: &MessageMetadata{}}); err != nil {
		t.Fatal(err)
	}
	if err := client.verifyMessageDelivery(t.Context(), 7, 11); err != nil {
		t.Fatal(err)
	}
	db.RawDB.Close()
	reopened := testDeliveryClient(openTestBridgeDatabase(t, path))
	if err := reopened.verifyMessageDelivery(t.Context(), 7, 11); err != nil {
		t.Fatal(err)
	}
	reopened.UserLogin.ID = "43"
	if err := reopened.verifyMessageDelivery(t.Context(), 7, 11); err == nil {
		t.Fatal("foreign login mapping accepted")
	}
}
func TestReadIntentDurableAndAccountIsolated(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	db := openTestBridgeDatabase(t, path)
	client := testDeliveryClient(db)
	maxID := int64(99)
	if err := client.saveReadIntent(t.Context(), &sidecar.ReadStateRecord{ChatID: 7, ReadMaxID: &maxID, MarkedUnread: true}); err != nil {
		t.Fatal(err)
	}
	db.RawDB.Close()
	client = testDeliveryClient(openTestBridgeDatabase(t, path))
	state, err := client.loadReadIntent(t.Context(), 7)
	if err != nil || state == nil || *state.ReadMaxID != 99 || !state.MarkedUnread {
		t.Fatalf("lost durable intent: %+v %v", state, err)
	}
	client.storeNamespace = "new-account"
	if state, err := client.loadReadIntent(t.Context(), 7); err != nil || state != nil {
		t.Fatalf("intent crossed namespaces: %+v %v", state, err)
	}
	client.UserLogin.Bridge.DB.RawDB.Close()
	if err := client.saveReadIntent(t.Context(), &sidecar.ReadStateRecord{ChatID: 7}); err == nil {
		t.Fatal("failed write accepted")
	}
}
func TestHistoryCompletionRejectsAdmissionAndBackgrounding(t *testing.T) {
	for _, res := range []bridgev2.EventHandlingResult{bridgev2.EventHandlingResultQueued, {Success: true, Queued: true, Error: bridgev2.ErrHandlerBackgrounded}, {Success: true, Error: errors.New("late failure")}} {
		if historyDeliveryAccepted(res) || eventHandlingResultError("test", res) == nil {
			t.Fatalf("pending result accepted: %+v", res)
		}
	}
	request := historyRequestForDelivery(sidecar.DialogRecord{ChatID: 7}, 0, 20)
	if request.AfterMessageID != nil || request.BeforeMessageID == nil || *request.BeforeMessageID != 21 {
		t.Fatal("initial catchup requests latest window instead of oldest page")
	}
}
func TestVerifiedReadPrefixStopsBeforeUnreadOrUnmappedEvent(t *testing.T) {
	key := networkid.PortalKey{ID: "7", Receiver: "42"}
	lookup := func(_ context.Context, eventID id.EventID) (*database.Message, error) {
		switch eventID {
		case "$read1":
			return &database.Message{ID: "7/1", Room: key, MXID: eventID}, nil
		case "$unread":
			return &database.Message{ID: "7/9", Room: key, MXID: eventID}, nil
		case "$read2":
			return &database.Message{ID: "7/2", Room: key, MXID: eventID}, nil
		}
		return nil, nil
	}
	for _, barrier := range []*event.Event{{ID: "$unread", Type: event.EventMessage}, {ID: "$unknown", Type: event.EventSticker}} {
		target, err := verifiedReadPrefix(t.Context(), []*event.Event{{ID: "$read1", Type: event.EventMessage}, barrier, {ID: "$read2", Type: event.EventMessage}}, readScope{key: key, chatID: 7}, 2, lookup)
		if err != nil || target != "$read1" {
			t.Fatalf("crossed timeline barrier: %s %v", target, err)
		}
	}
	target, err := verifiedReadPrefix(t.Context(), []*event.Event{{ID: "$read1", Type: event.EventMessage}}, readScope{key: networkid.PortalKey{ID: "7", Receiver: "other"}, chatID: 7}, 2, lookup)
	if err != nil || target != "" {
		t.Fatalf("crossed account boundary: %s %v", target, err)
	}
}
func TestBackfillRejectsForeignChatInsteadOfSkipping(t *testing.T) {
	_, _, err := (&InlineClient{}).backfillMessagesFromHistory(t.Context(), testPortal("7"), []sidecar.MessageRecord{{ChatID: 8, MessageID: 1, Content: sidecar.MessageContent{Type: "text", Text: "foreign"}}})
	if err == nil {
		t.Fatal("foreign backfill accepted")
	}
}

// Exercise the pinned framework itself: an unbuffered queue can still return
// success while its handler is blocked. Such a result must not retire source work.
type deliveryTestMatrix struct{ bridgev2.MatrixConnector }

func (*deliveryTestMatrix) Init(*bridgev2.Bridge)         {}
func (*deliveryTestMatrix) BotIntent() bridgev2.MatrixAPI { return &deliveryTestIntent{} }
func (*deliveryTestMatrix) NewUserIntent(context.Context, id.UserID, string) (bridgev2.MatrixAPI, string, error) {
	return nil, "", nil
}

type deliveryTestIntent struct{ bridgev2.MatrixAPI }

func (*deliveryTestIntent) EnsureInvited(context.Context, id.RoomID, id.UserID) error { return nil }

type deliveryTestNetwork struct{ bridgev2.NetworkConnector }

func (*deliveryTestNetwork) Init(*bridgev2.Bridge) {}
func (*deliveryTestNetwork) GetDBMetaTypes() database.MetaTypes {
	return (&InlineConnector{}).GetDBMetaTypes()
}
func (*deliveryTestNetwork) LoadUserLogin(_ context.Context, login *bridgev2.UserLogin) error {
	login.Client = &InlineClient{UserLogin: login}
	return nil
}
func (*deliveryTestNetwork) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{}
}

func insertTestLogin(t *testing.T, br *bridgev2.Bridge, metadata *UserLoginMetadata) *bridgev2.UserLogin {
	t.Helper()
	if err := br.DB.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}); err != nil {
		t.Fatal(err)
	}
	if err := br.DB.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: metadata}); err != nil {
		t.Fatal(err)
	}
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	if err != nil || login == nil {
		t.Fatalf("load login: %v", err)
	}
	t.Cleanup(login.BridgeState.Destroy)
	return login
}

func TestFrameworkBackgroundResultCannotCommitDelivery(t *testing.T) {
	db := testBridgeDatabase(t)
	br := bridgev2.NewBridge(db.BridgeID, db.Database, zerolog.Nop(), &bridgeconfig.BridgeConfig{SplitPortals: true}, &deliveryTestMatrix{}, &deliveryTestNetwork{}, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return nil })
	br.BackgroundCtx = t.Context()
	login := insertTestLogin(t, br, &UserLoginMetadata{})
	key := networkid.PortalKey{ID: "7", Receiver: "42"}
	if err := db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: "!room:example.org"}); err != nil {
		t.Fatal(err)
	}
	previousTicks := bridgev2.EventHandlingTimeoutTicks
	br.Config.PortalEventBuffer = 0
	bridgev2.EventHandlingTimeoutTicks = 0
	t.Cleanup(func() { bridgev2.EventHandlingTimeoutTicks = previousTicks })
	release, done := make(chan struct{}), make(chan struct{})
	res := br.QueueRemoteEvent(login, &simplevent.EventMeta{Type: bridgev2.RemoteEventUnknown, PortalKey: key, PreHandleFunc: func(context.Context, *bridgev2.Portal) { <-release }, PostHandleFunc: func(context.Context, *bridgev2.Portal) { close(done) }})
	if !res.Success || !res.Queued {
		close(release)
		t.Fatalf("framework behavior changed: %+v", res)
	}
	if eventHandlingResultError("held event", res) == nil {
		close(release)
		t.Fatal("backgrounded event acknowledged")
	}
	close(release)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("held handler failed to finish")
	}
	// The production configuration keeps the lane synchronous even for slow work.
	bridgev2.EventHandlingTimeoutTicks = int(^uint(0) >> 1)
	if err := validatePortalEventDelivery(br.Config); err != nil {
		t.Fatal(err)
	}
	release, done = make(chan struct{}), make(chan struct{})
	entered := make(chan struct{})
	results := make(chan bridgev2.EventHandlingResult, 1)
	go func() {
		results <- br.QueueRemoteEvent(login, &simplevent.EventMeta{Type: bridgev2.RemoteEventUnknown, PortalKey: key, PreHandleFunc: func(context.Context, *bridgev2.Portal) { close(entered); <-release }})
	}()
	<-entered
	select {
	case result := <-results:
		close(release)
		t.Fatalf("returned before completion: %+v", result)
	default:
	}
	close(release)
	select {
	case result := <-results:
		if err := eventHandlingResultError("finished event", result); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("completed event did not return")
	}
}

func TestPrivateReadTransportPreservesThreadsAndManualUnread(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		if r.Method != "POST" {
			t.Errorf("unexpected read side effect: %s %s", r.Method, r.URL.Path)
		}
		var request map[string]any
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		switch calls {
		case 1:
			if !strings.HasSuffix(r.URL.Path, "/receipt/m.read.private/$safe") || request["thread_id"] != "main" {
				t.Errorf("expected private main timeline receipt: %s %+v", r.URL.Path, request)
			}
		case 2:
			if !strings.HasSuffix(r.URL.Path, "/read_markers") || request["m.fully_read"] != "$safe" {
				t.Errorf("expected fully-read marker: %s %+v", r.URL.Path, request)
			}
		}
		if _, unthreaded := request["m.read.private"]; unthreaded {
			t.Error("unthreaded receipt would clear unread replies")
		}
		if _, public := request["m.read"]; public {
			t.Error("source receipt exposed publicly")
		}
		if _, unread := request["marked_unread"]; unread {
			t.Error("manual unread overwritten")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, "{}")
	}))
	defer server.Close()
	client, err := mautrix.NewClient(server.URL, "@self:example.org", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	as := appservice.Create()
	as.HomeserverDomain = "example.org"
	as.Registration = appservice.CreateRegistration()
	as.Registration.SenderLocalpart = "bot"
	as.DoublePuppetValue = "inline-test"
	if err := as.SetHomeserverURL(server.URL); err != nil {
		t.Fatal(err)
	}
	intent := as.NewIntentAPI("self")
	intent.Client = client
	intent.IsCustomPuppet = true
	if err := writePrivateReadMarkers(t.Context(), intent, "!room:example.org", "$safe"); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("receipt made %d writes", calls)
	}
}
func TestReadTimelineRequiresOriginAndHonorsBound(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"start":"%d","end":"%d","chunk":[{"event_id":"$%d","type":"m.room.message","content":{"msgtype":"m.text","body":"x"}}]}`, calls, calls+1, calls)
	}))
	defer server.Close()
	client, err := mautrix.NewClient(server.URL, "@self:example.org", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := readTimeline(t.Context(), client, "!room:example.org"); err == nil {
		t.Fatal("partial timeline was treated as complete")
	}
	if calls != 20 {
		t.Fatalf("unbounded inspection: %d requests", calls)
	}
}

func TestReadTimelineContinuesAcrossEmptyIntermediatePage(t *testing.T) {
	var cursors []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cursor := r.URL.Query().Get("from")
		cursors = append(cursors, cursor)
		w.Header().Set("Content-Type", "application/json")
		switch cursor {
		case "":
			fmt.Fprint(w, `{"start":"latest","end":"gap","chunk":[{"event_id":"$new","type":"m.room.message","content":{"msgtype":"m.text","body":"new"}}]}`)
		case "gap":
			fmt.Fprint(w, `{"start":"gap","end":"old","chunk":[]}`)
		case "old":
			fmt.Fprint(w, `{"start":"old","chunk":[{"event_id":"$old","type":"m.room.message","content":{"msgtype":"m.text","body":"old"}}]}`)
		default:
			t.Errorf("unexpected timeline cursor %q", cursor)
			http.Error(w, "unexpected cursor", 400)
		}
	}))
	defer server.Close()
	client, err := mautrix.NewClient(server.URL, "@self:example.org", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	timeline, err := readTimeline(t.Context(), client, "!room:example.org")
	if err != nil {
		t.Fatal(err)
	}
	if len(cursors) != 3 || len(timeline) != 2 || timeline[0].ID != "$old" || timeline[1].ID != "$new" {
		t.Fatalf("empty page silently omitted older history: cursors=%v events=%v", cursors, timeline)
	}
}

const refusalRoom = id.RoomID("!room:example.org")

type refusalBridge struct {
	*threadBridge
	attempts atomic.Int32
	canRetry atomic.Bool
	status   atomic.Int32
	whoami   atomic.Int32
	sent     chan string
}

// Use a real ASIntent and SQL state store so mautrix decides whether to
// join, invite or send, including when the ban hasn't reached the bridge.
func newRefusalBridge(t *testing.T, cached event.Membership) *refusalBridge {
	const ghostID = id.UserID("@inline_7:example.org")
	b := &refusalBridge{threadBridge: newThreadBridge(t), sent: make(chan string, 3)}
	b.status.Store(http.StatusForbidden)
	b.UserLogin.User.ManagementRoom = managementRoom
	b.matrix.guest = event.MembershipJoin
	b.commandMembers(b.UserLogin.UserMXID)
	b.users = map[int64]sidecar.UserRecord{7: {UserID: 7, DisplayName: stringPtr("Noisy Bot")}}
	db := b.UserLogin.Bridge.DB
	ctx, must := t.Context(), mustNoError(t)
	b.storeNamespace, b.sidecarEventGeneration = "fixture", "test"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rest, isRoom := strings.CutPrefix(r.URL.Path, "/_matrix/client/v3/rooms/")
		if !isRoom {
			if status := int(b.whoami.Load()); status != 0 && r.URL.Path == "/_matrix/client/v3/account/whoami" {
				if r.URL.Query().Get("user_id") != string(ghostID) {
					t.Errorf("asked about %q, want the sender", r.URL.Query().Get("user_id"))
				}
				w.WriteHeader(status)
				fmt.Fprint(w, `{"errcode":"M_FORBIDDEN","error":"Application service cannot masquerade as this user"}`)
				return
			}
			fmt.Fprint(w, "{}")
			return
		}
		parts := strings.Split(rest, "/")
		room, action := id.RoomID(parts[0]), parts[1]

		if status := int(b.status.Load()); room == refusalRoom && status != 0 {
			code := "M_BAD_STATE"
			if action == "send" {
				b.attempts.Add(1)
				code = "M_FORBIDDEN"
				if status == http.StatusRequestEntityTooLarge {
					code = "M_TOO_LARGE"
				}
			}
			w.WriteHeader(status)
			json.NewEncoder(w).Encode(map[string]any{"errcode": code, "com.beeper.can_retry": b.canRetry.Load(), "error": "refused " + action})
			return
		}
		if action == "send" {
			var content event.MessageEventContent
			if err := json.NewDecoder(r.Body).Decode(&content); err != nil {
				t.Error(err)
			}
			if content.NewContent != nil {
				content = *content.NewContent
			}
			b.sent <- content.Body
			fmt.Fprintf(w, `{"event_id":"$%s"}`, parts[3])
			return
		}
		json.NewEncoder(w).Encode(map[string]string{"room_id": string(room)})
	}))
	t.Cleanup(srv.Close)
	b.Sidecar = b.Sidecar.WithSessionNamespace("fixture")

	store := sqlstatestore.NewSQLStateStore(db.Database, nil, false)
	must(store.Upgrade(ctx))
	as, err := appservice.CreateFull(appservice.CreateOpts{
		Registration:     &appservice.Registration{AppToken: "fixture", SenderLocalpart: "bot"},
		HomeserverDomain: "example.org", HomeserverURL: srv.URL, StateStore: store,
	})
	must(err)
	as.DefaultHTTPRetries = 0
	must(store.MarkRegistered(ctx, ghostID))
	must(store.MarkRegistered(ctx, "@bot:example.org"))
	must(store.SetMembership(ctx, refusalRoom, ghostID, cached))
	// Use BotIntent to build the ghost's ASIntent without running Connector.Init.
	app := &matrix.Connector{AS: as, Bot: as.Intent(ghostID), StateStore: store, Config: &bridgeconfig.Config{}}
	ghost, err := b.UserLogin.Bridge.GetGhostByID(ctx, "7")
	must(err)
	ghost.Intent = app.BotIntent()
	// mautrix edits a message as whoever sent it.
	root, err := db.Message.GetFirstPartByID(ctx, "42", makeMessageID(7, 11))
	must(err)
	root.SenderMXID = ghostID
	must(db.Message.Update(ctx, root))

	return b
}

func (b *threadBridge) receive(seq uint64, m sidecar.MessageRecord) error {
	return b.handleSequencedSidecarEvent(b.t.Context(), &sidecar.EventEnvelope{
		SessionNamespace: "fixture", Generation: "test", Reliability: sidecar.EventLossless, Sequence: &seq,
		Event: sidecar.ClientEvent{Type: "MessageStored", MessageStored: &sidecar.MessageStoredEvent{Message: m}},
	})
}

func (b *refusalBridge) checkCursor(want uint64) {
	b.t.Helper()
	login, err := b.UserLogin.Bridge.DB.UserLogin.GetByID(b.t.Context(), b.UserLogin.ID)
	mustNoError(b.t)(err)
	if saved := login.Metadata.(*UserLoginMetadata).LastSidecarSequence; saved != want || b.inline.ack.Load() != want || b.lastSidecarSequence != want {
		b.t.Fatalf("cursor %d, saved %d, acknowledged %d, want %d", b.lastSidecarSequence, saved, b.inline.ack.Load(), want)
	}
}

var refusalNotice = "Matrix refused a message or edit in " + refusalRoom.URI().MatrixToURL() + ", so it was skipped. Your other chats still work. Further refusals in that room are only in the bridge log."

func TestBannedGhostDoesNotBlockOtherChats(t *testing.T) {
	b := newRefusalBridge(t, event.MembershipBan)
	must := mustNoError(t)
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true}
	b.inline.dialogs[8], b.dialogs[8] = dialog, dialog
	must(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: b.portalKeyForChat(8), MXID: "!other:example.org", Metadata: &PortalMetadata{}}))

	b.matrix.out.failRoom = managementRoom
	must(b.receive(1, textMessage(7, 12, 2000)))
	b.checkCursor(1)
	b.matrix.out.failRoom = ""
	must(b.receive(2, textMessage(7, 13, 2001)))
	must(b.receive(3, textMessage(7, 14, 2002)))
	must(b.receive(4, textMessage(8, 1, 2003)))
	b.wantNotice(b.matrix.out.take(), managementRoom, refusalNotice)
	b.status.Store(0)
	must(b.receive(5, textMessage(7, 15, 2004)))
	if len(b.sent) != 2 || <-b.sent != "8/1" || <-b.sent != "7/15" {
		t.Fatal("missing message in the other chat or after unban")
	}
	b.checkCursor(5)
}

func TestMatrixRefusal(t *testing.T) {
	original := textMessage(7, 11, 100)
	edit := original
	edit.Content.Text = "edited"
	msg := textMessage(7, 12, 2000)
	// New messages use HandleMatrixSendError, while edits return a subevent error.
	for _, tc := range []struct {
		name     string
		message  sidecar.MessageRecord
		status   int32
		canRetry bool
	}{
		{"message/403", msg, 403, false},
		{"message/413", msg, 413, false},
		{"message/retryable 403", msg, 403, true},
		{"edit/403", edit, 403, false},
		{"edit/retryable 403", edit, 403, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newRefusalBridge(t, event.MembershipJoin)
			b.status.Store(tc.status)
			b.canRetry.Store(tc.canRetry)
			must := mustNoError(t)
			err := b.receive(1, tc.message)
			if n := b.attempts.Load(); n != 1 || (err != nil) != tc.canRetry {
				t.Fatalf("sent %d times, replay=%t, error=%v", n, tc.canRetry, err)
			}
			if !tc.canRetry {
				b.checkCursor(1)
				saved, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", makeMessageID(7, 11))
				must(err)
				if saved == nil || saved.MXID != "$root" || saved.Metadata.(*MessageMetadata).InlineFingerprint != inlineMessageFingerprint(original) {
					t.Fatalf("refusal changed the original: %+v", saved)
				}
				b.wantNotice(b.matrix.out.take(), managementRoom, refusalNotice)
				return
			}
			if len(b.matrix.out.take()) != 0 {
				t.Fatal("temporary failure announced")
			}
			b.checkCursor(0)
			b.status.Store(0)
			must(b.receive(1, tc.message))
			b.checkCursor(1)
			if len(b.sent) != 1 || <-b.sent != tc.message.Content.Text {
				t.Fatalf("replay did not deliver %q", tc.message.Content.Text)
			}
		})
	}
}

func TestIgnoredWithoutRefusal(t *testing.T) {
	b := newRefusalBridge(t, event.MembershipJoin)
	must := mustNoError(t)
	msg := textMessage(7, 11, 100)
	msg.SenderID, msg.Content.Text = 8, "edited"
	must(b.receive(1, msg))
	b.checkCursor(1)
	if b.attempts.Load() != 0 || len(b.matrix.out.take()) != 0 {
		t.Fatal("wrong-sender edit caused a send or refusal notice")
	}

	// The parent room disappears after routing but before delivery.
	reply := b.reply(1, 2000)
	place, err := b.placeChat(t.Context(), reply.ChatID)
	must(err)
	if !place.threaded() {
		t.Fatal("reply did not resolve to the parent thread")
	}
	must(b.room.RemoveMXID(t.Context()))
	result, _ := b.deliverInlineMessage(t.Context(), place, b.remoteMessageEvent(reply))
	if result.Error == nil || !strings.Contains(result.Error.Error(), "no durable Matrix mapping") || len(b.matrix.out.take()) != 0 {
		t.Fatalf("missing parent room should require replay without a refusal notice: %+v", result)
	}
}

// A ban is about one room. A registration that doesn't cover Inline's people is
// about all of them, and gets the same error code.
func TestRefusalInEveryRoomWaits(t *testing.T) {
	original := textMessage(7, 11, 100)
	edit := original
	edit.Content.Text = "edited"
	for name, message := range map[string]sidecar.MessageRecord{"message": textMessage(7, 12, 2000), "edit": edit} {
		t.Run(name, func(t *testing.T) {
			b := newRefusalBridge(t, event.MembershipJoin)
			b.whoami.Store(http.StatusForbidden)
			if err := b.receive(1, message); err == nil {
				t.Fatal("message was given up on")
			}
			if sent := b.matrix.out.take(); len(sent) != 0 {
				t.Fatalf("unexpected notice: %+v", sent)
			}
			b.whoami.Store(0)
			b.status.Store(0)
			mustNoError(t)(b.receive(1, message))
			if len(b.sent) != 1 || <-b.sent != message.Content.Text {
				t.Fatal("message is missing after the registration was corrected")
			}
			b.checkCursor(1)
		})
	}
}
