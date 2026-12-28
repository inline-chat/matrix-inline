package connector

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestWorkspaceFetchCannotReapplyAnOlderMembershipAfterRevocation(t *testing.T) {
	oldStarted, releaseOld, removalFetched := make(chan struct{}), make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/state/account/refresh":
			close(oldStarted)
			select {
			case <-releaseOld:
			case <-r.Context().Done():
				return
			}
			writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{
				Spaces: []sidecar.SpaceRecord{{SpaceID: 3, Name: "Work"}}, SpaceMemberships: []sidecar.SpaceMemberRecord{{SpaceID: 3, UserID: 1}}, SpacesComplete: true,
			})
		case "/rpc/state/account":
			close(removalFetched)
			writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{RemovedSpaceIDs: []int64{3}, SpacesComplete: true})
		default:
			t.Errorf("unexpected source request: %s", r.URL.Path)
			http.Error(w, "unexpected request", 500)
		}
	}))
	defer server.Close()
	client := &InlineClient{AccountID: "1", UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "1", Metadata: &UserLoginMetadata{}}}, Sidecar: sidecar.NewClient(server.URL)}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	results := make(chan error, 2)
	go func() { results <- client.refreshWorkspaceNavigation(ctx) }()
	select {
	case <-oldStarted:
	case <-ctx.Done():
		close(releaseOld)
		t.Fatal("old snapshot fetch did not start")
	}
	go func() { results <- client.reconcileAccountDeletes(ctx) }()
	overlapped := false
	select {
	case <-removalFetched:
		overlapped = true
	case <-time.After(100 * time.Millisecond):
	}
	close(releaseOld)
	for range 2 {
		select {
		case err := <-results:
			if err != nil {
				t.Fatal(err)
			}
		case <-ctx.Done():
			t.Fatal("account reconciliation did not finish")
		}
	}
	if overlapped {
		t.Fatal("a second account snapshot was fetched before the first was reconciled")
	}
	if saved := client.workspaceNavigationSnapshot()["3"]; saved == nil || saved.Active {
		t.Fatalf("revoked workspace reactivated by older response: %+v", saved)
	}
}

func TestMatrixMutationsRejectTargetsFromAnotherChatOrLogin(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "foreign target reached source", 500)
	}))
	defer server.Close()
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "42"}}, Sidecar: sidecar.NewClient(server.URL)}
	portal := testPortal("7")
	portal.Receiver = "42"
	for _, target := range []*database.Message{
		{ID: "8/11", Room: portal.PortalKey},
		{ID: "7/11", Room: networkid.PortalKey{ID: "7", Receiver: "43"}},
		{ID: "7/0", Room: portal.PortalKey},
	} {
		if err := client.HandleMatrixMessageRemove(t.Context(), &bridgev2.MatrixMessageRemove{MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Portal: portal}, TargetMessage: target}); err == nil {
			t.Fatal("foreign redaction target accepted")
		}
		if _, err := client.HandleMatrixReaction(t.Context(), &bridgev2.MatrixReaction{MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{Portal: portal, Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Key: "👍"}}}, TargetMessage: target}); err == nil {
			t.Fatal("foreign reaction target accepted")
		}
		if err := client.HandleMatrixReactionRemove(t.Context(), &bridgev2.MatrixReactionRemove{MatrixEventBase: bridgev2.MatrixEventBase[*event.RedactionEventContent]{Portal: portal}, TargetReaction: &database.Reaction{Room: target.Room, MessageID: target.ID, Emoji: "👍"}}); err == nil {
			t.Fatal("foreign reaction removal target accepted")
		}
		if err := client.HandleMatrixReadReceipt(t.Context(), &bridgev2.MatrixReadReceipt{Portal: portal, ExactMessage: target}); err == nil {
			t.Fatal("foreign receipt target accepted")
		}
	}
	if calls.Load() != 0 {
		t.Fatalf("foreign target made %d source mutations", calls.Load())
	}
}

func TestMatrixReceiptRequiresExplicitMappedTarget(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/read" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"chunk":[
				{"event_id":"$read","type":"m.room.message","content":{"msgtype":"m.text","body":"x"}},
				{"event_id":"$notice","type":"m.room.message","sender":"@bridge:example.org","content":{"msgtype":"m.notice","body":"Pinned in Inline."}}
			]}`)
			return
		}
		calls.Add(1)
		var request sidecar.ReadRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if r.URL.Path != "/rpc/read" || request.ChatID != 7 || request.MaxMessageID == nil || *request.MaxMessageID != 11 {
			t.Errorf("receipt did not preserve exact target: %s %+v", r.URL.Path, request)
		}
		writeConnectorSidecarResult(t, w, "empty", struct{}{})
	}))
	defer server.Close()
	db := testBridgeDatabase(t)
	bridge, _ := identityTestBridge(t, db)
	matrixClient, err := mautrix.NewClient(server.URL, "@bridge:example.org", "test-token")
	if err != nil {
		t.Fatal(err)
	}
	bridge.Bot = &fakeAppserviceIntent{MatrixAPI: bridge.Bot, api: &appservice.IntentAPI{Client: matrixClient}}
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "42"}, Bridge: bridge}, Sidecar: sidecar.NewClient(server.URL), history: map[int64]int64{7: 10}, historyLoaded: map[int64]struct{}{7: {}}}
	portal := testPortal("7")
	portal.Receiver = "42"
	portal.MXID = "!room:example.org"
	target := &database.Message{ID: "7/11", Room: portal.PortalKey, MXID: "$read", SenderID: "1", Timestamp: time.Now()}
	if err := db.Portal.Insert(t.Context(), portal.Portal); err != nil {
		t.Fatal(err)
	}
	if err := db.Ghost.Insert(t.Context(), &database.Ghost{ID: "1"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Message.Insert(t.Context(), target); err != nil {
		t.Fatal(err)
	}
	if err := client.HandleMatrixReadReceipt(t.Context(), &bridgev2.MatrixReadReceipt{Portal: portal}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 0 {
		t.Fatal("unknown receipt read all source messages")
	}
	if err := client.HandleMatrixReadReceipt(t.Context(), &bridgev2.MatrixReadReceipt{Portal: portal, EventID: "$read", ExactMessage: target}); err == nil {
		t.Fatal("live receipt advanced past incomplete source history")
	}
	if calls.Load() != 0 {
		t.Fatal("uncovered source history was marked read")
	}
	client.history[7] = 11
	if err := client.HandleMatrixReadReceipt(t.Context(), &bridgev2.MatrixReadReceipt{Portal: portal, EventID: "$read", ExactMessage: target}); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected one exact receipt, got %d", calls.Load())
	}
}

func TestSourceReadReceiptRequiresTimelineOrderAsWellAsHistoryCoverage(t *testing.T) {
	key := networkid.PortalKey{ID: "7", Receiver: "42"}
	lookup := func(_ context.Context, eventID id.EventID) (*database.Message, error) {
		var messageID int64
		switch eventID {
		case "$99":
			messageID = 99
		case "$100":
			messageID = 100
		case "$101":
			messageID = 101
		default:
			return nil, nil
		}
		return &database.Message{ID: makeMessageID(7, messageID), Room: key, MXID: eventID}, nil
	}
	for _, test := range []struct {
		name string
		ids  []id.EventID
		safe bool
	}{
		{"contiguous", []id.EventID{"$99", "$100", "$101"}, true},
		{"older source delivered after live target", []id.EventID{"$100", "$99"}, false},
		{"unknown timeline event", []id.EventID{"$99", "$100", "$unknown"}, false},
		{"target absent", []id.EventID{"$99", "$101"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var timeline []*event.Event
			for _, eventID := range test.ids {
				timeline = append(timeline, &event.Event{ID: eventID, Type: event.EventMessage})
			}
			_, safe, err := verifiedSourceReadReceipt(t.Context(), timeline, readScope{key: key, chatID: 7}, "$100", 100, lookup)
			if err != nil || safe != test.safe {
				t.Fatalf("receipt proof = %v, %v; want %v", safe, err, test.safe)
			}
		})
	}
}

func TestReadTraversalOnlyTreatsVerifiedPlaintextEditsAsTransparent(t *testing.T) {
	key := networkid.PortalKey{ID: "7", Receiver: "42"}
	lookup := func(_ context.Context, eventID id.EventID) (*database.Message, error) {
		if eventID == "$original" {
			return &database.Message{ID: "7/1", Room: key, MXID: eventID, SenderMXID: "@alice:example.org"}, nil
		}
		if eventID == "$next" {
			return &database.Message{ID: "7/2", Room: key, MXID: eventID, SenderMXID: "@bob:example.org"}, nil
		}
		return nil, nil
	}
	original := &event.Event{ID: "$original", Type: event.EventMessage, Sender: "@alice:example.org"}
	next := &event.Event{ID: "$next", Type: event.EventMessage, Sender: "@bob:example.org"}
	for _, test := range []struct {
		name   string
		edit   *event.Event
		first  bool
		prefix id.EventID
		safe   bool
	}{
		{"verified raw edit", &event.Event{ID: "$edit", Type: event.EventMessage, Sender: original.Sender, Content: event.Content{VeryRaw: json.RawMessage(`{"msgtype":"m.text","body":"* changed","m.new_content":{"msgtype":"m.text","body":"changed"},"m.relates_to":{"rel_type":"m.replace","event_id":"$original"}}`)}}, false, "$next", true},
		{"sender spoof", &event.Event{ID: "$edit", Type: event.EventMessage, Sender: "@mallory:example.org", Content: event.Content{Parsed: &event.MessageEventContent{NewContent: &event.MessageEventContent{Body: "changed"}, RelatesTo: &event.RelatesTo{Type: event.RelReplace, EventID: "$original"}}}}, false, "$original", false},
		{"missing original", &event.Event{ID: "$edit", Type: event.EventMessage, Sender: original.Sender, Content: event.Content{Parsed: &event.MessageEventContent{NewContent: &event.MessageEventContent{Body: "changed"}, RelatesTo: &event.RelatesTo{Type: event.RelReplace, EventID: "$original"}}}}, true, "", false},
		{"encrypted relation", &event.Event{ID: "$edit", Type: event.EventEncrypted, Sender: original.Sender}, false, "$original", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			timeline := []*event.Event{original, test.edit, next}
			if test.first {
				timeline = []*event.Event{test.edit, original, next}
			}
			prefix, err := verifiedReadPrefix(t.Context(), timeline, readScope{key: key, chatID: 7}, 2, lookup)
			if err != nil || prefix != test.prefix {
				t.Fatalf("read prefix = %s, %v; want %s", prefix, err, test.prefix)
			}
			_, safe, err := verifiedSourceReadReceipt(t.Context(), timeline, readScope{key: key, chatID: 7}, "$next", 2, lookup)
			if err != nil || safe != test.safe {
				t.Fatalf("source receipt = %v, %v; want %v", safe, err, test.safe)
			}
			if test.safe {
				prefix, err := verifiedReadPrefix(t.Context(), timeline, readScope{key: key, chatID: 7}, 1, lookup)
				if err != nil || prefix != "$original" {
					t.Fatalf("edit became a receipt target: %s %v", prefix, err)
				}
				foreign := key
				foreign.Receiver = "43"
				if safe, err := verifiedTimelineEdit(t.Context(), test.edit, foreign, map[id.EventID]id.UserID{"$original": original.Sender}, lookup); err != nil || safe {
					t.Fatalf("edit accepted another login's original mapping: %v %v", safe, err)
				}
			}
		})
	}
}

func TestPendingWorkspaceLinkRetryRechecksPrivateChatAccess(t *testing.T) {
	b := newThreadBridge(t)
	b.seedWorkspace(WorkspaceRoomLink{}, false)
	var logs bytes.Buffer
	b.UserLogin.Bridge.Log = zerolog.New(&logs)
	b.inline.refuseParticipants = 7
	dialog := sidecar.DialogRecord{Kind: "chat", ChatID: 7, StructureKnown: true, SpaceID: int64Ptr(3)}
	b.rememberDialog(dialog)
	mustNoError(t)(b.syncDialogWorkspaceLink(t.Context(), b.room, dialog))
	if !bytes.Contains(logs.Bytes(), []byte(`"chat_id":"7"`)) || !bytes.Contains(logs.Bytes(), []byte("no access")) {
		t.Errorf("missing access warning: %s", logs.String())
	}
	if link := b.workspaceNavigationSnapshot()["3"].Links["7"]; link.RoomID != b.room.MXID || link.Attached {
		t.Errorf("expected pending add after failed access check, got %+v", link)
	}
	b.retryWorkspaceLinks(t.Context())
	if len(b.matrix.out.state.states) != 0 || b.workspaceNavigationSnapshot()["3"].Links["7"].Attached {
		t.Fatal("retry advertised a private chat after source access failed")
	}
	b.inline.refuseParticipants = 0
	b.retryWorkspaceLinks(t.Context())
	if len(b.matrix.out.state.states) != 1 || !b.workspaceNavigationSnapshot()["3"].Links["7"].Attached {
		t.Fatal("verified pending navigation failed to recover")
	}
}

func TestChatDeleteSpaceRefusalDoesNotBlockLiveReaction(t *testing.T) {
	b := newThreadBridge(t)
	b.stored(textMessage(7, 11, 2000))
	b.matrix.out.take()
	b.storeNamespace, b.sidecarEventGeneration = "fixture", "test"
	var ack atomic.Uint64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/events/ack" {
			b.inline.ServeHTTP(w, r)
			return
		}
		acknowledgeTestEvent(t, w, r, &ack)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL).WithSessionNamespace("fixture")
	mustNoError(t)(b.saveWorkspaceNavigation(t.Context(), map[string]*WorkspaceNavigation{
		"3": {SpaceID: 3, Active: true, RoomID: "!space:example.org", Links: map[string]WorkspaceRoomLink{
			"8": {RoomID: "!deleted:example.org", Attached: true},
		}},
	}))
	b.matrix.out.state.failure = errors.New("Matrix refused Space change")
	for i, evt := range []sidecar.ClientEvent{
		{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 8}},
		{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 7, MessageID: 11, UserID: 7, Reaction: "👍"}},
	} {
		seq := uint64(i + 1)
		err := b.handleSequencedSidecarEvent(t.Context(), &sidecar.EventEnvelope{
			SessionNamespace: "fixture", Generation: "test", Reliability: sidecar.EventLossless, Sequence: &seq, Event: evt,
		})
		if err != nil {
			t.Fatalf("%s blocked live events at ack %d: %v", evt.Type, ack.Load(), err)
		}
	}
	sent := b.matrix.out.take()
	if ack.Load() != 2 || len(sent) != 1 || sent[0].kind != event.EventReaction || sent[0].room != b.room.MXID {
		t.Fatalf("ack %d, Matrix events %+v", ack.Load(), sent)
	}
}

func TestDeletedChatNavigationCleanupRetriesAndPreservesOtherRooms(t *testing.T) {
	db := testBridgeDatabase(t)
	bridge, api := identityTestBridge(t, db)
	login := &database.UserLogin{ID: "1", UserMXID: "@owner:example.org", Metadata: &UserLoginMetadata{WorkspaceNavigation: map[string]*WorkspaceNavigation{"3": {SpaceID: 3, Active: true, RoomID: "!space:example.org", Links: map[string]WorkspaceRoomLink{"7": {RoomID: "!deleted:example.org", Attached: true}, "8": {RoomID: "!retained:example.org", Attached: true}}}}}}
	if err := db.User.Insert(t.Context(), &database.User{MXID: login.UserMXID}); err != nil {
		t.Fatal(err)
	}
	if err := db.UserLogin.Insert(t.Context(), login); err != nil {
		t.Fatal(err)
	}
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: login, Bridge: bridge}}
	var logs bytes.Buffer
	bridge.Log = zerolog.New(&logs)
	api.failure = errors.New("Matrix unavailable")
	_, err := db.Exec(t.Context(), "CREATE TRIGGER fail_save BEFORE UPDATE ON user_login BEGIN SELECT RAISE(FAIL, 'save failed'); END")
	mustNoError(t)(err)
	if err := client.removeChatWorkspaceLinks(t.Context(), 7); err == nil {
		t.Fatal("accepted deletion without saving the pending removal")
	}
	_, err = db.Exec(t.Context(), "DROP TRIGGER fail_save")
	mustNoError(t)(err)
	logs.Reset()
	mustNoError(t)(client.removeChatWorkspaceLinks(t.Context(), 7))
	if !bytes.Contains(logs.Bytes(), []byte(`"chat_id":"7"`)) || !bytes.Contains(logs.Bytes(), []byte("Matrix unavailable")) {
		t.Fatalf("missing chat ID or refusal in log: %s", logs.String())
	}
	restored, err := db.UserLogin.GetByID(t.Context(), "1")
	mustNoError(t)(err)
	client = &InlineClient{AccountID: "1", UserLogin: &bridgev2.UserLogin{UserLogin: restored, Bridge: bridge}}
	if !client.workspaceNavigationSnapshot()["3"].Links["7"].PendingRemoval {
		t.Fatal("failed cleanup lost its retry state on reload")
	}
	// Keep the existing Space without creating or updating its portal.
	client.dmOnly = true
	mustNoError(t)(client.reconcileWorkspaceNavigation(t.Context(), &sidecar.AccountStateSnapshot{}))
	api.failure = nil
	client.retryWorkspaceLinks(t.Context())
	stored, err := db.UserLogin.GetByID(t.Context(), "1")
	if err != nil {
		t.Fatal(err)
	}
	links := stored.Metadata.(*UserLoginMetadata).WorkspaceNavigation["3"].Links
	if len(links) != 1 || links["8"].RoomID != "!retained:example.org" || len(api.states) != 1 || api.states[0].key != "!deleted:example.org" || len(api.states[0].content.Parsed.(*event.SpaceChildEventContent).Via) != 0 {
		t.Fatalf("deleted-chat cleanup changed unrelated navigation: %+v %+v", links, api.states)
	}
}

func TestMatrixCaptionCanBeClearedWithoutReplacingAttachment(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var request sidecar.EditMessageRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Error(err)
		}
		if r.URL.Path != "/rpc/edit" || request.ChatID != 7 || request.MessageID != 11 || request.Text != "" || len(request.Entities) != 0 {
			t.Errorf("caption clear payload = %s %+v", r.URL.Path, request)
		}
		writeConnectorSidecarResult(t, w, "empty", struct{}{})
	}))
	defer server.Close()
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "42"}}, Sidecar: sidecar.NewClient(server.URL)}
	portal := testPortal("7")
	portal.Receiver = "42"
	original := &event.MessageEventContent{MsgType: event.MsgImage, Body: "old caption", FileName: "picture.jpg", URL: "mxc://example.org/stable"}
	for _, body := range []string{"", "picture.jpg"} {
		cleared := cloneMatrixContent(original)
		cleared.Body = body
		target := &database.Message{ID: "7/11", Room: portal.PortalKey, Metadata: &MessageMetadata{MatrixContent: original}}
		if err := client.HandleMatrixEdit(t.Context(), &bridgev2.MatrixEdit{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{Portal: portal, Content: cleared}, EditTarget: target}); err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected two caption-only mutations, got %d", calls.Load())
	}
}

func TestBackfillRejectsIncompleteOrDuplicatePages(t *testing.T) {
	message := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 1, Content: sidecar.MessageContent{Type: "text", Text: "message"}}
	if _, _, err := (&InlineClient{}).backfillMessagesFromHistory(t.Context(), testPortal("7"), []sidecar.MessageRecord{message, message}); err == nil {
		t.Fatal("duplicate backfill identities accepted")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{HasMore: true})
	}))
	defer server.Close()
	client := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	if _, err := client.FetchMessages(t.Context(), bridgev2.FetchMessagesParams{Portal: testPortal("7")}); err == nil {
		t.Fatal("empty nonterminal backfill silently finished")
	}
}

func TestCachedHistoryRejectsForeignChatBeforeQueueing(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{{ChatID: 8, MessageID: 11}}})
	}))
	defer server.Close()
	client := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	if err := client.reconcileCachedHistory(t.Context(), 7); err == nil {
		t.Fatal("foreign cached row accepted")
	}
	if err := client.syncMessageUpsert(t.Context(), 7, 11); err == nil {
		t.Fatal("foreign row accepted as requested message")
	}
}

// fakeAppserviceIntent stands in for matrix.ASIntent, whose raw client can't be
// set from outside its package.
type fakeAppserviceIntent struct {
	bridgev2.MatrixAPI
	api *appservice.IntentAPI
}

func (f *fakeAppserviceIntent) Matrix() *appservice.IntentAPI { return f.api }

func TestThreadReceiptRequiresMatchingRootAndCoveredHistory(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	must := mustNoError(t)
	b.rememberDialog(sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11)})
	target := &database.Message{ID: "70/3", Room: b.room.PortalKey, ThreadRoot: "7/11", MXID: "$reply", SenderID: "7", Metadata: &MessageMetadata{}}
	must(b.room.Bridge.DB.Message.Insert(ctx, target))
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/read":
			var req sidecar.ReadRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.ChatID != 70 || req.MaxMessageID == nil || *req.MaxMessageID != 3 {
				t.Errorf("wrong read %+v, %v", req, err)
			}
			reads.Add(1)
			writeConnectorSidecarResult(t, w, "empty", struct{}{})
		case "/rpc/history":
			writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{textMessage(70, 2, 1000), textMessage(70, 3, 2000)}})
		default:
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"chunk":[{"event_id":"$reply","type":"m.room.message","content":{"msgtype":"m.text","body":"reply"}},{"event_id":"$root","type":"m.room.message","content":{"msgtype":"m.text","body":"main"}}]}`)
		}
	}))
	t.Cleanup(server.Close)
	mx, err := mautrix.NewClient(server.URL, "@bridge:example.org", "test-token")
	must(err)
	b.room.Bridge.Bot = &fakeAppserviceIntent{MatrixAPI: b.room.Bridge.Bot, api: &appservice.IntentAPI{Client: mx}}
	b.Sidecar = sidecar.NewClient(server.URL)
	receipt := func(root event.ThreadID) error {
		return b.HandleMatrixReadReceipt(ctx, &bridgev2.MatrixReadReceipt{Portal: b.room, EventID: target.MXID, ExactMessage: target, Receipt: event.ReadReceipt{ThreadID: root}})
	}
	_ = receipt("$root")
	if reads.Load() != 0 {
		t.Error("a read crossed the missing reply")
	}
	b.rememberHistoryDelivered(70, 3)
	for _, root := range []event.ThreadID{"main", "$other-root"} {
		must(receipt(root))
	}
	if reads.Load() != 0 {
		t.Error("an unrelated receipt marked a thread read")
	}
	must(receipt("$root"))
	if reads.Load() != 1 {
		t.Fatalf("got %d writes, want the exact child only", reads.Load())
	}
}

func TestHistoryClearRechecksRoomAccessAtConfirmation(t *testing.T) {
	for _, change := range []string{"private", "invite", "join", "malformed", "unavailable", "public", "restricted", "world_readable"} {
		t.Run(change, func(t *testing.T) {
			b := newThreadBridge(t)
			ce := b.clearCommand()
			var confirming atomic.Bool
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				var join, history, guest = "invite", "shared", ""
				if confirming.Load() {
					switch change {
					case "invite", "join":
						guest = change
					case "malformed":
						guest = "invalid"
					case "unavailable":
						w.WriteHeader(http.StatusForbidden)
						fmt.Fprint(w, `{"errcode":"M_FORBIDDEN","error":"unavailable"}`)
						return
					case "world_readable":
						history = change
					case "public", "restricted":
						join = change
					}
				}
				members := `{"type":"m.room.member","state_key":"@test:example.org","content":{"membership":"join"}},
                    {"type":"m.room.member","state_key":"@inlinebot:example.org","content":{"membership":"join"}}`
				if guest != "" {
					members += fmt.Sprintf(`,{"type":"m.room.member","state_key":"@guest:example.org","content":{"membership":%q}}`, guest)
				}
				switch r.Method + " " + r.URL.Path {
				case "GET /_matrix/client/v3/rooms/!room:example.org/state":
					fmt.Fprintf(w, `[%s,
                      {"type":"m.room.join_rules","state_key":"","content":{"join_rule":%q}},
                      {"type":"m.room.history_visibility","state_key":"","content":{"history_visibility":%q}}]`, members, join, history)
				default:
					t.Errorf("wrong room state request %s", r.URL.Path)
					w.WriteHeader(404)
				}
			}))
			defer server.Close()
			client, err := mautrix.NewClient(server.URL, ce.Bot.GetMXID(), "fixture")
			mustNoError(t)(err)
			ce.Bridge.Bot = &fakeAppserviceIntent{MatrixAPI: ce.Bot, api: &appservice.IntentAPI{Client: client}}
			b.tryClear(ce, "all")
			if b.pendingClear == nil {
				t.Fatal("missing confirmation")
			}
			confirming.Store(true)
			b.tryClear(ce, "all --confirm "+b.pendingClear.code)
			want := 0
			if change == "private" {
				want = 1
			}
			if len(b.inline.clears) != want {
				t.Fatalf("sent %d clear requests after room state changed to %s", len(b.inline.clears), change)
			}
		})
	}
}

func TestRestartLoadsThreadReadScopeFromSavedParent(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	restarted := openThreadBridge(t, b.UserLogin.Bridge.DB, false)
	scope, room, err := restarted.readScopeForChat(t.Context(), 70)
	if err != nil || scope.chatID != 70 || scope.key != b.room.PortalKey || scope.threadRoot != "$root" || room != b.room.MXID {
		t.Fatalf("unresolved saved thread %+v room=%s err=%v", scope, room, err)
	}
	if calls := restarted.inline.takeCalls(); len(calls) != 0 {
		t.Errorf("fetched from Inline, %v", calls)
	}
	restarted.rememberDialog(sidecar.DialogRecord{ChatID: 70, StructureKnown: true})
	if _, _, err := restarted.readScopeForChat(t.Context(), 70); err == nil {
		t.Error("confirmed detach still targeted parent")
	}
}

// A second person is invited after the bridge accepts the command.
type changingCommandRoom struct {
	*threadMatrix
	reads int
}

func (m *changingCommandRoom) State(ctx context.Context, room id.RoomID) (mautrix.RoomStateMap, error) {
	state, err := m.threadMatrix.State(ctx, room)
	m.reads++
	if err == nil && m.reads > 1 {
		state[event.StateMember]["@guest:example.org"] = &event.Event{
			Content: event.Content{Parsed: &event.MemberEventContent{Membership: event.MembershipInvite}},
		}
	}
	return state, err
}

func TestCommandRechecksAudienceBeforeSendingResults(t *testing.T) {
	for _, cmd := range []string{"inline-repair-room 7", "inline-pin", "inline-clear-history all"} {
		t.Run(cmd, func(t *testing.T) {
			b := newThreadBridge(t)
			b.setLoggedIn(true)
			b.UserLogin.Bridge.Matrix = &changingCommandRoom{threadMatrix: b.matrix}
			var target id.EventID
			if cmd == "inline-pin" {
				target = "$root"
			}
			sent := b.runOpenCommand(b.UserLogin.User, b.room.MXID, cmd, target)
			if len(sent) != 2 || sent[0].redacts != "$cmd" {
				t.Fatalf("expected command redaction then a notice, got %+v", sent)
			}
			b.wantNotice(sent[1:], b.room.MXID, "I couldn't verify that this room is still private, so I withheld the result.")
			if b.pendingClear != nil || len(b.inline.clears) != 0 || (cmd == "inline-pin" && len(b.inline.pinRequests) != 1) {
				t.Fatal("the room change repeated or lost a write")
			}
		})
	}
}

func TestWithholdingClearResultDoesNotAllowReplay(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.clearCommand()
	b.tryClear(ce, "7")
	if b.pendingClear == nil {
		t.Fatal("expected a confirmation")
	}
	confirm := "7 --confirm " + b.pendingClear.code
	ce.Bridge.Matrix = &changingCommandRoom{threadMatrix: b.matrix}
	if answer := b.tryClear(ce, confirm); answer != "I couldn't verify that this room is still private, so I withheld the result." {
		t.Fatalf("shared a result with an invitee: %q", answer)
	}
	ce.Bridge.Matrix = b.matrix
	b.tryClear(ce, confirm)
	if b.pendingClear != nil || len(b.inline.clears) != 1 {
		t.Fatal("withheld result did not consume the confirmation exactly once")
	}
}

func (b *threadBridge) seedWorkspace(link WorkspaceRoomLink, refresh bool) {
	b.t.Helper()
	space := &WorkspaceNavigation{SpaceID: 3, Active: true, RoomID: "!space:example.org"}
	if link.RoomID != "" {
		space.Links = map[string]WorkspaceRoomLink{"7": link}
	}
	mustNoError(b.t)(b.saveWorkspaceNavigation(b.t.Context(), map[string]*WorkspaceNavigation{"3": space}))
	if !refresh {
		return
	}
	key := networkid.PortalKey{ID: b.workspacePortalID(space.SpaceID), Receiver: b.UserLogin.ID}
	mustNoError(b.t)(b.UserLogin.Bridge.DB.Portal.Insert(b.t.Context(), &database.Portal{PortalKey: key, MXID: space.RoomID, RoomType: database.RoomTypeSpace, Metadata: &PortalMetadata{}}))
}

func TestMovedChatWithRefusedRemoval(t *testing.T) {
	for _, pending := range []bool{false, true} {
		t.Run(fmt.Sprintf("pending=%t", pending), func(t *testing.T) {
			b := newThreadBridge(t)
			ctx, must := t.Context(), mustNoError(t)
			must(b.saveWorkspaceNavigation(ctx, map[string]*WorkspaceNavigation{
				"3": {SpaceID: 3, Active: true, RoomID: "!old:example.org"},
				"4": {SpaceID: 4, Active: true, RoomID: "!new:example.org"},
			}))
			dialog := sidecar.DialogRecord{Kind: "chat", ChatID: 7, StructureKnown: true, SpaceID: int64Ptr(3)}
			b.rememberDialog(dialog)
			must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			api := &b.matrix.out.state
			api.failureRoom, api.failure = "!old:example.org", errors.New("Matrix refused removal")
			if pending {
				dialog.SpaceID = nil
				b.rememberDialog(dialog)
				must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			}
			dialog.SpaceID = int64Ptr(4)
			b.rememberDialog(dialog)
			must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			spaces := b.workspaceNavigationSnapshot()
			if !spaces["3"].Links["7"].PendingRemoval || !spaces["4"].Links["7"].Attached {
				t.Fatalf("after move: old=%+v new=%+v", spaces["3"].Links, spaces["4"].Links)
			}
			dialog.SpaceID = int64Ptr(3)
			b.rememberDialog(dialog)
			must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			api.failure = nil
			b.retryWorkspaceLinks(ctx)
			if link := b.workspaceNavigationSnapshot()["3"].Links["7"]; link.RoomID != b.room.MXID || !link.Attached {
				t.Fatalf("retry lost returning chat: %+v", link)
			}
		})
	}
}

func TestReplayGapAfterRefusedWorkspaceAdd(t *testing.T) {
	for _, cached := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", cached), func(t *testing.T) {
			b := newThreadBridge(t)
			ctx, must := t.Context(), mustNoError(t)
			b.seedWorkspace(WorkspaceRoomLink{}, true)
			dialog := sidecar.DialogRecord{Kind: "chat", ChatID: 7, StructureKnown: true, SpaceID: int64Ptr(3)}
			b.rememberDialog(dialog)
			b.matrix.out.state.failure = errors.New("Matrix refused add")
			must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			if link := b.workspaceNavigationSnapshot()["3"].Links["7"]; link.RoomID != b.room.MXID || link.Attached {
				t.Fatalf("expected pending add, got %+v", link)
			}
			b.matrix.out.state.failure = nil
			b.inline.deleted[7] = true
			delete(b.inline.dialogs, 7)
			if !cached {
				b.forgetDialog(7)
			}
			var ack atomic.Uint64
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rpc/state/account":
					writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{DeletedChatIDs: []int64{7}})
				case "/rpc/events/ack":
					acknowledgeTestEvent(t, w, r, &ack)
				default:
					b.inline.ServeHTTP(w, r)
				}
			}))
			defer server.Close()
			b.storeNamespace = "fixture"
			b.Sidecar = sidecar.NewClient(server.URL).WithSessionNamespace("fixture")
			latest := uint64(12)
			must(b.recoverSidecarReplayGap(ctx, &sidecar.EventReplayUnavailableError{EventGeneration: "test", LatestSequence: &latest}))
			if _, exists := b.workspaceNavigationSnapshot()["3"].Links["7"]; exists || ack.Load() != latest {
				t.Fatalf("link remains=%t, ack=%d", exists, ack.Load())
			}
		})
	}
}

func TestWorkspaceLinkRefusal(t *testing.T) {
	for _, tc := range []struct {
		name    string
		link    WorkspaceRoomLink
		refresh bool
		remove  bool
		spaceID *int64
	}{
		{"first add", WorkspaceRoomLink{}, false, false, int64Ptr(3)},
		{"refresh add", WorkspaceRoomLink{}, true, false, int64Ptr(3)},
		{"returning chat", WorkspaceRoomLink{RoomID: "!old:example.org", Attached: true, PendingRemoval: true}, true, true, int64Ptr(3)},
		{"replacement", WorkspaceRoomLink{RoomID: "!old:example.org", Attached: true}, false, true, int64Ptr(3)},
		{"left space", WorkspaceRoomLink{RoomID: "!room:example.org", Attached: true}, true, true, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newThreadBridge(t)
			ctx, must := t.Context(), mustNoError(t)
			db := b.UserLogin.Bridge.DB
			b.seedWorkspace(tc.link, tc.refresh)
			dialog := sidecar.DialogRecord{Kind: "chat", ChatID: 7, StructureKnown: true, SpaceID: tc.spaceID}
			b.rememberDialog(dialog)
			b.matrix.out.state.failure = errors.New("Matrix refused Space change")
			if tc.refresh {
				if !tc.remove {
					must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
					b.inline.takeCalls()
				}
				must(b.reconcileWorkspaceNavigation(ctx, &sidecar.AccountStateSnapshot{}))
				if calls := b.inline.takeCalls(); !tc.remove && len(calls) != 0 {
					t.Fatalf("refresh retried pending add: %v", calls)
				}
			} else {
				must(b.syncDialogWorkspaceLink(ctx, b.room, dialog))
			}
			// Restart without the cached dialog that prompted the write.
			login, err := db.UserLogin.GetByID(ctx, b.UserLogin.ID)
			must(err)
			bridge, api := identityTestBridge(t, db)
			client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: login, Bridge: bridge}, Sidecar: b.Sidecar}
			client.retryWorkspaceLinks(ctx)
			want := b.room.MXID
			if tc.remove {
				want = tc.link.RoomID
			}
			if len(api.states) != 1 || api.states[0].key != string(want) || (len(api.states[0].content.Parsed.(*event.SpaceChildEventContent).Via) == 0) != tc.remove {
				t.Fatalf("retry for %s (remove %t) wrote %+v", want, tc.remove, api.states)
			}
			if tc.link.PendingRemoval {
				must(client.syncDialogWorkspaceLink(ctx, b.room, dialog))
				if len(api.states) != 2 || api.states[1].key != string(b.room.MXID) || len(api.states[1].content.Parsed.(*event.SpaceChildEventContent).Via) == 0 {
					t.Fatalf("returning chat was not linked after cleanup: %+v", api.states)
				}
			}
		})
	}
}

func TestWorkspaceRefreshLeavesPendingRemovalsForRetry(t *testing.T) {
	b := newThreadBridge(t)
	b.dmOnly = true
	links := map[string]WorkspaceRoomLink{}
	for i := 1; i <= identityProjectionRetryLimit+1; i++ {
		links[fmt.Sprint(i)] = WorkspaceRoomLink{RoomID: id.RoomID(fmt.Sprintf("!room%d:example.org", i)), PendingRemoval: true}
	}
	mustNoError(t)(b.saveWorkspaceNavigation(t.Context(), map[string]*WorkspaceNavigation{
		"3": {SpaceID: 3, Active: true, RoomID: "!space:example.org", Links: links},
	}))
	mustNoError(t)(b.reconcileWorkspaceNavigation(t.Context(), &sidecar.AccountStateSnapshot{}))
	if n := len(b.matrix.out.state.states); n != 0 {
		t.Fatalf("refresh retried %d pending removals", n)
	}
	b.retryWorkspaceLinks(t.Context())
	if n := len(b.matrix.out.state.states); n != identityProjectionRetryLimit {
		t.Fatalf("retry wrote %d links, want %d", n, identityProjectionRetryLimit)
	}
}
