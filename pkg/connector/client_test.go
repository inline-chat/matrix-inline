package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestMakeMessageIDIsChatScoped(t *testing.T) {
	got := makeMessageID(7, 11)
	want := networkid.MessageID("7/11")
	if got != want {
		t.Fatalf("makeMessageID = %q, want %q", got, want)
	}
}

func TestUpsertExistingInlineMessageSkipsUnchangedReplay(t *testing.T) {
	message := sidecar.MessageRecord{
		ChatID:     7,
		MessageID:  11,
		SenderID:   42,
		IsOutgoing: false,
		Content:    sidecar.MessageContent{Type: "text", Text: "hello"},
	}
	existing := []*database.Message{{
		Metadata: &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(message)},
	}}

	portal := testPortal("7")
	result, err := upsertExistingInlineMessage(t.Context(), portal, nil, existing, message)
	if err != nil {
		t.Fatalf("upsertExistingInlineMessage() error = %v", err)
	}
	if result.ContinueMessageHandling || len(result.SubEvents) != 0 {
		t.Fatalf("unchanged replay result = %#v, want no Matrix edit", result)
	}

	message.Content.Text = "edited"
	result, err = upsertExistingInlineMessage(t.Context(), portal, nil, existing, message)
	if err != nil {
		t.Fatalf("edited upsert error = %v", err)
	}
	if len(result.SubEvents) != 1 {
		t.Fatalf("edited upsert result = %#v, want one Matrix edit", result)
	}
}

func TestUpsertExistingInlineMediaRetriesLegacyUnavailableProjection(t *testing.T) {
	message := sidecar.MessageRecord{
		ChatID:    7,
		MessageID: 11,
		SenderID:  42,
		Content: sidecar.MessageContent{
			Type: "media",
			URL:  "https://cdn.inline.test/file",
		},
	}
	fingerprint := inlineMessageFingerprint(message)
	portal := testPortal("7")

	legacy := []*database.Message{{
		Metadata: &MessageMetadata{InlineFingerprint: fingerprint},
	}}
	result, err := upsertExistingInlineMessage(t.Context(), portal, nil, legacy, message)
	if err != nil {
		t.Fatalf("legacy media upsert error = %v", err)
	}
	if len(result.SubEvents) != 1 {
		t.Fatalf("legacy media result = %#v, want retry edit", result)
	}

	handled := []*database.Message{{
		Metadata: &MessageMetadata{InlineFingerprint: fingerprint, MediaHandled: true},
	}}
	result, err = upsertExistingInlineMessage(t.Context(), portal, nil, handled, message)
	if err != nil {
		t.Fatalf("handled media upsert error = %v", err)
	}
	if len(result.SubEvents) != 0 || result.ContinueMessageHandling {
		t.Fatalf("handled media result = %#v, want no-op", result)
	}
}

func TestMaxInlineMessageIDForChatUsesDurableBridgeRows(t *testing.T) {
	messages := []*database.Message{
		{ID: makeMessageID(7, 11)},
		{ID: makeMessageID(8, 99)},
		{ID: makeMessageID(7, 13)},
		{ID: networkid.MessageID("invalid")},
	}

	if got := maxInlineMessageIDForChat(messages, 7); got != 13 {
		t.Fatalf("maxInlineMessageIDForChat() = %d, want 13", got)
	}
}

func TestHistoryRequestForBackfillUsesCursorForBackwardPagination(t *testing.T) {
	request, err := historyRequestForBackfill(bridgev2.FetchMessagesParams{
		Portal: testPortal("7"),
		Cursor: networkid.PaginationCursor("7/21"),
		Count:  25,
	})
	if err != nil {
		t.Fatalf("historyRequestForBackfill() error = %v", err)
	}
	if request.ChatID != 7 {
		t.Fatalf("ChatID = %d, want 7", request.ChatID)
	}
	if request.Limit == nil || *request.Limit != 25 {
		t.Fatalf("Limit = %#v, want 25", request.Limit)
	}
	if request.BeforeMessageID == nil || *request.BeforeMessageID != 21 {
		t.Fatalf("BeforeMessageID = %#v, want 21", request.BeforeMessageID)
	}
	if request.AfterMessageID != nil {
		t.Fatalf("AfterMessageID = %#v, want nil", request.AfterMessageID)
	}
}

func TestHistoryRequestForBackfillUsesAnchorForForwardPagination(t *testing.T) {
	request, err := historyRequestForBackfill(bridgev2.FetchMessagesParams{
		Portal:        testPortal("7"),
		Forward:       true,
		AnchorMessage: &database.Message{ID: makeMessageID(7, 21)},
		Count:         -1,
	})
	if err != nil {
		t.Fatalf("historyRequestForBackfill() error = %v", err)
	}
	if request.Limit == nil || *request.Limit != 50 {
		t.Fatalf("Limit = %#v, want default 50", request.Limit)
	}
	if request.AfterMessageID == nil || *request.AfterMessageID != 21 {
		t.Fatalf("AfterMessageID = %#v, want 21", request.AfterMessageID)
	}
	if request.BeforeMessageID != nil {
		t.Fatalf("BeforeMessageID = %#v, want nil", request.BeforeMessageID)
	}
}

func TestBackfillMessagesFromHistorySortsAndBuildsCursor(t *testing.T) {
	replyTo := int64(10)
	records := []sidecar.MessageRecord{{
		ChatID:    7,
		MessageID: 12,
		SenderID:  4,
		Timestamp: 300,
		Content: sidecar.MessageContent{
			Type: "text",
			Text: "third",
		},
	}, {
		ChatID:     7,
		MessageID:  11,
		SenderID:   1,
		Timestamp:  200,
		IsOutgoing: true,
		Content: sidecar.MessageContent{
			Type: "text",
			Text: "second",
		},
		ReplyToMessageID: &replyTo,
	}, {
		ChatID:    7,
		MessageID: 10,
		SenderID:  2,
		Timestamp: 100,
		Content: sidecar.MessageContent{
			Type: "text",
			Text: "first",
		},
	}}

	messages, cursor, err := (&InlineClient{}).backfillMessagesFromHistory(context.Background(), testPortal("7"), records)
	if err != nil {
		t.Fatal(err)
	}
	if cursor != networkid.PaginationCursor("7/10") {
		t.Fatalf("cursor = %q, want 7/10", cursor)
	}
	if len(messages) != 3 {
		t.Fatalf("messages = %d, want 3", len(messages))
	}
	if messages[0].ID != networkid.MessageID("7/10") || messages[1].ID != networkid.MessageID("7/11") || messages[2].ID != networkid.MessageID("7/12") {
		t.Fatalf("message order = %q, %q, %q", messages[0].ID, messages[1].ID, messages[2].ID)
	}
	if messages[1].Timestamp.Unix() != 200 {
		t.Fatalf("timestamp = %d, want 200", messages[1].Timestamp.Unix())
	}
	if !messages[1].Sender.IsFromMe || messages[1].Sender.Sender != makeUserID("1") {
		t.Fatalf("sender = %#v, want outgoing user 1", messages[1].Sender)
	}
	if messages[1].ConvertedMessage.ReplyTo == nil || messages[1].ConvertedMessage.ReplyTo.MessageID != networkid.MessageID("7/10") {
		t.Fatalf("reply target = %#v, want 7/10", messages[1].ConvertedMessage.ReplyTo)
	}
}

func TestBackfillCursorUsesMinimumIDNotFirstChronologicalMessage(t *testing.T) {
	records := []sidecar.MessageRecord{
		{ChatID: 7, MessageID: 20, SenderID: 1, Timestamp: 100, Content: sidecar.MessageContent{Type: "text", Text: "earlier timestamp"}},
		{ChatID: 7, MessageID: 10, SenderID: 1, Timestamp: 200, Content: sidecar.MessageContent{Type: "text", Text: "lower id"}},
	}

	messages, cursor, err := (&InlineClient{}).backfillMessagesFromHistory(context.Background(), testPortal("7"), records)
	if err != nil {
		t.Fatal(err)
	}
	if cursor != networkid.PaginationCursor("7/10") {
		t.Fatalf("cursor = %q, want minimum ID 7/10", cursor)
	}
	if len(messages) != 2 || messages[0].ID != networkid.MessageID("7/20") {
		t.Fatalf("presentation order changed: %#v", messages)
	}
}

func TestFetchMessagesUsesSidecarHistory(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/history" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		var request sidecar.HistoryRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode history request: %v", err)
		}
		if request.ChatID != 7 || request.BeforeMessageID == nil || *request.BeforeMessageID != 21 || request.Limit == nil || *request.Limit != 2 {
			t.Fatalf("history request = %#v, want chat 7 before 21 limit 2", request)
		}
		writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{
			Messages: []sidecar.MessageRecord{{
				ChatID:    7,
				MessageID: 20,
				SenderID:  3,
				Timestamp: 200,
				Content: sidecar.MessageContent{
					Type: "text",
					Text: "newer",
				},
			}, {
				ChatID:    7,
				MessageID: 19,
				SenderID:  2,
				Timestamp: 100,
				Content: sidecar.MessageContent{
					Type: "text",
					Text: "older",
				},
			}},
			Users: []sidecar.UserRecord{{
				UserID:      2,
				DisplayName: stringPtr("Ada"),
			}},
			HasMore: true,
		})
	}))
	defer server.Close()

	b := newThreadBridge(t)
	ic := b.InlineClient
	ic.Sidecar = sidecar.NewClient(server.URL)
	resp, err := ic.FetchMessages(context.Background(), bridgev2.FetchMessagesParams{
		Portal: b.room,
		Cursor: networkid.PaginationCursor("7/21"),
		Count:  2,
	})
	if err != nil {
		t.Fatalf("FetchMessages() error = %v", err)
	}
	if !resp.HasMore || resp.MarkRead || resp.Forward {
		t.Fatalf("response flags = has_more:%v mark_read:%v forward:%v", resp.HasMore, resp.MarkRead, resp.Forward)
	}
	if resp.Cursor != networkid.PaginationCursor("7/19") {
		t.Fatalf("cursor = %q, want 7/19", resp.Cursor)
	}
	if len(resp.Messages) != 2 || resp.Messages[0].ID != networkid.MessageID("7/19") || resp.Messages[1].ID != networkid.MessageID("7/20") {
		t.Fatalf("messages = %#v, want 7/19 then 7/20", resp.Messages)
	}
	if _, ok := ic.cachedUser(2); !ok {
		t.Fatal("expected FetchMessages to cache sidecar users")
	}
}

func TestGetChatInfoFetchesFullInlineMembers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rpc/state/chat" {
			writeConnectorSidecarResult(t, w, "chat_state", sidecar.ChatStateSnapshot{ChatID: 7, Dialog: &sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat, StructureKnown: true}})
			return
		}
		if r.URL.Path != "/rpc/chat/participants" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		var request sidecar.ChatParticipantsRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode participants request: %v", err)
		}
		if request.ChatID != 7 {
			t.Fatalf("ChatID = %d, want 7", request.ChatID)
		}
		writeConnectorSidecarResult(t, w, "chat_participants", sidecar.ChatParticipantsPage{
			Participants: []sidecar.ChatParticipantRecord{
				{UserID: 1},
				{UserID: 2},
			},
			Users: []sidecar.UserRecord{{
				UserID:      2,
				DisplayName: stringPtr("Ada Lovelace"),
			}},
		})
	}))
	defer server.Close()

	ic := &InlineClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
		AccountID: "1",
		Sidecar:   sidecar.NewClient(server.URL),
		users:     make(map[int64]sidecar.UserRecord),
	}
	info, err := ic.GetChatInfo(context.Background(), testPortal("7"))
	if err != nil {
		t.Fatalf("GetChatInfo() error = %v", err)
	}
	if info.Members == nil || !info.Members.IsFull {
		t.Fatalf("Members = %#v, want full member list", info.Members)
	}
	if info.Members.TotalMemberCount != 2 || len(info.Members.MemberMap) != 2 {
		t.Fatalf("member count = %d/%d, want 2", info.Members.TotalMemberCount, len(info.Members.MemberMap))
	}
	if info.Type == nil || *info.Type != database.RoomTypeDefault {
		t.Fatalf("Type = %#v, want ordinary room", info.Type)
	}
	if info.Members.OtherUserID != "" {
		t.Fatalf("OtherUserID = %q, want empty for group chat", info.Members.OtherUserID)
	}
	member := info.Members.MemberMap[makeUserID("2")]
	if member.Membership != event.MembershipJoin {
		t.Fatalf("membership = %s, want join", member.Membership)
	}
	if member.UserInfo == nil || member.UserInfo.Name == nil || *member.UserInfo.Name != "Ada Lovelace" {
		t.Fatalf("member user info = %#v, want Ada Lovelace", member.UserInfo)
	}
}

func TestGetChatInfoUsesCachedDMDialogMembers(t *testing.T) {
	calledParticipants := false
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calledParticipants = true
		t.Fatalf("unexpected sidecar call %s", r.URL.Path)
	}))
	defer server.Close()

	peerUserID := int64(2)
	ic := &InlineClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
		AccountID: "1",
		Sidecar:   sidecar.NewClient(server.URL),
		users:     make(map[int64]sidecar.UserRecord),
		dialogs: map[int64]sidecar.DialogRecord{
			7: {
				ChatID:     7,
				PeerUserID: &peerUserID,
				Title:      stringPtr("Ada Lovelace"),
			},
		},
	}
	ic.cacheUsers([]sidecar.UserRecord{{
		UserID:      2,
		DisplayName: stringPtr("Ada Lovelace"),
	}})

	info, err := ic.GetChatInfo(context.Background(), testPortal("7"))
	if err != nil {
		t.Fatalf("GetChatInfo() error = %v", err)
	}
	if calledParticipants {
		t.Fatal("GetChatInfo called participants endpoint for cached DM dialog")
	}
	if info.Type == nil || *info.Type != database.RoomTypeDM {
		t.Fatalf("Type = %#v, want DM", info.Type)
	}
	if info.Name != nil {
		t.Fatalf("Name = %#v, want nil so bridgev2 uses DM ghost metadata", *info.Name)
	}
	if info.Members == nil || info.Members.OtherUserID != makeUserID("2") {
		t.Fatalf("Members = %#v, want DM members with other user 2", info.Members)
	}
	if _, ok := info.Members.MemberMap[makeUserID("1")]; !ok {
		t.Fatalf("member map = %#v, missing self user", info.Members.MemberMap)
	}
	if member, ok := info.Members.MemberMap[makeUserID("2")]; !ok || member.Membership != event.MembershipJoin {
		t.Fatalf("peer member = %#v, want joined user 2", member)
	}
}

func TestChatInfoForDialogIncludesSelfForGroupWithoutParticipantFetch(t *testing.T) {
	title := "Project"
	ic := &InlineClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
		AccountID: "1",
	}

	info := ic.chatInfoForDialog(context.Background(), sidecar.DialogRecord{
		ChatID: 7,
		Kind:   sidecar.ConversationChat,
		Title:  &title,
	}, &title)

	if info.Type == nil || *info.Type != database.RoomTypeDefault {
		t.Fatalf("Type = %#v, want ordinary room", info.Type)
	}
	if info.Name == nil || *info.Name != title {
		t.Fatalf("Name = %#v, want %q", info.Name, title)
	}
	if info.Members == nil {
		t.Fatal("Members = nil, want partial self member list")
	}
	if info.Members.IsFull {
		t.Fatal("Members.IsFull = true, want partial group list")
	}
	if info.Members.OtherUserID != "" {
		t.Fatalf("OtherUserID = %q, want empty for group chat", info.Members.OtherUserID)
	}
	self, ok := info.Members.MemberMap[makeUserID("1")]
	if !ok {
		t.Fatalf("MemberMap = %#v, missing self user", info.Members.MemberMap)
	}
	if !self.IsFromMe || self.Membership != event.MembershipJoin {
		t.Fatalf("self member = %#v, want joined self", self)
	}
}

func TestResolveIdentifierCreatesDM(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/chat/create-dm" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		var request sidecar.CreateDMRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode create DM request: %v", err)
		}
		if request.UserID != 42 {
			t.Fatalf("UserID = %d, want 42", request.UserID)
		}
		writeConnectorSidecarResult(t, w, "created_chat", sidecar.CreatedChat{
			ChatID: 99,
			Title:  stringPtr("Ada Lovelace"),
		})
	}))
	defer server.Close()

	ic := &InlineClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
		AccountID: "1",
		Sidecar:   sidecar.NewClient(server.URL),
		users:     make(map[int64]sidecar.UserRecord),
	}
	ic.cacheUsers([]sidecar.UserRecord{{
		UserID:      42,
		DisplayName: stringPtr("Ada Lovelace"),
	}})
	resp, err := ic.ResolveIdentifier(context.Background(), "42", true)
	if err != nil {
		t.Fatalf("ResolveIdentifier() error = %v", err)
	}
	if resp.UserID != makeUserID("42") {
		t.Fatalf("UserID = %q, want 42", resp.UserID)
	}
	if resp.Chat == nil || resp.Chat.PortalKey.ID != makePortalID("99") {
		t.Fatalf("Chat = %#v, want portal 99", resp.Chat)
	}
	if resp.Chat.PortalInfo == nil || resp.Chat.PortalInfo.Members == nil || resp.Chat.PortalInfo.Members.OtherUserID != makeUserID("42") {
		t.Fatalf("PortalInfo = %#v, want DM member info", resp.Chat.PortalInfo)
	}
}

func TestHandleMatrixViewingChatDoesNotMarkUndeliveredSourceHistoryRead(t *testing.T) {
	calls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		http.Error(w, "opening a room must not mutate source reads", http.StatusInternalServerError)
	}))
	defer server.Close()

	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	if err := ic.HandleMatrixViewingChat(context.Background(), &bridgev2.MatrixViewingChat{
		Portal: testPortal("7"),
	}); err != nil {
		t.Fatalf("HandleMatrixViewingChat() error = %v", err)
	}
	if calls != 0 {
		t.Fatalf("opening a room made %d source requests", calls)
	}
}

func TestChatManagementCapabilitiesAreScopedToInlineThreads(t *testing.T) {
	ic := &InlineClient{}
	group := testPortal("7")
	features := ic.GetCapabilities(context.Background(), group)
	if !features.MarkAsUnread || features.DeleteChat || !features.DeleteChatForEveryone {
		t.Fatalf("group capabilities = %#v, want marked unread and delete-for-everyone only", features)
	}
	if name := features.State[event.StateRoomName.Type]; name == nil || name.Level != event.CapLevelFullySupported {
		t.Fatalf("room-name capability = %#v, want fully supported", name)
	}
	for _, action := range []event.MemberAction{
		event.MemberActionInvite,
		event.MemberActionKick,
		event.MemberActionRevokeInvite,
	} {
		if features.MemberActions[action] != event.CapLevelFullySupported {
			t.Fatalf("member action %q = %v, want fully supported", action, features.MemberActions[action])
		}
	}

	dm := testPortal("8")
	dm.OtherUserID = makeUserID("42")
	dmFeatures := ic.GetCapabilities(context.Background(), dm)
	if !dmFeatures.MarkAsUnread {
		t.Fatal("DM marked-unread capability = false, want true")
	}
	if dmFeatures.DeleteChat || len(dmFeatures.State) != 0 || len(dmFeatures.MemberActions) != 0 {
		t.Fatalf("DM chat-management capabilities = %#v, want no thread-only operations", dmFeatures)
	}
}

func TestDialogDisplayNameKeepsEmojiSeparateFromTitle(t *testing.T) {
	title := "General"
	emoji := "✨"
	if got := dialogDisplayName(sidecar.DialogRecord{Title: &title, Emoji: &emoji}); got != "✨ General" {
		t.Fatalf("dialogDisplayName() = %q, want %q", got, "✨ General")
	}
	if got := dialogDisplayName(sidecar.DialogRecord{Title: &title}); got != "General" {
		t.Fatalf("dialogDisplayName() without emoji = %q, want General", got)
	}
}

func TestDialogSyncUsesOneLiveSnapshotThenCachedPages(t *testing.T) {
	liveCalls := 0
	cachedCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/dialogs":
			liveCalls++
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{NextCursor: "page-2"})
		case "/rpc/state/dialogs":
			cachedCalls++
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{})
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	if err := ic.syncDialogs(context.Background(), true); err != nil {
		t.Fatalf("live syncDialogs() error = %v", err)
	}
	if liveCalls != 1 || cachedCalls != 1 {
		t.Fatalf("live/cached calls = %d/%d, want 1/1", liveCalls, cachedCalls)
	}
	if err := ic.syncDialogs(context.Background(), false); err != nil {
		t.Fatalf("cached syncDialogs() error = %v", err)
	}
	if liveCalls != 1 || cachedCalls != 2 {
		t.Fatalf("live/cached calls after poll = %d/%d, want 1/2", liveCalls, cachedCalls)
	}
}

func TestDialogSyncDeliversMissedMessageWith4445Chats(t *testing.T) {
	b := newThreadBridge(t)
	// Keep all 45 thread lookups on the last page so the next scan starts at chat 7.
	dialog := b.inline.dialogs[7]
	dialog.LastMessageID = int64Ptr(12)
	b.inline.messages[7] = []sidecar.MessageRecord{textMessage(7, 12, 200)}
	b.inline.dialogs[7] = dialog
	for chatID := int64(8); chatID <= 4451; chatID++ {
		d := sidecar.DialogRecord{ChatID: chatID}
		if chatID <= 4451-dialogSyncRPCBudget {
			d.StructureKnown = true
			d.PeerUserID = &chatID
		}
		b.rememberDialog(d)
		b.inline.dialogs[chatID] = d
	}

	must := mustNoError(t)
	syncAndCountLookups := func() int {
		must(b.syncDialogs(t.Context(), true))
		lookups := 0
		for _, call := range b.inline.takeCalls() {
			if call == "/rpc/chat/reply-thread-anchor" {
				lookups++
			}
		}
		return lookups
	}
	if got := syncAndCountLookups(); got != dialogSyncRPCBudget-1 {
		t.Errorf("first sync made %d thread lookups, want %d after one live refresh", got, dialogSyncRPCBudget-1)
	}
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Errorf("got %v with no requests left for history", sent)
	}
	if got := syncAndCountLookups(); got != 1 {
		t.Errorf("second sync made %d thread lookups, want 1", got)
	}
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].message == nil || sent[0].message.Body != "7/12" {
		t.Errorf("got %v, want missed message 7/12", sent)
	}
}

func TestReplayReconciliationUsesOneLiveSnapshotThenCachedPages(t *testing.T) {
	liveCalls := 0
	cachedCalls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/dialogs":
			liveCalls++
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{NextCursor: "page-2"})
		case "/rpc/state/dialogs":
			cachedCalls++
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{})
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	dialogs, err := ic.fetchAllDialogsForReconciliation(context.Background(), 0)
	if err != nil {
		t.Fatalf("fetchAllDialogsForReconciliation() error = %v", err)
	}
	if len(dialogs) != 0 {
		t.Fatalf("dialogs = %#v, want empty", dialogs)
	}
	if liveCalls != 1 || cachedCalls != 1 {
		t.Fatalf("live/cached calls = %d/%d, want 1/1", liveCalls, cachedCalls)
	}
}

func TestRateLimitRetryDelayUsesTypedHint(t *testing.T) {
	seconds := uint64(17)
	err := &sidecar.Error{Category: "RateLimited", Message: "slow down", RetryAfterSeconds: &seconds}
	if got := rateLimitRetryDelay(err, dialogRateLimitCooldown); got != 17*time.Second {
		t.Fatalf("rateLimitRetryDelay() = %v, want 17s", got)
	}

	seconds = uint64(dialogRateLimitMaxDelay/time.Second) + 1
	if got := rateLimitRetryDelay(err, dialogRateLimitCooldown); got != dialogRateLimitMaxDelay {
		t.Fatalf("rateLimitRetryDelay() capped = %v, want %v", got, dialogRateLimitMaxDelay)
	}
}

type membershipIntent struct {
	bridgev2.MatrixAPI
	rooms []id.RoomID
	err   error
}

func (i *membershipIntent) EnsureJoined(_ context.Context, room id.RoomID, _ ...bridgev2.EnsureJoinedParams) error {
	i.rooms = append(i.rooms, room)
	return i.err
}

func TestMatrixGroupMemberRemoval(t *testing.T) {
	const stillIn = "Ava is still in this chat because they belong to a group that's in it. Remove them from the group in Inline."
	for _, tc := range []struct {
		name      string
		refusal   string // error category of the removal
		home      bool
		remaining []int64 // people in the chat afterwards
		listFails bool
		joinErr   error
		want      string
		rejoins   int
	}{
		{name: "own access", remaining: []int64{1}},
		{name: "own access and a group", remaining: []int64{1, 42}, want: stillIn, rejoins: 1},
		{name: "group only", refusal: "NotFound", remaining: []int64{1, 42}, want: stillIn, rejoins: 1},
		{name: "rejoin fails", refusal: "NotFound", remaining: []int64{1, 42}, joinErr: errors.New("join refused"), want: stillIn, rejoins: 1},
		{name: "home chat of someone else", refusal: "NotFound", home: true, remaining: []int64{1, 42}, want: "Inline couldn't make this change. The chat or person may be unavailable, or you may not have permission.", rejoins: 1},
		{name: "not allowed", refusal: "PermissionDenied", remaining: []int64{1, 42}, want: "You don't have permission to do that in this Inline chat.", rejoins: 1},
		{name: "check fails", listFails: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var removals int
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rpc/chat/participants/remove":
					var request sidecar.RemoveChatParticipantRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil || request.ChatID != 7 || request.UserID != 42 {
						t.Errorf("remove request = %+v, %v, want chat 7 user 42", request, err)
					}
					removals++
					if tc.refusal != "" {
						writeConnectorSidecarError(t, w, tc.refusal, "refused")
						return
					}
					writeConnectorSidecarResult(t, w, "empty", struct{}{})
				case "/rpc/chat/participants":
					if tc.listFails {
						writeConnectorSidecarError(t, w, "Network", "unavailable")
						return
					}
					var page sidecar.ChatParticipantsPage
					for _, userID := range tc.remaining {
						page.Participants = append(page.Participants, sidecar.ChatParticipantRecord{UserID: userID})
					}
					writeConnectorSidecarResult(t, w, "chat_participants", page)
				default:
					t.Errorf("unexpected path %s", r.URL.Path)
				}
			}))
			defer server.Close()

			b := newThreadBridge(t)
			b.Sidecar = sidecar.NewClient(server.URL)
			dialog := sidecar.DialogRecord{ChatID: 7, Kind: "chat", StructureKnown: true}
			if !tc.home {
				dialog.SpaceID = int64Ptr(3)
			}
			b.rememberDialog(dialog)
			intent := &membershipIntent{err: tc.joinErr}
			_, err := b.HandleMatrixMembership(t.Context(), &bridgev2.MatrixMembershipChange{
				MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
					MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{Portal: b.room},
				},
				Target: &bridgev2.Ghost{Ghost: &database.Ghost{ID: makeUserID("42"), Name: "Ava"}, Intent: intent},
				Type:   bridgev2.Kick,
			})
			if removals != 1 {
				t.Errorf("removals = %d, want 1", removals)
			}
			if tc.want == "" {
				if err != nil {
					t.Errorf("removal: %v", err)
				}
			} else if status := (bridgev2.MessageStatus{}); !errors.As(err, &status) || status.Status != event.MessageStatusFail || !status.IsCertain || !status.SendNotice || status.Message != tc.want {
				t.Errorf("error = %v, notice = %q, want %q", err, status.Message, tc.want)
			}
			if len(intent.rooms) != tc.rejoins || (tc.rejoins > 0 && intent.rooms[0] != b.room.MXID) {
				t.Errorf("rejoined %v, want %d in %s", intent.rooms, tc.rejoins, b.room.MXID)
			}
		})
	}
}

func TestMatrixChatManagementCallsSidecar(t *testing.T) {
	dialog := sidecar.DialogRecord{ChatID: 7, Emoji: stringPtr("🚀")}
	inline := &fakeInline{t: t, dialogs: make(map[int64]sidecar.DialogRecord)}
	var failLookup bool
	var updated sidecar.UpdateChatInfoRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/marked-unread":
			var request sidecar.SetMarkedUnreadRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatalf("decode marked unread request: %v", err)
			}
			if request.ChatID != 7 || !request.Unread {
				t.Fatalf("marked unread request = %#v, want chat 7 unread", request)
			}
		case "/rpc/dialog/notifications":
			var request sidecar.UpdateDialogNotificationsRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatalf("decode notification request: %v", err)
			}
			if request.ChatID != 7 || request.Mode == nil || *request.Mode != sidecar.DialogNotificationNone {
				t.Fatalf("notification request = %#v, want chat 7 none", request)
			}
		case "/rpc/state/chat":
			if failLookup {
				http.Error(w, "unknown chat", http.StatusNotFound)
				return
			}
			inline.ServeHTTP(w, r)
			return
		case "/rpc/chat/info":
			if err := json.NewDecoder(r.Body).Decode(&updated); err != nil {
				t.Errorf("decode update chat request: %v", err)
			}
		case "/rpc/chat/participants/add":
			var request sidecar.AddChatParticipantRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatalf("decode add participant request: %v", err)
			}
			if request.ChatID != 7 || request.UserID != 42 {
				t.Fatalf("add participant request = %#v, want chat 7 user 42", request)
			}
		case "/rpc/chat/delete":
			var request sidecar.DeleteChatRequest
			if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
				t.Fatalf("decode delete chat request: %v", err)
			}
			if request.ChatID != 7 {
				t.Fatalf("delete chat request = %#v, want chat 7", request)
			}
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		writeConnectorSidecarResult(t, w, "empty", struct{}{})
	}))
	defer server.Close()

	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	portal := testPortal("7")
	if err := ic.HandleMarkedUnread(context.Background(), &bridgev2.MatrixMarkedUnread{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MarkedUnreadEventContent]{
			Portal:  portal,
			Content: &event.MarkedUnreadEventContent{Unread: true},
		},
	}); err != nil {
		t.Fatalf("HandleMarkedUnread() error = %v", err)
	}
	if err := ic.HandleMute(context.Background(), &bridgev2.MatrixMute{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
			Portal:  portal,
			Content: &event.BeeperMuteEventContent{MutedUntil: -1},
		},
	}); err != nil {
		t.Fatalf("HandleMute() error = %v", err)
	}
	type setup struct {
		failLookup                              bool
		firstRename, chatTemplate, adapterEmoji string
	}
	const emptyName = "Inline thread names cannot be empty"
	for _, test := range []struct {
		name, cachedEmoji, oldTitle, input, wantTitle, wantEmoji, wantErr string
		setup
	}{
		{"uncached", "", "Launch", "🚀 Renamed", "Renamed", "", "", setup{}},
		{"lookup failure", "", "Launch", "🚀 Renamed", "", "", "fetch Inline chat 7 state", setup{failLookup: true}},
		{"whitespace with lookup failure", "", "Launch", " \t ", "", "", emptyName, setup{failLookup: true}},
		{"cached", "🚀", "Launch", " 🚀 Renamed ", "Renamed", "", "", setup{}},
		{"no prefix", "🚀", "Launch", " Renamed ", "Renamed", "", "", setup{}},
		{"no space", "🚀", "Launch", "🚀Renamed", "Renamed", "", "", setup{}},
		{"caret after emoji", "🚀", "Launch", "🚀^Renamed", "^Renamed", "", "", setup{}},
		{"emoji only", "🚀", "Launch", "🚀", "", "", emptyName, setup{}},
		{"unchanged prefix", "🚀", "🔥 Hotfix", "🔥 Hotfix done", "🔥 Hotfix done", "", "", setup{chatTemplate: "{{.Title}}"}},
		{"stored pair", "🌲🚀", "Launch", "🌲🚀 Roadmap", "Roadmap", "", "", setup{}},
		{"change emoji", "🚀", "Launch", "🌲 Launch", "Launch", "🌲", "", setup{}},
		{"rename before refresh", "🚀", "Launch", "🌲 Roadmap", "Roadmap", "", "", setup{firstRename: "🌲 Launch"}},
		{"title only template", "🚀", "Launch", "✅ Launch", "✅ Launch", "", "", setup{chatTemplate: "{{.Title}}"}},
		{"hidden icon", "🚀", "🔥 Hotfix", "✅ Hotfix", "✅ Hotfix", "", "", setup{chatTemplate: "{{.Title}}"}},
		{"template prefix", "", "general", "#news", "news", "", "", setup{chatTemplate: "#{{.Title}}"}},
		{"template suffix", "🚀", "general", "🚀 news (Inline)", "news", "", "", setup{chatTemplate: "{{.Name}} (Inline)"}},
		{"template suffix and new emoji", "🚀", "general", "🌲 news (Inline)", "news", "🌲", "", setup{chatTemplate: "{{.Name}} (Inline)"}},
		{"template emoji last", "🚀", "general", "news 🚀", "news", "", "", setup{chatTemplate: "{{.Title}} {{.Emoji}}"}},
		{"template new emoji last", "🚀", "general", "news 🌲", "news", "🌲", "", setup{chatTemplate: "{{.Title}} {{.Emoji}}"}},
		{"template separator", "🚀", "general", "🌲 | news", "news", "🌲", "", setup{chatTemplate: "{{.Emoji}} | {{.Title}}"}},
		{"template with a dotted title", "", "general", "Inline: v1.2 (beta)", "v1.2 (beta)", "", "", setup{chatTemplate: "Inline: {{.Title}}"}},
		{"stored heart without VS16", "❤", "Launch", "🌲 Launch", "Launch", "🌲", "", setup{}},
		{"newer adapter icon", "🚀", "Launch", "🚀 Roadmap", "Roadmap", "", "", setup{adapterEmoji: "⭐"}},
		{"change back", "🌲", "Launch", "🚀 Launch", "Launch", "🚀", "", setup{}},
		{"skin tone", "👍", "Launch", "👍🏽 Renamed", "Renamed", "👍🏽", "", setup{}},
		{"joined emoji", "👨", "Launch", "👨‍💻 Renamed", "Renamed", "👨‍💻", "", setup{}},
		{"heart without VS16", "🚀", "Launch", "❤‍🔥 Launch", "Launch", "❤‍🔥", "", setup{}},
		{"rainbow without VS16", "🚀", "Launch", "🏳‍🌈 Launch", "Launch", "🏳‍🌈", "", setup{}},
		{"flag", "🚀", "Launch", "🇨🇦 Launch", "Launch", "🇨🇦", "", setup{}},
		{"keycap", "🚀", "Launch", "1️⃣ Launch", "Launch", "1️⃣", "", setup{}},
		{"unqualified keycap", "🚀", "Launch", "1⃣ Launch", "Launch", "1⃣", "", setup{}},
		{"copyright emoji", "🚀", "Launch", "©️ Launch", "Launch", "©️", "", setup{}},
		{"text symbol", "🚀", "Launch", "ℹ Help", "ℹ Help", "", "", setup{}},
		{"number", "🚀", "Launch", "1 Launch", "1 Launch", "", "", setup{}},
		{"joiner", "🚀", "Launch", "\u200dLaunch", "\u200dLaunch", "", "", setup{}},
		{"two emoji", "🚀", "Launch", "🌲🚀 Launch", "🚀 Launch", "🌲", "", setup{}},
		{"emoji title", "🚀", "🎉", "🔥", "🔥", "", "", setup{chatTemplate: "{{.Title}}"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			failLookup = test.failLookup
			wantName := strings.TrimSpace(test.input)
			names, err := parseNameTemplates(Config{ChatNameTemplate: test.chatTemplate})
			if err != nil {
				t.Fatal(err)
			}
			client := &InlineClient{Sidecar: ic.Sidecar, names: names}
			synced := dialog
			synced.Title = stringPtr(test.oldTitle)
			if test.cachedEmoji != "" {
				synced.Emoji = stringPtr(test.cachedEmoji)
				client.rememberDialog(synced)
			}
			room := testPortal("7")
			room.Name = names.chatName(synced)
			if test.adapterEmoji != "" {
				synced.Emoji = stringPtr(test.adapterEmoji)
			}
			inline.dialogs[7] = synced
			rename := func(name string) (bool, error) {
				updated = sidecar.UpdateChatInfoRequest{}
				return client.HandleMatrixRoomName(context.Background(), &bridgev2.MatrixRoomName{
					MatrixEventBase: bridgev2.MatrixEventBase[*event.RoomNameEventContent]{
						Portal:  room,
						Content: &event.RoomNameEventContent{Name: name},
					},
				})
			}
			if test.firstRename != "" {
				if changed, err := rename(test.firstRename); err != nil || !changed {
					t.Fatalf("first rename = %v, %v", changed, err)
				}
				synced.Emoji = updated.Emoji
			}
			changed, err := rename(test.input)
			if test.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), test.wantErr) || changed || updated.ChatID != 0 || room.NameSet {
					t.Fatalf("rename = %v, %v, title %v; want %q without update", changed, err, updated.Title, test.wantErr)
				}
				if test.wantErr == emptyName {
					status := bridgev2.WrapErrorInStatus(err)
					message := status.ToMSSEvent(&bridgev2.MessageStatusEventInfo{}).Message
					if !status.SendNotice || !status.IsCertain || status.Status != event.MessageStatusFail || message != emptyName {
						t.Errorf("status = %s, notice = %v, certain = %v, message = %q", status.Status, status.SendNotice, status.IsCertain, message)
					}
				}
				return
			}
			if err != nil || !changed || room.Name != wantName || !room.NameSet {
				t.Fatalf("rename = %v, %v, name %q/%v; want %q set", changed, err, room.Name, room.NameSet, wantName)
			}
			synced.Title = updated.Title
			wantIcon := optionalStringValue(synced.Emoji)
			if test.wantEmoji != "" {
				wantIcon = test.wantEmoji
			}
			if updated.Emoji != nil {
				synced.Emoji = updated.Emoji
			}
			wantSync := wantIcon + " " + test.wantTitle
			if test.chatTemplate != "" {
				wantSync = wantName
			}
			gotSync := names.chatName(synced)
			title, emoji := optionalStringValue(updated.Title), optionalStringValue(updated.Emoji)
			if updated.ChatID != 7 || title != test.wantTitle || emoji != test.wantEmoji || gotSync != wantSync {
				t.Errorf("updated chat %d title %q emoji %q syncing as %q, want chat 7 title %q emoji %q syncing as %q", updated.ChatID, title, emoji, gotSync, test.wantTitle, test.wantEmoji, wantSync)
			}
		})
	}

	ghost := &bridgev2.Ghost{Ghost: &database.Ghost{ID: makeUserID("42")}}
	if _, err := ic.HandleMatrixMembership(context.Background(), &bridgev2.MatrixMembershipChange{
		MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{Portal: portal},
		},
		Target: ghost,
		Type:   bridgev2.Invite,
	}); err != nil {
		t.Fatalf("HandleMatrixMembership(Invite) error = %v", err)
	}
	if err := ic.HandleMatrixDeleteChat(context.Background(), &bridgev2.MatrixDeleteChat{
		Portal:  portal,
		Content: &event.BeeperChatDeleteEventContent{DeleteForEveryone: true},
	}); err != nil {
		t.Fatalf("HandleMatrixDeleteChat() error = %v", err)
	}
}

func TestConvertInlineTextMessage(t *testing.T) {
	converted, err := convertInlineMessage(context.Background(), testPortal("7"), nil, sidecar.MessageRecord{
		ChatID:    7,
		MessageID: 11,
		Content: sidecar.MessageContent{
			Type: "text",
			Text: "hello",
		},
	})
	if err != nil {
		t.Fatalf("convertInlineMessage() error = %v", err)
	}
	if len(converted.Parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(converted.Parts))
	}
	content := converted.Parts[0].Content
	if converted.Parts[0].Type != event.EventMessage || content.MsgType != event.MsgText || content.Body != "hello" {
		t.Fatalf("converted content = %#v", converted.Parts[0])
	}
}

func TestConvertInlineReply(t *testing.T) {
	replyTo := int64(10)
	converted, err := convertInlineMessage(context.Background(), testPortal("7"), nil, sidecar.MessageRecord{
		ChatID:           7,
		MessageID:        11,
		ReplyToMessageID: &replyTo,
		Content: sidecar.MessageContent{
			Type: "text",
			Text: "reply",
		},
	})
	if err != nil {
		t.Fatalf("convertInlineMessage() error = %v", err)
	}
	if converted.ReplyTo == nil {
		t.Fatal("ReplyTo = nil, want reply target")
	}
	if converted.ReplyTo.MessageID != networkid.MessageID("7/10") {
		t.Fatalf("ReplyTo.MessageID = %q, want 7/10", converted.ReplyTo.MessageID)
	}
}

func TestConvertUnsupportedInlineContentToNotice(t *testing.T) {
	fileName := "clip.mov"
	converted, err := convertedContentFromInline(context.Background(), nil, nil, sidecar.MessageRecord{Content: sidecar.MessageContent{
		Type:     "video",
		FileName: &fileName,
	}})
	if err != nil {
		t.Fatalf("convertedContentFromInline() error = %v", err)
	}
	if len(converted.Parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(converted.Parts))
	}
	content := converted.Parts[0].Content
	if content.MsgType != event.MsgNotice {
		t.Fatalf("MsgType = %q, want notice", content.MsgType)
	}
	if content.Body != "[Unsupported Inline video: clip.mov]" {
		t.Fatalf("Body = %q", content.Body)
	}
}

func TestConvertInlineMediaWithoutURLToNotice(t *testing.T) {
	fileName := "clip.mov"
	caption := "watch this"
	converted, err := convertedContentFromInline(context.Background(), nil, nil, sidecar.MessageRecord{Content: sidecar.MessageContent{
		Type:     "media",
		Kind:     "video",
		FileID:   "44",
		FileName: &fileName,
		Caption:  &caption,
	}})
	if err != nil {
		t.Fatalf("convertedContentFromInline() error = %v", err)
	}
	if len(converted.Parts) != 1 {
		t.Fatalf("parts = %d, want 1", len(converted.Parts))
	}
	content := converted.Parts[0].Content
	if content.MsgType != event.MsgNotice {
		t.Fatalf("MsgType = %q, want notice", content.MsgType)
	}
	if content.Body != "[Inline media unavailable: clip.mov]\nwatch this" {
		t.Fatalf("Body = %q", content.Body)
	}
}

func TestInlineMediaMessageType(t *testing.T) {
	cases := map[string]event.MessageType{
		"photo":    event.MsgImage,
		"video":    event.MsgVideo,
		"voice":    event.MsgAudio,
		"document": event.MsgFile,
	}
	for kind, want := range cases {
		if got := inlineMediaMessageType(sidecar.MessageContent{Kind: kind}); got != want {
			t.Fatalf("inlineMediaMessageType(%q) = %q, want %q", kind, got, want)
		}
	}
}

func TestMatrixVideoUpload(t *testing.T) {
	for _, test := range []struct {
		name, fileName, mimeType, wantKind, wantMime, wantName string
	}{
		{"MP4", "clip.MP4", "video/mp4", "video", "video/mp4", "clip.MP4"},
		{"MOV", "IMG_0001.MOV", "video/quicktime", "document", "video/quicktime", "IMG_0001.MOV"},
		{"M4V", "clip.m4v", "video/x-m4v", "document", "video/x-m4v", "clip.m4v"},
		{"MP4_with_codecs", "clip.mp4", `video/mp4; codecs="avc1.64001f"`, "video", "video/mp4", "clip.mp4"},
		{"MP4_without_extension", "clip", "video/mp4", "video", "video/mp4", "clip.mp4"},
		{"MP4_with_a_dotted_name", "Trip 12.05", "video/mp4", "video", "video/mp4", "Trip 12.05.mp4"},
	} {
		t.Run(test.name, func(t *testing.T) {
			b := newThreadBridge(t)
			must := mustNoError(t)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/_matrix/client/v1/media/download/test/file" {
					_, _ = w.Write([]byte("video"))
					return
				}
				var upload sidecar.UploadRequest
				if err := json.Unmarshal([]byte(r.FormValue("metadata")), &upload); err != nil {
					t.Error(err)
					return
				}
				name, mime := optionalStringValue(upload.FileName), optionalStringValue(upload.MimeType)
				if upload.Kind != test.wantKind || name != test.wantName || mime != test.wantMime {
					t.Errorf("upload = %q %q %q, want %q %q %q", upload.Kind, name, mime, test.wantKind, test.wantName, test.wantMime)
				}
				writeConnectorSidecarResult(t, w, "message", sidecar.MessageMutation{State: sidecar.TransactionCompleted, MessageID: int64Ptr(42)})
			}))
			t.Cleanup(server.Close)
			mx, err := mautrix.NewClient(server.URL, "@bridge:test", "test-token")
			must(err)
			b.room.Bridge.Bot = &fakeAppserviceIntent{MatrixAPI: b.room.Bridge.Bot, api: &appservice.IntentAPI{Client: mx}}
			b.Sidecar = sidecar.NewClient(server.URL)
			msg := b.matrixReply("$video", nil)
			msg.ThreadRoot = nil
			msg.Content = &event.MessageEventContent{
				MsgType: event.MsgVideo, Body: test.fileName, URL: "mxc://test/file",
				Info: &event.FileInfo{MimeType: test.mimeType, Width: 640, Height: 480, Duration: 1000, Size: 5},
			}
			_, err = b.HandleMatrixMessage(t.Context(), msg)
			must(err)
		})
	}
}

func TestEffectiveMatrixMessageTypeInfersMediaFromFileMime(t *testing.T) {
	cases := map[string]struct {
		mime string
		want event.MessageType
		kind string
	}{
		"image": {mime: "image/png", want: event.MsgImage, kind: "photo"},
		"video": {mime: "video/mp4", want: event.MsgVideo, kind: "video"},
		"audio": {mime: "audio/ogg", want: event.MsgAudio, kind: "document"},
		"file":  {mime: "application/pdf", want: event.MsgFile, kind: "document"},
	}
	for name, tt := range cases {
		t.Run(name, func(t *testing.T) {
			content := &event.MessageEventContent{
				MsgType: event.MsgFile,
				Body:    "clip.mp4",
				Info:    &event.FileInfo{MimeType: tt.mime},
			}
			if got := effectiveMatrixMessageType(content); got != tt.want {
				t.Fatalf("effectiveMatrixMessageType() = %q, want %q", got, tt.want)
			}
			if got := sidecarUploadKindForMatrix(content); got != tt.kind {
				t.Fatalf("sidecarUploadKindForMatrix() = %q, want %q", got, tt.kind)
			}
		})
	}
}

func TestInlineUserDisplayNameFallbacks(t *testing.T) {
	displayName := "  Ada Lovelace  "
	if got := inlineUserDisplayName(sidecar.UserRecord{
		UserID:      42,
		DisplayName: &displayName,
	}); got != "Ada Lovelace" {
		t.Fatalf("display name fallback = %q, want Ada Lovelace", got)
	}

	firstName := "Grace"
	lastName := "Hopper"
	if got := inlineUserDisplayName(sidecar.UserRecord{
		UserID:    43,
		FirstName: &firstName,
		LastName:  &lastName,
	}); got != "Grace Hopper" {
		t.Fatalf("first/last fallback = %q, want Grace Hopper", got)
	}

	username := "  linus  "
	if got := inlineUserDisplayName(sidecar.UserRecord{
		UserID:   44,
		Username: &username,
	}); got != "linus" {
		t.Fatalf("username fallback = %q, want linus", got)
	}

	if got := inlineUserDisplayName(sidecar.UserRecord{UserID: 45}); got != "45" {
		t.Fatalf("id fallback = %q, want 45", got)
	}
}

func TestNeedsHistoryDeliveryUsesBridgeCheckpoint(t *testing.T) {
	last := int64(20)
	synced := int64(20)
	dialog := sidecar.DialogRecord{ChatID: 7, LastMessageID: &last, SyncedThroughMessageID: &synced}

	ic := &InlineClient{}
	if !ic.needsHistoryDelivery(dialog) {
		t.Fatal("needsHistoryDelivery = false before the bridge has delivered the sidecar-cached message")
	}

	ic.rememberHistoryDelivered(7, 20)
	if ic.needsHistoryDelivery(dialog) {
		t.Fatal("needsHistoryDelivery = true after the bridge delivered the latest message")
	}

	last = 21
	if !ic.needsHistoryDelivery(dialog) {
		t.Fatal("needsHistoryDelivery = false for newer dialog message")
	}

	if ic.needsHistoryDelivery(sidecar.DialogRecord{ChatID: 7}) {
		t.Fatal("needsHistoryDelivery = true for dialog without last message")
	}
}

func TestHistoryRequestForDeliveryUsesBridgeCheckpoint(t *testing.T) {
	last := int64(20)
	synced := int64(20)
	request := historyRequestForDelivery(sidecar.DialogRecord{
		ChatID:                 7,
		LastMessageID:          &last,
		SyncedThroughMessageID: &synced,
	}, 11, 5)

	if request.ChatID != 7 {
		t.Fatalf("ChatID = %d, want 7", request.ChatID)
	}
	if request.Limit == nil || *request.Limit != 5 {
		t.Fatalf("Limit = %#v, want 5", request.Limit)
	}
	if request.AfterMessageID == nil || *request.AfterMessageID != 11 {
		t.Fatalf("AfterMessageID = %#v, want bridge checkpoint 11", request.AfterMessageID)
	}
}

func TestRememberHistoryDeliveredDoesNotMoveBackward(t *testing.T) {
	ic := &InlineClient{}
	ic.rememberHistoryDelivered(7, 20)
	ic.rememberHistoryDelivered(7, 19)
	if got := ic.historyCheckpoint(7); got != 20 {
		t.Fatalf("historyCheckpoint = %d, want 20", got)
	}
}

func TestHiddenDialogsAreExcludedByDefault(t *testing.T) {
	hidden := true
	dialog := sidecar.DialogRecord{ChatID: 7, ChatListHidden: &hidden}
	client := &InlineClient{}
	if client.shouldProjectDialog(t.Context(), dialog) {
		t.Fatal("default policy projected a hidden dialog")
	}
	client.hiddenDialogsOverride = hiddenDialogsInclude
	if !client.shouldProjectDialog(t.Context(), dialog) {
		t.Fatal("include override did not project a hidden dialog")
	}
}

func TestDialogEmojiChangeTriggersResyncComparison(t *testing.T) {
	left := sidecar.DialogRecord{ChatID: 7, Emoji: stringPtr("🚀")}
	right := sidecar.DialogRecord{ChatID: 7, Emoji: stringPtr("🎯")}
	if sameDialogRecord(left, right) {
		t.Fatal("dialog emoji change was treated as unchanged")
	}
}

func TestDialogVisibilityChangeTriggersResyncComparison(t *testing.T) {
	hidden := true
	visible := false
	left := sidecar.DialogRecord{ChatID: 7, ChatListHidden: &hidden}
	right := sidecar.DialogRecord{ChatID: 7, ChatListHidden: &visible}
	if sameDialogRecord(left, right) {
		t.Fatal("dialog visibility change was treated as unchanged")
	}
}

func TestShouldProjectChatLoadsUnknownHiddenDialogVisibility(t *testing.T) {
	hidden := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/state/chat" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		writeConnectorSidecarResult(t, w, "chat_state", sidecar.ChatStateSnapshot{
			ChatID: 7,
			Dialog: &sidecar.DialogRecord{ChatID: 7, ChatListHidden: &hidden},
		})
	}))
	defer server.Close()

	client := &InlineClient{
		Sidecar: sidecar.NewClient(server.URL),
		dialogs: make(map[int64]sidecar.DialogRecord),
	}
	project, err := client.shouldProjectChat(t.Context(), 7, false)
	if err != nil {
		t.Fatalf("shouldProjectChat() error = %v", err)
	}
	if project {
		t.Fatal("unknown hidden dialog was projected")
	}
	if dialog, ok := client.cachedDialog(7); !ok || dialog.ChatListHidden == nil || !*dialog.ChatListHidden {
		t.Fatalf("hidden dialog was not cached: %#v, %t", dialog, ok)
	}
}

func TestChatUpsertRefreshesVisibleDialogToHiddenBeforeProjection(t *testing.T) {
	hidden := true
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/state/chat" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		writeConnectorSidecarResult(t, w, "chat_state", sidecar.ChatStateSnapshot{
			ChatID: 7,
			Dialog: &sidecar.DialogRecord{ChatID: 7, ChatListHidden: &hidden},
		})
	}))
	defer server.Close()

	client := &InlineClient{
		Sidecar: sidecar.NewClient(server.URL),
		dialogs: map[int64]sidecar.DialogRecord{7: {ChatID: 7}},
	}
	err := client.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: sidecar.ClientEvent{
		Type:         "ChatUpserted",
		ChatUpserted: &sidecar.ChatIDEvent{ChatID: 7},
	}})
	if err != nil {
		t.Fatalf("hidden chat upsert error = %v", err)
	}
	if dialog, ok := client.cachedDialog(7); !ok || dialog.ChatListHidden == nil || !*dialog.ChatListHidden {
		t.Fatalf("refreshed hidden dialog was not cached: %#v, %t", dialog, ok)
	}
}

func TestHiddenMessageEventIsAcknowledgedWithoutMatrixProjection(t *testing.T) {
	hidden := true
	client := &InlineClient{dialogs: map[int64]sidecar.DialogRecord{
		7: {ChatID: 7, ChatListHidden: &hidden},
	}}
	err := client.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: sidecar.ClientEvent{
		Type: "MessageStored",
		MessageStored: &sidecar.MessageStoredEvent{Message: sidecar.MessageRecord{
			ChatID: 7, MessageID: 11,
		}},
	}})
	if err != nil {
		t.Fatalf("hidden message event error = %v", err)
	}
}

func TestPersistHiddenDialogOverrideResetsStableScan(t *testing.T) {
	client := &InlineClient{
		dialogSyncCursor:     "9001",
		hiddenDialogsDefault: hiddenDialogsExclude,
		dialogs: map[int64]sidecar.DialogRecord{
			7: {ChatID: 7},
		},
	}
	if err := client.persistHiddenDialogsOverride(t.Context(), hiddenDialogsInclude); err != nil {
		t.Fatalf("persistHiddenDialogsOverride() error = %v", err)
	}
	if client.dialogSyncCursor != "" || len(client.dialogs) != 0 {
		t.Fatalf("stable scan was not reset: cursor=%q dialogs=%d", client.dialogSyncCursor, len(client.dialogs))
	}
	if client.effectiveHiddenDialogsPolicy() != hiddenDialogsInclude {
		t.Fatalf("effective policy = %q, want include", client.effectiveHiddenDialogsPolicy())
	}
}

func TestIgnoredExistingMessageStillAdvancesHistoryRecovery(t *testing.T) {
	if !historyDeliveryAccepted(bridgev2.EventHandlingResultIgnored) {
		t.Fatal("ignored existing message should count as recovered history")
	}
	if historyDeliveryAccepted(bridgev2.EventHandlingResult{Error: errors.New("failed")}) {
		t.Fatal("failed message projection should not advance history recovery")
	}
}

func TestCachedHistoryPageMaxUsesWholePageBoundary(t *testing.T) {
	messages := []sidecar.MessageRecord{{MessageID: 15390}, {MessageID: 15389}}
	pageMax, err := cachedHistoryPageMax(messages, 15333)
	if err != nil {
		t.Fatalf("valid inverted page rejected: %v", err)
	}
	if pageMax != 15390 {
		t.Fatalf("page max = %d, want 15390", pageMax)
	}
}

func TestCachedHistoryPageMaxRejectsBoundaryAndDuplicates(t *testing.T) {
	tests := []struct {
		name     string
		messages []sidecar.MessageRecord
	}{
		{name: "prior boundary", messages: []sidecar.MessageRecord{{MessageID: 15390}, {MessageID: 15333}}},
		{name: "duplicate", messages: []sidecar.MessageRecord{{MessageID: 15390}, {MessageID: 15390}}},
		{name: "invalid", messages: []sidecar.MessageRecord{{MessageID: 0}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			pageMax, err := cachedHistoryPageMax(test.messages, 15333)
			if err == nil {
				t.Fatalf("invalid page accepted with cursor %d", pageMax)
			}
			if pageMax != 15333 {
				t.Fatalf("failed page cursor = %d, want unchanged 15333", pageMax)
			}
		})
	}
}

func TestPrioritizedHistoryDialogsPrefersActiveDMsAndNewest(t *testing.T) {
	peer100 := int64(100)
	peer101 := int64(101)
	last5 := int64(5)
	last9 := int64(9)
	last22 := int64(22)
	last30 := int64(30)
	last40 := int64(40)
	ic := &InlineClient{}
	ic.rememberHistoryDelivered(4, 20)
	ic.rememberHistoryDelivered(5, 9)

	got := ic.prioritizedHistoryDialogs([]sidecar.DialogRecord{
		{ChatID: 2, LastMessageID: &last40},
		{ChatID: 5, LastMessageID: &last9},
		{ChatID: 1, PeerUserID: &peer100, LastMessageID: &last5},
		{ChatID: 4, LastMessageID: &last22},
		{ChatID: 3, PeerUserID: &peer101, LastMessageID: &last30},
	})

	want := []int64{4, 3, 1, 2}
	if len(got) != len(want) {
		t.Fatalf("prioritizedHistoryDialogs len = %d, want %d: %#v", len(got), len(want), got)
	}
	for i, dialog := range got {
		if dialog.ChatID != want[i] {
			t.Fatalf("prioritizedHistoryDialogs[%d] = %d, want %d", i, dialog.ChatID, want[i])
		}
	}
}

func TestRememberDialogDoesNotInvalidateDetailsForMessageCheckpointChange(t *testing.T) {
	last := int64(10)
	next := int64(11)
	title := "Project"
	ic := &InlineClient{
		dialogs: map[int64]sidecar.DialogRecord{
			7: {
				ChatID:        7,
				Title:         &title,
				LastMessageID: &last,
			},
		},
		details: map[int64]struct{}{7: {}},
	}

	changed := ic.rememberDialog(sidecar.DialogRecord{
		ChatID:        7,
		Title:         &title,
		LastMessageID: &next,
	})
	if !changed {
		t.Fatal("rememberDialog changed = false, want true for checkpoint update")
	}
	if ic.needsDialogDetailsSync(7) {
		t.Fatal("details were invalidated by a message checkpoint change")
	}

	peerUserID := int64(2)
	ic.rememberDialog(sidecar.DialogRecord{
		ChatID:     7,
		Title:      &title,
		PeerUserID: &peerUserID,
	})
	if !ic.needsDialogDetailsSync(7) {
		t.Fatal("details were not invalidated when dialog peer identity changed")
	}
}

func TestIsRateLimitedErrorDetectsInlineFloodResponses(t *testing.T) {
	cases := []error{
		&sidecar.Error{Category: "Network", Message: "websocket error: HTTP error: 420 <unknown status code>"},
		&sidecar.Error{Category: "FLOOD", Message: "too many requests"},
		errors.New("Inline sidecar GET /rpc/dialogs returned HTTP 420"),
	}
	for _, err := range cases {
		if !isRateLimitedError(err) {
			t.Fatalf("isRateLimitedError(%v) = false, want true", err)
		}
	}
	if isRateLimitedError(errors.New("temporary network disconnect")) {
		t.Fatal("isRateLimitedError(non-rate-limit) = true, want false")
	}
}

func TestSyncDeferredDialogWorkStopsOnRateLimitedHistory(t *testing.T) {
	var historyCalls int
	var participantsCalls int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/history":
			historyCalls++
			writeConnectorSidecarError(t, w, "Network", "websocket error: HTTP error: 420 <unknown status code>")
		case "/rpc/chat/participants":
			participantsCalls++
			t.Fatalf("participants should not be fetched after a rate-limited history request")
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	last := int64(20)
	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	ic.pins = map[int64][]int64{7: nil}
	err := ic.syncDeferredDialogWork(context.Background(), []sidecar.DialogRecord{{
		ChatID:        7,
		LastMessageID: &last,
	}}, dialogSyncRPCBudget)
	if !isRateLimitedError(err) {
		t.Fatalf("syncDeferredDialogWork() error = %v, want rate-limit error", err)
	}
	if historyCalls != 1 {
		t.Fatalf("history calls = %d, want 1", historyCalls)
	}
	if participantsCalls != 0 {
		t.Fatalf("participants calls = %d, want 0", participantsCalls)
	}
}

func TestGetUserInfoUsesCachedInlineUser(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/avatar.jpg" {
			t.Fatalf("path = %s, want /avatar.jpg", r.URL.Path)
		}
		w.Header().Set("Content-Type", "image/jpeg")
		_, _ = w.Write([]byte("avatar bytes"))
	}))
	defer server.Close()

	isBot := true
	ic := &InlineClient{}
	ic.cacheUsers([]sidecar.UserRecord{{
		UserID:      42,
		DisplayName: stringPtr("Ada Lovelace"),
		AvatarURL:   stringPtr(server.URL + "/avatar.jpg?token=secret"),
		IsBot:       &isBot,
	}})

	info, err := ic.GetUserInfo(context.Background(), &bridgev2.Ghost{
		Ghost: &database.Ghost{ID: makeUserID("42")},
	})
	if err != nil {
		t.Fatalf("GetUserInfo() error = %v", err)
	}
	if info.Name == nil || *info.Name != "Ada Lovelace" {
		t.Fatalf("Name = %#v, want Ada Lovelace", info.Name)
	}
	if info.IsBot == nil || *info.IsBot != true {
		t.Fatalf("IsBot = %#v, want true", info.IsBot)
	}
	if info.Avatar == nil {
		t.Fatal("Avatar = nil, want avatar")
	}
	if strings.Contains(string(info.Avatar.ID), "secret") || strings.Contains(string(info.Avatar.ID), server.URL) {
		t.Fatalf("Avatar.ID leaks source URL: %q", info.Avatar.ID)
	}
	data, err := info.Avatar.Get(context.Background())
	if err != nil {
		t.Fatalf("Avatar.Get() error = %v", err)
	}
	if string(data) != "avatar bytes" {
		t.Fatalf("Avatar.Get() = %q, want avatar bytes", data)
	}
}

func TestDownloadInlineMedia(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			t.Fatalf("method = %s, want GET", r.Method)
		}
		_, _ = w.Write([]byte("media bytes"))
	}))
	defer server.Close()

	data, err := downloadInlineMedia(t.Context(), nil, sidecar.MessageContent{URL: server.URL + "/file.bin"})
	if err != nil {
		t.Fatalf("downloadInlineMedia() error = %v", err)
	}
	if string(data) != "media bytes" {
		t.Fatalf("data = %q", string(data))
	}
}

func TestDownloadInlineMediaRejectsUnsupportedScheme(t *testing.T) {
	if _, err := downloadInlineMedia(t.Context(), nil, sidecar.MessageContent{URL: "file:///tmp/media.bin"}); err == nil {
		t.Fatal("downloadInlineMedia() error = nil, want unsupported scheme error")
	} else if !isPermanentMediaFailure(err) {
		t.Fatalf("downloadInlineMedia() error = %v, want permanent classification", err)
	}
}

func TestDownloadInlineMediaClassifiesPermanentAndRetryableHTTPFailures(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/missing":
			w.WriteHeader(http.StatusNotFound)
		case "/retry":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/known":
			w.Header().Set("Content-Length", "5")
		case "/chunked":
			w.(http.Flusher).Flush()
			_, _ = w.Write([]byte("photo"))
		}
	}))
	defer server.Close()

	_, err := downloadInlineMedia(t.Context(), nil, sidecar.MessageContent{URL: server.URL + "/missing"})
	if !isPermanentMediaFailure(err) {
		t.Fatalf("404 error = %v, want permanent classification", err)
	}

	_, err = downloadInlineMedia(t.Context(), nil, sidecar.MessageContent{URL: server.URL + "/retry"})
	if err == nil || isPermanentMediaFailure(err) {
		t.Fatalf("503 error = %v, want retryable classification", err)
	}

	for _, path := range []string{"/chunked", "/known"} {
		if _, err := downloadInlineURL(t.Context(), server.URL+path, 4, "media"); !isPermanentMediaFailure(err) {
			t.Errorf("%s: %v", path, err)
		}
	}
}

func TestTransactionIDForMessage(t *testing.T) {
	got := transactionIDForMessage(sidecar.MessageRecord{
		Transaction: &sidecar.TransactionIdentity{
			TransactionID: "txn-1",
		},
	})
	if got != networkid.TransactionID("txn-1") {
		t.Fatalf("transactionIDForMessage = %q, want txn-1", got)
	}
}

func TestMatrixSendResponseRejectsTerminalOrUnknownTransactionState(t *testing.T) {
	ic := &InlineClient{}
	for name, mutation := range map[string]*sidecar.MessageMutation{
		"uncertain": {
			Transaction: sidecar.TransactionIdentity{TransactionID: "txn-uncertain"},
			State:       sidecar.TransactionAcked,
		},
		"failed": {
			Transaction: sidecar.TransactionIdentity{TransactionID: "txn-failed"},
			State:       sidecar.TransactionFailed,
			Failure:     &sidecar.Failure{Category: "PermissionDenied", Message: "not allowed"},
		},
		"completed without id": {
			Transaction: sidecar.TransactionIdentity{TransactionID: "txn-completed"},
			State:       sidecar.TransactionCompleted,
		},
		"unknown": {
			Transaction: sidecar.TransactionIdentity{TransactionID: "txn-unknown"},
			State:       sidecar.TransactionState("FutureState"),
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := ic.matrixSendResponse(nil, 7, mutation, ""); err == nil {
				t.Fatal("matrixSendResponse() error = nil, want explicit failure")
			}
		})
	}
}

func TestDeleteChatForEveryoneRefused(t *testing.T) {
	// Inline sends this refusal whether the child is hidden, visible, or has children of its own.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"protocol_version":%d,"id":"test-1","outcome":{"status":"error","data":{
			"category":"InvalidInput","message":"Bad request","reason":"ChildThreads","retry_after_seconds":null
		}}}`, sidecar.ProtocolVersion)
	}))
	defer server.Close()
	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	err := ic.HandleMatrixDeleteChat(context.Background(), &bridgev2.MatrixDeleteChat{
		Portal: testPortal("7"), Content: &event.BeeperChatDeleteEventContent{DeleteForEveryone: true},
	})
	var status bridgev2.MessageStatus
	if !errors.As(err, &status) || status.Status != event.MessageStatusFail || !strings.Contains(status.Message, "child threads") {
		t.Fatalf("unexpected delete status: %+v", err)
	}
	if !strings.Contains(err.Error(), status.Message) {
		t.Errorf("delete-chat command error %q should contain %q", err, status.Message)
	}
}

func TestInlineMutationErrorsAreClassifiedWithFixedMessages(t *testing.T) {
	retryAfter := uint64(7)
	for name, tc := range map[string]struct {
		action  inlineAction
		err     error
		status  event.MessageStatus
		reason  event.MessageStatusReason
		certain bool
		message string
	}{
		"permission":     {actionSend, &sidecar.Error{Category: "PermissionDenied", Message: "raw"}, event.MessageStatusFail, event.MessageStatusNoPermission, true, "You don't have permission to do that in this Inline chat."},
		"admin delete":   {actionDelete, &sidecar.Error{Category: "PermissionDenied", Message: "SpaceAdminRequired"}, event.MessageStatusFail, event.MessageStatusNoPermission, true, "You can't delete this message in Inline. In workspaces, only admins can delete other people's messages."},
		"child threads":  {actionChat, &sidecar.Error{Category: "InvalidInput", Reason: "ChildThreads", Message: "raw"}, event.MessageStatusFail, event.MessageStatusUnsupported, true, "This chat still has child threads. Nothing was deleted. Review them in Inline before deleting this chat."},
		"invalid":        {actionReact, &sidecar.Error{Category: "InvalidInput", Message: "raw"}, event.MessageStatusFail, event.MessageStatusUnsupported, true, "Inline doesn't accept this reaction."},
		"gone":           {actionEdit, &sidecar.Error{Category: "NotFound", Message: "raw"}, event.MessageStatusFail, event.MessageStatusGenericError, true, "That message no longer exists in Inline."},
		"chat change":    {actionChat, &sidecar.Error{Category: "NotFound", Message: "raw"}, event.MessageStatusFail, event.MessageStatusGenericError, true, "Inline couldn't make this change. The chat or person may be unavailable, or you may not have permission."},
		"session":        {actionSend, &sidecar.Error{Category: "AuthExpired", Message: "raw"}, event.MessageStatusFail, event.MessageStatusNoPermission, true, "Your Inline session expired. Log in to the bridge again."},
		"rate limited":   {actionSend, &sidecar.Error{Category: "RateLimited", Message: "raw", RetryAfterSeconds: &retryAfter}, event.MessageStatusRetriable, event.MessageStatusNetworkError, true, "Inline is limiting requests. Try again in 7 seconds."},
		"timeout":        {actionSend, &sidecar.Error{Category: "Timeout", Message: "raw"}, event.MessageStatusRetriable, event.MessageStatusNetworkError, false, "Couldn't reach Inline. Try again."},
		"transport":      {actionDelete, errors.New("connection reset"), event.MessageStatusRetriable, event.MessageStatusNetworkError, false, "Couldn't reach Inline. Try again."},
		"invalid ack":    {actionAck, &sidecar.Error{Category: "InvalidInput"}, event.MessageStatusFail, event.MessageStatusUnsupported, true, "Inline can't ack this message, or it isn't available to you."},
		"old server ack": {actionAck, &sidecar.Error{Category: "Unsupported"}, event.MessageStatusFail, event.MessageStatusUnsupported, true, "Inline can't ack this message, or it isn't available to you."},
		"unknown ack":    {actionAck, &sidecar.Error{Category: "CommitOutcomeUnknown"}, event.MessageStatusRetriable, event.MessageStatusNetworkError, false, "Inline didn't confirm this. Run the command without set or clear to check."},
		"invalid pin":    {actionPin, &sidecar.Error{Category: "InvalidInput", Message: "raw"}, event.MessageStatusFail, event.MessageStatusUnsupported, true, "Inline can't pin or unpin this message."},
		"pin gone":       {actionPin, &sidecar.Error{Category: "NotFound", Message: "raw"}, event.MessageStatusFail, event.MessageStatusGenericError, true, "This message or chat is no longer available to you in Inline."},
		"pin uncertain":  {actionPin, &sidecar.Error{Category: "CommitOutcomeUnknown", Message: "raw"}, event.MessageStatusRetriable, event.MessageStatusNetworkError, false, "Inline didn't confirm the change. Check the message's pin in Inline before trying again."},
		"maybe received": {actionSend, &sidecar.Error{Category: "CommitOutcomeUnknown", Message: "raw"}, event.MessageStatusRetriable, event.MessageStatusNetworkError, false, unconfirmedSendMessage},
	} {
		t.Run(name, func(t *testing.T) {
			status := inlineMutationError(tc.action, tc.err)
			if status.Status != tc.status || status.ErrorReason != tc.reason || status.IsCertain != tc.certain || status.Message != tc.message || !status.SendNotice {
				t.Fatalf("status = %+v", status)
			}
			if !errors.Is(status, tc.err) {
				t.Fatal("raw error is not kept for logs")
			}
		})
	}
	cancelled := failedTransactionError(sidecar.TransactionCancelled, nil)
	if cancelled.Status != event.MessageStatusFail || !cancelled.IsCertain || cancelled.Message != "The message was cancelled before Inline accepted it." {
		t.Fatalf("cancelled = %+v", cancelled)
	}
	failedOffline := failedTransactionError(sidecar.TransactionFailed, &sidecar.Failure{Category: "Network", Message: "raw"})
	if failedOffline.Status != event.MessageStatusFail || !failedOffline.IsCertain {
		t.Fatalf("a failed transaction is final: %+v", failedOffline)
	}
}

func TestDuplicateSidecarReplayOnlyReacknowledgesContiguousCursor(t *testing.T) {
	acked := make(chan sidecar.EventAckRequest, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request sidecar.EventAckRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode ack request: %v", err)
		}
		acked <- request
		if err := json.NewEncoder(w).Encode(sidecar.EventAckResponse{Generation: request.Generation, AcknowledgedSequence: request.Sequence}); err != nil {
			t.Fatalf("encode ack response: %v", err)
		}
	}))
	defer server.Close()
	sequence := uint64(9)
	ic := &InlineClient{
		Sidecar:                sidecar.NewClient(server.URL),
		storeNamespace:         "team",
		sidecarEventGeneration: "generation-1",
		lastSidecarSequence:    10,
	}

	if err := ic.handleSequencedSidecarEvent(t.Context(), &sidecar.EventEnvelope{
		SessionNamespace: "team",
		Generation:       "generation-1",
		Sequence:         &sequence,
		Reliability:      sidecar.EventLossless,
	}); err != nil {
		t.Fatalf("handleSequencedSidecarEvent() error = %v", err)
	}
	request := <-acked
	if request.SessionNamespace != "team" || request.Generation != "generation-1" || request.Sequence != 10 {
		t.Fatalf("ack = %#v, want team cursor 10", request)
	}
}

func TestSidecarEventGenerationMismatchStopsBeforeSequenceReuse(t *testing.T) {
	sequence := uint64(11)
	ic := &InlineClient{
		storeNamespace:         "team",
		sidecarEventGeneration: "generation-1",
		lastSidecarSequence:    10,
	}
	err := ic.handleSequencedSidecarEvent(t.Context(), &sidecar.EventEnvelope{
		SessionNamespace: "team",
		Generation:       "generation-2",
		Sequence:         &sequence,
		Reliability:      sidecar.EventLossless,
	})
	if err == nil || !strings.Contains(err.Error(), "generation") {
		t.Fatalf("generation mismatch error = %v", err)
	}
}

func testPortal(chatID string) *bridgev2.Portal {
	return &bridgev2.Portal{
		Portal: &database.Portal{
			PortalKey: networkid.PortalKey{ID: makePortalID(chatID)},
		},
	}
}

func writeConnectorSidecarResult(t *testing.T, w http.ResponseWriter, resultType string, data any) {
	t.Helper()
	resultData := mustConnectorJSON(t, data)
	responseData := mustConnectorJSON(t, sidecar.Result{
		Type: resultType,
		Data: resultData,
	})
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(sidecar.Response{
		ProtocolVersion: sidecar.ProtocolVersion,
		ID:              "test-1",
		Outcome: sidecar.ResponseOutcome{
			Status: "ok",
			Data:   responseData,
		},
	}); err != nil {
		t.Fatalf("encode sidecar response: %v", err)
	}
}

func writeConnectorSidecarError(t *testing.T, w http.ResponseWriter, category, message string) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(sidecar.Response{
		ProtocolVersion: sidecar.ProtocolVersion,
		ID:              "test-1",
		Outcome: sidecar.ResponseOutcome{
			Status: "error",
			Data: mustConnectorJSON(t, sidecar.Error{
				Category: category,
				Message:  message,
			}),
		},
	}); err != nil {
		t.Fatalf("encode sidecar response: %v", err)
	}
}

func mustConnectorJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal JSON: %v", err)
	}
	return data
}

func stringPtr(value string) *string {
	return &value
}

func (b *threadBridge) wantBackfill(want ...sidecar.MessageRecord) {
	b.t.Helper()
	sent := b.matrix.out.take()
	if len(sent) != len(want) {
		b.t.Fatalf("posted %d events, want %d", len(sent), len(want))
	}
	ctx := b.t.Context()
	for i, msg := range want {
		mustNoError(b.t)(b.verifyMessageDelivery(ctx, msg.ChatID, msg.MessageID))
		row, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, "42", makeMessageID(msg.ChatID, msg.MessageID))
		mustNoError(b.t)(err)
		if sent[i].message.Body != msg.Content.Text || row.MXID != sent[i].id || row.Timestamp.Unix() != msg.Timestamp {
			b.t.Fatalf("posted %s as %s, want %s mapped to %s at %d, got %v", sent[i].message.Body, sent[i].id, msg.Content.Text, row.MXID, msg.Timestamp, row.Timestamp)
		}
		if msg.ChatID == 70 && sent[i].message.RelatesTo.GetThreadParent() != sent[0].id {
			b.t.Fatalf("%s was not posted under %s", msg.Content.Text, sent[0].id)
		}
	}
}

func TestBackfillOlderByID(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	page := []sidecar.MessageRecord{textMessage(7, 8, 95), textMessage(7, 9, 90), textMessage(7, 10, 200)}
	b.inline.messages[7] = page
	b.UserLogin.Bridge.Config.Backfill.Queue.BatchSize = 2
	task := &database.BackfillTask{PortalKey: b.room.PortalKey, UserLoginID: "42"}
	_, err := b.room.Internal().DoBackwardsBackfill(t.Context(), b.UserLogin, task, nil)
	mustNoError(t)(err)
	b.wantBackfill(page[1:]...)
	if task.Cursor != "7/9" || task.IsDone {
		t.Fatalf("expected more history before 7/9, got %+v", task)
	}
	_, err = b.room.Internal().DoBackwardsBackfill(t.Context(), b.UserLogin, task, nil)
	mustNoError(t)(err)
	b.wantBackfill(page[0])
}

func TestBackfillNewerByID(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.UserLogin.Bridge.Config.Backfill.MaxCatchupMessages = 2
	page := []sidecar.MessageRecord{textMessage(7, 21, 50), textMessage(7, 22, 150)}
	b.inline.messages[7] = page
	anchor, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", "7/11")
	mustNoError(t)(err)
	b.room.Internal().DoForwardBackfill(t.Context(), b.UserLogin, anchor, nil)
	b.wantBackfill(page...)
}

func TestBackfillReplyBeforeOriginal(t *testing.T) {
	b := newThreadBridge(t)
	b.matrix.caps.BatchSending = true
	b.setLoggedIn(true)
	cfg := &b.UserLogin.Bridge.Config.Backfill
	cfg.Queue.BatchSize = 1
	cfg.Threads.MaxInitialMessages = 50
	b.inline.anchors[70] = sidecar.ReplyThreadAnchor{ChatID: 70, ParentChatID: 7, ParentMessageID: 10}
	original := textMessage(7, 10, 90)
	original.Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: 70, ReplyCount: 1}
	older := textMessage(7, 8, 80)
	b.inline.messages[7] = []sidecar.MessageRecord{older, original}
	reply := b.reply(1, 85)
	backfill := func() {
		t.Helper()
		task := &database.BackfillTask{PortalKey: b.room.PortalKey, UserLoginID: "42"}
		_, err := b.room.Internal().DoBackwardsBackfill(t.Context(), b.UserLogin, task, nil)
		mustNoError(t)(err)
	}
	backfill()
	b.wantBackfill(original, reply)
	b.stored(original)
	b.wantBackfill()
	backfill()
	b.wantBackfill(older)
}

func TestBackfillDuplicatesAcrossRestart(t *testing.T) {
	ctx := t.Context()
	must := mustNoError(t)
	path := filepath.Join(t.TempDir(), "bridge.db")
	page := []sidecar.MessageRecord{textMessage(7, 9, 90), textMessage(7, 10, 95)}
	b := openThreadBridge(t, openTestBridgeDatabase(t, path), true)
	b.setLoggedIn(true)
	for _, msg := range page {
		b.stored(msg)
	}
	b.wantBackfill(page...)
	must(b.UserLogin.Bridge.DB.RawDB.Close())

	b = openThreadBridge(t, openTestBridgeDatabase(t, path), false)
	b.setLoggedIn(true)
	b.inline.messages[7] = page
	b.UserLogin.Bridge.Config.Backfill.Queue.BatchSize = 2
	// Replay the page after restart. Only 7/9 matches the anchor ID.
	task := &database.BackfillTask{PortalKey: b.room.PortalKey, UserLoginID: "42", Cursor: "7/11"}
	_, err := b.room.Internal().DoBackwardsBackfill(ctx, b.UserLogin, task, nil)
	must(err)
	if task.Cursor != "7/9" {
		t.Fatalf("duplicate page cursor = %q, want 7/9", task.Cursor)
	}
	b.wantBackfill()
}

func TestBackfillMappedMediaOverlap(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()

	unseen := textMessage(7, 10, 90)
	photo := textMessage(7, 11, 100) // Already mapped to $root by newThreadBridge.
	photo.Content = sidecar.MessageContent{Type: "media", Kind: "photo", URL: server.URL + "/photo.jpg"}
	b.inline.messages[7] = []sidecar.MessageRecord{unseen, photo}
	b.UserLogin.Bridge.Config.Backfill.Queue.BatchSize = 2
	task := &database.BackfillTask{PortalKey: b.room.PortalKey, UserLoginID: "42", Cursor: "7/12"}
	_, err := b.room.Internal().DoBackwardsBackfill(t.Context(), b.UserLogin, task, nil)
	mustNoError(t)(err)
	b.wantBackfill(unseen)
}

func TestOversizedEventRecoveryDoesNotAcknowledgeBeforeDelivery(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	b.storeNamespace, b.sidecarEventGeneration = "fixture", "test-generation"
	acked := make(chan uint64, 5)
	failOnce := true
	msg := textMessage(7, 12, 2000)
	msg.Content.Text = strings.Repeat("🟢", 50_000)
	b.inline.messages[7] = []sidecar.MessageRecord{msg}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/events/ack":
			var ack sidecar.EventAckRequest
			if err := json.NewDecoder(r.Body).Decode(&ack); err != nil || ack.SessionNamespace != "fixture" || ack.Generation != "test-generation" {
				t.Errorf("ack %+v, %v", ack, err)
			}
			acked <- ack.Sequence
			_ = json.NewEncoder(w).Encode(sidecar.EventAckResponse{Generation: ack.Generation, AcknowledgedSequence: ack.Sequence})
		case "/rpc/dialogs":
			if failOnce {
				failOnce = false
				http.Error(w, "temporarily unavailable", http.StatusServiceUnavailable)
				return
			}
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{})
		case "/rpc/state/account":
			writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{})
		default:
			b.inline.ServeHTTP(w, r)
		}
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL).WithSessionNamespace("fixture")
	receive := func(sequence uint64, body string) error {
		var evt sidecar.ClientEvent
		if err := json.Unmarshal([]byte(body), &evt); err != nil {
			t.Fatal(err)
		}
		return b.handleSequencedSidecarEvent(ctx, &sidecar.EventEnvelope{SessionNamespace: "fixture", Generation: "test-generation", Reliability: sidecar.EventLossless, Sequence: &sequence, Event: evt})
	}
	const reconcile = `{"ReconcileRequired":{"event_bytes":8388609}}`
	if err := receive(1, reconcile); err == nil || b.lastSidecarSequence != 0 || len(acked) > 0 {
		t.Fatalf("reconciliation failure advanced the cursor: %d / %v", b.lastSidecarSequence, err)
	}
	mustNoError(t)(receive(1, reconcile))
	const upsert = `{"MessageUpserted":{"chat_id":7,"message_id":12}}`
	b.inline.historyError = func(sidecar.HistoryRequest) string { return "Unavailable" }
	if err := receive(2, upsert); err == nil || b.lastSidecarSequence != 1 || len(acked) != 1 {
		t.Fatalf("failed lookup advanced the cursor: %d / %v", b.lastSidecarSequence, err)
	}
	b.inline.historyError = nil
	mustNoError(t)(receive(2, upsert))
	mustNoError(t)(receive(3, `{"MessageStored":{"message":{"chat_id":7,"message_id":13,"sender_id":7,"timestamp":2001,"content":{"type":"text","text":"next"}}}}`))
	sent := b.matrix.out.take()
	if len(sent) != 2 || !strings.HasPrefix(sent[0].message.Body, "🟢") || !strings.HasSuffix(sent[0].message.Body, matrixTextCutOffNotice) || sent[1].message.Body != "next" {
		t.Fatalf("expected a long Matrix message with notice, then the short message, got %d events", len(sent))
	}
	if b.lastSidecarSequence != 3 || len(acked) != 3 || <-acked != 1 || <-acked != 2 || <-acked != 3 {
		t.Fatalf("expected one acknowledgement per delivered sequence through 3, at %d", b.lastSidecarSequence)
	}
}
