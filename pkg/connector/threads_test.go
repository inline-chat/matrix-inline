package connector

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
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

// threadMatrix records every message event the bridge sends.
type threadMatrix struct {
	redactingMatrix
	out threadIntent
}

func (m *threadMatrix) BotIntent() bridgev2.MatrixAPI { return &m.out }

func (m *threadMatrix) GhostIntent(networkid.UserID) bridgev2.MatrixAPI { return &m.out }

type sentEvent struct {
	id      id.EventID
	room    id.RoomID
	kind    event.Type
	message *event.MessageEventContent
	redacts id.EventID
}

type threadIntent struct {
	redactingIntent
	mu   sync.Mutex
	next int
	sent []sentEvent
}

func (i *threadIntent) SendMessage(_ context.Context, room id.RoomID, kind event.Type, content *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	i.next++
	sent := sentEvent{id: id.EventID(fmt.Sprintf("$sent%d", i.next)), room: room, kind: kind}
	switch parsed := content.Parsed.(type) {
	case *event.MessageEventContent:
		sent.message = parsed
	case *event.RedactionEventContent:
		sent.redacts = parsed.Redacts
	}
	i.sent = append(i.sent, sent)
	return &mautrix.RespSendEvent{EventID: sent.id}, nil
}

func (i *threadIntent) take() []sentEvent {
	i.mu.Lock()
	defer i.mu.Unlock()
	out := i.sent
	i.sent = nil
	return out
}

// fakeInline is an adapter with a few chats in it.
type fakeInline struct {
	t        *testing.T
	mu       sync.Mutex
	dialogs  map[int64]sidecar.DialogRecord
	messages map[int64][]sidecar.MessageRecord
	anchors  map[int64]sidecar.ReplyThreadAnchor
	deleted  map[int64]bool
	// sendState answers sends. Completed sends get the next message ID.
	sendState    sidecar.TransactionState
	historyCalls []sidecar.HistoryRequest
	historyError func(sidecar.HistoryRequest) string
	calls        []string
	sends        []sidecar.SendTextRequest
	reads        []sidecar.ReadRequest
	creates      int
}

func (f *fakeInline) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, r.URL.Path)
	decode := func(into any) {
		if err := json.NewDecoder(r.Body).Decode(into); err != nil {
			f.t.Errorf("decode %s: %v", r.URL.Path, err)
		}
	}
	switch r.URL.Path {
	case "/rpc/state/chat":
		var request sidecar.ChatStateRequest
		decode(&request)
		state := sidecar.ChatStateSnapshot{ChatID: request.ChatID, Deleted: f.deleted[request.ChatID]}
		if dialog, ok := f.dialogs[request.ChatID]; ok {
			state.Dialog = &dialog
		}
		writeConnectorSidecarResult(f.t, w, "chat_state", state)
	case "/rpc/state/dialogs", "/rpc/dialogs":
		page := sidecar.DialogsPage{}
		for _, dialog := range f.dialogs {
			page.Dialogs = append(page.Dialogs, dialog)
		}
		writeConnectorSidecarResult(f.t, w, "dialogs", page)
	case "/rpc/chats/reply-threads":
		var req sidecar.ReplyThreadsRequest
		decode(&req)
		// The page containing just the parent has no reply threads.
		if req.AfterChatID == 0 {
			writeConnectorSidecarResult(f.t, w, "reply_threads", sidecar.ReplyThreadsPage{NextAfterChatID: 7})
			return
		}
		var page sidecar.ReplyThreadsPage
		for id, a := range f.anchors {
			if msgs := f.messages[id]; id > req.AfterChatID && len(msgs) > 0 {
				page.Threads = append(page.Threads, sidecar.ReplyThread{ReplyThreadAnchor: a, LastMessageID: msgs[len(msgs)-1].MessageID})
			}
		}
		writeConnectorSidecarResult(f.t, w, "reply_threads", page)
	case "/rpc/history", "/rpc/state/chat/history":
		var request sidecar.HistoryRequest
		decode(&request)
		f.historyCalls = append(f.historyCalls, request)
		if (request.AfterMessageID != nil && *request.AfterMessageID == 0) || (request.BeforeMessageID != nil && *request.BeforeMessageID == 0) {
			writeConnectorSidecarError(f.t, w, "InvalidInput", "zero history cursor")
			return
		}
		if f.historyError != nil {
			if category := f.historyError(request); category != "" {
				writeConnectorSidecarError(f.t, w, category, "thread unavailable")
				return
			}
		}
		writeConnectorSidecarResult(f.t, w, "history", f.history(request))
	case "/rpc/chat/reply-thread-anchor":
		var request sidecar.ReplyThreadAnchorRequest
		decode(&request)
		result := sidecar.ReplyThreadAnchorResult{}
		if anchor, ok := f.anchors[request.ChatID]; ok {
			result.Anchor = &anchor
		}
		writeConnectorSidecarResult(f.t, w, "reply_thread_anchor", result)
	case "/rpc/chat/create-reply-thread":
		f.creates++
		writeConnectorSidecarResult(f.t, w, "created_chat", sidecar.CreatedChat{ChatID: 70})
	case "/rpc/send":
		var request sidecar.SendTextRequest
		decode(&request)
		f.sends = append(f.sends, request)
		txn := sidecar.TransactionIdentity{TransactionID: fmt.Sprintf("txn%d", len(f.sends))}
		mutation := sidecar.MessageMutation{Transaction: txn, State: f.sendState}
		if f.sendState == sidecar.TransactionCompleted {
			messageID := int64(500 + len(f.sends))
			mutation.MessageID = &messageID
		}
		writeConnectorSidecarResult(f.t, w, "message", mutation)
	case "/rpc/read":
		var request sidecar.ReadRequest
		decode(&request)
		f.reads = append(f.reads, request)
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	default:
		writeConnectorSidecarError(f.t, w, "Unsupported", "not in this test: "+r.URL.Path)
	}
}

func (f *fakeInline) history(request sidecar.HistoryRequest) sidecar.HistoryPage {
	limit := 50
	if request.Limit != nil {
		limit = int(*request.Limit)
	}
	var matches []sidecar.MessageRecord
	for _, message := range f.messages[request.ChatID] {
		if (request.BeforeMessageID == nil || message.MessageID < *request.BeforeMessageID) && (request.AfterMessageID == nil || message.MessageID > *request.AfterMessageID) {
			matches = append(matches, message)
		}
	}
	page := sidecar.HistoryPage{Messages: matches, HasMore: len(matches) > limit}
	if page.HasMore && request.AfterMessageID != nil {
		page.Messages = matches[:limit]
	} else if page.HasMore {
		page.Messages = matches[len(matches)-limit:]
	}
	return page
}

func (f *fakeInline) takeCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := f.calls
	f.calls = nil
	return out
}

// threadBridge has chat 7 in Matrix with message 7/11 as $root. Chat 70 is the
// reply thread on that message, which this account never opened.
type threadBridge struct {
	*InlineClient
	t      *testing.T
	matrix *threadMatrix
	inline *fakeInline
	room   *bridgev2.Portal
}

func newThreadBridge(t *testing.T) *threadBridge {
	t.Helper()
	throttle := startupRPCThrottle
	startupRPCThrottle = 0
	t.Cleanup(func() { startupRPCThrottle = throttle })
	db := testBridgeDatabase(t)
	matrix := &threadMatrix{}
	br := bridgev2.NewBridge(db.BridgeID, db.Database, zerolog.Nop(), &bridgeconfig.BridgeConfig{SplitPortals: true}, matrix, &deliveryTestNetwork{}, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return nil })
	br.BackgroundCtx = t.Context()
	inline := &fakeInline{
		t:         t,
		dialogs:   map[int64]sidecar.DialogRecord{7: {ChatID: 7, StructureKnown: true, LastMessageID: int64Ptr(11)}},
		messages:  map[int64][]sidecar.MessageRecord{},
		anchors:   map[int64]sidecar.ReplyThreadAnchor{70: {ChatID: 70, ParentChatID: 7, ParentMessageID: 11}},
		deleted:   map[int64]bool{},
		sendState: sidecar.TransactionCompleted,
	}
	server := httptest.NewServer(inline)
	t.Cleanup(server.Close)
	must := mustNoError(t)
	must(db.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}))
	must(db.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{}}))
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	must(err)
	t.Cleanup(login.BridgeState.Destroy)
	ic := &InlineClient{UserLogin: login, AccountID: "42", Sidecar: sidecar.NewClient(server.URL), dialogs: map[int64]sidecar.DialogRecord{7: inline.dialogs[7]}}
	login.Client = ic
	for _, ghost := range []networkid.UserID{"7", "42"} {
		must(db.Ghost.Insert(t.Context(), &database.Ghost{ID: ghost}))
	}
	b := &threadBridge{InlineClient: ic, t: t, matrix: matrix, inline: inline}
	b.createParentRoom("!room:example.org")
	return b
}

func (b *threadBridge) createParentRoom(roomID id.RoomID) {
	b.t.Helper()
	t, br := b.t, b.UserLogin.Bridge
	db, must := br.DB, mustNoError(t)
	key := b.portalKeyForChat(7)
	must(db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: roomID, Metadata: &PortalMetadata{HistoryCheckpoint: 11, HistoryCoverageVersion: 1}}))
	must(db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 11), Room: key, SenderID: "7", SenderMXID: "@inline_7:example.org", MXID: "$root", Timestamp: time.Unix(100, 0), Metadata: &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(textMessage(7, 11, 100))}}))
	room, err := br.GetExistingPortalByKey(t.Context(), key)
	must(err)
	b.room = room
}

func mustNoError(t *testing.T) func(error) {
	return func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
}

func textMessage(chatID, messageID, timestamp int64) sidecar.MessageRecord {
	text := fmt.Sprintf("%d/%d", chatID, messageID)
	return sidecar.MessageRecord{ChatID: chatID, MessageID: messageID, SenderID: 7, Timestamp: timestamp, Content: sidecar.MessageContent{Type: "text", Text: text}}
}

// reply adds a message to thread 70 in Inline without telling the bridge.
func (b *threadBridge) reply(messageID, timestamp int64) sidecar.MessageRecord {
	message := textMessage(70, messageID, timestamp)
	b.inline.mu.Lock()
	defer b.inline.mu.Unlock()
	b.inline.messages[70] = append(b.inline.messages[70], message)
	return message
}

// original is message 7/11 the way Inline resends it after every reply.
func (b *threadBridge) original() sidecar.MessageRecord {
	message := textMessage(7, 11, 100)
	b.inline.mu.Lock()
	defer b.inline.mu.Unlock()
	message.Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: 70, ReplyCount: uint32(len(b.inline.messages[70]))}
	return message
}

func (b *threadBridge) stored(message sidecar.MessageRecord) {
	b.t.Helper()
	b.handle(sidecar.ClientEvent{Type: "MessageStored", MessageStored: &sidecar.MessageStoredEvent{Message: message}})
}

func (b *threadBridge) handle(evt sidecar.ClientEvent) {
	b.t.Helper()
	if err := b.handleSidecarEvent(b.t.Context(), &sidecar.EventEnvelope{Event: evt}); err != nil {
		b.t.Fatal(err)
	}
}

// wantReplies checks that exactly these replies were just posted to the thread.
func (b *threadBridge) wantReplies(messageIDs ...int64) {
	b.t.Helper()
	var got, want []string
	for _, sent := range b.matrix.out.take() {
		if sent.room != b.room.MXID || sent.message == nil || sent.message.RelatesTo.GetThreadParent() != "$root" {
			b.t.Fatalf("sent %+v (%+v), want a reply in the thread on $root", sent, sent.message)
		}
		got = append(got, sent.message.Body)
	}
	for _, messageID := range messageIDs {
		want = append(want, fmt.Sprintf("70/%d", messageID))
	}
	if !reflect.DeepEqual(got, want) {
		b.t.Fatalf("posted %v, want %v", got, want)
	}
}

func (b *threadBridge) wantNoThreadRoom() {
	b.t.Helper()
	if hasRoom, err := b.hasMatrixRoom(b.t.Context(), 70); err != nil || hasRoom {
		b.t.Fatalf("thread has its own room: %v, %v", hasRoom, err)
	}
}

// matrixReply is a Matrix thread message, the way mautrix hands it over.
func (b *threadBridge) matrixReply(eventID id.EventID, replyTo *database.Message) *bridgev2.MatrixMessage {
	b.t.Helper()
	root, err := b.UserLogin.Bridge.DB.Message.GetPartByMXID(b.t.Context(), "$root")
	if err != nil || root == nil {
		b.t.Fatalf("load root: %v", err)
	}
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "from Matrix"}
	content.RelatesTo = (&event.RelatesTo{}).SetThread("$root", "$root")
	return &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: eventID, Sender: "@test:example.org", RoomID: "!room:example.org"},
			Portal:  b.room,
			Content: content,
		},
		ThreadRoot: root,
		ReplyTo:    replyTo,
	}
}

func TestReplyToAnyMessageShowsUpAsAMatrixThread(t *testing.T) {
	b := newThreadBridge(t)
	first := b.reply(71, 2000)
	// Inline sends the reply, then its original with the new count.
	b.stored(first)
	b.stored(b.original())
	b.wantReplies(71)
	second := b.reply(72, 2001)
	b.stored(second)
	b.wantReplies(72)
	b.inline.takeCalls()
	b.stored(b.original())
	b.wantReplies()
	for _, call := range b.inline.takeCalls() {
		if call == "/rpc/history" {
			t.Fatal("refetched a thread that had every reply")
		}
	}
	b.wantNoThreadRoom()
}

func TestRepliesMissedOfflineArriveInOrderWithoutRepeats(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	for messageID := int64(72); messageID < 190; messageID++ {
		b.reply(messageID, 2000+messageID)
	}
	b.stored(b.original())
	var missed []int64
	for messageID := int64(72); messageID < 190; messageID++ {
		missed = append(missed, messageID)
	}
	b.wantReplies(missed[:100]...)
	mustNoError(t)(b.drainReplyThreads(t.Context()))
	b.wantReplies(missed[100:]...)
	b.stored(b.original())
	b.wantReplies()
}

func TestDialogSyncFindsQuietThread(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 500)
	b.reply(72, 501)
	b.reply(73, 502)

	mustNoError(t)(b.syncDialogs(t.Context(), true))
	b.wantReplies()
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies(71, 72, 73)
	b.inline.takeCalls()
	mustNoError(t)(b.syncDialogs(t.Context(), true))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies()
	for _, call := range b.inline.takeCalls() {
		if call == "/rpc/history" {
			t.Fatal("reread a completed room")
		}
	}
}

func (b *threadBridge) replies(count int64) []int64 {
	var ids []int64
	for i := int64(1); i <= count; i++ {
		b.reply(i, 500+i)
		ids = append(ids, i)
	}
	return ids
}

func (b *threadBridge) wantCheckpoint(want int64) {
	b.t.Helper()
	got, err := b.loadHistoryCheckpoint(b.t.Context(), 70)
	if err != nil || got != want {
		b.t.Fatalf("checkpoint = %d, %v; want %d", got, err, want)
	}
}

func TestThreadHistoryBeyondTenPages(t *testing.T) {
	b := newThreadBridge(t)
	ids := b.replies(452)
	mustNoError(t)(b.syncDialogs(t.Context(), true))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies(ids[:451]...)
	b.wantCheckpoint(451)

	b.stored(b.reply(453, 2000))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies(452, 453)
	b.wantCheckpoint(453)
}

func TestListedThreadWaitsForRoot(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(51, 500)
	b.inline.anchors[70] = sidecar.ReplyThreadAnchor{ChatID: 70, ParentChatID: 7, ParentMessageID: 12}
	mustNoError(t)(b.syncDialogs(t.Context(), true))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	if len(b.inline.historyCalls) != 0 {
		t.Fatal("read history before original arrived")
	}
	b.stored(textMessage(7, 12, 200))
	root := b.matrix.out.take()[0]
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].message.RelatesTo.GetThreadParent() != root.id || sent[0].message.Body != "70/51" {
		t.Fatalf("late replies: %+v", sent)
	}
}

func TestThreadFailureDoesNotBlockNext(t *testing.T) {
	for _, category := range []string{"NotFound", "Internal"} {
		t.Run(category, func(t *testing.T) {
			b := newThreadBridge(t)
			b.inline.anchors[69] = sidecar.ReplyThreadAnchor{ChatID: 69, ParentChatID: 7, ParentMessageID: 10}
			mustNoError(t)(b.UserLogin.Bridge.DB.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 10), Room: b.room.PortalKey, SenderID: "7", MXID: "$other", Timestamp: time.Unix(90, 0)}))
			b.inline.messages[69] = []sidecar.MessageRecord{textMessage(69, 1, 500)}
			b.inline.historyError = func(req sidecar.HistoryRequest) string {
				if req.ChatID == 69 {
					return category
				}
				if req.ChatID != 70 {
					t.Errorf("unexpected history for %d", req.ChatID)
				}
				return ""
			}
			b.reply(1, 500)
			mustNoError(t)(b.syncDialogs(t.Context(), true))
			mustNoError(t)(b.syncDialogs(t.Context(), false))
			b.wantReplies(1)
			if b.inline.historyCalls[0].ChatID != 69 {
				t.Fatal("expected the failing thread first")
			}
		})
	}
}

func (b *threadBridge) backfillFirstThreadPage(ids []int64, anchor *database.Message) {
	b.t.Helper()
	ctx := b.t.Context()
	must := mustNoError(b.t)
	original := b.original()
	messages, _, err := b.backfillMessagesFromHistory(ctx, b.room, []sidecar.MessageRecord{original})
	must(err)
	if len(messages) != 1 || !messages[0].ShouldBackfillThread {
		b.t.Fatalf("backfill = %+v; want the original with its thread", messages)
	}
	root := makeMessageID(7, 11)
	page, err := b.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: b.room, ThreadRoot: root, Forward: true, Count: 50, AnchorMessage: anchor})
	must(err)
	must(b.room.Internal().SendLegacyBackfill(ctx, b.UserLogin, page.Messages, false))
	b.wantReplies(ids...)
}

func loadedThread(t *testing.T, count int64) (*threadBridge, []int64) {
	t.Helper()
	b := newThreadBridge(t)
	ids := b.replies(count)
	mustNoError(t)(b.syncDialogs(t.Context(), true))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies(ids...)
	b.wantCheckpoint(count)
	return b, ids
}

func TestRecreatedParentRoomRestoresThreadOnOriginalSync(t *testing.T) {
	b, ids := loadedThread(t, 3)
	mustNoError(t)(b.room.Delete(t.Context()))
	b.createParentRoom("!recreated:example.org")
	b.stored(b.original())
	b.wantReplies(ids...)
}

// The new room lacks the original, so placing the opened thread restores it.
func TestRecreatedParentRoomRestoresThreadOnDialogSync(t *testing.T) {
	b, _ := loadedThread(t, 3)
	ctx := t.Context()
	must := mustNoError(t)
	b.inline.messages[7] = []sidecar.MessageRecord{b.original()}
	b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11), LastMessageID: int64Ptr(3)}
	must(b.room.Delete(ctx))
	b.createParentRoom("!recreated:example.org")
	must(b.UserLogin.Bridge.DB.Message.DeleteAllParts(ctx, b.room.Receiver, makeMessageID(7, 11)))
	for range 2 {
		must(b.syncDialogs(ctx, true))
		must(b.syncDialogs(ctx, false))
	}
	sent := b.matrix.out.take()
	var got []string
	for i, evt := range sent {
		got = append(got, evt.message.Body)
		if i > 0 && evt.message.RelatesTo.GetThreadParent() != sent[0].id {
			t.Fatalf("sent %+v, want a reply under the restored original", evt.message)
		}
	}
	if want := []string{"7/11", "70/1", "70/2", "70/3"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("posted %v, want %v", got, want)
	}
}

func TestRecreatedParentRoomGetsAllThreadReplies(t *testing.T) {
	b, ids := loadedThread(t, 120)
	ctx := t.Context()
	must := mustNoError(t)
	must(b.room.Delete(ctx))
	b.createParentRoom("!recreated:example.org")
	b.backfillFirstThreadPage(ids[:50], &database.Message{ID: makeMessageID(7, 11)})
	must(b.syncDialogs(ctx, true))
	must(b.syncDialogs(ctx, false))
	b.wantReplies(ids[50:]...)
}

func TestThreadRepliesReturnAfterChatRemoval(t *testing.T) {
	b, ids := loadedThread(t, 3)
	anchor := b.inline.anchors[70]
	delete(b.inline.anchors, 70)
	b.handle(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}})
	b.matrix.out.take()

	b.inline.anchors[70] = anchor
	mustNoError(t)(b.syncDialogs(t.Context(), true))
	mustNoError(t)(b.syncDialogs(t.Context(), false))
	b.wantReplies(ids...)
}

func TestLongThreadContinuesAfterBackfill(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	must := mustNoError(t)
	ids := b.replies(120)
	b.backfillFirstThreadPage(ids[:50], &database.Message{ID: makeMessageID(7, 11)})
	if len(b.inline.historyCalls) != 1 {
		t.Fatal("expected one initial thread request")
	}
	b.inline.historyError = func(req sidecar.HistoryRequest) string {
		if req.AfterMessageID != nil && *req.AfterMessageID == 51 {
			return "RateLimited"
		}
		return ""
	}
	if err := b.syncDialogs(ctx, false); !isRateLimitedError(err) {
		t.Fatalf("expected rate limit, got %v", err)
	}
	b.wantReplies(51)
	b.wantCheckpoint(51)
	b.inline.historyError = nil
	b.inline.historyCalls = nil

	b.InlineClient = &InlineClient{UserLogin: b.UserLogin, AccountID: b.AccountID, Sidecar: b.Sidecar, dialogs: map[int64]sidecar.DialogRecord{7: b.inline.dialogs[7]}}
	b.UserLogin.Client = b.InlineClient
	must(b.syncDialogs(ctx, true))
	must(b.syncDialogs(ctx, false))
	b.wantReplies(ids[51:]...)
	if req := b.inline.historyCalls[0]; req.AfterMessageID == nil || *req.AfterMessageID != 51 {
		t.Fatal("did not resume at 51")
	}
}

func TestThreadThatAlreadyHasARoomKeepsIt(t *testing.T) {
	b := newThreadBridge(t)
	must := mustNoError(t)
	must(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: b.portalKeyForChat(70), MXID: "!thread:example.org", Name: "Launch plan", Metadata: &PortalMetadata{}}))
	b.stored(b.reply(71, 2000))
	b.stored(b.original())
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].room != "!thread:example.org" || sent[0].message.RelatesTo.GetThreadParent() != "" {
		t.Fatalf("sent %+v, want one plain message in the thread's own room", sent)
	}
	_, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$reply", nil))
	var status bridgev2.MessageStatus
	if !errors.As(err, &status) || !strings.Contains(status.Message, "“Launch plan”") {
		t.Fatalf("reply in the old place = %v (%q), want a pointer to the thread's room", err, status.Message)
	}
	if len(b.inline.sends) != 0 {
		t.Fatalf("sent %v to Inline", b.inline.sends)
	}
}

func TestThreadOfAHiddenChatStaysOut(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	hidden := true
	dialog := b.inline.dialogs[7]
	dialog.ChatListHidden = &hidden
	b.inline.dialogs[7] = dialog
	b.rememberDialog(dialog)
	b.stored(b.reply(72, 2001))
	b.stored(b.original())
	b.wantReplies()
	b.wantNoThreadRoom()
}

// #63: Inline keeps bare rows for threads the account never opened. They must
// not become rooms, and neither must threads that live in their parent's room.
func TestDialogSyncMakesNoRoomForReplyThreads(t *testing.T) {
	for name, dialog := range map[string]sidecar.DialogRecord{
		"never opened": {ChatID: 70},
		"opened":       {ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11)},
	} {
		t.Run(name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.inline.dialogs[70] = dialog
			place, project, err := b.projectDialog(t.Context(), dialog)
			if err != nil || !project || place.key != b.portalKeyForChat(7) || place.threadRoot != makeMessageID(7, 11) {
				t.Fatalf("placed at %+v, %v, %v; want the thread on 7/11", place, project, err)
			}
			if err := b.syncDialogs(t.Context(), false); err != nil {
				t.Fatal(err)
			}
			b.wantReplies()
			b.wantNoThreadRoom()
		})
	}
}

func TestThreadsWithNoPlaceUnderAMessage(t *testing.T) {
	thread := sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11)}
	with := func(change func(*sidecar.DialogRecord)) sidecar.DialogRecord {
		dialog := thread
		change(&dialog)
		return dialog
	}
	for name, test := range map[string]struct {
		dialog  sidecar.DialogRecord
		project bool
	}{
		"subthread without a message": {with(func(d *sidecar.DialogRecord) { d.ParentMessageID = nil }), true},
		"original deleted":            {with(func(d *sidecar.DialogRecord) { d.ParentMessageID = int64Ptr(9) }), true},
		"parent not shared":           {with(func(d *sidecar.DialogRecord) { d.ParentChatID = int64Ptr(99) }), true},
		"original deleted, unopened":  {sidecar.DialogRecord{ChatID: 71}, false},
	} {
		t.Run(name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.inline.anchors[71] = sidecar.ReplyThreadAnchor{ChatID: 71, ParentChatID: 7, ParentMessageID: 9}
			b.rememberDialog(test.dialog)
			place, project, err := b.projectDialog(t.Context(), test.dialog)
			if err != nil || place.threaded() || place.waiting || project != test.project || place.key != b.portalKeyForChat(test.dialog.ChatID) {
				t.Fatalf("placed at %+v, %v, %v; want its own room, shown %v", place, project, err, test.project)
			}
		})
	}
}

// A thread can be listed before its original message has reached Matrix.
func TestThreadWaitsForItsOriginalMessage(t *testing.T) {
	b := newThreadBridge(t)
	parent := b.inline.dialogs[7]
	parent.LastMessageID = int64Ptr(12)
	b.rememberDialog(parent)
	thread := sidecar.DialogRecord{ChatID: 72, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(12)}
	b.rememberDialog(thread)
	place, project, err := b.projectDialog(t.Context(), thread)
	if err != nil || !place.waiting || project {
		t.Fatalf("placed at %+v, %v, %v; want waiting", place, project, err)
	}
}

func TestMatrixThreadReplyGoesToTheInlineThread(t *testing.T) {
	b := newThreadBridge(t)
	root, err := b.UserLogin.Bridge.DB.Message.GetPartByMXID(t.Context(), "$root")
	if err != nil {
		t.Fatal(err)
	}
	for _, reply := range []*bridgev2.MatrixMessage{b.matrixReply("$one", nil), b.matrixReply("$two", root)} {
		response, err := b.HandleMatrixMessage(t.Context(), reply)
		if err != nil {
			t.Fatal(err)
		}
		if chatID, _, err := parseMessageID(response.DB.ID); err != nil || chatID != 70 {
			t.Fatalf("saved as %q, want a message of chat 70", response.DB.ID)
		}
	}
	if b.inline.creates != 1 || len(b.inline.sends) != 2 {
		t.Fatalf("%d threads created and %d messages sent, want 1 and 2", b.inline.creates, len(b.inline.sends))
	}
	for _, send := range b.inline.sends {
		if data := string(mustConnectorJSON(t, send.Peer)); !strings.Contains(data, "70") || send.ReplyToMessageID != nil {
			t.Fatalf("sent %+v, want a plain message to chat 70", send)
		}
	}
	// Quoting a message of the thread works. One from outside can't be shown there.
	inThread := &database.Message{ID: makeMessageID(70, 71), Room: b.room.PortalKey, ThreadRoot: makeMessageID(7, 11)}
	if _, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$three", inThread)); err != nil {
		t.Fatal(err)
	}
	if quoted := b.inline.sends[2].ReplyToMessageID; quoted == nil || *quoted != 71 {
		t.Fatalf("quoted %v, want 71", quoted)
	}
	outside := &database.Message{ID: makeMessageID(7, 10), Room: b.room.PortalKey}
	if _, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$four", outside)); err == nil || len(b.inline.sends) != 3 {
		t.Fatalf("quote from outside the thread: %v, %d sends", err, len(b.inline.sends))
	}
}

// Inline can tell the bridge about a Matrix reply, through its original's new
// count, before it confirms the send. Matrix already shows that reply.
func TestUnconfirmedMatrixReplyIsNotPostedBack(t *testing.T) {
	b := newThreadBridge(t)
	b.inline.sendState = sidecar.TransactionSent
	if _, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$mine", nil)); err != nil {
		t.Fatal(err)
	}
	mine := b.reply(71, 2000)
	b.inline.messages[70][0].IsOutgoing = true
	b.stored(b.original())
	b.wantReplies()
	b.stored(b.original())
	b.wantReplies()
	b.wantCheckpoint(1)
	mine.IsOutgoing = true
	mine.Transaction = &sidecar.TransactionIdentity{TransactionID: "txn1"}
	b.stored(mine)
	b.wantReplies()
	saved, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", makeMessageID(70, 71))
	if err != nil || saved == nil || saved.MXID != "$mine" || saved.ThreadRoot != makeMessageID(7, 11) {
		t.Fatalf("confirmed reply saved as %+v, %v", saved, err)
	}
}

func TestThreadChangesReachOnlyTheThread(t *testing.T) {
	for name, test := range map[string]struct {
		event sidecar.ClientEvent
		want  []id.EventID
	}{
		"reply deleted":          {sidecar.ClientEvent{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 70, MessageID: 71}}, []id.EventID{"$sent1"}},
		"thread cleared":         {sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 70}}, []id.EventID{"$sent1", "$sent2"}},
		"thread deleted":         {sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}}, []id.EventID{"$sent1", "$sent2"}},
		"parent history cleared": {sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 7}}, []id.EventID{"$root"}},
	} {
		t.Run(name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.reply(71, 2000)
			b.reply(72, 2001)
			b.stored(b.original())
			b.wantReplies(71, 72)
			b.handle(test.event)
			var redacted []id.EventID
			for _, sent := range b.matrix.out.take() {
				if sent.kind != event.EventRedaction || sent.room != "!room:example.org" {
					t.Fatalf("sent %+v, want only redactions in the parent room", sent)
				}
				redacted = append(redacted, sent.redacts)
			}
			if !reflect.DeepEqual(redacted, test.want) {
				t.Fatalf("redacted %v, want %v", redacted, test.want)
			}
		})
	}
}

func TestMatrixReplyAfterTheThreadIsDeletedStartsANewOne(t *testing.T) {
	b := newThreadBridge(t)
	if _, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$one", nil)); err != nil {
		t.Fatal(err)
	}
	b.handle(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}})
	if _, err := b.HandleMatrixMessage(t.Context(), b.matrixReply("$two", nil)); err != nil {
		t.Fatal(err)
	}
	if b.inline.creates != 2 {
		t.Fatalf("asked Inline for a thread %d times, want again after the deletion", b.inline.creates)
	}
}

func TestEditsAndReactionsInAThread(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	edited := textMessage(70, 71, 2000)
	text, revision := "changed", int64(2)
	edited.Content.Text, edited.Metadata.Revision = text, &revision
	b.stored(edited)
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].message == nil || sent[0].message.NewContent == nil || sent[0].message.NewContent.Body != "changed" || sent[0].message.RelatesTo.GetReplaceID() != "$sent1" {
		t.Fatalf("sent %+v, want an edit of $sent1", sent)
	}
	b.handle(sidecar.ClientEvent{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 70, MessageID: 71, UserID: 7, Reaction: "👍"}})
	sent = b.matrix.out.take()
	if len(sent) != 1 || sent[0].kind != event.EventReaction || sent[0].room != "!room:example.org" {
		t.Fatalf("sent %+v, want a reaction in the parent room", sent)
	}
	b.handle(sidecar.ClientEvent{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 70, MessageID: 71, UserID: 7, Reaction: "👍", Removed: true}})
	if sent = b.matrix.out.take(); len(sent) != 1 || sent[0].redacts != "$sent3" {
		t.Fatalf("sent %+v, want the reaction redacted", sent)
	}
	row, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", makeMessageID(70, 71))
	if err != nil || row == nil {
		t.Fatal(err)
	}
	if chatID, messageID, err := b.validatedTarget(b.room, row); err != nil || chatID != 70 || messageID != 71 {
		t.Fatalf("Matrix target = %d/%d, %v; want 70/71", chatID, messageID, err)
	}
}

// One room holds two Inline chats here, and each is read separately.
func TestReadsKeepAChatAndItsThreadsApart(t *testing.T) {
	key := networkid.PortalKey{ID: "7", Receiver: "42"}
	rows := map[id.EventID]*database.Message{
		"$root": {ID: "7/11", Room: key}, "$main": {ID: "7/12", Room: key},
		"$a1": {ID: "70/71", Room: key, ThreadRoot: "7/11"}, "$a2": {ID: "70/72", Room: key, ThreadRoot: "7/11"},
		"$b1": {ID: "80/81", Room: key, ThreadRoot: "7/12"},
	}
	for eventID, row := range rows {
		row.MXID = eventID
	}
	lookup := func(_ context.Context, eventID id.EventID) (*database.Message, error) { return rows[eventID], nil }
	plain := func(eventID id.EventID) *event.Event { return &event.Event{ID: eventID, Type: event.EventMessage} }
	failed := plain("$failed")
	failed.Content.Parsed = &event.MessageEventContent{Body: "not sent", RelatesTo: (&event.RelatesTo{}).SetThread("$root", "$root")}
	timeline := []*event.Event{plain("$root"), plain("$a1"), plain("$main"), plain("$b1"), failed, plain("$a2")}
	room := readScope{key: key, chatID: 7}
	threadA := readScope{key: key, chatID: 70, threadRoot: "$root"}
	threadB := readScope{key: key, chatID: 80, threadRoot: "$main"}

	for _, test := range []struct {
		name  string
		scope readScope
		max   int64
		want  id.EventID
	}{
		{"chat", room, 12, "$main"},
		{"chat, partly", room, 11, "$root"},
		{"thread stops at an unknown reply", threadA, 72, "$a1"},
		{"other thread", threadB, 81, "$b1"},
		{"nothing read", threadB, 80, ""},
	} {
		got, err := verifiedReadPrefix(t.Context(), timeline, test.scope, test.max, lookup)
		if err != nil || got != test.want {
			t.Errorf("%s: marker at %q, %v; want %q", test.name, got, err, test.want)
		}
	}
	for _, test := range []struct {
		name   string
		scope  readScope
		target id.EventID
		max    int64
		want   int64
		safe   bool
	}{
		{"chat", room, "$main", 12, 12, true},
		{"chat up to a thread reply", room, "$a1", 0, 11, true},
		{"chat up to the last thread reply", room, "$a2", 0, 12, true},
		{"thread", threadB, "$b1", 81, 81, true},
		{"thread with an unknown reply", threadA, "$a1", 71, 0, false},
		{"not in this chat", threadB, "$main", 81, 0, false},
	} {
		got, safe, err := verifiedSourceReadReceipt(t.Context(), timeline, test.scope, test.target, test.max, lookup)
		if err != nil || safe != test.safe || (safe && got != test.want) {
			t.Errorf("%s: read to %d, %v, %v; want %d, %v", test.name, got, safe, err, test.want, test.safe)
		}
	}
}

func TestBackfillBringsThreadsAlong(t *testing.T) {
	b := newThreadBridge(t)
	b.backfillFirstThreadPage(b.replies(2), nil)
}
