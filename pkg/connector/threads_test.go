package connector

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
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

// threadMatrix records every message event the bridge sends.
type threadMatrix struct {
	redactingMatrix
	out        threadIntent
	caps       bridgev2.MatrixCapabilities
	members    map[id.UserID]*event.MemberEventContent
	membersErr error
	guest      event.Membership
	leftRoom   id.RoomID
}

func (m *threadMatrix) GetCapabilities() *bridgev2.MatrixCapabilities { return &m.caps }

func (*threadMatrix) GenerateDeterministicEventID(_ id.RoomID, _ networkid.PortalKey, msg networkid.MessageID, part networkid.PartID) id.EventID {
	return id.EventID(fmt.Sprintf("$%s:%s", msg, part))
}

func (m *threadMatrix) BatchSend(_ context.Context, room id.RoomID, req *mautrix.ReqBeeperBatchSend, _ []*bridgev2.MatrixSendExtra) (*mautrix.RespBeeperBatchSend, error) {
	if m.out.beforeSend != nil {
		for _, evt := range req.Events {
			m.out.beforeSend(&evt.Content)
		}
	}
	m.out.mu.Lock()
	defer m.out.mu.Unlock()
	for _, evt := range req.Events {
		m.out.sent = append(m.out.sent, sentEvent{id: evt.ID, room: room, kind: evt.Type, message: evt.Content.AsMessage()})
	}
	return &mautrix.RespBeeperBatchSend{}, nil
}

func (m *threadMatrix) BotIntent() bridgev2.MatrixAPI { return &m.out }

func (m *threadMatrix) GhostIntent(networkid.UserID) bridgev2.MatrixAPI { return &m.out }

func (*threadIntent) EnsureJoined(context.Context, id.RoomID, ...bridgev2.EnsureJoinedParams) error {
	return nil
}
func (*threadMatrix) ServerName() string { return "example.org" }
func (*threadMatrix) GetPowerLevels(context.Context, id.RoomID) (*event.PowerLevelsEventContent, error) {
	return &event.PowerLevelsEventContent{}, nil
}
func (*deliveryTestNetwork) GetName() bridgev2.BridgeName {
	return (&InlineConnector{}).GetName()
}
func (*threadIntent) GetDisplayName() string                                           { return "" }
func (*threadIntent) MarkRead(context.Context, id.RoomID, id.EventID, time.Time) error { return nil }
func (*threadIntent) TagRoom(context.Context, id.RoomID, event.RoomTag, bool) error    { return nil }
func (*threadIntent) MuteRoom(context.Context, id.RoomID, time.Time) error             { return nil }
func (*threadIntent) MarkAsDM(context.Context, id.RoomID, id.UserID) error             { return nil }
func (*threadIntent) DeleteRoom(context.Context, id.RoomID, bool) error                { return nil }
func (*threadIntent) MarkUnread(context.Context, id.RoomID, bool) error                { return nil }

type sentEvent struct {
	id       id.EventID
	room     id.RoomID
	kind     event.Type
	message  *event.MessageEventContent
	reaction *event.ReactionEventContent
	redacts  id.EventID
}

type threadIntent struct {
	t              *testing.T
	state          identityMatrixAPI
	roomPins       []id.EventID
	stateReadError error
	redactingIntent
	mu              sync.Mutex
	next            int
	sent            []sentEvent
	createErr       error
	onCreate        func()
	failRoom        id.RoomID
	failEdit        id.EventID
	afterEdit       func()
	onRedact        func()
	beforeSend      func(*event.Content)
	invitedRoom     id.RoomID
	invitedUser     id.UserID
	commandSender   id.UserID
	commandRelation *event.RelatesTo
}

func (i *threadIntent) GetEvent(_ context.Context, room id.RoomID, eventID id.EventID) (*event.Event, error) {
	if i.commandSender == "" {
		return nil, errors.New("cannot decrypt event again after ratcheting keys")
	}
	return &event.Event{ID: eventID, RoomID: room, Sender: i.commandSender, Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{RelatesTo: i.commandRelation}}}, nil
}

func (i *threadIntent) SendMessage(_ context.Context, room id.RoomID, kind event.Type, content *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	if kind == event.EventRedaction && i.onRedact != nil {
		i.onRedact()
	}
	if i.beforeSend != nil {
		i.beforeSend(content)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.failEdit != "" && kind == event.EventMessage && content.AsMessage().RelatesTo.GetReplaceID() == i.failEdit {
		return nil, errors.New("edit failed")
	}
	if room == i.failRoom && room != "" {
		return nil, errors.New("delivery failed")
	}
	i.next++
	sent := sentEvent{id: id.EventID(fmt.Sprintf("$sent%d", i.next)), room: room, kind: kind}
	switch parsed := content.Parsed.(type) {
	case *event.MessageEventContent:
		sent.message = parsed
	case *event.ReactionEventContent:
		sent.reaction = parsed
	case *event.RedactionEventContent:
		sent.redacts = parsed.Redacts
	}
	i.sent = append(i.sent, sent)
	if i.afterEdit != nil && sent.message != nil && sent.message.NewContent != nil {
		i.afterEdit()
	}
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
	ack         atomic.Uint64
	pinRequests []sidecar.PinMessageRequest
	pins        map[int64][]int64
	pinError    string
	t           *testing.T
	mu          sync.Mutex
	dialogs     map[int64]sidecar.DialogRecord
	messages    map[int64][]sidecar.MessageRecord
	cached      map[int64][]sidecar.MessageRecord
	chatStates  map[int64]sidecar.ChatStateSnapshot
	anchors     map[int64]sidecar.ReplyThreadAnchor
	deleted     map[int64]bool

	refuseChat         int64
	refuseParticipants int64
	acks               map[sidecar.MessageAcksRequest]sidecar.MessageAcksResult
	ackWrites          []sidecar.AcknowledgeMessageRequest
	staleAck           bool
	ackError           string

	// sendState answers sends. Completed sends get the next message ID.
	sendState    sidecar.TransactionState
	clearError   string
	clears       []sidecar.ClearHistoryRequest
	historyCalls []sidecar.HistoryRequest
	historyError func(sidecar.HistoryRequest) string
	afterHistory func() // runs once, before the bridge gets the page it asked for
	calls        []string
	sends        []sidecar.SendTextRequest
	edits        []sidecar.EditMessageRequest
	reacts       []sidecar.ReactRequest
	reads        []sidecar.ReadRequest
	createChats  []sidecar.CreateThreadRequest
	creates      int
	failChat     int64

	notifications []sidecar.UpdateDialogNotificationsRequest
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
	case "/rpc/chat/create-thread":
		var request sidecar.CreateThreadRequest
		decode(&request)
		f.createChats = append(f.createChats, request)
		writeConnectorSidecarResult(f.t, w, "created_chat", sidecar.CreatedChat{ChatID: 8, Title: request.Title})
	case "/rpc/events/ack":
		var req sidecar.EventAckRequest
		decode(&req)
		f.ack.Store(req.Sequence)
		json.NewEncoder(w).Encode(sidecar.EventAckResponse{Generation: "test", AcknowledgedSequence: req.Sequence})
	case "/rpc/chat/participants":
		var request sidecar.ChatParticipantsRequest
		decode(&request)
		if f.deleted[request.ChatID] || request.ChatID == f.refuseChat || request.ChatID == f.refuseParticipants {
			writeConnectorSidecarError(f.t, w, "NotFound", "no access")
			return
		}
		writeConnectorSidecarResult(f.t, w, "chat_participants", sidecar.ChatParticipantsPage{})
	case "/rpc/message/acks":
		var target sidecar.MessageAcksRequest
		decode(&target)
		if f.ackError != "" {
			writeConnectorSidecarError(f.t, w, f.ackError, "private details")
			return
		}
		writeConnectorSidecarResult(f.t, w, "message_acks", f.acks[target])
	case "/rpc/message/acknowledge":
		var request sidecar.AcknowledgeMessageRequest
		decode(&request)
		f.ackWrites = append(f.ackWrites, request)
		snapshot := f.acks[request.MessageAcksRequest]
		index := -1
		for i, ack := range snapshot.Acks {
			if ack.UserID == 42 {
				index = i
			}
		}
		if index < 0 {
			index = len(snapshot.Acks)
			snapshot.Acks = append(snapshot.Acks, sidecar.MessageAck{UserID: 42})
		}
		own := &snapshot.Acks[index]
		if f.staleAck || own.Revision != request.ExpectedRevision {
			writeConnectorSidecarError(f.t, w, "Conflict", "ack not confirmed")
			return
		}
		own.Revision++
		own.Cleared = request.Clear
		f.acks[request.MessageAcksRequest] = snapshot
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	case "/rpc/pin":
		var request sidecar.PinMessageRequest
		decode(&request)
		f.pinRequests = append(f.pinRequests, request)
		if f.pinError != "" {
			writeConnectorSidecarError(f.t, w, f.pinError, "pin refused")
			return
		}
		writeConnectorSidecarResult(f.t, w, "empty", struct{}{})
	case "/rpc/chat/pins":
		var request sidecar.ChatStateRequest
		decode(&request)
		if f.pinError != "" {
			writeConnectorSidecarError(f.t, w, f.pinError, "pins unavailable")
			return
		}
		writeConnectorSidecarResult(f.t, w, "chat_pins", append([]int64{}, f.pins[request.ChatID]...))
	case "/rpc/chat/clear-history":
		var request sidecar.ClearHistoryRequest
		decode(&request)
		f.clears = append(f.clears, request)
		if f.clearError != "" {
			writeConnectorSidecarError(f.t, w, f.clearError, "clear refused")
			return
		}
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	case "/rpc/state/account":
		var account sidecar.AccountStateSnapshot
		for chatID, deleted := range f.deleted {
			if deleted {
				account.DeletedChatIDs = append(account.DeletedChatIDs, chatID)
			}
		}
		writeConnectorSidecarResult(f.t, w, "account_state", account)
	case "/rpc/state/chat":
		var request sidecar.ChatStateRequest
		decode(&request)
		if request.ChatID == f.failChat {
			f.failChat = 0
			writeConnectorSidecarError(f.t, w, "Unavailable", "chat state unavailable")
			return
		}
		state := f.chatStates[request.ChatID]
		state.ChatID, state.Deleted = request.ChatID, f.deleted[request.ChatID]
		if dialog, ok := f.dialogs[request.ChatID]; ok {
			state.Dialog = &dialog
		}
		writeConnectorSidecarResult(f.t, w, "chat_state", state)
	case "/rpc/state/dialogs", "/rpc/dialogs":
		var req sidecar.DialogsRequest
		decode(&req)
		var after int64
		if req.Cursor != "" {
			var err error
			after, err = strconv.ParseInt(req.Cursor, 10, 64)
			if err != nil {
				f.t.Error(err)
				return
			}
		}
		limit := len(f.dialogs)
		if req.Limit != nil {
			limit = int(*req.Limit)
		}
		page := sidecar.DialogsPage{}
		for _, id := range slices.Sorted(maps.Keys(f.dialogs)) {
			if id <= after {
				continue
			}
			if len(page.Dialogs) == limit {
				page.NextCursor = strconv.FormatInt(after, 10)
				break
			}
			page.Dialogs = append(page.Dialogs, f.dialogs[id])
			after = id
		}
		writeConnectorSidecarResult(f.t, w, "dialogs", page)
	case "/rpc/chats/summaries":
		var req sidecar.ChatSummariesRequest
		decode(&req)
		// The page containing just the parent has no reply threads.
		if req.AfterChatID == 0 {
			writeConnectorSidecarResult(f.t, w, "chat_summaries", sidecar.ChatSummariesPage{NextAfterChatID: 7})
			return
		}
		var page sidecar.ChatSummariesPage
		for id, a := range f.anchors {
			if msgs := f.messages[id]; id > req.AfterChatID && len(msgs) > 0 {
				page.Threads = append(page.Threads, sidecar.ReplyThread{ReplyThreadAnchor: a, LastMessageID: msgs[len(msgs)-1].MessageID})
			}
		}
		writeConnectorSidecarResult(f.t, w, "chat_summaries", page)
	case "/rpc/history", "/rpc/state/chat/history":
		var request sidecar.HistoryRequest
		decode(&request)
		if f.deleted[request.ChatID] || request.ChatID == f.refuseChat {
			writeConnectorSidecarError(f.t, w, "NotFound", "no access")
			return
		}
		f.historyCalls = append(f.historyCalls, request)
		// Only the network snapshot validates positive cursors. The local
		// store accepts after=0 to enumerate all cached messages.
		if r.URL.Path == "/rpc/history" && ((request.AfterMessageID != nil && *request.AfterMessageID == 0) || (request.BeforeMessageID != nil && *request.BeforeMessageID == 0)) {
			writeConnectorSidecarError(f.t, w, "InvalidInput", "zero history cursor")
			return
		}
		if f.historyError != nil {
			if category := f.historyError(request); category != "" {
				writeConnectorSidecarError(f.t, w, category, "thread unavailable")
				return
			}
		}
		page := f.history(request, r.URL.Path == "/rpc/state/chat/history")
		if after := f.afterHistory; after != nil {
			f.afterHistory = nil
			f.mu.Unlock()
			after()
			f.mu.Lock()
		}
		writeConnectorSidecarResult(f.t, w, "history", page)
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
	case "/rpc/react":
		var request sidecar.ReactRequest
		decode(&request)
		f.reacts = append(f.reacts, request)
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	case "/rpc/edit":
		var request sidecar.EditMessageRequest
		decode(&request)
		f.edits = append(f.edits, request)
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	case "/rpc/dialog/notifications":
		var request sidecar.UpdateDialogNotificationsRequest
		decode(&request)
		f.notifications = append(f.notifications, request)
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	case "/rpc/read":
		var request sidecar.ReadRequest
		decode(&request)
		f.reads = append(f.reads, request)
		writeConnectorSidecarResult(f.t, w, "empty", nil)
	default:
		writeConnectorSidecarError(f.t, w, "Unsupported", "not in this test: "+r.URL.Path)
	}
}

func (f *fakeInline) history(request sidecar.HistoryRequest, cached bool) sidecar.HistoryPage {
	limit := 50
	if request.Limit != nil {
		limit = int(*request.Limit)
	}
	var matches []sidecar.MessageRecord
	messages := f.messages[request.ChatID]
	if stored, ok := f.cached[request.ChatID]; cached && ok {
		messages = stored
	}
	for _, message := range messages {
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
	// Live reads upsert returned messages but leave missing rows in the store.
	if stored, ok := f.cached[request.ChatID]; ok && !cached {
		for _, msg := range page.Messages {
			i, found := slices.BinarySearchFunc(stored, msg.MessageID, func(m sidecar.MessageRecord, id int64) int { return cmp.Compare(m.MessageID, id) })
			if found {
				stored[i] = msg
			} else {
				stored = slices.Insert(stored, i, msg)
			}
		}
		f.cached[request.ChatID] = stored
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
	return openThreadBridge(t, testBridgeDatabase(t), true)
}

func openThreadBridge(t *testing.T, db *database.Database, seed bool) *threadBridge {
	t.Helper()
	throttle := startupRPCThrottle
	startupRPCThrottle = 0
	t.Cleanup(func() { startupRPCThrottle = throttle })
	matrix := &threadMatrix{out: threadIntent{t: t}, caps: bridgev2.MatrixCapabilities{AutoJoinInvites: true}}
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
	if seed {
		must(db.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}))
		must(db.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{}}))
	}
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	must(err)
	t.Cleanup(login.BridgeState.Destroy)
	ic := &InlineClient{UserLogin: login, AccountID: "42", Sidecar: sidecar.NewClient(server.URL), dialogs: map[int64]sidecar.DialogRecord{7: inline.dialogs[7]}}
	login.Client = ic
	b := &threadBridge{InlineClient: ic, t: t, matrix: matrix, inline: inline}
	if seed {
		for _, ghost := range []networkid.UserID{"7", "42"} {
			must(db.Ghost.Insert(t.Context(), &database.Ghost{ID: ghost}))
		}
		b.createParentRoom("!room:example.org")
	} else {
		b.room, err = br.GetExistingPortalByKey(t.Context(), ic.portalKeyForChat(7))
		must(err)
	}
	return b
}

func (b *threadBridge) createParentRoom(roomID id.RoomID) {
	b.t.Helper()
	t, br := b.t, b.UserLogin.Bridge
	db, must := br.DB, mustNoError(t)
	key := b.portalKeyForChat(7)
	must(db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: roomID, Metadata: &PortalMetadata{HistoryCheckpoint: 11, HistoryCoverageVersion: 1, EditsCurrent: true}}))
	must(db.Message.Insert(t.Context(), &database.Message{ID: makeMessageID(7, 11), Room: key, SenderID: "7", SenderMXID: b.matrix.out.GetMXID(), MXID: "$root", Timestamp: time.Unix(100, 0), Metadata: &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(textMessage(7, 11, 100))}}))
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
	backfill, err := b.prepareThreadBackfill(ctx, original)
	must(err)
	if !backfill {
		b.t.Fatal("thread not scheduled")
	}
	if anchor == nil {
		anchor = &database.Message{ID: makeMessageID(7, 11)}
	}
	b.UserLogin.Bridge.Config.Backfill.Threads.MaxInitialMessages = 50
	page := b.room.Internal().FetchThreadBackfill(ctx, b.UserLogin, anchor)
	if page == nil {
		b.t.Fatal("missing initial thread page")
	}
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

func TestRecoverUnfollowedThread(t *testing.T) {
	for _, row := range []string{"absent", "known", "hidden parent"} {
		t.Run(row, func(t *testing.T) {
			b, _ := loadedThread(t, 3)
			b.restart()
			if row == "known" {
				b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70, LastMessageID: int64Ptr(3), StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11)}
			}
			b.changeReplies()
			b.reply(4, 504)

			ctx, must := t.Context(), mustNoError(t)
			if row == "hidden parent" {
				parent := b.inline.dialogs[7]
				parent.ChatListHidden = boolPtr(true)
				b.inline.dialogs[7] = parent
				must(b.reconcileSidecarState(ctx))
				if got := b.matrix.out.take(); len(got) != 1 || got[0].redacts != "$sent2" {
					t.Fatalf("sent %+v, want only a redaction of $sent2", got)
				}
				return
			}
			must(b.reconcileSidecarState(ctx))
			b.wantRecoveredReplies(b.room.MXID)
			must(b.reconcileSidecarState(ctx))
			b.wantReplies()
			must(b.syncDialogs(ctx, true))
			must(b.syncDialogs(ctx, false))
			b.wantReplies(4)
		})
	}
}

// Edit the first reply and delete the second only in live history.
func (b *threadBridge) changeReplies() {
	old := b.inline.messages[70]
	b.inline.cached = map[int64][]sidecar.MessageRecord{70: old}
	edited := old[0]
	edited.Content.Text, edited.Metadata.Revision = "changed", int64Ptr(2)
	b.inline.messages[70] = append([]sidecar.MessageRecord{edited}, old[2:]...)
}

func (b *threadBridge) wantRecoveredReplies(room id.RoomID) {
	b.t.Helper()
	sent := b.matrix.out.take()
	if len(sent) != 2 || sent[0].room != room || sent[1].room != room || sent[0].message == nil ||
		sent[0].message.NewContent == nil || sent[0].message.NewContent.Body != "changed" ||
		sent[0].message.RelatesTo.GetReplaceID() != "$sent1" || sent[1].redacts != "$sent2" {
		b.t.Fatalf("sent %+v, want edit of $sent1 and redaction of $sent2 in %s", sent, room)
	}
}

// Only the first three and last two replies made it to Matrix.
func sparseThread(t *testing.T) *threadBridge {
	t.Helper()
	b, _ := loadedThread(t, 3)
	b.stored(b.reply(600, 1100))
	b.stored(b.reply(601, 1101))
	b.wantReplies(600, 601)
	b.inline.messages[70] = nil
	b.reply(2, 502)
	for id := int64(4); id <= 600; id++ {
		b.reply(id, 500+id)
	}
	return b
}

func TestRecoverUnfollowedThreadHistoryError(t *testing.T) {
	for _, category := range []string{"none", "NotFound", "InvalidInput", "Internal", "Network"} {
		t.Run(category, func(t *testing.T) {
			b := sparseThread(t)
			var paged bool
			b.inline.historyError = func(req sidecar.HistoryRequest) string {
				if req.ChatID == 70 && req.BeforeMessageID != nil && *req.BeforeMessageID == 4 {
					paged = true
					if category != "none" {
						return category
					}
				}
				return ""
			}
			err := b.reconcileSidecarState(t.Context())
			var sourceErr *sidecar.Error
			if category != "Network" { // One broken thread must not block the account.
				mustNoError(t)(err)
			} else if !errors.As(err, &sourceErr) || sourceErr.Category != category {
				t.Fatalf("recovery returned %v, want %s", err, category)
			}
			if !paged {
				t.Fatal("no second history request")
			}
			want := []id.EventID{"$sent5"}
			if category == "none" {
				want = []id.EventID{"$sent1", "$sent3", "$sent5"}
			}
			var got []id.EventID
			for _, sent := range b.matrix.out.take() {
				got = append(got, sent.redacts)
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("redacted %q, want %q", got, want)
			}
		})
	}
}

func TestRecoverUnfollowedThreadLostAccess(t *testing.T) {
	b, ids := loadedThread(t, 3)
	b.inline.calls = nil
	b.inline.deleted[70] = true
	b.inline.chatStates = map[int64]sidecar.ChatStateSnapshot{70: {DeletedMessageIDs: ids}}
	mustNoError(t)(b.reconcileSidecarState(t.Context()))
	b.wantReplies()
	if !slices.Contains(b.inline.calls, "/rpc/history") {
		t.Fatal("did not exercise refused live history")
	}
}

func TestRecoverUnfollowedThreadNotLoaded(t *testing.T) {
	b := newThreadBridge(t)
	ctx, must := t.Context(), mustNoError(t)
	must(b.rememberReplyThread(ctx, b.inline.anchors[70]))
	must(b.UserLogin.Bridge.DB.Message.DeleteAllParts(ctx, b.room.Receiver, makeMessageID(7, 11)))
	b.inline.messages[7] = []sidecar.MessageRecord{b.original()}
	b.inline.cached = map[int64][]sidecar.MessageRecord{7: nil}
	must(b.reconcileSidecarState(ctx))
	b.wantReplies()
	b.restart()
	b.inline.failChat = 70
	must(b.reconcileSidecarState(ctx))
	if b.inline.failChat == 0 {
		t.Fatal("looked up a thread with no replies in Matrix")
	}
	b.wantReplies()
}

func (b *threadBridge) followThread() {
	b.inline.dialogs[70] = sidecar.DialogRecord{
		ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11),
		Archived: boolPtr(false), Pinned: boolPtr(false),
	}
}

func TestRecoverUnfollowedThreadStaysDeleted(t *testing.T) {
	t.Run("live", func(t *testing.T) {
		b, _ := loadedThread(t, 3)
		ctx, must := t.Context(), mustNoError(t)
		b.stored(b.reply(4, 504))
		b.wantReplies(4)
		b.wantCheckpoint(3)

		// The deletion was missed. Only live history has dropped reply 4.
		b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70}
		b.inline.cached = map[int64][]sidecar.MessageRecord{70: b.inline.messages[70]}
		b.inline.messages[70] = b.inline.messages[70][:3]
		must(b.reconcileSidecarState(ctx))
		if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].redacts != "$sent4" {
			t.Fatalf("sent %+v, want redaction of $sent4", sent)
		}
		must(b.reconcileSidecarState(ctx))
		b.wantReplies()
		b.followThread()
		must(b.reconcileSidecarState(ctx))
		b.wantReplies()
	})

	t.Run("missed", func(t *testing.T) {
		b, _ := loadedThread(t, 3)
		ctx, must := t.Context(), mustNoError(t)
		// Reply 4 never arrived. Reply 5 did, but its deletion was missed.
		b.reply(4, 504)
		b.stored(b.reply(5, 505))
		b.wantReplies(5)

		b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70}
		b.inline.cached = map[int64][]sidecar.MessageRecord{70: slices.Delete(slices.Clone(b.inline.messages[70]), 3, 4)}
		b.inline.messages[70] = b.inline.messages[70][:4]
		must(b.reconcileSidecarState(ctx))
		if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].redacts != "$sent4" {
			t.Fatalf("sent %+v, want redaction of $sent4", sent)
		}
		b.inline.chatStates = map[int64]sidecar.ChatStateSnapshot{70: {
			ReactionSnapshotMessageIDs: []int64{4},
			Reactions:                  []sidecar.ReactionRecord{{ChatID: 70, MessageID: 4, UserID: 7, Reaction: "👍"}},
		}}
		b.followThread()
		must(b.reconcileSidecarState(ctx))
		sent := b.matrix.out.take()
		if len(sent) != 2 || sent[0].room != b.room.MXID || sent[0].message == nil || sent[0].message.Body != "70/4" ||
			sent[0].message.RelatesTo.GetThreadParent() != "$root" ||
			sent[1].kind != event.EventReaction || sent[1].reaction == nil ||
			sent[1].reaction.RelatesTo.EventID != sent[0].id || strings.TrimSuffix(sent[1].reaction.RelatesTo.Key, "\ufe0f") != "👍" {
			t.Fatalf("sent %+v, want reply 4 and its reaction", sent)
		}
	})

	t.Run("upgrade", func(t *testing.T) {
		b, _ := loadedThread(t, 3)
		b.changeReplies()
		ctx, must := t.Context(), mustNoError(t)
		must(b.reconcileSidecarState(ctx))
		b.wantRecoveredReplies(b.room.MXID)
		b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70}
		done, err := b.reconcileBridgeStateSlice(ctx, 0, bridgeRecoveryRPCBudget)
		must(err)
		if !done {
			t.Fatal("incomplete upgrade recovery")
		}
		b.wantReplies()
	})
}

func TestRecoverFollowedThreadMissedReplies(t *testing.T) {
	b, _ := loadedThread(t, 3)
	var missed []int64
	for id := int64(4); id <= 40; id++ {
		b.reply(id, 500+id)
		if id != 10 {
			missed = append(missed, id)
		}
	}
	b.inline.cached = map[int64][]sidecar.MessageRecord{70: b.inline.messages[70]}
	b.inline.messages[70] = slices.DeleteFunc(slices.Clone(b.inline.messages[70]), func(m sidecar.MessageRecord) bool { return m.MessageID == 10 })
	b.followThread()
	b.inline.takeCalls()
	mustNoError(t)(b.reconcileSidecarState(t.Context()))
	b.wantReplies(missed...)
	calls := slices.DeleteFunc(b.inline.takeCalls(), func(call string) bool { return call != "/rpc/history" })
	if len(calls) != 1 {
		t.Fatalf("made %d history requests, want 1", len(calls))
	}
}

func TestRecoverUnfollowedThreadOwnRoom(t *testing.T) {
	for _, row := range []string{"listed", "legacy"} {
		t.Run(row, func(t *testing.T) {
			b := newThreadBridge(t)
			const room = "!thread:example.org"
			ctx, must := t.Context(), mustNoError(t)
			meta := &PortalMetadata{}
			if row != "legacy" {
				meta.InlineParentChatID, meta.InlineParentMessageID = int64Ptr(7), int64Ptr(11)
			}
			must(b.UserLogin.Bridge.DB.Portal.Insert(ctx, &database.Portal{PortalKey: b.portalKeyForChat(70), MXID: room, Metadata: meta}))
			b.stored(b.reply(1, 501))
			b.stored(b.reply(2, 502))
			b.matrix.out.take()
			b.restart()
			b.changeReplies()
			if row == "listed" {
				b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70, Title: optionalString("Replies")}
			} else {
				// Only the adapter's cache saw reply 3 before it was deleted.
				b.inline.dialogs[70] = sidecar.DialogRecord{ChatID: 70}
				b.inline.cached[70] = append(b.inline.cached[70], textMessage(70, 3, 503))
			}
			must(b.reconcileSidecarState(ctx))
			b.wantRecoveredReplies(room)
			if row == "listed" {
				portal, err := b.UserLogin.Bridge.GetExistingPortalByKey(ctx, b.portalKeyForChat(70))
				must(err)
				if portal.Name != "Replies" {
					t.Fatalf("room name %q, want Replies", portal.Name)
				}
			}
			b.restart()
			b.followThread()
			must(b.reconcileSidecarState(ctx))
			b.wantReplies()
		})
	}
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
	if !errors.As(err, &status) || !strings.Contains(status.Message, "own room") || strings.Contains(status.Message, "Launch plan") {
		t.Fatalf("reply in the old place = %v (%q), want a private pointer without the name", err, status.Message)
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

func TestLosingAccessDoesNotEraseRepliesAcrossRestart(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	var removed sidecar.ClientEvent
	mustNoError(t)(json.Unmarshal([]byte(`{"UserRemovedFromChat":{"chat_id":70}}`), &removed))
	b.handle(removed)
	restarted := openThreadBridge(t, b.UserLogin.Bridge.DB, false)
	if !restarted.removedFromChat(70) {
		t.Fatal("lost access decision on restart")
	}
	restarted.handle(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}})
	if events := restarted.matrix.out.take(); len(events) != 0 {
		t.Fatalf("losing access changed shared history: %+v", events)
	}
	var added sidecar.ClientEvent
	mustNoError(t)(json.Unmarshal([]byte(`{"UserAddedToChat":{"chat_id":70}}`), &added))
	restarted.handle(added)
	if restarted.removedFromChat(70) {
		t.Fatal("access did not resume")
	}
	restarted.handle(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}})
	if events := restarted.matrix.out.take(); len(events) != 1 || events[0].redacts != "$sent1" {
		t.Fatalf("explicit deletion missed reply: %+v", events)
	}
}

func TestDeletingChatDoesNotRedactItsOwnMessages(t *testing.T) {
	b := newThreadBridge(t)
	b.handle(sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 7}})
	if got := b.matrix.out.take(); len(got) != 0 {
		t.Fatalf("deleting the room sent %+v", got)
	}
}

func (b *threadBridge) restart() {
	// Restart with the same database and no cached dialogs or thread routes.
	b.InlineClient = &InlineClient{UserLogin: b.UserLogin, AccountID: b.AccountID, Sidecar: b.Sidecar}
	b.UserLogin.Client = b.InlineClient
	b.setLoggedIn(true)
}

func TestDetachedThreadKeepsOneCopyOfEachReply(t *testing.T) {
	for name, test := range map[string]struct {
		event sidecar.ClientEvent
		all   bool
	}{
		"cutoff":        {sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 70, BeforeDate: int64Ptr(2001)}}, false},
		"cleared":       {sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 70}}, true},
		"deleted":       {sidecar.ClientEvent{Type: "ChatDeleted", ChatDeleted: &sidecar.ChatIDEvent{ChatID: 70}}, true},
		"reply deleted": {sidecar.ClientEvent{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 70, MessageID: 71}}, false},
	} {
		t.Run(name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.UserLogin.Bridge.Config.Backfill.Enabled = true
			b.UserLogin.Bridge.Config.Backfill.MaxInitialMessages = 50
			b.setLoggedIn(true)
			opened := sidecar.DialogRecord{ChatID: 70, Kind: "chat", StructureKnown: true, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11), LastMessageID: int64Ptr(72)}
			b.inline.dialogs[70] = opened
			b.rememberDialog(opened)
			b.reply(71, 2000)
			b.reply(72, 2001)
			b.stored(b.original())
			b.wantReplies(71, 72)
			b.enableMatrixEvents(t)
			mustNoError(t)(b.UserLogin.Bridge.DB.Message.Insert(t.Context(), &database.Message{
				ID: makeMessageID(700, 71), Room: b.room.PortalKey, SenderID: "7", MXID: "$neighbor", Timestamp: time.Unix(2000, 0),
			}))
			b.handle(sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 7, BeforeDate: int64Ptr(1000)}})
			if got := b.matrix.out.take(); len(got) != 1 || got[0].redacts != "$root" {
				t.Fatalf("parent clear sent %+v, want only root redaction", got)
			}
			delete(b.inline.anchors, 70)
			opened.ParentMessageID = nil
			opened.Title = stringPtr("Launch plan")
			if name == "cleared" {
				opened.ParentChatID = nil
			}
			b.inline.dialogs[70] = opened
			b.handle(sidecar.ClientEvent{Type: "ChatUpserted", ChatUpserted: &sidecar.ChatIDEvent{ChatID: 70}})
			checkReply := func(eventID id.EventID, relation *event.RelatesTo) {
				t.Helper()
				before := len(b.matrix.recordedStatuses())
				result := b.queueMatrixMessage(t, eventID, "late", relation)
				statuses := b.matrix.recordedStatuses()
				if result.Success || len(b.inline.sends) != 0 || b.inline.creates != 0 || len(statuses) <= before || strings.Contains(statuses[len(statuses)-1].Message, "Launch plan") {
					t.Errorf("reply %s: %+v, sends %+v, creates %d, new statuses %+v, want a refusal without a private name", eventID, result, b.inline.sends, b.inline.creates, statuses[before:])
				}
			}
			checkReply("$before", (&event.RelatesTo{}).SetReplyTo("$sent1"))
			checkReply("$lateBefore", (&event.RelatesTo{}).SetThread("$root", "$sent2"))
			b.restart()
			b.stored(b.reply(73, 2002))
			got := b.matrix.out.take()
			if len(got) != 1 || got[0].room != "!70:example.org" || got[0].message == nil || got[0].message.Body != "70/73" {
				t.Fatalf("after detach sent %+v, want only the new reply in its own room", got)
			}
			checkReply("$after", (&event.RelatesTo{}).SetReplyTo("$sent1"))
			checkReply("$late", (&event.RelatesTo{}).SetThread("$root", "$sent2"))
			want := map[id.EventID]id.RoomID{"$sent1": "!room:example.org"}
			if test.all {
				want["$sent2"] = "!room:example.org"
				if test.event.ChatHistoryCleared != nil {
					want[got[0].id] = "!70:example.org"
				}
			}
			b.handle(test.event)
			for _, sent := range b.matrix.out.take() {
				if sent.kind != event.EventRedaction || want[sent.redacts] != sent.room {
					t.Fatalf("unexpected event %+v, remaining redactions %v", sent, want)
				}
				delete(want, sent.redacts)
			}
			if len(want) > 0 {
				t.Fatalf("missing redactions %v", want)
			}
		})
	}
}

func TestDetachedThreadBackfillSkipsBridgedMedia(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.reply(72, 2001)
	b.stored(b.original())
	b.wantReplies(71, 72)
	room, err := b.UserLogin.Bridge.GetPortalByKey(t.Context(), b.portalKeyForChat(70))
	mustNoError(t)(err)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("downloaded already bridged media")
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	b.inline.messages[70][1].Content = sidecar.MessageContent{Type: "media", URL: server.URL}
	params := bridgev2.FetchMessagesParams{Portal: room, Count: 1}
	page, err := b.FetchMessages(t.Context(), params)
	if err != nil || len(page.Messages) != 0 || !page.HasMore || page.Cursor != "70/72" {
		t.Fatalf("fully bridged page = %+v, %v", page, err)
	}
	b.reply(73, 2002)
	params.Count = 2
	page, err = b.FetchMessages(t.Context(), params)
	if err != nil || len(page.Messages) != 1 || page.Messages[0].ID != "70/73" || page.Cursor != "70/72" {
		t.Fatalf("partially bridged page = %+v, %v", page, err)
	}
}

func TestDetachedThreadHiddenBeforeRoomCreation(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	b.enableMatrixEvents(t)
	b.handle(sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 7, BeforeDate: int64Ptr(1000)}})
	if got := b.matrix.out.take(); len(got) != 1 || got[0].redacts != "$root" {
		t.Fatalf("parent clear sent %+v, want only root redaction", got)
	}
	hidden := true
	b.rememberDialog(sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ChatListHidden: &hidden})
	checkReply := func(eventID id.EventID, relation *event.RelatesTo) {
		t.Helper()
		result := b.queueMatrixMessage(t, eventID, "late", relation)
		if result.Success || len(b.inline.sends) != 0 || b.inline.creates != 0 {
			t.Fatalf("reply %s to detached chat: %+v, sends %+v, creates %d", eventID, result, b.inline.sends, b.inline.creates)
		}
	}
	checkReply("$before", (&event.RelatesTo{}).SetReplyTo("$sent1"))
	checkReply("$lateBefore", (&event.RelatesTo{}).SetThread("$root", "$sent1"))
	b.restart()
	checkReply("$after", (&event.RelatesTo{}).SetReplyTo("$sent1"))
	checkReply("$late", (&event.RelatesTo{}).SetThread("$root", "$sent1"))
	b.handle(sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 70}})
	want := map[id.EventID]bool{"$sent1": true}
	for _, sent := range b.matrix.out.take() {
		if sent.kind != event.EventRedaction || sent.room != "!room:example.org" || !want[sent.redacts] {
			t.Fatalf("unexpected event %+v, remaining redactions %v", sent, want)
		}
		delete(want, sent.redacts)
	}
	if len(want) > 0 {
		t.Fatalf("missing redactions %v", want)
	}
	b.wantNoThreadRoom()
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

func (b *threadBridge) wantEdit(sent []sentEvent, target id.EventID, body string) {
	b.t.Helper()
	if len(sent) != 1 || sent[0].room != b.room.MXID || sent[0].message == nil || sent[0].message.NewContent == nil || sent[0].message.NewContent.Body != body || sent[0].message.RelatesTo.GetReplaceID() != target {
		b.t.Fatalf("sent %+v, want an edit of %s to %q", sent, target, body)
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
	b.wantEdit(b.matrix.out.take(), "$sent1", text)
	b.handle(sidecar.ClientEvent{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: 70, MessageID: 71, UserID: 7, Reaction: "👍"}})
	sent := b.matrix.out.take()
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

func TestMatrixMessageLink(t *testing.T) {
	b := newThreadBridge(t)
	msg := b.matrixReply("$link", nil)
	msg.Content.Body = "https://matrix.to/#/!room:example.org/$root"
	_, err := b.HandleMatrixMessage(t.Context(), msg)
	mustNoError(t)(err)
	if len(b.inline.sends) != 1 {
		t.Fatalf("got %d sends, want 1", len(b.inline.sends))
	}
	send := b.inline.sends[0]
	const want = "inline://chat/7/message/11"
	if send.Text != want || len(send.Entities) != 1 || send.Entities[0].Kind != "TYPE_TEXT_URL" || send.Entities[0].Value == nil || *send.Entities[0].Value != want {
		t.Fatalf("sent %q with %+v, want link to %s", send.Text, send.Entities, want)
	}
}

func checkThreadLinkRanges(t *testing.T, text string, entities []sidecar.MessageEntityRecord, a, second string) {
	t.Helper()
	if text != "😀 first "+second+" "+a+"." || len(entities) != 3 {
		t.Fatalf("got %q with %+v", text, entities)
	}
	for i, want := range []string{a, second, a} {
		e := entities[i]
		if e.Kind != "TYPE_TEXT_URL" || e.Value == nil || *e.Value != want {
			t.Errorf("entity %d = %+v, want %s", i, e, want)
		}
	}
	if entities[0].Offset != 3 || entities[0].Length != 5 || entities[2].Offset+entities[2].Length != int64(utf16Length(text)-1) {
		t.Errorf("ranges = %+v", entities)
	}
}

func TestThreadMessageLinks(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	must := mustNoError(t)
	db := b.room.Bridge.DB
	other := b.portalKeyForChat(9)
	must(db.Portal.Insert(ctx, &database.Portal{PortalKey: other, MXID: "!other:example.org", Metadata: &PortalMetadata{}}))
	for _, row := range []*database.Message{
		{ID: "70/11", Room: b.room.PortalKey, ThreadRoot: "7/11", MXID: "$a"},
		{ID: "80/11", Room: b.room.PortalKey, ThreadRoot: "7/12", MXID: "$b"},
		{ID: "9/11", Room: other, MXID: "$other"},
		{ID: "7/13", Room: b.room.PortalKey, MXID: "$c:beeper.local"},
		{ID: "7/14", Room: b.room.PortalKey, MXID: "$ab/cd"},
	} {
		row.SenderID = "7"
		row.Metadata = &MessageMetadata{}
		must(db.Message.Insert(ctx, row))
	}
	const prefix = "https://matrix.to/#/!room:example.org/"
	const a = "inline://chat/70/message/11"
	const second = "inline://chat/80/message/11"
	resolve := b.matrixMessageLinkResolver(ctx, b.room)
	content := &event.MessageEventContent{Format: event.FormatHTML, FormattedBody: `😀 <a href="` + prefix + `$a">first</a> <a href="` + prefix + `$b">` + prefix + `$b</a> ` + prefix + "$a."}
	text, entities, err := matrixTextToInline(content, false, nil, resolve)
	must(err)
	checkThreadLinkRanges(t, text, entities, a, second)
	const lastLink = prefix + "$a"
	atLimit := strings.Repeat("<b>word</b> ", 1000) + strings.Repeat(lastLink+" ", 24) + lastLink
	const extra = prefix + "$root?via=example.org&x=1"
	const embedded = "https://example.org/#" + prefix + "$a"
	const label = prefix + "$a? see this"
	for _, tc := range []struct{ body, want string }{
		{embedded, embedded},
		{atLimit,
			strings.Repeat("word ", 1000) + strings.Repeat(a+" ", 24) + lastLink},
		{prefix + "$a;extra", prefix + "$a;extra"},
		{prefix + "$a。", a + "。"},
		{b.room.MXID.EventURI("$a", "[2001:db8::1]").MatrixToURL(), a},
		{prefix + "$root/extra", prefix + "$root/extra"},
		{extra, extra},
		{`<a href="` + extra + `">see</a>`, "see"},
		{prefix + "$root#frag", prefix + "$root#frag"},
		{b.room.MXID.EventURI("$ab/cd").MatrixToURL(), "inline://chat/7/message/14"},
		{`<a href="` + prefix + `$a"><strong>` + prefix + `$a</strong></a>`, a},
		{`<a href="` + prefix + `$a">` + prefix + `%24a</a>`, a},
		{`<a href="` + prefix + `$a">` + prefix + `$a?via=example.org</a>`, a},
		{prefix + "$c:beeper.local", "inline://chat/7/message/13"},
		{prefix + "$c%3Abeeper.local", "inline://chat/7/message/13"},
		{prefix + "$a.", a + "."},
		{"“" + prefix + "$a”", "“" + a + "”"},
		{"「" + prefix + "$a」", "「" + a + "」"},
		{prefix + "$a?via=example.org.", a + "."},
		{"(" + prefix + "$a?via=example.org),https://example.org/x", "(" + a + "),https://example.org/x"},
		{prefix + "$a?", a + "?"},
		{prefix + "$a?”", a + "?”"},
		{prefix + "$a?via=example.org", a},
		{`<a href="` + prefix + `$a">` + label + `</a>`, label},
	} {
		content.FormattedBody = tc.body
		got, links, err := matrixTextToInline(content, false, nil, resolve)
		must(err)
		if tc.body == atLimit && len(links) != 1024 {
			t.Errorf("got %d entities, want 1024", len(links))
		}
		if tc.want == "see" && (len(links) != 1 || links[0].Kind != "TYPE_TEXT_URL" || links[0].Value == nil || *links[0].Value != extra) {
			t.Errorf("entities = %+v, want link to %s", links, extra)
		}
		if got != tc.want {
			t.Errorf("%q became %q, want %q", tc.body, got, tc.want)
		}
	}
	content.FormattedBody = "<code>" + prefix + "$a</code>"
	text, entities, err = matrixTextToInline(content, false, nil, resolve)
	must(err)
	if text != prefix+"$a" || len(entities) != 1 || entities[0].Kind != "TYPE_CODE" {
		t.Fatalf("code = %q with %+v", text, entities)
	}
	const roomLink = "https://matrix.to/#/!room:example.org"
	if got := resolve(roomLink); got != "inline://chat/7" {
		t.Errorf("%s resolved to %q, want inline://chat/7", roomLink, got)
	}
	msg := textMessage(7, 11, 100)
	msg.Content.Text = "See Design by Friday"
	msg.Metadata.Entities = []sidecar.MessageEntityRecord{{Kind: "TYPE_THREAD", Offset: 4, Length: 6, ChatID: fidelityInt(9)}}
	converted, err := convertInlineMessage(ctx, b.room, nil, msg)
	must(err)
	text, entities, err = matrixTextToInline(converted.Parts[0].Content, false, nil, resolve)
	must(err)
	if text != msg.Content.Text || len(entities) != 1 || entities[0].Kind != "TYPE_TEXT_URL" {
		t.Fatalf("chat link = %q with %+v", text, entities)
	}
	if got := optionalStringValue(entities[0].Value); got != "inline://chat/9" {
		t.Errorf("Design links to %q, want inline://chat/9", got)
	}

	space := networkid.PortalKey{ID: b.workspacePortalID(3), Receiver: b.UserLogin.ID}
	must(db.Portal.Insert(ctx, &database.Portal{PortalKey: space, MXID: "!space:example.org", Metadata: &PortalMetadata{}}))
	for _, link := range []string{
		prefix + "$missing", prefix + "$other", "https://matrix.to/#/!other:example.org/$a",
		roomLink + "?via=example.org", "https://matrix.to/#/!space:example.org",
		"https://examplematrix.to/#/!other:example.org",
	} {
		if got := resolve(link); got != "" {
			t.Errorf("%s resolved to %s", link, got)
		}
	}
	caption, links, err := matrixTextToInline(&event.MessageEventContent{FileName: "photo.jpg", Body: prefix + "$a"}, true, nil, resolve)
	must(err)
	if caption != a || len(links) != 1 || links[0].Kind != "TYPE_TEXT_URL" || links[0].Value == nil || *links[0].Value != a {
		t.Errorf("caption = %q with %+v, want link to %s", caption, links, a)
	}
	edit := b.matrixReply("$edit", nil)
	edit.Content.Body = prefix + "$b"
	edit.ThreadRoot.Metadata = &MessageMetadata{MatrixContent: &event.MessageEventContent{MsgType: event.MsgText, Body: "old"}}
	must(b.HandleMatrixEdit(ctx, &bridgev2.MatrixEdit{MatrixEventBase: edit.MatrixEventBase, EditTarget: edit.ThreadRoot}))
	if len(b.inline.edits) != 1 || b.inline.edits[0].Text != second {
		t.Fatalf("edits = %+v", b.inline.edits)
	}
	if links := b.inline.edits[0].Entities; len(links) != 1 || optionalStringValue(links[0].Value) != second {
		t.Fatalf("edits = %+v", b.inline.edits)
	}

	render := func(body string, entities ...sidecar.MessageEntityRecord) string {
		c := &event.MessageEventContent{Body: body}
		applyInlineEntities(c, body, entities, nil, chatLinkResolver(ctx, b.room))
		return c.FormattedBody
	}
	urlEntity := func(link string) sidecar.MessageEntityRecord {
		return sidecar.MessageEntityRecord{Kind: "TYPE_URL", Length: int64(len(link))}
	}
	for _, tc := range []struct {
		body    string
		eventID id.EventID
		entity  sidecar.MessageEntityRecord
	}{
		{"first", "$a", sidecar.MessageEntityRecord{Kind: "TYPE_TEXT_URL", Length: 5, Value: fidelityString(a)}},
		{second, "$b", urlEntity(second)},
		{"in://thread/70/message/11", "$a", urlEntity("in://thread/70/message/11")},
		{"inline://chat/7/message/11", "$root", urlEntity("inline://chat/7/message/11")},
	} {
		want := `<a href="` + b.room.MXID.EventURI(tc.eventID).MatrixToURL() + `">` + tc.body + `</a>`
		if got := render(tc.body, tc.entity); got != want {
			t.Errorf("got %q, want %q", got, want)
		}
	}
	if got := render(a); got != "" {
		t.Errorf("unmarked link = %q", got)
	}
	for _, link := range []string{
		"inline://chat/9/message/11",
		"inline://chat/70/message/99",
		"inline://chat/7/message/0",
		a + "?x", a + "#", a + "/more",
		"inline://user@chat/70/message/11",
		"inline://chat?id=70&message_id=11",
		"inline://chat/70?message_id=11",
	} {
		if got := render(link, urlEntity(link)); got != "" {
			t.Errorf("%s became %q", link, got)
		}
	}

	must(db.UserLogin.Insert(ctx, &database.UserLogin{ID: "43", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{}}))
	login, err := b.room.Bridge.GetExistingUserLoginByID(ctx, "43")
	must(err)
	t.Cleanup(login.BridgeState.Destroy)
	client := &InlineClient{UserLogin: login, AccountID: "43", Sidecar: b.Sidecar}
	login.Client = client
	key := client.portalKeyForChat(7)
	must(db.Portal.Insert(ctx, &database.Portal{PortalKey: key, MXID: "!second:example.org", Metadata: &PortalMetadata{}}))
	room, err := b.room.Bridge.GetExistingPortalByKey(ctx, key)
	must(err)
	if got := resolve("https://matrix.to/#/!second:example.org"); got != "" {
		t.Errorf("resolved another login's room to %s", got)
	}
	const link = "https://matrix.to/#/!second:example.org/$a"
	if got := client.matrixMessageLinkResolver(ctx, room)(link); got != "" {
		t.Errorf("second login resolved %s to %s", link, got)
	}
}

func TestThreadRoomInheritsTheParentsMute(t *testing.T) {
	none, all, mentions := "none", "all", "mentions"
	child := sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7)}
	muted := child
	muted.NotificationMode = &none
	loud := child
	loud.NotificationMode = &all
	channel := loud
	channel.SpaceID = int64Ptr(3)
	nested := child
	nested.ParentChatID = int64Ptr(60)
	for _, tc := range []struct {
		name   string
		dialog sidecar.DialogRecord
		parent sidecar.DialogRecord
		want   bool
	}{
		// The fixture caches chat 7 without a setting, behind the adapter.
		{"muted parent, subthread", child, sidecar.DialogRecord{NotificationMode: &none}, true},
		{"stored all, cached without setting", child, sidecar.DialogRecord{NotificationMode: &none}, false},
		{"stored all, cached none", muted, sidecar.DialogRecord{NotificationMode: &none}, false},
		{"stored grandparent", nested, sidecar.DialogRecord{ParentChatID: int64Ptr(8)}, true},
		{"nearer mentions", nested, sidecar.DialogRecord{ParentChatID: int64Ptr(8), NotificationMode: &mentions}, false},
		{"unopened parent", nested, sidecar.DialogRecord{}, false},
		{"saved subthread", nested, sidecar.DialogRecord{}, true},
		{"only ID", sidecar.DialogRecord{ChatID: 70}, sidecar.DialogRecord{NotificationMode: &none}, true},
		{"cycle", nested, sidecar.DialogRecord{ParentChatID: int64Ptr(70)}, false},
		{"only ID, channel default", sidecar.DialogRecord{ChatID: 70}, sidecar.DialogRecord{}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			b := newThreadBridge(t)
			b.inline.dialogs[8] = sidecar.DialogRecord{ChatID: 8, StructureKnown: true, NotificationMode: &none}
			parent := tc.parent
			parent.ChatID, parent.StructureKnown = 7, true
			if tc.dialog.ParentChatID != nil {
				parent.ChatID = *tc.dialog.ParentChatID
			}
			switch tc.name {
			case "unopened parent":
				b.inline.anchors[60] = sidecar.ReplyThreadAnchor{ChatID: 60, ParentChatID: 8, ParentMessageID: 9}
			case "saved subthread":
				portal, err := b.UserLogin.Bridge.GetPortalByKey(ctx, b.portalKeyForChat(60))
				mustNoError(t)(err)
				b.updateChildContext(ctx, portal, sidecar.DialogRecord{ChatID: 60, StructureKnown: true, ParentChatID: int64Ptr(8)})
				mustNoError(t)(portal.Save(ctx))
			default:
				b.inline.dialogs[parent.ChatID] = parent
			}
			b.rememberDialog(tc.dialog)
			if tc.name == "cycle" {
				b.inline.dialogs[70] = tc.dialog
			} else if tc.name == "stored all, cached without setting" || tc.name == "stored all, cached none" {
				b.inline.dialogs[70] = loud
			}
			if !tc.dialog.StructureKnown {
				b.inline.dialogs[70] = child
				if tc.name == "only ID, channel default" {
					b.muteChannelsByDefault = true
					b.inline.dialogs[70] = channel
				}
			}
			info, err := b.guardedChatInfo(b.chatInfoForDialog(ctx, tc.dialog, nil))(ctx, optionsTestPortal("70", ""))
			mustNoError(t)(err)
			if got := info.UserLocal != nil && info.UserLocal.MutedUntil != nil; got != tc.want {
				t.Errorf("starts muted = %v, want %v", got, tc.want)
			}
			for _, path := range b.inline.takeCalls() {
				if path != "/rpc/state/chat" {
					t.Errorf("unexpected call %s", path)
				}
			}
		})
	}
}

func TestThreadMutePerLogin(t *testing.T) {
	ctx, must := t.Context(), mustNoError(t)
	b := newThreadBridge(t)
	br := b.UserLogin.Bridge
	must(br.DB.UserLogin.Insert(ctx, &database.UserLogin{ID: "43", UserMXID: b.UserLogin.UserMXID, Metadata: &UserLoginMetadata{}}))
	login, err := br.GetExistingUserLoginByID(ctx, "43")
	must(err)
	t.Cleanup(login.BridgeState.Destroy)
	inline := &fakeInline{t: t, dialogs: map[int64]sidecar.DialogRecord{7: {ChatID: 7, NotificationMode: stringPtr("all")}}}
	server := httptest.NewServer(inline)
	t.Cleanup(server.Close)
	other := &InlineClient{UserLogin: login, AccountID: "43", Sidecar: sidecar.NewClient(server.URL)}

	b.inline.dialogs[7] = sidecar.DialogRecord{ChatID: 7, NotificationMode: stringPtr("none")}
	child := sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(60)}
	for _, ic := range []*InlineClient{b.InlineClient, other} {
		must(br.DB.Portal.Insert(ctx, &database.Portal{PortalKey: ic.portalKeyForChat(60), Metadata: &PortalMetadata{InlineParentChatID: int64Ptr(7)}}))
		ic.rememberDialog(child)
		info, err := ic.chatInfoForPortal(ctx, optionsTestPortal("70", ""), ic.chatInfoForDialog(ctx, child, nil))
		must(err)
		if muted := info.UserLocal != nil && info.UserLocal.MutedUntil != nil; muted != (ic == b.InlineClient) {
			t.Errorf("login %s starts muted = %v", ic.AccountID, muted)
		}
	}
}

func TestThreadMuteReadFailure(t *testing.T) {
	for _, path := range []string{"guarded", "GetChatInfo", "cached fallback"} {
		t.Run(path, func(t *testing.T) {
			b := newThreadBridge(t)
			child := sidecar.DialogRecord{ChatID: 70, StructureKnown: true, ParentChatID: int64Ptr(7)}
			b.rememberDialog(child)
			b.inline.dialogs[7] = sidecar.DialogRecord{ChatID: 7, StructureKnown: true, NotificationMode: stringPtr("none")}
			b.inline.failChat = 7

			get := b.GetChatInfo
			if path == "guarded" {
				get = b.guardedChatInfo(b.chatInfoForDialog(t.Context(), child, nil))
			}
			portal := optionsTestPortal("70", "")
			if info, err := get(t.Context(), portal); err == nil || info != nil {
				t.Fatalf("failed parent read returned info=%v, err=%v", info, err)
			}
			info, err := get(t.Context(), portal)
			mustNoError(t)(err)
			if info.UserLocal == nil || info.UserLocal.MutedUntil == nil {
				t.Fatal("retry lost the inherited mute")
			}
		})
	}
}

func TestInheritedMuteIsNotReappliedOnResync(t *testing.T) {
	ic := newThreadBridge(t)
	ic.inline.dialogs[7] = sidecar.DialogRecord{ChatID: 7, StructureKnown: true, NotificationMode: stringPtr("none")}
	child := sidecar.DialogRecord{ChatID: 8, StructureKnown: true, ParentChatID: int64Ptr(7)}
	ic.rememberDialog(child)
	portal := optionsTestPortal("8", "")
	roomInfo := func() *bridgev2.ChatInfo {
		info, err := ic.chatInfoForPortal(t.Context(), portal, ic.chatInfoForDialog(t.Context(), child, nil))
		mustNoError(t)(err)
		return info
	}
	if created := roomInfo(); created.UserLocal == nil || created.UserLocal.MutedUntil == nil {
		t.Fatal("room did not inherit the mute")
	}
	portal.MXID = "!room:example.org"
	mustNoError(t)(ic.HandleMute(t.Context(), &bridgev2.MatrixMute{MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
		Portal: portal, Content: &event.BeeperMuteEventContent{MutedUntil: -1},
	}}))
	if got := ic.inline.notifications; len(got) != 0 {
		t.Fatalf("creation echo reached Inline: %v", got)
	}
	ic.inline.takeCalls()
	if synced := roomInfo(); synced.UserLocal != nil && synced.UserLocal.MutedUntil != nil {
		t.Fatal("resync muted the room again")
	}
	if calls := ic.inline.takeCalls(); len(calls) != 0 {
		t.Errorf("resync looked up ancestors: %v", calls)
	}
}

func TestFirstHistoryWindowCannotSkipDeletedPrefix(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	dialog := sidecar.DialogRecord{ChatID: 7, StructureKnown: true, LastMessageID: int64Ptr(111)}
	b.inline.messages[7] = []sidecar.MessageRecord{textMessage(7, 111, 2000)}
	b.history = nil
	// Reset the pre-seeded fixture checkpoint too.
	meta := portalIdentityMetadata(b.room)
	meta.HistoryCheckpoint = 0
	mustNoError(t)(b.room.Save(ctx))
	mustNoError(t)(b.syncRecentHistory(ctx, dialog))
	if got := b.historyCheckpoint(7); got != startupHistoryLimit {
		t.Fatalf("advanced through unseen history to %d", got)
	}
	mustNoError(t)(b.syncRecentHistory(ctx, dialog))
	if events := b.matrix.out.take(); len(events) != 1 || events[0].message.Body != "7/111" || b.historyCheckpoint(7) != 111 {
		t.Fatalf("first surviving message lost: %+v", events)
	}
}

// A clear can be followed by a late Matrix reply before Inline publishes
// ChatUpserted for the surviving, now unanchored conversation.
func TestDeletedRootCannotRouteUsingASurvivingReply(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	msg := b.matrixReply("$late", nil)
	b.handle(sidecar.ClientEvent{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 7, BeforeDate: int64Ptr(1000)}})
	msg.ThreadRoot = &database.Message{ID: "70/71", Room: b.room.PortalKey, ThreadRoot: "7/11", MXID: "$sent1"}
	if _, err := b.HandleMatrixMessage(t.Context(), msg); err == nil || len(b.inline.sends) > 0 || b.inline.creates > 0 {
		t.Fatalf("surviving reply authorized a send, %d sends, %d creates, error %v", len(b.inline.sends), b.inline.creates, err)
	}
}

func TestThreadBackfillRejectsAnotherPortalAndStaleRoute(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(1, 1000)
	mustNoError(t)(b.rememberReplyThread(t.Context(), b.inline.anchors[70]))
	for _, key := range []networkid.PortalKey{{ID: "8", Receiver: "42"}, {ID: "7", Receiver: "43"}, b.room.PortalKey} {
		if key == b.room.PortalKey {
			mustNoError(t)(b.recordChatRemoval(t.Context(), &sidecar.ChatIDEvent{ChatID: 70}, true))
		}
		p := &bridgev2.Portal{Portal: &database.Portal{PortalKey: key}}
		resp, err := b.FetchMessages(t.Context(), bridgev2.FetchMessagesParams{Portal: p, Forward: true, ThreadRoot: "7/11", Count: 10})
		if len(b.inline.historyCalls) != 0 || (err == nil && resp != nil && len(resp.Messages) > 0) {
			t.Errorf("%v fetched child history out of scope", key)
		}
	}
}

func TestUnconfirmedMainMessageKeepsOriginalEvent(t *testing.T) {
	for _, order := range []string{"history first", "echo first", "completion first", "delayed echo"} {
		t.Run(order, func(t *testing.T) {
			b := newThreadBridge(t)
			ctx := t.Context()
			b.inline.sendState = sidecar.TransactionSent
			send := b.matrixReply("$mine", nil)
			send.ThreadRoot = nil
			send.Content.RelatesTo = nil
			response, err := b.HandleMatrixMessage(ctx, send)
			if err != nil || !response.Pending {
				t.Fatalf("send: %v", err)
			}
			mine := textMessage(7, 12, 2000)
			mine.Content.Text = send.Content.Body
			mine.IsOutgoing = true
			mine.SenderID = 42
			echo := mine
			echo.Transaction = &sidecar.TransactionIdentity{TransactionID: "txn1", FinalMessageID: int64Ptr(12)}
			completed := sidecar.ClientEvent{Type: "TransactionChanged", TransactionChanged: &sidecar.TransactionEvent{Identity: *echo.Transaction, State: string(sidecar.TransactionCompleted)}}
			if order == "echo first" {
				b.stored(echo)
			}
			if order == "completion first" {
				b.handle(completed)
			}
			b.inline.messages[7] = []sidecar.MessageRecord{mine}
			dialog := sidecar.DialogRecord{ChatID: 7, LastMessageID: int64Ptr(12), StructureKnown: true}
			if err := b.syncRecentHistory(ctx, dialog); err != nil {
				t.Fatal(err)
			}
			if order == "delayed echo" {
				b.handle(completed)
				b.stored(mine)
			}
			if seen := b.matrix.out.take(); len(seen) != 0 {
				t.Errorf("history copied the Matrix send %d times", len(seen))
			}
			if order == "history first" && b.historyCheckpoint(7) >= 12 {
				t.Error("checkpoint advanced over a pending echo")
			}
			if order != "echo first" {
				b.stored(echo)
			}
			if order == "history first" || order == "echo first" {
				b.handle(completed)
			}
			if err := b.syncRecentHistory(ctx, dialog); err != nil {
				t.Fatal(err)
			}
			if events := b.matrix.out.take(); len(events) != 0 {
				t.Errorf("received %d additional events", len(events))
			}
			saved, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, "42", makeMessageID(7, 12))
			if err != nil || saved == nil || saved.MXID != "$mine" || saved.ThreadRoot != "" || b.historyCheckpoint(7) != 12 {
				var id id.EventID
				if saved != nil {
					id = saved.MXID
				}
				t.Fatalf("mapped to %q with checkpoint %d (err %v)", id, b.historyCheckpoint(7), err)
			}
		})
	}
}

func TestPendingSendsWithSameTextAndOnlyAnIDConfirmation(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	b.inline.sendState = sidecar.TransactionAcked
	for _, eventID := range []id.EventID{"$a", "$b"} {
		msg := b.matrixReply(eventID, nil)
		msg.ThreadRoot, msg.Content.RelatesTo = nil, nil
		resp, err := b.HandleMatrixMessage(ctx, msg)
		if err != nil || !resp.Pending {
			t.Fatalf("send: %v", err)
		}
	}
	// A native client used the same text at the same time. Someone else
	// also sent an incoming message on this history page.
	for i := int64(12); i <= 15; i++ {
		msg := textMessage(7, i, 2000)
		if i != 13 {
			msg.IsOutgoing, msg.SenderID, msg.Content.Text = true, 42, "from Matrix"
		}
		b.inline.messages[7] = append(b.inline.messages[7], msg)
	}
	dialog := sidecar.DialogRecord{ChatID: 7, LastMessageID: int64Ptr(15), StructureKnown: true}
	if page, err := b.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: b.room, Forward: true, Count: 10}); err == nil || page != nil {
		t.Fatal("batch backfill advanced through an unconfirmed send")
	}
	mustNoError(t)(b.syncRecentHistory(ctx, dialog))
	if events := b.matrix.out.take(); len(events) != 1 || events[0].message.Body != "7/13" || b.historyCheckpoint(7) >= 12 {
		t.Fatalf("expected only the incoming message, got %+v and checkpoint %d", events, b.historyCheckpoint(7))
	}
	for i, n := range []int64{14, 12} {
		// Retry outcomes can have only the transaction and ID. Confirm
		// in an order unrelated to the two Matrix timestamps.
		txn := sidecar.TransactionIdentity{TransactionID: fmt.Sprintf("txn%d", i+1), FinalMessageID: &n}
		b.handle(sidecar.ClientEvent{Type: "TransactionChanged", TransactionChanged: &sidecar.TransactionEvent{Identity: txn, State: string(sidecar.TransactionCompleted)}})
		b.handle(sidecar.ClientEvent{Type: "MessageUpserted", MessageUpserted: &sidecar.MessageIDEvent{ChatID: 7, MessageID: n}})
		stored, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, "42", makeMessageID(7, n))
		if err != nil || stored == nil || stored.MXID != []id.EventID{"$a", "$b"}[i] {
			t.Fatalf("wrong event for %d: %+v, %v", n, stored, err)
		}
	}
	mustNoError(t)(b.syncRecentHistory(ctx, dialog))
	if events := b.matrix.out.take(); len(events) != 1 || events[0].message.Body != "from Matrix" || b.historyCheckpoint(7) != 15 {
		t.Fatalf("native client message missing or duplicate send, got %+v and checkpoint %d", events, b.historyCheckpoint(7))
	}
	if page, err := b.FetchMessages(ctx, bridgev2.FetchMessagesParams{Portal: b.room, Forward: true, Count: 10}); err != nil || len(page.Messages) != 0 {
		t.Fatalf("backfill repeated confirmed messages: %+v / %v", page, err)
	}
}

func TestPendingSendDoesNotBlockAnotherPlaceOrFailedSend(t *testing.T) {
	for _, thread := range []bool{false, true} {
		b := newThreadBridge(t)
		b.inline.sendState = sidecar.TransactionSent
		send := b.matrixReply("$pending", nil)
		if !thread {
			send.ThreadRoot, send.Content.RelatesTo = nil, nil
		}
		_, err := b.HandleMatrixMessage(t.Context(), send)
		mustNoError(t)(err)
		main := chatPlace{key: b.room.PortalKey}
		reply := chatPlace{key: b.room.PortalKey, threadRoot: makeMessageID(7, 11)}
		mine := textMessage(7, 12, 2000)
		mine.IsOutgoing = true
		child := textMessage(70, 1, 2000)
		child.IsOutgoing = true
		_, mainPending := b.pendingEcho(main, mine)
		_, replyPending := b.pendingEcho(reply, child)
		if mainPending == thread || replyPending != thread {
			t.Fatalf("thread=%t: main pending %t, reply pending %t", thread, mainPending, replyPending)
		}
		if _, pending := b.pendingEcho(main, child); pending {
			t.Fatal("blocked a different chat")
		}
		if _, pending := b.pendingEcho(reply, mine); pending {
			t.Fatal("blocked a different root")
		}
		b.handle(sidecar.ClientEvent{Type: "TransactionChanged", TransactionChanged: &sidecar.TransactionEvent{
			Identity: sidecar.TransactionIdentity{TransactionID: "txn1"}, State: string(sidecar.TransactionFailed)}})
		_, mainPending = b.pendingEcho(main, mine)
		_, replyPending = b.pendingEcho(reply, child)
		if mainPending || replyPending {
			t.Fatal("failed transaction kept history pending")
		}
	}
}

func TestTaggedMainRoomEventCannotConsumeThreadConfirmation(t *testing.T) {
	b := newThreadBridge(t)
	b.inline.sendState = sidecar.TransactionSent
	send := b.matrixReply("$pending", nil)
	_, err := b.HandleMatrixMessage(t.Context(), send)
	mustNoError(t)(err)
	wrong := textMessage(7, 12, 2000)
	wrong.IsOutgoing = true
	wrong.Transaction = &sidecar.TransactionIdentity{TransactionID: "txn1"}
	b.stored(wrong)
	if events := b.matrix.out.take(); len(events) != 1 || events[0].message.Body != "7/12" {
		t.Errorf("wrong chat took the pending event, got %d room messages", len(events))
	}
	echo := b.reply(71, 2001)
	echo.Content.Text, echo.IsOutgoing, echo.Transaction = send.Content.Body, true, wrong.Transaction
	b.stored(echo)
	b.wantReplies()
	row, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", makeMessageID(70, 71))
	if err != nil || row == nil || row.MXID != "$pending" || row.ThreadRoot != makeMessageID(7, 11) {
		t.Fatalf("reply lost its link to the original event, %v", err)
	}
}

func TestFirstThreadSendWithIDOnlyConfirmation(t *testing.T) {
	b := newThreadBridge(t)
	b.inline.sendState = sidecar.TransactionSent
	send := b.matrixReply("$pending", nil)
	_, err := b.HandleMatrixMessage(t.Context(), send)
	mustNoError(t)(err)
	b.reply(71, 2000)
	b.inline.messages[70][0].IsOutgoing = true
	b.inline.messages[70][0].Content.Text = send.Content.Body
	txn := sidecar.TransactionIdentity{TransactionID: "txn1", FinalMessageID: int64Ptr(71)}
	b.handle(sidecar.ClientEvent{Type: "TransactionChanged", TransactionChanged: &sidecar.TransactionEvent{Identity: txn, State: string(sidecar.TransactionCompleted)}})
	b.handle(sidecar.ClientEvent{Type: "MessageUpserted", MessageUpserted: &sidecar.MessageIDEvent{ChatID: 70, MessageID: 71}})
	b.wantReplies()
	row, err := b.UserLogin.Bridge.DB.Message.GetFirstPartByID(t.Context(), "42", makeMessageID(70, 71))
	if err != nil || row == nil || row.MXID != "$pending" || row.ThreadRoot != makeMessageID(7, 11) {
		t.Fatalf("reply lost its link to the original event, %v", err)
	}
}

func TestRefusedThreadDoesNotStarveOtherThreads(t *testing.T) {
	b := newRefusalBridge(t, event.MembershipJoin)
	ctx, must, db := t.Context(), mustNoError(t), b.UserLogin.Bridge.DB
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true}
	b.inline.dialogs[8], b.dialogs[8] = dialog, dialog
	key := b.portalKeyForChat(8)
	must(db.Portal.Insert(ctx, &database.Portal{PortalKey: key, MXID: "!other:example.org", Metadata: &PortalMetadata{}}))
	must(db.Message.Insert(ctx, &database.Message{ID: makeMessageID(8, 11), Room: key, SenderID: "7", MXID: "$other", Timestamp: time.Unix(100, 0)}))
	b.inline.anchors[80] = sidecar.ReplyThreadAnchor{ChatID: 80, ParentChatID: 8, ParentMessageID: 11}
	b.inline.messages[80] = []sidecar.MessageRecord{textMessage(80, 1, 500)}
	b.markThread(80, makeMessageID(8, 11))
	// The first page holds one reply, so this many take every page of a pass.
	b.replies((threadCatchupPages-2)*threadHistoryPage + 2)

	for range 3 {
		// A new refused reply rewinds the thread and queues it again.
		must(b.resetThreadCheckpoint(ctx, 70))
		b.markThread(70, makeMessageID(7, 11))
		must(b.drainReplyThreads(ctx))
	}
	select {
	case body := <-b.sent:
		if body != "80/1" {
			t.Fatalf("sent %q, want 80/1", body)
		}
	default:
		t.Fatal("the other room's thread never caught up")
	}
}
