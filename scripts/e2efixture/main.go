package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const (
	accountID      int64 = 16000
	peerUserID     int64 = 16001
	groupUserID    int64 = 16002
	dmChatID       int64 = 101
	groupChatID    int64 = 202
	threadChatIDs  int64 = 1_000_000
	fixtureVersion       = "fixture"
)

type fixtureServer struct {
	mu            sync.Mutex
	statePath     string
	loggedIn      bool
	nextMessageID int64
	dialogs       []sidecar.DialogRecord
	history       map[int64][]sidecar.MessageRecord
	users         []sidecar.UserRecord
	sent          []sentText
	reads         []sidecar.ReadRequest
	pins          map[int64][]int64
	threads       map[int64]fixtureThread
	clients       map[*websocket.Conn]struct{}
	sequence      uint64
	generation    string
	events        []fixtureEvent
}

type fixtureEvent struct {
	sequence uint64
	payload  []byte
}

// fixtureThread is a reply thread. Like Inline, the fixture only lists one the
// account has opened, and opens it when the account creates it or sends to it.
type fixtureThread struct {
	anchor sidecar.ReplyThreadAnchor
	opened bool
}

type storedState struct {
	LoggedIn      bool  `json:"logged_in"`
	NextMessageID int64 `json:"next_message_id"`
}

type sentText struct {
	ChatID           int64  `json:"chat_id"`
	Text             string `json:"text"`
	MessageID        int64  `json:"message_id"`
	ReplyToMessageID *int64 `json:"reply_to_message_id,omitempty"`
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		log.Fatal(err)
	}
}

func run(args []string) error {
	fs := flag.NewFlagSet("e2efixture", flag.ContinueOnError)
	bind := fs.String("bind", "127.0.0.1:29342", "HTTP bind address")
	statePath := fs.String("state", "", "fixture state file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*statePath) == "" {
		return errors.New("--state is required")
	}

	srv := newFixtureServer(*statePath)
	if err := srv.loadState(); err != nil {
		return err
	}
	mux := http.NewServeMux()
	srv.register(mux)
	log.Printf("fixture sidecar listening on %s", *bind)
	return http.ListenAndServe(*bind, mux)
}

func newFixtureServer(statePath string) *fixtureServer {
	dmTitle := "Ada Fixture"
	groupTitle := "Fixture Team"
	dmLast := int64(5001)
	groupLast := int64(6001)
	return &fixtureServer{
		statePath:     statePath,
		generation:    rand.Text(),
		nextMessageID: 7000,
		pins:          make(map[int64][]int64),
		users: []sidecar.UserRecord{
			{UserID: accountID, DisplayName: stringPtr("Fixture Self"), Username: stringPtr("fixture_self")},
			{UserID: peerUserID, DisplayName: stringPtr("Ada Fixture"), Username: stringPtr("ada_fixture")},
			{UserID: groupUserID, DisplayName: stringPtr("Lin Fixture"), Username: stringPtr("lin_fixture")},
		},
		dialogs: []sidecar.DialogRecord{
			{ChatID: dmChatID, Kind: sidecar.ConversationDirectMessage, StructureKnown: true, PeerUserID: int64Ptr(peerUserID), Title: &dmTitle, LastMessageID: &dmLast},
			{ChatID: groupChatID, Kind: sidecar.ConversationChat, StructureKnown: true, Archived: new(false), Pinned: new(false), Title: &groupTitle, LastMessageID: &groupLast},
		},
		history: map[int64][]sidecar.MessageRecord{
			dmChatID: {{
				ChatID:    dmChatID,
				MessageID: dmLast,
				SenderID:  peerUserID,
				Timestamp: time.Now().Add(-2 * time.Minute).Unix(),
				Content:   sidecar.MessageContent{Type: "text", Text: "fixture dm hello"},
			}},
			groupChatID: {{
				ChatID:    groupChatID,
				MessageID: groupLast,
				SenderID:  groupUserID,
				Timestamp: time.Now().Add(-1 * time.Minute).Unix(),
				Content:   sidecar.MessageContent{Type: "text", Text: "fixture group hello"},
			}},
		},
		threads: make(map[int64]fixtureThread),
		clients: make(map[*websocket.Conn]struct{}),
	}
}

func (srv *fixtureServer) register(mux *http.ServeMux) {
	mux.HandleFunc("/health", srv.handleHealth)
	mux.HandleFunc("/status", srv.handleStatus)
	mux.HandleFunc("/rpc/resume", srv.handleResume)
	mux.HandleFunc("/rpc/connect", srv.handleConnect)
	mux.HandleFunc("/rpc/logout", srv.handleLogout)
	mux.HandleFunc("/rpc/auth/start", srv.handleAuthStart)
	mux.HandleFunc("/rpc/auth/verify", srv.handleAuthVerify)
	mux.HandleFunc("/rpc/dialogs", srv.handleDialogs)
	mux.HandleFunc("/rpc/state/dialogs", srv.handleDialogs)
	mux.HandleFunc("/rpc/history", srv.handleHistory)
	mux.HandleFunc("/rpc/state/chat/history", srv.handleHistory)
	mux.HandleFunc("/rpc/state/account", srv.handleAccountState)
	mux.HandleFunc("/rpc/state/account/refresh", srv.handleAccountState)
	mux.HandleFunc("/rpc/state/chat", srv.handleChatState)
	mux.HandleFunc("/rpc/chat/participants", srv.handleParticipants)
	mux.HandleFunc("/rpc/chat/participants/add", srv.handleEmpty)
	mux.HandleFunc("/rpc/chat/participants/remove", srv.handleEmpty)
	mux.HandleFunc("/rpc/chat/info", srv.handleEmpty)
	mux.HandleFunc("/rpc/chat/delete", srv.handleEmpty)
	mux.HandleFunc("/rpc/send", srv.handleSend)
	mux.HandleFunc("/rpc/chat/create-reply-thread", srv.handleCreateReplyThread)
	mux.HandleFunc("/rpc/chats/summaries", srv.handleChatSummaries)
	mux.HandleFunc("/rpc/pin", srv.handlePin)
	mux.HandleFunc("/rpc/chat/pins", func(w http.ResponseWriter, r *http.Request) {
		var req sidecar.ChatStateRequest
		if decodeRequest(w, r, &req) && srv.requireLogin(w) {
			srv.mu.Lock()
			ids := append([]int64{}, srv.pins[req.ChatID]...)
			srv.mu.Unlock()
			srv.writeResult(w, "chat_pins", ids)
		}
	})
	mux.HandleFunc("/rpc/chat/reply-thread-anchor", srv.handleReplyThreadAnchor)
	mux.HandleFunc("/rpc/read", srv.handleRead)
	mux.HandleFunc("/rpc/marked-unread", srv.handleEmpty)
	mux.HandleFunc("/rpc/dialog/notifications", srv.handleEmpty)
	mux.HandleFunc("/rpc/typing", srv.handleEmpty)
	mux.HandleFunc("/rpc/events/ack", srv.handleEventAck)
	mux.HandleFunc("/ws/events", srv.handleEvents)
	mux.HandleFunc("/fixture/sent", srv.handleFixtureSent)
	mux.HandleFunc("/fixture/status", srv.handleFixtureStatus)
	mux.HandleFunc("/fixture/push-message", srv.handleFixturePushMessage)
	mux.HandleFunc("GET /fixture/file", func(w http.ResponseWriter, _ *http.Request) {
		// A tiny payload makes a missed preflight check visible as an
		// unexpected successful upload, without transferring a large file.
		_, _ = w.Write([]byte("fixture"))
	})
	mux.HandleFunc("/fixture/delete-message", srv.handleFixtureDeleteMessage)
}

func (srv *fixtureServer) handleHealth(w http.ResponseWriter, r *http.Request) {
	srv.writeJSON(w, sidecar.Health{
		OK:              true,
		Protocol:        srv.protocol(),
		Status:          srv.status().Status,
		EventGeneration: srv.generation,
	})
}

func (srv *fixtureServer) handleStatus(w http.ResponseWriter, r *http.Request) {
	srv.writeResult(w, "status", srv.status())
}

func (srv *fixtureServer) handleResume(w http.ResponseWriter, r *http.Request) {
	srv.writeResult(w, "status", srv.status())
}

func (srv *fixtureServer) handleConnect(w http.ResponseWriter, r *http.Request) {
	srv.mu.Lock()
	srv.loggedIn = true
	srv.mu.Unlock()
	if err := srv.saveState(); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeResult(w, "status", srv.status())
}

func (srv *fixtureServer) handleLogout(w http.ResponseWriter, r *http.Request) {
	srv.mu.Lock()
	srv.loggedIn = false
	srv.mu.Unlock()
	_ = srv.saveState()
	srv.writeResult(w, "empty", struct{}{})
}

func (srv *fixtureServer) handleAuthStart(w http.ResponseWriter, r *http.Request) {
	var req sidecar.AuthStartRequest
	if !decodeRequest(w, r, &req) {
		return
	}
	if req.Contact == "" {
		srv.writeSidecarError(w, "Auth", "contact is required")
		return
	}
	srv.writeResult(w, "auth_start", sidecar.AuthStartResult{
		ExistingUser:   true,
		ChallengeToken: "fixture-challenge",
	})
}

func (srv *fixtureServer) handleAuthVerify(w http.ResponseWriter, r *http.Request) {
	var req sidecar.AuthVerifyRequest
	if !decodeRequest(w, r, &req) {
		return
	}
	if strings.TrimSpace(req.Code) == "" {
		srv.writeSidecarError(w, "Auth", "verification code is required")
		return
	}
	srv.mu.Lock()
	srv.loggedIn = true
	srv.mu.Unlock()
	if err := srv.saveState(); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeResult(w, "auth_verify", sidecar.AuthVerifyResult{
		UserID:           accountID,
		AccountNamespace: strconv.FormatInt(accountID, 10),
		Status:           srv.status(),
	})
}

func (srv *fixtureServer) handleDialogs(w http.ResponseWriter, r *http.Request) {
	var req sidecar.DialogsRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	srv.mu.Lock()
	dialogs := append([]sidecar.DialogRecord(nil), srv.dialogs...)
	srv.mu.Unlock()
	limit := len(dialogs)
	if req.Limit != nil && int(*req.Limit) < limit {
		limit = int(*req.Limit)
	}
	srv.writeResult(w, "dialogs", sidecar.DialogsPage{
		Dialogs: dialogs[:limit],
		Users:   append([]sidecar.UserRecord(nil), srv.users...),
	})
}

func (srv *fixtureServer) handleAccountState(w http.ResponseWriter, r *http.Request) {
	if !srv.requireLogin(w) {
		return
	}
	srv.writeResult(w, "account_state", sidecar.AccountStateSnapshot{SpacesComplete: true})
}

func (srv *fixtureServer) handleChatState(w http.ResponseWriter, r *http.Request) {
	var req sidecar.ChatStateRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	srv.mu.Lock()
	var dialog *sidecar.DialogRecord
	for _, item := range srv.dialogs {
		if item.ChatID == req.ChatID {
			copy := item
			dialog = &copy
			break
		}
	}
	if _, ok := srv.threads[req.ChatID]; ok && dialog == nil {
		// All Inline's client knows about a thread the account never opened.
		dialog = &sidecar.DialogRecord{ChatID: req.ChatID, Kind: sidecar.ConversationChat}
	}
	srv.mu.Unlock()
	if dialog == nil {
		srv.writeSidecarError(w, "NotFound", "fixture chat not found")
		return
	}
	srv.writeResult(w, "chat_state", sidecar.ChatStateSnapshot{ChatID: req.ChatID, Dialog: dialog})
}

func (srv *fixtureServer) handleHistory(w http.ResponseWriter, r *http.Request) {
	var req sidecar.HistoryRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	if r.URL.Path == "/rpc/history" && ((req.AfterMessageID != nil && *req.AfterMessageID <= 0) || (req.BeforeMessageID != nil && *req.BeforeMessageID <= 0)) {
		srv.writeSidecarError(w, "InvalidInput", "history IDs must be positive")
		return
	}
	srv.mu.Lock()
	messages := append([]sidecar.MessageRecord(nil), srv.history[req.ChatID]...)
	srv.mu.Unlock()
	messages = filterHistory(messages, req.BeforeMessageID, req.AfterMessageID)
	hasMore := false
	if req.Limit != nil && int(*req.Limit) < len(messages) {
		hasMore = true
		if req.AfterMessageID != nil {
			messages = messages[:int(*req.Limit)]
		} else {
			messages = messages[len(messages)-int(*req.Limit):]
		}
	}
	srv.writeResult(w, "history", sidecar.HistoryPage{
		Messages: messages,
		HasMore:  hasMore,
		Users:    append([]sidecar.UserRecord(nil), srv.users...),
	})
}

func (srv *fixtureServer) handleParticipants(w http.ResponseWriter, r *http.Request) {
	var req sidecar.ChatParticipantsRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	participants := []sidecar.ChatParticipantRecord{{UserID: accountID}}
	if req.ChatID == groupChatID {
		participants = append(participants, sidecar.ChatParticipantRecord{UserID: peerUserID}, sidecar.ChatParticipantRecord{UserID: groupUserID})
	} else if req.ChatID == dmChatID {
		participants = append(participants, sidecar.ChatParticipantRecord{UserID: peerUserID})
	}
	srv.writeResult(w, "chat_participants", sidecar.ChatParticipantsPage{
		Participants: participants,
		Users:        append([]sidecar.UserRecord(nil), srv.users...),
	})
}

func (srv *fixtureServer) handleSend(w http.ResponseWriter, r *http.Request) {
	var req sidecar.SendTextRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	chatID := req.Peer.ChatID
	if chatID == 0 {
		chatID = dmChatID
	}
	srv.mu.Lock()
	srv.nextMessageID++
	messageID := srv.nextMessageID
	record := sidecar.MessageRecord{
		ChatID:     chatID,
		MessageID:  messageID,
		SenderID:   accountID,
		Timestamp:  time.Now().Unix(),
		IsOutgoing: true,
		Content:    sidecar.MessageContent{Type: "text", Text: req.Text},

		ReplyToMessageID: req.ReplyToMessageID,
		Transaction: &sidecar.TransactionIdentity{
			TransactionID:  fmt.Sprintf("fixture-%d", messageID),
			ExternalID:     req.ExternalID,
			RandomID:       messageID,
			FinalMessageID: &messageID,
		},
	}
	srv.history[chatID] = append(srv.history[chatID], record)
	srv.sent = append(srv.sent, sentText{ChatID: chatID, Text: req.Text, MessageID: messageID, ReplyToMessageID: req.ReplyToMessageID})
	opened := srv.openThreadLocked(chatID)
	srv.setLastMessageIDLocked(chatID, messageID)
	original := srv.threadOriginalLocked(chatID)
	srv.mu.Unlock()
	_ = srv.saveState()
	if err := srv.broadcastThread(chatID, opened, original); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeResult(w, "message", sidecar.MessageMutation{
		MessageID: &messageID,
		State:     sidecar.TransactionCompleted,
		Transaction: sidecar.TransactionIdentity{
			TransactionID:  fmt.Sprintf("fixture-%d", messageID),
			ExternalID:     req.ExternalID,
			RandomID:       messageID,
			FinalMessageID: &messageID,
		},
	})
}

func (srv *fixtureServer) handleCreateReplyThread(w http.ResponseWriter, r *http.Request) {
	var req sidecar.CreateReplyThreadRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	if req.ParentMessageID == nil {
		srv.writeSidecarError(w, "InvalidInput", "parent message is required")
		return
	}
	srv.mu.Lock()
	chatID, ok := srv.threadLocked(req.ParentChatID, *req.ParentMessageID)
	opened := ok && srv.openThreadLocked(chatID)
	srv.mu.Unlock()
	if !ok {
		srv.writeSidecarError(w, "NotFound", "fixture message not found")
		return
	}
	if err := srv.broadcastThread(chatID, opened, nil); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeResult(w, "created_chat", sidecar.CreatedChat{ChatID: chatID, ParentChatID: &req.ParentChatID, ParentMessageID: req.ParentMessageID})
}

func (srv *fixtureServer) handleChatSummaries(w http.ResponseWriter, r *http.Request) {
	var req sidecar.ChatSummariesRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	var page sidecar.ChatSummariesPage
	srv.mu.Lock()
	for id, thread := range srv.threads {
		if history := srv.history[id]; id > req.AfterChatID && len(history) > 0 {
			page.Threads = append(page.Threads, sidecar.ReplyThread{ReplyThreadAnchor: thread.anchor, LastMessageID: history[len(history)-1].MessageID})
		}
	}
	srv.mu.Unlock()
	srv.writeResult(w, "chat_summaries", page)
}

func (srv *fixtureServer) handleReplyThreadAnchor(w http.ResponseWriter, r *http.Request) {
	var req sidecar.ReplyThreadAnchorRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	var result sidecar.ReplyThreadAnchorResult
	srv.mu.Lock()
	if thread, ok := srv.threads[req.ChatID]; ok {
		result.Anchor = &thread.anchor
	}
	srv.mu.Unlock()
	srv.writeResult(w, "reply_thread_anchor", result)
}

func (srv *fixtureServer) handleRead(w http.ResponseWriter, r *http.Request) {
	var req sidecar.ReadRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	srv.mu.Lock()
	srv.reads = append(srv.reads, req)
	srv.mu.Unlock()
	srv.writeResult(w, "empty", struct{}{})
}

func (srv *fixtureServer) handlePin(w http.ResponseWriter, r *http.Request) {
	var req sidecar.PinMessageRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	srv.mu.Lock()
	if !slices.ContainsFunc(srv.history[req.ChatID], func(msg sidecar.MessageRecord) bool { return msg.MessageID == req.MessageID }) {
		srv.mu.Unlock()
		srv.writeSidecarError(w, "NotFound", "fixture message not found")
		return
	}
	ids := slices.DeleteFunc(srv.pins[req.ChatID], func(id int64) bool { return id == req.MessageID })
	if !req.Unpin {
		ids = append([]int64{req.MessageID}, ids...)
	}
	srv.pins[req.ChatID] = ids
	srv.mu.Unlock()
	if err := srv.broadcast(map[string]any{"ChatUpserted": map[string]any{"chat_id": req.ChatID}}); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeResult(w, "empty", struct{}{})
}

func (srv *fixtureServer) handleEmpty(w http.ResponseWriter, r *http.Request) {
	if !srv.requireLogin(w) {
		return
	}
	srv.writeResult(w, "empty", struct{}{})
}

func (srv *fixtureServer) handleEvents(w http.ResponseWriter, r *http.Request) {
	if generation := r.URL.Query().Get("generation"); generation != "" && generation != srv.generation {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusGone)
		srv.writeJSON(w, sidecar.EventReplayUnavailableError{EventGeneration: srv.generation, ResetRequired: true})
		return
	}
	conn, err := websocket.Accept(w, r, nil)
	if err != nil {
		return
	}
	afterSequence, _ := strconv.ParseUint(r.URL.Query().Get("after_sequence"), 10, 64)
	srv.mu.Lock()
	for _, event := range srv.events {
		if event.sequence <= afterSequence {
			continue
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		err := conn.Write(ctx, websocket.MessageText, event.payload)
		cancel()
		if err != nil {
			srv.mu.Unlock()
			return
		}
	}
	srv.clients[conn] = struct{}{}
	srv.mu.Unlock()
	defer func() {
		srv.mu.Lock()
		delete(srv.clients, conn)
		srv.mu.Unlock()
		_ = conn.Close(websocket.StatusNormalClosure, "done")
	}()
	for {
		if _, _, err := conn.Reader(r.Context()); err != nil {
			return
		}
	}
}

func (srv *fixtureServer) handleEventAck(w http.ResponseWriter, r *http.Request) {
	var request sidecar.EventAckRequest
	if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
		srv.writeError(w, err)
		return
	}
	if request.Generation != "" && request.Generation != srv.generation {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusGone)
		srv.writeJSON(w, sidecar.EventReplayUnavailableError{EventGeneration: srv.generation, ResetRequired: true})
		return
	}
	srv.writeJSON(w, sidecar.EventAckResponse{Generation: srv.generation, AcknowledgedSequence: request.Sequence})
}

func (srv *fixtureServer) handleFixtureSent(w http.ResponseWriter, r *http.Request) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	srv.writeJSON(w, map[string]any{"sent_texts": srv.sent, "reads": srv.reads})
}

func (srv *fixtureServer) handleFixtureStatus(w http.ResponseWriter, r *http.Request) {
	srv.mu.Lock()
	defer srv.mu.Unlock()
	srv.writeJSON(w, map[string]any{
		"logged_in":       srv.loggedIn,
		"event_clients":   len(srv.clients),
		"sent_texts":      len(srv.sent),
		"next_message_id": srv.nextMessageID,
	})
}

func (srv *fixtureServer) handleFixturePushMessage(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ChatID    int64  `json:"chat_id"`
		SenderID  int64  `json:"sender_id"`
		MessageID int64  `json:"message_id"`
		Text      string `json:"text"`
		Timestamp int64  `json:"timestamp"`
		// ReplyInThreadTo puts the message in the reply thread of this message
		// in chat_id, which the account doesn't have to have opened.
		ReplyInThreadTo int64 `json:"reply_in_thread_to"`
		// Missed sends only the original message's new reply count. That's all
		// Inline replays of a thread the account never opened.
		Missed bool `json:"missed"`
		// Quiet threads are discoverable only through the chat list.
		Quiet            bool   `json:"quiet"`
		DeclaredFileSize uint64 `json:"declared_file_size"`
	}
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	if req.ChatID == 0 {
		req.ChatID = dmChatID
	}
	if req.SenderID == 0 {
		req.SenderID = peerUserID
	}
	if strings.TrimSpace(req.Text) == "" {
		req.Text = "fixture realtime hello"
	}
	if req.Timestamp == 0 {
		req.Timestamp = time.Now().Unix()
	}

	srv.mu.Lock()
	if req.ReplyInThreadTo != 0 {
		threadID, ok := srv.threadLocked(req.ChatID, req.ReplyInThreadTo)
		if !ok {
			srv.mu.Unlock()
			http.Error(w, "fixture message not found", http.StatusNotFound)
			return
		}
		req.ChatID = threadID
	}
	if req.MessageID == 0 {
		srv.nextMessageID++
		req.MessageID = srv.nextMessageID
	}
	record := sidecar.MessageRecord{
		ChatID:    req.ChatID,
		MessageID: req.MessageID,
		SenderID:  req.SenderID,
		Timestamp: req.Timestamp,
		Content:   sidecar.MessageContent{Type: "text", Text: req.Text},
	}
	if req.DeclaredFileSize > 0 {
		// Derive the file URL from our own listener. Never fetch a URL
		// supplied by the test caller.
		name := "fixture-upload-limit.txt"
		record.Content = sidecar.MessageContent{
			Type: "media", Kind: "document", Caption: &req.Text,
			URL:      fmt.Sprintf("http://%s/fixture/file", r.Context().Value(http.LocalAddrContextKey)),
			FileName: &name, SizeBytes: &req.DeclaredFileSize,
		}
	}
	srv.history[req.ChatID] = append(srv.history[req.ChatID], record)
	srv.setLastMessageIDLocked(req.ChatID, req.MessageID)
	original := srv.threadOriginalLocked(req.ChatID)
	srv.mu.Unlock()
	_ = srv.saveState()

	if !req.Missed && !req.Quiet {
		if err := srv.broadcast(map[string]any{
			"MessageStored": map[string]any{"message": record},
		}); err != nil {
			srv.writeError(w, err)
			return
		}
	}
	if !req.Quiet {
		if err := srv.broadcastThread(req.ChatID, false, original); err != nil {
			srv.writeError(w, err)
			return
		}
	}
	srv.writeJSON(w, map[string]any{"ok": true, "chat_id": req.ChatID, "message_id": req.MessageID})
}

func (srv *fixtureServer) handleFixtureDeleteMessage(w http.ResponseWriter, r *http.Request) {
	var req sidecar.DeleteMessageRequest
	if !decodeRequest(w, r, &req) || !srv.requireLogin(w) {
		return
	}
	srv.mu.Lock()
	srv.history[req.ChatID] = slices.DeleteFunc(srv.history[req.ChatID], func(message sidecar.MessageRecord) bool {
		return message.MessageID == req.MessageID
	})
	original := srv.threadOriginalLocked(req.ChatID)
	srv.mu.Unlock()
	if err := srv.broadcast(map[string]any{
		"MessageDeleted": map[string]any{"chat_id": req.ChatID, "message_id": req.MessageID},
	}); err != nil {
		srv.writeError(w, err)
		return
	}
	if err := srv.broadcastThread(req.ChatID, false, original); err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeJSON(w, map[string]any{"ok": true})
}

// threadLocked returns the reply thread of a message, starting one if needed.
// Its chat ID follows from the message, so it's the same after a restart.
func (srv *fixtureServer) threadLocked(parentChatID, parentMessageID int64) (int64, bool) {
	if !slices.ContainsFunc(srv.history[parentChatID], func(message sidecar.MessageRecord) bool {
		return message.MessageID == parentMessageID
	}) {
		return 0, false
	}
	chatID := threadChatIDs + parentMessageID
	if _, ok := srv.threads[chatID]; !ok {
		srv.threads[chatID] = fixtureThread{anchor: sidecar.ReplyThreadAnchor{ChatID: chatID, ParentChatID: parentChatID, ParentMessageID: parentMessageID}}
	}
	return chatID, true
}

// openThreadLocked lists a reply thread like any other chat the account has. It
// returns false if chatID isn't a thread or is already open.
func (srv *fixtureServer) openThreadLocked(chatID int64) bool {
	thread, ok := srv.threads[chatID]
	if !ok || thread.opened {
		return false
	}
	thread.opened = true
	srv.threads[chatID] = thread
	srv.dialogs = append(srv.dialogs, sidecar.DialogRecord{
		ChatID: chatID, Kind: sidecar.ConversationChat, StructureKnown: true, Title: stringPtr("Fixture thread"),
		ParentChatID: &thread.anchor.ParentChatID, ParentMessageID: &thread.anchor.ParentMessageID,
	})
	return true
}

// threadOriginalLocked updates and returns the message a thread hangs off. It's
// nil for any other chat.
func (srv *fixtureServer) threadOriginalLocked(chatID int64) *sidecar.MessageRecord {
	thread, ok := srv.threads[chatID]
	if !ok {
		return nil
	}
	history := srv.history[thread.anchor.ParentChatID]
	for idx := range history {
		if history[idx].MessageID == thread.anchor.ParentMessageID {
			history[idx].Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: chatID, ReplyCount: uint32(len(srv.history[chatID]))}
			original := history[idx]
			return &original
		}
	}
	return nil
}

// broadcastThread sends what Inline sends around a reply: the thread, when the
// account has just opened it, and the original message with its new reply count.
func (srv *fixtureServer) broadcastThread(chatID int64, opened bool, original *sidecar.MessageRecord) error {
	if opened {
		if err := srv.broadcast(map[string]any{"ChatUpserted": map[string]any{"chat_id": chatID}}); err != nil {
			return err
		}
	}
	if original == nil {
		return nil
	}
	return srv.broadcast(map[string]any{"MessageStored": map[string]any{"message": original}})
}

func (srv *fixtureServer) status() sidecar.Status {
	status := sidecar.StatusAuthRequired
	srv.mu.Lock()
	loggedIn := srv.loggedIn
	srv.mu.Unlock()
	if loggedIn {
		status = sidecar.StatusConnected
	}
	return sidecar.Status{
		Protocol: srv.protocol(),
		Status:   status,
	}
}

func (srv *fixtureServer) protocol() sidecar.ProtocolInfo {
	return sidecar.ProtocolInfo{
		ProtocolVersion: sidecar.ProtocolVersion,
		ClientVersion:   fixtureVersion,
	}
}

func (srv *fixtureServer) requireLogin(w http.ResponseWriter) bool {
	srv.mu.Lock()
	loggedIn := srv.loggedIn
	srv.mu.Unlock()
	if loggedIn {
		return true
	}
	srv.writeSidecarError(w, "Auth", "fixture sidecar is not logged in")
	return false
}

func (srv *fixtureServer) setLastMessageIDLocked(chatID, messageID int64) {
	for idx := range srv.dialogs {
		if srv.dialogs[idx].ChatID == chatID {
			srv.dialogs[idx].LastMessageID = &messageID
			return
		}
	}
}

func (srv *fixtureServer) broadcast(event map[string]any) error {
	srv.mu.Lock()
	srv.sequence++
	sequence := srv.sequence
	clients := make([]*websocket.Conn, 0, len(srv.clients))
	for conn := range srv.clients {
		clients = append(clients, conn)
	}
	srv.mu.Unlock()
	envelope := map[string]any{
		"protocol_version":  sidecar.ProtocolVersion,
		"session_namespace": strconv.FormatInt(accountID, 10),
		"generation":        srv.generation,
		"sequence":          sequence,
		"reliability":       sidecar.EventLossless,
		"event":             event,
	}
	data, err := json.Marshal(envelope)
	if err != nil {
		return err
	}
	srv.mu.Lock()
	srv.events = append(srv.events, fixtureEvent{sequence: sequence, payload: data})
	srv.mu.Unlock()
	for _, conn := range clients {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := conn.Write(ctx, websocket.MessageText, data)
		cancel()
		if err != nil {
			return err
		}
	}
	return nil
}

func (srv *fixtureServer) loadState() error {
	data, err := os.ReadFile(srv.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("read fixture state: %w", err)
	}
	var state storedState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("parse fixture state: %w", err)
	}
	srv.loggedIn = state.LoggedIn
	if state.NextMessageID > 0 {
		srv.nextMessageID = state.NextMessageID
	}
	return nil
}

func (srv *fixtureServer) saveState() error {
	srv.mu.Lock()
	state := storedState{LoggedIn: srv.loggedIn, NextMessageID: srv.nextMessageID}
	srv.mu.Unlock()
	if err := os.MkdirAll(filepath.Dir(srv.statePath), 0o700); err != nil {
		return fmt.Errorf("create fixture state dir: %w", err)
	}
	data, err := json.MarshalIndent(state, "", "\t")
	if err != nil {
		return err
	}
	return os.WriteFile(srv.statePath, data, 0o600)
}

func (srv *fixtureServer) writeResult(w http.ResponseWriter, resultType string, data any) {
	resultData, err := json.Marshal(data)
	if err != nil {
		srv.writeError(w, err)
		return
	}
	result, err := json.Marshal(sidecar.Result{Type: resultType, Data: resultData})
	if err != nil {
		srv.writeError(w, err)
		return
	}
	srv.writeJSON(w, sidecar.Response{
		ProtocolVersion: sidecar.ProtocolVersion,
		ID:              "fixture",
		Outcome: sidecar.ResponseOutcome{
			Status: "ok",
			Data:   result,
		},
	})
}

func (srv *fixtureServer) writeSidecarError(w http.ResponseWriter, category, message string) {
	data, _ := json.Marshal(sidecar.Error{Category: category, Message: message})
	srv.writeJSON(w, sidecar.Response{
		ProtocolVersion: sidecar.ProtocolVersion,
		ID:              "fixture",
		Outcome: sidecar.ResponseOutcome{
			Status: "error",
			Data:   data,
		},
	})
}

func (srv *fixtureServer) writeError(w http.ResponseWriter, err error) {
	http.Error(w, err.Error(), http.StatusInternalServerError)
}

func (srv *fixtureServer) writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(value); err != nil {
		log.Printf("encode response: %v", err)
	}
}

func decodeRequest(w http.ResponseWriter, r *http.Request, out any) bool {
	if err := json.NewDecoder(r.Body).Decode(out); err != nil {
		http.Error(w, "invalid JSON: "+err.Error(), http.StatusBadRequest)
		return false
	}
	return true
}

func filterHistory(messages []sidecar.MessageRecord, before, after *int64) []sidecar.MessageRecord {
	sort.SliceStable(messages, func(i, j int) bool {
		return messages[i].MessageID < messages[j].MessageID
	})
	filtered := messages[:0]
	for _, msg := range messages {
		if before != nil && msg.MessageID >= *before {
			continue
		}
		if after != nil && msg.MessageID <= *after {
			continue
		}
		filtered = append(filtered, msg)
	}
	return filtered
}

func stringPtr(value string) *string {
	return &value
}

func int64Ptr(value int64) *int64 {
	return &value
}
