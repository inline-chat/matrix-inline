package connector

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Use the bridge's existing durable KV table, with errors propagated. The
// framework's convenience KV helpers only log write failures.
func (ic *InlineClient) readProjectionKey(chatID int64) string {
	namespace, _, _ := ic.sidecarEventCursor()
	key, _ := json.Marshal([]any{"inline_read_v1", string(ic.UserLogin.ID), namespace, chatID})
	return string(key)
}

func (ic *InlineClient) saveReadIntent(ctx context.Context, state *sidecar.ReadStateRecord) error {
	data, err := json.Marshal(state)
	if err != nil {
		return err
	}
	_, err = ic.UserLogin.Bridge.DB.Exec(ctx, `INSERT INTO kv_store (bridge_id, key, value) VALUES ($1, $2, $3) ON CONFLICT (bridge_id, key) DO UPDATE SET value=$3`, ic.UserLogin.Bridge.ID, ic.readProjectionKey(state.ChatID), string(data))
	return err
}

func (ic *InlineClient) loadReadIntent(ctx context.Context, chatID int64) (*sidecar.ReadStateRecord, error) {
	var data string
	err := ic.UserLogin.Bridge.DB.QueryRow(ctx, `SELECT value FROM kv_store WHERE bridge_id=$1 AND key=$2`, ic.UserLogin.Bridge.ID, ic.readProjectionKey(chatID)).Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var state sidecar.ReadStateRecord
	if err := json.Unmarshal([]byte(data), &state); err != nil {
		return nil, err
	}
	return &state, nil
}

// A read intent is durable before the lossless source event is acknowledged.
// Failed/unsupported projections remain retryable on the regular dialog scan.
func (ic *InlineClient) queueReadState(state *sidecar.ReadStateRecord) error {
	if state == nil {
		return nil
	}
	if state.ChatID <= 0 {
		return errors.New("invalid read-state chat")
	}
	ctx := ic.UserLogin.Bridge.BackgroundCtx
	ic.readProjectionMu.Lock()
	defer ic.readProjectionMu.Unlock()
	if err := ic.saveReadIntent(ctx, state); err != nil {
		return fmt.Errorf("persist Inline read intent: %w", err)
	}
	ic.tryReadProjection(ctx, state)
	return nil
}

func (ic *InlineClient) retryReadProjection(ctx context.Context, chatID int64) {
	// The source consumer and periodic scan share a lock so an old intent cannot
	// finish after a newer one. Network operations below have a short deadline.
	ic.readProjectionMu.Lock()
	defer ic.readProjectionMu.Unlock()
	if ic.readProjectionAttempts == nil {
		ic.readProjectionAttempts = make(map[int64]time.Time)
	}
	if time.Since(ic.readProjectionAttempts[chatID]) < time.Minute {
		return
	}
	state, err := ic.loadReadIntent(ctx, chatID)
	if err != nil {
		ic.UserLogin.Log.Warn().Err(err).Msg("Unable to load pending read projection")
		return
	}
	if state != nil {
		ic.tryReadProjection(ctx, state)
	}
}

func (ic *InlineClient) tryReadProjection(ctx context.Context, state *sidecar.ReadStateRecord) {
	if ic.readProjectionAttempts == nil {
		ic.readProjectionAttempts = make(map[int64]time.Time)
	}
	ic.readProjectionAttempts[state.ChatID] = time.Now()
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := ic.projectReadState(ctx, state); err != nil {
		ic.UserLogin.Log.Debug().Err(err).Int64("chat_id", state.ChatID).Msg("Inline read projection remains pending")
	}
}

func (ic *InlineClient) projectReadState(ctx context.Context, state *sidecar.ReadStateRecord) error {
	// Native marked-unread is not allowed to overwrite a later Matrix user choice.
	// Nor does writing a receipt clear the Matrix marked-unread account data.
	if state.MarkedUnread || state.ReadMaxID == nil || *state.ReadMaxID <= 0 {
		return nil
	}
	if ic.UserLogin.User == nil {
		return errors.New("read projection needs a double puppet")
	}
	puppetIntent, ok := ic.UserLogin.User.DoublePuppet(ctx).(appserviceIntent)
	if !ok || puppetIntent == nil {
		return errors.New("read projection needs supported double-puppet transport")
	}
	puppet := puppetIntent.Matrix()
	if puppet == nil || puppet.Client == nil || !puppet.IsDoublePuppet() {
		return errors.New("read projection needs supported double-puppet transport")
	}
	scope, room, err := ic.readScopeForChat(ctx, state.ChatID)
	if err != nil {
		return err
	}
	timeline, err := readTimeline(ctx, puppet.Client, room)
	if err != nil {
		return err
	}
	target, err := verifiedReadPrefix(ctx, timeline, scope, *state.ReadMaxID, ic.UserLogin.Bridge.DB.Message.GetPartByMXID)
	if err != nil || target == "" {
		return err
	}
	if scope.threadRoot != "" {
		return writePrivateThreadRead(ctx, puppet, room, scope.threadRoot, target)
	}
	return writePrivateReadMarkers(ctx, puppet, room, target)
}

// readScope is one Inline chat in a Matrix room: the room's own chat, or a
// thread in it. Inline tracks reads per chat; Matrix has one timeline for both.
type readScope struct {
	bot    id.UserID
	key    networkid.PortalKey
	chatID int64
	// threadRoot is the event a thread hangs off. It's empty for the room's own chat.
	threadRoot id.EventID
}

func (ic *InlineClient) newReadScope(key networkid.PortalKey, chatID int64, threadRoot id.EventID) readScope {
	return readScope{bot: ic.UserLogin.Bridge.Bot.GetMXID(), key: key, chatID: chatID, threadRoot: threadRoot}
}

func (ic *InlineClient) readScopeForChat(ctx context.Context, chatID int64) (readScope, id.RoomID, error) {
	key := ic.portalKeyForChat(chatID)
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return readScope{}, "", err
	}
	if portal != nil && portal.MXID != "" {
		return ic.newReadScope(key, chatID, ""), portal.MXID, nil
	}
	place, threaded, err := ic.savedThreadPlace(ctx, chatID)
	if err != nil {
		return readScope{}, "", err
	}
	if !threaded {
		return readScope{}, "", errors.New("read projection awaits room creation")
	}
	scope, err := ic.threadReadScope(ctx, place.key, chatID, place.threadRoot)
	if err != nil {
		return readScope{}, "", err
	}
	parent, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, place.key)
	if err != nil {
		return readScope{}, "", err
	}
	return scope, parent.MXID, nil
}

func (ic *InlineClient) threadReadScope(ctx context.Context, key networkid.PortalKey, chatID int64, rootID networkid.MessageID) (readScope, error) {
	root, err := ic.matrixEventForMessage(ctx, key, rootID)
	if err != nil {
		return readScope{}, err
	}
	if root == "" {
		return readScope{}, errors.New("the thread's original message isn't in Matrix")
	}
	return ic.newReadScope(key, chatID, root), nil
}

func (ic *InlineClient) matrixEventForMessage(ctx context.Context, key networkid.PortalKey, messageID networkid.MessageID) (id.EventID, error) {
	msg, err := ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, key.Receiver, messageID)
	if err != nil || msg == nil || msg.Room != key || msg.MXID == "" || msg.HasFakeMXID() {
		return "", err
	}
	return msg.MXID, nil
}

type timelineSpot int

const (
	// spotUnknown stops a read: the bridge can't tell what the event is.
	spotUnknown timelineSpot = iota
	// spotInside is a message of the chat being read.
	spotInside
	// spotOutside belongs to another chat in the same room.
	spotOutside
)

// locate says whether a timeline event is a message of this chat, and which one.
func (scope readScope) locate(evt *event.Event, mapped *database.Message) (timelineSpot, int64) {
	if mapped == nil {
		if eventThreadRoot(evt) != scope.threadRoot {
			return spotOutside, 0
		}
		return spotUnknown, 0
	}
	if mapped.Room != scope.key || mapped.MXID != evt.ID || mapped.HasFakeMXID() {
		return spotUnknown, 0
	}
	chatID, messageID, err := parseMessageID(mapped.ID)
	switch {
	case err != nil || messageID <= 0:
		return spotUnknown, 0
	case chatID == scope.chatID:
		return spotInside, messageID
	case inRoomOf(scope.key, chatID, mapped):
		return spotOutside, 0
	default:
		return spotUnknown, 0
	}
}

// inRoomOf is true for a message of the room's own chat, or of a thread in it.
func inRoomOf(key networkid.PortalKey, chatID int64, mapped *database.Message) bool {
	return chatID == portalChatID(key) || mapped.ThreadRoot != ""
}

// eventThreadRoot is the thread an event says it's in. Encrypted events say it
// in the clear too.
func eventThreadRoot(evt *event.Event) id.EventID {
	if evt.Content.Parsed == nil {
		// An event that doesn't parse counts as being in the main timeline.
		_ = evt.Content.ParseRaw(evt.Type)
	}
	if content, ok := evt.Content.Parsed.(event.Relatable); ok {
		return content.OptionalGetRelatesTo().GetThreadParent()
	}
	return ""
}

// writePrivateThreadRead marks one thread read. A receipt for the thread leaves
// the rest of the room alone.
func writePrivateThreadRead(ctx context.Context, puppet *appservice.IntentAPI, room id.RoomID, threadRoot, target id.EventID) error {
	content := map[string]any{"thread_id": threadRoot}
	puppet.AddDoublePuppetValue(content)
	return puppet.SendReceipt(ctx, room, target, event.ReceiptTypeReadPrivate, content)
}

func writePrivateReadMarkers(ctx context.Context, puppet *appservice.IntentAPI, room id.RoomID, target id.EventID) error {
	// A receipt in /read_markers would also mark replies in every thread read.
	if err := writePrivateThreadRead(ctx, puppet, room, id.EventID(event.ReadReceiptThreadMain), target); err != nil {
		return err
	}
	extra := map[string]any{}
	puppet.AddDoublePuppetValue(extra)
	// Bypass ASIntent.MarkRead: it sends a public receipt and can also clear
	// marked-unread. These private markers leave the user's unread flag alone.
	return puppet.SetReadMarkers(ctx, room, &mautrix.ReqSetReadMarkers{
		FullyRead: target, BeeperFullyReadExtra: extra,
	})
}

// verifySourceReadReceipt returns how far a Matrix receipt reads an Inline chat.
// messageID is the receipt's own target, or 0 if that's in another chat of the
// same room. It returns 0 if the receipt reads nothing in this chat.
func (ic *InlineClient) verifySourceReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt, scope readScope, messageID int64) (int64, error) {
	if msg.EventID == "" || msg.ExactMessage.MXID != msg.EventID || msg.ExactMessage.HasFakeMXID() {
		return 0, errors.New("source read requires an explicit real Matrix event")
	}
	if ic.UserLogin.Bridge == nil || ic.UserLogin.Bridge.DB == nil {
		return 0, errors.New("source read coverage is unavailable")
	}
	covered, err := ic.loadHistoryCheckpoint(ctx, scope.chatID)
	if err != nil {
		return 0, err
	}
	if covered < messageID && scope.threadRoot != "" {
		// A live reply can beat the next catch-up pass. Prove a short gap
		// against Inline without delivering anything on the reader's behalf.
		if err := ic.verifyThreadReadGap(ctx, scope, msg.ExactMessage.ThreadRoot, covered, messageID); err != nil {
			return 0, err
		}
		covered = messageID
	}
	if covered < messageID {
		return 0, errors.New("source read awaits completed history delivery")
	}
	bot, ok := ic.UserLogin.Bridge.Bot.(appserviceIntent)
	if !ok || bot == nil {
		return 0, errors.New("source read requires supported timeline inspection")
	}
	intent := bot.Matrix()
	if intent == nil || intent.Client == nil {
		return 0, errors.New("source read requires supported timeline inspection")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	timeline, err := readTimeline(ctx, intent.Client, msg.Portal.MXID)
	if err != nil {
		return 0, fmt.Errorf("inspect Matrix source read order: %w", err)
	}
	readTo, safe, err := verifiedSourceReadReceipt(ctx, timeline, scope, msg.EventID, messageID, ic.UserLogin.Bridge.DB.Message.GetPartByMXID)
	if err != nil {
		return 0, err
	}
	if !safe {
		return 0, errors.New("source read would cross an unverified or later Matrix message")
	}
	if readTo > covered {
		return 0, errors.New("source read awaits completed history delivery")
	}
	return readTo, nil
}

// A receipt is safe only when every surviving reply between the delivery
// checkpoint and the target has a real event in this exact thread. One page is
// the limit. A larger gap must wait for the background history walk.
func (ic *InlineClient) verifyThreadReadGap(ctx context.Context, scope readScope, root networkid.MessageID, after, target int64) error {
	req := sidecar.HistoryRequest{ChatID: scope.chatID, Limit: new(uint32(threadHistoryPage))}
	if target < 1<<31-1 {
		req.BeforeMessageID = new(target + 1)
	}
	page, err := ic.Sidecar.History(ctx, req)
	if err != nil {
		return fmt.Errorf("check thread read history: %w", err)
	}
	seenTarget, oldest := false, target
	for _, msg := range page.Messages {
		if msg.ChatID != scope.chatID || msg.MessageID <= 0 || msg.MessageID > target {
			return errors.New("invalid thread read history")
		}
		oldest = min(oldest, msg.MessageID)
		if msg.MessageID <= after {
			continue
		}
		mapped, err := ic.bridgedMessage(ctx, makeMessageID(scope.chatID, msg.MessageID))
		if err != nil {
			return err
		}
		if mapped == nil || mapped.Room != scope.key || mapped.ThreadRoot != root || mapped.MXID == "" || mapped.HasFakeMXID() {
			return errors.New("thread read awaits completed history delivery")
		}
		seenTarget = seenTarget || msg.MessageID == target
	}
	if !seenTarget || (page.HasMore && oldest > after+1) {
		return errors.New("thread read awaits completed history delivery")
	}
	return nil
}

// A source receipt reads every source ID up to its target. All of those messages
// must therefore already be delivered, and none may occur after the explicitly
// read Matrix event. Timestamp and source-ID order cannot prove Matrix order.
// With readMax 0 the target is in another chat of the room, and the receipt
// reads whatever this chat had before it.
func verifiedSourceReadReceipt(ctx context.Context, timeline []*event.Event, scope readScope, target id.EventID, readMax int64, lookup func(context.Context, id.EventID) (*database.Message, error)) (readTo int64, safe bool, err error) {
	found := false
	seenSenders := make(map[id.EventID]id.UserID)
	for _, evt := range timeline {
		if evt == nil {
			return 0, false, nil
		}
		if evt.StateKey != nil || evt.Type == event.EventReaction || evt.Type == event.EventRedaction {
			continue
		}
		mapped, err := lookup(ctx, evt.ID)
		if err != nil {
			return 0, false, err
		}
		if mapped == nil {
			if scope.skipUnmapped(evt) {
				continue
			}
			transparent, err := verifiedTimelineEdit(ctx, evt, scope.key, seenSenders, lookup)
			if err != nil {
				return 0, false, err
			}
			if transparent {
				continue
			}
		}
		spot, messageID := scope.locate(evt, mapped)
		if spot == spotUnknown {
			return 0, false, nil
		}
		if mapped != nil {
			seenSenders[evt.ID] = evt.Sender
		}
		switch {
		case evt.ID == target:
			if found || (readMax != 0) != (spot == spotInside) || messageID != readMax {
				return 0, false, nil
			}
			found = true
			if readMax != 0 {
				readTo = readMax
			}
		case spot == spotOutside:
		case !found:
			if readMax == 0 {
				readTo = max(readTo, messageID)
			}
		case messageID <= readTo:
			return 0, false, nil
		}
	}
	return readTo, found, nil
}

// Bridge commands are redacted and their replies come from the bot. Both
// markers survive encryption, where the command text isn't available.
func (scope readScope) skipUnmapped(evt *event.Event) bool {
	return evt.Unsigned.RedactedBecause != nil || (scope.bot != "" && evt.Sender == scope.bot)
}

// An authenticated plaintext replacement from the original Matrix sender does
// not introduce another source message. Its original must already have appeared
// in this inspected timeline with a real mapping for this portal. Edits are only
// transparent to traversal; they never become receipt targets themselves.
func verifiedTimelineEdit(ctx context.Context, evt *event.Event, key networkid.PortalKey, seenSenders map[id.EventID]id.UserID, lookup func(context.Context, id.EventID) (*database.Message, error)) (bool, error) {
	if evt.Type != event.EventMessage || evt.Sender == "" {
		return false, nil
	}
	if evt.Content.Parsed == nil {
		if err := evt.Content.ParseRaw(evt.Type); err != nil {
			return false, nil
		}
	}
	content := evt.Content.AsMessage()
	relation := content.OptionalGetRelatesTo()
	if content.NewContent == nil || relation == nil || relation.Type != event.RelReplace || relation.EventID == evt.ID || seenSenders[relation.EventID] != evt.Sender {
		return false, nil
	}
	mapped, err := lookup(ctx, relation.EventID)
	if err != nil {
		return false, err
	}
	if mapped == nil || mapped.Room != key || mapped.MXID != relation.EventID || mapped.HasFakeMXID() || (mapped.SenderMXID != "" && mapped.SenderMXID != evt.Sender) {
		return false, nil
	}
	chatID, messageID, err := parseMessageID(mapped.ID)
	return err == nil && messageID > 0 && inRoomOf(key, chatID, mapped), nil
}

// Read an entire bounded timeline before proving a prefix. Source IDs and
// timestamps are not Matrix order; newer delivery can insert older source IDs.
func readTimeline(ctx context.Context, client *mautrix.Client, room id.RoomID) ([]*event.Event, error) {
	var reverse []*event.Event
	cursor := ""
	for page := 0; page < 20; page++ {
		response, err := client.Messages(ctx, room, cursor, "", mautrix.DirectionBackward, nil, 500)
		if err != nil {
			return nil, err
		}
		reverse = append(reverse, response.Chunk...)
		if len(reverse) > 10000 {
			return nil, errors.New("read timeline inspection limit reached")
		}
		// Matrix may return an empty intermediate page. Only an absent end
		// token proves that there is no earlier visible history to inspect.
		if response.End == "" {
			for i, j := 0, len(reverse)-1; i < j; i, j = i+1, j-1 {
				reverse[i], reverse[j] = reverse[j], reverse[i]
			}
			return reverse, nil
		}
		if response.End == cursor {
			return nil, errors.New("read timeline cursor did not advance")
		}
		cursor = response.End
	}
	return nil, errors.New("read timeline inspection limit reached")
}

func verifiedReadPrefix(ctx context.Context, timeline []*event.Event, scope readScope, readMax int64, lookup func(context.Context, id.EventID) (*database.Message, error)) (id.EventID, error) {
	var target id.EventID
	seenSenders := make(map[id.EventID]id.UserID)
	for _, evt := range timeline {
		if evt == nil {
			return target, nil
		}
		if evt.StateKey != nil || evt.Type == event.EventReaction || evt.Type == event.EventRedaction {
			continue
		}
		// Unknown non-state events are barriers too, including polls and stickers.
		mapped, err := lookup(ctx, evt.ID)
		if err != nil {
			return "", err
		}
		if mapped == nil {
			if scope.skipUnmapped(evt) {
				continue
			}
			transparent, err := verifiedTimelineEdit(ctx, evt, scope.key, seenSenders, lookup)
			if err != nil {
				return "", err
			}
			if transparent {
				continue
			}
		}
		spot, messageID := scope.locate(evt, mapped)
		if spot == spotUnknown || messageID > readMax {
			break
		}
		if mapped != nil {
			seenSenders[evt.ID] = evt.Sender
		}
		if spot == spotInside {
			target = evt.ID
		}
	}
	return target, nil
}
