package connector

import (
	"context"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// historyCopy is part of a chat's history on its way to Matrix. Inline can
// delete a message after it was fetched and before Matrix has it, when there's
// nothing to redact yet. So a copy collects what Inline deletes from just before
// the fetch until its last message is in Matrix. Inline never reuses a message
// ID. InlineClient.copiesMu guards the fields.
type historyCopy struct {
	chatID        int64
	deleted       map[int64]struct{}
	clearedBefore time.Time
	clearedAll    bool

	// Set for a backfill, which mautrix sends after FetchMessages returns.
	room     networkid.PortalKey
	messages []sidecar.MessageRecord
}

type historyCopyKey struct{}

// copyHistory starts a copy. Messages delivered with the returned context are
// checked against it. Call done once they're all in Matrix.
func (ic *InlineClient) copyHistory(ctx context.Context, chatID int64) (_ context.Context, done func()) {
	history := &historyCopy{chatID: chatID}
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	if ic.copies == nil {
		ic.copies = make(map[*historyCopy]struct{})
	}
	ic.copies[history] = struct{}{}
	return context.WithValue(ctx, historyCopyKey{}, history), func() {
		ic.copiesMu.Lock()
		defer ic.copiesMu.Unlock()
		delete(ic.copies, history)
	}
}

func copyFrom(ctx context.Context) *historyCopy {
	history, _ := ctx.Value(historyCopyKey{}).(*historyCopy)
	return history
}

// noteDeleted must run before the deletion looks for the message in Matrix.
// Then either that finds it, or the copy's check after posting does.
func (ic *InlineClient) noteDeleted(chatID, messageID int64) {
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	for history := range ic.copies {
		if history.chatID != chatID {
			continue
		}
		if history.deleted == nil {
			history.deleted = make(map[int64]struct{})
		}
		history.deleted[messageID] = struct{}{}
	}
}

// noteCleared is noteDeleted for messages before a date, or the whole chat.
func (ic *InlineClient) noteCleared(chatID int64, beforeDate *int64) {
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	for history := range ic.copies {
		if history.chatID != chatID {
			continue
		}
		if beforeDate == nil {
			history.clearedAll = true
		} else if before := time.Unix(*beforeDate, 0); before.After(history.clearedBefore) {
			history.clearedBefore = before
		}
	}
}

// deletedDuringCopy is always false for a live message.
func (ic *InlineClient) deletedDuringCopy(ctx context.Context, msg sidecar.MessageRecord) bool {
	history := copyFrom(ctx)
	if history == nil {
		return false
	}
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	return history.lost(msg)
}

// lost needs copiesMu.
func (history *historyCopy) lost(msg sidecar.MessageRecord) bool {
	if msg.ChatID != history.chatID {
		return false
	}
	_, deleted := history.deleted[msg.MessageID]
	return deleted || history.clearedAll || inlineTimestamp(msg.Timestamp).Before(history.clearedBefore)
}

// clearedDuringCopy reports that the whole chat was cleared. The copy leaves out
// everything then, even a message sent right after the clear: nothing in the
// fetched history tells it apart. So that history has to be fetched again.
func (ic *InlineClient) clearedDuringCopy(ctx context.Context) bool {
	history := copyFrom(ctx)
	if history == nil {
		return false
	}
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	return history.clearedAll
}

// handOverBackfill leaves the copy in ctx open until mautrix has sent it.
func (ic *InlineClient) handOverBackfill(ctx context.Context, done func(), params bridgev2.FetchMessagesParams, page *sidecar.HistoryPage, resp *bridgev2.FetchMessagesResponse) {
	if resp == nil || len(resp.Messages) == 0 {
		done()
		return
	}
	history := copyFrom(ctx)
	ic.copiesMu.Lock()
	defer ic.copiesMu.Unlock()
	history.room, history.messages = params.Portal.PortalKey, page.Messages
	resp.CompleteCallback = func() { ic.endBackfill(history, params.Portal, params.ThreadRoot == "") }
}

// endBackfill removes what Inline deleted while mautrix sent the backfill.
// mautrix doesn't say when a backfill failed, or when it sent a thread in its
// room's batch, so the end of the room's own backfill covers those too.
func (ic *InlineClient) endBackfill(backfill *historyCopy, portal *bridgev2.Portal, wholeRoom bool) {
	var lost []sidecar.MessageRecord
	var cleared []int64
	ic.copiesMu.Lock()
	for history := range ic.copies {
		if history != backfill && (!wholeRoom || history.room != backfill.room) {
			continue
		}
		for _, msg := range history.messages {
			if history.lost(msg) {
				lost = append(lost, msg)
			}
		}
		if history.clearedAll {
			cleared = append(cleared, history.chatID)
		}
		delete(ic.copies, history)
	}
	ic.copiesMu.Unlock()

	log := ic.loginLog()
	ctx := log.WithContext(ic.UserLogin.Bridge.BackgroundCtx)
	for _, msg := range lost {
		// mautrix can be holding the room already, so a queued event could wait
		// for itself. Handle it here, where the backfill was sent.
		removal := inlineMessageRemoval(backfill.room, msg.ChatID, msg.MessageID)
		if err := eventHandlingResultError("backfilled message delete", portal.Internal().HandleRemoteEvent(ctx, ic.UserLogin, removal.GetType(), removal)); err != nil {
			log.Err(err).Int64("chat_id", msg.ChatID).Int64("message_id", msg.MessageID).Msg("Failed to remove a message deleted in Inline during its backfill")
		}
	}
	for _, chatID := range cleared {
		// Normal history sync brings back what was sent after the clear.
		if err := ic.resetThreadCheckpoint(ctx, chatID); err != nil {
			log.Err(err).Int64("chat_id", chatID).Msg("Failed to restart history of a chat cleared during its backfill")
		}
	}
}
