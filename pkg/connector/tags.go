package connector

import (
	"context"
	"fmt"
	"slices"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// Inline's chat list maps to the two room tags bridgev2 bridges. A pinned chat
// is a favourite. An archived chat is low priority, but only Matrix to Inline
// unless archive_to_low_priority is on: many people archive far more in one
// app than they would hide in another.
//
// Inline to Matrix, the tag is set when the room is made and when Inline's
// pin or archive state changes while the bridge runs. Resyncs never rewrite
// it, so a later Matrix choice stays.

var _ bridgev2.TagHandlingNetworkAPI = (*InlineClient)(nil)

// dialogTag is the tag Inline's state asks for. known is false while the
// dialog doesn't say whether it is pinned or archived.
func (ic *InlineClient) dialogTag(dialog sidecar.DialogRecord) (tag event.RoomTag, known bool) {
	if dialog.Pinned == nil {
		return "", false
	}
	if *dialog.Pinned {
		return event.RoomTagFavourite, true
	}
	if !ic.archiveToLowPriority {
		return "", true
	}
	if dialog.Archived == nil {
		return "", false
	}
	if *dialog.Archived {
		return event.RoomTagLowPriority, true
	}
	return "", true
}

// noteDialogTagChange runs under ic.mu when a dialog replaces its cached copy.
// It reports whether the tag changed, and keeps the change for the resync.
func (ic *InlineClient) noteDialogTagChange(previous, next sidecar.DialogRecord) bool {
	before, knownBefore := ic.dialogTag(previous)
	after, knownAfter := ic.dialogTag(next)
	if !knownBefore || !knownAfter || before == after {
		return false
	}
	if ic.pendingTags == nil {
		ic.pendingTags = make(map[int64]event.RoomTag)
	}
	ic.pendingTags[next.ChatID] = after
	return true
}

func (ic *InlineClient) creationTag(dialog sidecar.DialogRecord) *event.RoomTag {
	if tag, known := ic.dialogTag(dialog); known && tag != "" {
		return &tag
	}
	return nil
}

// applyPendingTag writes a tag change from Inline to the user's room, through
// double puppeting as bridgev2 does at room creation.
func (ic *InlineClient) applyPendingTag(ctx context.Context, portal *bridgev2.Portal, chatID int64) {
	ic.mu.Lock()
	tag, ok := ic.pendingTags[chatID]
	delete(ic.pendingTags, chatID)
	ic.mu.Unlock()
	if !ok || portal == nil || portal.MXID == "" || ic.UserLogin == nil || ic.UserLogin.User == nil {
		return
	}
	bridged := ic.UserLogin.Bridge.Config.OnlyBridgeTags
	if len(bridged) == 0 || (tag != "" && !slices.Contains(bridged, tag)) {
		return
	}
	dp := ic.UserLogin.User.DoublePuppet(ctx)
	if dp == nil {
		return
	}
	if err := dp.TagRoom(ctx, portal.MXID, tag, tag != ""); err != nil {
		ic.loginLog().Warn().Err(err).Int64("chat_id", chatID).Msg("Failed to tag room for Inline chat list change")
	}
}

// HandleRoomTag acts only on the tags this event changed, so touching one tag
// never rewrites the other, and skips what Inline already has, which also
// drops the echo of a tag the bridge set.
func (ic *InlineClient) HandleRoomTag(ctx context.Context, msg *bridgev2.MatrixRoomTag) error {
	if msg == nil || msg.Content == nil {
		return nil
	}
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		// Workspace Spaces aren't in Inline's chat list.
		return nil
	}
	before := map[event.RoomTag]bool{}
	if msg.PrevContent != nil {
		for tag := range msg.PrevContent.Tags {
			before[tag] = true
		}
	}
	after := map[event.RoomTag]bool{}
	for tag := range msg.Content.Tags {
		after[tag] = true
	}
	dialog, cached := ic.cachedDialog(chatID)
	if pinned := after[event.RoomTagFavourite]; pinned != before[event.RoomTagFavourite] && !(cached && boolValue(dialog.Pinned) == pinned) {
		if err := ic.Sidecar.SetDialogPinned(ctx, sidecar.SetDialogPinnedRequest{ChatID: chatID, Pinned: pinned}); err != nil {
			return fmt.Errorf("set Inline pin: %w", err)
		}
		ic.updateCachedDialog(chatID, func(dialog *sidecar.DialogRecord) {
			dialog.Pinned = &pinned
			if pinned {
				// Inline unarchives a chat it pins.
				dialog.Archived = boolPtr(false)
			}
		})
	}
	dialog, cached = ic.cachedDialog(chatID)
	if archived := after[event.RoomTagLowPriority]; archived != before[event.RoomTagLowPriority] && !(cached && boolValue(dialog.Archived) == archived) {
		if err := ic.Sidecar.SetDialogArchived(ctx, sidecar.SetDialogArchivedRequest{ChatID: chatID, Archived: archived}); err != nil {
			return fmt.Errorf("set Inline archive: %w", err)
		}
		ic.updateCachedDialog(chatID, func(dialog *sidecar.DialogRecord) {
			dialog.Archived = &archived
		})
	}
	return nil
}

// updateCachedDialog records a change this bridge made, so Inline's copy of
// it doesn't read as a new change to send back to Matrix.
func (ic *InlineClient) updateCachedDialog(chatID int64, update func(*sidecar.DialogRecord)) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if dialog, ok := ic.dialogs[chatID]; ok {
		update(&dialog)
		ic.dialogs[chatID] = dialog
	}
}

func boolValue(value *bool) bool {
	return value != nil && *value
}

func boolPtr(value bool) *bool {
	return &value
}
