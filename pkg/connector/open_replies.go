package connector

import (
	"context"
	"errors"
	"sort"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const noReplies = "There are no replies I can open for that message."

func fnInlineOpenReplies(ce *commands.Event) {
	target := resolveCommandTarget(ce,
		"Reply to an Inline message with `$cmdprefix inline-open-replies`.",
		"Usage: `$cmdprefix inline-open-replies <message link>`",
		func(args []string) bool { return len(args) == 0 })
	if target == nil {
		return
	}
	answer, err := target.client.openReplies(ce.Ctx, target, ce.Portal == nil)
	if isFinalInlineError(err) {
		answer = noReplies
	} else if err != nil {
		ce.Log.Err(err).Msg("Failed to open Inline replies")
		answer = "Couldn't open the replies. Try again later."
	}
	target.reply(ce, answer)
}

func (ic *InlineClient) openReplies(ctx context.Context, target *commandTarget, management bool) (string, error) {
	parent, messageID, row := target.chatID, target.messageID, target.row
	if !ic.IsLoggedIn() {
		return "Your Inline account isn't connected. If it doesn't reconnect, log in again through the bridge bot.", nil
	}
	msg, err := ic.inlineMessage(ctx, parent, messageID)
	if err != nil || msg == nil || msg.Metadata.ReplyThread == nil {
		return noReplies, err
	}
	child := msg.Metadata.ReplyThread.ChatID
	if child <= 0 || child == parent || ic.removedFromChat(parent) || ic.removedFromChat(child) {
		return noReplies, nil
	}
	// The original and the child must still point at one another. A
	// detached or reassigned child cannot be opened through a stale link.
	matched, err := ic.Sidecar.ReplyThreadAnchor(ctx, sidecar.ReplyThreadAnchorRequest{ChatID: child})
	anchor := sidecar.ReplyThreadAnchor{ChatID: child, ParentChatID: parent, ParentMessageID: messageID}
	if err != nil || matched == nil || matched.Anchor == nil || *matched.Anchor != anchor {
		return noReplies, err
	}
	exists, err := ic.hasMatrixRoom(ctx, child)
	if err != nil {
		return "", err
	}
	if !exists {
		place := chatPlace{key: row.Room, threadRoot: row.ID}
		bridged, err := ic.bridgedReplies(ctx, place, child)
		if err != nil {
			return "", err
		}
		if len(bridged) == 0 {
			place, err = ic.placeReplyThread(ctx, chatPlace{key: ic.portalKeyForChat(child)}, anchor)
			if err != nil {
				return "", err
			}
		}
		if place.threaded() {
			_, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: child})
			return "Replies to that message belong in its thread: " + target.portal.MXID.EventURI(row.MXID).MatrixToURL(), err
		}
	}
	if ic.dmOnly {
		return noReplies, nil
	}
	room, err := ic.openReplyRoom(ctx, child, exists)
	if err != nil || room == "" {
		return noReplies, err
	}
	// A child's audience can differ from its parent's, now or later.
	if management {
		return "Replies to that message are in their own room: " + room.URI().MatrixToURL(), nil
	}
	return "Opened the replies. Look for a separate room or invitation in Matrix.", nil
}

func markReplyRoomOpened(meta *PortalMetadata) bool {
	if meta.Opened {
		return false
	}
	meta.Opened = true
	return true
}

func (ic *InlineClient) isReplyRoomMember(ctx context.Context, room id.RoomID) (bool, error) {
	if room == "" {
		return false, nil
	}
	member, err := ic.UserLogin.Bridge.Matrix.GetMemberInfo(ctx, room, ic.UserLogin.UserMXID)
	return member != nil && (member.Membership == event.MembershipJoin || member.Membership == event.MembershipInvite), err
}

func (ic *InlineClient) openReplyRoom(ctx context.Context, child int64, exists bool) (id.RoomID, error) {
	page, done := ic.copyHistory(ctx, child)
	defer func() { done() }()
	replies, more, err := ic.recentReplyHistory(page, child)
	if err != nil {
		return "", err
	}
	if !exists && len(replies) == 0 {
		return "", nil
	}
	if !exists {
		dialog, _, err := ic.dialogState(ctx, child)
		if err != nil {
			return "", err
		}
		info, err := ic.chatInfoForChat(ctx, child, ic.dialogName(dialog))
		if err != nil {
			return "", err
		}
		if err = ic.queueDialogDetails(child, info); err != nil {
			return "", err
		}
	}
	room, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(child))
	if err != nil {
		return "", err
	}
	if room == nil || room.MXID == "" {
		return "", errors.New("Inline reply room was not created")
	}
	if exists {
		joined, err := ic.isReplyRoomMember(ctx, room.MXID)
		if err != nil {
			return "", err
		}
		if !joined {
			return "", nil
		}
	}
	if err = ic.updateThreadMetadata(ctx, child, markReplyRoomOpened); err != nil {
		return "", err
	}
	if !exists {
		// A delivery checkpoint from a deleted room proves nothing about this room.
		if err := ic.resetThreadCheckpoint(ctx, child); err != nil {
			return "", err
		}
		// Replies arriving during room creation were hidden until Opened was saved.
		done()
		page, done = ic.copyHistory(ctx, child)
		replies, more, err = ic.recentReplyHistory(page, child)
		if err != nil {
			return "", err
		}
	}
	if err := ic.deliverReplyHistory(page, child, replies, more); err != nil {
		return "", err
	}
	return room.MXID, nil
}

func (ic *InlineClient) deliverReplyHistory(ctx context.Context, child int64, replies []sidecar.MessageRecord, more bool) error {
	if len(replies) == 0 {
		return nil
	}
	checkpoint, err := ic.loadHistoryCheckpoint(ctx, child)
	if err != nil {
		return err
	}
	newest := replies[len(replies)-1].MessageID
	if checkpoint == 0 {
		for _, reply := range replies {
			result, pending := ic.projectInlineMessage(ctx, reply)
			if pending {
				return nil
			}
			if err := eventHandlingResultError("reply", result); err != nil {
				return err
			}
		}
		// A recent window is not a continuous prefix. Leave the checkpoint
		// alone so normal recovery walks earlier pages and reads stay safe.
		// A history cleared meanwhile has to be fetched again too.
		if more || ic.clearedDuringCopy(ctx) {
			return nil
		}
		if err := ic.persistHistoryCheckpoint(ctx, child, newest); err != nil {
			return err
		}
		ic.rememberHistoryDelivered(child, newest)
		return nil
	}
	dialog := sidecar.DialogRecord{ChatID: child, LastMessageID: &newest}
	// Bound work in the command. Regular dialog sync continues long gaps.
	for page := 0; page < 2 && ic.needsHistoryDelivery(dialog); page++ {
		if err := ic.syncRecentHistory(ctx, dialog); err != nil {
			return err
		}
		next := ic.historyCheckpoint(child)
		if next <= checkpoint {
			return errors.New("Inline reply history checkpoint did not advance")
		}
		checkpoint = next
	}
	return nil
}

// Opening a separate room needs one recent page, including a fresh access
// check. A thread in its parent room uses catchUpThread instead.
func (ic *InlineClient) recentReplyHistory(ctx context.Context, child int64) ([]sidecar.MessageRecord, bool, error) {
	limit := uint32(startupHistoryLimit)
	page, err := ic.Sidecar.History(ctx, sidecar.HistoryRequest{ChatID: child, Limit: &limit})
	if err != nil {
		return nil, false, err
	}
	for _, msg := range page.Messages {
		if msg.ChatID != child || msg.MessageID <= 0 {
			return nil, false, errors.New("invalid Inline reply history")
		}
	}
	ic.cacheUsers(page.Users)
	sort.Slice(page.Messages, func(i, j int) bool { return page.Messages[i].MessageID < page.Messages[j].MessageID })
	return page.Messages, page.HasMore, nil
}
