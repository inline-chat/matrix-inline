package connector

import (
	"context"
	"errors"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const noReplies = "There are no replies I can open for that message."

func privateManagementRoom(ce *commands.Event) bool {
	if ce.OrigRoomID != ce.User.ManagementRoom {
		return false
	}
	members, err := ce.Bridge.Matrix.GetMembers(ce.Ctx, ce.OrigRoomID)
	if err != nil {
		return false
	}
	bot := ce.Bridge.Bot.GetMXID()
	for user, member := range members {
		if member.Membership != event.MembershipJoin && member.Membership != event.MembershipInvite {
			continue
		}
		if user != ce.User.MXID && user != bot {
			return false
		}
	}
	return true
}

func fnInlineOpenReplies(ce *commands.Event) {
	const retry = "Couldn't open the replies. Try again later."
	unavailable := "That message isn't bridged to your Inline account."
	portal, target := ce.Portal, ce.ReplyTo
	if ce.User.GetDefaultLogin() == nil {
		unavailable = "You aren't logged in to Inline. Log in through the bridge bot first."
	} else if portal != nil {
		unavailable += " Reply to a bridged message in a chat your Inline account can access."
	}
	if portal != nil {
		ce.Redact()
		if target == "" || ce.OrigRoomID != portal.MXID {
			ce.Reply("Reply to an Inline message with `$cmdprefix inline-open-replies`.")
			return
		}
	} else {
		if !privateManagementRoom(ce) {
			ce.Reply("Send this in your management room, with nobody there but you and the bridge bot.")
			return
		}
		const usage = "Usage: `$cmdprefix inline-open-replies <message link>`"
		if len(ce.Args) != 1 {
			ce.Reply(usage)
			return
		}
		link, err := id.ParseMatrixURIOrMatrixToURL(ce.Args[0])
		if err != nil || link.EventID() == "" || link.RoomID() == "" {
			ce.Reply(usage)
			return
		}
		target = link.EventID()
		portal, err = ce.Bridge.GetPortalByMXID(ce.Ctx, link.RoomID())
		if err != nil {
			ce.Log.Err(err).Msg("Failed to look up inline-open-replies portal")
			ce.Reply(retry)
			return
		}
		if portal == nil {
			ce.Reply(unavailable)
			return
		}
	}
	login := ce.Bridge.GetCachedUserLoginByID(portal.Receiver)
	if login == nil {
		ce.Reply(unavailable)
		return
	}
	ic, ok := login.Client.(*InlineClient)
	if !ok {
		ce.Reply(unavailable)
		return
	}
	row, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, target)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to look up inline-open-replies target")
		ce.Reply(retry)
		return
	}
	parent, messageID, err := ic.validatedTarget(portal, row)
	if err != nil || row.HasFakeMXID() {
		ce.Reply(unavailable)
		return
	}
	answer := unavailable
	if login.UserMXID == ce.User.MXID {
		answer, err = ic.openReplies(ce.Ctx, portal.MXID, row, parent, messageID)
		if isFinalInlineError(err) {
			answer = noReplies
		} else if err != nil {
			ce.Log.Err(err).Msg("Failed to open Inline replies")
			answer = retry
		}
	}
	if ce.Portal == nil {
		ce.Reply("%s", answer)
		return
	}
	rel := (&event.RelatesTo{}).SetReplyTo(target)
	if row.ThreadRoot != "" {
		if scope, err := ic.threadReadScope(ce.Ctx, row.Room, parent, row.ThreadRoot); err == nil {
			rel.SetThread(scope.threadRoot, "")
		}
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: answer, RelatesTo: rel}
	if _, err := ce.Bot.SendMessage(ce.Ctx, ce.OrigRoomID, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
		ce.Log.Err(err).Msg("Failed to reply to inline-open-replies")
	}
}

func (ic *InlineClient) openReplies(ctx context.Context, room id.RoomID, row *database.Message, parent, messageID int64) (string, error) {
	if !ic.IsLoggedIn() {
		return "Your Inline account isn't connected. If it doesn't reconnect, log in again through the bridge bot.", nil
	}
	msg, err := ic.inlineMessage(ctx, parent, messageID)
	if err != nil || msg == nil || msg.Metadata.ReplyThread == nil {
		return noReplies, err
	}
	child := msg.Metadata.ReplyThread.ChatID
	if child <= 0 || child == parent {
		return noReplies, nil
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
			anchor := sidecar.ReplyThreadAnchor{ChatID: child, ParentChatID: parent, ParentMessageID: messageID}
			place, err = ic.placeReplyThread(ctx, chatPlace{key: ic.portalKeyForChat(child)}, anchor)
			if err != nil {
				return "", err
			}
		}
		if place.threaded() {
			_, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: child})
			return "Replies to that message belong in its thread: " + room.EventURI(row.MXID).MatrixToURL(), err
		}
	}
	if ic.dmOnly {
		return noReplies, nil
	}
	return ic.openReplyRoom(ctx, child, exists)
}

func markReplyRoomOpened(meta *PortalMetadata) bool {
	if meta.Opened {
		return false
	}
	meta.Opened = true
	return true
}

func (ic *InlineClient) openReplyRoom(ctx context.Context, child int64, exists bool) (string, error) {
	replies, err := ic.missingReplies(ctx, child, nil, firstThreadReplies)
	if err != nil {
		return "", err
	}
	if !exists && len(replies) == 0 {
		return noReplies, nil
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
	if err = ic.updateThreadMetadata(ctx, child, markReplyRoomOpened); err != nil {
		return "", err
	}
	if !exists {
		// Replies arriving during room creation were hidden until Opened was saved.
		replies, err = ic.missingReplies(ctx, child, nil, firstThreadReplies)
		if err != nil {
			return "", err
		}
	}
	if err = ic.UserLogin.Bridge.Bot.EnsureInvited(ctx, room.MXID, ic.UserLogin.UserMXID); err != nil {
		return "", err
	}
	if err := ic.deliverReplyHistory(ctx, child, replies, exists); err != nil {
		return "", err
	}
	return "Replies to that message are in their own room: " + room.MXID.URI().MatrixToURL(), nil
}

func (ic *InlineClient) deliverReplyHistory(ctx context.Context, child int64, replies []sidecar.MessageRecord, exists bool) error {
	if len(replies) == 0 {
		return nil
	}
	checkpoint, err := ic.loadHistoryCheckpoint(ctx, child)
	if err != nil {
		return err
	}
	newest := replies[len(replies)-1].MessageID
	if !exists || checkpoint == 0 {
		for _, reply := range replies {
			if err := eventHandlingResultError("reply", ic.queueInlineMessage(ctx, reply)); err != nil {
				return err
			}
		}
		if err := ic.persistHistoryCheckpoint(ctx, child, newest); err != nil {
			return err
		}
		ic.rememberHistoryDelivered(child, newest)
		return nil
	}
	dialog := sidecar.DialogRecord{ChatID: child, LastMessageID: &newest}
	for ic.needsHistoryDelivery(dialog) {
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
