package connector

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var commandInlineAck = &commands.FullHandler{
	Func: fnInlineAck, Name: "inline-ack", Aliases: []string{"iack"},
	Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Check or change acks by reply in a bridged room or by link in your management room", Args: "[<message link>] [set|clear]"},
}

func fnInlineAck(ce *commands.Event) {
	const retry = "Couldn't look up that message. Try again."
	unavailable := "That message isn't bridged to your Inline account."
	portal, target, args := ce.Portal, ce.ReplyTo, ce.Args
	usage := "Reply to an Inline message with `$cmdprefix inline-ack [set|clear]`."
	if ce.User.GetDefaultLogin() == nil {
		unavailable = "You aren't logged in to Inline. Log in through the bridge bot first."
	} else if portal != nil {
		unavailable += " Reply to a bridged message in a chat your Inline account can access."
	}
	if portal != nil {
		ce.Redact()
		if target == "" || ce.OrigRoomID != portal.MXID {
			ce.Reply(usage)
			return
		}
	} else {
		if ce.OrigRoomID != ce.User.ManagementRoom {
			ce.Reply("Reply to a message in a bridged room or use a message link in your bridge management room.")
			return
		}
		usage = "Usage: `$cmdprefix inline-ack <message link> [set|clear]`"
		if len(args) == 0 {
			ce.Reply(usage)
			return
		}
		link, err := id.ParseMatrixURIOrMatrixToURL(args[0])
		if err != nil || link.RoomID() == "" || link.EventID() == "" {
			ce.Reply(usage)
			return
		}
		target, args = link.EventID(), args[1:]
		portal, err = ce.Bridge.GetPortalByMXID(ce.Ctx, link.RoomID())
		if err != nil {
			ce.Log.Err(err).Msg("Failed to look up inline-ack portal")
			ce.Reply(retry)
			return
		}
		if portal == nil {
			ce.Reply(unavailable)
			return
		}
	}
	if len(args) > 1 || (len(args) == 1 && args[0] != "set" && args[0] != "clear") {
		ce.Reply(usage)
		return
	}
	login, _, err := portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	if err != nil && !errors.Is(err, bridgev2.ErrNotLoggedIn) {
		ce.Log.Err(err).Msg("Failed to find Inline login for inline-ack")
		ce.Reply(retry)
		return
	}
	if login == nil || login.UserMXID != ce.User.MXID {
		ce.Reply(unavailable)
		return
	}
	ic, ok := login.Client.(*InlineClient)
	if !ok {
		ce.Reply(unavailable)
		return
	}
	part, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, target)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to look up inline-ack target")
		ce.Reply(retry)
		return
	}
	chatID, messageID, err := ic.validatedTarget(portal, part)
	if err != nil {
		ce.Reply(unavailable)
		return
	}
	var action string
	if len(args) == 1 {
		action = args[0]
	}
	reply, err := ic.messageAck(ce.Ctx, sidecar.MessageAcksRequest{ChatID: chatID, MessageID: messageID}, action)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to process inline-ack")
		reply = inlineMutationError(actionAck, err).Message
	}
	if ce.Portal == nil {
		ce.ReplyAdvanced(fitPlainText(reply), false, false)
		return
	}
	rel := (&event.RelatesTo{}).SetReplyTo(target)
	if part.ThreadRoot != "" {
		if scope, err := ic.threadReadScope(ce.Ctx, part.Room, chatID, part.ThreadRoot); err == nil {
			rel.SetThread(scope.threadRoot, "")
		}
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: fitPlainText(reply), RelatesTo: rel}
	if _, err := ce.Bot.SendMessage(ce.Ctx, ce.OrigRoomID, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
		ce.Log.Err(err).Msg("Failed to reply to inline-ack")
	}
}

func fitPlainText(text string) string {
	content := event.MessageEventContent{Body: text}
	fitMatrixContentText(&content)
	return content.Body
}

func (ic *InlineClient) ownAck(snapshot *sidecar.MessageAcksResult) sidecar.MessageAck {
	for _, ack := range snapshot.Acks {
		if strconv.FormatInt(ack.UserID, 10) == ic.AccountID {
			return ack
		}
	}
	return sidecar.MessageAck{Cleared: true}
}

func (ic *InlineClient) messageAck(ctx context.Context, target sidecar.MessageAcksRequest, action string) (string, error) {
	snapshot, err := ic.Sidecar.MessageAcks(ctx, target)
	if err != nil {
		return "", err
	}
	if action == "" {
		return ic.ackNames(snapshot), nil
	}
	own := ic.ownAck(snapshot)
	clear := action == "clear"
	if own.Cleared == clear {
		if clear {
			return "You haven't acked this message.", nil
		}
		return "You already acked this message.", nil
	}
	err = ic.Sidecar.AcknowledgeMessage(ctx, sidecar.AcknowledgeMessageRequest{MessageAcksRequest: target, Clear: clear, ExpectedRevision: own.Revision})
	if err != nil {
		return "", err
	}
	if clear {
		return "Your ack is cleared.", nil
	}
	return "You acked this message.", nil
}

func (ic *InlineClient) ackNames(snapshot *sidecar.MessageAcksResult) string {
	profiles := make(map[int64]sidecar.UserRecord, len(snapshot.Users))
	for _, user := range snapshot.Users {
		profiles[user.UserID] = user
	}
	var names []string
	for _, ack := range snapshot.Acks {
		name := strconv.FormatInt(ack.UserID, 10)
		if ack.Cleared || name == ic.AccountID {
			continue
		}
		if profile, ok := profiles[ack.UserID]; ok {
			name = ic.names.userName(profile)
		}
		names = append(names, name)
	}
	status := "You haven't acked this message."
	if !ic.ownAck(snapshot).Cleared {
		status = "You acked this message."
	} else if len(names) == 0 {
		return "Nobody has acked this message."
	}
	if len(names) == 0 {
		return status
	}
	others := names[0]
	if last := len(names) - 1; last > 0 {
		others = strings.Join(names[:last], ", ") + " and " + names[last]
	}
	return status + "\nAck by " + others + "."
}
