package connector

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"
)

var commandInlineAck = &commands.FullHandler{
	Func: fnInlineAck, Name: "inline-ack", Aliases: []string{"iack"}, RequiresLogin: true,
	Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Show who acked a message or set or clear your own ack", Args: "<message link> [set|clear]"},
}

func fnInlineAck(ce *commands.Event) {
	if ce.OrigRoomID != ce.User.ManagementRoom {
		ce.Reply("Use this in your bridge management room.")
		return
	}
	members, err := ce.Bridge.Matrix.GetMembers(ce.Ctx, ce.OrigRoomID)
	current := 0
	var hasBot, hasCaller bool
	for mxid, member := range members {
		if !member.Membership.IsInviteOrJoin() {
			continue
		}
		current++
		hasBot = hasBot || mxid == ce.Bot.GetMXID()
		hasCaller = hasCaller || mxid == ce.User.MXID
	}
	if err != nil || !hasBot || !hasCaller || current != 2 {
		ce.Reply("Use this in a management room with only you and the bot.")
		return
	}
	const usage = "Usage: `$cmdprefix inline-ack <message link> [set|clear]`"
	if len(ce.Args) < 1 || len(ce.Args) > 2 || (len(ce.Args) == 2 && ce.Args[1] != "set" && ce.Args[1] != "clear") {
		ce.Reply(usage)
		return
	}
	link, err := id.ParseMatrixURIOrMatrixToURL(ce.Args[0])
	if err != nil || link.RoomID() == "" || link.EventID() == "" {
		ce.Reply(usage)
		return
	}
	const unavailable = "That message isn't bridged to your Inline account."
	portal, err := ce.Bridge.GetPortalByMXID(ce.Ctx, link.RoomID())
	if err != nil || portal == nil {
		ce.Reply(unavailable)
		return
	}
	login, _, err := portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	if login == nil || login.UserMXID != ce.User.MXID {
		ce.Reply(unavailable)
		return
	}
	ic, ok := login.Client.(*InlineClient)
	if (err != nil && !errors.Is(err, bridgev2.ErrNotLoggedIn)) || !ok {
		ce.Reply(unavailable)
		return
	}
	part, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, link.EventID())
	if err != nil {
		ce.Reply(unavailable)
		return
	}
	chatID, messageID, err := ic.validatedTarget(portal, part)
	if err != nil {
		ce.Reply(unavailable)
		return
	}
	var action string
	if len(ce.Args) == 2 {
		action = ce.Args[1]
	}
	reply, err := ic.messageAck(ce.Ctx, sidecar.MessageAcksRequest{ChatID: chatID, MessageID: messageID}, action)
	if err != nil {
		reply = inlineMutationError(actionAck, err).Message
	}
	ce.ReplyAdvanced(reply, false, false)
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
			if rendered := ic.names.userName(profile); !strings.EqualFold(strings.TrimSpace(rendered), "you") {
				name = rendered
			}
		}
		names = append(names, name)
	}
	if !ic.ownAck(snapshot).Cleared {
		names = append(names, "you")
	}
	switch len(names) {
	case 0:
		return "Nobody has acked this message."
	case 1:
		return "Ack by " + names[0] + "."
	default:
		last := len(names) - 1
		return "Ack by " + strings.Join(names[:last], ", ") + " and " + names[last] + "."
	}
}
