package connector

import (
	"context"
	"errors"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const privateRoomHint = "For privacy, send this command with a message link in your private bridge management room."

func privateManagementRoom(ce *commands.Event) bool {
	return ce.Portal == nil && ce.OrigRoomID == ce.User.ManagementRoom && privateCommandRoom(ce)
}

// Replies can contain names or links visible only to this login. Avoid
// redirected commands, unclear membership and rooms shared with other people.
// A portal also contains the bridge's own virtual users.
func privateCommandRoom(ce *commands.Event) bool {
	if ce.Sudo || ce.OrigRoomID == "" || ce.OrigRoomID != ce.RoomID {
		return false
	}
	members, err := commandMembers(ce)
	if err != nil {
		return false
	}
	bot := ce.Bridge.Bot.GetMXID()
	for _, mxid := range []id.UserID{ce.User.MXID, bot} {
		if member := members[mxid]; member == nil || member.Membership != event.MembershipJoin {
			return false
		}
	}
	for user, member := range members {
		if member == nil || user == "" {
			return false
		}
		switch member.Membership {
		case event.MembershipLeave, event.MembershipBan, event.MembershipKnock:
			continue
		case event.MembershipJoin, event.MembershipInvite:
		default:
			return false
		}
		if user == ce.User.MXID || user == bot {
			continue
		}
		if ce.Portal != nil {
			if _, ghost := ce.Bridge.Matrix.ParseGhostMXID(user); ghost {
				continue
			}
		}
		return false
	}
	return true
}

type commandStateReader interface {
	State(context.Context, id.RoomID) (mautrix.RoomStateMap, error)
}

// Two members alone don't imply a private room. Fetch the access rules
// and members together, including invitations since the last cached sync.
func commandMembers(ce *commands.Event) (map[id.UserID]*event.MemberEventContent, error) {
	ctx, cancel := context.WithTimeout(ce.Ctx, 5*time.Second)
	defer cancel()
	reader, _ := ce.Bridge.Matrix.(commandStateReader)
	if bot, ok := ce.Bridge.Bot.(appserviceIntent); ok {
		if bot.Matrix() == nil || bot.Matrix().Client == nil {
			return nil, errors.New("missing room state reader")
		}
		reader = bot.Matrix().Client
	}
	if reader == nil {
		return nil, errors.New("missing room state reader")
	}
	state, err := reader.State(ctx, ce.OrigRoomID)
	if err != nil {
		return nil, err
	}
	rules := state[event.StateJoinRules][""]
	if rules == nil || rules.Content.AsJoinRules().JoinRule != event.JoinRuleInvite {
		return nil, errors.New("private commands require an invite-only room")
	}
	// Without a visibility event, Matrix uses shared history.
	if history := state[event.StateHistoryVisibility][""]; history != nil {
		switch history.Content.AsHistoryVisibility().HistoryVisibility {
		case event.HistoryVisibilityShared, event.HistoryVisibilityInvited, event.HistoryVisibilityJoined:
		default:
			return nil, errors.New("room history is public or unknown")
		}
	}
	members := make(map[id.UserID]*event.MemberEventContent, len(state[event.StateMember]))
	for mxid, member := range state[event.StateMember] {
		if member == nil {
			return nil, errors.New("missing room member")
		}
		members[id.UserID(mxid)] = member.Content.AsMember()
	}
	return members, nil
}

// The command processor supplies GetReplyTo, which includes the fallback
// supplied by Matrix clients for plain thread messages. A fallback is not the
// user's choice of a target. If encryption prevents another read, use a link.
func originalCommand(ce *commands.Event) *event.MessageEventContent {
	evt, err := ce.Bot.GetEvent(ce.Ctx, ce.OrigRoomID, ce.EventID)
	if err != nil || evt == nil || evt.Type != event.EventMessage || evt.ID != ce.EventID || evt.Sender != ce.User.MXID || evt.RoomID != ce.OrigRoomID {
		return nil
	}
	msg, _ := evt.Content.Parsed.(*event.MessageEventContent)
	return msg
}

func explicitReply(ce *commands.Event) bool {
	msg := originalCommand(ce)
	return msg != nil && msg.RelatesTo.GetNonFallbackReplyTo() == ce.ReplyTo && ce.ReplyTo != ""
}

type commandTarget struct {
	client            *InlineClient
	portal            *bridgev2.Portal
	row               *database.Message
	chatID, messageID int64
	args              []string
}

// A command can target a message by link in the management room or by an
// explicit reply in a private portal. A default login never substitutes for
// the account owning the addressed room.
func resolveCommandTarget(ce *commands.Event, replyUsage, linkUsage string, validArgs func([]string) bool) *commandTarget {
	const unavailable = "That message isn't bridged to your Inline account."
	const retry = "Couldn't look up that message. Try again."
	portal, target, args := ce.Portal, ce.ReplyTo, ce.Args
	if portal != nil {
		valid := target != "" && ce.OrigRoomID == portal.MXID && validArgs(args)
		private := valid && privateCommandRoom(ce) && explicitReply(ce)
		ce.Redact()
		if !valid {
			ce.Reply(replyUsage)
			return nil
		}
		if !private {
			ce.Reply(privateRoomHint)
			return nil
		}
	} else {
		if !privateManagementRoom(ce) {
			ce.Reply("Send this in your management room, with nobody there but you and the bridge bot.")
			return nil
		}
		if len(args) == 0 || !validArgs(args[1:]) {
			ce.Reply(linkUsage)
			return nil
		}
		link, err := id.ParseMatrixURIOrMatrixToURL(args[0])
		if err != nil || link.RoomID() == "" || link.EventID() == "" {
			ce.Reply(linkUsage)
			return nil
		}
		portal, err = ce.Bridge.GetPortalByMXID(ce.Ctx, link.RoomID())
		if err != nil {
			ce.Log.Err(err).Msg("Failed to resolve Inline command room")
			ce.Reply(retry)
			return nil
		}
		if portal == nil || portal.MXID != link.RoomID() {
			ce.Reply(unavailable)
			return nil
		}
		target, args = link.EventID(), args[1:]
	}
	if ce.User.GetDefaultLogin() == nil {
		ce.Reply("You aren't logged in to Inline. Log in through the bridge bot first.")
		return nil
	}
	reject := func() {
		if ce.Portal != nil {
			ce.Reply(unavailable + " Reply to a bridged message in a chat your Inline account can access.")
		} else {
			ce.Reply(unavailable)
		}
	}
	client := commandClient(ce, portal)
	if client == nil {
		reject()
		return nil
	}
	if !client.IsLoggedIn() {
		ce.Reply("Your Inline account isn't connected. If it doesn't reconnect, log in again through the bridge bot.")
		return nil
	}
	part, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, target)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to resolve Inline command message")
		ce.Reply(retry)
		return nil
	}
	chatID, messageID, err := client.validatedTarget(portal, part)
	if err != nil || part.MXID != target || part.HasFakeMXID() || client.removedFromChat(chatID) {
		reject()
		return nil
	}
	return &commandTarget{client: client, portal: portal, row: part, chatID: chatID, messageID: messageID, args: args}
}

// Looking up a target or opening a room can take several round trips.
func canSendPrivateResult(ce *commands.Event) bool {
	if privateCommandRoom(ce) {
		return true
	}
	ce.Reply("I couldn't verify that this room is still private, so I withheld the result.")
	return false
}

func replyPrivate(ce *commands.Event, format string, args ...any) {
	if canSendPrivateResult(ce) {
		ce.Reply(format, args...)
	}
}

func (target *commandTarget) reply(ce *commands.Event, text string) {
	if !canSendPrivateResult(ce) {
		return
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: text}
	fitMatrixContentText(content, "")
	if ce.Portal != nil {
		content.RelatesTo = (&event.RelatesTo{}).SetReplyTo(target.row.MXID)
		if target.row.ThreadRoot != "" {
			if scope, err := target.client.threadReadScope(ce.Ctx, target.row.Room, target.chatID, target.row.ThreadRoot); err == nil {
				content.RelatesTo.SetThread(scope.threadRoot, "")
			}
		}
	}
	if _, err := ce.Bot.SendMessage(ce.Ctx, ce.OrigRoomID, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
		ce.Log.Err(err).Msg("Failed to reply to Inline command")
	}
}

// Resolve the owner of the portal, even if the user has several logins.
func commandClient(ce *commands.Event, portal *bridgev2.Portal) *InlineClient {
	login := ce.Bridge.GetCachedUserLoginByID(portal.Receiver)
	if login == nil || login.UserMXID != ce.User.MXID {
		return nil
	}
	client, ok := login.Client.(*InlineClient)
	if !ok || client.UserLogin != login || client.Sidecar == nil {
		return nil
	}
	return client
}
