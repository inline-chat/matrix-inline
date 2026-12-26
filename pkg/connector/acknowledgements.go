package connector

import (
	"context"
	"errors"
	"strconv"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2/commands"
)

var commandInlineAck = &commands.FullHandler{
	Func: fnInlineAck, Name: "inline-ack", Aliases: []string{"iack"},
	Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Check or change acks by reply in a bridged room or by link in your management room", Args: "[<message link>] [set|clear]"},
}

func fnInlineAck(ce *commands.Event) {
	target := resolveCommandTarget(ce,
		"Reply to an Inline message with `$cmdprefix inline-ack [set|clear]`.",
		"Usage: `$cmdprefix inline-ack <message link> [set|clear]`",
		func(args []string) bool {
			return len(args) == 0 || (len(args) == 1 && (args[0] == "set" || args[0] == "clear"))
		})
	if target == nil {
		return
	}
	var action string
	if len(target.args) == 1 {
		action = target.args[0]
	}
	reply, err := target.client.messageAck(ce.Ctx, sidecar.MessageAcksRequest{ChatID: target.chatID, MessageID: target.messageID}, action)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to process inline-ack")
		reply = inlineMutationError(actionAck, err).Message
	}
	target.reply(ce, reply)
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
	actor, err := strconv.ParseInt(ic.AccountID, 10, 64)
	if err != nil || actor <= 0 {
		return "", errors.New("missing Inline user for acknowledgement")
	}
	err = ic.Sidecar.AcknowledgeMessage(ctx, sidecar.AcknowledgeMessageRequest{MessageAcksRequest: target, ActorID: actor, Clear: clear, ExpectedRevision: own.Revision})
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
