package connector

import (
	"fmt"
	"slices"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
)

var commandInlinePress = &commands.FullHandler{
	Func:           fnInlinePress,
	Name:           "inline-press",
	Aliases:        []string{"ipress"},
	RequiresPortal: true,
	RequiresLogin:  true,
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionMisc,
		Description: "Press a button by label on the message you reply to",
		Args:        "<label>",
	},
}

func fnInlinePress(ce *commands.Event) {
	rel := (&event.RelatesTo{}).SetReplyTo(ce.EventID)
	reply := func(body string) {
		content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body, RelatesTo: rel}
		if _, err := ce.Bot.SendMessage(ce.Ctx, ce.OrigRoomID, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
			ce.Bridge.Log.Err(err).Msg("Failed to send Inline button notice")
		}
	}
	fail := func(body string) {
		ce.MessageStatus.Status = event.MessageStatusFail
		ce.MessageStatus.IsCertain = true
		ce.MessageStatus.ErrorReason = event.MessageStatusUnsupported
		ce.MessageStatus.Message = body
		reply(body)
	}
	evt, err := ce.Bot.GetEvent(ce.Ctx, ce.OrigRoomID, ce.EventID)
	if err != nil || evt == nil || evt.Type != event.EventMessage ||
		(evt.Content.Parsed == nil && evt.Content.ParseRaw(evt.Type) != nil) {
		fail("Couldn't read your command. Nothing was pressed.")
		return
	}
	command := evt.Content.AsMessage().RelatesTo
	if thread := command.GetThreadParent(); thread != "" {
		rel.SetThread(thread, "")
	}
	target := command.GetNonFallbackReplyTo()
	label := strings.TrimSpace(ce.RawArgs)
	if target == "" || label == "" || !slices.Equal(strings.Fields(ce.RawArgs), ce.Args) {
		fail("Reply to a bot message with " + ce.Bridge.Config.CommandPrefix + " inline-press <label>.")
		return
	}
	const unavailable = "That message isn't bridged to your Inline account."
	login, _, err := ce.Portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	if err != nil || login == nil || login.UserMXID != evt.Sender {
		fail(unavailable)
		return
	}
	ic, ok := login.Client.(*InlineClient)
	if !ok {
		fail(unavailable)
		return
	}
	row, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, target)
	if err != nil {
		fail(unavailable)
		return
	}
	chatID, messageID, err := ic.validatedTarget(ce.Portal, row)
	if err != nil {
		fail(unavailable)
		return
	}
	result, err := ic.Sidecar.PressButton(ce.Ctx, sidecar.PressButtonRequest{ChatID: chatID, MessageID: messageID, Label: label})
	if err != nil {
		status := inlineMutationError(actionPress, err)
		if !status.IsCertain {
			status.Message = "Inline didn't confirm this press. Check Inline before pressing it again."
		}
		status.Step = ce.MessageStatus.Step
		status.SendNotice = false
		*ce.MessageStatus = status
		reply(status.Message)
		return
	}
	if result.RequiresConfirmation {
		fail(fmt.Sprintf("“%s” asks for confirmation. Press it in Inline.", label))
		return
	}
	reply(fmt.Sprintf("Pressed “%s”.", label))
}
