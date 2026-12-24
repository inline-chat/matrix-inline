package connector

import (
	"errors"
	"fmt"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

var commandInlinePress = &commands.FullHandler{
	Func:    fnInlinePress,
	Name:    "inline-press",
	Aliases: []string{"ipress"},
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionMisc,
		Description: "In your private chat with the bridge bot, send the line shown under the button's message",
		Args:        "<account/chat/message> <label>",
	},
}

func fnInlinePress(ce *commands.Event) {
	const usage = "In your private chat with the bridge bot, send the line shown under the button's message: inline-press <account/chat/message> <label>"
	if ce.OrigRoomID != ce.User.ManagementRoom || len(ce.Args) < 2 {
		ce.ReplyAdvanced(usage, false, false)
		return
	}
	if ce.Sudo {
		ce.ReplyAdvanced("Buttons can't be pressed through sudo. Nothing was pressed.", false, false)
		return
	}
	account, ref, ok := strings.Cut(ce.Args[0], "/")
	chat, message, err := parseMessageID(networkid.MessageID(ref))
	if !ok || account == "" || err != nil {
		ce.ReplyAdvanced(usage, false, false)
		return
	}
	const unavailable = "That message isn't bridged to your Inline account."
	row, err := ce.Bridge.DB.Message.GetFirstPartByID(ce.Ctx, networkid.UserLoginID(account), makeMessageID(chat, message))
	if err != nil || row == nil {
		ce.ReplyAdvanced(unavailable, false, false)
		return
	}
	portal, err := ce.Bridge.GetExistingPortalByKey(ce.Ctx, row.Room)
	if err != nil || portal == nil {
		ce.ReplyAdvanced(unavailable, false, false)
		return
	}
	login, _, err := portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	var ic *InlineClient
	if err == nil && login != nil {
		ic, _ = login.Client.(*InlineClient)
	}
	if ic == nil {
		ce.ReplyAdvanced(unavailable, false, false)
		return
	}
	chatID, messageID, invalid := ic.validatedTarget(portal, row)
	if invalid != nil {
		ce.ReplyAdvanced(unavailable, false, false)
		return
	}
	_, label, _ := strings.Cut(ce.RawArgs, ce.Args[0])
	label = strings.TrimSpace(label)
	result, err := ic.Sidecar.PressButton(ce.Ctx, sidecar.PressButtonRequest{ChatID: chatID, MessageID: messageID, Label: label})
	if err != nil {
		status := inlineMutationError(actionPress, err)
		var adapterErr *sidecar.Error
		if !errors.As(err, &adapterErr) || adapterErr.Category == "CommitOutcomeUnknown" {
			status.Message = "Inline didn't confirm this press. Check Inline before pressing it again."
		}
		ce.ReplyAdvanced(status.Message, false, false)
		return
	}
	if result.RequiresConfirmation {
		ce.ReplyAdvanced(fmt.Sprintf("“%s” asks for confirmation. Press it in Inline.", label), false, false)
		return
	}
	ce.ReplyAdvanced(fmt.Sprintf("Pressed “%s”.", label), false, false)
}
