package connector

import (
	"errors"
	"fmt"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"
)

var commandInlinePress = &commands.FullHandler{
	Func:    fnInlinePress,
	Name:    "inline-press",
	Aliases: []string{"ipress"},
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionMisc,
		Description: "Press a bot button by message link and label",
		Args:        "<message link> <label>",
	},
}

func fnInlinePress(ce *commands.Event) {
	const usage = "In your private chat with the bridge bot, send: inline-press <message link> <label>"
	if ce.OrigRoomID != ce.User.ManagementRoom || len(ce.Args) < 2 {
		ce.ReplyAdvanced(usage, false, false)
		return
	}
	if ce.Sudo {
		ce.ReplyAdvanced("Buttons can't be pressed through sudo. Nothing was pressed.", false, false)
		return
	}
	link, err := id.ParseMatrixURIOrMatrixToURL(ce.Args[0])
	if err != nil || link.RoomID() == "" || link.EventID() == "" {
		ce.ReplyAdvanced(usage, false, false)
		return
	}
	const unavailable = "That message isn't bridged to your Inline account."
	portal, err := ce.Bridge.GetPortalByMXID(ce.Ctx, link.RoomID())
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
	row, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, link.EventID())
	chatID, messageID, invalid := ic.validatedTarget(portal, row)
	if err != nil || invalid != nil {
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
