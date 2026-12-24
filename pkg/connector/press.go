package connector

import (
	"context"
	"fmt"
	"strconv"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

var commandInlinePress = &commands.FullHandler{
	Func:           fnInlinePress,
	Name:           "inline-press",
	Aliases:        []string{"ipress"},
	RequiresPortal: true,
	RequiresLogin:  true,
	Help: commands.HelpMeta{
		Section:     commands.HelpSectionMisc,
		Description: "Press a numbered button on the message you reply to",
		Args:        "<number>",
	},
}

type pendingPress struct {
	room            id.RoomID
	command, thread id.EventID
	label           string
	since           time.Time
}

func (p pendingPress) notice(ctx context.Context, br *bridgev2.Bridge, body string) {
	rel := (&event.RelatesTo{}).SetReplyTo(p.command)
	if p.thread != "" {
		rel.SetThread(p.thread, "")
	}
	content := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body, RelatesTo: rel}
	if _, err := br.Bot.SendMessage(ctx, p.room, event.EventMessage, &event.Content{Parsed: content}, nil); err != nil {
		br.Log.Err(err).Msg("Failed to send Inline button notice")
	}
}

func fnInlinePress(ce *commands.Event) {
	p := pendingPress{room: ce.OrigRoomID, command: ce.EventID}
	reply := func(body string) { p.notice(ce.Ctx, ce.Bridge, body) }
	evt, err := ce.Bot.GetEvent(ce.Ctx, p.room, p.command)
	if err != nil || evt == nil || evt.ID != p.command || evt.Type != event.EventMessage ||
		(evt.RoomID != "" && evt.RoomID != p.room) ||
		(evt.Content.Parsed == nil && evt.Content.ParseRaw(evt.Type) != nil) {
		reply("Couldn't read your command. Nothing was pressed.")
		return
	}
	rel := evt.Content.AsMessage().RelatesTo
	p.thread = rel.GetThreadParent()
	target := rel.GetNonFallbackReplyTo()
	var number int
	if len(ce.Args) == 1 {
		number, err = strconv.Atoi(ce.Args[0])
	}
	if err != nil || target == "" || number < 1 {
		reply("Reply to a bot message with " + ce.Bridge.Config.CommandPrefix + " inline-press <number>.")
		return
	}
	const unavailable = "That message isn't bridged to your Inline account."
	login, _, err := ce.Portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	if err != nil || login == nil {
		reply(unavailable)
		return
	}
	ic, ok := login.Client.(*InlineClient)
	if !ok {
		reply(unavailable)
		return
	}
	row, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, target)
	if err != nil {
		reply(unavailable)
		return
	}
	chatID, messageID, err := ic.validatedTarget(ce.Portal, row)
	if err != nil {
		reply(unavailable)
		return
	}
	reply(ic.pressButton(ce.Ctx, p, sidecar.PressButtonRequest{ChatID: chatID, MessageID: messageID, Number: number}))
}

func (ic *InlineClient) pressButton(ctx context.Context, p pendingPress, request sidecar.PressButtonRequest) string {
	// An answer can arrive on the event stream before the HTTP response.
	ic.pressMu.Lock()
	defer ic.pressMu.Unlock()
	result, err := ic.Sidecar.PressButton(ctx, request)
	if err != nil {
		status := inlineMutationError(actionPress, err)
		if !status.IsCertain {
			return "Inline didn't confirm this press. Check Inline before pressing it again."
		}
		return status.Message
	}
	if result.InteractionID == nil {
		return fmt.Sprintf("“%s” asks for confirmation. Press it in Inline.", result.Label)
	}
	if *result.InteractionID == 0 {
		return "Nobody got the press: the bot is no longer in this chat."
	}
	if ic.presses == nil {
		ic.presses = make(map[int64]pendingPress)
	}
	p.label, p.since = result.Label, time.Now()
	// Bots need not answer. Prune old entries as new presses arrive.
	for key, old := range ic.presses {
		if p.since.Sub(old.since) > pendingSendTimeout {
			delete(ic.presses, key)
		}
	}
	ic.presses[*result.InteractionID] = p
	return fmt.Sprintf("Pressed “%s”.", result.Label)
}

func (ic *InlineClient) answerPress(ctx context.Context, answer *sidecar.MessageActionAnsweredEvent) {
	ic.pressMu.Lock()
	p, ok := ic.presses[answer.InteractionID]
	delete(ic.presses, answer.InteractionID)
	ic.pressMu.Unlock()
	if ok && answer.Toast != nil && *answer.Toast != "" {
		p.notice(ctx, ic.UserLogin.Bridge, fmt.Sprintf("Answer to “%s”: %s", p.label, *answer.Toast))
	}
}
