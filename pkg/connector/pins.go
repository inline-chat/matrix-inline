package connector

import (
	"context"
	"errors"
	"slices"
	"time"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func (ic *InlineClient) forgetPins(chatID int64) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	delete(ic.pins, chatID)
}

func (ic *InlineClient) cachedPins(chatID int64) ([]int64, bool) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	pins, known := ic.pins[chatID]
	return pins, known
}

// A nil entry means refused or still being fetched. Only a pending fetch
// can publish a list: forgetPins removes the entry when the chat changes.
func (ic *InlineClient) cachePins(chatID int64, ids []int64) bool {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.pins == nil {
		ic.pins = make(map[int64][]int64)
	}
	if _, pending := ic.pins[chatID]; ids != nil && !pending {
		return false
	}
	ic.pins[chatID] = ids
	return true
}

func (ic *InlineClient) fetchPins(ctx context.Context, chatID int64) error {
	ic.cachePins(chatID, nil)
	ids, err := ic.Sidecar.ChatPins(ctx, sidecar.ChatStateRequest{ChatID: chatID})
	if isFinalInlineError(err) {
		ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", chatID).Msg("Inline refused to list pinned messages")
		return nil
	}
	if err != nil {
		ic.forgetPins(chatID)
		return err
	}
	if !ic.cachePins(chatID, ids) {
		return nil
	}
	return ic.showPins(ctx, chatID, ids)
}

func (ic *InlineClient) showPins(ctx context.Context, chatID int64, pins []int64) error {
	if pins == nil {
		return nil
	}
	br := ic.UserLogin.Bridge
	key := ic.portalKeyForChat(chatID)
	portal, err := br.GetExistingPortalByKey(ctx, key)
	if err != nil || portal == nil || portal.MXID == "" {
		return err
	}
	events := make([]id.EventID, 0, len(pins))
	// Inline returns newest first. Matrix clients append new pins.
	for _, messageID := range slices.Backward(pins) {
		eventID, err := ic.matrixEventForMessage(ctx, key, makeMessageID(chatID, messageID))
		if err != nil {
			return err
		}
		if eventID != "" {
			events = append(events, eventID)
		}
	}
	// Leave local Matrix edits alone until the visible Inline list changes.
	meta := portalIdentityMetadata(portal)
	if slices.Equal(meta.PinnedEvents, events) {
		return nil
	}
	// Leave a durable retry marker if publication or the final save fails.
	meta.PinnedEvents = []id.EventID{""}
	if err := portal.Save(ctx); err != nil {
		return err
	}
	_, err = br.Bot.SendState(ctx, portal.MXID, event.StatePinnedEvents, "", &event.Content{
		Parsed: &event.PinnedEventsEventContent{Pinned: events},
		Raw:    map[string]any{"com.beeper.exclude_from_timeline": true},
	}, time.Now())
	if err != nil {
		return err
	}
	meta.PinnedEvents = events
	return portal.Save(ctx)
}

var (
	commandInlinePin = &commands.FullHandler{
		Name: "inline-pin", RequiresPortal: true, RequiresLogin: true,
		Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Reply to a message to pin it for everyone in Inline"},
		Func: func(ce *commands.Event) { changeInlinePin(ce, false) },
	}
	commandInlineUnpin = &commands.FullHandler{
		Name: "inline-unpin", RequiresPortal: true, RequiresLogin: true,
		Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Reply to a message to unpin it for everyone in Inline"},
		Func: func(ce *commands.Event) { changeInlinePin(ce, true) },
	}
)

func changeInlinePin(ce *commands.Event, unpin bool) {
	ce.Redact()
	login, _, err := ce.Portal.FindPreferredLogin(ce.Ctx, ce.User, false)
	var client *InlineClient
	if err == nil {
		client, _ = login.Client.(*InlineClient)
	} else if !errors.Is(err, bridgev2.ErrNotLoggedIn) {
		ce.Log.Err(err).Msg("Failed to find Inline login for pin command")
	}
	if client == nil {
		ce.Reply("Your Inline account isn't connected to this room. Check that you're logged in to the bridge and that your account is in this chat.")
		return
	}
	if ce.ReplyTo == "" || len(ce.Args) > 0 {
		verb := "pin"
		if unpin {
			verb = "unpin"
		}
		ce.Reply("Reply to the message you want to %s with `$cmdprefix inline-%s`.", verb, verb)
		return
	}
	target, err := ce.Bridge.DB.Message.GetPartByMXID(ce.Ctx, ce.ReplyTo)
	if err != nil {
		ce.Log.Err(err).Msg("Failed to look up pin command target")
		ce.Reply("Couldn't look up that message. Try again.")
		return
	}
	chatID, messageID, err := client.validatedTarget(ce.Portal, target)
	if err != nil {
		ce.Reply("That message isn't bridged to Inline.")
		return
	}
	if chatID != portalChatID(ce.Portal.PortalKey) {
		ce.Reply("Messages inside a Matrix thread can't be pinned or unpinned from here. Use Inline instead.")
		return
	}
	if err := client.Sidecar.PinMessage(ce.Ctx, sidecar.PinMessageRequest{ChatID: chatID, MessageID: messageID, Unpin: unpin}); err != nil {
		ce.Log.Err(err).Bool("unpin", unpin).Msg("Failed to change Inline pin")
		ce.Reply("%s", inlineMutationError(actionPin, err).Message)
		return
	}
	if unpin {
		ce.Reply("Unpinned in Inline.")
	} else {
		ce.Reply("Pinned in Inline.")
	}
}
