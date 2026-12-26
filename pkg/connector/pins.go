package connector

import (
	"context"
	"errors"
	"slices"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// GetChat includes pins but creates a dialog if none exists. Both flags
// are always present in encoded dialogs, even if false, and absent on
// synthetic rows created from message updates or the accessible catalog.
func pinDialog(d sidecar.DialogRecord) bool {
	return d.StructureKnown && d.Archived != nil && d.Pinned != nil
}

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
	meta := portalIdentityMetadata(portal)
	if meta.PendingPins == nil && slices.Equal(meta.PinnedEvents, events) {
		return nil
	}

	// Matrix has one list for all pins. Never erase unrelated local pins
	// when Inline's list changes. An unreadable state is not an empty list.
	reader, ok := br.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return errors.New("cannot read Matrix pin state")
	}
	state, err := reader.GetStateEvent(ctx, portal.MXID, event.StatePinnedEvents, "")
	var current []id.EventID
	if err == nil && state != nil {
		if state.Content.Parsed == nil {
			if err := state.Content.ParseRaw(event.StatePinnedEvents); err != nil {
				return err
			}
		}
		parsed, ok := state.Content.Parsed.(*event.PinnedEventsEventContent)
		if !ok {
			return errors.New("unexpected Matrix pin content")
		}
		current = parsed.Pinned
	} else if !errors.Is(err, mautrix.MNotFound) {
		if err == nil {
			return errors.New("missing Matrix pin state")
		}
		return err
	}
	owned := make(map[id.EventID]bool)
	for _, e := range meta.PinnedEvents {
		owned[e] = true
	}
	if meta.PendingPins != nil {
		for _, e := range *meta.PendingPins {
			owned[e] = true
		}
	}
	for _, e := range events {
		owned[e] = true
	}
	merged := make([]id.EventID, 0, len(current)+len(events))
	for _, e := range current {
		if !owned[e] {
			merged = append(merged, e)
		}
	}
	merged = append(merged, events...)
	if !slices.Equal(current, merged) {
		// Record exactly what may have been published across a crash.
		previous := meta.PendingPins
		meta.PendingPins = &events
		if err := portal.Save(ctx); err != nil {
			meta.PendingPins = previous
			return err
		}
		_, err = br.Bot.SendState(ctx, portal.MXID, event.StatePinnedEvents, "", &event.Content{
			Parsed: &event.PinnedEventsEventContent{Pinned: merged},
			Raw:    map[string]any{"com.beeper.exclude_from_timeline": true},
		}, time.Now())
		if err != nil {
			return err
		}
	}
	previous, pending := meta.PinnedEvents, meta.PendingPins
	meta.PinnedEvents, meta.PendingPins = events, nil
	if err := portal.Save(ctx); err != nil {
		meta.PinnedEvents, meta.PendingPins = previous, pending
		return err
	}
	return nil
}

var (
	commandInlinePin = &commands.FullHandler{
		Name: "inline-pin", RequiresLogin: true,
		Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Reply to a message to pin it for everyone in Inline"},
		Func: func(ce *commands.Event) { changeInlinePin(ce, false) },
	}
	commandInlineUnpin = &commands.FullHandler{
		Name: "inline-unpin", RequiresLogin: true,
		Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Reply to a message to unpin it for everyone in Inline"},
		Func: func(ce *commands.Event) { changeInlinePin(ce, true) },
	}
)

func changeInlinePin(ce *commands.Event, unpin bool) {
	verb := "pin"
	if unpin {
		verb = "unpin"
	}
	target := resolveCommandTarget(ce, "Reply to the message you want to "+verb+" with `$cmdprefix inline-"+verb+"`.",
		"Usage: `$cmdprefix inline-"+verb+" <message link>`",
		func(args []string) bool { return len(args) == 0 })
	if target == nil {
		return
	}
	if target.chatID != portalChatID(target.portal.PortalKey) || target.row.ThreadRoot != "" {
		replyPrivate(ce, "Messages inside a Matrix thread can't be pinned or unpinned from here. Use Inline instead.")
		return
	}
	if err := target.client.Sidecar.PinMessage(ce.Ctx, sidecar.PinMessageRequest{ChatID: target.chatID, MessageID: target.messageID, Unpin: unpin}); err != nil {
		ce.Log.Err(err).Bool("unpin", unpin).Msg("Failed to change Inline pin")
		replyPrivate(ce, "%s", inlineMutationError(actionPin, err).Message)
		return
	}
	target.client.forgetPins(target.chatID)
	if unpin {
		replyPrivate(ce, "Unpinned in Inline.")
	} else {
		replyPrivate(ce, "Pinned in Inline.")
	}
}
