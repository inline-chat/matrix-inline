package connector

import (
	"context"
	"slices"
	"time"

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
