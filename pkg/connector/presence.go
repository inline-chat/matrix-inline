package connector

import (
	"context"
	"errors"
	"strconv"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const (
	maxPresenceUsers = 256
	presenceInterval = 30 * time.Second
	presenceExpiry   = 2 * time.Minute
)

type ghostPresence struct {
	state, previous    event.Presence
	updated, attempted time.Time
}

// Status events are live-only. Keep the latest one for each ghost and do
// homeserver I/O outside the ordered, durable message delivery loop.
func (ic *InlineClient) queuePresence(status *sidecar.UserStatusChangedEvent, now time.Time) {
	if !ic.bridgePresence || status.IsOnline == nil || status.UserID <= 0 || strconv.FormatInt(status.UserID, 10) == ic.AccountID {
		return
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if !ic.loggedIn || ic.presenceDisabled {
		return
	}
	if ic.presence == nil {
		ic.presence = make(map[int64]ghostPresence)
	}
	item, exists := ic.presence[status.UserID]
	if !exists && len(ic.presence) >= maxPresenceUsers {
		return
	}
	item.updated = now
	item.state = event.PresenceOffline
	if *status.IsOnline {
		item.state = event.PresenceOnline
	}
	ic.presence[status.UserID] = item
}

func (ic *InlineClient) nextPresence(now time.Time) (int64, event.Presence) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	var user int64
	var selected ghostPresence
	for userID, p := range ic.presence {
		if !ic.loggedIn || now.Sub(p.updated) > presenceExpiry {
			delete(ic.presence, userID)
			continue
		}
		if !p.updated.After(p.attempted) || now.Sub(p.attempted) < presenceInterval {
			continue
		}
		if p.state == p.previous && p.updated.Sub(p.attempted) < presenceExpiry {
			continue
		}
		if user == 0 || p.updated.Before(selected.updated) {
			user, selected = userID, p
		}
	}
	if user != 0 {
		selected.previous, selected.attempted = selected.state, now
		ic.presence[user] = selected
	}
	return user, selected.state
}

func (ic *InlineClient) presenceLoop(ctx context.Context) {
	defer ic.wg.Done()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	defer func() {
		ic.mu.Lock()
		ic.presence = nil
		ic.mu.Unlock()
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			user, state := ic.nextPresence(time.Now())
			if user == 0 {
				continue
			}
			err := ic.projectPresence(ctx, user, state)
			if errors.Is(err, mautrix.MUnrecognized) {
				ic.mu.Lock()
				ic.presenceDisabled = true
				ic.mu.Unlock()
				ic.loginLog().Debug().Msg("Homeserver does not support ghost presence")
				return
			}
			if err != nil && ctx.Err() == nil {
				ic.loginLog().Debug().Err(err).Msg("Skipped Inline ghost presence")
			}
		}
	}
}

func (ic *InlineClient) projectPresence(parent context.Context, user int64, state event.Presence) error {
	if !ic.bridgeReady() || !ic.bridgePresence || !ic.IsLoggedIn() {
		return nil
	}
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	br := ic.UserLogin.Bridge
	ghost, err := br.GetExistingGhostByID(ctx, makeUserID(strconv.FormatInt(user, 10)))
	if err != nil || ghost == nil {
		return err
	}
	intent, ok := ghost.Intent.(appserviceIntent)
	if !ok || intent.Matrix() == nil || intent.Matrix().Client == nil {
		return nil
	}
	client := intent.Matrix().Client
	if client.UserID == "" || client.UserID != ghost.Intent.GetMXID() || client.UserID == ic.UserLogin.UserMXID || client.UserID == br.Bot.GetMXID() {
		return nil
	}

	// Presence is global to the Matrix identity. Check every joined room,
	// including unencrypted ones. A shared ghost may have other audiences.
	rooms, err := client.JoinedRooms(ctx)
	if err != nil || rooms == nil || len(rooms.JoinedRooms) == 0 {
		return err
	}
	for _, room := range rooms.JoinedRooms {
		portal, err := br.DB.Portal.GetByMXID(ctx, room)
		if err != nil || portal == nil || portal.Receiver != ic.UserLogin.ID {
			return err
		}
		chat := portalChatID(portal.PortalKey)
		dialog, known := ic.cachedDialog(chat)
		if chat == 0 || !known || ic.removedFromChat(chat) || !ic.shouldProjectDialog(ctx, dialog) {
			return nil
		}
		members, err := client.JoinedMembers(ctx, room)
		if err != nil || members == nil {
			return err
		}
		if _, ok := members.Joined[ic.UserLogin.UserMXID]; !ok {
			return nil
		}
		if _, ok := members.Joined[client.UserID]; !ok {
			return nil
		}
		for mxid := range members.Joined {
			if mxid != ic.UserLogin.UserMXID && mxid != client.UserID && mxid != br.Bot.GetMXID() && !br.IsGhostMXID(mxid) {
				return nil
			}
		}
	}
	// The Matrix client API sets last activity itself. Never copy a private
	// last-online time to a status message or synthesize one for unknown state.
	return client.SetPresence(ctx, mautrix.ReqPresence{Presence: state})
}
