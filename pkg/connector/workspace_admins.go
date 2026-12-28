package connector

import (
	"context"
	"maps"
	"strconv"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// workspaceDeleteLevel is the Matrix power level needed to redact other
// people's messages in a workspace chat. Inline only lets workspace admins
// and owners delete those, so only they get it.
const workspaceDeleteLevel = 50

// Only restore levels that this bridge changed. A Matrix user and their ghost
// can have different existing grants, even when they share an Inline identity.
type deleteGrant struct {
	UserID    int64 `json:"user_id"`
	Previous  int   `json:"previous,omitempty"`
	Inherited bool  `json:"inherited,omitempty"`
}

func (ic *InlineClient) allowRoomActions(members *bridgev2.ChatMemberList) {
	if members == nil {
		return
	}
	if members.PowerLevels == nil {
		members.PowerLevels = &bridgev2.PowerLevelOverrides{}
	}
	previous := members.PowerLevels.Custom
	members.PowerLevels.Custom = func(pl *event.PowerLevelsEventContent) bool {
		// The workspace rule goes first, as it can lower a demoted admin.
		changed := previous != nil && previous(pl)
		// Matrix only lets someone remove members below their own level.
		level := max(pl.UsersDefault+1, 0)
		if level >= min(pl.Ban(), pl.StateDefault()) || level == pl.Redact() || level == pl.EventsDefault || level == pl.Invite() {
			return changed
		}
		for eventType, required := range pl.Events {
			if required == level && eventType != event.StateRoomName.Type { // Don't unlock other events.
				return changed
			}
		}
		bot, user := ic.UserLogin.Bridge.Bot.GetMXID(), ic.UserLogin.UserMXID
		for other, current := range pl.Users {
			// Someone an admin placed between the two levels would gain both actions.
			if other != bot && other != user && current >= level && current < max(pl.Kick(), pl.GetEventLevel(event.StateRoomName)) {
				return changed
			}
		}
		levels := bridgev2.PowerLevelOverrides{Events: map[event.Type]int{event.StateRoomName: level}, Kick: &level}
		changed = levels.Apply(bot, pl) || changed
		current := pl.GetUserLevel(user)
		return current >= 0 && current == pl.UsersDefault && pl.EnsureUserLevelAs(bot, user, level) || changed
	}
}

// applyWorkspaceDeleteRule makes the room match Inline's delete rule, so
// Matrix clients only offer deleting someone else's message to admins. If the
// roles can't be read, the room keeps its levels and Inline still enforces it.
func (ic *InlineClient) applyWorkspaceDeleteRule(ctx context.Context, spaceID, chatID int64, members *bridgev2.ChatMemberList) {
	admins, err := ic.workspaceAdminSet(ctx, spaceID)
	if err != nil {
		ic.loginLog().Debug().Err(err).Int64("space_id", spaceID).Msg("Couldn't read workspace roles; leaving room power levels as they are")
		return
	}
	login := ic.UserLogin
	portal, err := login.Bridge.GetPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		ic.loginLog().Warn().Err(err).Msg("Couldn't load workspace delete grants")
		return
	}
	level := workspaceDeleteLevel
	members.PowerLevels = &bridgev2.PowerLevelOverrides{}
	if len(members.MemberMap) > 0 {
		members.PowerLevels.Redact = &level
	}
	members.PowerLevels.Custom = func(pl *event.PowerLevelsEventContent) bool {
		bot := login.Bridge.Bot.GetMXID()
		meta := portalIdentityMetadata(portal)
		grants := make(map[id.UserID]deleteGrant)
		maps.Copy(grants, meta.DeleteGrants)
		changed := false
		for mxid, grant := range grants {
			admin, known := admins[grant.UserID]
			if !known {
				continue
			}
			if pl.GetUserLevel(mxid) != level {
				// A manual change, or confirmation of a previous successful removal.
				delete(grants, mxid)
			} else if !admin {
				previous := grant.Previous
				if grant.Inherited {
					previous = pl.UsersDefault
				}
				// Retain the grant until another read confirms the write succeeded.
				if pl.EnsureUserLevelAs(bot, mxid, previous) {
					changed = true
				}
			}
		}
		// Preserve verified demotions even if we cannot persist a promotion.
		var promoted []id.UserID
		for userID, admin := range admins {
			if !admin {
				continue
			}
			sender := makeUserID(strconv.FormatInt(userID, 10))
			if _, participant := members.MemberMap[sender]; !participant {
				continue
			}
			ids := []id.UserID{login.Bridge.Matrix.GhostIntent(sender).GetMXID()}
			if ic.IsThisUser(ctx, sender) {
				if login.User.DoublePuppet(ctx) != nil {
					ids = ids[:0]
				}
				ids = append(ids, login.UserMXID)
			}
			for _, mxid := range ids {
				current := pl.GetUserLevel(mxid)
				if current < level && pl.EnsureUserLevelAs(bot, mxid, level) {
					grants[mxid] = deleteGrant{UserID: userID, Previous: current, Inherited: current == pl.UsersDefault}
					promoted = append(promoted, mxid)
				}
			}
		}
		if !maps.Equal(grants, meta.DeleteGrants) {
			previous := meta.DeleteGrants
			meta.DeleteGrants = grants
			if err := portal.Save(ctx); err != nil {
				// Never publish a grant we could not reverse after restart.
				meta.DeleteGrants = previous
				for _, mxid := range promoted {
					pl.SetUserLevel(mxid, grants[mxid].Previous)
				}
				ic.loginLog().Warn().Err(err).Msg("Couldn't save workspace delete grants")
				return changed
			}
		}
		return changed || len(promoted) > 0
	}
}

// workspaceAdminSet maps workspace members to whether they are an admin or
// owner. Users whose role is unknown are left out. The result is cached until a
// member of that workspace changes.
func (ic *InlineClient) workspaceAdminSet(ctx context.Context, spaceID int64) (map[int64]bool, error) {
	ic.workspaceAdminsMu.Lock()
	defer ic.workspaceAdminsMu.Unlock()
	cached, ok := ic.workspaceAdmins[spaceID]
	if ok {
		return cached, nil
	}
	admins := make(map[int64]bool)
	limit := uint32(500)
	cursor := ""
	complete := false
	for range 1000 {
		page, err := ic.Sidecar.SpaceMembers(ctx, sidecar.SpaceMembersRequest{SpaceID: spaceID, Limit: &limit, Cursor: cursor, Refresh: cursor == ""})
		if err != nil {
			return nil, err
		}
		for _, member := range page.Members {
			if member.Role != nil {
				switch *member.Role {
				case "admin", "owner":
					admins[member.UserID] = true
				case "member":
					admins[member.UserID] = false
				}
			}
		}
		complete = page.Complete
		if complete || page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if !complete {
		// A partial roster can grant delete rights but cannot confirm a demotion.
		maps.DeleteFunc(admins, func(_ int64, admin bool) bool { return !admin })
	}
	if ic.workspaceAdmins == nil {
		ic.workspaceAdmins = make(map[int64]map[int64]bool)
	}
	ic.workspaceAdmins[spaceID] = admins
	return admins, nil
}

func (ic *InlineClient) forgetWorkspaceAdmins(spaceID int64) {
	ic.workspaceAdminsMu.Lock()
	delete(ic.workspaceAdmins, spaceID)
	ic.workspaceAdminsMu.Unlock()
}
