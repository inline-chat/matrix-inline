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
		seen := make(map[int64]bool)
		maps.Copy(seen, meta.DeleteAdmins)
		changed := false
		for userID, admin := range admins {
			if admin {
				seen[userID] = true
			} else if !seen[userID] {
				continue
			}
			sender := makeUserID(strconv.FormatInt(userID, 10))
			_, participant := members.MemberMap[sender]
			ids := []id.UserID{login.Bridge.Matrix.GhostIntent(sender).GetMXID()}
			if ic.IsThisUser(ctx, sender) {
				if admin && participant && login.User.DoublePuppet(ctx) != nil {
					ids = ids[:0]
				}
				ids = append(ids, login.UserMXID)
			}
			// Keep a demoted admin until a later read confirms the send succeeded.
			heldLevel := false
			for _, mxid := range ids {
				current := pl.GetUserLevel(mxid)
				if admin && participant && current < level {
					changed = pl.EnsureUserLevelAs(bot, mxid, level) || changed
				} else if !admin && current == level {
					heldLevel = true
					changed = pl.EnsureUserLevelAs(bot, mxid, pl.UsersDefault) || changed
				}
			}
			if !admin && !heldLevel {
				delete(seen, userID)
			}
		}
		meta.DeleteAdmins = seen
		if err := portal.Save(ctx); err != nil {
			ic.loginLog().Warn().Err(err).Msg("Couldn't save workspace delete grants")
		}
		return changed
	}
}

// workspaceAdminSet maps workspace members to whether they are an admin or
// owner. Users whose role is unknown are left out. The result is cached until a
// member of that workspace changes.
func (ic *InlineClient) workspaceAdminSet(ctx context.Context, spaceID int64) (map[int64]bool, error) {
	ic.workspaceAdminsMu.Lock()
	cached, ok := ic.workspaceAdmins[spaceID]
	ic.workspaceAdminsMu.Unlock()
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
			if member.Role == nil {
				continue
			}
			switch *member.Role {
			case "member":
				admins[member.UserID] = false
			case "admin", "owner":
				admins[member.UserID] = true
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
	ic.workspaceAdminsMu.Lock()
	if ic.workspaceAdmins == nil {
		ic.workspaceAdmins = make(map[int64]map[int64]bool)
	}
	ic.workspaceAdmins[spaceID] = admins
	ic.workspaceAdminsMu.Unlock()
	return admins, nil
}

func (ic *InlineClient) forgetWorkspaceAdmins(spaceID int64) {
	ic.workspaceAdminsMu.Lock()
	delete(ic.workspaceAdmins, spaceID)
	ic.workspaceAdminsMu.Unlock()
}
