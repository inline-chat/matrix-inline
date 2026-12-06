package connector

import (
	"context"

	"maunium.net/go/mautrix/bridgev2"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// workspaceDeleteLevel is the Matrix power level needed to redact other
// people's messages in a workspace chat. Inline only lets workspace admins
// and owners delete those, so only they get it.
const workspaceDeleteLevel = 50

// applyWorkspaceDeleteRule makes the room match Inline's delete rule, so
// Matrix clients only offer deleting someone else's message to admins. If the
// roles can't be read, the room keeps its levels and Inline still enforces it.
func (ic *InlineClient) applyWorkspaceDeleteRule(ctx context.Context, spaceID int64, members *bridgev2.ChatMemberList) {
	admins, err := ic.workspaceAdminSet(ctx, spaceID)
	if err != nil {
		ic.loginLog().Debug().Err(err).Int64("space_id", spaceID).Msg("Couldn't read workspace roles; leaving room power levels as they are")
		return
	}
	level := workspaceDeleteLevel
	members.PowerLevels = &bridgev2.PowerLevelOverrides{Redact: &level}
	for key, member := range members.MemberMap {
		userID, err := parseInlineUserID(string(member.Sender))
		if err == nil && admins[userID] {
			member.PowerLevel = &level
			members.MemberMap[key] = member
		}
	}
}

// workspaceAdminSet returns the admins and owners of a workspace, cached
// until a member of that workspace changes.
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
	for range 20 {
		page, err := ic.Sidecar.SpaceMembers(ctx, sidecar.SpaceMembersRequest{SpaceID: spaceID, Limit: &limit, Cursor: cursor})
		if err != nil {
			return nil, err
		}
		for _, member := range page.Members {
			if member.Role != nil && (*member.Role == "admin" || *member.Role == "owner") {
				admins[member.UserID] = true
			}
		}
		if page.Complete || page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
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
