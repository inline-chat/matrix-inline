package connector

import (
	"context"
	"sort"
	"strconv"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/simplevent"
)

const identityProjectionRetryLimit = 8

// Metadata work is independent of chat traffic: a quiet child's topic and a
// pending workspace link both recover after transient Matrix/source failures.
func (ic *InlineClient) retryIdentityProjection(ctx context.Context) {
	if ic.UserLogin == nil || ic.UserLogin.Bridge == nil {
		return
	}
	ic.retryWorkspaceLinks(ctx)
	ic.mu.Lock()
	dialogs := make([]sidecar.DialogRecord, 0, len(ic.dialogs))
	for _, dialog := range ic.dialogs {
		if dialog.StructureKnown {
			dialogs = append(dialogs, dialog)
		}
	}
	cursor := ic.identityRetryCursor
	ic.mu.Unlock()
	sort.Slice(dialogs, func(i, j int) bool { return dialogs[i].ChatID < dialogs[j].ChatID })
	if len(dialogs) == 0 {
		return
	}
	start := sort.Search(len(dialogs), func(i int) bool { return dialogs[i].ChatID > cursor })
	if start == len(dialogs) {
		start = 0
	}
	remaining := identityProjectionRetryLimit
	for offset := 0; offset < len(dialogs) && remaining > 0; offset++ {
		if ctx.Err() != nil {
			return
		}
		dialog := dialogs[(start+offset)%len(dialogs)]
		project := ic.shouldProjectDialog(ctx, dialog)
		if !project && dialog.ParentChatID == nil {
			continue
		}
		if dialog.ParentMessageID != nil || !project {
			// A reply thread usually has no room of its own to update.
			if hasRoom, err := ic.hasMatrixRoom(ctx, dialog.ChatID); err != nil || !hasRoom {
				continue
			}
		}
		remaining--
		ic.mu.Lock()
		ic.identityRetryCursor = dialog.ChatID
		ic.mu.Unlock()
		if !project {
			ic.cleanRevokedParent(ctx, dialog)
			continue
		}
		// This event cannot create a room or change its audience/classification.
		info := ic.chatInfoForDialog(ctx, dialog, nil)
		ic.queueTopicUpdate(dialog.ChatID, info.ExtraUpdates)
	}
}

// A hidden room may still have a bot-owned parent link from a previous
// selection. Only take that link down on positive evidence of revocation.
func (ic *InlineClient) cleanRevokedParent(ctx context.Context, dialog sidecar.DialogRecord) {
	// QueueRemoteEvent would call MarkInPortal, which can re-invite a
	// departed user or add this hidden room to their personal space.
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(dialog.ChatID))
	if err != nil || portal == nil || portal.MXID == "" {
		return
	}
	if ic.refreshTopic(ctx, portal, dialog, portalIdentityMetadata(portal).AutoDeletePeriod, true) {
		if err := portal.Save(ctx); err != nil {
			ic.loginLog().Warn().Err(err).Msg("Failed to save parent link cleanup")
		}
	}
}

func (ic *InlineClient) queueTopicUpdate(chatID int64, update bridgev2.ExtraUpdater[*bridgev2.Portal]) {
	ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventChatResync, PortalKey: ic.portalKeyForChat(chatID), Timestamp: time.Now()},
		ChatInfo:  &bridgev2.ChatInfo{ExtraUpdates: update, ExcludeChangesFromTimeline: true},
	})
}

func (ic *InlineClient) retryWorkspaceLinks(ctx context.Context) {
	ic.navigationMu.Lock()
	defer ic.navigationMu.Unlock()
	spaces := ic.workspaceNavigationSnapshot()
	remaining := identityProjectionRetryLimit
	for _, space := range spaces {
		if remaining <= 0 {
			break
		}
		if space.Active && space.RoomID == "" {
			remaining--
			if err := ic.ensureWorkspaceRoom(ctx, space); err != nil {
				continue
			}
		}
		for chatID, link := range space.Links {
			if remaining <= 0 {
				break
			}
			remove := link.PendingRemoval || !space.Active
			if parsed, err := strconv.ParseInt(chatID, 10, 64); err == nil {
				if dialog, known := ic.cachedDialog(parsed); known {
					remove = remove || !ic.shouldProjectDialog(ctx, dialog) || (dialog.StructureKnown && (dialog.SpaceID == nil || *dialog.SpaceID != space.SpaceID))
				}
			}
			if !remove && link.Attached {
				continue
			}
			remaining--
			if !remove {
				parsed, err := strconv.ParseInt(chatID, 10, 64)
				if err != nil || parsed <= 0 || ic.Sidecar == nil {
					continue
				}
				if _, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: parsed}); err != nil {
					continue
				}
			}
			if err := ic.sendWorkspaceLink(ctx, space.RoomID, link.RoomID, remove); err != nil {
				continue
			}
			if remove {
				delete(space.Links, chatID)
			} else {
				link.Attached = true
				space.Links[chatID] = link
			}
		}
	}
	if err := ic.saveWorkspaceNavigation(ctx, spaces); err != nil {
		ic.UserLogin.Bridge.Log.Warn().Err(err).Msg("Failed to save pending Inline navigation")
	}
}
