package connector

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"go.mau.fi/util/exfmt"
	"go.mau.fi/util/ptr"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
)

// A partial cache record cannot erase source structure. A complete newer record
// can explicitly detach a chat from its workspace or parent.
func mergeDialogStructure(previous, next sidecar.DialogRecord) sidecar.DialogRecord {
	stale := previous.StructureSeq != nil && (next.StructureSeq == nil || *next.StructureSeq < *previous.StructureSeq)
	if !next.StructureKnown || stale {
		if previous.Kind != "" && previous.Kind != "unknown" {
			next.Kind = previous.Kind
		}
		if next.PeerUserID == nil || stale {
			next.PeerUserID = previous.PeerUserID
		}
		next.SpaceID, next.ParentChatID, next.ParentMessageID = previous.SpaceID, previous.ParentChatID, previous.ParentMessageID
		next.Description, next.StructureKnown, next.StructureSeq = previous.Description, previous.StructureKnown, previous.StructureSeq
		next.IsPublic = previous.IsPublic
	}
	return next
}

func sameDialogStructure(left, right sidecar.DialogRecord) bool {
	return left.Kind == right.Kind && left.StructureKnown == right.StructureKnown &&
		int64PtrEqual(left.SpaceID, right.SpaceID) && int64PtrEqual(left.ParentChatID, right.ParentChatID) &&
		int64PtrEqual(left.ParentMessageID, right.ParentMessageID) && stringPtrEqual(left.Description, right.Description) &&
		boolPtrEqual(left.IsPublic, right.IsPublic)
}

// Existing incorrect group-DM classifications are repaired explicitly by the
// account command. New ordinary rooms use the correct classification at creation.
func preserveExistingRoomClassification(portal *bridgev2.Portal, info *bridgev2.ChatInfo) *bridgev2.ChatInfo {
	if portal != nil && portal.MXID != "" && portal.RoomType == database.RoomTypeGroupDM && info != nil && info.Type != nil && *info.Type == database.RoomTypeDefault {
		copy := *info
		copy.Type = nil
		return &copy
	}
	return info
}

func (ic *InlineClient) guardedChatInfo(info *bridgev2.ChatInfo) func(context.Context, *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	return func(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
		return ic.chatInfoForPortal(ctx, portal, info)
	}
}

var _ bridgev2.RoomTopicHandlingNetworkAPI = (*InlineClient)(nil)

// Topics are Matrix-local. Recording the user's choice also preserves a cleared
// topic when child context or source descriptions change later.
func (ic *InlineClient) HandleMatrixRoomTopic(_ context.Context, msg *bridgev2.MatrixRoomTopic) (bool, error) {
	if msg == nil || msg.Portal == nil || msg.Content == nil {
		return false, fmt.Errorf("missing Matrix room topic")
	}
	meta := portalIdentityMetadata(msg.Portal)
	msg.Portal.Topic, msg.Portal.TopicSet = msg.Content.Topic, true
	meta.UserTopic, meta.ChildTopicOwned = true, false
	meta.OwnedChildTopic = ""
	return true, nil
}

func portalIdentityMetadata(portal *bridgev2.Portal) *PortalMetadata {
	if meta, ok := portal.Metadata.(*PortalMetadata); ok && meta != nil {
		return meta
	}
	meta := &PortalMetadata{}
	portal.Metadata = meta
	return meta
}

func autoDeleteWarning(period int32) string {
	if period <= 0 {
		return ""
	}
	return "Auto-delete is on: Inline deletes messages here for everyone after " +
		exfmt.DurationCustom(time.Duration(period)*time.Second, nil, exfmt.Day) +
		". Reply threads under a deleted message are deleted too, even if they have recent replies."
}

func withoutAutoDeleteWarning(topic string, periods ...int32) string {
	for _, period := range periods {
		warning := autoDeleteWarning(period)
		if warning == "" {
			continue
		}
		if topic == warning {
			return ""
		}
		topic = strings.TrimSuffix(topic, "\n\n"+warning)
	}
	return topic
}

func (ic *InlineClient) updateChildContext(ctx context.Context, portal *bridgev2.Portal, dialog sidecar.DialogRecord) bool {
	return portal != nil && ic.updateTopic(ctx, portal, dialog, portalIdentityMetadata(portal).AutoDeletePeriod)
}

func (ic *InlineClient) updateTopic(ctx context.Context, portal *bridgev2.Portal, dialog sidecar.DialogRecord, period int32) bool {
	return ic.refreshTopic(ctx, portal, dialog, period, false)
}

func (ic *InlineClient) refreshTopic(ctx context.Context, portal *bridgev2.Portal, dialog sidecar.DialogRecord, period int32, cleanupOnly bool) bool {
	if !dialog.StructureKnown {
		return false
	}
	meta := portalIdentityMetadata(portal)
	if cleanupOnly && (portal.MXID == "" || meta.UserTopic || !meta.ChildTopicOwned || dialog.ParentChatID == nil ||
		!int64PtrEqual(dialog.ParentChatID, meta.InlineParentChatID)) {
		return false
	}

	// The client reports an unavailable peer as NotFound. PermissionDenied
	// can mean an unauthenticated session and isn't evidence of revocation.
	var parent *bridgev2.Portal
	var accessErr error
	revoked := false
	if !meta.UserTopic && dialog.ParentChatID != nil && *dialog.ParentChatID > 0 {
		revoked = ic.UserLogin != nil && ic.removedFromChat(*dialog.ParentChatID)
		if !revoked {
			parent, accessErr = ic.accessibleMappedParent(ctx, *dialog.ParentChatID, meta.ChildTopicOwned)
			var sourceErr *sidecar.Error
			revoked = errors.As(accessErr, &sourceErr) && sourceErr.Category == "NotFound"
		}
	}
	if cleanupOnly && !revoked {
		return false
	}
	changed := !int64PtrEqual(meta.InlineParentChatID, dialog.ParentChatID) || !int64PtrEqual(meta.InlineParentMessageID, dialog.ParentMessageID)
	meta.InlineParentChatID, meta.InlineParentMessageID = dialog.ParentChatID, dialog.ParentMessageID
	if portal.MXID != "" {
		// Offline edits (including an intentionally empty topic) may precede
		// this bridge version or its local state. Inspect Matrix ownership before
		// replacing a topic; a failed read leaves the pending context intact.
		if portal.Bridge == nil || portal.Bridge.Bot == nil {
			return changed
		}
		reader, ok := portal.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
		if !ok {
			return changed
		}
		current, err := reader.GetStateEvent(ctx, portal.MXID, event.StateTopic, "")
		if (err != nil && !errors.Is(err, mautrix.MNotFound)) || (current != nil && current.Sender == "") {
			return changed
		}
		if current != nil {
			_ = current.Content.ParseRaw(event.StateTopic)
			topic := current.Content.AsTopic().Topic
			switch {
			case meta.UserTopic:
			case current.Sender == portal.Bridge.Bot.GetMXID():
				if topic != "" && topic != portal.Topic && topic != meta.OwnedChildTopic &&
					withoutAutoDeleteWarning(topic, meta.AutoDeletePeriod, period) != withoutAutoDeleteWarning(portal.Topic, meta.AutoDeletePeriod, period) {
					// A bot echo can also reflect an earlier Matrix edit.
					portal.Topic, portal.TopicSet = topic, true
					return true
				}
				changed = changed || !meta.ChildTopicOwned || meta.OwnedChildTopic != topic
				meta.ChildTopicOwned, meta.OwnedChildTopic = true, topic
			default:
				meta.UserTopic, meta.ChildTopicOwned, meta.OwnedChildTopic = true, false, ""
				portal.TopicSet, changed = true, true
			}
			if topic != portal.Topic {
				portal.Topic, portal.TopicSet, changed = topic, true, true
			}
		}
	}
	if !meta.UserTopic && portal.Topic != "" && (!meta.ChildTopicOwned || portal.Topic != meta.OwnedChildTopic) {
		meta.UserTopic, meta.ChildTopicOwned, meta.OwnedChildTopic = true, false, ""
		changed = true
	}
	if meta.UserTopic {
		// Editing or clearing a Matrix topic opts out of bot-written state.
		// A notice preserves formatting and the sender of the topic event.
		if meta.AutoDeletePeriod != period && portal.MXID != "" {
			body := autoDeleteWarning(period)
			if period == 0 {
				body = "Auto-delete is now off in this Inline conversation."
			}
			notice := &event.MessageEventContent{MsgType: event.MsgNotice, Body: body}
			if _, err := portal.Bridge.Bot.SendMessage(ctx, portal.MXID, event.EventMessage, &event.Content{Parsed: notice}, nil); err != nil {
				return changed
			}
			meta.AutoDeletePeriod = period
			changed = true
		}
		return changed
	}
	topic := strings.TrimSpace(ptr.Val(dialog.Description))
	if !revoked && dialog.ParentChatID != nil && *dialog.ParentChatID > 0 {
		if accessErr != nil || parent == nil {
			if period == meta.AutoDeletePeriod {
				return changed
			}
			if meta.OwnedChildTopic != "" {
				topic = withoutAutoDeleteWarning(meta.OwnedChildTopic, meta.AutoDeletePeriod, period)
			}
		} else {
			link := parent.MXID.URI().MatrixToURL()
			if dialog.ParentMessageID != nil && *dialog.ParentMessageID > 0 {
				message, err := ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, parent.Receiver, makeMessageID(*dialog.ParentChatID, *dialog.ParentMessageID))
				if err == nil && message != nil && message.Room == parent.PortalKey && message.MXID != "" && !message.HasFakeMXID() {
					link = parent.MXID.EventURI(message.MXID).MatrixToURL()
				}
			}
			name := cmp.Or(strings.TrimSpace(parent.Name), fmt.Sprintf("Inline chat %d", *dialog.ParentChatID))
			if topic != "" {
				topic += "\n\n"
			}
			topic += "Parent conversation: " + name + " — " + link
		}
	}
	if warning := autoDeleteWarning(period); warning != "" {
		if topic != "" {
			topic += "\n\n"
		}
		topic += warning
	}
	if topic != portal.Topic {
		if portal.MXID != "" {
			_, err := portal.Bridge.Bot.SendState(ctx, portal.MXID, event.StateTopic, "", &event.Content{Parsed: &event.TopicEventContent{Topic: topic}, Raw: map[string]any{"com.beeper.exclude_from_timeline": true}}, time.Now())
			if err != nil {
				return changed
			}
		}
		portal.Topic, portal.TopicSet = topic, portal.MXID != ""
		changed = true
	}
	if meta.AutoDeletePeriod != period {
		meta.AutoDeletePeriod, changed = period, true
	}
	if !meta.ChildTopicOwned || meta.OwnedChildTopic != topic {
		meta.ChildTopicOwned, meta.OwnedChildTopic = true, topic
		changed = true
	}
	return changed
}

func (ic *InlineClient) accessibleMappedParent(ctx context.Context, chatID int64, checkRevocation bool) (*bridgev2.Portal, error) {
	if ic.UserLogin == nil || ic.UserLogin.Bridge == nil || ic.Sidecar == nil {
		return nil, nil
	}
	// A bridge-owned topic may still link to a parent whose mapping is gone.
	parent, err := ic.mappedParent(ctx, chatID)
	if parent == nil && !checkRevocation {
		return nil, err
	}
	if _, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: chatID}); err != nil {
		return nil, err
	}
	return parent, err
}

func (ic *InlineClient) mappedParent(ctx context.Context, chatID int64) (*bridgev2.Portal, error) {
	dialog, known := ic.cachedDialog(chatID)
	if !known || !ic.shouldProjectDialog(ctx, dialog) {
		return nil, nil
	}
	parent, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil || parent == nil || parent.MXID == "" {
		return nil, err
	}
	membership, err := ic.UserLogin.Bridge.DB.UserPortal.Get(ctx, ic.UserLogin.UserLogin, parent.PortalKey)
	if err != nil || membership == nil {
		return nil, err
	}
	return parent, nil
}

// Saved once before applying the narrow in-place classification repair.
// Notification preferences, topic, room identity and all message rows are untouched.
type RoomClassificationRepair struct {
	PreviousType        database.RoomType `json:"previous_type"`
	PreviousOtherUserID string            `json:"previous_other_user_id,omitempty"`
	AppliedAt           time.Time         `json:"applied_at"`
}
