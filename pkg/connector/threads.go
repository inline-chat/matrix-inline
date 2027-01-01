package connector

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

// An Inline reply thread is a chat of its own that hangs off one message in its
// parent chat. In Matrix it's a thread in the parent's room: its messages go
// there with the original message as the thread root. Message IDs stay
// chat/message, so a thread's IDs never collide with its parent's.
//
// The reply thread keeps a portal row without a room, which remembers the
// message it hangs off. A reply thread that already has a room keeps that room.

const (
	threadHistoryPage  = 50
	threadCatchupPages = 10
	// threadLookupTTL is how long to trust that a chat isn't a reply thread, or
	// that its original message is gone, before asking Inline again.
	threadLookupTTL = 10 * time.Minute
)

// chatPlace is where a chat's messages go in Matrix.
type chatPlace struct {
	key networkid.PortalKey
	// threadRoot is the message a reply thread hangs off in key's room. It's
	// empty for a chat with a room of its own.
	threadRoot networkid.MessageID
	// waiting means the original message is still on its way to Matrix. The
	// thread comes along when it arrives.
	waiting bool
	// unlisted is a reply thread this account never opened and that has no place
	// in its parent's room. Inline doesn't list it either.
	unlisted bool
	// asked means finding the place took a request to Inline.
	asked bool
}

func (place chatPlace) threaded() bool { return place.threadRoot != "" }

func (ic *InlineClient) bridgeReady() bool {
	return ic.UserLogin != nil && ic.UserLogin.Bridge != nil && ic.UserLogin.Bridge.DB != nil
}

// placeChat decides where a chat's messages go. It never opens the chat in
// Inline and never makes a room.
func (ic *InlineClient) placeChat(ctx context.Context, chatID int64) (chatPlace, error) {
	if !ic.bridgeReady() {
		return chatPlace{}, nil
	}
	own := chatPlace{key: ic.portalKeyForChat(chatID)}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, own.key)
	if err != nil {
		return own, fmt.Errorf("look up Matrix room for Inline chat %d: %w", chatID, err)
	}
	if portal != nil && portal.MXID != "" {
		return own, nil
	}
	dialog, _, err := ic.dialogState(ctx, chatID)
	if err != nil {
		return own, err
	}
	thread, asked, err := ic.findReplyThread(ctx, chatID, dialog, portal)
	own.asked = asked
	if err != nil || thread == nil {
		return own, err
	}
	own.unlisted = !dialog.StructureKnown
	return ic.placeReplyThread(ctx, own, *thread)
}

func (ic *InlineClient) placeReplyThread(ctx context.Context, own chatPlace, thread sidecar.ReplyThreadAnchor) (chatPlace, error) {
	parentDialog, known, err := ic.dialogState(ctx, thread.ParentChatID)
	if err != nil || !known {
		return own, err
	}
	parentKey := ic.portalKeyForChat(thread.ParentChatID)
	if project, err := ic.projectsTo(ctx, chatPlace{key: parentKey}, &parentDialog); err != nil || !project {
		return own, err
	}
	parent, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, parentKey)
	if err != nil {
		return own, fmt.Errorf("look up the room of Inline reply thread %d: %w", thread.ChatID, err)
	}
	if parent == nil || parent.MXID == "" {
		// A parent that's a thread itself gets no room, and Matrix threads don't
		// nest. Any other parent is about to get its room.
		own.waiting = parentDialog.ParentMessageID == nil
		return own, nil
	}
	rootID := makeMessageID(thread.ParentChatID, thread.ParentMessageID)
	root, err := ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, parentKey.Receiver, rootID)
	if err != nil {
		return own, fmt.Errorf("look up the original message of Inline reply thread %d: %w", thread.ChatID, err)
	}
	if root == nil {
		covered, err := ic.loadHistoryCheckpoint(ctx, thread.ParentChatID)
		if err != nil {
			return own, err
		}
		if thread.ParentMessageID > covered && lastMessageIDValue(parentDialog) > covered {
			own.waiting = true
			return own, nil
		}
		if ic.threadLookupFailed(thread.ChatID) {
			return own, nil
		}
		own.asked = true
		if root, err = ic.bridgeThreadRoot(ctx, parentKey, thread); err != nil {
			return own, err
		}
		if root == nil {
			ic.rememberThreadLookupFailed(thread.ChatID)
		}
	}
	if root == nil || root.Room != parentKey || root.MXID == "" || root.HasFakeMXID() || root.ThreadRoot != "" {
		return own, nil
	}
	return chatPlace{key: parentKey, threadRoot: rootID, asked: own.asked}, nil
}

// bridgeThreadRoot bridges an original message Matrix should have by now. It
// returns nil if the message is gone from Inline.
func (ic *InlineClient) bridgeThreadRoot(ctx context.Context, parentKey networkid.PortalKey, thread sidecar.ReplyThreadAnchor) (*database.Message, error) {
	ctx, done := ic.copyHistory(ctx, thread.ParentChatID)
	defer done()
	message, err := ic.inlineMessage(ctx, thread.ParentChatID, thread.ParentMessageID)
	if err != nil || message == nil {
		return nil, err
	}
	result, _ := ic.deliverInlineMessage(ctx, chatPlace{key: parentKey}, ic.remoteMessageEvent(*message))
	if err := eventHandlingResultError("thread original", result); err != nil {
		return nil, err
	}
	if err := ic.resetThreadCheckpoint(ctx, thread.ChatID); err != nil {
		return nil, err
	}
	return ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, parentKey.Receiver, makeMessageID(message.ChatID, message.MessageID))
}

func (ic *InlineClient) inlineMessage(ctx context.Context, chatID, messageID int64) (*sidecar.MessageRecord, error) {
	// Inline rejects after=0 for the first message in a chat.
	limit, before := uint32(1), messageID+1
	page, err := ic.Sidecar.History(ctx, sidecar.HistoryRequest{ChatID: chatID, Limit: &limit, BeforeMessageID: &before})
	if isFinalInlineError(err) {
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("fetch Inline message %d/%d: %w", chatID, messageID, err)
	}
	ic.cacheUsers(page.Users)
	for _, message := range page.Messages {
		if message.ChatID != chatID {
			return nil, errors.New("Inline history returned a message from another chat")
		}
		if message.MessageID == messageID {
			return &message, nil
		}
	}
	return nil, nil
}

// dialogState is the chat as the bridge last saw it, or else as the adapter has
// it stored. It doesn't count as seeing the chat: dialog sync still has to.
func (ic *InlineClient) dialogState(ctx context.Context, chatID int64) (sidecar.DialogRecord, bool, error) {
	if dialog, ok := ic.cachedDialog(chatID); ok {
		return dialog, true, nil
	}
	return ic.storedDialog(ctx, chatID)
}

func (ic *InlineClient) storedDialog(ctx context.Context, chatID int64) (sidecar.DialogRecord, bool, error) {
	if ic.Sidecar == nil {
		return sidecar.DialogRecord{ChatID: chatID}, false, nil
	}
	state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
	if err != nil {
		return sidecar.DialogRecord{ChatID: chatID}, false, fmt.Errorf("fetch Inline chat %d state: %w", chatID, err)
	}
	if state.Dialog == nil {
		return sidecar.DialogRecord{ChatID: chatID}, false, nil
	}
	return *state.Dialog, true, nil
}

// findReplyThread returns what a reply thread hangs off, or nil for any other
// chat. Inline only describes chats the account has opened, so for the rest it
// uses what the parent message said, and asks Inline last.
func (ic *InlineClient) findReplyThread(ctx context.Context, chatID int64, dialog sidecar.DialogRecord, portal *bridgev2.Portal) (thread *sidecar.ReplyThreadAnchor, asked bool, err error) {
	if thread, known := knownReplyThread(chatID, dialog, portal); known {
		return thread, false, nil
	}
	if isDMDialog(dialog) || ic.Sidecar == nil || ic.threadLookupFailed(chatID) {
		return nil, false, nil
	}
	result, err := ic.Sidecar.ReplyThreadAnchor(ctx, sidecar.ReplyThreadAnchorRequest{ChatID: chatID})
	if err != nil && !isFinalInlineError(err) {
		return nil, true, fmt.Errorf("find what Inline chat %d replies to: %w", chatID, err)
	}
	if err == nil && result.Anchor != nil && result.Anchor.ParentChatID > 0 && result.Anchor.ParentMessageID > 0 && result.Anchor.ParentChatID != chatID {
		if result.Anchor.ChatID != chatID {
			return nil, true, errors.New("Inline thread lookup returned a different child")
		}
		return result.Anchor, true, ic.rememberReplyThread(ctx, *result.Anchor)
	}
	ic.rememberThreadLookupFailed(chatID)
	return nil, true, nil
}

func (ic *InlineClient) threadLookupFailed(chatID int64) bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	failed, ok := ic.failedThreadLookups[chatID]
	return ok && time.Since(failed) < threadLookupTTL
}

func (ic *InlineClient) rememberThreadLookupFailed(chatID int64) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.failedThreadLookups == nil {
		ic.failedThreadLookups = make(map[int64]time.Time)
	}
	ic.failedThreadLookups[chatID] = time.Now()
}

// knownReplyThread answers from what the bridge already has. known is false
// when that says nothing either way.
func knownReplyThread(chatID int64, dialog sidecar.DialogRecord, portal *bridgev2.Portal) (thread *sidecar.ReplyThreadAnchor, known bool) {
	parentChatID, parentMessageID := dialog.ParentChatID, dialog.ParentMessageID
	if !dialog.StructureKnown {
		if portal == nil {
			return nil, false
		}
		meta, ok := portal.Metadata.(*PortalMetadata)
		if !ok || meta == nil || meta.InlineParentChatID == nil || meta.InlineParentMessageID == nil {
			return nil, false
		}
		parentChatID, parentMessageID = meta.InlineParentChatID, meta.InlineParentMessageID
	}
	if parentChatID == nil || parentMessageID == nil || *parentChatID <= 0 || *parentMessageID <= 0 || *parentChatID == chatID {
		return nil, dialog.StructureKnown
	}
	return &sidecar.ReplyThreadAnchor{ChatID: chatID, ParentChatID: *parentChatID, ParentMessageID: *parentMessageID}, true
}

// rememberReplyThread saves what a reply thread hangs off in its own portal row.
func (ic *InlineClient) rememberReplyThread(ctx context.Context, thread sidecar.ReplyThreadAnchor) error {
	ic.mu.Lock()
	if ic.replyThreads == nil {
		ic.replyThreads = make(map[networkid.MessageID]int64)
	}
	ic.replyThreads[makeMessageID(thread.ParentChatID, thread.ParentMessageID)] = thread.ChatID
	ic.mu.Unlock()
	return ic.updateThreadMetadata(ctx, thread.ChatID, func(meta *PortalMetadata) bool {
		if int64PtrEqual(meta.InlineParentChatID, &thread.ParentChatID) && int64PtrEqual(meta.InlineParentMessageID, &thread.ParentMessageID) {
			return false
		}
		meta.InlineParentChatID, meta.InlineParentMessageID = &thread.ParentChatID, &thread.ParentMessageID
		return true
	})
}

func (ic *InlineClient) updateThreadMetadata(ctx context.Context, chatID int64, update func(*PortalMetadata) bool) error {
	portal, err := ic.UserLogin.Bridge.GetPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return fmt.Errorf("load Inline reply thread %d: %w", chatID, err)
	}
	meta := portalIdentityMetadata(portal)
	previous := *meta
	if !update(meta) {
		return nil
	}
	if err := portal.Save(ctx); err != nil {
		*meta = previous
		return fmt.Errorf("save Inline reply thread %d: %w", chatID, err)
	}
	return nil
}

// replyThreadOf returns the reply thread that hangs off a message, if the
// bridge has come across it since it started.
func (ic *InlineClient) replyThreadOf(root networkid.MessageID) (int64, bool) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	chatID, ok := ic.replyThreads[root]
	return chatID, ok
}

// projectDialog says where a listed chat goes, and whether it goes to Matrix at
// all right now.
func (ic *InlineClient) projectDialog(ctx context.Context, dialog sidecar.DialogRecord) (chatPlace, bool, error) {
	place, err := ic.placeChat(ctx, dialog.ChatID)
	if err != nil {
		return place, false, err
	}
	project, err := ic.projectsTo(ctx, place, &dialog)
	return place, project, err
}

// projectsTo applies the hidden chat and DM settings to a placed chat. A thread
// follows its parent's settings, which placing it already checked. dialog is nil
// for a chat that isn't in the account's chat list.
func (ic *InlineClient) projectsTo(ctx context.Context, place chatPlace, dialog *sidecar.DialogRecord) (bool, error) {
	switch {
	case place.threaded():
		return true, nil
	case place.waiting:
		return false, nil
	case place.unlisted && ic.effectiveHiddenDialogsPolicy() != hiddenDialogsInclude:
		return false, nil
	case dialog == nil || (!ic.dmOnly && dialog.Archived == nil && dialog.ChatListHidden == nil):
		return ic.projectsUnlisted(ctx, place.key)
	default:
		return ic.shouldProjectDialog(ctx, *dialog), nil
	}
}

// projectsUnlisted decides for a chat without a chat list entry. Of those, only
// a reply room is known not to be a DM.
func (ic *InlineClient) projectsUnlisted(ctx context.Context, key networkid.PortalKey) (bool, error) {
	if !ic.bridgeReady() {
		return true, nil
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, key)
	if err != nil {
		return false, fmt.Errorf("look up Inline reply room: %w", err)
	}
	if portal == nil || portal.MXID == "" {
		return true, nil
	}
	meta, _ := portal.Metadata.(*PortalMetadata)
	if meta == nil || (!meta.Opened && meta.InlineParentMessageID == nil) {
		return true, nil
	}
	if ic.dmOnly {
		return false, nil
	}
	if !meta.Opened || ic.effectiveHiddenDialogsPolicy() == hiddenDialogsInclude {
		return true, nil
	}
	// As in shouldProjectDialog, leaving ends the one-room exception.
	joined, err := ic.isReplyRoomMember(ctx, portal.MXID)
	if err != nil {
		return false, fmt.Errorf("check membership of Inline reply room: %w", err)
	}
	return joined, nil
}

// isReplyThread also asks Inline, for a room with no saved parent.
func (ic *InlineClient) isReplyThread(ctx context.Context, chatID int64) (bool, error) {
	if !ic.bridgeReady() {
		return false, nil
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return false, fmt.Errorf("look up Inline reply thread %d: %w", chatID, err)
	}
	dialog, _ := ic.cachedDialog(chatID)
	thread, _, err := ic.findReplyThread(ctx, chatID, dialog, portal)
	return thread != nil, err
}

// savedThreadPlace is the place a reply thread has, or had, in its parent's
// room. Unlike placeChat it only uses saved state, so it also finds replies
// whose original message or parent chat has since been hidden or deleted.
func (ic *InlineClient) savedThreadPlace(ctx context.Context, chatID int64) (chatPlace, bool, error) {
	if !ic.bridgeReady() {
		return chatPlace{}, false, nil
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return chatPlace{}, false, fmt.Errorf("look up Inline reply thread %d: %w", chatID, err)
	}
	dialog, _ := ic.cachedDialog(chatID)
	thread, _ := knownReplyThread(chatID, dialog, portal)
	if thread == nil {
		return chatPlace{}, false, nil
	}
	place := chatPlace{key: ic.portalKeyForChat(thread.ParentChatID), threadRoot: makeMessageID(thread.ParentChatID, thread.ParentMessageID)}
	parent, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, place.key)
	if err != nil {
		return chatPlace{}, false, fmt.Errorf("look up the room of Inline reply thread %d: %w", chatID, err)
	}
	return place, parent != nil && parent.MXID != "", nil
}

func (ic *InlineClient) bridgedMessage(ctx context.Context, messageID networkid.MessageID) (*database.Message, error) {
	message, err := ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, ic.UserLogin.ID, messageID)
	if err != nil {
		return nil, fmt.Errorf("look up bridged Inline message: %w", err)
	}
	return message, nil
}

// placeMessage is placeChat for one message. A message that's already in Matrix
// stays where it is, wherever its chat would go now.
func (ic *InlineClient) placeMessage(ctx context.Context, chatID, messageID int64) (place chatPlace, bridged bool, err error) {
	if !ic.bridgeReady() {
		return chatPlace{key: ic.portalKeyForChat(chatID)}, false, nil
	}
	existing, err := ic.bridgedMessage(ctx, makeMessageID(chatID, messageID))
	if err != nil {
		return chatPlace{}, false, err
	}
	if existing != nil {
		return chatPlace{key: existing.Room, threadRoot: existing.ThreadRoot}, true, nil
	}
	place, err = ic.placeChat(ctx, chatID)
	return place, false, err
}

// messageRoom is the room a deletion or reaction for a message belongs in.
func (ic *InlineClient) messageRoom(ctx context.Context, chatID, messageID int64) (networkid.PortalKey, error) {
	existing, err := ic.bridgedMessage(ctx, makeMessageID(chatID, messageID))
	if err != nil {
		return networkid.PortalKey{}, err
	}
	if existing != nil {
		return existing.Room, nil
	}
	return ic.portalKeyForChat(chatID), nil
}

// syncReplyThread brings a thread in line with its original message, which
// Inline sends again with a new reply count after every reply. The next
// dialog sync finishes any pages left after these two requests.
func (ic *InlineClient) syncReplyThread(ctx context.Context, original sidecar.MessageRecord) (err error) {
	thread := original.Metadata.ReplyThread
	if thread == nil || thread.ChatID <= 0 || thread.ChatID == original.ChatID || !ic.bridgeReady() {
		return nil
	}
	defer func() { err = ic.threadFailure(thread.ChatID, err) }()
	if hasRoom, err := ic.hasMatrixRoom(ctx, thread.ChatID); err != nil || hasRoom {
		return err
	}
	if err := ic.rememberReplyThread(ctx, sidecar.ReplyThreadAnchor{ChatID: thread.ChatID, ParentChatID: original.ChatID, ParentMessageID: original.MessageID}); err != nil {
		return err
	}
	place, err := ic.placeChat(ctx, thread.ChatID)
	if err != nil || !place.threaded() {
		return err
	}
	bridged, err := ic.bridgedReplies(ctx, place, thread.ChatID)
	if err != nil {
		return err
	}
	if len(bridged) < int(thread.ReplyCount) {
		if len(bridged) == 0 {
			if err := ic.resetThreadCheckpoint(ctx, thread.ChatID); err != nil {
				return err
			}
		}
		budget := 2
		return ic.catchUpThread(ctx, place, thread.ChatID, &budget)
	}
	return nil
}

func (ic *InlineClient) markThread(chatID int64, root networkid.MessageID) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if root == "" {
		delete(ic.behindThreads, chatID)
		return
	}
	if ic.behindThreads == nil {
		ic.behindThreads = make(map[int64]networkid.MessageID)
	}
	ic.behindThreads[chatID] = root
}

func (ic *InlineClient) threadBehind(chatID int64) bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	_, behind := ic.behindThreads[chatID]
	return behind
}

// A failed child must not hold up its siblings or the parent history page.
// Keep rate-limited work queued for the next pass.
func (ic *InlineClient) threadFailure(chatID int64, err error) error {
	if err == nil || isRateLimitedError(err) || errors.Is(err, context.Canceled) {
		return err
	}
	ic.loginLog().Warn().Err(err).Int64("chat_id", chatID).Msg("Failed to load Inline reply thread")
	ic.markThread(chatID, "")
	return nil
}

// Threads without a real dialog don't receive Inline's normal catch-up.
func (ic *InlineClient) reconcileUnfollowedThreads(ctx context.Context, dialogs []sidecar.DialogRecord) error {
	portals, err := ic.UserLogin.Bridge.DB.Portal.GetAll(ctx)
	if err != nil {
		return err
	}
	byChat := make(map[int64]sidecar.DialogRecord, len(dialogs))
	for _, dialog := range dialogs {
		byChat[dialog.ChatID] = dialog
	}
	for _, portal := range portals {
		chatID := portalChatID(portal.PortalKey)
		dialog := byChat[chatID]
		if portal.PortalKey != ic.portalKeyForChat(chatID) || pinDialog(dialog) {
			continue
		}
		ids, err := ic.bridgedMessageIDs(ctx, chatID)
		if err != nil {
			return err
		}
		if len(ids) == 0 {
			continue
		}
		thread, _, err := ic.findReplyThread(ctx, chatID, dialog, &bridgev2.Portal{Portal: portal})
		if err != nil {
			return err
		}
		if thread != nil {
			if err := ic.reconcileLiveReplies(ctx, chatID, ids); err != nil {
				return fmt.Errorf("reconcile Inline thread %d: %w", chatID, err)
			}
		}
	}
	return nil
}

// Snapshot all rooms before requesting history so later arrivals can't look deleted.
func (ic *InlineClient) bridgedMessageIDs(ctx context.Context, chatID int64) ([]int64, error) {
	rows, err := ic.UserLogin.Bridge.DB.Query(ctx, "SELECT DISTINCT id "+chatMessageFilter, ic.chatMessageArgs(chatID)...)
	ids, err := dbutil.NewRowIterWithError(rows, dbutil.ScanSingleColumn[networkid.MessageID], err).AsList()
	if err != nil {
		return nil, err
	}
	var replies []int64
	for _, id := range ids {
		if _, msg, err := parseMessageID(id); err == nil {
			replies = append(replies, msg)
		}
	}
	slices.Sort(replies)
	return replies, nil
}

func (ic *InlineClient) reconcileLiveReplies(ctx context.Context, chatID int64, ids []int64) error {
	project, err := ic.shouldProjectChat(ctx, chatID, false)
	if err != nil {
		return err
	}
	return ic.walkLiveReplies(ctx, chatID, ids, func(settled []int64, live map[int64]sidecar.MessageRecord) error {
		for _, id := range settled {
			var err error
			if msg, ok := live[id]; !ok {
				err = eventHandlingResultError("reconciled reply delete", ic.queueInlineMessageDelete(ctx, chatID, id))
			} else if project {
				err = eventHandlingResultError("reconciled reply", ic.queueInlineMessage(ctx, msg))
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// walkLiveReplies pages through live history until it has settled the sorted
// ids, newest first. A history Inline can't load leaves the rest unsettled.
func (ic *InlineClient) walkLiveReplies(ctx context.Context, chatID int64, ids []int64, visit func([]int64, map[int64]sidecar.MessageRecord) error) error {
	limit := uint32(reconciliationPageLimit)
	for len(ids) > 0 {
		high := ids[len(ids)-1]
		page, err := ic.Sidecar.History(ctx, sidecar.HistoryRequest{ChatID: chatID, Limit: &limit, BeforeMessageID: new(high + 1)})
		if pauseErr := sleepWithContext(ctx, startupRPCThrottle); pauseErr != nil {
			return pauseErr
		}
		if isThreadHistoryError(err) {
			ic.loginLog().Warn().Err(err).Int64("chat_id", chatID).Msg("Skipping reply thread history that Inline can't load")
			return nil
		}
		if err != nil {
			return err
		}
		ic.cacheUsers(page.Users)
		live := make(map[int64]sidecar.MessageRecord, len(page.Messages))
		oldest := high
		for _, msg := range page.Messages {
			if msg.ChatID != chatID {
				return errors.New("thread history returned a foreign message")
			}
			oldest = min(oldest, msg.MessageID)
			live[msg.MessageID] = msg
		}
		// Only the last page can settle IDs below its oldest reply.
		start := 0
		if page.HasMore {
			start, _ = slices.BinarySearch(ids, oldest)
		}
		if err := visit(ids[start:], live); err != nil {
			return err
		}
		ids = ids[:start]
	}
	return nil
}

// catchUpThread advances only through pages confirmed in Matrix. The first
// request covers ID 1 alone because Inline rejects an after cursor of zero.
func (ic *InlineClient) catchUpThread(ctx context.Context, place chatPlace, chatID int64, budget *int) error {
	ic.markThread(chatID, place.threadRoot)

	after, err := ic.loadHistoryCheckpoint(ctx, chatID)
	if err != nil {
		return err
	}
	bridged, err := ic.bridgedReplies(ctx, place, chatID)
	if err != nil {
		return err
	}
	ctx, done := ic.copyHistory(ctx, chatID)
	defer done()
	for *budget > 0 {
		limit := uint32(threadHistoryPage)
		req := sidecar.HistoryRequest{ChatID: chatID, Limit: &limit, AfterMessageID: &after}
		first := after == 0
		if first {
			limit = 1
			req.AfterMessageID = nil
			req.BeforeMessageID = new(int64(2))
		}
		*budget--
		page, err := ic.Sidecar.History(ctx, req)
		if err != nil {
			return err
		}
		ic.cacheUsers(page.Users)
		sort.Slice(page.Messages, func(i, j int) bool { return page.Messages[i].MessageID < page.Messages[j].MessageID })
		high, err := cachedHistoryPageMax(page.Messages, after)
		if err != nil {
			return err
		}
		if page.HasMore && len(page.Messages) == 0 {
			return errors.New("thread history returned an empty nonterminal page")
		}
		for _, msg := range page.Messages {
			if msg.ChatID != chatID {
				return errors.New("thread history returned a foreign message")
			}
			if _, ok := bridged[msg.MessageID]; !ok {
				result, pending := ic.deliverInlineMessage(ctx, place, ic.remoteMessageEvent(msg))
				if pending {
					return nil
				}
				if err := eventHandlingResultError("thread reply", result); err != nil {
					return err
				}
			}
		}
		if ic.clearedDuringCopy(ctx) {
			return nil // The thread stays behind, so the next pass fetches it again.
		}
		if first && high == 0 {
			high = 1 // ID 1 was deleted. Continue with after=1.
		}
		if high > after {
			if err := ic.persistHistoryCheckpoint(ctx, chatID, high); err != nil {
				return err
			}
			ic.rememberHistoryDelivered(chatID, high)
			after = high
		}
		if !first && !page.HasMore {
			ic.markThread(chatID, "")
			break
		}
	}
	return nil
}

func (ic *InlineClient) discoverReplyThreads(ctx context.Context, page *sidecar.ChatSummariesPage) error {
	for _, thread := range page.Threads {
		if thread.ChatID <= 0 || thread.ParentChatID <= 0 || thread.ChatID == thread.ParentChatID || thread.ParentMessageID <= 0 || thread.LastMessageID <= 0 || ic.removedFromChat(thread.ChatID) {
			continue
		}
		hasRoom, err := ic.hasMatrixRoom(ctx, thread.ChatID)
		if hasRoom {
			continue
		}
		if err == nil {
			err = ic.rememberReplyThread(ctx, thread.ReplyThreadAnchor)
		}
		if err == nil {
			var checkpoint int64
			checkpoint, err = ic.loadHistoryCheckpoint(ctx, thread.ChatID)
			if err == nil && thread.LastMessageID > checkpoint {
				ic.markThread(thread.ChatID, makeMessageID(thread.ParentChatID, thread.ParentMessageID))
			}
		}
		if err := ic.threadFailure(thread.ChatID, err); err != nil {
			return err
		}
	}
	return nil
}

func (ic *InlineClient) drainReplyThreads(ctx context.Context) error {
	ic.mu.RLock()
	behind := maps.Clone(ic.behindThreads)
	ic.mu.RUnlock()
	// Start after the last pass's last thread, so no thread keeps the whole budget.
	chatIDs := slices.Sorted(maps.Keys(behind))
	next, _ := slices.BinarySearch(chatIDs, ic.threadCursor+1)
	budget := threadCatchupPages
	for i := 0; i < len(chatIDs) && budget > 0; i++ {
		chatID := chatIDs[(next+i)%len(chatIDs)]
		ic.threadCursor = chatID
		// Do not let placeChat fetch an old original at the bottom of the room.
		root, err := ic.UserLogin.Bridge.DB.Message.GetFirstPartByID(ctx, ic.portalKeyForChat(chatID).Receiver, behind[chatID])
		if err == nil && root == nil {
			continue
		}
		if err == nil {
			var place chatPlace
			place, err = ic.placeChat(ctx, chatID)
			if err == nil && place.threadRoot == behind[chatID] {
				err = ic.catchUpThread(ctx, place, chatID, &budget)
			} else if err == nil {
				ic.markThread(chatID, "")
			}
		}
		if err := ic.threadFailure(chatID, err); err != nil {
			return err
		}
		if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
			return err
		}
	}
	return nil
}

// bridgedReplies returns the reply thread's message IDs that Matrix has.
func (ic *InlineClient) bridgedReplies(ctx context.Context, place chatPlace, chatID int64) (map[int64]struct{}, error) {
	rows, err := ic.UserLogin.Bridge.DB.Query(ctx,
		`SELECT DISTINCT id FROM message WHERE bridge_id=$1 AND room_id=$2 AND room_receiver=$3 AND thread_root_id=$4`,
		ic.UserLogin.Bridge.ID, place.key.ID, place.key.Receiver, place.threadRoot)
	if err != nil {
		return nil, fmt.Errorf("list bridged replies: %w", err)
	}
	defer rows.Close()
	replies := make(map[int64]struct{})
	for rows.Next() {
		var id networkid.MessageID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("list bridged replies: %w", err)
		}
		if replyChatID, messageID, err := parseMessageID(id); err == nil && replyChatID == chatID {
			replies[messageID] = struct{}{}
		}
	}
	return replies, rows.Err()
}

// convertForPlace converts a message for where it goes. echoPending is set
// instead when Matrix may already show it.
func (ic *InlineClient) convertForPlace(place chatPlace, echoPending *bool) func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
	return func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
		// Check inside the portal queue. A concurrent Matrix send may
		// have registered its transaction since this event was queued.
		if _, pending := ic.pendingEcho(place, data); pending {
			*echoPending = true
			return nil, bridgev2.ErrIgnoringRemoteEvent
		}
		converted, err := convertInlineMessage(ctx, portal, intent, data)
		if err == nil && place.threaded() {
			root := place.threadRoot
			converted.ThreadRoot = &root
		}
		return converted, err
	}
}

// threadRootID is the root of the thread a message starts or belongs to.
func threadRootID(message *database.Message) networkid.MessageID {
	if message.ThreadRoot != "" {
		return message.ThreadRoot
	}
	return message.ID
}

// matrixMessageChat returns the Inline chat a Matrix message goes to. The first
// message in a Matrix thread creates the reply thread in Inline, the way
// replying in a thread does in Inline's own apps.
func (ic *InlineClient) matrixMessageChat(ctx context.Context, msg *bridgev2.MatrixMessage) (int64, error) {
	chatID, err := ic.validateMessagePortal(msg.Portal)
	if err != nil {
		return 0, unsupportedMatrixOperation(err)
	}
	if msg.ThreadRoot == nil && msg.Content.RelatesTo.GetThreadParent() == "" {
		return chatID, nil
	} else if err := ic.ensureThreadRoot(ctx, msg); err != nil {
		return 0, err
	}
	root := threadRootID(msg.ThreadRoot)
	parentChatID, parentMessageID, err := parseMessageID(root)
	if err != nil || msg.ThreadRoot.Room != msg.Portal.PortalKey || parentChatID != chatID || parentMessageID <= 0 {
		return 0, unsupportedMatrixOperation(errors.New("This thread belongs to another chat"))
	}
	threadID, known := ic.replyThreadOf(root)
	// When the root is gone, Matrix supplies a surviving reply in its place.
	if replyChatID, _, err := parseMessageID(msg.ThreadRoot.ID); err == nil && replyChatID != parentChatID {
		threadID, known = replyChatID, true
	}
	// A surviving reply identifies the old thread, but cannot authorize a
	// send. Its root can be gone before the detach reaches the dialog cache.
	// Check the original mapping even if there is no replacement room yet.
	current, err := ic.bridgedMessage(ctx, root)
	if err != nil {
		return 0, inlineMutationError(actionSend, err)
	}
	if current == nil || current.Room != msg.Portal.PortalKey || current.MXID == "" || current.HasFakeMXID() || current.ThreadRoot != "" {
		return 0, missingThreadRoot()
	}
	if target := msg.Content.RelatesTo.GetThreadParent(); target != "" && target != current.MXID {
		return 0, missingThreadRoot()
	}
	if known {
		if dialog, ok := ic.cachedDialog(threadID); ok && dialog.StructureKnown {
			anchor, _ := knownReplyThread(threadID, dialog, nil)
			if anchor == nil || anchor.ParentChatID != parentChatID || anchor.ParentMessageID != parentMessageID {
				return 0, missingThreadRoot()
			}
		}
	}
	if !known {
		created, err := ic.Sidecar.CreateReplyThread(ctx, sidecar.CreateReplyThreadRequest{ParentChatID: parentChatID, ParentMessageID: &parentMessageID})
		if err != nil {
			return 0, inlineMutationError(actionSend, err)
		}
		if created.ChatID <= 0 || created.ChatID == chatID {
			return 0, inlineMutationError(actionSend, errors.New("Inline returned an invalid reply thread"))
		}
		threadID = created.ChatID
	}
	if ic.removedFromChat(threadID) {
		return 0, unsupportedMatrixOperation(errors.New("You no longer have access to this Inline thread"))
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(threadID))
	if err != nil {
		return 0, inlineMutationError(actionSend, err)
	}
	if portal != nil && portal.MXID != "" {
		return 0, threadHasRoom()
	}
	if !known {
		if err := ic.rememberReplyThread(ctx, sidecar.ReplyThreadAnchor{ChatID: threadID, ParentChatID: parentChatID, ParentMessageID: parentMessageID}); err != nil {
			return 0, inlineMutationError(actionSend, err)
		}
	}
	return threadID, nil
}

// ensureThreadRoot gives a thread message a root to go by. When the original
// message has no row, the reply it falls back to can still say which thread.
func (ic *InlineClient) ensureThreadRoot(ctx context.Context, msg *bridgev2.MatrixMessage) error {
	if msg.ThreadRoot != nil {
		return nil
	} else if !ic.bridgeReady() {
		return missingThreadRoot()
	}
	replied, err := ic.UserLogin.Bridge.DB.Message.GetPartByMXID(ctx, msg.Content.RelatesTo.GetReplyTo())
	if err != nil {
		return inlineMutationError(actionSend, fmt.Errorf("look up the replied-to Matrix message: %w", err))
	}
	if replied == nil || replied.ThreadRoot == "" {
		return missingThreadRoot()
	}
	msg.ThreadRoot = replied
	return nil
}

// quotedMessage is the message a Matrix reply quotes, inside chatID.
func (ic *InlineClient) quotedMessage(msg *bridgev2.MatrixMessage, chatID int64) (*int64, error) {
	if msg.ReplyTo == nil {
		return nil, nil
	}
	quotedChatID, messageID, err := ic.validatedTarget(msg.Portal, msg.ReplyTo)
	if err != nil {
		return nil, err
	}
	if quotedChatID == chatID {
		return &messageID, nil
	}
	if msg.ThreadRoot != nil && msg.ReplyTo.ID == threadRootID(msg.ThreadRoot) {
		// The whole thread replies to its original message already.
		return nil, nil
	}
	return nil, errors.New("Inline can't quote a message from outside this thread")
}

// fetchThreadMessages serves mautrix's backfill of one thread.
func (ic *InlineClient) fetchThreadMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (resp *bridgev2.FetchMessagesResponse, err error) {
	empty := &bridgev2.FetchMessagesResponse{Forward: params.Forward}
	parent, err := ic.validateMessagePortal(params.Portal)
	if err != nil {
		return nil, err
	}
	rootChatID, rootMessageID, err := parseMessageID(params.ThreadRoot)
	chatID, ok := ic.replyThreadOf(params.ThreadRoot)
	if err != nil || parent != rootChatID || rootMessageID <= 0 || !ok || !params.Forward ||
		chatID == parent || ic.removedFromChat(parent) || ic.removedFromChat(chatID) {
		return empty, nil
	}
	if hasRoom, err := ic.hasMatrixRoom(ctx, chatID); err != nil || hasRoom {
		return empty, err
	}
	// The root can be in this same backfill batch and have no database
	// row yet. Check against the source anchor and the receiver instead.
	if dialog, ok := ic.cachedDialog(chatID); ok && dialog.StructureKnown {
		anchor, _ := knownReplyThread(chatID, dialog, nil)
		if anchor == nil || anchor.ParentChatID != parent || anchor.ParentMessageID != rootMessageID {
			return empty, nil
		}
	}
	request := sidecar.HistoryRequest{ChatID: chatID, Limit: backfillLimit(params.Count)}
	if anchor := params.AnchorMessage; anchor != nil {
		if anchor.Room != (networkid.PortalKey{}) && anchor.Room != params.Portal.PortalKey {
			return empty, nil
		}
		if anchor.ID != params.ThreadRoot {
			anchorChatID, messageID, err := parseMessageID(anchor.ID)
			if err != nil || anchorChatID != chatID || messageID <= 0 || anchor.ThreadRoot != params.ThreadRoot {
				return empty, nil
			}
			request.AfterMessageID = &messageID
		}
	}
	if request.AfterMessageID == nil {
		request.BeforeMessageID = new(int64(*request.Limit) + 1)
	}
	var page *sidecar.HistoryPage
	ctx, done := ic.copyHistory(ctx, chatID)
	defer func() { ic.handOverBackfill(ctx, done, params, page, resp) }()
	page, err = ic.Sidecar.History(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("fetch Inline reply thread %d: %w", chatID, err)
	}
	ic.cacheUsers(page.Users)
	messages, _, err := ic.backfillChatMessages(ctx, params.Portal, chatID, params.ThreadRoot, page.Messages)
	if err != nil {
		return nil, err
	}
	return &bridgev2.FetchMessagesResponse{
		Messages:                withBackfillAnchor(messages, params),
		AggressiveDeduplication: true,
		Forward:                 true,
	}, nil
}

// prepareThreadBackfill tells mautrix whether to backfill the thread under a
// message it's about to backfill.
func (ic *InlineClient) prepareThreadBackfill(ctx context.Context, original sidecar.MessageRecord) (backfill bool, err error) {
	thread := original.Metadata.ReplyThread
	if thread == nil || thread.ChatID <= 0 || thread.ChatID == original.ChatID || thread.ReplyCount == 0 || !ic.bridgeReady() {
		return false, nil
	}
	defer func() { err = ic.threadFailure(thread.ChatID, err) }()
	if hasRoom, err := ic.hasMatrixRoom(ctx, thread.ChatID); err != nil || hasRoom {
		return false, err
	}
	if err := ic.rememberReplyThread(ctx, sidecar.ReplyThreadAnchor{ChatID: thread.ChatID, ParentChatID: original.ChatID, ParentMessageID: original.MessageID}); err != nil {
		return false, err
	}
	ic.markThread(thread.ChatID, makeMessageID(original.ChatID, original.MessageID))
	return true, ic.resetThreadCheckpoint(ctx, thread.ChatID)
}

// resetThreadCheckpoint makes catch-up read a reply thread from its start again,
// skipping what Matrix still has. persistHistoryCheckpoint only moves forward.
func (ic *InlineClient) resetThreadCheckpoint(ctx context.Context, chatID int64) error {
	if err := ic.updateThreadMetadata(ctx, chatID, func(meta *PortalMetadata) bool {
		changed := meta.HistoryCheckpoint != 0
		meta.HistoryCheckpoint = 0
		return changed
	}); err != nil {
		return err
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	delete(ic.history, chatID)
	delete(ic.historyLoaded, chatID)
	return nil
}

// isFinalInlineError is an answer from Inline that asking again won't change.
func isFinalInlineError(err error) bool {
	var sidecarErr *sidecar.Error
	if !errors.As(err, &sidecarErr) {
		return false
	}
	switch sidecarErr.Category {
	case "NotFound", "PermissionDenied", "InvalidInput", "Unsupported":
		return true
	default:
		return false
	}
}

// isThreadHistoryError reports whether Inline failed on this thread alone. One
// broken thread must not hold up recovery for the whole account. Connection,
// login and rate limit errors affect every chat, so those are retried.
func isThreadHistoryError(err error) bool {
	if isRateLimitedError(err) {
		return false
	}
	var sidecarErr *sidecar.Error
	if !errors.As(err, &sidecarErr) {
		return false
	}
	switch sidecarErr.Category {
	case "Internal", "Conflict", "ProtocolMismatch":
		return true
	default:
		return isFinalInlineError(err)
	}
}

// missingThreadRoot refuses a thread reply whose original message the bridge
// can't find. In the main chat it would reach people who don't see the thread.
func missingThreadRoot() error {
	return bridgev2.WrapErrorInStatus(errors.New("Matrix thread root isn't bridged")).
		WithStatus(event.MessageStatusFail).WithIsCertain(true).WithSendNotice(true).
		WithErrorReason(event.MessageStatusGenericError).
		WithMessage("The original message is missing or the conversation has moved. Nothing was sent. Check the conversation in Inline.")
}

// threadHasRoom refuses a thread reply when Inline's thread on that message was
// bridged as its own room, where everyone else's replies arrive.
func threadHasRoom() error {
	// Status notices can be visible in the parent. Never reveal the title of
	// a separate room, which can have a different audience.
	message := "This thread has its own room. Reply there or open the conversation in Inline."
	return bridgev2.WrapErrorInStatus(errors.New("Inline reply thread has its own room")).
		WithStatus(event.MessageStatusFail).WithIsCertain(true).WithSendNotice(true).
		WithErrorReason(event.MessageStatusUnsupported).WithMessage(message)
}
