package connector

import (
	"crypto/rand"
	"fmt"
	"strconv"
	"strings"
	"time"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func parseClearHistoryCommand(args []string) (sidecar.ClearHistoryRequest, bool) {
	var request sidecar.ClearHistoryRequest
	if len(args) < 1 || len(args) > 2 || (len(args) == 2 && args[1] != "--threads") {
		return request, false
	}
	if args[0] != "all" {
		days, err := strconv.ParseInt(args[0], 10, 32)
		if err != nil || days < 1 || days > 36500 || strconv.FormatInt(days, 10) != args[0] {
			return request, false
		}
		request.KeepLastDays = int32(days)
	}
	request.DeleteReplyThreads = len(args) == 2
	return request, true
}

// Keep just the latest prompt per login. A restart, disconnect, newer prompt
// or completed attempt invalidates it, including an attempt with a lost reply.
type historyClearConfirmation struct {
	request        sidecar.ClearHistoryRequest
	actor          id.UserID
	source, target id.RoomID
	code           string
	expires        time.Time
}

func (ic *InlineClient) authorizeHistoryClear(scope historyClearConfirmation) (string, bool) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if !ic.loggedIn {
		return "", false
	}
	if scope.code == "" {
		scope.code = rand.Text()[:10]
		scope.expires = time.Now().Add(2 * time.Minute)
		ic.pendingClear = &scope
		return scope.code, false
	}
	pending := ic.pendingClear
	if pending == nil || !time.Now().Before(pending.expires) {
		return "", false
	}
	scope.expires = pending.expires
	if *pending != scope {
		return "", false
	}
	ic.pendingClear = nil
	return "", true
}

func fnInlineClearHistory(ce *commands.Event) {
	const usage = "Usage: `$cmdprefix inline-clear-history <days|all> [--threads]` in the main timeline. Specify 1 to 36500 days to keep, or all to delete everything. This deletes for everyone."
	const linkUsage = "Usage: `$cmdprefix inline-clear-history <message link> <days|all> [--threads]`. Link to a message in the main chat."
	const mainOnly = "History can only be cleared from the room's main timeline. You can also send the bridge bot a link to a main timeline message in your private management room."
	portal, args := ce.Portal, ce.Args
	var client *InlineClient
	var link string
	if portal == nil {
		if ce.ReplyTo != "" {
			ce.Reply(mainOnly)
			return
		}
		target := resolveCommandTarget(ce, usage, linkUsage, func(args []string) bool { return len(args) >= 1 })
		if target == nil {
			return
		}
		if target.row.ThreadRoot != "" || target.chatID != portalChatID(target.portal.PortalKey) {
			ce.Reply(mainOnly)
			return
		}
		portal, client, args = target.portal, target.client, target.args
		link = portal.MXID.EventURI(target.row.MXID).MatrixToURL() + " "
	} else {
		// GetReplyTo alone misses thread messages without a fallback reply.
		msg := originalCommand(ce)
		ce.Redact()
		if portal.MXID != ce.OrigRoomID || ce.ReplyTo != "" || msg == nil ||
			(msg.RelatesTo != nil && (msg.RelatesTo.Type != "" || msg.RelatesTo.GetReplyTo() != "")) || !privateCommandRoom(ce) {
			ce.Reply(mainOnly)
			return
		}
		client = commandClient(ce, portal)
	}
	code := ""
	if len(args) >= 3 && args[len(args)-2] == "--confirm" {
		code = args[len(args)-1]
		args = args[:len(args)-2]
	}
	request, ok := parseClearHistoryCommand(args)
	if !ok {
		ce.Reply(usage)
		return
	}
	request.ChatID = portalChatID(portal.PortalKey)
	if request.ChatID == 0 || client == nil || !client.IsLoggedIn() || client.removedFromChat(request.ChatID) || client.portalKeyForChat(request.ChatID) != portal.PortalKey {
		ce.Reply("This room isn't connected to your Inline account.")
		return
	}
	// Link resolution and redaction may have taken time. Recheck before
	// issuing a confirmation code, so a withheld prompt leaves no new code.
	if code == "" && !canSendPrivateResult(ce) {
		return
	}
	prompt, confirmed := client.authorizeHistoryClear(historyClearConfirmation{request: request, actor: ce.User.MXID, source: ce.OrigRoomID, target: portal.MXID, code: code})
	if prompt != "" {
		effect := "all messages in this chat"
		if request.KeepLastDays > 0 {
			effect = fmt.Sprintf("messages older than %d days in this chat", request.KeepLastDays)
		}
		warning := "Reply threads will be kept."
		if request.DeleteReplyThreads {
			warning = "This also deletes every reply thread on those messages, including recent and nested replies."
		}
		ce.Reply("This permanently deletes %s for everyone in Inline. %s To proceed within two minutes, send `$cmdprefix inline-clear-history %s%s --confirm %s`.", effect, warning, link, strings.Join(args, " "), prompt)
		return
	}
	if !confirmed {
		ce.Reply("That confirmation expired or didn't match this request. To start over, send the command without --confirm.")
		return
	}
	if err := client.Sidecar.ClearHistory(ce.Ctx, request); err != nil {
		replyPrivate(ce, "%s", inlineMutationError(actionClear, err).Message)
		return
	}
	// Only Inline's ChatHistoryCleared updates decide which events to redact.
	if request.KeepLastDays > 0 {
		replyPrivate(ce, "Inline cleared this chat's older history for everyone (days kept: %d). Messages here disappear as the update arrives.", request.KeepLastDays)
	} else {
		replyPrivate(ce, "Inline cleared this chat's history for everyone. Messages here disappear as the update arrives.")
	}
}
