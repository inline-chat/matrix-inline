package connector

import (
	"context"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// pendingSendTimeout is how long a Matrix send that Inline hadn't confirmed
// when the request returned waits for Inline's copy or a failure.
const pendingSendTimeout = 2 * time.Minute

// pendingSend is a Matrix send waiting on its Inline transaction. Inline's copy
// of the message resolves it through the framework's pending-message match; a
// failed or cancelled transaction resolves it here.
type pendingSend struct {
	msg        *bridgev2.MatrixMessage
	since      time.Time
	chatID     int64
	key        networkid.PortalKey
	threadRoot networkid.MessageID
	finalID    int64
}

func (ic *InlineClient) trackPendingSend(txnID networkid.TransactionID, msg *bridgev2.MatrixMessage, chatID int64) {
	ic.pendingSendsMu.Lock()
	defer ic.pendingSendsMu.Unlock()
	if ic.pendingSends == nil {
		ic.pendingSends = make(map[networkid.TransactionID]pendingSend)
	}
	now := time.Now()
	for id, pending := range ic.pendingSends {
		// The framework has already timed these out.
		if now.Sub(pending.since) > 2*pendingSendTimeout {
			delete(ic.pendingSends, id)
		}
	}
	pending := pendingSend{msg: msg, since: now, chatID: chatID, key: msg.Portal.PortalKey}
	if msg.ThreadRoot != nil {
		pending.threadRoot = threadRootID(msg.ThreadRoot)
	}
	ic.pendingSends[txnID] = pending
}

func (ic *InlineClient) takePendingSend(txnID networkid.TransactionID) (pendingSend, bool) {
	ic.pendingSendsMu.Lock()
	defer ic.pendingSendsMu.Unlock()
	pending, ok := ic.pendingSends[txnID]
	if ok {
		delete(ic.pendingSends, txnID)
	}
	return pending, ok
}

func (ic *InlineClient) resolvePendingSend(ctx context.Context, txn *sidecar.TransactionEvent, state sidecar.TransactionState) {
	txnID := networkid.TransactionID(txn.Identity.TransactionID)
	if state == sidecar.TransactionCompleted {
		// The SDK emits completion before MessageUpserted, and may not
		// supply a full MessageStored. Keep the match until Matrix saves
		// it, and let the upsert use the confirmed ID if it arrives first.
		ic.pendingSendsMu.Lock()
		defer ic.pendingSendsMu.Unlock()
		if pending, ok := ic.pendingSends[txnID]; ok && txn.Identity.FinalMessageID != nil && *txn.Identity.FinalMessageID > 0 {
			pending.finalID = *txn.Identity.FinalMessageID
			ic.pendingSends[txnID] = pending
		}
		return
	}
	pending, ok := ic.takePendingSend(txnID)
	if !ok {
		return
	}
	pending.msg.RemovePending(txnID)
	status := failedTransactionError(state, txn.Failure)
	pending.msg.Portal.Bridge.Matrix.SendMessageStatus(ctx, &status, bridgev2.StatusEventInfoFromEvent(pending.msg.Event))
}

func (send pendingSend) matches(place chatPlace, data sidecar.MessageRecord) bool {
	return send.chatID == data.ChatID && send.key == place.key && send.threadRoot == place.threadRoot &&
		(send.finalID == 0 || send.finalID == data.MessageID)
}

// pendingEcho identifies an outgoing history row by its confirmed Inline
// message ID. Until that is known, any untagged self-message in this exact
// chat and Matrix destination may already be visible. Never match by text.
func (ic *InlineClient) pendingEcho(place chatPlace, data sidecar.MessageRecord) (txnID networkid.TransactionID, pending bool) {
	if !data.IsOutgoing {
		return "", false
	}
	ic.pendingSendsMu.Lock()
	defer ic.pendingSendsMu.Unlock()
	if tagged := transactionIDForMessage(data); tagged != "" {
		// The framework's transaction map covers a whole portal, which
		// can host many Inline chats. Never use a tag from another chat.
		send, ok := ic.pendingSends[tagged]
		if ok && !send.matches(place, data) {
			return "", false
		}
		return tagged, ok
	}
	for id, send := range ic.pendingSends {
		if !send.matches(place, data) {
			continue
		}
		if send.finalID != 0 {
			return id, true
		}
		if time.Since(send.since) < pendingSendTimeout {
			pending = true
		}
	}
	return "", pending
}
