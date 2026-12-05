package connector

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

// pendingSendTimeout is how long a Matrix send that Inline hadn't confirmed
// when the request returned waits for Inline's copy or a failure.
const pendingSendTimeout = 2 * time.Minute

// pendingSend is a Matrix send waiting on its Inline transaction. Inline's copy
// of the message resolves it through the framework's pending-message match; a
// failed or cancelled transaction resolves it here.
type pendingSend struct {
	msg   *bridgev2.MatrixMessage
	since time.Time
}

func (ic *InlineClient) trackPendingSend(txnID networkid.TransactionID, msg *bridgev2.MatrixMessage) {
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
	ic.pendingSends[txnID] = pendingSend{msg: msg, since: now}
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
	pending, ok := ic.takePendingSend(txnID)
	if !ok || state == sidecar.TransactionCompleted {
		// A completed send resolves when Inline's copy of the message arrives.
		return
	}
	pending.msg.RemovePending(txnID)
	message := "Inline rejected the message"
	if txn.Failure != nil && strings.TrimSpace(txn.Failure.Message) != "" {
		message = txn.Failure.Message
	} else if state == sidecar.TransactionCancelled {
		message = "The message was cancelled before Inline accepted it"
	}
	status := bridgev2.WrapErrorInStatus(errors.New(message)).
		WithErrorAsMessage().
		WithStatus(event.MessageStatusFail).
		WithIsCertain(true).
		WithSendNotice(true).
		WithErrorReason(event.MessageStatusGenericError)
	pending.msg.Portal.Bridge.Matrix.SendMessageStatus(ctx, &status, bridgev2.StatusEventInfoFromEvent(pending.msg.Event))
}
