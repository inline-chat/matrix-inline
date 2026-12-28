package connector

import (
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// inlineAction names what a Matrix user tried to do in Inline, for messages.
type inlineAction string

const (
	actionPress  inlineAction = "press"
	actionSend   inlineAction = "send"
	actionEdit   inlineAction = "edit"
	actionClear  inlineAction = "clear history"
	actionDelete inlineAction = "delete"
	actionPin    inlineAction = "pin"
	actionReact  inlineAction = "react"
	actionAck    inlineAction = "ack"
	actionChat   inlineAction = "change chat"
)

// unconfirmedSendMessage is shown when Inline may or may not have the message.
const unconfirmedSendMessage = "Inline didn't confirm this message. Check Inline before sending it again."

// inlineMutationError turns a failed Inline request into the status a Matrix
// user sees: final or retriable, why, and a fixed message they can act on.
// The adapter's own error text stays in the wrapped error for logs.
func inlineMutationError(action inlineAction, err error) bridgev2.MessageStatus {
	category := ""
	var retryAfter *uint64
	var sidecarErr *sidecar.Error
	if errors.As(err, &sidecarErr) {
		category = sidecarErr.Category
		retryAfter = sidecarErr.RetryAfterSeconds
	}
	status := bridgev2.WrapErrorInStatus(fmt.Errorf("Inline %s failed: %w", action, err)).WithSendNotice(true)
	final := func(reason event.MessageStatusReason, message string) bridgev2.MessageStatus {
		return status.WithStatus(event.MessageStatusFail).WithIsCertain(true).WithErrorReason(reason).WithMessage(message)
	}
	if action == actionClear && (category == "PermissionDenied" || category == "InvalidInput") {
		return final(event.MessageStatusNoPermission, "You can't clear this chat's history in Inline. Check your permissions there.")
	}
	switch category {
	case "PermissionDenied":
		if action == actionPress {
			return final(event.MessageStatusNoPermission, "Your Inline account doesn't have access to this bot action.")
		}
		if action == actionDelete {
			return final(event.MessageStatusNoPermission, "You can't delete this message in Inline. In workspaces, only admins can delete other people's messages.")
		}
		return final(event.MessageStatusNoPermission, "You don't have permission to do that in this Inline chat.")
	case "InvalidInput", "Unsupported":
		if action == actionChat && category == "InvalidInput" && sidecarErr.Reason == sidecar.ReasonChildThreads {
			const blocked = "This chat still has child threads. Nothing was deleted. Review them in Inline before deleting this chat."
			status.InternalError = fmt.Errorf("%s (%w)", blocked, status.InternalError)
			return final(event.MessageStatusUnsupported, blocked)
		}
		return final(event.MessageStatusUnsupported, map[inlineAction]string{
			actionPress:  "Nothing was pressed. Check the code on the latest message or use Inline.",
			actionSend:   "Inline doesn't accept this message.",
			actionEdit:   "Inline doesn't accept this edit.",
			actionDelete: "Inline can't delete this message.",
			actionPin:    "Inline can't pin or unpin this message.",
			actionReact:  "Inline doesn't accept this reaction.",
			actionAck:    "Inline can't ack this message, or it isn't available to you.",
			actionClear:  "Inline can't clear this chat's history.",
			actionChat:   "Inline doesn't accept this change.",
		}[action])
	case "NotFound":
		if action == actionPress {
			return final(event.MessageStatusGenericError, "The bot or message is no longer available in Inline.")
		}
		if action == actionPin {
			return final(event.MessageStatusGenericError, "This message or chat is no longer available to you in Inline.")
		}
		if action == actionSend || action == actionChat || action == actionClear {
			return final(event.MessageStatusGenericError, "This chat is no longer available in Inline.")
		}
		if action == actionAck {
			return final(event.MessageStatusGenericError, "That message isn't available to you in Inline.")
		}
		return final(event.MessageStatusGenericError, "That message no longer exists in Inline.")
	case "Conflict":
		return final(event.MessageStatusGenericError, "This changed in Inline in the meantime. Try again.")
	case "AuthRequired", "AuthExpired", "ReloginRequired":
		return final(event.MessageStatusNoPermission, "Your Inline session expired. Log in to the bridge again.")
	case "ProtocolMismatch":
		return final(event.MessageStatusBridgeUnavailable, "The bridge and its Inline adapter don't match. Ask the bridge admin to update it.")
	case "RateLimited":
		message := "Inline is limiting requests. Try again in a moment."
		if retryAfter != nil && *retryAfter > 0 {
			message = fmt.Sprintf("Inline is limiting requests. Try again in %d seconds.", *retryAfter)
		}
		return status.WithStatus(event.MessageStatusRetriable).WithIsCertain(true).WithErrorReason(event.MessageStatusNetworkError).WithMessage(message)
	default:
		message := "Couldn't reach Inline. Try again."
		switch action {
		case actionPress:
			message = "Inline didn't confirm this press. Check Inline before pressing it again."
		case actionClear:
			message = "Inline didn't confirm the history clear. Check Inline before trying again."
		case actionPin:
			message = "Inline didn't confirm the change. Check the message's pin in Inline before trying again."
		case actionAck:
			message = "Inline didn't confirm this. Run the command without set or clear to check."
		default:
			if category == "CommitOutcomeUnknown" {
				message = unconfirmedSendMessage
			}
		}
		return status.WithStatus(event.MessageStatusRetriable).WithIsCertain(false).WithErrorReason(event.MessageStatusNetworkError).WithMessage(message)
	}
}

// untargetableError is for Matrix events whose target isn't a bridged message.
func untargetableError(err error) error {
	return bridgev2.WrapErrorInStatus(err).WithStatus(event.MessageStatusFail).WithIsCertain(true).WithSendNotice(true).
		WithErrorReason(event.MessageStatusUnsupported).WithMessage("That message isn't bridged to Inline.")
}

// unconfirmedSendError is for a send whose Inline outcome is unknown.
func unconfirmedSendError(err error) error {
	return bridgev2.WrapErrorInStatus(err).WithIsCertain(false).WithSendNotice(true).
		WithErrorReason(event.MessageStatusGenericError).WithMessage(unconfirmedSendMessage)
}

// failedTransactionError is for an Inline transaction that failed or was
// cancelled. It's final: the transaction won't be retried.
func failedTransactionError(state sidecar.TransactionState, failure *sidecar.Failure) bridgev2.MessageStatus {
	var status bridgev2.MessageStatus
	if failure != nil && failure.Category != "" {
		status = inlineMutationError(actionSend, &sidecar.Error{Category: failure.Category, Message: failure.Message})
	} else {
		message := "Inline rejected the message."
		if state == sidecar.TransactionCancelled {
			message = "The message was cancelled before Inline accepted it."
		}
		status = bridgev2.WrapErrorInStatus(fmt.Errorf("Inline transaction %s", state)).WithSendNotice(true).
			WithErrorReason(event.MessageStatusGenericError).WithMessage(message)
	}
	return status.WithStatus(event.MessageStatusFail).WithIsCertain(true)
}

// inlineRespError is for provisioning calls (start chat, create group, search),
// which answer with an HTTP error instead of a message status.
func inlineRespError(err error) error {
	var sidecarErr *sidecar.Error
	if !errors.As(err, &sidecarErr) {
		return errInlineUnavailable.WithInternalError(err)
	}
	switch sidecarErr.Category {
	case "PermissionDenied":
		return bridgev2.RespError(mautrix.MForbidden.WithMessage("You don't have permission to do that in Inline.")).WithInternalError(err)
	case "NotFound":
		return bridgev2.RespError(mautrix.MNotFound.WithMessage("Inline couldn't find that.")).WithInternalError(err)
	case "InvalidInput", "Unsupported", "Conflict":
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Inline doesn't accept this request.")).WithInternalError(err)
	case "RateLimited":
		return bridgev2.RespError(mautrix.MLimitExceeded.WithMessage("Inline is limiting requests. Try again in a moment.").WithStatus(http.StatusBadRequest)).WithInternalError(err)
	case "AuthRequired", "AuthExpired", "ReloginRequired":
		return bridgev2.RespError(mautrix.MForbidden.WithMessage("Your Inline session expired. Log in to the bridge again.")).WithInternalError(err)
	default:
		return errInlineUnavailable.WithInternalError(err)
	}
}

var errInlineUnavailable = bridgev2.RespError{ErrCode: "FI.MAU.INLINE.SIDECAR_UNAVAILABLE", StatusCode: http.StatusInternalServerError,
	Err: "The bridge can't reach Inline right now. Try again later."}

func groupMemberError(name string, groups []string) error {
	source, target := "the group", "the group"
	if len(groups) > 1 {
		source, target = "the groups", "those groups"
	}
	message := fmt.Sprintf("Nothing changed in Inline. %s is here through %s %s. Remove them from %s in Inline. This room may still list them afterwards. Remove them here again only if Inline still lists them as a direct participant in this thread.", name, source, `"`+strings.Join(groups, `", "`)+`"`, target)
	return bridgev2.WrapErrorInStatus(errors.New("Inline group membership grants thread access")).
		WithStatus(event.MessageStatusFail).WithIsCertain(true).WithSendNotice(true).
		WithErrorReason(event.MessageStatusUnsupported).WithMessage(message)
}

// missingReplyTarget refuses a reply whose original the bridge can't find.
// Without the quote the same words can mean something else to everyone in Inline.
func missingReplyTarget() error {
	return bridgev2.WrapErrorInStatus(errors.New("Matrix reply target isn't bridged")).
		WithStatus(event.MessageStatusFail).WithIsCertain(true).WithSendNotice(true).
		WithErrorReason(event.MessageStatusGenericError).
		WithMessage("The bridge can't find the message you're replying to, so nothing was sent. Send it again without the reply.")
}
