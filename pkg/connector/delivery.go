package connector

import (
	"context"
	"errors"
	"fmt"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// verifyMessageDelivery requires a durable projection, rather than trusting
// queue admission or an ignored event for a room that has not been created.
func (ic *InlineClient) verifyMessageDelivery(ctx context.Context, chatID, messageID int64) error {
	key := ic.portalKeyForChat(chatID)
	parts, err := ic.UserLogin.Bridge.DB.Message.GetAllPartsByID(ctx, key.Receiver, makeMessageID(chatID, messageID))
	if err != nil {
		return fmt.Errorf("read delivered message mapping: %w", err)
	}
	if len(parts) == 0 {
		return errors.New("message delivery has no durable Matrix mapping")
	}
	for _, part := range parts {
		inPlace := part.Room == key || (part.ThreadRoot != "" && part.Room.Receiver == key.Receiver)
		if !inPlace || part.MXID == "" || part.HasFakeMXID() {
			return errors.New("message delivery has no real same-portal Matrix mapping")
		}
	}
	return nil
}

type matrixSendErrorKey struct{}

type matrixSendFailure struct {
	err    error
	intent bridgev2.MatrixAPI
}

// HandleMatrixSendError preserves the reason before mautrix turns a permanent
// send failure into an ignored event. Leave retries to the sidecar replay.
func (ic *InlineClient) HandleMatrixSendError(ctx context.Context, sendErr *bridgev2.MatrixSendError) bool {
	if dst, ok := ctx.Value(matrixSendErrorKey{}).(*matrixSendFailure); ok {
		*dst = matrixSendFailure{sendErr.Err, sendErr.Intent}
	}
	return false
}

func matrixRefusedForGood(err error) bool {
	var mxErr mautrix.RespError
	if errors.As(err, &mxErr) && mxErr.CanRetry {
		return false
	}
	// Match mautrix's blockBubblingEventError, plus permanent size limits.
	return errors.Is(err, mautrix.MForbidden) || errors.Is(err, mautrix.MNotFound) ||
		errors.Is(err, mautrix.MBadJSON) || errors.Is(err, mautrix.MInvalidParam) ||
		errors.Is(err, mautrix.MBadState) || matrixUploadTooLarge(err)
}

// inEveryRoom tells a sender the homeserver won't let the bridge act for, such
// as when the registration doesn't cover it, from one refused by a single room.
// Synapse answers both with M_FORBIDDEN, but only the first can be corrected
// for all the messages that were refused.
func (failure matrixSendFailure) inEveryRoom(ctx context.Context) bool {
	if !errors.Is(failure.err, mautrix.MForbidden) {
		return false
	}
	sender, ok := failure.intent.(appserviceIntent)
	if !ok || sender.Matrix() == nil {
		return false
	}
	_, err := sender.Matrix().Whoami(ctx)
	return err != nil && !errors.Is(err, mautrix.MUnrecognized)
}

func (ic *InlineClient) reportRefusedMessage(ctx context.Context, room id.RoomID, msg sidecar.MessageRecord, reason error) {
	login := ic.UserLogin
	login.Log.Warn().Err(reason).Int64("chat_id", msg.ChatID).Int64("message_id", msg.MessageID).
		Int64("sender_id", msg.SenderID).Msg("Skipping Inline message refused by Matrix")

	if _, reported := ic.refusedRooms.LoadOrStore(room, struct{}{}); reported {
		return
	}
	err := sendManagementNotice(ctx, login, fmt.Sprintf("Matrix refused a message or edit in %s, so it was skipped. Your other chats still work. Further refusals in that room are only in the bridge log.",
		room.URI().MatrixToURL()))
	if err != nil {
		ic.refusedRooms.Delete(room)
		login.Log.Warn().Err(err).Msg("Failed to send Matrix refusal notice")
	}
}

func sendManagementNotice(ctx context.Context, login *bridgev2.UserLogin, body string) error {
	room, err := login.User.GetManagementRoom(ctx)
	if err != nil {
		return err
	}
	_, err = login.Bridge.Bot.SendMessage(ctx, room, event.EventMessage, &event.Content{
		Parsed: &event.MessageEventContent{MsgType: event.MsgNotice, Body: body},
	}, nil)
	return err
}
