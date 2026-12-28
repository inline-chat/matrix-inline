package connector

import (
	"context"
	"sync"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
)

func queueMatrixRooms(mx *matrix.Connector) {
	handlers := mx.EventProcessor
	if handlers.ExecMode != appservice.Sync {
		return
	}

	// A timeout would let intake skip a blocked enqueue or a room overtake a slow handler.
	handlers.ExecSyncWarnTime, handlers.ExecSyncTimeout = 0, 0
	intake := appservice.NewEventProcessor(mx.AS)
	intake.ExecMode = appservice.Sync
	intake.ExecSyncWarnTime, intake.ExecSyncTimeout = 0, 0
	mx.EventProcessor = intake

	// Bound the number of events held only in memory across all rooms.
	slots := make(chan struct{}, 1024)
	var last sync.Map // Room ID to the done channel of its newest event.
	dispatch := limitTransfers(handlers)
	enqueue := func(ctx context.Context, evt *event.Event) {
		if evt.Mautrix.WasEncrypted {
			// Mautrix redispatches plaintext within the encrypted event's turn.
			dispatch(ctx, evt)
			return
		}

		slots <- struct{}{}
		done := make(chan struct{})
		prev, busy := last.Swap(evt.RoomID, done)
		go func() {
			if busy {
				<-prev.(chan struct{})
			}
			dispatch(ctx, evt)
			close(done)
			last.CompareAndDelete(evt.RoomID, done)
			<-slots
		}()
	}

	// Key delivery runs on a separate loop and must never wait behind a room.
	for typ := range event.TypeMap {
		if typ.Class != event.ToDeviceEventType {
			intake.On(typ, enqueue)
		}
	}
}

func limitTransfers(handlers *appservice.EventProcessor) appservice.EventHandler {
	// Each file transfer holds the whole file in memory more than once, so only two run at a time.
	transfers := make(chan struct{}, 2)
	return func(ctx context.Context, evt *event.Event) {
		content := evt.Content.AsMessage()
		// An edit changes only the caption, so it transfers no file.
		if (evt.Type == event.EventSticker || content.MsgType.IsMedia()) && content.RelatesTo.GetReplaceID() == "" {
			transfers <- struct{}{}
			defer func() { <-transfers }()
		}
		handlers.Dispatch(ctx, evt)
	}
}
