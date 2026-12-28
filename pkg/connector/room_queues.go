package connector

import (
	"context"

	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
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
	last := make(map[id.RoomID]chan struct{})
	enqueue := func(ctx context.Context, evt *event.Event) {
		if evt.Mautrix.WasEncrypted {
			// Mautrix redispatches plaintext within the encrypted event's turn.
			handlers.Dispatch(ctx, evt)
			return
		}

		// Only the synchronous intake loop touches last.
		slots <- struct{}{}
		prev := last[evt.RoomID]
		done := make(chan struct{})
		last[evt.RoomID] = done
		go func() {
			if prev != nil {
				<-prev
			}
			handlers.Dispatch(ctx, evt)
			close(done)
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
