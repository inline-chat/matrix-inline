package connector

import (
	"context"
	"errors"
	"reflect"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// ChatUpserted also requests a member sync, outside this fake's scope.
func (*threadMatrix) GetPowerLevels(context.Context, id.RoomID) (*event.PowerLevelsEventContent, error) {
	return nil, errors.New("no member sync in thread bridge")
}

func (i *threadIntent) SendState(_ context.Context, room id.RoomID, kind event.Type, key string, content *event.Content, _ time.Time) (*mautrix.RespSendEvent, error) {
	i.mu.Lock()
	defer i.mu.Unlock()
	if kind == event.StatePinnedEvents && room == "!room:example.org" && key == "" && content.Raw["com.beeper.exclude_from_timeline"] == true {
		i.pins = append(i.pins, content.Parsed.(*event.PinnedEventsEventContent).Pinned)
	}
	return &mautrix.RespSendEvent{EventID: "$state"}, nil
}

func (b *threadBridge) wantPins(want ...[]id.EventID) {
	b.t.Helper()
	out := &b.matrix.out
	out.mu.Lock()
	defer out.mu.Unlock()
	if !reflect.DeepEqual(out.pins, want) {
		b.t.Fatalf("pin writes = %#v, want %#v", out.pins, want)
	}
	out.pins = nil
}

func (b *threadBridge) wantNoPinFetch() {
	b.t.Helper()
	calls := b.inline.takeCalls()
	if slices.Contains(calls, "/rpc/chat/pins") {
		b.t.Fatalf("refetched pins: %v", calls)
	}
}

func TestChatPinsAfterLiveDelivery(t *testing.T) {
	b := newThreadBridge(t)
	b.markDialogDetailsSynced(7)
	must := mustNoError(t)
	b.inline.pins = map[int64][]int64{7: {12, 11}}
	must(b.syncDialogs(t.Context(), false))
	b.wantPins([]id.EventID{"$root"})
	b.inline.takeCalls()
	b.stored(textMessage(7, 12, 101))
	must(b.syncDialogs(t.Context(), false))
	b.wantPins([]id.EventID{"$root", "$sent1"})
	must(b.syncDialogs(t.Context(), false))
	b.wantPins()
	b.wantNoPinFetch()
}

func TestChatPinsDMRetryAndUnpin(t *testing.T) {
	b := newThreadBridge(t)
	dialog := b.inline.dialogs[7]
	dialog.Kind = "dm"
	dialog.PeerUserID = int64Ptr(7)
	b.inline.dialogs[7] = dialog
	b.rememberDialog(dialog)
	syncPass := func() { t.Helper(); mustNoError(t)(b.syncDialogs(t.Context(), false)) }
	changed := func() {
		t.Helper()
		b.handle(sidecar.ClientEvent{Type: "ChatUpserted", ChatUpserted: &sidecar.ChatIDEvent{ChatID: 7}})
	}
	syncPass()
	b.wantPins()
	b.inline.pins = map[int64][]int64{7: {11}}
	mustNoError(t)(b.reconcileDialogState(t.Context(), dialog))
	syncPass()
	b.wantPins([]id.EventID{"$root"})
	b.inline.pins = nil
	b.inline.pinError = "PermissionDenied"
	changed()
	syncPass()
	b.inline.takeCalls()
	syncPass()
	b.wantPins()
	b.wantNoPinFetch()

	b.inline.pinError = "Internal"
	changed()
	syncPass()
	b.wantPins()
	b.inline.pinError = ""
	syncPass()
	b.wantPins([]id.EventID{})
}

func TestChatPinsAfterRemoval(t *testing.T) {
	for _, evt := range []sidecar.ClientEvent{
		{Type: "MessageDeleted", MessageDeleted: &sidecar.MessageIDEvent{ChatID: 7, MessageID: 11}},
		{Type: "ChatHistoryCleared", ChatHistoryCleared: &sidecar.ChatHistoryClearedEvent{ChatID: 7}},
	} {
		t.Run(evt.Type, func(t *testing.T) {
			b := newThreadBridge(t)
			b.markDialogDetailsSynced(7)
			must := mustNoError(t)
			b.inline.pins = map[int64][]int64{7: {11}}
			must(b.syncDialogs(t.Context(), false))
			b.wantPins([]id.EventID{"$root"})
			b.inline.takeCalls()
			b.handle(evt)

			must(b.syncDialogs(t.Context(), false))
			b.wantPins([]id.EventID{})
			b.wantNoPinFetch()
		})
	}
}

func TestChatPinsAfterFailedSave(t *testing.T) {
	for _, name := range []string{"unchanged", "unpinned"} {
		t.Run(name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.markDialogDetailsSynced(7)
			ctx := t.Context()
			must := mustNoError(t)
			db := b.UserLogin.Bridge.DB
			b.inline.pins = map[int64][]int64{7: {11}}
			_, err := db.Exec(ctx, `CREATE TRIGGER fail_save BEFORE UPDATE ON portal
				WHEN json_extract(NEW.metadata, '$.pinned_events[0]') = '$root'
				BEGIN SELECT RAISE(FAIL, 'save failed'); END`)
			must(err)
			if err := b.fetchPins(ctx, 7); err == nil {
				t.Fatal("expected portal save failure")
			}
			b.wantPins([]id.EventID{"$root"})
			_, err = db.Exec(ctx, "DROP TRIGGER fail_save")
			must(err)
			// Reload the saved metadata and discard cached pins as a restart would.
			saved, err := db.Portal.GetByKey(ctx, b.room.PortalKey)
			must(err)
			b.room.Metadata = saved.Metadata
			b.forgetPins(7)
			want := []id.EventID{"$root"}
			if name == "unpinned" {
				b.inline.pins = nil
				want = []id.EventID{}
			}
			must(b.syncDialogs(ctx, false))
			b.wantPins(want)
			portal, err := db.Portal.GetByKey(ctx, b.room.PortalKey)
			must(err)
			if got := portal.Metadata.(*PortalMetadata).PinnedEvents; !slices.Equal(got, want) {
				t.Fatalf("saved pins = %v, want %v", got, want)
			}
		})
	}
}

func TestChatPinsBeforeFailingHistory(t *testing.T) {
	b := newThreadBridge(t)
	b.inline.pins = map[int64][]int64{7: {11}}
	b.inline.historyError = "BadRequest"
	dialog := b.inline.dialogs[7]
	dialog.LastMessageID = int64Ptr(12)
	for range 2 {
		mustNoError(t)(b.syncDeferredDialogWork(t.Context(), []sidecar.DialogRecord{dialog}, 1))
	}
	if calls := b.inline.takeCalls(); !slices.Equal(calls, []string{"/rpc/chat/pins", "/rpc/history"}) {
		t.Fatalf("expected pins then history across two passes, got %v", calls)
	}
	b.wantPins([]id.EventID{"$root"})
}
