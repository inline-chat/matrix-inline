package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// ChatUpserted also requests a member sync, outside this fake's scope.
func (*threadMatrix) GetPowerLevels(context.Context, id.RoomID) (*event.PowerLevelsEventContent, error) {
	return nil, errors.New("no member sync in thread bridge")
}

func (i *threadIntent) SendState(ctx context.Context, room id.RoomID, kind event.Type, key string, content *event.Content, ts time.Time) (*mautrix.RespSendEvent, error) {
	if _, pins := content.Parsed.(*event.PinnedEventsEventContent); pins && (kind != event.StatePinnedEvents || room != "!room:example.org" || key != "" || content.Raw["com.beeper.exclude_from_timeline"] != true) {
		i.t.Errorf("unexpected pin state: room=%q type=%v key=%q raw=%v", room, kind, key, content.Raw)
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.state.SendState(ctx, room, kind, key, content, ts)
}

func (b *threadBridge) wantPins(want ...[]id.EventID) {
	b.t.Helper()
	got := b.matrix.out.takePins()
	if !reflect.DeepEqual(got, want) {
		b.t.Fatalf("pin writes = %#v, want %#v", got, want)
	}
}

func (i *threadIntent) takePins() (pins [][]id.EventID) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, state := range i.state.states {
		if state.typ == event.StatePinnedEvents {
			pins = append(pins, state.content.Parsed.(*event.PinnedEventsEventContent).Pinned)
		}
	}
	i.state.states = nil
	return pins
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

func TestChatPinsChangeDuringFetch(t *testing.T) {
	b := newThreadBridge(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Inline unpinned the message after taking the snapshot.
		b.forgetPins(7)
		writeConnectorSidecarResult(t, w, "chat_pins", []int64{11})
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	mustNoError(t)(b.fetchPins(t.Context(), 7))
	b.wantPins()
	if ids, known := b.cachedPins(7); known {
		t.Fatalf("cached invalidated pins %v", ids)
	}
}

func TestChatPinsLeaveHistoryBudget(t *testing.T) {
	b := newThreadBridge(t)
	b.inline.pinError = "Internal"
	dialog := b.inline.dialogs[7]
	dialog.LastMessageID = int64Ptr(12)
	dialogs := []sidecar.DialogRecord{dialog, {ChatID: 8}}
	mustNoError(t)(b.syncDeferredDialogWork(t.Context(), dialogs, 2))
	if calls := b.inline.takeCalls(); !slices.Equal(calls, []string{"/rpc/chat/pins", "/rpc/history"}) {
		t.Fatalf("expected pins then history, got %v", calls)
	}
}

func TestInlinePinCommands(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	br := b.room.Bridge
	br.Config.CommandPrefix = "!inline"
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	user := b.UserLogin.User
	run := func(command string, target id.EventID, notice string, want ...sidecar.PinMessageRequest) {
		t.Helper()
		br.Commands.Handle(t.Context(), b.room.MXID, "$command", user, command, target)
		sent := b.matrix.out.take()
		if len(sent) != 2 || sent[0].redacts != "$command" || sent[1].message == nil || sent[1].message.MsgType != event.MsgNotice {
			t.Fatalf("got %+v, want command redaction and one notice", sent)
		}
		if got := sent[1].message.Body; got != notice {
			t.Fatalf("notice = %q, want %q", got, notice)
		}
		b.wantPins()
		b.inline.mu.Lock()
		defer b.inline.mu.Unlock()
		if !reflect.DeepEqual(b.inline.pinRequests, want) {
			t.Fatalf("pin requests = %+v, want %+v", b.inline.pinRequests, want)
		}
		b.inline.pinRequests = nil
	}
	pin := sidecar.PinMessageRequest{ChatID: 7, MessageID: 11}
	run("inline-pin", "$root", "Pinned in Inline.", pin)
	run("inline-unpin", "$root", "Unpinned in Inline.", sidecar.PinMessageRequest{ChatID: 7, MessageID: 11, Unpin: true})
	run("inline-pin", "", "Reply to the message you want to pin with `!inline inline-pin`.")
	run("inline-pin $other", "$root", "Reply to the message you want to pin with `!inline inline-pin`.")
	run("inline-unpin", "", "Reply to the message you want to unpin with `!inline inline-unpin`.")
	run("inline-pin", "$unknown", "That message isn't bridged to Inline.")
	run("inline-pin", "$sent1", "Messages inside a Matrix thread can't be pinned or unpinned from here. Use Inline instead.")
	b.inline.mu.Lock()
	b.inline.pinError = "InvalidInput"
	b.inline.mu.Unlock()
	run("inline-pin", "$root", "Inline can't pin or unpin this message.", pin)
	br.Commands.Handle(t.Context(), "!unbridged:example.org", "$command", user, "inline-unpin", "$root")
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].message == nil || sent[0].message.Body != "That command can only be ran in portal rooms." {
		t.Fatalf("expected portal requirement, got %+v", sent)
	}
	other, err := br.GetUserByMXID(t.Context(), "@other:example.org")
	mustNoError(t)(err)
	br.Commands.Handle(t.Context(), b.room.MXID, "$command", other, "inline-pin", "$root")
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].message == nil || sent[0].message.Body != "That command requires you to be logged in." {
		t.Fatalf("expected login requirement, got %+v", sent)
	}
	mustNoError(t)(br.DB.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "43", UserMXID: other.MXID, Metadata: &UserLoginMetadata{}}))
	login, err := br.GetExistingUserLoginByID(t.Context(), "43")
	mustNoError(t)(err)
	t.Cleanup(login.BridgeState.Destroy)
	user = other
	run("inline-pin", "$root", "Your Inline account isn't connected to this room. Check that you're logged in to the bridge and that your account is in this chat.")
}

func TestReadsAcrossPinCommand(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	scope, _, err := b.readScopeForChat(ctx, 7)
	mustNoError(t)(err)
	messages := b.room.Bridge.DB.Message
	mustNoError(t)(messages.Insert(ctx, &database.Message{ID: makeMessageID(7, 12), Room: scope.key, SenderID: "7", MXID: "$next", Timestamp: time.Unix(101, 0), Metadata: &MessageMetadata{}}))
	bot := b.matrix.out.GetMXID()
	timeline := []*event.Event{
		{ID: "$root", Type: event.EventEncrypted},
		{ID: "$command", Type: event.EventEncrypted, Sender: b.UserLogin.UserMXID, Unsigned: event.Unsigned{RedactedBecause: &event.Event{Type: event.EventRedaction, Sender: bot}}},
		{ID: "$notice", Type: event.EventEncrypted, Sender: bot},
		{ID: "$next", Type: event.EventEncrypted},
	}
	prefix, err := verifiedReadPrefix(ctx, timeline, scope, 12, messages.GetPartByMXID)
	if err != nil || prefix != "$next" {
		t.Errorf("read prefix = %s, %v; want $next", prefix, err)
	}
	readTo, safe, err := verifiedSourceReadReceipt(ctx, timeline, scope, "$next", 12, messages.GetPartByMXID)
	if err != nil || !safe || readTo != 12 {
		t.Errorf("source receipt = %d, %v, %v; want 12, true, nil", readTo, safe, err)
	}
}
