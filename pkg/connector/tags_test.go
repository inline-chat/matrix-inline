package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

func TestPinnedChatsAreFavouritesAndArchiveIsOptIn(t *testing.T) {
	yes, no := boolPtr(true), boolPtr(false)
	for _, test := range []struct {
		name              string
		pinned, archived  *bool
		archiveOptIn      bool
		want              event.RoomTag
		wantKnown, create bool
	}{
		{"pinned", yes, no, false, event.RoomTagFavourite, true, true},
		{"pinned wins over archived", yes, yes, true, event.RoomTagFavourite, true, true},
		{"archived without opt-in", no, yes, false, "", true, false},
		{"archived with opt-in", no, yes, true, event.RoomTagLowPriority, true, true},
		{"neither", no, no, true, "", true, false},
		{"pin unknown", nil, yes, true, "", false, false},
		{"archive unknown with opt-in", no, nil, true, "", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			ic := &InlineClient{archiveToLowPriority: test.archiveOptIn}
			dialog := sidecar.DialogRecord{ChatID: 7, Pinned: test.pinned, Archived: test.archived}
			tag, known := ic.dialogTag(dialog)
			if tag != test.want || known != test.wantKnown {
				t.Fatalf("dialogTag() = %q %v, want %q %v", tag, known, test.want, test.wantKnown)
			}
			info := ic.chatInfoForDialog(context.Background(), dialog, nil)
			got := info.UserLocal != nil && info.UserLocal.Tag != nil && *info.UserLocal.Tag == test.want
			if got != test.create {
				t.Fatalf("creation tag set = %v, want %v (%+v)", got, test.create, info.UserLocal)
			}
		})
	}
}

func TestInlinePinChangeQueuesOneTagChange(t *testing.T) {
	ic := &InlineClient{}
	if !ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(false)}) {
		t.Fatal("first sight of a dialog is a change")
	}
	if len(ic.pendingTags) != 0 {
		t.Fatal("first sight queued a tag; it must only seed")
	}
	if !ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(true)}) {
		t.Fatal("a pin is a change")
	}
	if tag, ok := ic.pendingTags[7]; !ok || tag != event.RoomTagFavourite {
		t.Fatalf("pending tag = %q %v, want favourite", tag, ok)
	}
	// A record that doesn't say whether the chat is pinned keeps the pin.
	ic.rememberDialog(sidecar.DialogRecord{ChatID: 7})
	if dialog, _ := ic.cachedDialog(7); !boolValue(dialog.Pinned) {
		t.Fatal("partial record cleared the pin")
	}
	ic.applyPendingTag(context.Background(), nil, 7)
	if _, ok := ic.pendingTags[7]; ok {
		t.Fatal("pending tag kept after the resync")
	}
	// Archiving without the opt-in changes nothing in Matrix.
	ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(true), Archived: boolPtr(true)})
	ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(true), Archived: boolPtr(false)})
	if len(ic.pendingTags) != 0 {
		t.Fatalf("archive queued a tag without archive_to_low_priority: %v", ic.pendingTags)
	}
}

func TestRoomTagChangesReachInlineOnceAndEchoesDont(t *testing.T) {
	var pins, archives []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		raw, _ := json.Marshal(body)
		switch r.URL.Path {
		case "/rpc/dialog/pinned":
			pins = append(pins, string(raw))
		case "/rpc/dialog/archived":
			archives = append(archives, string(raw))
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		writeConnectorSidecarResult(t, w, "empty", nil)
	}))
	t.Cleanup(server.Close)
	ic := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(false), Archived: boolPtr(true)})
	tags := func(names ...event.RoomTag) *event.TagEventContent {
		content := &event.TagEventContent{Tags: map[event.RoomTag]event.TagMetadata{}}
		for _, name := range names {
			content.Tags[name] = event.TagMetadata{}
		}
		return content
	}
	roomTag := func(prev, next *event.TagEventContent) *bridgev2.MatrixRoomTag {
		msg := &bridgev2.MatrixRoomTag{PrevContent: prev}
		msg.Portal, msg.Content = testPortal("7"), next
		return msg
	}

	// Favouriting pins. The archived chat isn't touched: its tag didn't change.
	if err := ic.HandleRoomTag(context.Background(), roomTag(tags(), tags(event.RoomTagFavourite))); err != nil {
		t.Fatal(err)
	}
	if len(pins) != 1 || pins[0] != `{"chat_id":7,"pinned":true}` || len(archives) != 0 {
		t.Fatalf("pins %v archives %v", pins, archives)
	}
	// The bridge's own tag write comes back: Inline already has it.
	if err := ic.HandleRoomTag(context.Background(), roomTag(nil, tags(event.RoomTagFavourite))); err != nil {
		t.Fatal(err)
	}
	// So does Inline's copy of the pin, with no Matrix change queued.
	ic.rememberDialog(sidecar.DialogRecord{ChatID: 7, Pinned: boolPtr(true), Archived: boolPtr(false)})
	if len(pins) != 1 || len(ic.pendingTags) != 0 {
		t.Fatalf("echo reached Inline or Matrix: pins %v pending %v", pins, ic.pendingTags)
	}
	// Low priority archives, and moving it back unarchives.
	if err := ic.HandleRoomTag(context.Background(), roomTag(tags(event.RoomTagFavourite), tags(event.RoomTagLowPriority))); err != nil {
		t.Fatal(err)
	}
	if len(pins) != 2 || pins[1] != `{"chat_id":7,"pinned":false}` || len(archives) != 1 || archives[0] != `{"archived":true,"chat_id":7}` {
		t.Fatalf("pins %v archives %v", pins, archives)
	}
	// Workspace Spaces have no chat-list state.
	space := roomTag(tags(), tags(event.RoomTagFavourite))
	space.Portal = testPortal("space-1")
	if err := ic.HandleRoomTag(context.Background(), space); err != nil || len(pins) != 2 {
		t.Fatalf("Space tag reached Inline: %v %v", err, pins)
	}
}
