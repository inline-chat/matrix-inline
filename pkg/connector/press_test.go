package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type pressBot struct {
	*threadIntent
	getEventCalls int
}

func (bot *pressBot) GetEvent(context.Context, id.RoomID, id.EventID) (*event.Event, error) {
	// Beeper ratchets keys on decrypt, so encrypted events can't be read again.
	bot.getEventCalls++
	return nil, errors.New("can't decrypt the event")
}

func TestPressCommand(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	br := b.UserLogin.Bridge
	bot := &pressBot{threadIntent: &b.matrix.out}
	br.Bot = bot
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	requests := make(chan sidecar.PressButtonRequest, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req sidecar.PressButtonRequest
		if r.URL.Path != "/rpc/message/press" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected request %s", r.URL.Path)
			return
		}
		requests <- req
		var result sidecar.PressButtonResult
		switch req.Label {
		case "Delete":
			result.RequiresConfirmation = true
		case "Missing":
			writeConnectorSidecarError(t, w, "InvalidInput", "private detail")
			return
		case "Network", "CommitOutcomeUnknown":
			writeConnectorSidecarError(t, w, req.Label, "private detail")
			return
		case "Timeout":
			http.Error(w, "unavailable", 503)
			return
		}
		writeConnectorSidecarResult(t, w, "press_button", result)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	user, room := b.UserLogin.User, id.RoomID("!bot:example.org")
	user.ManagementRoom = room
	run := func(command, want string) {
		t.Helper()
		br.Commands.Handle(t.Context(), room, "$cmd", user, command, "")
		if bot.getEventCalls != 0 {
			t.Errorf("GetEvent called %d times, want zero", bot.getEventCalls)
		}
		sent := bot.take()
		if len(sent) != 1 {
			t.Fatalf("got %d notices, want %q", len(sent), want)
		}
		m := sent[0].message
		if sent[0].room != room || m == nil || m.MsgType != event.MsgNotice || m.Format != "" || m.Body != want {
			t.Fatalf("notice %+v, want %q", m, want)
		}
	}
	expect := func(chat, msg int64, label string) {
		t.Helper()
		if len(requests) != 1 {
			t.Fatalf("got %d presses, want one", len(requests))
		}
		if got := <-requests; got != (sidecar.PressButtonRequest{ChatID: chat, MessageID: msg, Label: label}) {
			t.Fatalf("press %+v", got)
		}
	}
	root := b.room.MXID.EventURI("$root").MatrixToURL()
	press := "ipress " + root + " "
	run("Inline-press "+root+" Yes,  proceed ✅", "Pressed “Yes,  proceed ✅”.")
	expect(7, 11, "Yes,  proceed ✅")
	run("ipress "+b.room.MXID.EventURI("$sent1").MatrixToURL()+" Approve", "Pressed “Approve”.")
	expect(70, 71, "Approve")
	for _, tc := range []struct{ label, notice string }{
		{"Delete", "“Delete” asks for confirmation. Press it in Inline."},
		{"Network", "Couldn't reach Inline. Try again."},
		{"CommitOutcomeUnknown", "Inline didn't confirm this press. Check Inline before pressing it again."},
		{"Timeout", "Inline didn't confirm this press. Check Inline before pressing it again."},
		{"Missing", "Nothing was pressed: the label must match exactly one button, and Matrix must be able to press it. Check the listed labels, or use Inline."},
	} {
		run(press+tc.label, tc.notice)
		expect(7, 11, tc.label)
	}
	const usage = "In your private chat with the bridge bot, send: inline-press <message link> <label>"
	const unavailable = "That message isn't bridged to your Inline account."
	run("ipress Approve", usage)
	run("ipress "+root, usage)
	run("ipress nonsense Approve", usage)
	run("ipress "+b.room.MXID.URI().MatrixToURL()+" Approve", usage)
	run("ipress "+b.room.MXID.EventURI("$other").MatrixToURL()+" Approve", unavailable)
	run("ipress https://matrix.to/#/!unknown:example.org/$root Approve", unavailable)
	admin, err := br.GetUserByMXID(t.Context(), "@admin:example.org")
	mustNoError(t)(err)
	admin.Permissions.Admin = true
	room = "!admin:example.org"
	admin.ManagementRoom = room
	user = admin
	run(press+"Approve", unavailable)
	room = b.UserLogin.User.ManagementRoom
	run("sudo "+b.UserLogin.UserMXID.String()+" "+press+"Approve", "Buttons can't be pressed through sudo. Nothing was pressed.")
	user, room = b.UserLogin.User, "!group:example.org"
	run(press+"Approve", usage)
	user, room = b.UserLogin.User, b.room.MXID
	run(press+"Approve", usage)
	if len(requests) != 0 {
		t.Fatal("unexpected press")
	}
}
