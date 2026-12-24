package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type pressBot struct {
	*threadIntent
	command *event.Event
}

func (bot *pressBot) GetEvent(_ context.Context, room id.RoomID, eventID id.EventID) (*event.Event, error) {
	if bot.command != nil && room != "" && eventID == "$cmd" {
		return bot.command, nil
	}
	return nil, errors.New("can't decrypt the event")
}

func TestPressCommand(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	br := b.UserLogin.Bridge
	br.Config.CommandPrefix = "!test"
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
		case "Denied":
			writeConnectorSidecarError(t, w, "PermissionDenied", "private detail")
			return
		case "Missing":
			writeConnectorSidecarError(t, w, "InvalidInput", "private detail")
			return
		case "Timeout":
			http.Error(w, "unavailable", 503)
			return
		}
		writeConnectorSidecarResult(t, w, "press_button", result)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	sender, user, room := b.UserLogin.UserMXID, b.UserLogin.User, b.room.MXID
	run := func(command string, rel *event.RelatesTo) {
		t.Helper()
		bot.command = &event.Event{Sender: sender, Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "!test " + command, RelatesTo: rel}}}
		br.Commands.Handle(t.Context(), room, "$cmd", user, command, rel.GetReplyTo())
	}
	check := func(thread id.EventID, want string, outcome event.MessageStatus) {
		t.Helper()
		sent := bot.take()
		if len(sent) != 1 {
			t.Fatalf("got %d notices, want %q", len(sent), want)
		}
		m := sent[0].message
		if sent[0].room != room || m == nil || m.MsgType != event.MsgNotice || m.Format != "" || m.RelatesTo.GetNonFallbackReplyTo() != "$cmd" || m.RelatesTo.GetThreadParent() != thread || m.Body != want {
			t.Fatalf("notice %+v, want %q", m, want)
		}
		statuses := b.matrix.recordedStatuses()
		got := statuses[len(statuses)-1]
		if got.Step != status.MsgStepCommand || got.Status != outcome || got.SendNotice || (outcome != event.MessageStatusSuccess && got.Message != want) {
			t.Fatalf("command status %+v, want %s %q", got, outcome, want)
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
	root := (&event.RelatesTo{}).SetReplyTo("$root")
	run("inline-press Approve  now ✅", root)
	check("", "Pressed “Approve  now ✅”.", event.MessageStatusSuccess)
	expect(7, 11, "Approve  now ✅")
	run("ipress Approve", (&event.RelatesTo{}).SetThread("$root", "").SetReplyTo("$sent1"))
	check("$root", "Pressed “Approve”.", event.MessageStatusSuccess)
	expect(70, 71, "Approve")
	const usage = "Reply to a bot message with !test inline-press <label>."
	for _, tc := range []struct {
		command, label, notice string
		outcome                event.MessageStatus
	}{
		{"ipress Delete", "Delete", "“Delete” asks for confirmation. Press it in Inline.", event.MessageStatusFail},
		{"ipress Denied", "Denied", "You don't have permission to do that in this Inline chat.", event.MessageStatusFail},
		{"ipress Timeout", "Timeout", "Inline didn't confirm this press. Check Inline before pressing it again.", event.MessageStatusRetriable},
		{"ipress Missing", "Missing", "Nothing was pressed: the label must match exactly one button, and Matrix must be able to press it. Check the listed labels, or use Inline.", event.MessageStatusFail},
		{"IPRESS Approve", "Approve", "Pressed “Approve”.", event.MessageStatusSuccess},
		{" Inline-press Approve  now ✅", "Approve  now ✅", "Pressed “Approve  now ✅”.", event.MessageStatusSuccess},
		{"IPRESS", "", usage, event.MessageStatusFail},
	} {
		run(tc.command, root)
		check("", tc.notice, tc.outcome)
		if tc.label != "" {
			expect(7, 11, tc.label)
		}
	}
	run("ipress Approve", nil)
	check("", usage, event.MessageStatusFail)
	run("ipress Approve", (&event.RelatesTo{}).SetThread("$root", "$sent1"))
	check("$root", usage, event.MessageStatusFail)
	run("ipress", root)
	check("", usage, event.MessageStatusFail)
	const unavailable = "That message isn't bridged to your Inline account."
	run("ipress Approve", (&event.RelatesTo{}).SetReplyTo("$other"))
	check("", unavailable, event.MessageStatusFail)
	bot.command = nil
	br.Commands.Handle(t.Context(), b.room.MXID, "$cmd", b.UserLogin.User, "ipress Approve", "$root")
	check("", "Couldn't read your command. Nothing was pressed.", event.MessageStatusFail)
	sender = "@admin:example.org"
	run("ipress Approve", root)
	check("", unavailable, event.MessageStatusFail)
	sender = b.UserLogin.UserMXID
	b.UserLogin.UserMXID = "@other:example.org"
	run("ipress Approve", root)
	check("", unavailable, event.MessageStatusFail)
	room = "!unbridged:example.org"
	run("ipress Approve", root)
	check("", usage, event.MessageStatusFail)
	admin, err := br.GetUserByMXID(t.Context(), "@admin:example.org")
	mustNoError(t)(err)
	sender, user, room = admin.MXID, admin, b.room.MXID
	run("ipress Approve", root)
	check("", unavailable, event.MessageStatusFail)
	if len(requests) != 0 {
		t.Fatal("unexpected press")
	}
}

func TestPressFooter(t *testing.T) {
	b := newThreadBridge(t)
	b.UserLogin.Bridge.Config.CommandPrefix = "!custom"
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "Deploy?"}
	converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: content}}}
	appendInlineActionsNotice(b.room, converted, []sidecar.MessageActionRecord{
		{Kind: "callback", Label: "Approve"}, {Kind: "open_url", Label: "Docs", URL: stringPtr("https://example.org/")}, {Kind: "copy_text", Label: "Copy"}, {Kind: "callback", Label: "Deny"},
	})
	if content.Body != "Deploy?\n\nButtons: Approve, Docs (https://example.org/), Copy, Deny. Reply to this message with !custom inline-press <label>. Open Inline for the others." || !strings.Contains(content.FormattedBody, `<a href="https://example.org/">Docs</a>`) || !strings.Contains(content.FormattedBody, "&lt;label&gt;") {
		t.Fatalf("%+v", content)
	}
}

func TestPressReadTraversal(t *testing.T) {
	b := newThreadBridge(t)
	br := b.UserLogin.Bridge
	br.Config.CommandPrefix = "!custom"
	cmd := &event.Event{ID: "$cmd", Type: event.EventMessage, RoomID: b.room.MXID, Content: event.Content{VeryRaw: json.RawMessage(`{"body":"!custom ipress Approve","msgtype":"m.text"}`)}}
	bot := &pressBot{threadIntent: &b.matrix.out, command: cmd}
	br.Bot = bot
	scope := readScope{key: b.room.PortalKey, chatID: 7, bridge: br, room: b.room.MXID}
	quoted := &event.Event{ID: "$quoted", Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{
		Body: "> <@bot:example.org> Deploy?\n\n!custom ipress Approve", Format: event.FormatHTML, FormattedBody: "<mx-reply>Deploy?</mx-reply>!custom ipress Approve", RelatesTo: (&event.RelatesTo{}).SetReplyTo("$root"),
	}}}
	edited := &event.Event{ID: "$edit", Type: event.EventMessage, Content: event.Content{VeryRaw: json.RawMessage(`{"body":"* !custom ipress Deny","m.new_content":{"body":"!custom ipress Deny","msgtype":"m.text"}}`)}}
	encrypted := &event.Event{ID: "$cmd", Type: event.EventEncrypted}
	for _, tc := range []struct {
		evt  *event.Event
		pass bool
	}{
		{cmd, true}, {encrypted, true}, {quoted, true}, {edited, false},
		{&event.Event{ID: "$failed", Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{Body: "ordinary message"}}}, false},
		{&event.Event{ID: "$unknown", Type: event.EventSticker}, false}, {&event.Event{ID: "$unreadable", Type: event.EventEncrypted}, false},
	} {
		timeline := []*event.Event{tc.evt, {ID: "$notice", Type: event.EventMessage, Sender: bot.GetMXID()}, {ID: "$root", Type: event.EventMessage}}
		prefix, err := verifiedReadPrefix(t.Context(), timeline, scope, 11, br.DB.Message.GetPartByMXID)
		if err != nil || (prefix == "$root") != tc.pass {
			t.Fatalf("%s prefix %q: %v", tc.evt.ID, prefix, err)
		}
		_, safe, err := verifiedSourceReadReceipt(t.Context(), timeline, scope, "$root", 11, br.DB.Message.GetPartByMXID)
		if err != nil || safe != tc.pass {
			t.Fatalf("%s safe %t: %v", tc.evt.ID, safe, err)
		}
	}
}

func TestPressMediaCaption(t *testing.T) {
	b := newThreadBridge(t)
	b.UserLogin.Bridge.Config.CommandPrefix = "!test"
	for _, kind := range []event.MessageType{event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile} {
		content := &event.MessageEventContent{MsgType: kind, URL: "mxc://test/file", Body: "file.bin", FileName: "file.bin"}
		converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: content}}}
		appendInlineActionsNotice(b.room, converted, []sidecar.MessageActionRecord{{Kind: "callback", Label: "Approve"}, {Kind: "open_url", Label: "Docs", URL: stringPtr("https://example.org/")}})
		if content.Body != "Buttons: Approve, Docs (https://example.org/). Reply to this message with !test inline-press <label>." || !strings.HasPrefix(content.FormattedBody, `<em>Buttons: Approve, <a href="https://example.org/">Docs</a>`) {
			t.Errorf("%s: %+v", kind, content)
		}
	}
}
