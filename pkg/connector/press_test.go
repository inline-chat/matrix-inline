package connector

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

type pressBot struct {
	*threadIntent
	command *event.Event
}

func (bot *pressBot) GetEvent(_ context.Context, room id.RoomID, eventID id.EventID) (*event.Event, error) {
	if bot.command != nil && bot.command.RoomID == room && bot.command.ID == eventID {
		return bot.command, nil
	}
	return nil, nil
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
	answer := func(n int64) sidecar.ClientEvent {
		return sidecar.ClientEvent{Type: "MessageActionAnswered", MessageActionAnswered: &sidecar.MessageActionAnsweredEvent{InteractionID: n, Toast: stringPtr("Already done.")}}
	}
	early := make(chan error, 1)
	requests := make(chan sidecar.PressButtonRequest, 10)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req sidecar.PressButtonRequest
		if r.URL.Path != "/rpc/message/press" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected request %s", r.URL.Path)
			return
		}
		requests <- req
		result := sidecar.PressButtonResult{Label: "Approve"}
		switch req.Number {
		case 2:
			result.InteractionID = int64Ptr(req.ChatID)
			if req.ChatID == 70 {
				started := make(chan struct{})
				go func() {
					close(started)
					early <- b.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: answer(70)})
				}()
				<-started
			}
		case 3:
			result.InteractionID = int64Ptr(0)
		case 5:
			writeConnectorSidecarError(t, w, "InvalidInput", "private detail")
			return
		case 4:
			http.Error(w, "unavailable", 503)
			return
		}
		writeConnectorSidecarResult(t, w, "press_button", result)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	run := func(command string, rel *event.RelatesTo) {
		t.Helper()
		bot.command = &event.Event{ID: "$cmd", RoomID: b.room.MXID, Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "!test " + command, RelatesTo: rel}}}
		br.Commands.Handle(t.Context(), b.room.MXID, "$cmd", b.UserLogin.User, command, rel.GetReplyTo())
	}
	check := func(thread id.EventID, want ...string) {
		t.Helper()
		sent := bot.take()
		if len(sent) != len(want) {
			t.Fatalf("got %d notices, want %v", len(sent), want)
		}
		for _, s := range sent {
			m := s.message
			if s.room != b.room.MXID || m == nil || m.MsgType != event.MsgNotice || m.Format != "" || m.RelatesTo.GetNonFallbackReplyTo() != "$cmd" || m.RelatesTo.GetThreadParent() != thread {
				t.Fatalf("unexpected notice %+v", m)
			}
			idx := slices.Index(want, m.Body)
			if idx < 0 {
				t.Fatalf("notice %q, want %v", m.Body, want)
			}
			want = slices.Delete(want, idx, idx+1)
		}
	}
	expect := func(chat, msg int64, n int) {
		t.Helper()
		if len(requests) != 1 {
			t.Fatalf("got %d presses, want one", len(requests))
		}
		if got := <-requests; got != (sidecar.PressButtonRequest{ChatID: chat, MessageID: msg, Number: n}) {
			t.Fatalf("press %+v", got)
		}
	}
	root := (&event.RelatesTo{}).SetReplyTo("$root")
	run("inline-press 2", root)
	check("", "Pressed “Approve”.")
	expect(7, 11, 2)
	b.handle(answer(7))
	check("", "Answer to “Approve”: Already done.")
	b.handle(answer(7))
	b.handle(answer(99))
	check("")
	run("ipress 2", (&event.RelatesTo{}).SetThread("$root", "").SetReplyTo("$sent1"))
	select {
	case err := <-early:
		mustNoError(t)(err)
	case <-time.After(3 * time.Second):
		t.Fatal("answer blocked")
	}
	check("$root", "Pressed “Approve”.", "Answer to “Approve”: Already done.")
	expect(70, 71, 2)
	run("ipress 1", root)
	check("", "“Approve” asks for confirmation. Press it in Inline.")
	expect(7, 11, 1)
	run("ipress 3", root)
	check("", "Nobody got the press: the bot is no longer in this chat.")
	expect(7, 11, 3)
	run("ipress 4", root)
	check("", "Inline didn't confirm this press. Check Inline before pressing it again.")
	expect(7, 11, 4)
	run("ipress 5", root)
	check("", "That message has no button with that number in Inline.")
	expect(7, 11, 5)
	const usage = "Reply to a bot message with !test inline-press <number>."
	run("ipress 2", nil)
	check("", usage)
	run("ipress 2", (&event.RelatesTo{}).SetThread("$root", "$sent1"))
	check("$root", usage)
	run("ipress 0", root)
	check("", usage)
	const unavailable = "That message isn't bridged to your Inline account."
	run("ipress 2", (&event.RelatesTo{}).SetReplyTo("$other"))
	check("", unavailable)
	bot.command = nil
	br.Commands.Handle(t.Context(), b.room.MXID, "$cmd", b.UserLogin.User, "ipress 2", "$root")
	check("", "Couldn't read your command. Nothing was pressed.")
	b.UserLogin.UserMXID = "@other:example.org"
	run("ipress 2", root)
	check("", unavailable)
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
	if content.Body != "Deploy?\n\nButtons: 1. Approve, Docs (https://example.org/), Copy, 2. Deny. Reply to this message with !custom inline-press <number>. Open Inline for the others." || !strings.Contains(content.FormattedBody, `<a href="https://example.org/">Docs</a>`) || !strings.Contains(content.FormattedBody, "&lt;number&gt;") {
		t.Fatalf("%+v", content)
	}
}

func TestPressReadTraversal(t *testing.T) {
	b := newThreadBridge(t)
	br := b.UserLogin.Bridge
	br.Config.CommandPrefix = "!custom"
	cmd := &event.Event{ID: "$cmd", Type: event.EventMessage, RoomID: b.room.MXID, Content: event.Content{VeryRaw: json.RawMessage(`{"body":"!custom ipress 2","msgtype":"m.text"}`)}}
	bot := &pressBot{threadIntent: &b.matrix.out, command: cmd}
	br.Bot = bot
	scope := readScope{key: b.room.PortalKey, chatID: 7, bridge: br, room: b.room.MXID}
	quoted := &event.Event{ID: "$quoted", Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{
		Body: "> <@bot:example.org> Deploy?\n\n!custom ipress 2", Format: event.FormatHTML, FormattedBody: "<mx-reply>Deploy?</mx-reply>!custom ipress 2", RelatesTo: (&event.RelatesTo{}).SetReplyTo("$root"),
	}}}
	encrypted := &event.Event{ID: "$cmd", Type: event.EventEncrypted}
	for _, tc := range []struct {
		evt  *event.Event
		pass bool
	}{
		{cmd, true}, {encrypted, true}, {quoted, true}, {&event.Event{ID: "$failed", Type: event.EventMessage, Content: event.Content{Parsed: &event.MessageEventContent{Body: "ordinary message"}}}, false},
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
