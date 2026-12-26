package connector

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestButtonCodeTracksMessageEdits(t *testing.T) {
	a := sidecar.MessageActionRecord{ActionID: "approve", Kind: "callback", Label: "Approve"}
	code := buttonCode(7, 11, new(int64(4)), a)
	if code != "badbf27b" {
		t.Fatalf("doesn't match adapter selector: %s", code)
	}
	a.ActionID = "second"
	if buttonCode(7, 11, new(int64(4)), a) == code {
		t.Fatal("different buttons share one code")
	}
	a.ActionID = "approve"
	if buttonCode(7, 11, new(int64(5)), a) == code {
		t.Fatal("old selector still applies after an edit")
	}
}

func TestPressCommand(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	br := ce.Bridge
	br.Config.CommandPrefix = defaultCommandPrefix
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	requests := make(chan sidecar.PressButtonRequest, 12)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req sidecar.PressButtonRequest
		if r.URL.Path != "/rpc/message/press" || json.NewDecoder(r.Body).Decode(&req) != nil {
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(400)
			return
		}
		requests <- req
		result := sidecar.PressButtonResult{Label: "*Approve*"}
		switch req.Code {
		case "aabb0000":
			result.RequiresConfirmation = true
		case "aabb0001":
			writeConnectorSidecarError(t, w, "InvalidInput", "private detail")
			return
		case "aabb0002":
			writeConnectorSidecarError(t, w, "CommitOutcomeUnknown", "private detail")
			return
		case "aabb0003":
			writeConnectorSidecarError(t, w, "PermissionDenied", "private detail")
			return
		case "aabb0004":
			writeConnectorSidecarError(t, w, "NotFound", "private detail")
			return
		case "aabb0005":
			http.Error(w, "unavailable", 503)
			return
		}
		writeConnectorSidecarResult(t, w, "press_button", result)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	index := 0
	run := func(command, want string, chat, msg int64, code string) {
		t.Helper()
		index++
		ce.EventID = id.EventID(fmt.Sprintf("$cmd%d", index))
		br.Commands.Handle(t.Context(), ce.RoomID, ce.EventID, ce.User, command, ce.ReplyTo)
		sent := b.matrix.out.take()
		if ce.RoomID == b.room.MXID {
			if len(sent) != 2 || sent[0].redacts != ce.EventID {
				t.Fatalf("expected command redaction in %v", sent)
			}
			sent = sent[1:]
		}
		if len(sent) != 1 || sent[0].message == nil || !strings.Contains(sent[0].message.Body, want) || strings.Contains(sent[0].message.Body, "private detail") {
			t.Fatalf("command %q: want %q, got %+v", command, want, sent)
		}
		if code != "" {
			if sent[0].message.FormattedBody != "" {
				t.Fatal("untrusted response was formatted")
			}
			select {
			case got := <-requests:
				if got != (sidecar.PressButtonRequest{ChatID: chat, MessageID: msg, Code: code}) {
					t.Fatalf("unexpected press %+v", got)
				}
			default:
				t.Fatal("no press")
			}
		}
		if len(requests) != 0 {
			t.Fatalf("unexpected extra request %+v", <-requests)
		}
	}
	const success = "Sent “*Approve*” to the bot."
	first := "ipress " + ackLink + "$root 5153C944"
	// A management link works even if the homeserver can't decrypt again.
	b.matrix.out.commandSender = ""
	run(first, success, 7, 11, "5153c944")
	br.Commands.Handle(t.Context(), ce.RoomID, ce.EventID, ce.User, first, "")
	if len(requests) != 0 || len(b.matrix.out.take()) != 0 {
		t.Fatal("redelivered event repeated a press")
	}
	run(first, success, 7, 11, "5153c944")
	run("inline-press "+ackLink+"$sent1 5153c944", success, 70, 71, "5153c944")
	for i, expected := range []string{"requires confirmation", "Nothing was pressed", "Check Inline before pressing", "doesn't have access", "no longer available", "Check Inline before pressing"} {
		code := fmt.Sprintf("aabb000%d", i)
		run("inline-press "+ackLink+"$root "+code, expected, 7, 11, code)
	}
	run("ipress 42/7/11 Approve", "inline-press <message link>", 0, 0, "")
	run("ipress "+ackLink+"$missing 5153c944", "isn't bridged", 0, 0, "")
	b.matrix.guest = event.MembershipInvite
	b.commandMembers(ce.User.MXID)
	run(first, "nobody there but you", 0, 0, "")
	b.matrix.guest = event.MembershipLeave
	b.commandMembers(ce.User.MXID)
	ce.RoomID = b.room.MXID
	ce.ReplyTo = "$root"
	b.matrix.out.commandRelation = (&event.RelatesTo{}).SetThread("$root", "$root")
	run("ipress 5153c944", privateRoomHint, 0, 0, "")
	b.matrix.out.commandRelation = (&event.RelatesTo{}).SetReplyTo("$root")
	run("ipress 5153c944", success, 7, 11, "5153c944")
}
