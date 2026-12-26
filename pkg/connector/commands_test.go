package connector

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestInlineStatusSummaryIncludesSidecarAndClientState(t *testing.T) {
	client := &InlineClient{
		AccountID: "42",
		loggedIn:  true,
	}
	got := inlineStatusSummary(nil, client, &sidecar.Status{
		Protocol: sidecar.ProtocolInfo{
			ProtocolVersion: 1,
			ClientVersion:   "0.4.0",
		},
		Status: sidecar.StatusConnected,
	}, nil)

	for _, want := range []string{
		"Inline status",
		"Account ID: `42`",
		"Go client logged in: `true`",
		"Sidecar: `Connected`",
		"Sidecar protocol: `1`, client: `0.4.0`",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("summary missing %q:\n%s", want, got)
		}
	}
}

func TestInlineStatusSummaryReportsSidecarFailure(t *testing.T) {
	got := inlineStatusSummary(nil, nil, nil, errors.New("sidecar down"))
	if !strings.Contains(got, "Sidecar: check failed: `sidecar down`") {
		t.Fatalf("summary = %q, want sidecar failure", got)
	}
}

func TestParseHiddenDialogsCommand(t *testing.T) {
	tests := []struct {
		input []string
		want  hiddenDialogsPolicy
	}{
		{input: []string{"exclude"}, want: hiddenDialogsExclude},
		{input: []string{"show"}, want: hiddenDialogsInclude},
		{input: []string{"default"}, want: ""},
	}
	for _, test := range tests {
		got, err := parseHiddenDialogsCommand(test.input)
		if err != nil || got != test.want {
			t.Fatalf("parseHiddenDialogsCommand(%q) = %q, %v; want %q", test.input, got, err, test.want)
		}
	}
	if _, err := parseHiddenDialogsCommand([]string{"sometimes"}); err == nil {
		t.Fatal("unknown hidden dialog setting was accepted")
	}
}

func TestInlineSettingsSummaryExplainsEffectivePolicy(t *testing.T) {
	client := &InlineClient{
		hiddenDialogsDefault:  hiddenDialogsExclude,
		hiddenDialogsOverride: hiddenDialogsInclude,
	}
	got := inlineSettingsSummary(client)
	for _, want := range []string{
		"Hidden chats: `include`",
		"Account override: `include`",
		"Bridge default: `exclude`",
		"Existing Matrix rooms are not deleted",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("settings summary missing %q:\n%s", want, got)
		}
	}
}

func TestParseClearHistoryCommand(t *testing.T) {
	for _, tc := range []struct {
		input   string
		days    int32
		threads bool
	}{
		{"7", 7, false}, {"all", 0, false}, {"all --threads", 0, true}, {"36500 --threads", 36500, true},
	} {
		got, ok := parseClearHistoryCommand(strings.Fields(tc.input))
		if !ok || got.KeepLastDays != tc.days || got.DeleteReplyThreads != tc.threads {
			t.Errorf("%q = %+v, %t", tc.input, got, ok)
		}
	}
	for _, input := range []string{"", "0", "-1", "36501", "+7", "07", "week", "all --thread", "7 --threads more", "--threads"} {
		if _, ok := parseClearHistoryCommand(strings.Fields(input)); ok {
			t.Errorf("accepted %q", input)
		}
	}
}

func (b *threadBridge) clearCommand() *commands.Event {
	b.loggedIn = true
	user := b.UserLogin.User
	b.commandMembers(user.MXID)
	user.ManagementRoom = "!private:example.org"
	return &commands.Event{Ctx: b.t.Context(), Bridge: b.UserLogin.Bridge, User: user, Portal: b.room, Bot: b.matrix.BotIntent(), RoomID: b.room.MXID, OrigRoomID: b.room.MXID, EventID: "$clear", Log: &user.Log}
}

func (b *threadBridge) tryClear(ce *commands.Event, input string) string {
	b.t.Helper()
	ce.Args = strings.Fields(input)
	commandInlineClearHistory.Func(ce)
	sent := b.matrix.out.take()
	if ce.Portal != nil {
		if len(sent) != 2 || sent[0].redacts != ce.EventID {
			b.t.Fatalf("expected command redaction then reply, got %+v", sent)
		}
		sent = sent[1:]
	}
	if len(sent) != 1 || sent[0].message == nil || sent[0].room != ce.OrigRoomID {
		b.t.Fatalf("expected one notice, got %+v", sent)
	}
	return sent[0].message.Body
}

func TestClearHistoryCommand(t *testing.T) {
	for _, tc := range []struct{ err, reply string }{
		{"", "older history for everyone (days kept: 7)"},
		{"PermissionDenied", "You can't clear this chat's history"},
		{"CommitOutcomeUnknown", "Check Inline before trying again"},
		{"Timeout", "Check Inline before trying again"},
	} {
		t.Run("clear_"+tc.err, func(t *testing.T) {
			b := newThreadBridge(t)
			ce := b.clearCommand()
			b.inline.clearError = tc.err
			if got := b.tryClear(ce, "all --thread"); !strings.Contains(got, "inline-clear-history <days|all>") || b.pendingClear != nil {
				t.Fatalf("invalid option: %q", got)
			}
			prompt := b.tryClear(ce, "7 --threads")
			if len(b.inline.clears) != 0 || b.pendingClear == nil || !strings.Contains(prompt, "recent and nested replies") || !strings.Contains(prompt, "7 --threads --confirm "+b.pendingClear.code) || !strings.Contains(prompt, "everyone") {
				t.Fatalf("prompt = %q, writes = %+v", prompt, b.inline.clears)
			}
			confirm := "7 --threads --confirm " + b.pendingClear.code
			if got := b.tryClear(ce, confirm); !strings.Contains(got, tc.reply) {
				t.Fatalf("got %q, want %q", got, tc.reply)
			}
			b.tryClear(ce, confirm)
			want := []sidecar.ClearHistoryRequest{{ChatID: 7, KeepLastDays: 7, DeleteReplyThreads: true}}
			if !slices.Equal(b.inline.clears, want) {
				t.Fatalf("writes after replay = %+v", b.inline.clears)
			}
		})
	}
}

func TestClearHistoryRefusesThreadAndWrongScope(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.clearCommand()
	b.matrix.out.commandRelation = (&event.RelatesTo{}).SetThread("$root", "")
	b.tryClear(ce, "all")
	b.matrix.out.commandRelation = nil
	ce.ReplyTo = "$root"
	b.tryClear(ce, "all")
	ce.ReplyTo = ""
	ce.Sudo = true
	b.tryClear(ce, "all")
	ce.Sudo = false
	b.matrix.guest = event.MembershipInvite
	b.commandMembers(ce.User.MXID)
	b.tryClear(ce, "all")
	b.matrix.guest = event.MembershipLeave
	b.commandMembers(ce.User.MXID)
	b.matrix.out.commandSender = ""
	b.tryClear(ce, "all")
	if b.pendingClear != nil || len(b.inline.clears) != 0 {
		t.Fatal("unsafe command created a confirmation or cleared a chat")
	}
	b.commandMembers(ce.User.MXID)
	b.tryClear(ce, "all")
	confirm := " --confirm " + b.pendingClear.code
	for _, input := range []string{"7" + confirm, "all --threads" + confirm, "all --confirm wrong"} {
		b.tryClear(ce, input)
	}
	b.matrix.out.commandRelation = (&event.RelatesTo{}).SetThread("$root", "$root")
	b.tryClear(ce, "all"+confirm)
	b.matrix.out.commandRelation = nil
	ce.OrigRoomID = ce.User.ManagementRoom
	b.tryClear(ce, "all"+confirm)
	ce.OrigRoomID = ce.RoomID
	b.pendingClear.expires = time.Now().Add(-time.Second)
	b.tryClear(ce, "all"+confirm)
	b.tryClear(ce, "all")
	confirm = " --confirm " + b.pendingClear.code
	b.Disconnect()
	b.tryClear(ce, "all"+confirm)
	if len(b.inline.clears) != 0 {
		t.Fatalf("unwanted clear = %+v", b.inline.clears)
	}
}

func TestClearHistoryViaManagementLink(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.clearCommand()
	ce.Portal = nil
	ce.RoomID, ce.OrigRoomID = ce.User.ManagementRoom, ce.User.ManagementRoom
	input := b.room.MXID.EventURI("$root").MatrixToURL() + " all"
	if got := b.tryClear(ce, input); b.pendingClear == nil || !strings.Contains(got, input+" --confirm") || !strings.Contains(got, "Reply threads will be kept") {
		t.Fatalf("prompt = %q", got)
	}
	b.tryClear(ce, input+" --confirm "+b.pendingClear.code)
	if !slices.Equal(b.inline.clears, []sidecar.ClearHistoryRequest{{ChatID: 7}}) {
		t.Fatalf("requests = %+v", b.inline.clears)
	}
}

func TestAccountCommandsDoNotDiscloseLoginInSharedRooms(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.clearCommand()
	b.matrix.guest = event.MembershipJoin
	b.commandMembers(ce.User.MXID)
	for _, handler := range []*commands.FullHandler{commandInlineStatus, commandInlineReconnect, commandInlineSettings, commandInlineHiddenChats, commandInlineRepairRoom} {
		handler.Func(ce)
		b.wantNotice(b.matrix.out.take(), ce.RoomID, "Send this command in a private room with the bridge bot.")
	}
	if calls := b.inline.takeCalls(); len(calls) != 0 {
		t.Errorf("blocked commands made calls: %v", calls)
	}
}
