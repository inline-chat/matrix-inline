package connector

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2/commands"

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
	for _, input := range []string{"", "0", "-1", "36501", "week", "all extra", "7 --threads more", "--threads"} {
		if _, ok := parseClearHistoryCommand(strings.Fields(input)); ok {
			t.Errorf("accepted %q", input)
		}
	}
}

func TestClearHistoryCommand(t *testing.T) {
	want := []sidecar.ClearHistoryRequest{{ChatID: 7, KeepLastDays: 7, DeleteReplyThreads: true}}
	for _, tc := range []struct {
		name, input, clearError string
		requests                []sidecar.ClearHistoryRequest
		reply                   string
	}{
		{"success", "7 --threads", "", want, "older history for everyone (days kept: 7)"},
		{"refused", "7 --threads", "PermissionDenied", want, "You can't clear this chat's history in Inline. Only its creator or a workspace admin or owner can."},
		{"invalid arguments", "all --thread", "", nil, "inline-clear-history <days|all> [--threads]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newThreadBridge(t)
			b.loggedIn = true
			b.inline.clearError = tc.clearError
			commandInlineClearHistory.Func(&commands.Event{
				Ctx: t.Context(), Bridge: b.UserLogin.Bridge, User: b.UserLogin.User, Portal: b.room, Bot: b.matrix.BotIntent(), OrigRoomID: b.room.MXID,
				Args: strings.Fields(tc.input),
			})
			b.inline.mu.Lock()
			defer b.inline.mu.Unlock()
			if !slices.Equal(b.inline.clears, tc.requests) {
				t.Fatalf("clear requests = %+v, want %+v", b.inline.clears, tc.requests)
			}
			sent := b.matrix.out.take()
			if len(sent) != 1 || sent[0].message == nil {
				t.Fatalf("expected one reply, got %+v", sent)
			}
			if body := sent[0].message.Body; !strings.Contains(body, tc.reply) || (tc.clearError != "" && body != tc.reply) {
				t.Fatalf("reply = %q, want %q", body, tc.reply)
			}
		})
	}
}
