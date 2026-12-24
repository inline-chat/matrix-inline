package connector

import (
	"errors"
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
	b := newThreadBridge(t)
	b.loggedIn = true
	commandInlineClearHistory.Func(&commands.Event{
		Ctx: t.Context(), Bridge: b.UserLogin.Bridge, User: b.UserLogin.User, Portal: b.room, Bot: b.matrix.BotIntent(), OrigRoomID: b.room.MXID,
		Args: []string{"7", "--threads"},
	})
	b.inline.mu.Lock()
	defer b.inline.mu.Unlock()
	want := sidecar.ClearHistoryRequest{ChatID: 7, KeepLastDays: 7, DeleteReplyThreads: true}
	if len(b.inline.clears) != 1 || b.inline.clears[0] != want {
		t.Fatalf("clear requests = %+v, want %+v", b.inline.clears, want)
	}
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].message == nil || !strings.Contains(sent[0].message.Body, "older history for everyone (days kept: 7)") {
		t.Fatalf("expected just a confirmation notice, got %+v", sent)
	}
}
