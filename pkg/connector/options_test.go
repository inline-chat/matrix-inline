package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func optionsTestClient() *InlineClient {
	return &InlineClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
		AccountID: "1",
		users:     make(map[int64]sidecar.UserRecord),
		dialogs:   make(map[int64]sidecar.DialogRecord),
	}
}

func optionsTestPortal(chatID string, mxid id.RoomID) *bridgev2.Portal {
	return &bridgev2.Portal{Portal: &database.Portal{PortalKey: networkid.PortalKey{ID: networkid.PortalID(chatID)}, MXID: mxid}}
}

func int64Ptr(value int64) *int64 { return &value }

func TestSelfStaysLeftOnParticipantResync(t *testing.T) {
	ic := optionsTestClient()
	members := ic.chatMemberListFromParticipants(context.Background(), &sidecar.ChatParticipantsPage{
		Participants: []sidecar.ChatParticipantRecord{{UserID: 1}, {UserID: 2}},
	})
	if members == nil {
		t.Fatal("members = nil")
	}
	if self := members.MemberMap[makeUserID("1")]; self.PrevMembership != event.MembershipJoin {
		t.Fatalf("self PrevMembership = %q, want join so a left room isn't re-joined", self.PrevMembership)
	}
	if other := members.MemberMap[makeUserID("2")]; other.PrevMembership != "" {
		t.Fatalf("other PrevMembership = %q, want unset", other.PrevMembership)
	}
}

func TestWorkspaceAdminsGetTheDeleteLevel(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/spaces/members" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		requests++
		writeConnectorSidecarResult(t, w, "space_members", sidecar.SpaceMembersPage{
			Members: []sidecar.SpaceMemberRecord{
				{SpaceID: 5, UserID: 2, Role: stringPtr("admin")},
				{SpaceID: 5, UserID: 3, Role: stringPtr("member")},
				{SpaceID: 5, UserID: 4, Role: stringPtr("owner")},
			},
			Complete: true,
		})
	}))
	defer server.Close()
	ic := optionsTestClient()
	ic.Sidecar = sidecar.NewClient(server.URL)

	newMembers := func() *bridgev2.ChatMemberList {
		members := bridgev2.ChatMemberMap{}
		for _, userID := range []string{"2", "3", "4"} {
			members[makeUserID(userID)] = bridgev2.ChatMember{EventSender: bridgev2.EventSender{Sender: makeUserID(userID)}}
		}
		return &bridgev2.ChatMemberList{MemberMap: members}
	}
	members := newMembers()
	ic.applyWorkspaceDeleteRule(context.Background(), 5, members)
	if members.PowerLevels == nil || members.PowerLevels.Redact == nil || *members.PowerLevels.Redact != workspaceDeleteLevel {
		t.Fatalf("PowerLevels = %#v, want redact at %d", members.PowerLevels, workspaceDeleteLevel)
	}
	for userID, want := range map[string]bool{"2": true, "3": false, "4": true} {
		level := members.MemberMap[makeUserID(userID)].PowerLevel
		if got := level != nil && *level == workspaceDeleteLevel; got != want {
			t.Fatalf("user %s has delete level = %v, want %v", userID, got, want)
		}
	}

	ic.applyWorkspaceDeleteRule(context.Background(), 5, newMembers())
	if requests != 1 {
		t.Fatalf("requests = %d, want roles cached", requests)
	}
	ic.forgetWorkspaceAdmins(5)
	ic.applyWorkspaceDeleteRule(context.Background(), 5, newMembers())
	if requests != 2 {
		t.Fatalf("requests = %d, want roles read again after a member change", requests)
	}
}

func TestWorkspaceDeleteRuleLeavesLevelsWhenRolesFail(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer server.Close()
	ic := optionsTestClient()
	ic.Sidecar = sidecar.NewClient(server.URL)
	members := &bridgev2.ChatMemberList{MemberMap: bridgev2.ChatMemberMap{}}
	ic.applyWorkspaceDeleteRule(context.Background(), 5, members)
	if members.PowerLevels != nil {
		t.Fatalf("PowerLevels = %#v, want unchanged", members.PowerLevels)
	}
}

func TestDMOnlySkipsEverythingButDMs(t *testing.T) {
	ic := optionsTestClient()
	ic.dmOnly = true
	ic.hiddenDialogsOverride = hiddenDialogsInclude
	dm := sidecar.DialogRecord{ChatID: 7, PeerUserID: int64Ptr(42)}
	channel := sidecar.DialogRecord{ChatID: 8, Kind: sidecar.ConversationChat, SpaceID: int64Ptr(5)}
	thread := sidecar.DialogRecord{ChatID: 9, Kind: sidecar.ConversationChat}
	if !ic.shouldProjectDialog(dm) {
		t.Fatal("DM skipped, want bridged")
	}
	for _, dialog := range []sidecar.DialogRecord{channel, thread} {
		if ic.shouldProjectDialog(dialog) {
			t.Fatalf("chat %d bridged, want skipped", dialog.ChatID)
		}
	}
	ic.rememberDialog(channel)
	if project, err := ic.shouldProjectChat(context.Background(), 8, false); err != nil || project {
		t.Fatalf("shouldProjectChat(channel) = %v, %v; want false even with hidden chats included", project, err)
	}
	// No Space is made, so this must not touch the (missing) bridge.
	if err := ic.ensureWorkspaceRoom(context.Background(), &WorkspaceNavigation{SpaceID: 5, Name: "Acme", Active: true}); err != nil {
		t.Fatalf("ensureWorkspaceRoom() = %v", err)
	}
	if _, err := ic.createInlineGroup(context.Background(), &bridgev2.GroupCreateParams{}); !errors.Is(err, errDMOnlyGroupCreation) {
		t.Fatalf("createInlineGroup() = %v, want dm_only refusal", err)
	}
	connector := &InlineConnector{Config: Config{DMOnly: true}}
	if caps := connector.GetCapabilities().Provisioning.GroupCreation; caps != nil {
		t.Fatalf("GroupCreation = %#v, want none with dm_only", caps)
	}
	if caps := (&InlineConnector{}).GetCapabilities().Provisioning.GroupCreation; len(caps) == 0 {
		t.Fatal("GroupCreation empty without dm_only")
	}
}

func TestChannelsStartMutedOnlyWhenTheRoomIsMade(t *testing.T) {
	ic := optionsTestClient()
	ic.muteChannelsByDefault = true
	channel := sidecar.DialogRecord{ChatID: 8, Kind: sidecar.ConversationChat, SpaceID: int64Ptr(5)}
	thread := sidecar.DialogRecord{ChatID: 9, Kind: sidecar.ConversationChat}
	dm := sidecar.DialogRecord{ChatID: 7, PeerUserID: int64Ptr(42)}
	none := string(sidecar.DialogNotificationNone)
	mutedDM := sidecar.DialogRecord{ChatID: 6, PeerUserID: int64Ptr(43), NotificationMode: &none}

	for dialog, want := range map[*sidecar.DialogRecord]bool{&channel: true, &thread: false, &dm: false, &mutedDM: true} {
		info := ic.chatInfoForDialog(context.Background(), *dialog, nil)
		got := info.UserLocal != nil && info.UserLocal.MutedUntil != nil && info.UserLocal.MutedUntil.Equal(event.MutedForever)
		if got != want {
			t.Fatalf("chat %d starts muted = %v, want %v", dialog.ChatID, got, want)
		}
	}

	info := ic.chatInfoForDialog(context.Background(), channel, nil)
	existing, err := ic.chatInfoForPortal(t.Context(), optionsTestPortal("8", "!room:example.org"), info)
	mustNoError(t)(err)
	if existing.UserLocal != nil {
		t.Fatal("existing room got the creation mute again")
	}
	if info.UserLocal == nil {
		t.Fatal("stripping the mute changed the shared chat info")
	}
	newPortal := optionsTestPortal("8", "")
	created, err := ic.chatInfoForPortal(t.Context(), newPortal, info)
	mustNoError(t)(err)
	if created.UserLocal == nil {
		t.Fatal("new room lost its creation mute")
	}

	// The creation mute echoes back from Matrix; it must not mute Inline.
	mute := &bridgev2.MatrixMute{MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
		Portal:  newPortal,
		Content: &event.BeeperMuteEventContent{MutedUntil: -1},
	}}
	if err := ic.HandleMute(context.Background(), mute); err != nil {
		t.Fatalf("HandleMute(echo) = %v, want skipped", err)
	}
	if ic.takeSeededMute(8) {
		t.Fatal("echo skip should be used once")
	}

	plain := optionsTestClient()
	if info := plain.chatInfoForDialog(context.Background(), channel, nil); info.UserLocal != nil {
		t.Fatal("channel starts muted with the option off")
	}
}

func TestNameTemplates(t *testing.T) {
	names, err := parseNameTemplates(Config{DisplaynameTemplate: "{{.Name}}", ChatNameTemplate: " "})
	if err != nil || names != nil {
		t.Fatalf("default templates = %#v, %v; want built-in names", names, err)
	}
	for _, cfg := range []Config{
		{DisplaynameTemplate: "{{.Name"},
		{ChatNameTemplate: "{{.Nmae}}"},
		{WorkspaceNameTemplate: "{{.IsBot}}"},
	} {
		connector := &InlineConnector{Config: cfg}
		if err := connector.validateConfig(); err == nil || !strings.Contains(err.Error(), "_template") {
			t.Fatalf("validateConfig(%#v) = %v, want template error", cfg, err)
		}
	}

	names, err = parseNameTemplates(Config{
		DisplaynameTemplate:   "{{.Name}}{{if .IsBot}} (bot){{end}}",
		ChatNameTemplate:      "{{if .IsPublic}}#{{end}}{{.Title}}",
		WorkspaceNameTemplate: "{{.Name}} (Inline)",
	})
	if err != nil {
		t.Fatalf("parseNameTemplates() = %v", err)
	}
	isBot := true
	if got := names.userName(sidecar.UserRecord{UserID: 9, FirstName: stringPtr("Ada"), IsBot: &isBot}); got != "Ada (bot)" {
		t.Fatalf("userName = %q", got)
	}
	public := true
	if got := names.chatName(sidecar.DialogRecord{ChatID: 8, Title: stringPtr("general"), Emoji: stringPtr("✨"), IsPublic: &public}); got != "#general" {
		t.Fatalf("chatName = %q", got)
	}
	if got := names.chatName(sidecar.DialogRecord{ChatID: 8}); got != "" {
		t.Fatalf("untitled chatName = %q, want empty so the chat ID is used", got)
	}
	if got := names.workspaceName(&WorkspaceNavigation{SpaceID: 5, Name: "Acme"}); got != "Acme (Inline)" {
		t.Fatalf("workspaceName = %q", got)
	}

	blank, err := parseNameTemplates(Config{ChatNameTemplate: "{{if false}}x{{end}}"})
	if err != nil {
		t.Fatalf("parseNameTemplates() = %v", err)
	}
	if got := blank.chatName(sidecar.DialogRecord{Title: stringPtr("general"), Emoji: stringPtr("✨")}); got != "✨ general" {
		t.Fatalf("blank render = %q, want the built-in name", got)
	}
	var defaults *nameTemplates
	if got := defaults.userName(sidecar.UserRecord{UserID: 9, FirstName: stringPtr("Ada"), LastName: stringPtr("Lovelace")}); got != "Ada Lovelace" {
		t.Fatalf("default userName = %q", got)
	}
}

// #71: unmuting a room that started muted and muting it again is a user choice.
func TestMuteAfterUnmuteOfSeededRoomReachesInline(t *testing.T) {
	ic := optionsTestClient()
	ic.muteChannelsByDefault = true
	client, paths, bodies := countingSidecar(t)
	ic.Sidecar = client
	portal := optionsTestPortal("8", "")
	spaceID := int64(3)
	info := ic.chatInfoForDialog(t.Context(), sidecar.DialogRecord{ChatID: 8, SpaceID: &spaceID}, nil)
	created, err := ic.chatInfoForPortal(t.Context(), portal, info)
	mustNoError(t)(err)
	if created.UserLocal == nil || created.UserLocal.MutedUntil == nil {
		t.Fatal("room did not start muted")
	}
	for _, until := range []int64{0, -1} {
		if err := ic.HandleMute(t.Context(), &bridgev2.MatrixMute{MatrixEventBase: bridgev2.MatrixEventBase[*event.BeeperMuteEventContent]{
			Portal: portal, Content: &event.BeeperMuteEventContent{MutedUntil: until},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	if got := paths(); len(got) != 2 {
		t.Fatalf("adapter calls = %v (%v), want the unmute and the mute", got, bodies())
	}
	if got := bodies()[0]; got["chat_id"] != float64(8) || got["mode"] != nil {
		t.Fatalf("unmute did not clear the dialog setting: %v", got)
	}
}
