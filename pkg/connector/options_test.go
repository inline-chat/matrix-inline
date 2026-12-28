package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix"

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

type levelMatrix struct {
	redactingMatrix
	name    string
	joined  []id.UserID
	invites []id.RoomID
	levels  map[id.RoomID]*event.PowerLevelsEventContent
	sends   int
	fail    bool
}
type levelIntent struct {
	redactingIntent
	mxid   id.UserID
	matrix *levelMatrix
}

func (i *levelIntent) GetMXID() id.UserID { return i.mxid }
func (i *levelIntent) EnsureInvited(_ context.Context, room id.RoomID, _ id.UserID) error {
	i.matrix.invites = append(i.matrix.invites, room)
	return nil
}
func (i *levelIntent) EnsureJoined(context.Context, id.RoomID, ...bridgev2.EnsureJoinedParams) error {
	i.matrix.joined = append(i.matrix.joined, i.mxid)
	return nil
}
func (i *levelIntent) SendState(_ context.Context, room id.RoomID, typ event.Type, _ string, content *event.Content, _ time.Time) (*mautrix.RespSendEvent, error) {
	if typ == event.StateRoomName {
		i.matrix.name = content.AsRoomName().Name
	}
	if typ == event.StatePowerLevels {
		i.matrix.sends++
		if i.matrix.fail {
			return nil, errors.New("send failed")
		}
		i.matrix.levels[room] = content.Parsed.(*event.PowerLevelsEventContent)
	}
	return &mautrix.RespSendEvent{EventID: "$sent"}, nil
}
func (m *levelMatrix) GhostIntent(user networkid.UserID) bridgev2.MatrixAPI {
	return &levelIntent{mxid: id.UserID("@g" + string(user) + ":example.org"), matrix: m}
}
func (m *levelMatrix) GetPowerLevels(_ context.Context, room id.RoomID) (*event.PowerLevelsEventContent, error) {
	return m.levels[room].Clone(), nil
}
func (m *levelMatrix) GetMembers(context.Context, id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	return map[id.UserID]*event.MemberEventContent{}, nil
}
func workspaceLevelClient(t *testing.T) (*InlineClient, *levelMatrix, *bridgev2.Portal) {
	t.Helper()
	ic, _ := hiddenChatClient(t)
	br := ic.UserLogin.Bridge
	br.Network = &InlineConnector{}
	m := &levelMatrix{levels: make(map[id.RoomID]*event.PowerLevelsEventContent)}
	br.Matrix, br.Bot = m, &levelIntent{mxid: br.Bot.GetMXID(), matrix: m}
	portal, err := br.GetPortalByKey(t.Context(), ic.portalKeyForChat(8))
	if err != nil {
		t.Fatal(err)
	}
	m.levels[portal.MXID] = &event.PowerLevelsEventContent{Users: map[id.UserID]int{br.Bot.GetMXID(): 100, "@g3:example.org": 50}, UsersDefault: 5}
	return ic, m, portal
}

func checkRoomActionLevels(t *testing.T, pl *event.PowerLevelsEventContent, login id.UserID, want int) {
	t.Helper()
	user, ghost := pl.GetUserLevel(login), pl.GetUserLevel("@g2:example.org")
	if name, kick := pl.GetEventLevel(event.StateRoomName), pl.Kick(); user != want || name != 1 || kick != 1 || user <= ghost {
		t.Errorf("user = %d (want %d), name = %d, kick = %d, ghost = %d", user, want, name, kick, ghost)
	}
	if pl.Redact() != 50 || pl.Ban() != 50 || pl.StateDefault() != 50 {
		t.Errorf("redact = %d, ban = %d, state default = %d", pl.Redact(), pl.Ban(), pl.StateDefault())
	}
}

func TestRoomActionLevels(t *testing.T) {
	for _, tc := range []struct {
		name         string
		space        *int64
		admin, empty bool
	}{
		{"home", nil, false, false},
		{"home-empty", nil, false, true},
		{"member", int64Ptr(5), false, false},
		{"admin", int64Ptr(5), true, false},
		{"hidden-demotion", int64Ptr(5), true, false},
		{"public", int64Ptr(5), false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			ic, m, existing := workspaceLevelClient(t)
			login := ic.UserLogin
			login.Client = ic
			ic.dialogs[9] = sidecar.DialogRecord{ChatID: 9, Kind: sidecar.ConversationChat, SpaceID: tc.space, IsPublic: boolPtr(tc.name == "public"), StructureKnown: true}
			ic.workspaceAdmins = map[int64]map[int64]bool{5: {42: tc.admin}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rpc/state/account/refresh":
					writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{})
					return
				case "/rpc/dialogs":
					dialog := ic.dialogs[8]
					dialog.ChatListHidden = boolPtr(true)
					writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{Dialogs: []sidecar.DialogRecord{dialog}})
					return
				case "/rpc/spaces/members":
					writeConnectorSidecarResult(t, w, "space_members", sidecar.SpaceMembersPage{Complete: true, Members: []sidecar.SpaceMemberRecord{{UserID: 42, Role: stringPtr("member")}}})
					return
				case "/rpc/chat/participants":
					page := sidecar.ChatParticipantsPage{}
					if !tc.empty {
						page.Participants = []sidecar.ChatParticipantRecord{{UserID: 42}, {UserID: 2}}
					}
					writeConnectorSidecarResult(t, w, "chat_participants", page)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
					http.NotFound(w, r)
					return
				}
			}))
			defer server.Close()
			ic.Sidecar = sidecar.NewClient(server.URL)
			info, err := ic.chatInfoForChat(ctx, 9, nil)
			if err != nil {
				t.Fatal(err)
			}
			portal, err := login.Bridge.GetPortalByKey(ctx, ic.portalKeyForChat(9))
			if err != nil {
				t.Fatal(err)
			}
			pl := &event.PowerLevelsEventContent{Users: map[id.UserID]int{login.Bridge.Bot.GetMXID(): 9001}}
			invites, _, err := portal.Internal().GetInitialMemberList(ctx, info.Members, login, pl)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Contains(invites, login.UserMXID) {
				t.Errorf("login missing from invites %v", invites)
			}
			want := 1
			if tc.admin {
				want = 50
			}
			checkRoomActionLevels(t, pl, login.UserMXID, want)

			// Start a separate room with the old Matrix defaults.
			dialog := ic.dialogs[9]
			dialog.ChatID = 8
			ic.dialogs[8] = dialog
			m.levels[existing.MXID] = &event.PowerLevelsEventContent{Users: map[id.UserID]int{login.Bridge.Bot.GetMXID(): 100}}
			syncLevels := func() *event.PowerLevelsEventContent {
				t.Helper()
				info, err := ic.chatInfoForChat(ctx, 8, nil)
				if err != nil {
					t.Fatal(err)
				}
				existing.UpdateInfo(ctx, info, login, nil, time.Time{})
				return m.levels[existing.MXID]
			}
			checkRoomActionLevels(t, syncLevels(), login.UserMXID, want)
			sends := m.sends
			syncLevels()
			if m.sends != sends {
				t.Error("second sync resent unchanged levels")
			}
			if tc.name == "hidden-demotion" {
				change := &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "SpaceMemberChanged", SpaceMemberChanged: &sidecar.SpaceMemberChangedEvent{SpaceID: 5}}}
				if err := ic.handleSidecarEvent(ctx, change); err != nil {
					t.Fatal(err)
				}
				checkRoomActionLevels(t, m.levels[existing.MXID], login.UserMXID, 1)
				return
			}
			if tc.admin {
				ic.workspaceAdmins[5][42] = false
				if got := syncLevels().GetUserLevel(login.UserMXID); got != 1 {
					t.Errorf("demoted login = %d, want 1", got)
				}
			}
			if tc.name == "home" {
				t.Run("topic-at-grant", func(t *testing.T) {
					original := m.levels[existing.MXID]
					defer func() { m.levels[existing.MXID] = original }()
					m.levels[existing.MXID] = &event.PowerLevelsEventContent{
						Users:  map[id.UserID]int{login.Bridge.Bot.GetMXID(): 100},
						Events: map[string]int{event.StateTopic.Type: 1},
					}
					pl := syncLevels()
					if user, name, kick := pl.GetUserLevel(login.UserMXID), pl.GetEventLevel(event.StateRoomName), pl.Kick(); user != 0 || name != 50 || kick != 50 {
						t.Errorf("user = %d, name = %d, kick = %d, want 0, 50, 50", user, name, kick)
					}
				})
				t.Run("muted", func(t *testing.T) {
					m.levels[existing.MXID].SetUserLevel(login.UserMXID, -1)
					if got := syncLevels().GetUserLevel(login.UserMXID); got != -1 {
						t.Errorf("muted login = %d, want -1", got)
					}
				})
			}
			m.levels[existing.MXID].SetUserLevel(login.UserMXID, 75)
			if got := syncLevels().GetUserLevel(login.UserMXID); got != 75 {
				t.Errorf("manual level = %d, want 75", got)
			}
		})
	}
}

func TestRoomActionLevelLimits(t *testing.T) {
	ic, _, _ := workspaceLevelClient(t)
	ctx, login := t.Context(), ic.UserLogin
	group := ic.chatInfoForCreatedChat(ctx, &sidecar.CreatedChat{ChatID: 9}, []networkid.UserID{"2"})
	for _, tc := range []struct {
		usersDefault, ban, redact, wantUser, wantAction int
	}{
		{0, 50, 50, 1, 1},
		{5, 50, 50, 6, 6},
		{0, 25, 50, 1, 1},
		{49, 50, 50, 49, 50},
		{49, 60, 60, 49, 50},
		{24, 25, 50, 24, 50},
		{0, 50, 1, 0, 50},
	} {
		pl := &event.PowerLevelsEventContent{Users: map[id.UserID]int{login.Bridge.Bot.GetMXID(): 100}, UsersDefault: tc.usersDefault, BanPtr: &tc.ban, RedactPtr: &tc.redact}
		group.Members.PowerLevels.Apply("", pl)
		user, name, kick := pl.GetUserLevel(login.UserMXID), pl.GetEventLevel(event.StateRoomName), pl.Kick()
		if user != tc.wantUser || name != tc.wantAction || kick != tc.wantAction {
			t.Errorf("default %d, ban %d, redact %d: user = %d, name = %d, kick = %d", tc.usersDefault, tc.ban, tc.redact, user, name, kick)
		}
	}

	dm := ic.chatInfoForDialog(ctx, sidecar.DialogRecord{PeerUserID: int64Ptr(2)}, nil)
	if dm.Members.PowerLevels != nil {
		t.Error("unexpected power levels for DM")
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/state/chat":
			writeConnectorSidecarResult(t, w, "chat_state", sidecar.ChatStateSnapshot{ChatID: 9})
		case "/rpc/chat/participants":
			writeConnectorSidecarResult(t, w, "chat_participants", sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 2}}})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer server.Close()
	ic.Sidecar = sidecar.NewClient(server.URL)
	unknown, err := ic.chatInfoForChat(ctx, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	if unknown.Members.PowerLevels != nil {
		t.Error("unexpected power levels for unidentified chat")
	}
}

func TestRefusedRoomActionsAreUndone(t *testing.T) {
	ctx := t.Context()
	ic, m, portal := workspaceLevelClient(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/chat/info", "/rpc/state/chat", "/rpc/chat/participants/remove":
			http.Error(w, "refused", http.StatusForbidden)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer server.Close()
	ic.Sidecar = sidecar.NewClient(server.URL)
	dialog := ic.dialogs[8]
	dialog.Emoji = stringPtr("🚀")
	ic.dialogs[8] = dialog
	portal.Name, portal.NameSet = "🚀 Launch", true
	msg := &bridgev2.MatrixRoomName{IsStateRequest: true}
	msg.Portal, msg.Content = portal, &event.RoomNameEventContent{Name: "Renamed"}
	t.Run("state-request", func(t *testing.T) {
		changed, err := ic.HandleMatrixRoomName(ctx, msg)
		if err == nil || changed || !portal.NameSet || m.name != "" {
			t.Errorf("state request: changed = %v, err = %v, sent name = %q, name set = %v", changed, err, m.name, portal.NameSet)
		}
	})
	for _, name := range []string{"Renamed", "", "🚀", "Lookup failed"} {
		if name == "Lookup failed" {
			delete(ic.dialogs, 8)
		}
		m.name = ""
		msg.IsStateRequest, msg.Content.Name = false, name
		changed, err := ic.HandleMatrixRoomName(ctx, msg)
		if name == "" || name == "🚀" {
			status := bridgev2.WrapErrorInStatus(err)
			message := status.ToMSSEvent(&bridgev2.MessageStatusEventInfo{}).Message
			if !status.SendNotice || !status.IsCertain || status.Status != event.MessageStatusFail || message != "Inline thread names cannot be empty" {
				t.Errorf("rename to %q: status = %s, notice = %v, message = %q", name, status.Status, status.SendNotice, message)
			}
		}
		if err == nil || changed || !portal.NameSet || m.name != "🚀 Launch" {
			t.Errorf("rename to %q: changed = %v, err = %v, restored = %q/%v", name, changed, err, m.name, portal.NameSet)
		}
	}
	ic.dialogs[8] = dialog
	ghost, err := ic.UserLogin.Bridge.GetGhostByID(ctx, "7")
	if err != nil {
		t.Fatal(err)
	}
	_, err = ic.HandleMatrixMembership(ctx, &bridgev2.MatrixMembershipChange{
		MatrixRoomMeta: bridgev2.MatrixRoomMeta[*event.MemberEventContent]{
			MatrixEventBase: bridgev2.MatrixEventBase[*event.MemberEventContent]{Portal: portal},
		},
		Target: ghost, Type: bridgev2.Kick,
	})
	if err == nil || !slices.Equal(m.joined, []id.UserID{ghost.Intent.GetMXID()}) {
		t.Errorf("kick: err = %v, rejoined = %v", err, m.joined)
	}
}

func TestWorkspaceAdminDemotion(t *testing.T) {
	ctx := t.Context()
	ic, m, portal := workspaceLevelClient(t)
	self := ic.UserLogin.UserMXID
	const ghost = "@g2:example.org"
	roles := []sidecar.SpaceMemberRecord{
		{UserID: 42, Role: stringPtr("admin")}, {UserID: 2, Role: stringPtr("admin")},
		{UserID: 3, Role: stringPtr("member")}, {UserID: 4, Role: stringPtr("owner")}, {UserID: 6, Role: stringPtr("admin")},
	}
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if roles == nil {
			http.Error(w, "down", 503)
			return
		}
		writeConnectorSidecarResult(t, w, "space_members", sidecar.SpaceMembersPage{Members: roles, Complete: true})
	}))
	defer server.Close()
	ic.Sidecar = sidecar.NewClient(server.URL)
	refresh := func() *event.PowerLevelsEventContent {
		members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 42}, {UserID: 2}, {UserID: 3}, {UserID: 4}, {UserID: 6}}})
		ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
		portal.UpdateInfo(ctx, &bridgev2.ChatInfo{Members: members}, ic.UserLogin, nil, time.Time{})
		return m.levels[portal.MXID]
	}
	threshold := 80
	m.levels[portal.MXID].RedactPtr = &threshold
	pl := refresh()
	if pl.GetUserLevel(self) != 50 || pl.GetUserLevel(ghost) != 50 || pl.Redact() != 50 {
		t.Fatalf("initial levels: %v, redact = %d", pl.Users, pl.Redact())
	}
	pl.SetUserLevel("@g6:example.org", 75)
	refresh()
	if requests != 1 {
		t.Fatalf("requests = %d, want cached roles", requests)
	}
	for _, incomplete := range [][]sidecar.SpaceMemberRecord{nil, {{UserID: 2}}, {{UserID: 4, Role: stringPtr("owner")}}} {
		roles = incomplete
		ic.forgetWorkspaceAdmins(5)
		if roles == nil {
			members := &bridgev2.ChatMemberList{MemberMap: bridgev2.ChatMemberMap{}}
			ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
			if members.PowerLevels != nil {
				t.Fatal("failed role lookup set power level overrides")
			}
			continue
		}
		if refresh().GetUserLevel(ghost) != 50 || portalIdentityMetadata(portal).DeleteGrants[ghost].UserID != 2 {
			t.Fatal("lost grant without confirmed demotion")
		}
	}
	roles = []sidecar.SpaceMemberRecord{{UserID: 42, Role: stringPtr("member")}, {UserID: 2, Role: stringPtr("member")}, {UserID: 6, Role: stringPtr("member")}, {UserID: 4, Role: stringPtr("owner")}, {UserID: 3, Role: stringPtr("member")}}
	ic.forgetWorkspaceAdmins(5)
	m.fail = true
	refresh()
	m.fail = false
	pl = refresh()
	for user, want := range map[id.UserID]int{self: 5, ghost: 5, "@g42:example.org": 5, "@g3:example.org": 50, "@g4:example.org": 50, "@g6:example.org": 75} {
		if got := pl.GetUserLevel(user); got != want {
			t.Errorf("%s level = %d, want %d", user, got, want)
		}
	}
	sends := m.sends
	refresh()
	if m.sends != sends || len(portalIdentityMetadata(portal).DeleteGrants) != 1 {
		t.Fatal("repeat refresh resent levels or retained stale grants")
	}
	m.levels[portal.MXID].SetUserLevel(ghost, 50)
	if refresh().GetUserLevel(ghost) != 50 {
		t.Fatal("lost manually restored level after confirmed removal")
	}
}

func (m *levelMatrix) NewUserIntent(_ context.Context, user id.UserID, token string) (bridgev2.MatrixAPI, string, error) {
	if token == "" {
		return nil, "", nil
	}
	return &levelIntent{mxid: user, matrix: m}, token, nil
}

func TestWorkspaceDeleteGrantRestoresOnlyBridgeChanges(t *testing.T) {
	ctx := t.Context()
	ic, m, portal := workspaceLevelClient(t)
	pl := m.levels[portal.MXID]
	const manual, promoted = "@g3:example.org", "@g2:example.org"
	pl.SetUserLevel(promoted, 23)
	refresh := func(admin bool) {
		ic.workspaceAdmins = map[int64]map[int64]bool{5: {2: admin, 3: admin}}
		members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 2}, {UserID: 3}}})
		ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
		members.PowerLevels.Apply("", pl)
	}
	refresh(true)
	if pl.GetUserLevel(promoted) != 50 || len(portalIdentityMetadata(portal).DeleteGrants) != 1 {
		t.Fatalf("expected one bridge grant, got %v", portalIdentityMetadata(portal).DeleteGrants)
	}
	row, err := ic.UserLogin.Bridge.DB.Portal.GetByKey(ctx, portal.PortalKey)
	if err != nil {
		t.Fatal(err)
	}
	portal.Metadata = row.Metadata
	refresh(false)
	refresh(false)
	if pl.GetUserLevel(manual) != 50 || pl.GetUserLevel(promoted) != 23 || len(portalIdentityMetadata(portal).DeleteGrants) != 0 {
		t.Fatalf("lost manual power levels, got %v", pl.Users)
	}
}

func TestWorkspacePromotionWaitsForDurableGrant(t *testing.T) {
	ic, m, portal := workspaceLevelClient(t)
	ic.workspaceAdmins = map[int64]map[int64]bool{5: {2: true}}
	const promoted = "@g2:example.org"
	levels := m.levels[portal.MXID]
	levels.SetUserLevel(promoted, 23)
	update := func(ctx context.Context) *bridgev2.ChatMemberList {
		members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 2}}})
		ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
		return members
	}
	ctx, cancel := context.WithCancel(t.Context())
	prepared := update(ctx)
	cancel() // The role fetch succeeded, but the grant cannot be persisted.
	prepared.PowerLevels.Apply("", levels)
	if levels.GetUserLevel(promoted) != 23 || len(portalIdentityMetadata(portal).DeleteGrants) != 0 {
		t.Fatalf("untracked power after failed save: %d", levels.GetUserLevel(promoted))
	}
	update(t.Context()).PowerLevels.Apply("", levels)
	restored, err := ic.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), portal.PortalKey)
	if err != nil {
		t.Fatal(err)
	}
	if levels.GetUserLevel(promoted) != 50 || restored.Metadata.(*PortalMetadata).DeleteGrants[promoted].Previous != 23 {
		t.Fatal("retry did not record the original power level")
	}
}

func TestWorkspaceDeleteGrantAtCreation(t *testing.T) {
	ctx := t.Context()
	ic, m, _ := workspaceLevelClient(t)
	login := ic.UserLogin
	if err := login.User.LoginDoublePuppet(ctx, "fixture"); err != nil {
		t.Fatal(err)
	}
	ic.workspaceAdmins = map[int64]map[int64]bool{5: {42: true}}
	members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 42}}})
	ic.applyWorkspaceDeleteRule(ctx, 5, 9, members)
	pl := &event.PowerLevelsEventContent{Users: map[id.UserID]int{login.Bridge.Bot.GetMXID(): 9001}}
	members.PowerLevels.Apply("", pl)
	if pl.GetUserLevel(login.UserMXID) != 50 || pl.GetUserLevel(m.GhostIntent("42").GetMXID()) != 0 {
		t.Fatalf("double puppet levels = %v", pl.Users)
	}
	row, err := login.Bridge.DB.Portal.GetByKey(ctx, ic.portalKeyForChat(9))
	if err != nil {
		t.Fatal(err)
	}
	if row.Metadata.(*PortalMetadata).DeleteGrants[login.UserMXID].UserID != 42 {
		t.Fatal("missing saved grant")
	}
}

func TestWorkspaceRosterRead(t *testing.T) {
	ic, m, portal := workspaceLevelClient(t)
	const ghost = "@g2:example.org"
	portalIdentityMetadata(portal).DeleteGrants = map[id.UserID]deleteGrant{ghost: {UserID: 2, Inherited: true}}
	m.levels[portal.MXID].SetUserLevel(ghost, 50)
	pages := 2
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req sidecar.SpaceMembersRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
		}
		if req.Cursor == "2" && ic.workspaceAdminsMu.TryLock() {
			ic.workspaceAdminsMu.Unlock()
			t.Error("invalidation can clear the cache before the roster fetch finishes")
		}
		if req.Refresh != (req.Cursor == "") {
			t.Errorf("refresh = %v for cursor %q", req.Refresh, req.Cursor)
		}
		page := sidecar.SpaceMembersPage{Members: []sidecar.SpaceMemberRecord{{UserID: 2, Role: stringPtr("member")}}}
		number := 1
		if req.Cursor != "" {
			number, _ = strconv.Atoi(req.Cursor)
			page.Members = []sidecar.SpaceMemberRecord{{UserID: 4, Role: stringPtr("admin")}}
		}
		if number < pages {
			page.NextCursor = strconv.Itoa(number + 1)
		}
		page.Complete = number == 21
		writeConnectorSidecarResult(t, w, "space_members", page)
	}))
	defer server.Close()
	ic.Sidecar = sidecar.NewClient(server.URL)
	ctx := t.Context()
	members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 4}}})
	ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
	pl := m.levels[portal.MXID]
	members.PowerLevels.Apply("", pl)
	if pl.GetUserLevel(ghost) != 50 || pl.GetUserLevel("@g4:example.org") != 50 {
		t.Fatalf("partial roster levels = %v", pl.Users)
	}
	pages = 21
	ic.forgetWorkspaceAdmins(5)
	ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
	members.PowerLevels.Apply("", pl)
	if pl.GetUserLevel(ghost) != pl.UsersDefault {
		t.Fatal("page 21 did not confirm demotion")
	}
}

func TestWorkspaceDeleteGrantSaveFailure(t *testing.T) {
	ctx := t.Context()
	ic, m, portal := workspaceLevelClient(t)
	db := ic.UserLogin.Bridge.DB
	pl := m.levels[portal.MXID]
	const first, second = "@g2:example.org", "@g4:example.org"
	refresh := func(admin int64) {
		ic.workspaceAdmins = map[int64]map[int64]bool{5: {2: admin == 2, 4: admin == 4}}
		members := ic.chatMemberListFromParticipants(ctx, &sidecar.ChatParticipantsPage{Participants: []sidecar.ChatParticipantRecord{{UserID: 2}, {UserID: 4}}})
		ic.applyWorkspaceDeleteRule(ctx, 5, 8, members)
		if !members.PowerLevels.Apply("", pl) {
			t.Fatalf("no power level change for admin %d", admin)
		}
	}
	refresh(2)
	if pl.GetUserLevel(first) != 50 {
		t.Fatal("missing initial grant")
	}
	if _, err := db.Exec(ctx, "CREATE TRIGGER fail_save BEFORE UPDATE ON portal BEGIN SELECT RAISE(FAIL, 'save failed'); END"); err != nil {
		t.Fatal(err)
	}
	refresh(4)
	if pl.GetUserLevel(first) != pl.UsersDefault || pl.GetUserLevel(second) != pl.UsersDefault {
		t.Fatal("a failed save must block the new grant and keep the demotion")
	}
	if _, err := db.Exec(ctx, "DROP TRIGGER fail_save"); err != nil {
		t.Fatal(err)
	}
	refresh(4)
	row, err := db.Portal.GetByKey(ctx, portal.PortalKey)
	if err != nil {
		t.Fatal(err)
	}
	grants := row.Metadata.(*PortalMetadata).DeleteGrants
	if pl.GetUserLevel(first) != pl.UsersDefault || pl.GetUserLevel(second) != 50 || len(grants) != 1 || grants[second].UserID != 4 {
		t.Fatal("retry did not record only the current admin")
	}
}

func TestWorkspaceDeleteResync(t *testing.T) {
	ctx := t.Context()
	ic, m, hidden := workspaceLevelClient(t)
	role := "admin"
	var dialogs sidecar.DialogsPage
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/dialogs":
			writeConnectorSidecarResult(t, w, "dialogs", dialogs)
		case "/rpc/state/account/refresh":
			writeConnectorSidecarResult(t, w, "account_state", sidecar.AccountStateSnapshot{})
		case "/rpc/chat/participants":
			writeConnectorSidecarResult(t, w, "chat_participants", sidecar.ChatParticipantsPage{})
		case "/rpc/spaces/members":
			writeConnectorSidecarResult(t, w, "space_members", sidecar.SpaceMembersPage{Complete: true, Members: []sidecar.SpaceMemberRecord{{UserID: 2, Role: stringPtr(role)}}})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer server.Close()
	ic.Sidecar = sidecar.NewClient(server.URL)
	d := ic.dialogs[8]
	d.SpaceID = int64Ptr(5)
	ic.dialogs[8] = d
	d.ChatID = 10
	ic.dialogs[10] = d
	reply := sidecar.DialogRecord{ChatID: 9, Kind: sidecar.ConversationChat, SpaceID: d.SpaceID, ParentChatID: int64Ptr(7), ParentMessageID: int64Ptr(11), StructureKnown: true}
	ic.dialogs[9] = reply
	dialogs.Dialogs = []sidecar.DialogRecord{ic.dialogs[8], reply, d}
	info, err := ic.chatInfoForChat(ctx, 9, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Members.MemberMap[ic.GetUserID()].IsFromMe {
		t.Fatal("missing login invite without participants")
	}

	br := ic.UserLogin.Bridge
	key := ic.portalKeyForChat(9)
	if err := br.DB.Portal.Insert(ctx, &database.Portal{PortalKey: key, MXID: "!reply:example.org", Metadata: &PortalMetadata{}}); err != nil {
		t.Fatal(err)
	}
	room, err := br.GetPortalByKey(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	const ghost = "@g2:example.org"
	threshold := 80
	for _, p := range []*bridgev2.Portal{hidden, room} {
		m.levels[p.MXID] = m.levels[hidden.MXID].Clone()
		m.levels[p.MXID].RedactPtr = &threshold
		m.levels[p.MXID].SetUserLevel(ghost, 50)
		portalIdentityMetadata(p).DeleteGrants = map[id.UserID]deleteGrant{ghost: {UserID: 2, Inherited: true}}
	}

	change := &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "SpaceMemberChanged", SpaceMemberChanged: &sidecar.SpaceMemberChangedEvent{SpaceID: 5}}}
	refresh := func() {
		t.Helper()
		if err := ic.handleSidecarEvent(ctx, change); err != nil {
			t.Fatal(err)
		}
		if err := ic.syncDialogDetails(ctx, reply); err != nil {
			t.Fatal(err)
		}
	}
	refresh()
	role = "member"
	// The replayed event can arrive before the first dialog sync loads chat 8.
	delete(ic.dialogs, 8)
	refresh()
	for _, roomID := range m.invites {
		if roomID == hidden.MXID {
			t.Errorf("member refresh invited the user back to %s", roomID)
		}
	}
	for room, pl := range m.levels {
		if pl.Redact() != 80 {
			t.Errorf("%s redact threshold = %d, want 80", room, pl.Redact())
		}
		if pl.GetUserLevel(ghost) != 5 {
			t.Errorf("%s retained grant", room)
		}
	}
	if p, err := br.GetExistingPortalByKey(ctx, ic.portalKeyForChat(10)); err != nil || p != nil {
		t.Fatalf("hidden portal = %v, err = %v", p, err)
	}
	role = "admin"
	refresh()
	role = "member"
	ic.dmOnly = true
	m.levels[room.MXID].SetUserLevel(ghost, 50)
	portalIdentityMetadata(room).DeleteGrants = map[id.UserID]deleteGrant{ghost: {UserID: 2, Inherited: true}}
	if err := ic.handleSidecarEvent(ctx, change); err != nil {
		t.Fatal(err)
	}
	if m.levels[room.MXID].GetUserLevel(ghost) != 5 {
		t.Fatal("DM-only retained grant")
	}
}

func TestDMOnlySkipsEverythingButDMs(t *testing.T) {
	ic := optionsTestClient()
	ic.dmOnly = true
	ic.hiddenDialogsOverride = hiddenDialogsInclude
	dm := sidecar.DialogRecord{ChatID: 7, PeerUserID: int64Ptr(42)}
	channel := sidecar.DialogRecord{ChatID: 8, Kind: sidecar.ConversationChat, SpaceID: int64Ptr(5)}
	thread := sidecar.DialogRecord{ChatID: 9, Kind: sidecar.ConversationChat}
	if !ic.shouldProjectDialog(t.Context(), dm) {
		t.Fatal("DM skipped, want bridged")
	}
	for _, dialog := range []sidecar.DialogRecord{channel, thread} {
		if ic.shouldProjectDialog(t.Context(), dialog) {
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
