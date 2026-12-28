package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/provisionutil"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func TestConversationIdentityDoesNotFollowMemberCount(t *testing.T) {
	client := &InlineClient{AccountID: "1", UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "1"}}}
	peer := int64(2)
	for _, test := range []struct {
		name   string
		dialog sidecar.DialogRecord
		kind   *database.RoomType
	}{
		{"legacy unknown", sidecar.DialogRecord{ChatID: 7}, nil},
		{"direct", sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationDirectMessage, PeerUserID: &peer}, roomTypePtr(database.RoomTypeDM)},
		{"channel", sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat}, roomTypePtr(database.RoomTypeDefault)},
		{"private child", sidecar.DialogRecord{ChatID: 8, Kind: sidecar.ConversationChat, ParentChatID: identityInt64Ptr(7)}, roomTypePtr(database.RoomTypeDefault)},
	} {
		t.Run(test.name, func(t *testing.T) {
			info := client.chatInfoForDialog(t.Context(), test.dialog, nil)
			if (info.Type == nil) != (test.kind == nil) || (info.Type != nil && *info.Type != *test.kind) {
				t.Fatalf("classification = %v", info.Type)
			}
			if info.ParentID != nil {
				t.Fatal("child context creates a parent navigation link")
			}
		})
	}
	created := client.chatInfoForCreatedChat(t.Context(), &sidecar.CreatedChat{ChatID: 8}, []networkid.UserID{"2"})
	if created.Type == nil || *created.Type != database.RoomTypeDefault || created.Members.OtherUserID != "" {
		t.Fatal("two-person ordinary chat classified as DM")
	}
}

func roomTypePtr(value database.RoomType) *database.RoomType { return &value }

func TestAuthoritativeDetachAndStaleStructure(t *testing.T) {
	seq := int32(8)
	oldSeq := int32(7)
	original := sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat, StructureKnown: true, StructureSeq: &seq, SpaceID: identityInt64Ptr(3), ParentChatID: identityInt64Ptr(1)}
	partial := mergeDialogStructure(original, sidecar.DialogRecord{ChatID: 7})
	if partial.SpaceID == nil || partial.ParentChatID == nil || partial.Kind != sidecar.ConversationChat {
		t.Fatal("partial refresh detached source structure")
	}
	stale := mergeDialogStructure(original, sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat, StructureKnown: true, StructureSeq: &oldSeq})
	if stale.SpaceID == nil || stale.ParentChatID == nil {
		t.Fatal("stale replay detached source structure")
	}
	unversioned := mergeDialogStructure(original, sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat, StructureKnown: true})
	if unversioned.SpaceID == nil || unversioned.ParentChatID == nil {
		t.Fatal("unversioned snapshot erased versioned source structure")
	}
	next := int32(9)
	detached := mergeDialogStructure(original, sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat, StructureKnown: true, StructureSeq: &next})
	if detached.SpaceID != nil || detached.ParentChatID != nil {
		t.Fatal("canonical detach retained cached structure")
	}
}

type identityStateSend struct {
	room    id.RoomID
	typ     event.Type
	key     string
	content *event.Content
}
type identityMatrixAPI struct {
	deliveryTestIntent
	states      []identityStateSend
	notices     []string
	failure     error
	failureRoom id.RoomID
}

func (api *identityMatrixAPI) GetMXID() id.UserID { return "@bridge:example.org" }
func (api *identityMatrixAPI) SendMessage(_ context.Context, _ id.RoomID, _ event.Type, content *event.Content, _ *bridgev2.MatrixSendExtra) (*mautrix.RespSendEvent, error) {
	if api.failure != nil {
		return nil, api.failure
	}
	api.notices = append(api.notices, content.AsMessage().Body)
	return &mautrix.RespSendEvent{EventID: "$notice"}, nil
}
func (api *identityMatrixAPI) SendState(_ context.Context, room id.RoomID, typ event.Type, key string, content *event.Content, _ time.Time) (*mautrix.RespSendEvent, error) {
	if api.failure != nil && (api.failureRoom == "" || api.failureRoom == room) {
		return nil, api.failure
	}
	api.states = append(api.states, identityStateSend{room, typ, key, content})
	return &mautrix.RespSendEvent{EventID: "$state"}, nil
}

type identityMatrixConnector struct {
	deliveryTestMatrix
	api         *identityMatrixAPI
	topicReads  int
	topicSender id.UserID
	topic       string
}

func (matrix *identityMatrixConnector) BotIntent() bridgev2.MatrixAPI { return matrix.api }
func (matrix *identityMatrixConnector) ServerName() string            { return "example.org" }
func (matrix *identityMatrixConnector) GetCapabilities() *bridgev2.MatrixCapabilities {
	return &bridgev2.MatrixCapabilities{}
}
func (matrix *identityMatrixConnector) GetStateEvent(_ context.Context, _ id.RoomID, typ event.Type, _ string) (*event.Event, error) {
	matrix.topicReads++
	return &event.Event{Type: typ, Sender: matrix.topicSender, Content: event.Content{Parsed: &event.TopicEventContent{Topic: matrix.topic}}}, nil
}
func identityTestBridge(t *testing.T, db *database.Database) (*bridgev2.Bridge, *identityMatrixAPI) {
	t.Helper()
	api := &identityMatrixAPI{}
	bridge := bridgev2.NewBridge(db.BridgeID, db.Database, zerolog.Nop(), &bridgeconfig.BridgeConfig{SplitPortals: true}, &identityMatrixConnector{api: api, topicSender: api.GetMXID()}, &InlineConnector{}, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return nil })
	bridge.BackgroundCtx = t.Context()
	return bridge, api
}

func TestClassificationRepairUsesFrameworkWithoutChangingRoomOrMessages(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	db := openTestBridgeDatabase(t, path)
	bridge, api := identityTestBridge(t, db)
	key := networkid.PortalKey{ID: "7", Receiver: "1"}
	stored := &database.Portal{PortalKey: key, MXID: "!original:example.org", RoomType: database.RoomTypeGroupDM, Topic: "My topic", TopicSet: true, Metadata: &PortalMetadata{}}
	if err := db.Portal.Insert(t.Context(), stored); err != nil {
		t.Fatal(err)
	}
	if err := db.Ghost.Insert(t.Context(), &database.Ghost{ID: "2"}); err != nil {
		t.Fatal(err)
	}
	if err := db.Message.Insert(t.Context(), &database.Message{ID: "7/11", Room: key, SenderID: "2", MXID: "$original", Timestamp: time.Now()}); err != nil {
		t.Fatal(err)
	}
	portal := &bridgev2.Portal{Portal: stored, Bridge: bridge}
	ordinary := database.RoomTypeDefault
	if preserveExistingRoomClassification(portal, &bridgev2.ChatInfo{Type: &ordinary}).Type != nil {
		t.Fatal("normal refresh applied an unrequested repair")
	}
	info, err := classificationRepairInfo(t.Context(), portal)
	if err != nil {
		t.Fatal(err)
	}
	portal.UpdateInfo(t.Context(), info, nil, nil, time.Time{})
	if len(api.states) != 2 {
		t.Fatalf("bridge info events=%d", len(api.states))
	}
	for _, state := range api.states {
		content, ok := state.content.Parsed.(*event.BridgeEventContent)
		if !ok || content.BeeperRoomType != "" || content.BeeperRoomTypeV2 != "" {
			t.Fatalf("wrong repaired Beeper metadata: %#v", state.content.Parsed)
		}
	}
	db.RawDB.Close()
	db = openTestBridgeDatabase(t, path)
	restored, err := db.Portal.GetByKey(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	if restored.MXID != "!original:example.org" || restored.RoomType != database.RoomTypeDefault || restored.Topic != "My topic" {
		t.Fatalf("repair changed unrelated state: %+v", restored)
	}
	meta := restored.Metadata.(*PortalMetadata)
	if meta.ClassificationRepair == nil || meta.ClassificationRepair.PreviousType != database.RoomTypeGroupDM {
		t.Fatal("missing saved previous classification")
	}
	message, err := db.Message.GetFirstPartByID(t.Context(), "1", "7/11")
	if err != nil || message == nil || message.MXID != "$original" {
		t.Fatalf("message changed: %+v %v", message, err)
	}
}

func TestChildTopicPreservesUserChoiceAndAuthoritativeDetach(t *testing.T) {
	client := &InlineClient{}
	portal := testPortal("8")
	portal.Metadata = &PortalMetadata{ChildTopicOwned: true, OwnedChildTopic: "Old parent"}
	portal.Topic = "Old parent"
	if !client.updateChildContext(t.Context(), portal, sidecar.DialogRecord{ChatID: 8, StructureKnown: true}) || portal.Topic != "" {
		t.Fatal("authoritative detach retained bridge-owned topic")
	}
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true, ParentChatID: int64Ptr(7), Description: stringPtr("New description")}
	const base = "Notes\n\nParent conversation: Project — https://matrix.to/#/!parent:example.org"
	meta := &PortalMetadata{ChildTopicOwned: true, OwnedChildTopic: base}
	portal.Metadata, portal.Topic = meta, base
	for _, days := range []int32{0, 7, 1, 0} {
		client.updateTopic(t.Context(), portal, dialog, days*86400)
		want := strings.TrimSuffix(base+"\n\n"+autoDeleteWarning(days*86400), "\n\n")
		if portal.Topic != want {
			t.Fatalf("days %d: %q", days, portal.Topic)
		}
	}
	for _, topic := range []string{
		"My topic", "", autoDeleteWarning(86400) + " Keep this.",
		"Before\n\n" + autoDeleteWarning(86400) + "\n\nAfter",
	} {
		meta := &PortalMetadata{ChildTopicOwned: true, OwnedChildTopic: base}
		portal.Metadata = meta
		if topic == "My topic" {
			// An existing topic can predate the Matrix event handler.
			portal.Topic = topic
		} else {
			_, err := client.HandleMatrixRoomTopic(t.Context(), &bridgev2.MatrixRoomTopic{MatrixEventBase: bridgev2.MatrixEventBase[*event.TopicEventContent]{Portal: portal, Content: &event.TopicEventContent{Topic: topic}}})
			mustNoError(t)(err)
		}
		for _, days := range []int32{0, 1, 0} {
			client.updateTopic(t.Context(), portal, dialog, days*86400)
			want := topic
			if portal.Topic != want || !meta.UserTopic || meta.ChildTopicOwned {
				t.Fatalf("user topic %q, want %q", portal.Topic, want)
			}
		}
	}
}

type childContextFixture struct {
	client         *InlineClient
	child          *bridgev2.Portal
	dialog         sidecar.DialogRecord
	matrix         *identityMatrixConnector
	category       string
	onParticipants func()
}

func newChildContextFixture(t *testing.T, db *database.Database) *childContextFixture {
	t.Helper()
	f := &childContextFixture{}
	bridge, _ := identityTestBridge(t, db)
	login := &database.UserLogin{ID: "1", UserMXID: "@owner:example.org", Metadata: &UserLoginMetadata{AccountID: "1"}}
	if err := db.User.Insert(t.Context(), &database.User{MXID: login.UserMXID}); err != nil {
		t.Fatal(err)
	}
	if err := db.UserLogin.Insert(t.Context(), login); err != nil {
		t.Fatal(err)
	}
	parentKey := networkid.PortalKey{ID: "7", Receiver: "1"}
	childKey := networkid.PortalKey{ID: "8", Receiver: "1"}
	for _, record := range []*database.Portal{{PortalKey: parentKey, MXID: "!parent:example.org", Name: "Parent"}, {PortalKey: childKey, MXID: "!child:example.org"}} {
		if err := db.Portal.Insert(t.Context(), record); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.UserPortal.GetOrCreate(t.Context(), login, parentKey); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/chat/participants" {
			t.Fatalf("unexpected %s", r.URL.Path)
		}
		if f.onParticipants != nil {
			f.onParticipants()
		}
		if f.category != "" {
			writeConnectorSidecarError(t, w, f.category, "parent unavailable")
			return
		}
		writeConnectorSidecarResult(t, w, "chat_participants", sidecar.ChatParticipantsPage{})
	}))
	t.Cleanup(server.Close)
	client := &InlineClient{UserLogin: &bridgev2.UserLogin{UserLogin: login, Bridge: bridge}, AccountID: "1", Sidecar: sidecar.NewClient(server.URL), dialogs: map[int64]sidecar.DialogRecord{7: {ChatID: 7, Kind: sidecar.ConversationChat}}}
	child, err := bridge.GetExistingPortalByKey(t.Context(), childKey)
	if err != nil {
		t.Fatal(err)
	}
	dialog := sidecar.DialogRecord{ChatID: 8, Kind: sidecar.ConversationChat, StructureKnown: true, ParentChatID: identityInt64Ptr(7), Description: stringPtr("Child")}
	f.client, f.child, f.dialog, f.matrix = client, child, dialog, bridge.Matrix.(*identityMatrixConnector)
	return f
}

func (f *childContextFixture) writeLink(t *testing.T) {
	t.Helper()
	client, child, dialog, api := f.client, f.child, f.dialog, f.matrix.api
	if !client.updateChildContext(t.Context(), child, dialog) {
		t.Fatal("child context not updated")
	}
	if !strings.Contains(child.Topic, id.RoomID("!parent:example.org").URI().MatrixToURL()) || len(api.states) != 1 || api.states[0].room != child.MXID || child.ParentKey.ID != "" {
		t.Fatalf("context leaked or missing: %+v", api.states)
	}
	f.matrix.topic = child.Topic
	api.states = nil
}

func TestChildContextOnlyWritesAccessibleChildAndKeepsIndependentIDs(t *testing.T) {
	f := newChildContextFixture(t, testBridgeDatabase(t))
	f.writeLink(t)
	client := f.client
	// Another account's cached portal is insufficient without that login's mapping.
	client.UserLogin.ID = "2"
	if parent, err := client.accessibleMappedParent(t.Context(), 7, false); err != nil || parent != nil {
		t.Fatalf("foreign mapping accepted: %+v %v", parent, err)
	}
}

func TestChildContextParentAccess(t *testing.T) {
	for _, tc := range []struct {
		category string
		cache    string
		remove   bool
	}{
		{"NotFound", "cached", true},
		{"NotFound", "gone", true},
		{"InvalidInput", "cached", false},
		{"Timeout", "cached", false},
		{"PermissionDenied", "cached", false},
		{"", "gone", false},
	} {
		t.Run(tc.category+"/"+tc.cache, func(t *testing.T) {
			db := testBridgeDatabase(t)
			f := newChildContextFixture(t, db)
			f.writeLink(t)
			key := f.client.portalKeyForChat(7)
			if tc.cache == "gone" {
				delete(f.client.dialogs, 7)
				parent, err := f.child.Bridge.GetExistingPortalByKey(t.Context(), key)
				if err != nil || parent == nil {
					t.Fatalf("load parent: %v", err)
				}
				if err := parent.Delete(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			f.category = tc.category
			f.client.updateChildContext(t.Context(), f.child, f.dialog)
			states := f.matrix.api.states
			if tc.remove {
				if len(states) != 1 || states[0].room != f.child.MXID || states[0].content.AsTopic().Topic != "Child" {
					t.Fatalf("expected description only: %+v", states)
				}
			} else if len(states) != 0 || f.child.Topic != f.matrix.topic {
				t.Fatalf("inconclusive lookup changed topic: %q", f.child.Topic)
			}
			if tc.cache == "gone" {
				if parent, err := db.Portal.GetByKey(t.Context(), key); err != nil || parent != nil {
					t.Fatalf("unexpected parent: %+v %v", parent, err)
				}
			}
		})
	}
}

func TestChildContextSkipsUnmappedParentForUnownedTopic(t *testing.T) {
	f := newChildContextFixture(t, testBridgeDatabase(t))
	delete(f.client.dialogs, 7)
	f.onParticipants = func() { t.Error("requested participants for unmapped parent") }
	f.client.updateChildContext(t.Context(), f.child, f.dialog)
}

func TestChildContextRefusalBeforeRoomCreation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		owned, mapped bool
		want          string
	}{
		{"owned link without mapping", true, false, "Child"},
		{"new topic with mapping", false, true, "Child"},
		{"new topic without mapping", false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newChildContextFixture(t, testBridgeDatabase(t))
			f.child.MXID = ""
			if tc.owned {
				f.client.updateChildContext(t.Context(), f.child, f.dialog)
				if !strings.Contains(f.child.Topic, id.RoomID("!parent:example.org").URI().MatrixToURL()) {
					t.Fatalf("missing initial link: %q", f.child.Topic)
				}
			}
			if !tc.mapped {
				delete(f.client.dialogs, 7)
				if !tc.owned {
					f.onParticipants = func() { t.Error("requested participants for unmapped parent before room creation") }
				}
			}
			f.category = "NotFound"
			f.client.updateChildContext(t.Context(), f.child, f.dialog)
			if f.child.Topic != tc.want {
				t.Fatalf("topic = %q, want %q", f.child.Topic, tc.want)
			}
		})
	}
}

func TestChildContextRefusalPreservesUnownedTopics(t *testing.T) {
	for _, name := range []string{"missing sender", "bot echo", "edited during lookup"} {
		t.Run(name, func(t *testing.T) {
			f := newChildContextFixture(t, testBridgeDatabase(t))
			f.writeLink(t)
			want := f.child.Topic
			switch name {
			case "missing sender":
				f.matrix.topicSender, f.matrix.topic = "", ""
			case "bot echo":
				want = "User topic"
				f.matrix.topic = want
			case "edited during lookup":
				want = "New topic"
				f.onParticipants = func() {
					f.matrix.topicSender = "@owner:example.org"
					f.matrix.topic = want
				}
			}
			f.category = "NotFound"
			f.client.updateChildContext(t.Context(), f.child, f.dialog)
			if len(f.matrix.api.states) != 0 || f.child.Topic != want {
				t.Fatalf("topic = %q, want %q, states = %+v", f.child.Topic, want, f.matrix.api.states)
			}
		})
	}
}

func TestChildContextRetriesRevocation(t *testing.T) {
	f := newChildContextFixture(t, testBridgeDatabase(t))
	f.writeLink(t)
	f.category = "NotFound"
	f.matrix.api.failure = errors.New("temporary Matrix outage")
	f.client.updateChildContext(t.Context(), f.child, f.dialog)
	if f.child.Topic != f.matrix.topic || portalIdentityMetadata(f.child).OwnedChildTopic != f.matrix.topic {
		t.Fatal("failed write lost owned topic")
	}
	f.matrix.api.failure = nil
	f.client.updateChildContext(t.Context(), f.child, f.dialog)
	states := f.matrix.api.states
	if len(states) != 1 || states[0].content.AsTopic().Topic != "Child" || f.child.Topic != "Child" {
		t.Fatalf("retry topic = %q, states = %+v", f.child.Topic, states)
	}
}

func TestChildContextRevocationAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	db := openTestBridgeDatabase(t, path)
	f := newChildContextFixture(t, db)
	f.writeLink(t)
	link := f.child.Topic
	if err := f.child.Save(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.category = "NotFound"
	db.RawDB.Close()
	db = openTestBridgeDatabase(t, path)
	bridge, api := identityTestBridge(t, db)
	login, err := bridge.GetExistingUserLoginByID(t.Context(), "1")
	if err != nil || login == nil {
		t.Fatalf("reload login: %v", err)
	}
	t.Cleanup(login.BridgeState.Destroy)
	client := &InlineClient{UserLogin: login, AccountID: "1", Sidecar: f.client.Sidecar, dialogs: map[int64]sidecar.DialogRecord{8: f.dialog}}
	matrix := bridge.Matrix.(*identityMatrixConnector)
	matrix.topic = f.matrix.topic
	checkRetry := func(want string) {
		t.Helper()
		api.states = nil
		client.retryIdentityProjection(t.Context())
		var topics []string
		for _, state := range api.states {
			if state.typ == event.StateTopic && state.room == f.child.MXID {
				topics = append(topics, state.content.AsTopic().Topic)
			}
		}
		if len(topics) != 1 || topics[0] != want {
			t.Fatalf("retry wrote topics %q, want %q", topics, want)
		}
		matrix.topic = want
	}
	checkRetry("Child")
	f.category = ""
	client.dialogs[7] = sidecar.DialogRecord{ChatID: 7, Kind: sidecar.ConversationChat}
	checkRetry(link)
}

func TestWorkspaceRevocationSurvivesReopenAndRetainsIndependentRoom(t *testing.T) {
	path := filepath.Join(t.TempDir(), "bridge.db")
	db := openTestBridgeDatabase(t, path)
	bridge, api := identityTestBridge(t, db)
	login := &database.UserLogin{ID: "1", UserMXID: "@owner:example.org", Metadata: &UserLoginMetadata{AccountID: "1", WorkspaceNavigation: map[string]*WorkspaceNavigation{"3": {SpaceID: 3, Name: "Work", Active: true, RoomID: "!space:example.org", Links: map[string]WorkspaceRoomLink{"7": {RoomID: "!chat:example.org", Attached: true}}}}}}
	if err := db.User.Insert(t.Context(), &database.User{MXID: login.UserMXID}); err != nil {
		t.Fatal(err)
	}
	if err := db.UserLogin.Insert(t.Context(), login); err != nil {
		t.Fatal(err)
	}
	key := networkid.PortalKey{ID: "7", Receiver: "1"}
	if err := db.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: "!chat:example.org"}); err != nil {
		t.Fatal(err)
	}
	client := &InlineClient{AccountID: "1", UserLogin: &bridgev2.UserLogin{UserLogin: login, Bridge: bridge}}
	api.failure = errors.New("temporary Matrix outage")
	if err := client.reconcileWorkspaceNavigation(t.Context(), &sidecar.AccountStateSnapshot{RemovedSpaceIDs: []int64{3}}); err != nil {
		t.Fatalf("workspace revocation blocked: %v", err)
	}
	db.RawDB.Close()
	db = openTestBridgeDatabase(t, path)
	bridge, api = identityTestBridge(t, db)
	restored, err := db.UserLogin.GetByID(t.Context(), "1")
	if err != nil {
		t.Fatal(err)
	}
	client = &InlineClient{AccountID: "1", UserLogin: &bridgev2.UserLogin{UserLogin: restored, Bridge: bridge}}
	saved := client.workspaceNavigationSnapshot()["3"]
	if saved.Active || len(saved.Links) != 1 {
		t.Fatal("revocation/pending cleanup lost at restart")
	}
	client.retryWorkspaceLinks(t.Context())
	if len(api.states) != 1 || api.states[0].room != "!space:example.org" || len(api.states[0].content.Parsed.(*event.SpaceChildEventContent).Via) != 0 {
		t.Fatal("did not detach revoked navigation")
	}
	portal, err := db.Portal.GetByKey(t.Context(), key)
	if err != nil || portal == nil || portal.MXID != "!chat:example.org" {
		t.Fatal("workspace leave deleted independent room")
	}
}

func TestWorkspaceMembershipIsAccountScopedAndIncompleteRefreshRetainsStructure(t *testing.T) {
	spaces := map[string]*WorkspaceNavigation{"3": {SpaceID: 3, Active: true}}
	applyWorkspaceAccess(spaces, &sidecar.AccountStateSnapshot{}, 1)
	if !spaces["3"].Active {
		t.Fatal("incomplete refresh revoked membership")
	}
	applyWorkspaceAccess(spaces, &sidecar.AccountStateSnapshot{Spaces: []sidecar.SpaceRecord{{SpaceID: 4, Name: "Other"}}, SpaceMemberships: []sidecar.SpaceMemberRecord{{SpaceID: 4, UserID: 2}}}, 1)
	if spaces["4"] != nil {
		t.Fatal("foreign account membership created space")
	}
	applyWorkspaceAccess(spaces, &sidecar.AccountStateSnapshot{Spaces: []sidecar.SpaceRecord{{SpaceID: 5, Name: "Known"}}, SpaceMemberships: []sidecar.SpaceMemberRecord{{SpaceID: 5, UserID: 1}}}, 1)
	if spaces["5"] == nil || !spaces["5"].Active {
		t.Fatal("one incomplete workspace blocked a separately proven membership")
	}
	applyWorkspaceAccess(spaces, &sidecar.AccountStateSnapshot{SpacesComplete: true}, 1)
	if spaces["3"].Active || spaces["5"].Active {
		t.Fatal("verified workspace leave was ignored")
	}
}

func TestSearchUsersPreservesInlineOrder(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/users/search" {
			t.Errorf("unexpected %s", r.URL.Path)
		}
		writeConnectorSidecarResult(t, w, "users", sidecar.UsersPage{Users: []sidecar.UserRecord{
			{UserID: 9002, Username: stringPtr("ada")},
			{UserID: 55, Username: stringPtr("ada_lovelace")},
			{UserID: 12, Username: stringPtr("ada_b")},
			{UserID: 9002, Username: stringPtr("ada_duplicate")},
		}})
	}))
	defer server.Close()
	client := &InlineClient{Sidecar: sidecar.NewClient(server.URL)}
	results, err := client.SearchUsers(t.Context(), "ada")
	if err != nil {
		t.Fatal(err)
	}
	want := []networkid.UserID{"9002", "55", "12"}
	if len(results) != len(want) {
		t.Fatalf("got %d results, want %d", len(results), len(want))
	}
	for i, id := range want {
		if results[i].UserID != id {
			t.Errorf("result %d = %s, want %s", i, results[i].UserID, id)
		}
	}
	if name := optionalStringValue(results[0].UserInfo.Name); name != "ada" {
		t.Errorf("first match = %q, want ada", name)
	}
}

func TestSourceDirectoryRejectsCachedUsersAndAmbiguousNames(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/users":
			writeConnectorSidecarResult(t, w, "users", sidecar.UsersPage{})
		case "/rpc/users/search":
			writeConnectorSidecarResult(t, w, "users", sidecar.UsersPage{Users: []sidecar.UserRecord{{UserID: 2, Username: stringPtr("Ada")}, {UserID: 3, Username: stringPtr("ada")}}})
		default:
			t.Fatalf("unexpected %s", r.URL.Path)
		}
	}))
	defer server.Close()
	client := &InlineClient{Sidecar: sidecar.NewClient(server.URL), users: map[int64]sidecar.UserRecord{2: {UserID: 2, Username: stringPtr("ada")}}}
	if _, err := client.ResolveIdentifier(t.Context(), "2", false); err == nil {
		t.Fatal("cached presence granted source-account lookup")
	}
	if _, err := client.ResolveIdentifier(t.Context(), "@ADA", false); err == nil || !strings.Contains(err.Error(), "ambiguous") {
		t.Fatalf("duplicate username selected arbitrary user: %v", err)
	}
}

func TestCreateGroupParticipants(t *testing.T) {
	for _, test := range []struct {
		kind         string
		participants []networkid.UserID
		wantError    string
	}{
		{"thread", []networkid.UserID{"7"}, ""},
		{"thread", nil, "at least 1 member"},
		{"thread", []networkid.UserID{"042"}, "at least 1 member"},
		{"private_channel", []networkid.UserID{"7"}, ""},
		{"private_channel", nil, "at least 1 member"},
		{"public_channel", []networkid.UserID{"7"}, "people"},
		{"public_channel", nil, ""},
	} {
		t.Run(test.kind, func(t *testing.T) {
			b := newThreadBridge(t)
			b.setLoggedIn(true)
			b.UserLogin.Bridge.Network = &InlineConnector{}
			people := b.UserLogin.Bridge.Network.GetCapabilities().Provisioning.GroupCreation[test.kind].Participants
			wantPeople := test.kind != "public_channel"
			if people.Allowed != wantPeople || people.Required != wantPeople {
				t.Fatalf("unexpected participant capabilities: %+v", people)
			}
			params := &bridgev2.GroupCreateParams{
				Type:         test.kind,
				Name:         &event.RoomNameEventContent{Name: "Project"},
				Participants: test.participants,
			}
			if test.kind != "thread" {
				params.Parent = &networkid.PortalKey{ID: b.workspacePortalID(3), Receiver: b.UserLogin.ID}
			}
			response, err := provisionutil.CreateGroup(t.Context(), b.UserLogin, params)
			calls := b.inline.takeCalls()
			if test.wantError == "" {
				if err != nil || len(b.inline.createChats) != 1 {
					t.Fatalf("create group: %v, calls: %v", err, calls)
				}
				if response.MXID == "" || response.MXID == b.room.MXID || response.Portal.RoomType != database.RoomTypeDefault {
					t.Fatalf("expected a new group room, got %s (%v)", response.MXID, response.Portal.RoomType)
				}
				request := b.inline.createChats[0]
				if request.Title == nil || *request.Title != "Project" {
					t.Fatalf("wrong title: %+v", request)
				}
				var wantParticipants []sidecar.ChatCreateParticipant
				if wantPeople {
					wantParticipants = []sidecar.ChatCreateParticipant{{UserID: 7}}
				}
				if !slices.Equal(request.Participants, wantParticipants) {
					t.Fatalf("participants: got %v, want %v", request.Participants, wantParticipants)
				}
				if request.IsPublic != (test.kind == "public_channel") {
					t.Fatalf("wrong visibility: %+v", request)
				}
				if params.Parent != nil && (request.SpaceID == nil || *request.SpaceID != 3) {
					t.Fatalf("wrong workspace: %+v", request)
				}
				return
			}
			var resp bridgev2.RespError
			if !errors.As(err, &resp) || !strings.Contains(resp.Err, test.wantError) || len(calls) != 0 {
				t.Fatalf("want error mentioning %q before contacting Inline, got %v, calls: %v", test.wantError, err, calls)
			}
		})
	}
}

func TestCreateGroupValidatesParentBeforeMutation(t *testing.T) {
	client := newThreadBridge(t)
	if _, err := client.CreateGroup(t.Context(), &bridgev2.GroupCreateParams{Type: "thread", Name: &event.RoomNameEventContent{Name: "Child"}, Parent: &networkid.PortalKey{ID: "7"}}); err == nil {
		t.Fatal("native child creation flattened into ordinary chat")
	}
	if _, err := client.CreateGroup(t.Context(), &bridgev2.GroupCreateParams{Type: "public_channel", Name: &event.RoomNameEventContent{Name: "No workspace"}}); err == nil {
		t.Fatal("public workspace channel accepted without workspace")
	}
	if calls := client.inline.takeCalls(); len(calls) != 0 {
		t.Fatalf("invalid shape reached Inline: %v", calls)
	}
}

func identityInt64Ptr(value int64) *int64 { return &value }

func TestOfflineUserClearedTopicIsNotReplaced(t *testing.T) {
	bridge, _ := identityTestBridge(t, testBridgeDatabase(t))
	matrix := bridge.Matrix.(*identityMatrixConnector)
	portal := testPortal("8")
	meta := &PortalMetadata{ChildTopicOwned: true, OwnedChildTopic: "Old bridge context"}
	portal.MXID, portal.Bridge, portal.Metadata, portal.Topic = "!child:example.org", bridge, meta, meta.OwnedChildTopic
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true, Description: stringPtr("New source description")}
	warning := autoDeleteWarning(86400)
	const owner = "@owner:example.org"
	for _, tc := range []struct {
		sender     id.UserID
		edit, want string
		period     int32
		user       bool
	}{
		{bridge.Bot.GetMXID(), *dialog.Description + "\n\n" + warning, *dialog.Description + "\n\n" + warning, 86400, false},
		{owner, "", "", 0, true},
		{owner, "Edited offline", "Edited offline", 86400, true},
		{owner, "Edited offline", "Edited offline", 0, true},
	} {
		matrix.topicSender, matrix.topic = tc.sender, tc.edit
		(&InlineClient{}).updateTopic(t.Context(), portal, dialog, tc.period)
		if portal.Topic != tc.want || meta.UserTopic != tc.user {
			t.Errorf("offline edit %q: got %q (user %t), want %q", tc.edit, portal.Topic, meta.UserTopic, tc.want)
		}
	}
}

func TestAutoDeleteTopic(t *testing.T) {
	for _, dialog := range []sidecar.DialogRecord{
		{ChatID: 7, StructureKnown: true, Kind: sidecar.ConversationChat},
		{ChatID: 7, StructureKnown: true, Kind: sidecar.ConversationDirectMessage, PeerUserID: int64Ptr(2)},
	} {
		t.Run(string(dialog.Kind), func(t *testing.T) {
			b := newThreadBridge(t)
			b.rememberDialog(dialog)
			bridge, api := identityTestBridge(t, testBridgeDatabase(t))
			matrix := bridge.Matrix.(*identityMatrixConnector)
			api.MatrixAPI = b.matrix.BotIntent()
			matrix.MatrixConnector = b.matrix
			b.UserLogin.Bridge.Network = bridge.Network
			b.UserLogin.Bridge.Bot, b.UserLogin.Bridge.Matrix = api, bridge.Matrix
			const week = "Auto-delete is on: Inline deletes messages here for everyone after 7 days. Reply threads under a deleted message are deleted too, even if they have recent replies."
			steps := []struct {
				after, next  int64
				days         int32
				want         string
				reads, sends int
			}{
				{0, 7, 7, week, 1, 1},
				{7, 7, -1, week, 0, 0},
				{7, 0, 0, week, 0, 0},
				{0, 0, 7, week, 0, 0},
				{0, 0, 1, week, 1, 0},
				{0, 0, 1, autoDeleteWarning(86400), 1, 1},
				{0, 0, 30, autoDeleteWarning(30 * 86400), 1, 1},
				{0, 0, 0, "", 1, 1},
			}
			for _, step := range steps {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					var req sidecar.ChatSummariesRequest
					if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.AfterChatID != step.after {
						t.Errorf("request %+v: %v", req, err)
					}
					if step.days < 0 {
						writeConnectorSidecarError(t, w, "Network", "offline")
						return
					}
					page := sidecar.ChatSummariesPage{NextAfterChatID: step.next}
					if step.after == 0 {
						page.Chats = []sidecar.AutoDeletePeriod{{ChatID: 7, Period: step.days * 86400}}
					}
					writeConnectorSidecarResult(t, w, "chat_summaries", page)
				}))
				b.Sidecar = sidecar.NewClient(server.URL)
				matrix.topic, matrix.topicReads = b.room.Topic, 0
				api.states, api.failure = nil, nil
				if step.reads > step.sends {
					api.failure = errors.New("send failed")
				}
				b.syncChatSummaries(t.Context())
				server.Close()
				sends := 0
				for _, state := range api.states {
					if state.typ == event.StateTopic {
						sends++
					}
				}
				if b.room.Topic != step.want || matrix.topicReads != step.reads || sends != step.sends || b.chatSummaryCursor != step.next {
					t.Fatalf("days %d: topic %q, reads %d, sends %d, cursor %d; want %+v", step.days, b.room.Topic, matrix.topicReads, sends, b.chatSummaryCursor, step)
				}
			}
		})
	}
}

func TestAutoDeleteRestart(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "bridge.db")
	key := networkid.PortalKey{ID: "8", Receiver: "1"}
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true, Description: stringPtr("Notes")}
	client := &InlineClient{}
	must := mustNoError(t)
	db := openTestBridgeDatabase(t, path)
	bridge, _ := identityTestBridge(t, db)
	portal := &bridgev2.Portal{Bridge: bridge, Portal: &database.Portal{PortalKey: key, MXID: "!child:example.org", Metadata: &PortalMetadata{}}}
	client.updateTopic(ctx, portal, dialog, 86400)
	must(db.Portal.Insert(ctx, portal.Portal))
	must(db.RawDB.Close())
	db = openTestBridgeDatabase(t, path)
	defer db.RawDB.Close()
	stored, err := db.Portal.GetByKey(ctx, key)
	must(err)
	bridge, _ = identityTestBridge(t, db)
	matrix := bridge.Matrix.(*identityMatrixConnector)
	matrix.topic = stored.Topic
	portal = &bridgev2.Portal{Bridge: bridge, Portal: stored}
	dialog.Description = stringPtr("Updated notes")
	client.updateChildContext(ctx, portal, dialog)
	if portal.Topic != "Updated notes\n\n"+autoDeleteWarning(86400) {
		t.Fatalf("restart: %q", portal.Topic)
	}
	matrix.topic = portal.Topic
	client.updateTopic(ctx, portal, dialog, 0)
	if portal.Topic != "Updated notes" {
		t.Fatalf("off after restart: %q", portal.Topic)
	}
}

type topicReadErrorConnector struct {
	*identityMatrixConnector
	err error
}

func (matrix *topicReadErrorConnector) GetStateEvent(context.Context, id.RoomID, event.Type, string) (*event.Event, error) {
	return nil, matrix.err
}

func TestAutoDeleteMissingTopic(t *testing.T) {
	bridge, api := identityTestBridge(t, testBridgeDatabase(t))
	matrix := bridge.Matrix.(*identityMatrixConnector)
	portal := testPortal("8")
	portal.MXID, portal.Bridge = "!adopted:example.org", bridge
	dialog := sidecar.DialogRecord{ChatID: 8, StructureKnown: true}
	client := &InlineClient{}
	bridge.Matrix = &topicReadErrorConnector{matrix, mautrix.MForbidden}
	client.updateTopic(t.Context(), portal, dialog, 86400)
	if len(api.states) != 0 {
		t.Fatal("sent a topic after a forbidden read")
	}
	bridge.Matrix = &topicReadErrorConnector{matrix, mautrix.MNotFound}
	client.updateTopic(t.Context(), portal, dialog, 86400)
	if len(api.states) != 1 || api.states[0].content.AsTopic().Topic != autoDeleteWarning(86400) {
		t.Fatalf("expected one warning for a missing topic, got %+v", api.states)
	}
	bridge.Matrix = matrix
	matrix.topic = api.states[0].content.AsTopic().Topic
	client.updateTopic(t.Context(), portal, dialog, 86400)
	if len(api.states) != 1 {
		t.Fatal("repeated the warning")
	}
	client.updateTopic(t.Context(), portal, dialog, 0)
	if len(api.states) != 2 || api.states[1].content.AsTopic().Topic != "" {
		t.Fatalf("expected warning removal, got %+v", api.states)
	}
}

func TestAutoDeletePreservesUserTopicAndRetriesNotice(t *testing.T) {
	f := newChildContextFixture(t, testBridgeDatabase(t))
	f.writeLink(t)
	f.matrix.topicSender, f.matrix.topic = "@owner:example.org", "Edited offline"
	api := f.matrix.api
	api.failure = errors.New("temporary outage")
	f.client.updateTopic(t.Context(), f.child, f.dialog, 86400)
	if !portalIdentityMetadata(f.child).UserTopic || portalIdentityMetadata(f.child).AutoDeletePeriod != 0 {
		t.Fatal("failed notice consumed change")
	}
	api.failure = nil
	for _, period := range []int32{86400, 86400, 0, 0} {
		f.client.updateTopic(t.Context(), f.child, f.dialog, period)
	}
	if len(api.states) != 0 || f.child.Topic != "Edited offline" || len(api.notices) != 2 || api.notices[0] != autoDeleteWarning(86400) || !strings.Contains(api.notices[1], "off") {
		t.Fatalf("topic %q, writes %v, notices %v", f.child.Topic, api.states, api.notices)
	}
}

func TestHiddenChildLosesRevokedParentWithoutPublishingChanges(t *testing.T) {
	f := newChildContextFixture(t, testBridgeDatabase(t))
	f.writeLink(t)
	f.dialog.ChatListHidden = new(true)
	f.client.rememberDialog(f.dialog)
	f.client.retryIdentityProjection(t.Context())
	if len(f.matrix.api.states) != 0 {
		t.Fatal("updated a hidden chat without a revocation")
	}
	f.category = "NotFound"
	f.client.retryIdentityProjection(t.Context())
	if f.child.Topic != "Child" || len(f.matrix.api.states) != 1 || portalIdentityMetadata(f.child).InlineParentChatID == nil {
		t.Fatalf("revocation left %q, %v", f.child.Topic, f.matrix.api.states)
	}
}
