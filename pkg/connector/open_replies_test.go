package connector

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func (*threadMatrix) GenerateDeterministicRoomID(key networkid.PortalKey) id.RoomID {
	return id.RoomID("!" + string(key.ID) + ":example.org")
}

func (m *threadMatrix) GetMembers(context.Context, id.RoomID) (map[id.UserID]*event.MemberEventContent, error) {
	return m.members, m.membersErr
}

func (m *threadMatrix) State(ctx context.Context, room id.RoomID) (mautrix.RoomStateMap, error) {
	members, err := m.GetMembers(ctx, room)
	if err != nil {
		return nil, err
	}
	state := mautrix.RoomStateMap{
		event.StateJoinRules: {"": {Content: event.Content{Parsed: &event.JoinRulesEventContent{JoinRule: event.JoinRuleInvite}}}},
		event.StateMember:    {},
	}
	for user, member := range members {
		state[event.StateMember][string(user)] = &event.Event{Content: event.Content{Parsed: member}}
	}
	return state, nil
}

func (i *threadIntent) EnsureInvited(_ context.Context, room id.RoomID, user id.UserID) error {
	i.invitedRoom, i.invitedUser = room, user
	return nil
}

func (i *threadIntent) CreateRoom(_ context.Context, req *mautrix.ReqCreateRoom) (id.RoomID, error) {
	if i.createErr != nil {
		return "", i.createErr
	}
	if i.onCreate != nil {
		i.onCreate()
	}
	return req.BeeperLocalRoomID, nil
}

const managementRoom id.RoomID = "!management:example.org"

func (b *threadBridge) openReplies(room id.RoomID, event id.EventID) []sentEvent {
	b.t.Helper()
	b.setLoggedIn(true)
	return b.openAs(b.UserLogin.User, room, event)
}

func (b *threadBridge) openAs(user *bridgev2.User, room id.RoomID, eventID id.EventID) []sentEvent {
	b.t.Helper()
	return b.runOpenCommand(user, room, "inline-open-replies "+b.room.MXID.EventURI(eventID).MatrixToURL(), "")
}

func (b *threadBridge) runOpenCommand(user *bridgev2.User, room id.RoomID, command string, target id.EventID) []sentEvent {
	b.t.Helper()
	br := b.UserLogin.Bridge
	br.Config.CommandPrefix = defaultCommandPrefix
	b.commandMembers(user.MXID)
	b.matrix.out.commandRelation = (&event.RelatesTo{}).SetReplyTo(target)
	user.ManagementRoom = managementRoom
	user.Permissions = bridgeconfig.PermissionLevelUser
	user.Permissions.Admin = strings.HasPrefix(command, "doin ")
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	br.Commands.Handle(b.t.Context(), room, "$cmd", user, command, target)
	if b.inline.creates != 0 {
		b.t.Fatal("created a reply chat in Inline")
	}
	return b.matrix.out.take()
}

func (b *threadBridge) openByReply(target, root id.EventID, want string) []sentEvent {
	b.t.Helper()
	b.setLoggedIn(true)
	return b.openByReplyAs(b.UserLogin.User, target, root, want)
}

func (b *threadBridge) openByReplyAs(user *bridgev2.User, target, root id.EventID, want string) []sentEvent {
	b.t.Helper()
	sent := b.runOpenCommand(user, b.room.MXID, "inline-open-replies", target)
	if len(sent) < 2 || sent[0].redacts != "$cmd" || sent[0].room != b.room.MXID {
		b.t.Fatalf("expected command redaction first, got %+v", sent)
	}
	b.wantNotice(sent[len(sent)-1:], b.room.MXID, want)
	rel := sent[len(sent)-1].message.RelatesTo
	if rel == nil || rel.GetReplyTo() != target || rel.IsFallingBack || rel.EventID != root || (root != "" && rel.Type != event.RelThread) || (root == "" && rel.Type != "") {
		b.t.Fatalf("unexpected reply relation: %+v", rel)
	}
	return sent[1 : len(sent)-1]
}

func nestedReplies(t *testing.T) *threadBridge {
	b := newThreadBridge(t)
	b.reply(1, 2000)
	b.reply(2, 2001)
	b.stored(b.original())
	b.wantReplies(1, 2)
	hidden := true
	for i, child := range []int64{80, 81} {
		b.inline.messages[70][i].Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: child, ReplyCount: 1}
		b.inline.anchors[child] = sidecar.ReplyThreadAnchor{ChatID: child, ParentChatID: 70, ParentMessageID: int64(i + 1)}
		b.inline.dialogs[child] = sidecar.DialogRecord{ChatID: child, ChatListHidden: &hidden, StructureKnown: true, ParentMessageID: int64Ptr(int64(i + 1)), ParentChatID: int64Ptr(70)}
		b.inline.messages[child] = []sidecar.MessageRecord{textMessage(child, 1, 2100)}
	}
	return b
}

func (b *threadBridge) wantNotice(sent []sentEvent, room id.RoomID, body string) {
	b.t.Helper()
	if len(sent) != 1 || sent[0].room != room || sent[0].message == nil || sent[0].message.MsgType != event.MsgNotice || sent[0].message.Body != body {
		b.t.Fatalf("want %q in %s, got %+v", body, room, sent)
	}
}

func TestOpenRepliesEmptyChat(t *testing.T) {
	b := nestedReplies(t)
	b.inline.messages[80] = nil
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, "There are no replies I can open for that message.")
	room, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), b.portalKeyForChat(80))
	mustNoError(t)(err)
	if room != nil {
		t.Fatal("empty chat created a portal")
	}
}

func TestOpenRepliesLoggedOut(t *testing.T) {
	b := nestedReplies(t)
	b.setLoggedIn(false)
	b.wantNotice(b.openAs(b.UserLogin.User, managementRoom, "$sent1"), managementRoom, "Your Inline account isn't connected. If it doesn't reconnect, log in again through the bridge bot.")
}

func TestOpenRepliesDuringRoomCreation(t *testing.T) {
	b := nestedReplies(t)
	b.inline.dialogs[80] = sidecar.DialogRecord{ChatID: 80}
	b.matrix.out.onCreate = func() {
		b.inline.mu.Lock()
		defer b.inline.mu.Unlock()
		b.inline.messages[80] = append(b.inline.messages[80], textMessage(80, 2, 2200))
	}
	const room id.RoomID = "!80:example.org"
	sent := b.openByReply("$sent1", "$root", "Opened the replies. Look for a separate room or invitation in Matrix.")
	if len(sent) != 2 || sent[0].room != room || sent[0].message.Body != "80/1" || sent[1].room != room || sent[1].message.Body != "80/2" {
		t.Fatalf("expected both replies in the new room, got %+v", sent)
	}
}

func TestOpenRepliesOnlySelectedChat(t *testing.T) {
	for _, name := range []string{"hidden", "ID only", "by reply", "old checkpoint", "retry delivery"} {
		t.Run(name, func(t *testing.T) {
			b := nestedReplies(t)
			if name == "old checkpoint" {
				b.rememberHistoryDelivered(80, 1)
			}
			if name == "retry delivery" {
				b.matrix.out.failRoom = "!80:example.org"
				b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, "Couldn't open the replies. Try again later.")
				b.matrix.out.failRoom = ""
			}
			if name == "ID only" {
				for _, child := range []int64{80, 81} {
					b.inline.dialogs[child] = sidecar.DialogRecord{ChatID: child}
				}
			}
			b.inline.takeCalls()
			var sent []sentEvent
			if name == "by reply" {
				sent = b.openByReply("$sent1", "$root", "Opened the replies. Look for a separate room or invitation in Matrix.")
			} else {
				sent = b.openReplies(managementRoom, "$sent1")
				if len(sent) != 2 || sent[1].room != managementRoom || !strings.Contains(sent[1].message.Body, sent[0].room.URI().MatrixToURL()) {
					t.Fatalf("want one reply and a room link, got %+v", sent)
				}
				sent = sent[:1]
			}
			var participants int
			for _, call := range b.inline.takeCalls() {
				if call == "/rpc/chat/participants" {
					participants++
				}
			}
			if participants > 2 {
				t.Errorf("got %d participant requests, want at most two", participants)
			}
			if len(sent) != 1 || sent[0].room != "!80:example.org" || sent[0].message.Body != "80/1" {
				t.Fatalf("unexpected events: %+v", sent)
			}
			saved, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), b.portalKeyForChat(80))
			mustNoError(t)(err)
			if checkpoint := saved.Metadata.(*PortalMetadata).HistoryCheckpoint; checkpoint != 1 {
				t.Fatalf("saved checkpoint %d, want 1", checkpoint)
			}
			room := sent[0].room
			if exists, err := b.hasMatrixRoom(t.Context(), 81); err != nil || exists {
				t.Fatalf("sibling room: %v, %v", exists, err)
			}
			b.stored(textMessage(80, 2, 2200))
			b.stored(textMessage(81, 2, 2201))
			if got := b.matrix.out.take(); len(got) != 1 || got[0].room != room || got[0].message.Body != "80/2" {
				t.Fatalf("live messages: %+v", got)
			}
		})
	}
}

func TestOpenRepliesExistingRoomWithoutCheckpoint(t *testing.T) {
	b := nestedReplies(t)
	key := b.portalKeyForChat(80)
	const room = "!replies:example.org"
	mustNoError(t)(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{
		PortalKey: key, MXID: room, Metadata: &PortalMetadata{},
	}))
	for n := int64(2); n <= 45; n++ {
		b.inline.messages[80] = append(b.inline.messages[80], textMessage(80, n, 2200+n))
	}

	got := b.openReplies(managementRoom, "$sent1")
	if len(got) != 21 {
		t.Fatalf("want 20 replies and a notice, got %d events", len(got))
	}
	for i, reply := range got[:20] {
		if reply.room != room || reply.message.Body != fmt.Sprintf("80/%d", i+26) {
			t.Fatalf("reply %d: %+v", i, reply)
		}
	}
	saved, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), key)
	mustNoError(t)(err)
	if checkpoint := saved.Metadata.(*PortalMetadata).HistoryCheckpoint; checkpoint != 0 {
		t.Fatalf("last page skipped 25 undelivered replies, checkpoint %d", checkpoint)
	}
}

func TestOpenRepliesAfterRestart(t *testing.T) {
	b := nestedReplies(t)
	first := b.openReplies(managementRoom, "$sent1")
	if len(first) != 2 {
		t.Fatalf("first open: %+v", first)
	}
	login := b.UserLogin
	for n := int64(2); n <= 22; n++ {
		b.inline.messages[80] = append(b.inline.messages[80], textMessage(80, n, 2200+n))
	}
	saved, err := login.Bridge.DB.Portal.GetByKey(t.Context(), b.portalKeyForChat(80))
	mustNoError(t)(err)
	if saved == nil || !saved.Metadata.(*PortalMetadata).Opened {
		t.Fatal("opened chat was not saved")
	}
	meta := &UserLoginMetadata{}
	login.Metadata = meta
	client := newInlineClient(login, meta, "")
	client.Sidecar = b.Sidecar
	b.InlineClient = client
	login.Client = client
	if !client.shouldProjectDialog(t.Context(), b.inline.dialogs[80]) || client.shouldProjectDialog(t.Context(), b.inline.dialogs[81]) {
		t.Fatal("fresh login lost the selected chat or included its sibling")
	}
	b.matrix.out.invitedRoom = ""

	got := b.openReplies(managementRoom, "$sent1")
	if b.matrix.out.invitedRoom != "" {
		t.Error("opening an existing room changed membership")
	}
	if len(got) != 22 {
		t.Fatalf("want 21 missed replies and a notice, got %d events", len(got))
	}
	for i, reply := range got[:21] {
		if reply.room != first[0].room || reply.message.Body != fmt.Sprintf("80/%d", i+2) {
			t.Fatalf("offline reply %d: %+v", i, reply)
		}
	}
	b.wantNotice(got[21:], managementRoom, first[1].message.Body)
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, first[1].message.Body)
	checkpoint, err := client.loadHistoryCheckpoint(t.Context(), 80)
	mustNoError(t)(err)
	if checkpoint != 22 {
		t.Fatalf("checkpoint after reopen: %d", checkpoint)
	}
	b.stored(textMessage(80, 23, 2300))
	b.stored(textMessage(81, 2, 2301))
	if got := b.matrix.out.take(); len(got) != 1 || got[0].room != first[0].room || got[0].message.Body != "80/23" {
		t.Fatalf("after fresh login: %+v", got)
	}
	b.inline.deleted[80] = true
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, "There are no replies I can open for that message.")
}

func TestOpenRepliesOrdinaryThread(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(1, 2000)
	b.inline.messages[7] = []sidecar.MessageRecord{b.original()}
	b.wantNotice(b.openReplies(managementRoom, "$root"), managementRoom, "Replies to that message belong in its thread: "+b.room.MXID.EventURI("$root").MatrixToURL())
	link := b.room.MXID.EventURI("$root").MatrixToURL()
	if extra := b.openByReply("$root", "", "Replies to that message belong in its thread: "+link); len(extra) != 0 {
		t.Fatalf("unexpected events: %+v", extra)
	}
	sent := b.runOpenCommand(b.UserLogin.User, b.room.MXID, "inline-open-replies extra", "$root")
	if len(sent) != 2 || sent[0].redacts != "$cmd" {
		t.Fatalf("expected redaction and notice, got %+v", sent)
	}
	b.wantNotice(sent[1:], b.room.MXID, "Reply to an Inline message with `!inline inline-open-replies`.")
	b.UserLogin.Bridge.Commands.Handle(t.Context(), managementRoom, "$cmd2", b.UserLogin.User, "inline-open-replies "+link+"?via=example.org", "")
	b.wantNotice(b.matrix.out.take(), managementRoom, "Replies to that message belong in its thread: "+link)
	b.inline.deleted[70] = true
	b.wantNotice(b.openReplies(managementRoom, "$root"), managementRoom, "There are no replies I can open for that message.")
	b.wantNoThreadRoom()
}

func TestOpenRepliesExistingThreadWithHiddenParent(t *testing.T) {
	b := newThreadBridge(t)
	b.reply(1, 2000)
	b.stored(b.original())
	b.wantReplies(1)
	b.inline.messages[7] = []sidecar.MessageRecord{b.original()}
	hidden := true
	dialog := b.inline.dialogs[7]
	dialog.ChatListHidden = &hidden
	b.inline.dialogs[7] = dialog
	b.rememberDialog(dialog)
	b.wantNotice(b.openReplies(managementRoom, "$root"), managementRoom, "Replies to that message belong in its thread: "+b.room.MXID.EventURI("$root").MatrixToURL())
	b.wantNoThreadRoom()
}

func TestOpenRepliesParticipantsRefused(t *testing.T) {
	b := nestedReplies(t)
	b.inline.refuseParticipants = 80
	b.openByReply("$sent1", "$root", noReplies)
	mustNoError(t)(b.UserLogin.Bridge.DB.Message.DeleteAllParts(t.Context(), b.room.Receiver, makeMessageID(7, 11)))
	b.openByReply("$sent1", "", noReplies)
	b.stored(textMessage(80, 2, 2200))
	saved, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), b.portalKeyForChat(80))
	mustNoError(t)(err)
	if saved != nil && (saved.MXID != "" || saved.Metadata.(*PortalMetadata).Opened) {
		t.Fatalf("after refused participants and live reply: room=%q opened=%v", saved.MXID, saved.Metadata.(*PortalMetadata).Opened)
	}
}

func TestOpenRepliesRefused(t *testing.T) {
	t.Run("room creation failed", func(t *testing.T) {
		b := nestedReplies(t)
		b.matrix.out.createErr = errors.New("unavailable")
		b.openByReply("$sent1", "$root", "Couldn't open the replies. Try again later.")
		saved, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), b.portalKeyForChat(80))
		mustNoError(t)(err)
		if saved != nil && saved.Metadata.(*PortalMetadata).Opened {
			t.Fatal("failed room creation saved the choice to open replies")
		}
	})
	b := nestedReplies(t)
	const missing = "There are no replies I can open for that message."
	b.inline.takeCalls()
	for _, membership := range []event.Membership{event.MembershipJoin, event.MembershipInvite, ""} {
		t.Run("private room "+string(membership), func(t *testing.T) {
			b := nestedReplies(t)
			b.matrix.guest = membership
			if membership == "" {
				b.matrix.membersErr = errors.New("unavailable")
			}
			b.inline.takeCalls()
			b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, "Send this in your management room, with nobody there but you and the bridge bot.")
			if calls := b.inline.takeCalls(); len(calls) > 0 {
				t.Fatalf("Inline calls: %v", calls)
			}
		})
	}
	key := b.portalKeyForChat(80)
	db := b.UserLogin.Bridge.DB
	b.inline.refuseChat = 80
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, missing)
	refused, err := db.Portal.GetByKey(t.Context(), key)
	mustNoError(t)(err)
	if refused != nil {
		t.Fatal("refused history lookup created a portal")
	}
	_, err = b.UserLogin.Bridge.GetPortalByKey(t.Context(), key)
	mustNoError(t)(err)
	before, err := db.Portal.GetByKey(t.Context(), key)
	mustNoError(t)(err)
	b.inline.refuseChat = 0
	b.inline.takeCalls()
	const usage = "Reply to an Inline message with `!inline inline-open-replies`."
	const unavailable = "That message isn't bridged to your Inline account."
	const hint = " Reply to a bridged message in a chat your Inline account can access."
	check := func(user *bridgev2.User, room id.RoomID, command string, target id.EventID, want string) {
		t.Helper()
		sent := b.runOpenCommand(user, room, command, target)
		if len(sent) != 2 || sent[0].redacts != "$cmd" || sent[0].room != room {
			t.Fatalf("expected redaction and notice, got %+v", sent)
		}
		b.wantNotice(sent[1:], room, want)
	}
	user := b.UserLogin.User
	check(user, b.room.MXID, "inline-open-replies", "", usage)
	check(user, b.room.MXID, "inline-open-replies", "$unknown", unavailable+hint)
	check(user, managementRoom, "doin "+string(b.room.MXID)+" inline-open-replies", "$sent1", usage)
	link := b.room.MXID.EventURI("$sent1").MatrixToURL()
	const elsewhere = "!elsewhere:example.org"
	b.wantNotice(b.runOpenCommand(user, elsewhere, "doin "+string(managementRoom)+" inline-open-replies "+link, ""), elsewhere, "Send this in your management room, with nobody there but you and the bridge bot.")
	br := b.UserLogin.Bridge
	must := mustNoError(t)
	guest, err := br.GetUserByMXID(t.Context(), "@other:example.org")
	must(err)
	const noLogin = "You aren't logged in to Inline. Log in through the bridge bot first."
	b.wantNotice(b.openAs(guest, managementRoom, "$sent1"), managementRoom, noLogin)
	check(guest, b.room.MXID, "inline-open-replies", "$sent1", noLogin)
	must(br.DB.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "43", UserMXID: "@other:example.org", Metadata: &UserLoginMetadata{}}))
	other, err := br.GetExistingUserLoginByID(t.Context(), "43")
	must(err)
	t.Cleanup(other.BridgeState.Destroy)
	other.Client.(*InlineClient).setLoggedIn(true)
	check(other.User, b.room.MXID, "inline-open-replies", "$sent1", unavailable+hint)
	b.wantNotice(b.openAs(other.User, managementRoom, "$sent1"), managementRoom, unavailable)
	if calls := b.inline.takeCalls(); len(calls) > 0 {
		t.Fatalf("unexpected Inline lookup: %v", calls)
	}
	b.inline.messages[7] = []sidecar.MessageRecord{textMessage(7, 11, 100)}
	b.wantNotice(b.openReplies(managementRoom, "$root"), managementRoom, missing)
	b.inline.deleted[70] = true
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, missing)
	delete(b.inline.deleted, 70)
	b.dmOnly = true
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, missing)
	after, err := db.Portal.GetByKey(t.Context(), key)
	must(err)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("refused open changed portal: before=%+v after=%+v", before, after)
	}
}

func TestOpenRepliesIdentityRetry(t *testing.T) {
	b := nestedReplies(t)
	b.openReplies(managementRoom, "$sent1")
	b.dialogs = map[int64]sidecar.DialogRecord{80: b.inline.dialogs[80]}
	b.retryIdentityProjection(t.Context())
	if b.identityRetryCursor != 80 {
		t.Fatal("skipped opened hidden room")
	}
}

func TestReadsAcrossOpenRepliesCommand(t *testing.T) {
	b := newThreadBridge(t)
	ctx := t.Context()
	scope, _, err := b.readScopeForChat(ctx, 7)
	mustNoError(t)(err)
	messages := b.room.Bridge.DB.Message
	mustNoError(t)(messages.Insert(ctx, &database.Message{ID: makeMessageID(7, 12), Room: scope.key, SenderID: "7", MXID: "$next", Timestamp: time.Unix(101, 0), Metadata: &MessageMetadata{}}))
	bot := b.matrix.out.GetMXID()
	timeline := []*event.Event{
		{ID: "$root", Type: event.EventEncrypted},
		{ID: "$command", Type: event.EventEncrypted, Sender: b.UserLogin.UserMXID, Unsigned: event.Unsigned{RedactedBecause: &event.Event{Type: event.EventRedaction, Sender: bot}}},
		{ID: "$notice", Type: event.EventEncrypted, Sender: bot},
		{ID: "$next", Type: event.EventEncrypted},
	}
	prefix, err := verifiedReadPrefix(ctx, timeline, scope, 12, messages.GetPartByMXID)
	if err != nil || prefix != "$next" {
		t.Errorf("read prefix = %s, %v; want $next", prefix, err)
	}
	readTo, safe, err := verifiedSourceReadReceipt(ctx, timeline, scope, "$next", 12, messages.GetPartByMXID)
	if err != nil || !safe || readTo != 12 {
		t.Errorf("source receipt = %d, %v, %v; want 12, true, nil", readTo, safe, err)
	}
}

func TestOpenRepliesRefusesSharedPortal(t *testing.T) {
	for _, membership := range []event.Membership{event.MembershipJoin, event.MembershipInvite} {
		b := nestedReplies(t)
		b.matrix.guest = membership
		b.inline.takeCalls()
		sent := b.runOpenCommand(b.UserLogin.User, b.room.MXID, "inline-open-replies", "$sent1")
		if len(sent) != 2 || sent[0].redacts != "$cmd" {
			t.Fatalf("expected redaction and notice, got %+v", sent)
		}
		b.wantNotice(sent[1:], b.room.MXID, privateRoomHint)
		if calls := b.inline.takeCalls(); len(calls) != 0 {
			t.Fatalf("shared portal reached Inline: %v", calls)
		}
	}
}

func TestOpenRepliesDoesNotRejoinRoomAfterLeave(t *testing.T) {
	b := nestedReplies(t)
	key := b.portalKeyForChat(80)
	b.matrix.leftRoom = "!left:example.org"
	mustNoError(t)(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: key, MXID: b.matrix.leftRoom, Metadata: &PortalMetadata{}}))
	b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, noReplies)
	saved, err := b.UserLogin.Bridge.DB.Portal.GetByKey(t.Context(), key)
	mustNoError(t)(err)
	if saved.Metadata.(*PortalMetadata).Opened || b.matrix.out.invitedRoom == b.matrix.leftRoom {
		t.Fatal("opening replies rejoined a left room")
	}
}

func (b *threadBridge) commandMembers(mxid id.UserID) {
	br := b.UserLogin.Bridge
	b.matrix.out.commandSender = mxid
	b.matrix.members = map[id.UserID]*event.MemberEventContent{
		mxid:             {Membership: event.MembershipJoin},
		br.Bot.GetMXID(): {Membership: event.MembershipJoin},
	}
	if b.matrix.guest != "" {
		b.matrix.members["@guest:example.org"] = &event.MemberEventContent{Membership: b.matrix.guest}
	}
}

func TestHiddenRepliesStopAfterLeavingOpenedRoom(t *testing.T) {
	b := nestedReplies(t)
	first := b.openReplies(managementRoom, "$sent1")
	if len(first) != 2 {
		t.Fatalf("open: %+v", first)
	}
	b.matrix.leftRoom = first[0].room
	b.matrix.out.invitedRoom = ""
	b.stored(textMessage(80, 2, 2200))
	if sent := b.matrix.out.take(); len(sent) != 0 || b.matrix.out.invitedRoom != "" || b.shouldProjectDialog(t.Context(), b.inline.dialogs[80]) {
		t.Fatalf("continued opened-room sync after leaving: %d messages, invite %s", len(sent), b.matrix.out.invitedRoom)
	}
}

func TestOpenRepliesNeedsMatchingChildAndParent(t *testing.T) {
	for _, anchor := range []sidecar.ReplyThreadAnchor{
		{ChatID: 81, ParentChatID: 70, ParentMessageID: 1},
		{ChatID: 80, ParentChatID: 71, ParentMessageID: 1},
		{ChatID: 80, ParentChatID: 70, ParentMessageID: 2},
		{},
	} {
		b := nestedReplies(t)
		if anchor.ChatID == 0 {
			delete(b.inline.anchors, 80)
		} else {
			b.inline.anchors[80] = anchor
		}
		b.wantNotice(b.openReplies(managementRoom, "$sent1"), managementRoom, noReplies)
		if exists, err := b.hasMatrixRoom(t.Context(), 80); err != nil || exists {
			t.Fatalf("opened a room for mismatched anchor %+v", anchor)
		}
	}
}

func TestOpenRepliesWithholdsLinkWhenAudienceChanges(t *testing.T) {
	b := nestedReplies(t)
	b.matrix.out.onCreate = func() {
		b.matrix.guest = event.MembershipInvite
		b.commandMembers(b.UserLogin.UserMXID)
	}
	sent := b.openReplies(managementRoom, "$sent1")
	if len(sent) != 2 || sent[0].room != "!80:example.org" {
		t.Fatalf("expected a reply in the newly opened room and a notice, got %+v", sent)
	}
	b.wantNotice(sent[1:], managementRoom, "I couldn't verify that this room is still private, so I withheld the result.")
}

func TestUnlistedReplyRoomRetriesReactionAfterMembershipError(t *testing.T) {
	testReplyRoomReactionRetry(t, 80)
}

func TestUnlistedReplyRoomRetriesNestedReactionAfterMembershipError(t *testing.T) {
	testReplyRoomReactionRetry(t, 90)
}

func testReplyRoomReactionRetry(t *testing.T, chatID int64) {
	t.Helper()
	b := nestedReplies(t)
	b.inline.dialogs[80] = sidecar.DialogRecord{ChatID: 80}
	opened := b.openReplies(managementRoom, "$sent1")
	if len(opened) != 2 {
		t.Fatalf("open: %+v", opened)
	}
	if chatID != 80 {
		b.inline.anchors[chatID] = sidecar.ReplyThreadAnchor{ChatID: chatID, ParentChatID: 80, ParentMessageID: 1}
		b.inline.messages[chatID] = []sidecar.MessageRecord{textMessage(chatID, 1, 2200)}
		root := b.inline.messages[80][0]
		root.Metadata.ReplyThread = &sidecar.MessageReplyThreadRecord{ChatID: chatID, ReplyCount: 1}
		b.stored(root)
		if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].room != opened[0].room {
			t.Fatalf("nested reply: %+v", sent)
		}
	}
	b.storeNamespace, b.sidecarEventGeneration = "fixture", "test"
	b.Sidecar = b.Sidecar.WithSessionNamespace("fixture")
	seq := uint64(1)
	reaction := &sidecar.EventEnvelope{
		SessionNamespace: "fixture", Generation: "test", Reliability: sidecar.EventLossless, Sequence: &seq,
		Event: sidecar.ClientEvent{Type: "ReactionChanged", ReactionChanged: &sidecar.ReactionChangedEvent{ChatID: chatID, MessageID: 1, UserID: 7, Reaction: "👍"}},
	}
	b.matrix.membersErr = errors.New("membership unavailable")
	err := b.handleSequencedSidecarEvent(t.Context(), reaction)
	if sent := b.matrix.out.take(); !errors.Is(err, b.matrix.membersErr) || b.inline.ack.Load() != 0 || len(sent) != 0 {
		t.Fatalf("membership failure: err=%v ack=%d sent=%d", err, b.inline.ack.Load(), len(sent))
	}
	b.matrix.membersErr = nil
	mustNoError(t)(b.handleSequencedSidecarEvent(t.Context(), reaction))
	if sent := b.matrix.out.take(); b.inline.ack.Load() != 1 || len(sent) != 1 || sent[0].kind != event.EventReaction || sent[0].room != opened[0].room {
		t.Fatalf("retry: ack=%d events=%+v", b.inline.ack.Load(), sent)
	}
}

// Inline has no chat list entry for a thread this account never opened, so the
// saved room is all there is to go by.
func TestUnlistedReplyRoomFollowsLeavingAndDMOnly(t *testing.T) {
	for _, tc := range []struct {
		name                                      string
		left, dmOnly, bare, renamed, listed, sync bool
		want                                      int
	}{
		{name: "joined", want: 1},
		{name: "left", left: true},
		{name: "dm_only", dmOnly: true},
		{name: "left bare", left: true, bare: true},
		{name: "left bare sync", left: true, bare: true, sync: true},
		{name: "left renamed", left: true, renamed: true},
		{name: "left listed", left: true, listed: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := nestedReplies(t)
			if tc.listed {
				b.inline.dialogs[80] = sidecar.DialogRecord{ChatID: 80, StructureKnown: true, Archived: boolPtr(false), Pinned: boolPtr(false)}
			} else if tc.bare || tc.renamed {
				b.inline.dialogs[80] = sidecar.DialogRecord{ChatID: 80, StructureKnown: tc.renamed}
			} else {
				delete(b.inline.dialogs, 80)
			}
			opened := b.openReplies(managementRoom, "$sent1")
			if len(opened) != 2 {
				t.Fatalf("open: %+v", opened)
			}
			if tc.left {
				b.matrix.leftRoom = opened[0].room
			}
			b.dmOnly = tc.dmOnly
			b.matrix.out.invitedRoom = ""
			reply := textMessage(80, 2, 2200)
			if tc.sync {
				b.inline.messages[80] = append(b.inline.messages[80], reply)
				b.inline.dialogs[80] = sidecar.DialogRecord{ChatID: 80, LastMessageID: int64Ptr(2)}
				mustNoError(t)(b.syncDialogs(t.Context(), true))
			} else {
				b.stored(reply)
			}
			if sent := b.matrix.out.take(); len(sent) != tc.want || (tc.want == 0 && b.matrix.out.invitedRoom != "") {
				t.Fatalf("sent %d messages, want %d; invited to %q", len(sent), tc.want, b.matrix.out.invitedRoom)
			}
			if dialog, ok := b.inline.dialogs[80]; ok && b.shouldProjectDialog(t.Context(), dialog) != (tc.want != 0) {
				t.Fatal("dialog projection disagrees with expected delivery")
			}
			// What is already in Matrix still follows Inline's deletions.
			if skip, err := b.skipHiddenChatRemoval(t.Context(), 80, "MessagesDeleted"); err != nil || skip {
				t.Fatalf("deletion skipped=%t, %v", skip, err)
			}
		})
	}
}

func TestOrdinaryRoomBeforeDialogArrives(t *testing.T) {
	b := newThreadBridge(t)
	b.matrix.leftRoom = b.room.MXID
	b.forgetDialog(7)
	b.inline.dialogs[7] = sidecar.DialogRecord{ChatID: 7}
	b.stored(textMessage(7, 12, 2000))
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].message.Body != "7/12" {
		t.Fatalf("expected message before the dialog arrived, got %+v", sent)
	}
}
