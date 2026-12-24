package connector

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const ackLink = "https://matrix.to/#/!room:example.org/"

func (b *threadBridge) ackCommand() *commands.Event {
	b.loggedIn = true
	b.inline.acks = make(map[sidecar.MessageAcksRequest]sidecar.MessageAcksResult)
	user := b.UserLogin.User
	user.ManagementRoom = "!private:example.org"
	b.matrix.members = map[id.UserID]*event.MemberEventContent{
		user.MXID:                      {Membership: event.MembershipJoin},
		b.matrix.BotIntent().GetMXID(): {Membership: event.MembershipJoin},
	}
	return &commands.Event{User: user, Bridge: b.UserLogin.Bridge, Bot: b.matrix.BotIntent(), Ctx: b.t.Context(), RoomID: user.ManagementRoom, OrigRoomID: user.ManagementRoom}
}

func (b *threadBridge) checkAck(ce *commands.Event, want string, args ...string) {
	b.t.Helper()
	ce.Args = args
	fnInlineAck(ce)
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].room != ce.OrigRoomID || sent[0].message == nil {
		b.t.Fatalf("reply to %v = %+v", args, sent)
	}
	if got := sent[0].message.Body; got != want {
		b.t.Fatalf("reply to %v = %q, want %q", args, got, want)
	}
}

func TestInlineAckThreadTargets(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	first := sidecar.MessageAcksRequest{ChatID: 70, MessageID: 11}
	second := sidecar.MessageAcksRequest{ChatID: 80, MessageID: 11}
	earlier := sidecar.MessageAcksRequest{ChatID: 70, MessageID: 10}
	for event, target := range map[id.EventID]sidecar.MessageAcksRequest{"$first": first, "$second": second, "$earlier": earlier} {
		root := makeMessageID(7, 11)
		if target == second {
			root = makeMessageID(7, 12)
		}
		mustNoError(t)(ce.Bridge.DB.Message.Insert(t.Context(), &database.Message{
			Room: b.room.PortalKey, ID: makeMessageID(target.ChatID, target.MessageID),
			MXID: event, SenderID: "7", ThreadRoot: root,
			Timestamp: time.Unix(200, 0), Metadata: &MessageMetadata{},
		}))
	}
	b.inline.acks[first] = sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 91, Revision: 18}}, Users: []sidecar.UserRecord{{UserID: 91, FirstName: stringPtr("**Ana**"), LastName: stringPtr("Diaz")}}}
	b.inline.acks[second] = sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 92, Revision: 8}}}
	b.checkAck(ce, "Ack by **Ana** Diaz.", ackLink+"$first")
	b.checkAck(ce, "Ack by 92.", ackLink+"$second")
	if calls := b.inline.takeCalls(); !reflect.DeepEqual(calls, []string{"/rpc/message/acks", "/rpc/message/acks"}) {
		t.Fatalf("listing called %v", calls)
	}
	b.checkAck(ce, "You acked this message.", ackLink+"$first", "set")
	if calls := b.inline.takeCalls(); !reflect.DeepEqual(calls, []string{"/rpc/message/acks", "/rpc/message/acknowledge"}) {
		t.Fatalf("set called %v", calls)
	}
	b.checkAck(ce, "You already acked this message.", ackLink+"$first", "set")
	b.checkAck(ce, "You acked this message.", ackLink+"$second", "set")
	b.checkAck(ce, "Nobody has acked this message.", ackLink+"$earlier")
	b.checkAck(ce, "You acked this message.", ackLink+"$earlier", "set")
	b.checkAck(ce, "Ack by **Ana** Diaz and you.", ackLink+"$first")
	b.checkAck(ce, "Your ack is cleared.", ackLink+"$first", "clear")
	b.checkAck(ce, "You haven't acked this message.", ackLink+"$first", "clear")
	b.inline.acks[first].Users[0] = sidecar.UserRecord{UserID: 91, FirstName: stringPtr(" YoU ")}
	b.checkAck(ce, "Ack by 91.", ackLink+"$first")
	b.checkAck(ce, "Ack by you.", "matrix:roomid/room:example.org/e/earlier")
	b.checkAck(ce, "Ack by 92 and you.", ackLink+"$second")
	b.checkAck(ce, "You acked this message.", ackLink+"$first", "set")
	b.inline.mu.Lock()
	defer b.inline.mu.Unlock()
	want := []sidecar.AcknowledgeMessageRequest{
		{MessageAcksRequest: first}, {MessageAcksRequest: second}, {MessageAcksRequest: earlier},
		{MessageAcksRequest: first, Clear: true, ExpectedRevision: 1}, {MessageAcksRequest: first, ExpectedRevision: 2},
	}
	if !reflect.DeepEqual(b.inline.ackWrites, want) {
		t.Fatalf("writes = %+v", b.inline.ackWrites)
	}
}

func TestInlineAckStaleWritesAndLostAccess(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	target := sidecar.MessageAcksRequest{ChatID: 7, MessageID: 11}
	b.inline.staleAck = true
	b.checkAck(ce, "This changed in Inline in the meantime. Try again.", ackLink+"$root", "set")
	b.inline.mu.Lock()
	b.inline.acks[target] = sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 42, Revision: 6}}}
	b.inline.mu.Unlock()
	b.checkAck(ce, "This changed in Inline in the meantime. Try again.", ackLink+"$root", "clear")
	b.inline.mu.Lock()
	b.inline.ackError = "NotFound"
	b.inline.mu.Unlock()
	b.checkAck(ce, "That message isn't available to you in Inline.", ackLink+"$root")
}

func TestInlineAckPrivateRoomAndLogin(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	ce.OrigRoomID = b.room.MXID
	b.checkAck(ce, "Use this in your bridge management room.", ackLink+"$root")
	ce.Sudo = true
	b.checkAck(ce, "Use this in your bridge management room.", ackLink+"$root", "set")
	ce.Sudo = false
	ce.OrigRoomID = ce.RoomID
	const private = "Use this in a management room with only you and the bot."
	b.matrix.members["@guest:example.org"] = &event.MemberEventContent{Membership: event.MembershipJoin}
	b.checkAck(ce, private, ackLink+"$root")
	b.matrix.members["@guest:example.org"].Membership = event.MembershipInvite
	b.checkAck(ce, private, ackLink+"$root")
	b.matrix.members["@guest:example.org"].Membership = event.MembershipLeave
	b.checkAck(ce, "Nobody has acked this message.", ackLink+"$root")
	if calls := b.inline.takeCalls(); !reflect.DeepEqual(calls, []string{"/rpc/message/acks"}) {
		t.Fatalf("unexpected requests: %v", calls)
	}
	b.matrix.membersErr = errors.New("member lookup failed")
	b.checkAck(ce, private, ackLink+"$root", "set")
	b.matrix.membersErr = nil
	const unavailable = "That message isn't bridged to your Inline account."
	b.checkAck(ce, unavailable, ackLink+"$unknown")
	delete(b.matrix.members, ce.User.MXID)
	ce.User = &bridgev2.User{User: &database.User{MXID: "@other:example.org", ManagementRoom: ce.RoomID}}
	b.matrix.members[ce.User.MXID] = &event.MemberEventContent{Membership: event.MembershipJoin}
	b.checkAck(ce, unavailable, ackLink+"$root", "clear")
	if calls := b.inline.takeCalls(); len(calls) != 0 {
		t.Fatalf("unexpected requests: %v", calls)
	}
}

func TestInlineAckDisconnected(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	b.loggedIn = false
	b.inline.ackError = "AuthExpired"
	b.checkAck(ce, "Your Inline session expired. Log in to the bridge again.", ackLink+"$root")
	b.Sidecar = sidecar.NewClient("http://127.0.0.1:0")
	b.checkAck(ce, "Couldn't reach Inline. Try again.", ackLink+"$root")
}
