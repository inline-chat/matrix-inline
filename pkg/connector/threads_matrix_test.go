package connector

import (
	"context"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func (m *threadMatrix) GetMemberInfo(_ context.Context, room id.RoomID, user id.UserID) (*event.MemberEventContent, error) {
	if m.leftRoom == room {
		return &event.MemberEventContent{Membership: event.MembershipLeave}, nil
	}
	return m.members[user], m.membersErr
}

// These go through mautrix the way a homeserver's events do, so they also cover
// how it finds the thread a message belongs to.
func TestMatrixEventsReachTheRightInlineChat(t *testing.T) {
	b := newThreadBridge(t)
	b.enableMatrixEvents(t)
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71) // $sent1

	plainReply := func(to id.EventID) *event.RelatesTo { return (&event.RelatesTo{}).SetReplyTo(to) }
	quoteInThread := (&event.RelatesTo{}).SetThread("$root", "$sent1")
	quoteInThread.IsFallingBack = false
	for _, test := range []struct {
		name   string
		relate *event.RelatesTo
		chat   int64
		quotes int64
	}{
		{"plain message", nil, 7, 0},
		{"reply in the chat", plainReply("$root"), 7, 11},
		{"message in the thread", (&event.RelatesTo{}).SetThread("$root", "$sent1"), 70, 0},
		{"quote in the thread", quoteInThread, 70, 71},
		{"reply from an app without threads", plainReply("$sent1"), 70, 71},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := len(b.inline.sends)
			eventID := id.EventID("$" + test.name)
			result := b.queueMatrixMessage(t, eventID, test.name, test.relate)
			if !result.Success || result.Error != nil {
				t.Fatalf("handling failed: %+v (%+v)", result, b.matrix.recordedStatuses())
			}
			if len(b.inline.sends) != before+1 {
				t.Fatalf("%d messages sent, want 1", len(b.inline.sends)-before)
			}
			sent := b.inline.sends[before]
			if peer := mustConnectorJSON(t, sent.Peer); string(peer) != string(mustConnectorJSON(t, sidecar.ChatPeer(test.chat))) {
				t.Fatalf("sent to %s, want chat %d", peer, test.chat)
			}
			if quoted := sent.ReplyToMessageID; (quoted == nil) != (test.quotes == 0) || (quoted != nil && *quoted != test.quotes) {
				t.Fatalf("quotes %v, want %d", quoted, test.quotes)
			}
			row, err := b.UserLogin.Bridge.DB.Message.GetPartByMXID(t.Context(), eventID)
			if err != nil || row == nil {
				t.Fatalf("not saved: %v", err)
			}
			wantRoot := ""
			if test.chat == 70 {
				wantRoot = "7/11"
			}
			if chatID, _, _ := parseMessageID(row.ID); chatID != test.chat || string(row.ThreadRoot) != wantRoot {
				t.Fatalf("saved as %s in thread %q, want chat %d in thread %q", row.ID, row.ThreadRoot, test.chat, wantRoot)
			}
		})
	}
}

var _ bridgev2.MatrixConnector = (*threadMatrix)(nil)

func (b *threadBridge) enableMatrixEvents(t *testing.T) {
	t.Helper()
	b.setLoggedIn(true)
	b.UserLogin.Bridge.Config.CommandPrefix = "!inline"
	b.UserLogin.Bridge.Config.Permissions = bridgeconfig.PermissionConfig{"*": &bridgeconfig.PermissionLevelUser}
	user, err := b.UserLogin.Bridge.GetUserByMXID(t.Context(), "@test:example.org")
	if err != nil {
		t.Fatal(err)
	}
	user.Permissions = bridgeconfig.PermissionLevelUser
}

func (b *threadBridge) queueMatrixMessage(t *testing.T, eventID id.EventID, body string, relate *event.RelatesTo) bridgev2.EventHandlingResult {
	return b.UserLogin.Bridge.QueueMatrixEvent(t.Context(), &event.Event{
		ID: eventID, Type: event.EventMessage, Sender: "@test:example.org", RoomID: "!room:example.org",
		Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: body, RelatesTo: relate}},
	})
}
