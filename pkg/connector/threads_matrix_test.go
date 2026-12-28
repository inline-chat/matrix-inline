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
	return b.queueMatrixEvent(t, eventID, event.EventMessage, &event.MessageEventContent{
		MsgType: event.MsgText, Body: body, RelatesTo: relate,
	})
}

func (b *threadBridge) queueMatrixEvent(t *testing.T, eventID id.EventID, kind event.Type, content any) bridgev2.EventHandlingResult {
	return b.UserLogin.Bridge.QueueMatrixEvent(t.Context(), &event.Event{
		ID: eventID, Type: kind, Sender: "@test:example.org", RoomID: b.room.MXID,
		Content: event.Content{Parsed: content},
	})
}

func TestMatrixReactionsCanBeRemovedIndividually(t *testing.T) {
	b := newThreadBridge(t)
	b.enableMatrixEvents(t)
	queue := func(eventID id.EventID, kind event.Type, content any) {
		t.Helper()
		result := b.queueMatrixEvent(t, eventID, kind, content)
		if !result.Success || result.Error != nil {
			t.Fatalf("handling %s failed: %+v", eventID, result)
		}
	}
	reactions := []struct {
		id    id.EventID
		emoji string
	}{{"$up", "👍"}, {"$down", "👎"}}
	for _, reaction := range reactions {
		queue(reaction.id, event.EventReaction, &event.ReactionEventContent{
			RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: "$root", Key: reaction.emoji},
		})
	}
	for _, sent := range b.matrix.out.take() {
		if sent.kind == event.EventRedaction {
			t.Errorf("second reaction redacted %s", sent.redacts)
		}
	}
	if got := b.inline.reacts; len(got) != len(reactions) {
		t.Fatalf("Inline requests = %+v, want two additions", got)
	}
	for i, reaction := range reactions {
		row, err := b.UserLogin.Bridge.DB.Reaction.GetByMXID(t.Context(), reaction.id)
		if err != nil || row == nil || string(row.EmojiID) != reaction.emoji {
			t.Errorf("stored reaction for %s = %+v, %v, want %s", reaction.id, row, err, reaction.emoji)
		}
		got := b.inline.reacts[i]
		if got.ChatID != 7 || got.MessageID != 11 || got.Remove || got.Reaction != reaction.emoji {
			t.Errorf("Inline request = %+v, want %s added to 7/11", got, reaction.emoji)
		}
	}
	queue("$remove", event.EventRedaction, &event.RedactionEventContent{Redacts: "$up"})
	if got := b.inline.reacts; len(got) != 3 || got[2].ChatID != 7 || got[2].MessageID != 11 || !got[2].Remove || got[2].Reaction != "👍" {
		t.Fatalf("Inline requests = %+v, want only 👍 removed", got)
	}
}
