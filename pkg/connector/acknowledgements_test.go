package connector

import (
	"bytes"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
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
	return &commands.Event{Log: &user.Log, User: user, Bridge: b.UserLogin.Bridge, Bot: b.matrix.BotIntent(), Ctx: b.t.Context(), RoomID: user.ManagementRoom, OrigRoomID: user.ManagementRoom}
}

func (b *threadBridge) checkAck(ce *commands.Event, want string, args ...string) {
	b.t.Helper()
	ce.Args = args
	fnInlineAck(ce)
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].room != ce.OrigRoomID || sent[0].message == nil {
		b.t.Fatalf("reply to %v = %+v", args, sent)
	}
	if formatted := sent[0].message.FormattedBody; formatted != "" {
		b.t.Fatalf("reply to %v has formatted body %q", args, formatted)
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
	b.inline.acks[second] = sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 92, Revision: 8}}, Users: []sidecar.UserRecord{{UserID: 92, FirstName: stringPtr("Sam"), LastName: stringPtr("Lee")}}}
	b.checkAck(ce, "You haven't acked this message.\nAck by **Ana** Diaz.", ackLink+"$first")
	b.checkAck(ce, "You haven't acked this message.\nAck by Sam Lee.", ackLink+"$second")
	if calls := b.inline.takeCalls(); !reflect.DeepEqual(calls, []string{"/rpc/message/acks", "/rpc/message/acks"}) {
		t.Fatalf("listing called %v", calls)
	}
	b.checkAck(ce, "You acked this message.", ackLink+"$first", "set")
	if calls := b.inline.takeCalls(); !reflect.DeepEqual(calls, []string{"/rpc/message/acks", "/rpc/message/acknowledge"}) {
		t.Fatalf("set called %v", calls)
	}
	b.checkAck(ce, "You already acked this message.", ackLink+"$first", "set")
	b.checkAck(ce, "You acked this message.", ackLink+"$second", "set")
	b.checkAck(ce, "Nobody has acked this message.", ackLink+"$root")
	b.checkAck(ce, "You acked this message.", ackLink+"$earlier", "set")
	b.checkAck(ce, "Your ack is cleared.", ackLink+"$first", "clear")
	b.checkAck(ce, "You haven't acked this message.", ackLink+"$first", "clear")
	b.checkAck(ce, "You haven't acked this message.\nAck by **Ana** Diaz.", ackLink+"$first")
	b.checkAck(ce, "Nobody has acked this message.", "matrix:roomid/room:example.org/e/root")
	b.checkAck(ce, "You acked this message.\nAck by Sam Lee.", ackLink+"$second")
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
	var logs bytes.Buffer
	log := zerolog.New(&logs)
	ce.Log = &log
	b.inline.staleAck = true
	b.inline.acks[target] = sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 42, Revision: 6}}}
	b.checkAck(ce, "This changed in Inline in the meantime. Try again.", ackLink+"$root", "clear")
	if !strings.Contains(logs.String(), `"error":`) {
		t.Error("missing adapter error in log")
	}
	b.loggedIn = false
	b.inline.mu.Lock()
	b.inline.ackError = "NotFound"
	b.inline.mu.Unlock()
	b.checkAck(ce, "That message isn't available to you in Inline.", ackLink+"$root")
}

func TestInlineAckPrivateRoomAndLogin(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	ce.OrigRoomID = b.room.MXID
	b.checkAck(ce, "Reply to a message in a bridged room or use a message link in your bridge management room.", ackLink+"$root")
	ce.OrigRoomID = ce.RoomID
	const unavailable = "That message isn't bridged to your Inline account."
	b.checkAck(ce, unavailable, ackLink+"$unknown")
	br := ce.Bridge
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	user, err := br.GetUserByMXID(t.Context(), "@other:example.org")
	mustNoError(t)(err)
	user.ManagementRoom = ce.RoomID
	br.Commands.Handle(t.Context(), ce.RoomID, "$command", user, "inline-ack "+ackLink+"$root clear", "")
	if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].room != ce.RoomID || sent[0].message == nil || sent[0].message.Body != "You aren't logged in to Inline. Log in through the bridge bot first." {
		t.Fatalf("unexpected link response: %+v", sent)
	}
	const retry = "Couldn't look up that message. Try again."
	for _, tc := range []struct{ table, link string }{
		{"message", ackLink + "$root"},
		{"user_portal", ackLink + "$root"},
		{"portal", "https://matrix.to/#/!missing:example.org/$root"},
	} {
		var logs bytes.Buffer
		log := zerolog.New(&logs)
		ce.Log = &log
		_, err := br.DB.Exec(t.Context(), "ALTER TABLE "+tc.table+" RENAME TO missing_"+tc.table)
		mustNoError(t)(err)
		b.checkAck(ce, retry, tc.link)
		_, err = br.DB.Exec(t.Context(), "ALTER TABLE missing_"+tc.table+" RENAME TO "+tc.table)
		mustNoError(t)(err)
		if !strings.Contains(logs.String(), `"error":`) {
			t.Errorf("missing %s lookup error in log", tc.table)
		}
	}
	if calls := b.inline.takeCalls(); len(calls) != 0 {
		t.Fatalf("unexpected requests: %v", calls)
	}
}

func TestInlineAckLargeListFitsMatrixNotice(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	snapshot := sidecar.MessageAcksResult{Acks: []sidecar.MessageAck{{UserID: 42, Revision: 1}}}
	for uid := int64(100); uid < 600; uid++ {
		name := strings.Repeat("林", 45) + strconv.FormatInt(uid, 10)
		snapshot.Acks = append(snapshot.Acks, sidecar.MessageAck{UserID: uid, Revision: 1})
		snapshot.Users = append(snapshot.Users, sidecar.UserRecord{UserID: uid, FirstName: stringPtr(name)})
	}
	b.inline.acks[sidecar.MessageAcksRequest{ChatID: 7, MessageID: 11}] = snapshot

	ce.Args = []string{ackLink + "$root"}
	fnInlineAck(ce)
	sent := b.matrix.out.take()
	if len(sent) != 1 || sent[0].message == nil || sent[0].message.MsgType != event.MsgNotice {
		t.Fatalf("expected one notice, got %+v", sent)
	}
	msg := sent[0].message
	if size := jsonStringLen(msg.Body) + jsonStringLen(msg.FormattedBody); size > maxMatrixTextBytes {
		t.Errorf("notice uses %d encoded text bytes, limit is %d", size, maxMatrixTextBytes)
	}
	if !strings.HasPrefix(msg.Body, "You acked this message.\n") {
		t.Error("notice lost the caller's ack status line")
	}
	if !strings.HasSuffix(msg.Body, matrixTextCutOffNotice) {
		t.Error("notice is missing the cut-off notice")
	}
}

func TestReadsAcrossAckCommand(t *testing.T) {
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

func TestInlineAckReplies(t *testing.T) {
	b := newThreadBridge(t)
	ce := b.ackCommand()
	b.reply(71, 2000)
	b.stored(b.original())
	b.wantReplies(71)
	br := ce.Bridge
	br.Config.CommandPrefix = defaultCommandPrefix
	br.Commands = commands.NewProcessor(br)
	registerInlineCommands(br)
	user := ce.User
	room := b.room.MXID
	run := func(command string, target id.EventID, notice string) *event.RelatesTo {
		t.Helper()
		br.Commands.Handle(t.Context(), room, "$command", user, command, target)
		sent := b.matrix.out.take()
		if len(sent) != 2 || sent[0].redacts != "$command" || sent[0].room != room || sent[1].room != room || sent[1].message == nil || sent[1].message.MsgType != event.MsgNotice {
			t.Fatalf("got %+v, want command redaction and one room notice", sent)
		}
		if got := sent[1].message.Body; got != notice {
			t.Fatalf("notice = %q, want %q", got, notice)
		}
		return sent[1].message.RelatesTo
	}
	main := run("inline-ack", "$root", "Nobody has acked this message.")
	if main == nil || main.GetReplyTo() != "$root" || main.Type != "" || main.IsFallingBack {
		t.Fatalf("main chat reply = %+v", main)
	}
	rel := run("inline-ack set", "$sent1", "You acked this message.")
	if rel == nil || rel.GetReplyTo() != "$sent1" || rel.Type != event.RelThread || rel.EventID != "$root" || rel.IsFallingBack {
		t.Fatalf("thread reply = %+v", rel)
	}
	run("inline-ack clear", "$sent1", "Your ack is cleared.")
	thread := sidecar.MessageAcksRequest{ChatID: 70, MessageID: 71}
	want := []sidecar.AcknowledgeMessageRequest{
		{MessageAcksRequest: thread},
		{MessageAcksRequest: thread, Clear: true, ExpectedRevision: 1},
	}
	if !reflect.DeepEqual(b.inline.ackWrites, want) {
		t.Fatalf("writes = %+v, want %+v", b.inline.ackWrites, want)
	}
	b.inline.takeCalls()
	run("inline-ack", "", "Reply to an Inline message with `!inline inline-ack [set|clear]`.")
	const unavailable = "That message isn't bridged to your Inline account. Reply to a bridged message in a chat your Inline account can access."
	run("inline-ack", "$unknown", unavailable)
	admin := user.Permissions.Admin
	user.Permissions.Admin = true
	room = user.ManagementRoom
	run("doin "+string(b.room.MXID)+" inline-ack set", "$root", "Reply to an Inline message with `!inline inline-ack [set|clear]`.")
	user.Permissions.Admin = admin
	room = b.room.MXID
	other, err := br.GetUserByMXID(t.Context(), "@other:example.org")
	mustNoError(t)(err)
	user = other
	run("inline-ack set", "$root", "You aren't logged in to Inline. Log in through the bridge bot first.")
	mustNoError(t)(br.DB.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "43", UserMXID: other.MXID, Metadata: &UserLoginMetadata{}}))
	login, err := br.GetExistingUserLoginByID(t.Context(), "43")
	mustNoError(t)(err)
	t.Cleanup(login.BridgeState.Destroy)
	run("inline-ack set", "$root", unavailable)
	if calls := b.inline.takeCalls(); len(calls) != 0 {
		t.Fatalf("unexpected requests: %v", calls)
	}
}
