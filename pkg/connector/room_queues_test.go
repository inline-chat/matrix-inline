package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

func roomProcessor(t *testing.T, b *threadBridge, async bool) (*matrix.Connector, *appservice.EventProcessor) {
	t.Helper()
	b.enableMatrixEvents(t)
	br := b.UserLogin.Bridge
	br.Commands = commands.NewProcessor(br)
	cfg := &bridgeconfig.Config{}
	cfg.Bridge.Permissions = br.Config.Permissions
	cfg.AppService.Bot.Username = "bot"
	cfg.AppService.UsernameTemplate = "inline_{{.}}"
	cfg.AppService.AsyncTransactions = async
	cfg.Homeserver.Domain = "example.org"
	mx := matrix.NewConnector(cfg)
	br.Matrix = mx
	mx.Init(br)
	handlers := mx.EventProcessor
	new(InlineConnector).Init(br)
	br.Matrix = b.matrix
	return mx, handlers
}

func roomMessage(room id.RoomID, body string) *event.Event {
	return &event.Event{ID: id.EventID("$" + body), Type: event.EventMessage, RoomID: room, Sender: "@test:example.org",
		Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: body}}}
}

func TestMatrixRoomQueuesIndependent(t *testing.T) {
	b := newThreadBridge(t)
	mustNoError(t)(b.UserLogin.Bridge.DB.Portal.Insert(t.Context(), &database.Portal{
		PortalKey: b.portalKeyForChat(8), MXID: "!other:example.org", Metadata: &PortalMetadata{},
	}))
	mx, handlers := roomProcessor(t, b, false)
	done := make(chan id.EventID, 4)
	handlers.On(event.EventMessage, func(_ context.Context, e *event.Event) { done <- e.ID })
	var first atomic.Bool
	held, release := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/rpc/send" && !first.Swap(true) {
			close(held)
			select {
			case <-release:
			case <-time.After(5 * time.Second):
				t.Error("send never released")
			}
		}
		b.inline.ServeHTTP(w, r)
	}))
	defer server.Close()
	b.Sidecar = sidecar.NewClient(server.URL)
	mx.EventProcessor.Start(t.Context())
	defer mx.EventProcessor.Stop()
	mx.AS.Events <- roomMessage("!room:example.org", "first")
	select {
	case <-held:
	case <-time.After(3 * time.Second):
		t.Fatal("first send never reached Inline")
	}
	mx.AS.Events <- roomMessage("!room:example.org", "second")
	edit := roomMessage("!room:example.org", "edited")
	edit.Content.AsMessage().SetEdit("$second")
	mx.AS.Events <- edit
	mx.AS.Events <- roomMessage("!other:example.org", "other")
	select {
	case got := <-done:
		if got != "$other" {
			t.Errorf("completed %s while first send held", got)
		}
	case <-time.After(3 * time.Second):
		close(release)
		t.Fatal("second room blocked behind first send")
	}
	close(release)
	for _, want := range []id.EventID{"$first", "$second", "$edited"} {
		wantHandled(t, done, want)
	}
	if sends := b.inline.sends; len(sends) != 3 || sends[0].Text != "other" || sends[1].Text != "first" || sends[2].Text != "second" {
		t.Fatalf("unexpected sends: %+v", sends)
	}
	if edits := b.inline.edits; len(edits) != 1 || edits[0].MessageID != 503 || edits[0].Text != "edited" {
		t.Fatalf("unexpected edits: %+v", edits)
	}
}

func wantHandled(t *testing.T, done <-chan id.EventID, want id.EventID) {
	t.Helper()
	select {
	case got := <-done:
		if got != want {
			t.Fatalf("handled %s, want %s", got, want)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for %s", want)
	}
}

func TestMatrixRoomQueuesTypes(t *testing.T) {
	t.Run("Async", func(t *testing.T) {
		mx, original := roomProcessor(t, newThreadBridge(t), true)
		if mx.EventProcessor != original {
			t.Fatal("replaced async processor")
		}
	})
	t.Run("Sync", func(t *testing.T) {
		mx, original := roomProcessor(t, newThreadBridge(t), false)
		handlers := func(ep *appservice.EventProcessor) reflect.Value {
			return reflect.ValueOf(ep).Elem().FieldByName("handlers")
		}
		before, after := handlers(original), handlers(mx.EventProcessor)
		for _, key := range before.MapKeys() {
			if h := after.MapIndex(key); !h.IsValid() || h.Len() != 1 {
				t.Errorf("expected one forwarder for %s", key.FieldByName("Type").String())
			}
		}
	})
}

type roomCrypto struct {
	matrix.Crypto
	plainQueued chan struct{}
	plaintext   map[id.EventID]*event.Event
}

func (c roomCrypto) Decrypt(ctx context.Context, encrypted *event.Event) (*event.Event, error) {
	select {
	case <-c.plainQueued:
	case <-time.After(3 * time.Second):
		return nil, context.DeadlineExceeded
	}
	decrypted := c.plaintext[encrypted.ID]
	if decrypted == nil {
		decrypted = roomMessage(encrypted.RoomID, "secret")
	}
	decrypted.Mautrix.WasEncrypted = true
	return decrypted, nil
}

func TestMatrixRoomQueuesDecryption(t *testing.T) {
	b := newThreadBridge(t)
	mx, handlers := roomProcessor(t, b, false)
	crypto := roomCrypto{plainQueued: make(chan struct{})}
	mx.Crypto = crypto
	done := make(chan id.EventID, 2)
	handlers.On(event.EventMessage, func(_ context.Context, e *event.Event) { done <- e.ID })
	mx.EventProcessor.On(event.EventMessage, func(_ context.Context, e *event.Event) {
		if e.ID == "$plain" {
			close(crypto.plainQueued)
		}
	})
	mx.EventProcessor.Start(t.Context())
	defer mx.EventProcessor.Stop()
	encrypted := roomMessage("!room:example.org", "secret")
	encrypted.Type = event.EventEncrypted
	encrypted.Content = event.Content{Parsed: &event.EncryptedEventContent{}}
	mx.AS.Events <- encrypted
	mx.AS.Events <- roomMessage(encrypted.RoomID, "plain")
	wantHandled(t, done, "$secret")
	wantHandled(t, done, "$plain")
	if len(b.inline.sends) != 2 {
		t.Fatalf("got %d sends", len(b.inline.sends))
	}
}

func TestMatrixRoomQueuesLimits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		as := appservice.Create()
		handlers := appservice.NewEventProcessor(as)
		handlers.ExecMode = appservice.Sync
		var handled atomic.Int32
		handlers.On(event.EventMessage, func(_ context.Context, e *event.Event) {
			handled.Add(1)
			if e.ID == "$held" {
				time.Sleep(time.Hour)
			}
		})
		mx := &matrix.Connector{AS: as, EventProcessor: handlers}
		queueMatrixRooms(mx)
		accepted := make(chan struct{}, 1025)
		go func() {
			for i := range 1025 {
				msg := roomMessage("!room:example.org", "waiting")
				if i == 0 {
					msg.ID = "$held"
				} else if i == 1024 {
					msg.RoomID = "!other:example.org"
				}
				mx.EventProcessor.Dispatch(t.Context(), msg)
				accepted <- struct{}{}
			}
		}()
		synctest.Wait()
		time.Sleep(time.Hour - time.Second)
		synctest.Wait()
		if len(accepted) != 1024 || handled.Load() != 1 {
			t.Errorf("before release: accepted %d, started %d, want 1024 and 1", len(accepted), handled.Load())
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if len(accepted) != 1025 || handled.Load() != 1025 {
			t.Fatalf("after release: accepted %d, started %d, want 1025 each", len(accepted), handled.Load())
		}
	})
}

func TestMatrixRoomQueuesReleaseIdleRooms(t *testing.T) {
	mx, _ := roomProcessor(t, newThreadBridge(t), false)
	heap := func() uint64 {
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	before := heap()
	synctest.Test(t, func(t *testing.T) {
		// Use 255-byte room IDs so retaining them and their channels exceeds 8 MiB.
		for i := range 32_000 {
			room := id.RoomID(fmt.Sprintf("!%0242d:example.org", i))
			mx.EventProcessor.Dispatch(t.Context(), &event.Event{Type: event.StateServerACL, RoomID: room})
		}
		synctest.Wait()
	})
	after := heap()
	runtime.KeepAlive(mx)
	if after > before+8<<20 {
		t.Fatalf("idle rooms retained %d bytes of heap, want at most 8 MiB", after-before)
	}
}

type roomGhostMatrix struct {
	*threadMatrix
	mx *matrix.Connector
}

func (m roomGhostMatrix) ParseGhostMXID(sender id.UserID) (networkid.UserID, bool) {
	return m.mx.ParseGhostMXID(sender)
}

func TestMatrixRoomQueuesMediaLimit(t *testing.T) {
	for _, tc := range []struct {
		name              string
		kind              event.Type
		sender            id.UserID
		markerTS          float64
		discard           bool
		requireEncryption bool
	}{
		{name: event.EventMessage.Type, kind: event.EventMessage},
		{name: event.EventEncrypted.Type, kind: event.EventEncrypted},
		{name: event.EventSticker.Type, kind: event.EventSticker},
		{name: "ghost", kind: event.EventMessage, sender: "@inline_42:example.org", discard: true},
		{name: "bot", kind: event.EventMessage, sender: "@bot:example.org", discard: true},
		{name: "double_puppet", kind: event.EventMessage, markerTS: 123, discard: true},
		{name: "copied_marker", kind: event.EventMessage, markerTS: 122},
		{name: "no_permission", kind: event.EventMessage, sender: "@blocked:example.org", discard: true},
		{name: "unencrypted", kind: event.EventMessage, requireEncryption: true, discard: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newThreadBridge(t)
			br := b.UserLogin.Bridge
			for chat, room := range map[int64]id.RoomID{8: "!one:example.org", 9: "!two:example.org", 10: "!other:example.org"} {
				mustNoError(t)(br.DB.Portal.Insert(t.Context(), &database.Portal{PortalKey: b.portalKeyForChat(chat), MXID: room, Metadata: &PortalMetadata{}}))
			}
			mx, handlers := roomProcessor(t, b, false)
			br.Matrix = roomGhostMatrix{b.matrix, mx}
			mx.AS.DoublePuppetValue = "inline-test"
			mx.Config.Bridge.Permissions["@blocked:example.org"] = &bridgeconfig.PermissionLevelBlock
			mx.Config.Encryption.Require = tc.requireEncryption
			after := make(chan struct{})
			done := make(chan id.EventID, 5)
			for _, typ := range []event.Type{event.EventMessage, event.EventSticker} {
				handlers.On(typ, func(_ context.Context, e *event.Event) {
					if e.ID == "$after" {
						close(after)
					}
					done <- e.ID
				})
			}
			held, release := make(chan int64, 4), make(chan struct{})
			thirdUpload := make(chan struct{}, 2)
			var downloads atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/rpc/upload":
					var req sidecar.UploadRequest
					if err := json.Unmarshal([]byte(r.FormValue("metadata")), &req); err != nil {
						t.Error(err)
						return
					}
					held <- req.Peer.ChatID
					if req.Peer.ChatID == 7 {
						thirdUpload <- struct{}{}
					}
					select {
					case <-release:
					case <-time.After(5 * time.Second):
						t.Error("upload never released")
					}
					writeConnectorSidecarResult(t, w, "message", sidecar.MessageMutation{State: sidecar.TransactionCompleted, MessageID: int64Ptr(100 + req.Peer.ChatID)})
				default:
					if r.Method == http.MethodGet {
						downloads.Add(1)
						_, _ = io.WriteString(w, "data")
						return
					}
					b.inline.ServeHTTP(w, r)
				}
			}))
			defer server.Close()
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			client, err := mautrix.NewClient(server.URL, "@bridge:example.org", "test-token")
			mustNoError(t)(err)
			br.Bot = &fakeAppserviceIntent{MatrixAPI: br.Bot, api: &appservice.IntentAPI{Client: client}}
			b.Sidecar = sidecar.NewClient(server.URL)
			file := func(room id.RoomID, name string) *event.Event {
				e := roomMessage(room, name)
				e.Content.AsMessage().MsgType = event.MsgFile
				e.Content.AsMessage().URL = id.ContentURIString("mxc://test/" + name)
				return e
			}
			first := []*event.Event{file("!one:example.org", "one"), file("!two:example.org", "two")}
			third := file(b.room.MXID, "third")
			following := roomMessage(b.room.MXID, "after")
			if tc.requireEncryption || tc.kind == event.EventEncrypted {
				ready := make(chan struct{})
				close(ready)
				plaintext := make(map[id.EventID]*event.Event)
				mx.Crypto = roomCrypto{plainQueued: ready, plaintext: plaintext}
				encrypt := func(e *event.Event) *event.Event {
					plaintext[e.ID] = e
					return &event.Event{ID: e.ID, RoomID: e.RoomID, Sender: e.Sender, Type: event.EventEncrypted, Content: event.Content{Parsed: &event.EncryptedEventContent{}}}
				}
				if tc.requireEncryption {
					// Only the third file should be rejected.
					for i, e := range first {
						first[i] = encrypt(e)
					}
					following = encrypt(following)
				} else {
					third = encrypt(third)
				}
			}
			mx.EventProcessor.Start(t.Context())
			defer mx.EventProcessor.Stop()
			for i, e := range first {
				mx.AS.Events <- e
				select {
				case chat := <-held:
					if chat != int64(8+i) {
						t.Fatalf("unexpected upload to %d", chat)
					}
				case <-time.After(3 * time.Second):
					t.Fatalf("%s never reached upload", e.ID)
				}
			}
			if tc.sender != "" {
				third.Sender = tc.sender
			}
			if tc.markerTS != 0 {
				third.Timestamp = 123
				third.Content.Raw = map[string]any{
					appservice.DoublePuppetKey:   mx.AS.DoublePuppetValue,
					appservice.DoublePuppetTSKey: tc.markerTS,
				}
			}
			if tc.kind == event.EventSticker {
				// The portal sets MsgType while mautrix checkpoints read it asynchronously.
				third.Mautrix.CheckpointSent = true
				third.Content.AsMessage().MsgType = ""
			}
			third.Type = tc.kind
			mx.AS.Events <- third
			mx.AS.Events <- following
			if tc.discard {
				select {
				case <-after:
				case <-time.After(3 * time.Second):
					t.Error("discarded file blocked the following text while both transfer slots were held")
				}
				unblock()
				for range 4 {
					select {
					case <-done:
					case <-time.After(3 * time.Second):
						t.Fatal("events did not finish after release")
					}
				}
				if sends := b.inline.sends; len(sends) != 1 || sends[0].Text != "after" || downloads.Load() != 2 {
					t.Fatalf("got sends %+v and %d downloads", sends, downloads.Load())
				}
				return
			}
			mx.AS.Events <- roomMessage("!other:example.org", "other")
			wantHandled(t, done, "$other")
			if sends := b.inline.sends; len(sends) != 1 || sends[0].Text != "other" {
				t.Fatalf("while held: %+v", sends)
			}
			stored := &sidecar.MessageStoredEvent{Message: textMessage(7, 12, 200)}
			delivered := make(chan error, 1)
			go func(result chan error) {
				result <- b.handleSidecarEvent(t.Context(), &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "MessageStored", MessageStored: stored}})
			}(delivered)
			select {
			case err := <-delivered:
				mustNoError(t)(err)
				if sent := b.matrix.out.take(); len(sent) != 1 || sent[0].room != b.room.MXID || sent[0].message == nil || sent[0].message.Body != "7/12" {
					t.Errorf("Inline delivery: %+v", sent)
				}
				delivered = nil
			case <-thirdUpload:
			case <-time.After(3 * time.Second):
				t.Error("waiting file blocked Inline delivery")
			}
			if downloads.Load() != 2 || len(held) != 0 {
				t.Errorf("before release: %d downloads, %d uploads, want 2 each", downloads.Load(), 2+len(held))
			}
			unblock()
			if delivered != nil {
				select {
				case err := <-delivered:
					mustNoError(t)(err)
				case <-time.After(3 * time.Second):
					t.Fatal("Inline delivery still blocked after release")
				}
			}
			var order []id.EventID
			for range 4 {
				select {
				case got := <-done:
					if got != "$one" && got != "$two" {
						order = append(order, got)
					}
				case <-time.After(3 * time.Second):
					t.Fatal("events did not finish after release")
				}
			}
			if !reflect.DeepEqual(order, []id.EventID{"$third", "$after"}) {
				t.Errorf("handled %v, want third file then text", order)
			}
			if len(held) != 1 || <-held != 7 || downloads.Load() != 3 {
				t.Error("expected exactly one more transfer to chat 7")
			}
			if sends := b.inline.sends; len(sends) != 2 || sends[1].Text != "after" {
				t.Fatalf("after release: %+v", sends)
			}
		})
	}
}
