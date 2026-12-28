package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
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

func TestMatrixRoomQueuesAsync(t *testing.T) {
	mx, original := roomProcessor(t, newThreadBridge(t), true)
	if mx.EventProcessor != original {
		t.Fatal("replaced async processor")
	}
}

func TestMatrixRoomQueuesTypes(t *testing.T) {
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
}

type roomCrypto struct {
	matrix.Crypto
	plainQueued chan struct{}
}

func (c roomCrypto) Decrypt(ctx context.Context, encrypted *event.Event) (*event.Event, error) {
	select {
	case <-c.plainQueued:
	case <-time.After(3 * time.Second):
		return nil, context.DeadlineExceeded
	}
	decrypted := roomMessage(encrypted.RoomID, "secret")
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
