package connector

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/appservice"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestGhostPresenceQueue(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	now := time.Now()
	status := &sidecar.UserStatusChangedEvent{UserID: 7, IsOnline: new(true), LastOnline: new(int64(55))}
	b.handle(sidecar.ClientEvent{Type: "UserStatusChanged", UserStatusChanged: status})
	if len(b.presence) != 0 {
		t.Fatal("presence enabled by default")
	}
	b.bridgePresence = true
	b.queuePresence(&sidecar.UserStatusChangedEvent{UserID: 42, IsOnline: new(true)}, now)
	b.queuePresence(&sidecar.UserStatusChangedEvent{UserID: 7, LastOnline: new(int64(55))}, now)
	if len(b.presence) != 0 {
		t.Fatal("projected own or unknown presence")
	}
	b.handle(sidecar.ClientEvent{Type: "UserStatusChanged", UserStatusChanged: status})
	now = time.Now()
	if user, state := b.nextPresence(now); user != 7 || state != event.PresenceOnline {
		t.Fatalf("first = %d %v", user, state)
	}
	for i := 1; i <= 5; i++ {
		status.IsOnline = new(i%2 == 0)
		b.queuePresence(status, now.Add(time.Duration(i)*time.Second))
	}
	if user, _ := b.nextPresence(now.Add(20 * time.Second)); user != 0 {
		t.Error("flapping status escaped cooldown")
	}
	if user, state := b.nextPresence(now.Add(presenceInterval)); user != 7 || state != event.PresenceOffline {
		t.Fatalf("latest = %d %v", user, state)
	}
	b.queuePresence(status, now.Add(presenceInterval+time.Second))
	if user, _ := b.nextPresence(now.Add(2 * presenceInterval)); user != 0 {
		t.Error("duplicate escaped")
	}
	if user, _ := b.nextPresence(now.Add(presenceInterval + presenceExpiry)); user != 0 {
		t.Error("stale update reactivated presence")
	}
	for i := int64(100); i < 500; i++ {
		b.queuePresence(&sidecar.UserStatusChangedEvent{UserID: i, IsOnline: new(true)}, now)
	}
	if len(b.presence) > maxPresenceUsers {
		t.Fatal("unbounded presence queue")
	}
	if user, _ := b.nextPresence(now.Add(2 * presenceExpiry)); user != 0 || len(b.presence) != 0 {
		t.Fatal("presence events did not expire")
	}
}

func TestPresenceOnlyForOwnedPrivateRooms(t *testing.T) {
	b := newThreadBridge(t)
	b.setLoggedIn(true)
	b.bridgePresence = true
	ctx := t.Context()
	const mxid = id.UserID("@inline_7:example.org")
	var audience atomic.Int32
	var count atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /_matrix/client/v3/joined_rooms":
			switch audience.Load() {
			case 0:
				fmt.Fprint(w, `{"joined_rooms":[]}`)
			case 1:
				fmt.Fprint(w, `{"joined_rooms":["!room:example.org","!outside:example.org"]}`)
			default:
				fmt.Fprint(w, `{"joined_rooms":["!room:example.org"]}`)
			}
		case "GET /_matrix/client/v3/rooms/!room:example.org/joined_members":
			members := map[id.UserID]mautrix.JoinedMember{mxid: {}, b.UserLogin.UserMXID: {}}
			if audience.Load() == 2 {
				members["@another:example.org"] = mautrix.JoinedMember{}
			}
			if audience.Load() == 3 {
				delete(members, b.UserLogin.UserMXID)
			}
			if err := json.NewEncoder(w).Encode(mautrix.RespJoinedMembers{Joined: members}); err != nil {
				t.Error(err)
			}
		case "PUT /_matrix/client/v3/presence/@inline_7:example.org/status":
			var req map[string]any
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || len(req) != 1 || req["presence"] != "online" {
				t.Errorf("unexpected presence body %v error %v", req, err)
			}
			count.Add(1)
			if audience.Load() == 5 {
				w.WriteHeader(http.StatusNotFound)
				fmt.Fprint(w, `{"errcode":"M_UNRECOGNIZED","error":"unsupported"}`)
				return
			}
			fmt.Fprint(w, "{}")
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	must := mustNoError(t)
	client, err := mautrix.NewClient(server.URL, mxid, "test-token")
	must(err)
	ghost, err := b.UserLogin.Bridge.GetExistingGhostByID(ctx, "7")
	must(err)
	ghost.Intent = &fakeAppserviceIntent{MatrixAPI: &levelIntent{mxid: mxid}, api: &appservice.IntentAPI{Client: client}}
	for audience.Load() < 4 {
		must(b.projectPresence(ctx, 7, event.PresenceOnline))
		audience.Add(1)
	}
	must(b.projectPresence(ctx, 111, event.PresenceOnline))
	if unknown, err := b.UserLogin.Bridge.GetExistingGhostByID(ctx, "111"); err != nil || unknown != nil {
		t.Fatal("status created a ghost")
	}
	if count.Load() != 0 {
		t.Fatal("presence sent to an unverified audience")
	}
	must(b.projectPresence(ctx, 7, event.PresenceOnline))
	if count.Load() != 1 {
		t.Fatalf("calls=%d", count.Load())
	}
	b.UserLogin.Metadata.(*UserLoginMetadata).RemovedChats = map[int64]bool{7: true}
	must(b.projectPresence(ctx, 7, event.PresenceOnline))
	if count.Load() != 1 {
		t.Fatal("access loss leaked presence")
	}
	b.UserLogin.Metadata.(*UserLoginMetadata).RemovedChats = nil
	audience.Store(5)
	loopCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	b.queuePresence(&sidecar.UserStatusChangedEvent{UserID: 7, IsOnline: new(true)}, time.Now())
	b.wg.Add(1)
	go b.presenceLoop(loopCtx)
	b.wg.Wait()
	if !b.presenceDisabled || count.Load() != 2 {
		t.Fatalf("unsupported API kept running: count %d", count.Load())
	}
}
