package connector

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// countingSidecar records the path and body of every adapter call.
func countingSidecar(t *testing.T) (*sidecar.Client, func() []string, func() []map[string]any) {
	t.Helper()
	var mu sync.Mutex
	var paths []string
	var bodies []map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		paths, bodies = append(paths, r.URL.Path), append(bodies, body)
		mu.Unlock()
		writeConnectorSidecarResult(t, w, "empty", nil)
	}))
	t.Cleanup(server.Close)
	return sidecar.NewClient(server.URL), func() []string {
			mu.Lock()
			defer mu.Unlock()
			return append([]string(nil), paths...)
		}, func() []map[string]any {
			mu.Lock()
			defer mu.Unlock()
			return append([]map[string]any(nil), bodies...)
		}
}

// #67: a quote whose original can't be found must not go out as a bare message.
func TestUnresolvedQuoteIsNotSentWithoutIt(t *testing.T) {
	for _, msgType := range []event.MessageType{event.MsgText, event.MsgFile, event.MsgLocation} {
		t.Run(string(msgType), func(t *testing.T) {
			ic := optionsTestClient()
			client, paths, _ := countingSidecar(t)
			ic.Sidecar = client
			portal := optionsTestPortal("7", "!room:example.org")
			portal.Receiver = ic.UserLogin.ID
			content := &event.MessageEventContent{MsgType: msgType, Body: "yes", GeoURI: "geo:1,2", RelatesTo: (&event.RelatesTo{}).SetReplyTo("$missing")}
			_, err := ic.HandleMatrixMessage(t.Context(), &bridgev2.MatrixMessage{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
				Event: &event.Event{ID: "$reply", Sender: "@test:example.org"}, Content: content, Portal: portal,
			}})
			var status bridgev2.MessageStatus
			if !errors.As(err, &status) || status.Status != event.MessageStatusFail || !status.IsCertain || !status.SendNotice || !strings.Contains(status.Message, "nothing was sent") {
				t.Fatalf("error = %v, want a visible missing-reply failure", err)
			}
			if got := paths(); len(got) != 0 {
				t.Fatalf("adapter calls = %v, want none", got)
			}
		})
	}
}
