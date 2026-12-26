package main

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestFixtureRestartChangesGenerationAndReplaysNewSequence(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "fixture.json")
	old := newFixtureServer(statePath)
	current := newFixtureServer(statePath)
	if old.generation == "" || old.generation == current.generation {
		t.Fatal("fixture restart reused an event generation")
	}
	mux := http.NewServeMux()
	current.register(mux)
	server := httptest.NewServer(mux)
	defer server.Close()
	client := sidecar.NewClient(server.URL)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	health, err := client.Health(ctx)
	if err != nil || health == nil || health.EventGeneration != current.generation {
		t.Fatalf("health generation: %+v %v", health, err)
	}
	if err := current.broadcast(map[string]any{"ChatUpserted": map[string]any{"chat_id": dmChatID}}); err != nil {
		t.Fatal(err)
	}
	if stream, err := client.EventsAfterGeneration(ctx, "16000", old.generation, 99); !errors.Is(err, sidecar.ErrEventReplayUnavailable) {
		if stream != nil {
			stream.Close(websocket.StatusNormalClosure, "done")
		}
		t.Fatalf("old cursor was silently accepted after restart: %v", err)
	}
	stream, err := client.EventsAfterGeneration(ctx, "16000", current.generation, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close(websocket.StatusNormalClosure, "done")
	event, err := stream.Recv(ctx)
	if err != nil || event == nil || event.Generation != current.generation || event.Sequence == nil || *event.Sequence != 1 {
		t.Fatalf("new process sequence did not replay: %+v %v", event, err)
	}
	if err := client.AckEventsGeneration(ctx, "16000", old.generation, 1); err == nil {
		t.Fatal("old generation acknowledgement accepted")
	}
	if err := client.AckEventsGeneration(ctx, "16000", current.generation, 1); err != nil {
		t.Fatal(err)
	}
}

// Exercise the script that CI uses. A retried command must have the same
// transaction ID, so a delayed response cannot turn it into a second command.
func TestMatrixCommandRetriesSameTransaction(t *testing.T) {
	for _, tool := range []string{"bash", "curl", "jq"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is unavailable", tool)
		}
	}
	var mu sync.Mutex
	type send struct{ path, body string }
	var sends []send
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil || r.Method != http.MethodPut || !strings.Contains(r.URL.Path, "/send/m.room.message/") {
			t.Error("expected a message PUT")
		}
		mu.Lock()
		defer mu.Unlock()
		sends = append(sends, send{r.URL.Path, string(data)})
		if len(sends) == 1 {
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			io.WriteString(w, `{"errcode":"M_LIMIT_EXCEEDED","retry_after_ms":1000}`)
			return
		}
		io.WriteString(w, `{"event_id":"$sent"}`)
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 12*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", `source ../e2e-local.sh --help >/dev/null
HOMESERVER_ADDRESS="$1"
send_matrix_text fixture '!test:example.org' '!inline inline-status'`, "test", server.URL)
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir(), "NO_PROXY=*"}
	if data, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("send: %v: %s", err, data)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(sends) != 2 || sends[0] != sends[1] || !strings.Contains(sends[0].body, "inline-status") {
		t.Fatalf("expected two identical attempts, got %+v", sends)
	}
}
