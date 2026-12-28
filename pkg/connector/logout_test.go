package connector

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// offlineAdapter refuses logouts until it is back.
type offlineAdapter struct {
	mu     sync.Mutex
	back   bool
	ended  []string
	server *httptest.Server
}

func newOfflineAdapter(t *testing.T) *offlineAdapter {
	a := &offlineAdapter{}
	a.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		a.mu.Lock()
		defer a.mu.Unlock()
		if !a.back {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if r.URL.Path != "/rpc/logout" {
			t.Errorf("unexpected request %s", r.URL.Path)
		}
		a.ended = append(a.ended, r.Header.Get("X-Inline-Session-Namespace"))
		writeConnectorSidecarResult(t, w, "empty", nil)
	}))
	t.Cleanup(a.server.Close)
	return a
}

func (a *offlineAdapter) sessions() string {
	a.mu.Lock()
	defer a.mu.Unlock()
	return strings.Join(a.ended, ",")
}

func TestLogoutWhileAdapterIsDown(t *testing.T) {
	b := newThreadBridge(t)
	adapter := newOfflineAdapter(t)
	b.UserLogin.User.ManagementRoom = managementRoom
	b.storeNamespace = "login-old"
	b.Sidecar = sidecar.NewClient(adapter.server.URL).WithSessionNamespace("login-old")
	// An unreachable adapter already counts as not logged in.
	if got := b.connectAttempt(t.Context(), 1); got != connectNotReady || b.IsLoggedIn() {
		t.Fatalf("connect outcome %v with the adapter down", got)
	}
	br := b.UserLogin.Bridge
	b.UserLogin.Logout(t.Context())
	b.wantNotice(b.matrix.out.take(), managementRoom, logoutPendingNotice)
	if login, err := br.DB.UserLogin.GetByID(t.Context(), "42"); err != nil || login != nil {
		t.Fatalf("login is still in the bridge: %+v, %v", login, err)
	}

	connector := &InlineConnector{br: br}
	connector.finishLogouts(t.Context())
	if got := adapter.sessions(); got != "" {
		t.Fatalf("ended %q while the adapter was down", got)
	}
	adapter.mu.Lock()
	adapter.back = true
	adapter.mu.Unlock()
	connector.finishLogouts(t.Context())
	connector.finishLogouts(t.Context())
	if got := adapter.sessions(); got != "login-old" {
		t.Fatalf("ended sessions %q, want login-old once", got)
	}
}

func TestLogoutWithAdapterRunning(t *testing.T) {
	b := newThreadBridge(t)
	adapter := newOfflineAdapter(t)
	adapter.back = true
	b.UserLogin.User.ManagementRoom = managementRoom
	b.storeNamespace = "login-old"
	b.Sidecar = sidecar.NewClient(adapter.server.URL).WithSessionNamespace("login-old")
	b.setLoggedIn(true)
	br := b.UserLogin.Bridge
	b.UserLogin.Logout(t.Context())
	if sent := b.matrix.out.take(); len(sent) != 0 {
		t.Fatalf("unexpected notice: %+v", sent)
	}
	(&InlineConnector{br: br}).finishLogouts(t.Context())
	if got := adapter.sessions(); got != "login-old" {
		t.Fatalf("ended sessions %q, want login-old once", got)
	}
}
