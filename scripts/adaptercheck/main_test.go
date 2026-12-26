package main

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func testDB(t *testing.T) (string, *sql.DB) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "matrix #1.db")
	db, err := sql.Open("sqlite3", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	if _, err := db.Exec(`CREATE TABLE user_login (id TEXT, user_mxid TEXT, metadata TEXT, remote_name TEXT, remote_profile TEXT);
        INSERT INTO user_login VALUES ('42','@ada:test','{"account_id":"42","store_namespace":"private-only"}','Inline','{"name":"Ada Park","avatar":"mxc://test/a"}');
        INSERT INTO user_login VALUES ('53','@bob:test','{"account_id":"53"}','Inline','{"name":"Bob","avatar":"mxc://test/b"}')`); err != nil {
		t.Fatal(err)
	}
	return path, db
}

func TestLiveLoginIsScopedAndReportsOnlyCounts(t *testing.T) {
	path, _ := testDB(t)
	for _, tc := range []struct{ mxid, want string }{{"@ada:test", "private-only"}, {"@bob:test", "53"}} {
		t.Run(tc.mxid, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("X-Inline-Protocol-Version") != strconv.Itoa(sidecar.ProtocolVersion) {
					t.Error("wrong protocol version")
				}
				ns := r.Header.Get("X-Inline-Session-Namespace")
				if r.URL.Path == "/health" {
					if ns != "" {
						t.Error("health must not initialize a login")
					}
					json.NewEncoder(w).Encode(sidecar.Health{OK: true, Protocol: sidecar.ProtocolInfo{ProtocolVersion: sidecar.ProtocolVersion}})
					return
				}
				if ns != tc.want {
					t.Error("request for wrong login")
					http.Error(w, "bad account", 400)
					return
				}
				var typ, data string
				switch r.URL.Path {
				case "/status", "/rpc/resume":
					typ, data = "status", `{"status":"Connected"}`
				case "/rpc/dialogs":
					typ, data = "dialogs", `{"dialogs":[{"kind":"direct_message","chat_id":3},{"kind":"chat","chat_id":7,"last_message_id":8}]}`
				case "/rpc/history", "/rpc/chat/participants":
					var req struct {
						Chat int64 `json:"chat_id"`
					}
					if json.NewDecoder(r.Body).Decode(&req) != nil || req.Chat != 7 {
						t.Error("wrong chat")
					}
					if r.URL.Path == "/rpc/history" {
						typ, data = "history", `{"messages":[{"message_id":8,"content":{"type":"text","text":"private-text"}}]}`
					} else {
						typ, data = "chat_participants", `{"participants":[{"user_id":42}]}`
					}
				default:
					t.Error(r.URL.Path)
					http.Error(w, "missing", 404)
					return
				}
				fmt.Fprintf(w, `{"protocol_version":%d,"outcome":{"status":"ok","data":{"type":%q,"data":%s}}}`, sidecar.ProtocolVersion, typ, data)
			}))
			defer srv.Close()
			o := options{endpoint: srv.URL, database: path, mxid: tc.mxid, dialogs: 5, history: 3, live: true}
			s, err := o.check(t.Context())
			if err != nil || !s.Login || s.Status != sidecar.StatusConnected || s.Dialogs != 2 || s.Messages != 1 || s.Participants == nil || *s.Participants != 1 {
				t.Fatalf("probe result %+v (%v)", s, err)
			}
			report, _ := json.Marshal(s)
			if strings.Contains(string(report), "private") || strings.Contains(string(report), "Ada") {
				t.Fatal("included account details in summary")
			}
		})
	}
}

func TestMissingAndAmbiguousLoginsCannotClaimAnAccount(t *testing.T) {
	path, db := testDB(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/health" || r.Header.Get("X-Inline-Session-Namespace") != "" {
			t.Error("unexpected account request")
		}
		json.NewEncoder(w).Encode(sidecar.Health{OK: true, Protocol: sidecar.ProtocolInfo{ProtocolVersion: sidecar.ProtocolVersion}})
	}))
	defer srv.Close()
	o := options{endpoint: srv.URL, database: path, mxid: "@new:test"}
	if s, err := o.check(t.Context()); err != nil || s.Login || s.Status != "" {
		t.Fatal("prelogin check failed", s, err)
	}
	o.live = true
	if _, err := o.check(t.Context()); err == nil {
		t.Fatal("accepted missing login")
	}
	o.mxid = ""
	if _, err := o.check(t.Context()); err == nil {
		t.Fatal("picked one of several logins")
	}
	o.mxid = "@ada:test"
	for _, query := range []string{
		`UPDATE user_login SET metadata='{"account_id":"53"}' WHERE id='42'`,
		`UPDATE user_login SET metadata='{"account_id":"42","session_invalidated":true}' WHERE id='42'`,
		`UPDATE user_login SET metadata='{"account_id":"42","store_namespace":"bad name"}' WHERE id='42'`,
		`UPDATE user_login SET metadata='{"account_id":"42"}',remote_profile='{"avatar":"mxc://test/a"}' WHERE id='42'`,
	} {
		if _, err := db.Exec(query); err != nil {
			t.Fatal(err)
		}
		if _, err := o.check(t.Context()); err == nil {
			t.Fatal("accepted invalid login")
		}
	}
}

func TestAccountProbeNeverFollowsRedirectOrPrintsAdapterBody(t *testing.T) {
	path, _ := testDB(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/health":
			json.NewEncoder(w).Encode(sidecar.Health{OK: true, Protocol: sidecar.ProtocolInfo{ProtocolVersion: sidecar.ProtocolVersion}})
		case "/status":
			w.Header().Set("Location", "/other")
			http.Error(w, "private-only", http.StatusTemporaryRedirect)
		default:
			t.Error("followed a redirect with account details")
		}
	}))
	defer srv.Close()
	o := options{endpoint: srv.URL, database: path, mxid: "@ada:test"}
	if _, err := o.check(t.Context()); err == nil || strings.Contains(err.Error(), "private-only") {
		t.Fatalf("error %v", err)
	}
}
