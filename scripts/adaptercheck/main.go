// Command adaptercheck shares the bridge's wire client and never passes a
// namespace, a profile or the contents of a chat through the shell.
package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	_ "github.com/mattn/go-sqlite3"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

type options struct {
	endpoint, database, mxid string
	fresh, live              bool
	dialogs, history         int
}

type summary struct {
	Protocol     int                  `json:"protocol"`
	Login        bool                 `json:"login"`
	Status       sidecar.ClientStatus `json:"status,omitempty"`
	Dialogs      int                  `json:"dialogs"`
	Messages     int                  `json:"messages"`
	Participants *int                 `json:"participants,omitempty"`
}

func main() {
	var opt options
	flag.StringVar(&opt.endpoint, "url", sidecar.DefaultBaseURL, "loopback adapter URL")
	flag.StringVar(&opt.database, "bridge-db", "", "read-only bridge SQLite database")
	flag.StringVar(&opt.mxid, "mxid", "", "Matrix user owning the login")
	flag.BoolVar(&opt.fresh, "fresh", false, "check a newly created disposable store only")
	flag.BoolVar(&opt.live, "live", false, "require a connected login and sample dialogs, history and participants")
	flag.IntVar(&opt.dialogs, "dialogs", 20, "dialog limit")
	flag.IntVar(&opt.history, "history", 5, "history limit")
	flag.Parse()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	result, err := opt.check(ctx)
	if err == nil {
		err = json.NewEncoder(os.Stdout).Encode(result)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Read the same namespace as newInlineClient, including pre-isolation logins.
// Never guess from filenames or select the first of several logins.
func (o options) login(ctx context.Context) (string, error) {
	path, err := filepath.Abs(o.database)
	if err != nil {
		return "", err
	}
	dsn := url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro&_busy_timeout=5000"}
	db, err := sql.Open("sqlite3", dsn.String())
	if err != nil {
		return "", err
	}
	defer db.Close()
	rows, err := db.QueryContext(ctx, `SELECT id, metadata, remote_name, remote_profile
         FROM user_login WHERE ? = '' OR user_mxid = ? LIMIT 2`, o.mxid, o.mxid)
	if err != nil {
		return "", fmt.Errorf("read bridge login: %w", err)
	}
	defer rows.Close()
	if !rows.Next() {
		return "", rows.Err()
	}
	var id, name string
	var raw, profile []byte
	if err := rows.Scan(&id, &raw, &name, &profile); err != nil {
		return "", errors.New("invalid bridge login row")
	}
	if rows.Next() {
		return "", errors.New("multiple matching logins, use a Matrix user with a single Inline login")
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	var meta struct {
		Account   string `json:"account_id"`
		Namespace string `json:"store_namespace"`
		Invalid   bool   `json:"session_invalidated"`
	}
	if json.Unmarshal(raw, &meta) != nil || meta.Account == "" || meta.Account != id || meta.Invalid {
		return "", errors.New("bridge login missing or invalid, log in through the bridge bot")
	}
	namespace := strings.TrimSpace(meta.Namespace)
	if namespace == "" {
		namespace = meta.Account
	}
	if valid, _ := regexp.MatchString(`^[a-zA-Z0-9._-]{1,128}$`, namespace); !valid {
		return "", errors.New("invalid bridge login namespace")
	}
	if o.live {
		var p struct{ Name, Avatar string }
		if name != "Inline" || json.Unmarshal(profile, &p) != nil || strings.TrimSpace(p.Name) == "" || !strings.HasPrefix(p.Avatar, "mxc://") {
			return "", errors.New("bridge network name, account name or uploaded avatar is missing")
		}
	}
	return namespace, nil
}

func (o options) check(ctx context.Context) (summary, error) {
	var result summary
	if sidecar.ValidateURL(o.endpoint) != nil {
		return result, errors.New("expected a loopback adapter URL")
	}
	if (o.fresh && (o.database != "" || o.live)) || ((o.live || o.mxid != "") && o.database == "") {
		return result, errors.New("use a bridge database for a real account and a separate store for a fresh test")
	}
	c := sidecar.NewClient(o.endpoint)
	health, err := c.Health(ctx)
	if err != nil || !health.OK {
		return result, errors.New("check adapter health and protocol version")
	}
	result.Protocol = health.Protocol.ProtocolVersion
	var namespace string
	if o.fresh {
		namespace = "smoke"
	} else if o.database != "" {
		namespace, err = o.login(ctx)
		if err != nil {
			return result, err
		}
		result.Login = namespace != ""
	}
	if namespace == "" {
		// A made-up namespace can claim an unassigned legacy account.
		if o.live {
			return result, errors.New("no Inline login for this user, log in through the bridge bot first")
		}
		return result, nil
	}
	c = c.WithSessionNamespace(namespace)
	// Never print server errors or full responses. They can contain private data.
	if _, err := c.Status(ctx); err != nil {
		return result, errors.New("adapter status check failed")
	}
	resumed, err := c.Resume(ctx)
	if err != nil {
		return result, errors.New("adapter resume failed")
	}
	switch resumed.Status {
	case sidecar.StatusAuthRequired, sidecar.StatusAuthExpired, sidecar.StatusConnected, sidecar.StatusReconnecting:
		result.Status = resumed.Status
	default:
		return result, errors.New("unexpected adapter status after resume")
	}
	if o.fresh && result.Status != sidecar.StatusAuthRequired {
		return result, errors.New("a fresh test store must require login")
	}
	if !o.live {
		return result, nil
	}
	if result.Status != sidecar.StatusConnected && result.Status != sidecar.StatusReconnecting {
		return result, errors.New("adapter needs login, log in through the bridge bot first")
	}
	if o.dialogs < 1 || o.dialogs > 100 || o.history < 1 || o.history > 100 {
		return result, errors.New("dialog and history limits must be between 1 and 100")
	}
	page, err := c.Dialogs(ctx, sidecar.DialogsRequest{Limit: new(uint32(o.dialogs))})
	if err != nil {
		return result, errors.New("adapter dialogs check failed")
	}
	result.Dialogs = len(page.Dialogs)
	if result.Dialogs == 0 {
		return result, nil
	}
	chosen := page.Dialogs[0]
	var group int64
	for _, dialog := range page.Dialogs {
		if chosen.LastMessageID == nil && dialog.LastMessageID != nil {
			chosen = dialog
		}
		if group == 0 && dialog.Kind == sidecar.ConversationChat {
			group = dialog.ChatID
		}
	}
	history, err := c.History(ctx, sidecar.HistoryRequest{ChatID: chosen.ChatID, Limit: new(uint32(o.history))})
	if err != nil {
		return result, errors.New("adapter history check failed")
	}
	result.Messages = len(history.Messages)
	if group != 0 {
		members, err := c.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: group})
		if err != nil {
			return result, errors.New("adapter participant check failed")
		}
		result.Participants = new(len(members.Participants))
	}
	return result, nil
}
