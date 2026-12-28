package connector

import (
	"context"
	"strings"
	"time"

	"go.mau.fi/util/dbutil"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const (
	// mautrix forgets a login whether or not its session could be ended, so the
	// sessions still to end are kept on their own, by adapter namespace.
	logoutKeyPrefix     = "inline_logout_v1/"
	logoutRetryInterval = time.Minute

	logoutPendingNotice = "You're logged out of the bridge, but your Inline session may still be active, because the bridge's Inline adapter didn't answer. The bridge will end the session when the adapter is back. To end it now, open Active Sessions in Inline's settings."
	logoutFailedNotice  = "You're logged out of the bridge, but your Inline session may still be active, because the bridge's Inline adapter didn't answer. To end it, open Active Sessions in Inline's settings."
)

// LogoutRemote ends the Inline session, or saves it to be ended later.
func (ic *InlineClient) LogoutRemote(ctx context.Context) {
	// The login is going away even if whoever asked stops waiting.
	ctx = context.WithoutCancel(ctx)
	log := ic.UserLogin.Log.With().Str("action", "logout").Logger()
	ic.Disconnect()
	kv, key := ic.UserLogin.Bridge.DB.KV, database.Key(logoutKeyPrefix+ic.Sidecar.SessionNamespace)
	// Save first, so stopping halfway leaves something to finish.
	saveErr := kv.SetWithError(ctx, key, ic.Sidecar.BaseURL)
	if saveErr != nil {
		log.Err(saveErr).Msg("Failed to save the Inline logout")
	}
	if err := ic.Sidecar.Logout(ctx); err != nil {
		log.Warn().Err(err).Msg("Failed to end the Inline session during logout")
		notice := logoutPendingNotice
		if saveErr != nil {
			notice = logoutFailedNotice
		}
		if err := sendManagementNotice(ctx, ic.UserLogin, notice); err != nil {
			log.Err(err).Msg("Failed to send the Inline logout notice")
		}
	} else if err := kv.DeleteWithError(ctx, key); err != nil {
		log.Err(err).Msg("Failed to clear the finished Inline logout")
	}
	ic.setLoggedIn(false)
	if meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata); ok {
		meta.SessionInvalidated = true
		if err := ic.UserLogin.Save(ctx); err != nil {
			log.Warn().Err(err).Msg("Failed to save Inline logout state")
		}
	}
}

func (ic *InlineConnector) retryLogouts(ctx context.Context) {
	ticker := time.NewTicker(logoutRetryInterval)
	defer ticker.Stop()
	for {
		ic.finishLogouts(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// finishLogouts ends the sessions of logins that were removed while the adapter
// was down. Ending a session twice is harmless.
func (ic *InlineConnector) finishLogouts(ctx context.Context) {
	pending, err := loadPendingLogouts(ctx, ic.br)
	if err != nil {
		ic.br.Log.Err(err).Msg("Failed to load unfinished Inline logouts")
		return
	}
	for _, logout := range pending {
		namespace, sidecarURL := strings.TrimPrefix(logout[0], logoutKeyPrefix), logout[1]
		if err := sidecar.NewClient(sidecarURL).WithSessionNamespace(namespace).Logout(ctx); err != nil {
			ic.br.Log.Debug().Err(err).Msg("Inline session of a removed login is still active, trying again later")
		} else if err := ic.br.DB.KV.DeleteWithError(ctx, database.Key(logout[0])); err != nil {
			ic.br.Log.Err(err).Msg("Failed to clear the finished Inline logout")
		} else {
			ic.br.Log.Info().Msg("Ended the Inline session of a removed login")
		}
	}
}

// loadPendingLogouts returns the key and adapter address of each session to end.
func loadPendingLogouts(ctx context.Context, br *bridgev2.Bridge) ([][2]string, error) {
	rows, err := br.DB.Query(ctx, `SELECT key, value FROM kv_store WHERE bridge_id=$1 AND key LIKE $2`, br.ID, logoutKeyPrefix+"%")
	return dbutil.NewRowIterWithError(rows, func(row dbutil.Scannable) ([2]string, error) {
		var logout [2]string
		err := row.Scan(&logout[0], &logout[1])
		return logout, err
	}, err).AsList()
}
