package connector

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestNewLoginStoreNamespaceIsSafeAndUnique(t *testing.T) {
	first, err := newLoginStoreNamespace()
	if err != nil {
		t.Fatalf("newLoginStoreNamespace() error = %v", err)
	}
	second, err := newLoginStoreNamespace()
	if err != nil {
		t.Fatalf("newLoginStoreNamespace() second error = %v", err)
	}
	if first == second || !strings.HasPrefix(first, "login-") || len(first) != len("login-")+32 {
		t.Fatalf("generated namespaces = %q and %q", first, second)
	}
}

func TestInlineCodeLoginStartsEmailCodeFlow(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/auth/start" {
			t.Fatalf("path = %s, want /rpc/auth/start", r.URL.Path)
		}
		var request sidecar.AuthStartRequest
		if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
			t.Fatalf("decode auth start request: %v", err)
		}
		if request.Contact != "mo@example.com" || request.Kind != sidecar.AuthContactEmail {
			t.Fatalf("auth start request = %#v, want email contact", request)
		}
		writeLoginRPCResult(t, w, "auth_start", sidecar.AuthStartResult{
			ExistingUser:   true,
			ChallengeToken: "challenge-token",
		})
	}))
	defer server.Close()

	login := &InlineCodeLogin{
		SidecarURL: server.URL,
		Kind:       sidecar.AuthContactEmail,
	}

	start, err := login.Start(context.Background())
	if err != nil {
		t.Fatalf("Start() error = %v", err)
	}
	if start.StepID != "chat.inline.matrix.enter_contact" || len(start.UserInputParams.Fields) != 1 {
		t.Fatalf("start step = %#v, want contact input", start)
	}
	if start.UserInputParams.Fields[0].Type != bridgev2.LoginInputFieldTypeEmail {
		t.Fatalf("field type = %q, want email", start.UserInputParams.Fields[0].Type)
	}

	next, err := login.SubmitUserInput(context.Background(), map[string]string{
		"email": " mo@example.com ",
	})
	if err != nil {
		t.Fatalf("SubmitUserInput() error = %v", err)
	}
	if next.StepID != "chat.inline.matrix.enter_code" || len(next.UserInputParams.Fields) != 1 {
		t.Fatalf("next step = %#v, want code input", next)
	}
	if next.UserInputParams.Fields[0].Type != bridgev2.LoginInputFieldType2FACode {
		t.Fatalf("field type = %q, want 2fa code", next.UserInputParams.Fields[0].Type)
	}
	if login.contact != "mo@example.com" || login.challengeToken != "challenge-token" {
		t.Fatalf("login state contact=%q challenge=%q", login.contact, login.challengeToken)
	}
}

func TestInlineCodeLoginDefersInviteSignup(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeLoginRPCResult(t, w, "auth_start", sidecar.AuthStartResult{
			NeedsInviteCode: true,
		})
	}))
	defer server.Close()

	login := &InlineCodeLogin{
		SidecarURL: server.URL,
		Kind:       sidecar.AuthContactPhone,
	}
	_, err := login.SubmitUserInput(context.Background(), map[string]string{
		"phone_number": "+15551234567",
	})
	var respErr bridgev2.RespError
	if !errors.As(err, &respErr) || respErr.ErrCode != "FI.MAU.INLINE.INVITE_REQUIRED" {
		t.Fatalf("SubmitUserInput() error = %v, want invite-required error", err)
	}
	if login.contact != "" || login.challengeToken != "" {
		t.Fatalf("login state contact=%q challenge=%q, want empty", login.contact, login.challengeToken)
	}
}

func TestInlineCodeLoginClassifiesFailures(t *testing.T) {
	verifyErr := sidecar.Error{Category: "InvalidInput", Message: "raw server text"}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		data, _ := json.Marshal(verifyErr)
		json.NewEncoder(w).Encode(sidecar.Response{ProtocolVersion: sidecar.ProtocolVersion, ID: "1", Outcome: sidecar.ResponseOutcome{Status: "error", Data: data}})
	}))
	defer server.Close()
	login := &InlineCodeLogin{SidecarURL: server.URL, Kind: sidecar.AuthContactEmail, contact: "mo@example.com", challengeToken: "token"}

	next, err := login.SubmitUserInput(context.Background(), map[string]string{"verification_code": "000000"})
	if err != nil || next == nil || !strings.Contains(next.Instructions, "wrong or expired") || strings.Contains(next.Instructions, "raw server text") {
		t.Fatalf("wrong code = %+v, %v; want a re-prompt without raw text", next, err)
	}

	verifyErr = sidecar.Error{Category: "RateLimited", Message: "raw"}
	_, err = login.SubmitUserInput(context.Background(), map[string]string{"verification_code": "000000"})
	var respErr bridgev2.RespError
	if !errors.As(err, &respErr) || respErr.ErrCode != "M_LIMIT_EXCEEDED" || strings.Contains(respErr.Err, "raw") {
		t.Fatalf("rate limited = %v, want typed error", err)
	}

	login.SidecarURL = "http://127.0.0.1:1"
	_, err = login.SubmitUserInput(context.Background(), map[string]string{"verification_code": "000000"})
	if !errors.As(err, &respErr) || respErr.ErrCode != "FI.MAU.INLINE.SIDECAR_UNAVAILABLE" {
		t.Fatalf("unreachable adapter = %v, want typed error", err)
	}
}

func TestConnectCompletedLoginCallsNetworkConnectSynchronously(t *testing.T) {
	requestCtx, cancel := context.WithCancel(context.Background())
	cancel()

	client := &recordingLoginClient{}
	connectCompletedLogin(requestCtx, &bridgev2.UserLogin{Client: client})

	if client.connectCalls != 1 {
		t.Fatalf("connectCalls = %d, want 1", client.connectCalls)
	}
	if client.connectCtx == requestCtx {
		t.Fatal("Connect received the cancelable request context")
	}
	if err := client.connectCtx.Err(); err != nil {
		t.Fatalf("Connect context is canceled: %v", err)
	}
}

type recordingLoginClient struct {
	connectCalls int
	connectCtx   context.Context
}

func (client *recordingLoginClient) Connect(ctx context.Context) {
	client.connectCalls++
	client.connectCtx = ctx
}

func (client *recordingLoginClient) Disconnect() {}

func (client *recordingLoginClient) IsLoggedIn() bool { return true }

func (client *recordingLoginClient) LogoutRemote(context.Context) {}

func (client *recordingLoginClient) IsThisUser(context.Context, networkid.UserID) bool {
	return false
}

func (client *recordingLoginClient) GetChatInfo(context.Context, *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	return nil, nil
}

func (client *recordingLoginClient) GetUserInfo(context.Context, *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	return nil, nil
}

func (client *recordingLoginClient) GetCapabilities(context.Context, *bridgev2.Portal) *event.RoomFeatures {
	return &event.RoomFeatures{}
}

func (client *recordingLoginClient) HandleMatrixMessage(context.Context, *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	return nil, nil
}

func writeLoginRPCResult(t *testing.T, w http.ResponseWriter, resultType string, data any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	response := sidecar.Response{
		ProtocolVersion: sidecar.ProtocolVersion,
		ID:              "http-1",
		Outcome: sidecar.ResponseOutcome{
			Status: "ok",
			Data:   mustLoginJSON(t, sidecar.Result{Type: resultType, Data: mustLoginJSON(t, data)}),
		},
	}
	if err := json.NewEncoder(w).Encode(response); err != nil {
		t.Fatalf("encode response: %v", err)
	}
}

func mustLoginJSON(t *testing.T, value any) json.RawMessage {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("marshal json: %v", err)
	}
	return data
}

// loginServer is an adapter that accepts any code for account 42.
func loginServer(t *testing.T) *httptest.Server {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/rpc/auth/verify" {
			http.NotFound(w, r)
			return
		}
		writeLoginRPCResult(t, w, "auth_verify", sidecar.AuthVerifyResult{UserID: 42, AccountNamespace: r.Header.Get("X-Inline-Session-Namespace")})
	}))
	t.Cleanup(server.Close)
	return server
}

func TestLoginAgainKeepsHiddenChatChoice(t *testing.T) {
	for _, choice := range []hiddenDialogsPolicy{hiddenDialogsExclude, hiddenDialogsInclude, ""} {
		t.Run("choice "+string(choice), func(t *testing.T) {
			b := newThreadBridge(t)
			must := mustNoError(t)
			must(b.persistHiddenDialogsOverride(t.Context(), choice))
			b.UserLogin.Metadata.(*UserLoginMetadata).RemovedChats = map[int64]bool{7: true}
			login := &InlineCodeLogin{User: b.UserLogin.User, SidecarURL: loginServer(t).URL, StoreNamespace: "login-new", Kind: sidecar.AuthContactEmail, contact: "mo@example.com", challengeToken: "challenge"}
			step, err := login.SubmitUserInput(t.Context(), map[string]string{"verification_code": "123456"})
			must(err)
			if step.Type != bridgev2.LoginStepTypeComplete {
				t.Fatalf("login did not finish: %+v", step)
			}
			client := step.CompleteParams.UserLogin.Client.(*InlineClient)
			client.Disconnect()
			saved, err := b.UserLogin.Bridge.DB.UserLogin.GetByID(t.Context(), "42")
			must(err)
			meta := saved.Metadata.(*UserLoginMetadata)
			_, override, _ := client.hiddenDialogsSettings()
			if meta.HiddenDialogs != string(choice) || override != choice {
				t.Errorf("saved %q, in use %q, want %q", meta.HiddenDialogs, override, choice)
			}
			// Nothing tells a new login that someone was added back meanwhile.
			if meta.StoreNamespace != "login-new" || len(meta.RemovedChats) != 0 {
				t.Errorf("new login kept old session state: %+v", meta)
			}
		})
	}
}
