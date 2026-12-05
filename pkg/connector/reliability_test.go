package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// recordingMatrix records bridge states and message statuses.
type recordingMatrix struct {
	deliveryTestMatrix
	mu       sync.Mutex
	states   []status.BridgeState
	statuses []bridgev2.MessageStatus
}

func (m *recordingMatrix) BotIntent() bridgev2.MatrixAPI { return &recordingIntent{} }

func (m *recordingMatrix) SendBridgeStatus(_ context.Context, state *status.BridgeState) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.states = append(m.states, *state)
	return nil
}

func (m *recordingMatrix) SendMessageStatus(_ context.Context, ms *bridgev2.MessageStatus, _ *bridgev2.MessageStatusEventInfo) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.statuses = append(m.statuses, *ms)
}

func (m *recordingMatrix) recordedStates() []status.BridgeState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]status.BridgeState(nil), m.states...)
}

func (m *recordingMatrix) recordedStatuses() []bridgev2.MessageStatus {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]bridgev2.MessageStatus(nil), m.statuses...)
}

type recordingIntent struct{ deliveryTestIntent }

func (*recordingIntent) UploadMedia(context.Context, id.RoomID, []byte, string, string) (id.ContentURIString, *event.EncryptedFileInfo, error) {
	return "", nil, errors.New("no media uploads in tests")
}

func testBridgeLogin(t *testing.T) (*bridgev2.Bridge, *bridgev2.UserLogin, *recordingMatrix) {
	t.Helper()
	db := testBridgeDatabase(t)
	matrix := &recordingMatrix{}
	br := bridgev2.NewBridge(db.BridgeID, db.Database, zerolog.Nop(), &bridgeconfig.BridgeConfig{SplitPortals: true}, matrix, &deliveryTestNetwork{}, func(*bridgev2.Bridge) bridgev2.CommandProcessor { return nil })
	br.BackgroundCtx = t.Context()
	if err := db.User.Insert(t.Context(), &database.User{MXID: "@test:example.org"}); err != nil {
		t.Fatal(err)
	}
	if err := db.UserLogin.Insert(t.Context(), &database.UserLogin{ID: "42", UserMXID: "@test:example.org", Metadata: &UserLoginMetadata{}}); err != nil {
		t.Fatal(err)
	}
	login, err := br.GetExistingUserLoginByID(t.Context(), "42")
	if err != nil || login == nil {
		t.Fatalf("load login: %v", err)
	}
	t.Cleanup(login.BridgeState.Destroy)
	return br, login, matrix
}

func shortenConnectRetry(t *testing.T) {
	t.Helper()
	initial, maxDelay := connectRetryInitialDelay, connectRetryMaxDelay
	connectRetryInitialDelay, connectRetryMaxDelay = 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { connectRetryInitialDelay, connectRetryMaxDelay = initial, maxDelay })
}

// statusServer answers /status from next() and fails everything else, which
// is enough for the sync loops to start and idle.
func statusServer(t *testing.T, calls *atomic.Int32, next func(call int32) (sidecar.ClientStatus, bool)) *sidecar.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/status" {
			http.Error(w, "not in this test", http.StatusServiceUnavailable)
			return
		}
		state, ok := next(calls.Add(1))
		if !ok {
			http.Error(w, "adapter starting", http.StatusServiceUnavailable)
			return
		}
		writeConnectorSidecarResult(t, w, "status", sidecar.Status{Status: state})
	}))
	t.Cleanup(server.Close)
	return sidecar.NewClient(server.URL)
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func (ic *InlineClient) runState() (loops, retrying bool) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return ic.runCancel != nil, ic.connectRetry != nil
}

func TestConnectRetriesUntilTheAdapterIsReady(t *testing.T) {
	shortenConnectRetry(t)
	_, login, matrix := testBridgeLogin(t)
	var calls atomic.Int32
	ic := &InlineClient{UserLogin: login, Sidecar: statusServer(t, &calls, func(call int32) (sidecar.ClientStatus, bool) {
		switch {
		case call <= 2:
			return "", false // unreachable
		case call == 3:
			return sidecar.ClientStatus("Connecting"), true
		default:
			return sidecar.StatusConnected, true
		}
	})}
	t.Cleanup(ic.Disconnect)

	ic.Connect(t.Context())
	waitFor(t, "sync loops to start", func() bool {
		loops, retrying := ic.runState()
		return loops && !retrying
	})
	if calls.Load() < 4 {
		t.Fatalf("status calls = %d, want the failed attempts retried", calls.Load())
	}
	ic.Disconnect()
	if loops, retrying := ic.runState(); loops || retrying {
		t.Fatalf("after Disconnect loops=%v retrying=%v", loops, retrying)
	}
	waitFor(t, "connected state", func() bool {
		states := matrix.recordedStates()
		return len(states) > 0 && states[len(states)-1].StateEvent == status.StateConnected
	})
	for _, state := range matrix.recordedStates() {
		if state.UserAction == status.UserActionRestart {
			t.Fatalf("state %+v asks for a restart while the bridge retries on its own", state)
		}
		if state.StateEvent == status.StateTransientDisconnect && strings.Contains(state.Message, "HTTP") {
			t.Fatalf("state message %q exposes raw error text", state.Message)
		}
	}
}

func TestConnectRetryStopsWhenTheSessionNeedsRelogin(t *testing.T) {
	shortenConnectRetry(t)
	_, login, _ := testBridgeLogin(t)
	var calls atomic.Int32
	ic := &InlineClient{UserLogin: login, Sidecar: statusServer(t, &calls, func(call int32) (sidecar.ClientStatus, bool) {
		if call == 1 {
			return "", false
		}
		return sidecar.StatusAuthRequired, true
	})}
	t.Cleanup(ic.Disconnect)

	ic.Connect(t.Context())
	waitFor(t, "retry to stop", func() bool {
		_, retrying := ic.runState()
		return calls.Load() >= 2 && !retrying
	})
	if loops, _ := ic.runState(); loops {
		t.Fatal("sync loops started for a session that needs relogin")
	}
	settled := calls.Load()
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != settled {
		t.Fatal("still retrying after the session needed relogin")
	}
}

func TestDisconnectCancelsAPendingConnectRetry(t *testing.T) {
	shortenConnectRetry(t)
	_, login, _ := testBridgeLogin(t)
	var calls atomic.Int32
	ic := &InlineClient{UserLogin: login, Sidecar: statusServer(t, &calls, func(int32) (sidecar.ClientStatus, bool) {
		return "", false
	})}

	ic.Connect(t.Context())
	waitFor(t, "a retry", func() bool { return calls.Load() >= 2 })
	done := make(chan struct{})
	go func() {
		ic.Disconnect()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Disconnect did not stop the connect retry")
	}
	settled := calls.Load()
	time.Sleep(50 * time.Millisecond)
	if calls.Load() != settled {
		t.Fatal("connect retry kept running after Disconnect")
	}
	if loops, retrying := ic.runState(); loops || retrying {
		t.Fatalf("after Disconnect loops=%v retrying=%v", loops, retrying)
	}
}

func TestEventReconnectBacksOff(t *testing.T) {
	want := []time.Duration{3 * time.Second, 6 * time.Second, 12 * time.Second, 24 * time.Second, 48 * time.Second, time.Minute, time.Minute}
	for i, delay := range want {
		if got := sidecarEventReconnectDelay(i + 1); got != delay {
			t.Fatalf("delay after %d failures = %s, want %s", i+1, got, delay)
		}
	}
}

func TestEventsThatCanNeverSucceedAreAcknowledged(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/rpc/history":
			// The updated message was deleted: history returns the next one.
			writeConnectorSidecarResult(t, w, "history", sidecar.HistoryPage{Messages: []sidecar.MessageRecord{{ChatID: 7, MessageID: 13}}})
		case "/rpc/state/dialogs":
			writeConnectorSidecarResult(t, w, "dialogs", sidecar.DialogsPage{})
		default:
			t.Errorf("unexpected path %s", r.URL.Path)
			http.Error(w, "unexpected", http.StatusInternalServerError)
		}
	}))
	defer server.Close()
	ic := &InlineClient{
		Sidecar:   sidecar.NewClient(server.URL),
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "1"}},
	}

	if err := ic.syncMessageUpsert(t.Context(), 7, 12); err != nil {
		t.Fatalf("upsert of a message no longer in history = %v, want handled", err)
	}
	if err := ic.refreshInlineUserProfile(t.Context(), 99); err != nil {
		t.Fatalf("refresh of a user missing from durable state = %v, want handled", err)
	}
	unknown := &sidecar.EventEnvelope{Event: sidecar.ClientEvent{Type: "FutureLosslessEvent"}}
	if err := ic.handleSidecarEvent(t.Context(), unknown); err != nil {
		t.Fatalf("event type from a newer adapter = %v, want skipped", err)
	}
}

func TestInlineCopyOfMatrixSentTextIsNotAnEdit(t *testing.T) {
	portal := testPortal("7")
	record := func(text string, revision *int64) sidecar.MessageRecord {
		return sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, IsOutgoing: true, Timestamp: 1_700_000_000,
			Content: sidecar.MessageContent{Type: "text", Text: text}, Metadata: sidecar.MessageMetadata{Revision: revision}}
	}
	upsert := func(metadata *MessageMetadata, data sidecar.MessageRecord) bridgev2.UpsertResult {
		t.Helper()
		res, err := upsertExistingInlineMessage(t.Context(), portal, nil, []*database.Message{{ID: makeMessageID(7, 11), Room: portal.PortalKey, Metadata: metadata}}, data)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}

	// Sent from Matrix: Inline's copy (echo, restart recovery or resync).
	sent := matrixSentMetadata(&event.MessageEventContent{MsgType: event.MsgText, Body: "hello"}, "hello")
	if res := upsert(sent, record("hello ", nil)); len(res.SubEvents) != 0 || !res.SaveParts {
		t.Fatalf("Inline copy of a Matrix send = %+v, want saved baseline and no edit", res)
	}
	if sent.InlineFingerprint == "" || sent.MatrixSentTextDigest != "" {
		t.Fatalf("baseline not adopted: %+v", sent)
	}
	if res := upsert(sent, record("hello ", nil)); len(res.SubEvents) != 0 || res.SaveParts {
		t.Fatalf("second identical copy = %+v, want nothing", res)
	}
	revision := int64(2)
	if res := upsert(sent, record("changed in Inline", &revision)); len(res.SubEvents) != 1 {
		t.Fatalf("real Inline edit = %+v, want one edit", res)
	}

	// Inline-originated message, then edited from Matrix.
	original := record("first", nil)
	edited := &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(original), MatrixSentTextDigest: matrixSentTextDigest("second")}
	if res := upsert(edited, record("second", &revision)); len(res.SubEvents) != 0 || !res.SaveParts {
		t.Fatalf("Inline copy of a Matrix edit = %+v, want no edit", res)
	}
	if edited.SourceRevision == nil || *edited.SourceRevision != revision {
		t.Fatalf("source revision = %v, want %d", edited.SourceRevision, revision)
	}

	// Media sent from Matrix: Inline's copy carries the caption separately.
	caption := "look at this"
	media := sidecar.MessageRecord{ChatID: 7, MessageID: 11, SenderID: 42, IsOutgoing: true, Timestamp: 1_700_000_000,
		Content: sidecar.MessageContent{Type: "media", Kind: "photo", URL: "https://cdn.example/1.jpg", Caption: &caption}}
	photo := matrixSentMetadata(&event.MessageEventContent{MsgType: event.MsgImage, Body: "1.jpg", FileName: "1.jpg", URL: "mxc://example.org/1"}, caption)
	if res := upsert(photo, media); len(res.SubEvents) != 0 || !res.SaveParts || photo.MediaIdentity == "" {
		t.Fatalf("Inline copy of a Matrix photo = %+v (identity %q), want baseline and no edit", res, photo.MediaIdentity)
	}

	// Text the server changed on the way in still shows as an edit.
	changed := matrixSentMetadata(&event.MessageEventContent{MsgType: event.MsgText, Body: "hi"}, "hi")
	if res := upsert(changed, record("hi there", nil)); len(res.SubEvents) != 1 {
		t.Fatalf("server-changed text = %+v, want an edit", res)
	}
}

func TestUnconfirmedSendWaitsForInlineAndFailsWithIt(t *testing.T) {
	br, login, matrix := testBridgeLogin(t)
	portal, err := br.GetPortalByKey(t.Context(), networkid.PortalKey{ID: "7", Receiver: "42"})
	if err != nil {
		t.Fatal(err)
	}
	ic := &InlineClient{UserLogin: login, AccountID: "42"}
	send := func(evtID id.EventID, txnID string) *bridgev2.MatrixMessageResponse {
		t.Helper()
		msg := &bridgev2.MatrixMessage{MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: evtID, Sender: "@test:example.org", Timestamp: time.Now().UnixMilli()},
			Portal:  portal,
			Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "hello"},
		}}
		resp, err := ic.matrixSendResponse(msg, 7, &sidecar.MessageMutation{
			Transaction: sidecar.TransactionIdentity{TransactionID: txnID},
			State:       sidecar.TransactionAcked,
		}, "hello")
		if err != nil {
			t.Fatalf("unconfirmed send error = %v, want pending", err)
		}
		return resp
	}

	resp := send("$failed", "sdk-send-failed")
	if !resp.Pending || resp.DB == nil {
		t.Fatalf("response = %+v, want pending with a message to save on echo", resp)
	}
	if meta, _ := resp.DB.Metadata.(*MessageMetadata); meta == nil || meta.MatrixSentTextDigest == "" {
		t.Fatal("pending message has no sent-text digest")
	}
	ic.resolvePendingSend(t.Context(), &sidecar.TransactionEvent{
		Identity: sidecar.TransactionIdentity{TransactionID: "sdk-send-failed"},
		State:    string(sidecar.TransactionFailed),
		Failure:  &sidecar.Failure{Category: "PermissionDenied", Message: "You can't post here"},
	}, sidecar.TransactionFailed)
	statuses := matrix.recordedStatuses()
	if len(statuses) != 1 || statuses[0].Status != event.MessageStatusFail || !strings.Contains(statuses[0].Error(), "You can't post here") {
		t.Fatalf("statuses = %+v, want one failure with Inline's reason", statuses)
	}

	send("$done", "sdk-send-done")
	ic.resolvePendingSend(t.Context(), &sidecar.TransactionEvent{
		Identity: sidecar.TransactionIdentity{TransactionID: "sdk-send-done"},
		State:    string(sidecar.TransactionCompleted),
	}, sidecar.TransactionCompleted)
	if got := len(matrix.recordedStatuses()); got != 1 {
		t.Fatalf("completed send sent %d extra statuses; its echo resolves it", got-1)
	}
	if _, ok := ic.takePendingSend("sdk-send-done"); ok {
		t.Fatal("completed send still tracked")
	}
}
