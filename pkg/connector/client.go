package connector

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/rivo/uniseg"
	"go.mau.fi/util/dbutil"
	"go.mau.fi/util/emojirunes"
	"go.mau.fi/util/ptr"
	"go.mau.fi/util/variationselector"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rs/zerolog"
)

const (
	startupDialogPageLimit    = 100
	startupHistoryLimit       = 20
	dialogSyncRPCBudget       = 45
	dialogPollInterval        = 30 * time.Second
	dialogLiveRefreshInterval = 15 * time.Minute
	dialogRateLimitCooldown   = 2 * time.Minute
	dialogRateLimitMaxDelay   = 15 * time.Minute
	sidecarEventReconnectLag  = 3 * time.Second
	reconciliationPageLimit   = 500
	reconciliationMaxPages    = 10_000
	bridgeRecoveryRPCBudget   = 24
	bridgeRecoveryPassDelay   = 3 * time.Second
	maxInlineMediaDownload    = 100 << 20
	maxInlineAvatarDownload   = 8 << 20
)

// Variables rather than constants so tests can shorten them.
var (
	startupRPCThrottle          = 1200 * time.Millisecond
	connectRetryInitialDelay    = 2 * time.Second
	connectRetryMaxDelay        = 5 * time.Minute
	sidecarEventReconnectMaxLag = time.Minute
)

// A healthy stream drops now and then; only repeated failures are worth
// reporting as a disconnect.
const sidecarEventDisconnectReportAfter = 3

var errInlineRateLimited = errors.New("inline rate limited")
var errBridgeRecoveryIncomplete = errors.New("Inline bridge recovery pass incomplete")

type permanentMediaError struct {
	err error
}

func (err *permanentMediaError) Error() string { return err.err.Error() }
func (err *permanentMediaError) Unwrap() error { return err.err }

func permanentMediaFailure(err error) error {
	if err == nil {
		return nil
	}
	return &permanentMediaError{err: err}
}

func isPermanentMediaFailure(err error) bool {
	var permanent *permanentMediaError
	return errors.As(err, &permanent)
}

var inlineMediaHTTPClient = &http.Client{Timeout: 2 * time.Minute}

type InlineClient struct {
	UserLogin *bridgev2.UserLogin
	AccountID string
	Sidecar   *sidecar.Client

	mu                     sync.RWMutex
	loggedIn               bool
	pendingClear           *historyClearConfirmation
	recentPresses          []id.EventID
	users                  map[int64]sidecar.UserRecord
	dialogs                map[int64]sidecar.DialogRecord
	details                map[int64]struct{}
	pins                   map[int64][]int64
	history                map[int64]int64
	historyLoaded          map[int64]struct{}
	storeNamespace         string
	lastSidecarSequence    uint64
	sidecarEventGeneration string
	bridgeStateVersion     uint32
	bridgeRecoveryCursor   int64
	dialogSyncCursor       string
	hiddenDialogsDefault   hiddenDialogsPolicy
	hiddenDialogsOverride  hiddenDialogsPolicy
	metadataSaveMu         sync.Mutex
	comparingEdits         atomic.Int64 // chat dialog sync is comparing; cleared if it is hidden
	workspaceStateMu       sync.Mutex
	navigationMu           sync.Mutex
	identityRetryCursor    int64
	chatSummaryCursor      int64
	readProjectionMu       sync.Mutex
	readProjectionCursor   int64
	readProjectionAttempts map[int64]time.Time

	refusedRooms sync.Map // Matrix room IDs with a refusal notice pending or sent for this login

	copiesMu sync.Mutex
	copies   map[*historyCopy]struct{} // history on its way to Matrix

	pendingSendsMu sync.Mutex
	pendingSends   map[networkid.TransactionID]pendingSend

	emojiAssets            *emojiAssets
	workspaceAvatarInRooms bool
	bridgePresence         bool
	presenceDisabled       bool
	presence               map[int64]ghostPresence
	dmOnly                 bool
	muteChannelsByDefault  bool
	archiveToLowPriority   bool
	names                  *nameTemplates
	seededMutes            map[int64]time.Time
	pendingTags            map[int64]event.RoomTag
	behindThreads          map[int64]networkid.MessageID
	threadCursor           int64
	replyThreads           map[networkid.MessageID]int64 // original message to reply thread
	failedThreadLookups    map[int64]time.Time

	workspaceAdminsMu sync.Mutex
	workspaceAdmins   map[int64]map[int64]bool

	runCancel    context.CancelFunc
	connectRetry *connectRetryRun
	wg           sync.WaitGroup
}

var _ bridgev2.NetworkAPI = (*InlineClient)(nil)
var _ bridgev2.NetworkAPIWithUserID = (*InlineClient)(nil)
var _ bridgev2.BackfillingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.EditHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.RedactionHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.ReactionHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.ReadReceiptHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.MarkedUnreadHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.MuteHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.ChatViewingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.TypingHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.RoomNameHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.MembershipHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.DeleteChatHandlingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.IdentifierResolvingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.GhostDMCreatingNetworkAPI = (*InlineClient)(nil)
var _ bridgev2.GroupCreatingNetworkAPI = (*InlineClient)(nil)

func (ic *InlineClient) Connect(ctx context.Context) {
	ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnecting})
	switch ic.connectAttempt(ctx, 1) {
	case connectReady:
		ic.startSidecarLoops(ctx)
	case connectNotReady:
		ic.startConnectRetry(ctx)
	}
}

type connectOutcome int

const (
	// connectNotReady: the adapter isn't reachable or ready yet. No user action
	// helps, so keep trying.
	connectNotReady connectOutcome = iota
	connectReady
	// connectStopped: the session needs a new login.
	connectStopped
)

// connectRetryRun is one background retry of Connect. Disconnect cancels it.
type connectRetryRun struct {
	cancel context.CancelFunc
}

func (ic *InlineClient) connectAttempt(ctx context.Context, attempt int) connectOutcome {
	log := ic.loginLog().With().Int("connect_attempt", attempt).Logger()
	current, err := ic.Sidecar.Status(ctx)
	if err != nil {
		ic.setLoggedIn(false)
		log.Warn().Err(err).Msg("Inline adapter is unreachable; will retry connecting")
		ic.sendConnectRetryState("inline-sidecar-unreachable", "Waiting for the Inline adapter to start")
		return connectNotReady
	}
	if current.Status == sidecar.StatusDisconnected {
		current, err = ic.Sidecar.Resume(ctx)
		if err != nil {
			ic.setLoggedIn(false)
			log.Warn().Err(err).Msg("Inline session resume failed; will retry connecting")
			ic.sendConnectRetryState("inline-sidecar-resume-failed", "Waiting for the Inline session to resume")
			return connectNotReady
		}
	}

	switch current.Status {
	case sidecar.StatusConnected:
		ic.setLoggedIn(true)
		ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
		ic.ensureRemoteProfile(ctx)
		return connectReady
	case sidecar.StatusReconnecting:
		ic.setLoggedIn(true)
		ic.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateTransientDisconnect,
			Error:      "inline-sidecar-reconnecting",
			Message:    "Inline sidecar is reconnecting",
		})
		ic.ensureRemoteProfile(ctx)
		return connectReady
	case sidecar.StatusAuthRequired, sidecar.StatusAuthExpired, sidecar.StatusLoggedOut:
		ic.setLoggedIn(false)
		ic.markBadCredentials("inline-auth-required", "Inline session needs relogin")
		return connectStopped
	default:
		ic.setLoggedIn(false)
		log.Info().Str("sidecar_status", string(current.Status)).Msg("Inline session isn't connected yet; will retry connecting")
		ic.sendConnectRetryState("inline-not-connected", "Waiting for Inline to connect")
		return connectNotReady
	}
}

func (ic *InlineClient) sendConnectRetryState(code status.BridgeStateErrorCode, message string) {
	ic.UserLogin.BridgeState.Send(status.BridgeState{
		StateEvent: status.StateTransientDisconnect,
		Error:      code,
		Message:    message,
	})
}

func (ic *InlineClient) startConnectRetry(ctx context.Context) {
	ic.mu.Lock()
	if ic.runCancel != nil || ic.connectRetry != nil {
		ic.mu.Unlock()
		return
	}
	retryCtx, cancel := context.WithCancel(ctx)
	run := &connectRetryRun{cancel: cancel}
	ic.connectRetry = run
	ic.wg.Add(1)
	ic.mu.Unlock()

	go ic.retryConnect(ctx, retryCtx, run)
}

// retryConnect keeps trying with exponential backoff until the adapter is
// ready (then starts the sync loops) or the session needs a new login.
func (ic *InlineClient) retryConnect(parent, ctx context.Context, run *connectRetryRun) {
	defer ic.wg.Done()
	defer run.cancel()
	delay := connectRetryInitialDelay
	for attempt := 2; ; attempt++ {
		select {
		case <-ctx.Done():
			ic.endConnectRetry(run)
			return
		case <-time.After(delay):
		}
		switch ic.connectAttempt(ctx, attempt) {
		case connectReady:
			ic.startSidecarLoopsFor(parent, run)
			return
		case connectStopped:
			ic.endConnectRetry(run)
			return
		}
		delay = min(delay*2, connectRetryMaxDelay)
	}
}

func (ic *InlineClient) endConnectRetry(run *connectRetryRun) {
	ic.mu.Lock()
	if ic.connectRetry == run {
		ic.connectRetry = nil
	}
	ic.mu.Unlock()
}

func (ic *InlineClient) Disconnect() {
	ic.mu.Lock()
	ic.pendingClear = nil
	cancel := ic.runCancel
	ic.runCancel = nil
	retry := ic.connectRetry
	ic.connectRetry = nil
	ic.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if retry != nil {
		retry.cancel()
	}
	ic.wg.Wait()
}

func (ic *InlineClient) IsLoggedIn() bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return ic.loggedIn
}

func (ic *InlineClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	if parsed, err := parseInlineUserID(string(userID)); err == nil {
		userID = makeUserID(strconv.FormatInt(parsed, 10))
	}
	return string(userID) == ic.AccountID || string(userID) == string(ic.UserLogin.ID)
}

func (ic *InlineClient) GetUserID() networkid.UserID {
	if strings.TrimSpace(ic.AccountID) != "" {
		return makeUserID(ic.AccountID)
	}
	if ic.UserLogin != nil && ic.UserLogin.ID != "" {
		return networkid.UserID(ic.UserLogin.ID)
	}
	return ""
}

func (ic *InlineClient) GetChatInfo(ctx context.Context, portal *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
	if info, handled, err := ic.workspacePortalInfo(portal); handled {
		return info, err
	}
	chatID, err := chatIDFromPortal(portal)
	if err != nil {
		return nil, err
	}
	name := optionalString(string(portal.ID))
	if dialog, ok := ic.cachedDialog(chatID); ok {
		if displayName := ic.names.chatName(dialog); displayName != "" {
			name = optionalString(displayName)
		}
		if isDMDialog(dialog) {
			return ic.chatInfoForPortal(ctx, portal, ic.chatInfoForDialog(ctx, dialog, name))
		}
	}
	info, err := ic.chatInfoForChat(ctx, chatID, name)
	if err != nil {
		if dialog, ok := ic.cachedDialog(chatID); ok {
			return ic.chatInfoForPortal(ctx, portal, ic.chatInfoForDialog(ctx, dialog, name))
		}
		return nil, err
	}
	return ic.chatInfoForPortal(ctx, portal, info)
}

func (ic *InlineClient) GetUserInfo(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.UserInfo, error) {
	if userID, err := strconv.ParseInt(string(ghost.ID), 10, 64); err == nil {
		if user, ok := ic.cachedUser(userID); ok {
			return ic.userInfoFromRecord(user), nil
		}
	}
	name := string(ghost.ID)
	return &bridgev2.UserInfo{Name: &name}, nil
}

func (ic *InlineClient) GetCapabilities(ctx context.Context, portal *bridgev2.Portal) *event.RoomFeatures {
	features := &event.RoomFeatures{
		// Clients cache features by ID: bump the date when they change.
		ID:            "chat.inline.capabilities.2026_12_28_1+dm",
		MaxTextLength: maxInlineTextUTF16Units,
		Formatting: event.FormattingFeatureMap{
			event.FmtBold: event.CapLevelFullySupported, event.FmtItalic: event.CapLevelFullySupported, event.FmtUnderline: event.CapLevelFullySupported, event.FmtStrikethrough: event.CapLevelFullySupported, event.FmtInlineCode: event.CapLevelFullySupported, event.FmtCodeBlock: event.CapLevelFullySupported, event.FmtSyntaxHighlighting: event.CapLevelFullySupported, event.FmtInlineLink: event.CapLevelFullySupported, event.FmtUserLink: event.CapLevelPartialSupport,
			event.FmtBlockquote: event.CapLevelFullySupported,
			event.FmtTable:      event.CapLevelPartialSupport, event.FmtCustomEmoji: event.CapLevelPartialSupport, event.FmtSuperscript: event.CapLevelPartialSupport,
			// Lists become written markers and headings bold lines.
			event.FmtUnorderedList: event.CapLevelPartialSupport, event.FmtOrderedList: event.CapLevelPartialSupport, event.FmtListStart: event.CapLevelPartialSupport, event.FmtHeaders: event.CapLevelPartialSupport,
		},
		// A location arrives in Inline as a map link.
		LocationMessage: event.CapLevelPartialSupport,
		File: event.FileFeatureMap{
			event.MsgImage: {
				// Other images arrive converted to JPEG, or as files.
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"image/jpeg": event.CapLevelFullySupported,
					"image/png":  event.CapLevelFullySupported,
					"image/*":    event.CapLevelPartialSupport,
				},
				Caption:          event.CapLevelFullySupported,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
			event.MsgVideo: {
				// Other videos arrive as files.
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"video/mp4": event.CapLevelFullySupported,
					"video/*":   event.CapLevelPartialSupport,
				},
				Caption:          event.CapLevelFullySupported,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
			event.MsgAudio: {
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"audio/*": event.CapLevelFullySupported,
				},
				Caption:          event.CapLevelPartialSupport,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
			event.CapMsgVoice: {
				// Other recordings arrive as audio files.
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"audio/ogg":   event.CapLevelFullySupported,
					"audio/mp4":   event.CapLevelFullySupported,
					"audio/x-m4a": event.CapLevelFullySupported,
					"audio/*":     event.CapLevelPartialSupport,
				},
				Caption:          event.CapLevelPartialSupport,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
			event.CapMsgGIF: {
				// Other videos arrive as files.
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"video/mp4": event.CapLevelFullySupported,
					"video/*":   event.CapLevelPartialSupport,
				},
				Caption:          event.CapLevelFullySupported,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
			event.CapMsgSticker: {
				// Other images arrive converted to PNG, or as files.
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"image/png":  event.CapLevelFullySupported,
					"image/jpeg": event.CapLevelFullySupported,
					"image/*":    event.CapLevelPartialSupport,
				},
				Caption: event.CapLevelRejected,
				MaxSize: int64(maxInlineMediaDownload),
			},
			event.MsgFile: {
				MimeTypes: map[string]event.CapabilitySupportLevel{
					"*/*": event.CapLevelFullySupported,
				},
				Caption:          event.CapLevelFullySupported,
				MaxCaptionLength: maxInlineTextUTF16Units,
				MaxSize:          int64(maxInlineMediaDownload),
			},
		},
		Reply:  event.CapLevelPartialSupport,
		Thread: event.CapLevelFullySupported,
		// Inline has no poll message yet.
		Poll:     event.CapLevelRejected,
		Edit:     event.CapLevelFullySupported,
		Delete:   event.CapLevelFullySupported,
		Reaction: event.CapLevelFullySupported,
		// Inline only accepts a single Unicode emoji as a reaction.
		CustomEmojiReactions: false,
		ReadReceipts:         true,
		TypingNotifications:  true,
		MarkAsUnread:         true,
	}
	if portal != nil && portal.OtherUserID == "" {
		features.ID = "chat.inline.capabilities.2026_12_28_1+group"
		features.State = event.StateFeatureMap{
			event.StateRoomName.Type: {Level: event.CapLevelFullySupported},
		}
		features.MemberActions = event.MemberFeatureMap{
			event.MemberActionInvite:       event.CapLevelFullySupported,
			event.MemberActionKick:         event.CapLevelFullySupported,
			event.MemberActionRevokeInvite: event.CapLevelFullySupported,
		}
		// Inline has no personal thread delete: deleting removes the thread for
		// every participant, so only the for-everyone option is offered.
		features.DeleteChat = false
		features.DeleteChatForEveryone = true
	}
	return features
}

func (ic *InlineClient) ResolveIdentifier(ctx context.Context, identifier string, createChat bool) (*bridgev2.ResolveIdentifierResponse, error) {
	return ic.resolveInlineIdentifier(ctx, identifier, createChat)
}

func (ic *InlineClient) CreateChatWithGhost(ctx context.Context, ghost *bridgev2.Ghost) (*bridgev2.CreateChatResponse, error) {
	if ghost == nil {
		return nil, fmt.Errorf("missing Inline ghost")
	}
	userID, err := parseInlineUserID(string(ghost.ID))
	if err != nil {
		return nil, err
	}
	return ic.createDMWithUserID(ctx, userID)
}

func (ic *InlineClient) CreateGroup(ctx context.Context, params *bridgev2.GroupCreateParams) (*bridgev2.CreateChatResponse, error) {
	return ic.createInlineGroup(ctx, params)
}

func (ic *InlineClient) HandleMatrixMessage(ctx context.Context, msg *bridgev2.MatrixMessage) (*bridgev2.MatrixMessageResponse, error) {
	if msg == nil || msg.Content == nil {
		return nil, unsupportedMatrixOperation(fmt.Errorf("missing Matrix message"))
	}
	if msg.ReplyTo == nil && msg.Content.RelatesTo.GetNonFallbackReplyTo() != "" {
		return nil, missingReplyTarget()
	}
	var send func(context.Context, *bridgev2.MatrixMessage, int64, *int64) (*bridgev2.MatrixMessageResponse, error)
	switch effectiveMatrixMessageType(msg.Content) {
	case event.MsgText:
		send = ic.handleMatrixTextMessage
	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile, event.CapMsgSticker:
		send = ic.handleMatrixMediaMessage
	case event.MsgLocation:
		send = ic.handleMatrixLocationMessage
	default:
		return nil, bridgev2.ErrUnsupportedMessageType
	}
	chatID, err := ic.matrixMessageChat(ctx, msg)
	if err != nil {
		return nil, err
	}
	reply, err := ic.quotedMessage(msg, chatID)
	if err != nil {
		return nil, unsupportedMatrixOperation(err)
	}
	return send(ctx, msg, chatID, reply)
}

// handleMatrixLocationMessage sends a location as a map link, since Inline has
// no location message. Inline shows its usual link preview for it.
func (ic *InlineClient) handleMatrixLocationMessage(ctx context.Context, msg *bridgev2.MatrixMessage, chatID int64, reply *int64) (*bridgev2.MatrixMessageResponse, error) {
	var source event.Content
	if msg.Event != nil {
		source = msg.Event.Content
	}
	text, err := matrixLocationText(msg.Content, source, msg.OrigSender != nil)
	if err != nil {
		return nil, unsupportedMatrixOperation(err)
	}
	mutation, err := ic.Sidecar.SendText(ctx, sidecar.SendTextRequest{Peer: sidecar.ChatPeer(chatID), Text: text, ExternalID: matrixExternalID(msg), RandomID: matrixRandomID(msg), ReplyToMessageID: reply})
	if err != nil {
		return nil, inlineMutationError(actionSend, err)
	}
	return ic.matrixSendResponse(msg, chatID, mutation, text)
}

func (ic *InlineClient) handleMatrixTextMessage(ctx context.Context, msg *bridgev2.MatrixMessage, chatID int64, reply *int64) (*bridgev2.MatrixMessageResponse, error) {
	text, entities, err := matrixTextToInline(msg.Content, false, ic.matrixMentionResolver, ic.matrixMessageLinkResolver(ctx, msg.Portal))
	if err != nil {
		return nil, unsupportedMatrixOperation(err)
	}
	request := sidecar.SendTextRequest{Peer: sidecar.ChatPeer(chatID), Text: text, Entities: entities, ExternalID: matrixExternalID(msg), RandomID: matrixRandomID(msg), ReplyToMessageID: reply}
	mutation, err := ic.Sidecar.SendText(ctx, request)
	if err != nil {
		return nil, inlineMutationError(actionSend, err)
	}
	return ic.matrixSendResponse(msg, chatID, mutation, text)
}

func (ic *InlineClient) handleMatrixMediaMessage(ctx context.Context, msg *bridgev2.MatrixMessage, chatID int64, reply *int64) (*bridgev2.MatrixMessageResponse, error) {
	sticker := msg.Content.MsgType == event.CapMsgSticker
	var caption string
	var entities []sidecar.MessageEntityRecord
	var err error
	if !sticker {
		// A sticker's body describes it; it isn't a caption.
		caption, entities, err = matrixTextToInline(msg.Content, true, ic.matrixMentionResolver, ic.matrixMessageLinkResolver(ctx, msg.Portal))
		if err != nil {
			return nil, unsupportedMatrixOperation(err)
		}
	}
	data, err := ic.downloadMatrixMedia(ctx, msg.Content)
	if err == nil && caption == "" && isMatrixVCard(msg.Content) {
		// Inline has no contact message: a readable caption keeps the card
		// useful without opening the file.
		caption, entities = vCardCaption(data), nil
	}
	if err != nil {
		status := event.MessageStatusRetriable
		if isPermanentMediaFailure(err) {
			status = event.MessageStatusFail
		}
		return nil, bridgev2.WrapErrorInStatus(fmt.Errorf("failed to download Matrix media: %w", err)).WithStatus(status).WithIsCertain(true).WithSendNotice(true).WithErrorReason(event.MessageStatusGenericError).WithMessage("The bridge couldn't download this file from Matrix.")
	}
	kind, fileName, mimeType := sidecarUploadKindForMatrix(msg.Content), sanitizeMatrixFileName(msg.Content.GetFileName()), matrixMediaMimeType(msg.Content)
	var photo preparedPhoto
	if kind == "video" && fileName != "" && !strings.EqualFold(path.Ext(fileName), ".mp4") {
		// Inline refuses a video whose name doesn't end in .mp4. Keep the rest,
		// as a name like "Trip 12.05" only looks like it has an extension.
		fileName += ".mp4"
	}
	if kind == "photo" {
		var ok bool
		if photo, ok = preparePhoto(data, fileName); ok {
			data, fileName, mimeType = photo.Data, photo.FileName, photo.MimeType
			if !photo.fitsInline() {
				kind = "document"
			}
		} else {
			kind = "document"
		}
	}
	request := sidecar.UploadRequest{Peer: sidecar.ChatPeer(chatID), Kind: kind, FileName: optionalString(fileName), MimeType: optionalString(mimeType), SizeBytes: uint64Ptr(uint64(len(data))), Caption: nonemptyCaption(caption), Entities: entities, ExternalID: matrixExternalID(msg), RandomID: matrixRandomID(msg), ReplyToMessageID: reply}
	if msg.Content.Info != nil {
		request.Width = uint32PtrFromInt(msg.Content.Info.Width)
		request.Height = uint32PtrFromInt(msg.Content.Info.Height)
		request.DurationMS = uint64PtrFromInt(msg.Content.Info.Duration)
	}
	applyMatrixMediaPresentation(&request, msg.Content)
	if photo.Width > 0 && photo.Height > 0 {
		request.Width, request.Height = uint32PtrFromInt(photo.Width), uint32PtrFromInt(photo.Height)
	}
	mutation, err := ic.Sidecar.Upload(ctx, request, data)
	if err != nil {
		return nil, inlineMutationError(actionSend, err)
	}
	return ic.matrixSendResponse(msg, chatID, mutation, caption)
}

func (ic *InlineClient) matrixSendResponse(msg *bridgev2.MatrixMessage, chatID int64, mutation *sidecar.MessageMutation, sentText string) (*bridgev2.MatrixMessageResponse, error) {
	if mutation == nil {
		return nil, unconfirmedSendError(errors.New("Inline sidecar send returned an empty mutation"))
	}
	switch mutation.State {
	case sidecar.TransactionFailed, sidecar.TransactionCancelled:
		return nil, failedTransactionError(mutation.State, mutation.Failure)
	case sidecar.TransactionQueued, sidecar.TransactionSent, sidecar.TransactionAcked:
		txnID := networkid.TransactionID(mutation.Transaction.TransactionID)
		if msg == nil || msg.Event == nil || msg.Portal == nil || txnID == "" {
			return nil, bridgev2.WrapErrorInStatus(fmt.Errorf("Inline send %q is not final yet", txnID)).
				WithMessage("Inline hasn't confirmed this message yet").
				WithIsCertain(false).
				WithSendNotice(false).
				WithErrorReason(event.MessageStatusGenericError)
		}
		// Inline's copy of the message (matched by transaction) or a failed
		// transaction resolves the Matrix event; the outgoing timeout bounds it.
		pending := &database.Message{
			SenderID:  ic.GetUserID(),
			Timestamp: time.Now(),
			Metadata:  matrixSentMetadata(msg.Content, sentText),
		}
		msg.AddPendingToSave(pending, txnID, nil)
		ic.trackPendingSend(txnID, msg, chatID)
		return &bridgev2.MatrixMessageResponse{DB: pending, Pending: true}, nil
	case sidecar.TransactionCompleted:
		if mutation.MessageID == nil {
			return nil, unconfirmedSendError(errors.New("completed Inline send did not include a message ID"))
		}
	default:
		return nil, unconfirmedSendError(fmt.Errorf("Inline sidecar send returned unknown transaction state %q", mutation.State))
	}

	txnID := networkid.TransactionID(mutation.Transaction.TransactionID)
	if txnID != "" {
		msg.AddPendingToIgnore(txnID)
	}

	return &bridgev2.MatrixMessageResponse{
		DB: &database.Message{
			ID:        makeMessageID(chatID, *mutation.MessageID),
			Metadata:  matrixSentMetadata(msg.Content, sentText),
			SenderID:  ic.GetUserID(),
			Timestamp: time.Now(),
		},
		RemovePending: txnID,
	}, nil
}

func (ic *InlineClient) HandleMatrixEdit(ctx context.Context, msg *bridgev2.MatrixEdit) error {
	if msg == nil || msg.Content == nil {
		return unsupportedMatrixOperation(fmt.Errorf("missing Matrix edit"))
	}
	chatID, messageID, err := ic.validatedTarget(msg.Portal, msg.EditTarget)
	if err != nil {
		return unsupportedMatrixOperation(err)
	}
	metadata, _ := msg.EditTarget.Metadata.(*MessageMetadata)
	original, err := ic.originalEditContent(ctx, msg, metadata)
	if err != nil {
		return bridgev2.WrapErrorInStatus(err).WithStatus(event.MessageStatusRetriable).WithIsCertain(true).WithSendNotice(true).WithErrorReason(event.MessageStatusGenericError).WithMessage("The bridge couldn't load the original message to edit it.")
	}
	if metadata.matrixBodyWasCut(original.Body) {
		return unsupportedMatrixOperation(errors.New("This message was cut off in Matrix. Please edit it in Inline."))
	}
	caption := false
	switch effectiveMatrixMessageType(msg.Content) {
	case event.MsgText:
		if original.URL != "" || original.File != nil {
			return unsupportedMatrixOperation(fmt.Errorf("an attachment must be edited as an attachment caption"))
		}
	case event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile:
		if err := validateCaptionEdit(original, msg.Content); err != nil {
			return unsupportedMatrixOperation(err)
		}
		caption = true
	default:
		return bridgev2.ErrUnsupportedMessageType
	}
	text, entities, err := matrixTextToInline(msg.Content, caption, ic.matrixMentionResolver, ic.matrixMessageLinkResolver(ctx, msg.Portal))
	if err != nil {
		return unsupportedMatrixOperation(err)
	}
	if err := ic.Sidecar.EditMessage(ctx, sidecar.EditMessageRequest{ChatID: chatID, MessageID: messageID, Text: text, Entities: entities, ExternalID: matrixEventExternalID(msg.Event)}); err != nil {
		return inlineMutationError(actionEdit, err)
	}
	if metadata == nil {
		metadata = &MessageMetadata{}
		msg.EditTarget.Metadata = metadata
	}
	metadata.recordMatrixSend(msg.Content, text)
	msg.EditTarget.EditCount++
	return nil
}

func (ic *InlineClient) HandleMatrixMessageRemove(ctx context.Context, msg *bridgev2.MatrixMessageRemove) error {
	if msg == nil {
		return unsupportedMatrixOperation(errors.New("missing Inline redaction target"))
	}
	chatID, messageID, err := ic.validatedTarget(msg.Portal, msg.TargetMessage)
	if err != nil {
		return untargetableError(fmt.Errorf("Inline redaction target is invalid: %w", err))
	}
	if err := ic.Sidecar.DeleteMessage(ctx, sidecar.DeleteMessageRequest{
		ChatID:     chatID,
		MessageID:  messageID,
		ExternalID: matrixEventExternalID(msg.Event),
	}); err != nil {
		return inlineMutationError(actionDelete, err)
	}
	return nil
}

func (ic *InlineClient) PreHandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (bridgev2.MatrixReactionPreResponse, error) {
	reaction := normalizeReaction(msg.Content.RelatesTo.Key)
	if reaction == "" {
		return bridgev2.MatrixReactionPreResponse{}, unsupportedMatrixOperation(errors.New("Inline reactions require a non-empty emoji"))
	}
	if strings.HasPrefix(reaction, "mxc://") {
		return bridgev2.MatrixReactionPreResponse{}, unsupportedMatrixOperation(errors.New("Inline doesn't support custom emoji reactions"))
	}
	return bridgev2.MatrixReactionPreResponse{
		SenderID: ic.GetUserID(),
		EmojiID:  networkid.EmojiID(reaction),
		Emoji:    reaction,
	}, nil
}

func (ic *InlineClient) HandleMatrixReaction(ctx context.Context, msg *bridgev2.MatrixReaction) (*database.Reaction, error) {
	if msg == nil || msg.Content == nil {
		return nil, unsupportedMatrixOperation(errors.New("missing Inline reaction target"))
	}
	chatID, messageID, err := ic.validatedTarget(msg.Portal, msg.TargetMessage)
	if err != nil {
		return nil, untargetableError(fmt.Errorf("Inline reaction target is invalid: %w", err))
	}
	reaction := normalizeReaction(msg.Content.RelatesTo.Key)
	if err := ic.Sidecar.React(ctx, sidecar.ReactRequest{
		ChatID:     chatID,
		MessageID:  messageID,
		Reaction:   reaction,
		Remove:     false,
		ExternalID: matrixEventExternalID(msg.Event),
	}); err != nil {
		return nil, inlineMutationError(actionReact, err)
	}
	return &database.Reaction{}, nil
}

func (ic *InlineClient) HandleMatrixReactionRemove(ctx context.Context, msg *bridgev2.MatrixReactionRemove) error {
	if msg == nil || msg.TargetReaction == nil {
		return unsupportedMatrixOperation(errors.New("missing Inline reaction removal target"))
	}
	target := &database.Message{ID: msg.TargetReaction.MessageID, Room: msg.TargetReaction.Room}
	if ic.bridgeReady() {
		// The reaction doesn't say whether its message is in a thread.
		if bridged, err := ic.UserLogin.Bridge.DB.Message.GetPartByID(ctx, msg.TargetReaction.Room.Receiver, target.ID, msg.TargetReaction.MessagePartID); err != nil {
			return inlineMutationError(actionReact, err)
		} else if bridged != nil {
			target = bridged
		}
	}
	chatID, messageID, err := ic.validatedTarget(msg.Portal, target)
	if err != nil {
		return untargetableError(fmt.Errorf("Inline reaction remove target is invalid: %w", err))
	}
	reaction := strings.TrimSpace(string(msg.TargetReaction.EmojiID))
	if reaction == "" {
		reaction = strings.TrimSpace(msg.TargetReaction.Emoji)
	}
	if reaction == "" {
		return untargetableError(errors.New("Inline reaction remove is missing emoji metadata"))
	}
	if err := ic.Sidecar.React(ctx, sidecar.ReactRequest{
		ChatID:     chatID,
		MessageID:  messageID,
		Reaction:   reaction,
		Remove:     true,
		ExternalID: matrixEventExternalID(msg.Event),
	}); err != nil {
		return inlineMutationError(actionReact, err)
	}
	return nil
}

func (ic *InlineClient) HandleMatrixReadReceipt(ctx context.Context, msg *bridgev2.MatrixReadReceipt) error {
	if msg == nil {
		return errors.New("missing Inline read receipt")
	}
	if msg.ExactMessage == nil {
		return nil
	} // An unknown receipt must not mean read everything.
	chatID, messageID, err := ic.validatedTarget(msg.Portal, msg.ExactMessage)
	if err != nil {
		return fmt.Errorf("invalid Inline read receipt target: %w", err)
	}
	room := ic.newReadScope(msg.Portal.PortalKey, portalChatID(msg.Portal.PortalKey), "")
	if chatID == room.chatID {
		if msg.Receipt.IsThread() || msg.ExactMessage.ThreadRoot != "" || ic.removedFromChat(chatID) {
			// Opening a thread shows its original message, not the rest of the chat.
			return nil
		}
		return ic.readInlineChat(ctx, msg, room, messageID)
	}
	// Only the conversation containing the event was observed. In particular,
	// an unthreaded receipt on a reply must never acknowledge its parent too.
	if msg.Receipt.ThreadID == event.ReadReceiptThreadMain || ic.removedFromChat(chatID) {
		return nil
	}
	dialog, listed := ic.cachedDialog(chatID)
	anchor, _ := knownReplyThread(chatID, dialog, nil)
	if !listed || anchor == nil || anchor.ParentChatID != room.chatID ||
		makeMessageID(anchor.ParentChatID, anchor.ParentMessageID) != msg.ExactMessage.ThreadRoot {
		// Reading a reply must never open an unlisted conversation in Inline.
		return nil
	}
	thread, err := ic.threadReadScope(ctx, room.key, chatID, msg.ExactMessage.ThreadRoot)
	if err != nil {
		return err
	}
	if msg.Receipt.IsThread() && id.EventID(msg.Receipt.ThreadID) != thread.threadRoot {
		return nil
	}
	return ic.readInlineChat(ctx, msg, thread, messageID)
}

// readInlineChat marks only the chat of the targeted Matrix event.
func (ic *InlineClient) readInlineChat(ctx context.Context, msg *bridgev2.MatrixReadReceipt, scope readScope, messageID int64) error {
	messageID, err := ic.verifySourceReadReceipt(ctx, msg, scope, messageID)
	if err != nil || messageID == 0 {
		return err
	}
	if err := ic.Sidecar.Read(ctx, sidecar.ReadRequest{ChatID: scope.chatID, MaxMessageID: &messageID}); err != nil {
		return fmt.Errorf("Inline sidecar read failed: %w", err)
	}
	return nil
}

func (ic *InlineClient) HandleMarkedUnread(ctx context.Context, msg *bridgev2.MatrixMarkedUnread) error {
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		return err
	}
	if err := ic.Sidecar.SetMarkedUnread(ctx, sidecar.SetMarkedUnreadRequest{
		ChatID: chatID,
		Unread: msg.Content.Unread,
	}); err != nil {
		return fmt.Errorf("Inline sidecar marked-unread update failed: %w", err)
	}
	return nil
}

func (ic *InlineClient) HandleMute(ctx context.Context, msg *bridgev2.MatrixMute) error {
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		return err
	}
	duration := msg.Content.GetMuteDuration()
	if duration > 0 {
		return fmt.Errorf("Inline does not support expiring per-chat mutes")
	}
	if duration < 0 && ic.takeSeededMute(chatID) {
		// The mute the bridge set when it made the room, not a user choice.
		return nil
	}
	// An unmute is the user's, so the next mute is too and not the bridge's echo.
	ic.takeSeededMute(chatID)
	var mode *sidecar.DialogNotificationMode
	if duration < 0 {
		muted := sidecar.DialogNotificationNone
		mode = &muted
	}
	if err := ic.Sidecar.UpdateDialogNotifications(ctx, sidecar.UpdateDialogNotificationsRequest{
		ChatID: chatID,
		Mode:   mode,
	}); err != nil {
		return fmt.Errorf("Inline sidecar notification update failed: %w", err)
	}
	return nil
}

func (ic *InlineClient) HandleMatrixRoomName(ctx context.Context, msg *bridgev2.MatrixRoomName) (changed bool, err error) {
	if msg.Portal == nil || msg.Portal.OtherUserID != "" {
		return false, bridgev2.ErrRoomMetadataNotSupported
	}
	defer func() {
		if err != nil && !msg.IsStateRequest {
			msg.Portal.NameSet = false
			msg.Portal.UpdateInfo(ctx, &bridgev2.ChatInfo{Name: &msg.Portal.Name}, ic.UserLogin, nil, time.Time{})
		}
	}()
	name := strings.TrimSpace(msg.Content.Name)
	if name == "" {
		return false, unsupportedMatrixOperation(errors.New("Inline thread names cannot be empty"))
	}
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		return false, err
	}
	dialog, _, err := ic.dialogState(ctx, chatID)
	if err != nil {
		return false, inlineMutationError(actionChat, err)
	}
	title, emoji := ic.names.chatTitle(name, dialog)
	if title == "" {
		title, emoji = splitRoomName(name, msg.Portal.Name, optionalStringValue(dialog.Emoji))
	}
	if title == "" {
		return false, unsupportedMatrixOperation(errors.New("Inline thread names cannot be empty"))
	}
	if err := ic.Sidecar.UpdateChatInfo(ctx, sidecar.UpdateChatInfoRequest{ChatID: chatID, Title: &title, Emoji: emoji}); err != nil {
		return false, inlineMutationError(actionChat, err)
	}
	if emoji != nil {
		ic.updateCachedDialog(chatID, func(dialog *sidecar.DialogRecord) {
			dialog.Emoji = emoji
		})
	}
	msg.Portal.Name = name
	msg.Portal.NameSet = true
	return true, nil
}

func splitRoomName(name, oldName, icon string) (string, *string) {
	previous, _, _, _ := uniseg.FirstGraphemeClusterInString(oldName, -1)
	first, rest, width, _ := uniseg.FirstGraphemeClusterInString(name, -1)
	if icon != "" && previous == icon && first != previous && rest != "" && width > 0 && isRoomEmoji(first) {
		return strings.TrimSpace(rest), &first
	}

	rest = strings.TrimPrefix(name, icon)
	// A mark, joiner, skin tone or tag can extend the prefix into a different emoji.
	next, _ := utf8.DecodeRuneInString(rest)
	if unicode.IsMark(next) || next == '\u200d' ||
		(next >= 0x1F3FB && next <= 0x1F3FF) || (next >= 0xE0020 && next <= 0xE007F) {
		return name, nil
	}
	return strings.TrimSpace(rest), nil
}

func isRoomEmoji(first string) bool {
	// Text symbols need emoji presentation, but keycaps and joined emoji can omit the selector.
	if strings.Contains(variationselector.FullyQualify(first), variationselector.VS16) {
		return strings.ContainsAny(first, "\ufe0f\u20e3\u200d")
	}
	return emojirunes.IsOnlyEmojis(first)
}

func (ic *InlineClient) HandleMatrixMembership(ctx context.Context, msg *bridgev2.MatrixMembershipChange) (*bridgev2.MatrixMembershipResult, error) {
	if msg.Portal == nil || msg.Portal.OtherUserID != "" {
		return nil, bridgev2.ErrMembershipNotSupported
	}
	ghost, ok := msg.Target.(*bridgev2.Ghost)
	if !ok {
		return nil, bridgev2.ErrMembershipNotSupported
	}
	userID, err := parseInlineUserID(string(ghost.ID))
	if err != nil {
		return nil, fmt.Errorf("invalid Inline membership target %q: %w", ghost.ID, err)
	}
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		return nil, err
	}
	switch msg.Type {
	case bridgev2.Invite:
		err = ic.Sidecar.AddChatParticipant(ctx, sidecar.AddChatParticipantRequest{
			ChatID: chatID,
			UserID: userID,
		})
	case bridgev2.Kick, bridgev2.RevokeInvite:
		err = ic.Sidecar.RemoveChatParticipant(ctx, sidecar.RemoveChatParticipantRequest{
			ChatID: chatID,
			UserID: userID,
		})
		if ic.inThroughGroup(ctx, chatID, userID, err) {
			err = groupMemberError(ghost.Name)
		}
	case bridgev2.AcceptInvite, bridgev2.ProfileChange:
		return &bridgev2.MatrixMembershipResult{}, nil
	default:
		return nil, fmt.Errorf("%w: %s to %s", bridgev2.ErrMembershipNotSupported, msg.Type.From, msg.Type.To)
	}
	if err != nil {
		if msg.Type == bridgev2.Kick {
			if joinErr := ghost.Intent.EnsureJoined(ctx, msg.Portal.MXID); joinErr != nil {
				ic.loginLog().Warn().Err(joinErr).Int64("chat_id", chatID).Int64("user_id", userID).Msg("Failed to rejoin after refused removal")
			}
		}
		if errors.As(err, new(bridgev2.MessageStatus)) {
			return nil, err
		}
		return nil, inlineMutationError(actionChat, err)
	}
	return &bridgev2.MatrixMembershipResult{}, nil
}

// inThroughGroup reports whether someone is still in a chat through a group
// after an attempt to remove them. Inline removes only their own entry, and
// answers NotFound when they never had one. Only workspace chats have groups;
// elsewhere NotFound means this login may not remove people.
func (ic *InlineClient) inThroughGroup(ctx context.Context, chatID, userID int64, removeErr error) bool {
	if removeErr != nil {
		var refused *sidecar.Error
		dialog, _ := ic.cachedDialog(chatID)
		if !errors.As(removeErr, &refused) || refused.Category != "NotFound" || dialog.SpaceID == nil {
			return false
		}
	}
	page, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: chatID})
	if err != nil {
		ic.loginLog().Warn().Err(err).Int64("chat_id", chatID).Msg("Couldn't check whether a removed person is still in the chat")
		return false
	}
	return slices.ContainsFunc(page.Participants, func(p sidecar.ChatParticipantRecord) bool { return p.UserID == userID })
}

func (ic *InlineClient) HandleMatrixDeleteChat(ctx context.Context, msg *bridgev2.MatrixDeleteChat) error {
	if msg.Portal == nil || msg.Portal.OtherUserID != "" {
		return bridgev2.ErrDeleteChatNotSupported
	}
	if msg.Content == nil || !msg.Content.DeleteForEveryone {
		// Inline deletes a thread for every participant. Never turn a
		// personal "delete for me" into that.
		return unsupportedMatrixOperation(errors.New("Inline can only delete this chat for everyone"))
	}
	chatID, err := chatIDFromPortal(msg.Portal)
	if err != nil {
		return err
	}
	if err := ic.Sidecar.DeleteChat(ctx, sidecar.DeleteChatRequest{ChatID: chatID}); err != nil {
		return inlineMutationError(actionChat, err)
	}
	return nil
}

func (ic *InlineClient) HandleMatrixViewingChat(_ context.Context, _ *bridgev2.MatrixViewingChat) error {
	// Opening a room does not prove that any particular message was displayed.
	// The source may contain newer messages or undelivered history, so only an
	// explicit receipt with a verified message mapping may advance source reads.
	return nil
}

func (ic *InlineClient) HandleMatrixTyping(ctx context.Context, msg *bridgev2.MatrixTyping) error {
	if msg.Portal == nil || msg.Type != bridgev2.TypingTypeText {
		return nil
	}
	chatID, err := strconv.ParseInt(string(msg.Portal.ID), 10, 64)
	if err != nil {
		return fmt.Errorf("Inline portal ID %q is not a numeric chat ID yet: %w", msg.Portal.ID, err)
	}
	if err := ic.Sidecar.Typing(ctx, sidecar.TypingRequest{
		ChatID:   chatID,
		IsTyping: msg.IsTyping,
	}); err != nil {
		return fmt.Errorf("Inline sidecar typing failed: %w", err)
	}
	return nil
}

func (ic *InlineClient) startSidecarLoops(ctx context.Context) {
	ic.startSidecarLoopsFor(ctx, nil)
}

// startSidecarLoopsFor starts the loops unless they already run. A connect
// retry may start them only while it is still current, so a Disconnect that
// raced the retry wins.
func (ic *InlineClient) startSidecarLoopsFor(ctx context.Context, retry *connectRetryRun) {
	ic.mu.Lock()
	if retry != nil {
		if ic.connectRetry != retry {
			ic.mu.Unlock()
			return
		}
		ic.connectRetry = nil
	} else if ic.connectRetry != nil {
		ic.connectRetry.cancel()
		ic.connectRetry = nil
	}
	if ic.runCancel != nil {
		ic.mu.Unlock()
		return
	}
	runCtx, cancel := context.WithCancel(ctx)
	ic.runCancel = cancel
	ic.wg.Add(2)
	if ic.bridgePresence {
		ic.presenceDisabled = false
		ic.wg.Add(1)
		go ic.presenceLoop(runCtx)
	}
	ic.mu.Unlock()

	go ic.syncDialogLoop(runCtx)
	go ic.consumeSidecarEvents(runCtx)
}

// A single accessible-chat page supplies both topic warnings and reply
// discovery. Rotate through the full list even if a page contains no threads.
func (ic *InlineClient) syncChatSummaries(ctx context.Context) error {
	page, err := ic.Sidecar.ChatSummaries(ctx, sidecar.ChatSummariesRequest{AfterChatID: ic.chatSummaryCursor})
	if err != nil {
		return err
	}
	if page.NextAfterChatID != 0 && page.NextAfterChatID <= ic.chatSummaryCursor {
		return errors.New("Inline chat summary cursor did not advance")
	}
	ic.chatSummaryCursor = page.NextAfterChatID
	for _, chat := range page.Chats {
		dialog, ok := ic.cachedDialog(chat.ChatID)
		if chat.Period < 0 || !ok || !ic.shouldProjectDialog(ctx, dialog) {
			continue
		}
		if hasRoom, err := ic.hasMatrixRoom(ctx, chat.ChatID); err != nil || !hasRoom {
			continue
		}
		ic.queueTopicUpdate(chat.ChatID, func(ctx context.Context, portal *bridgev2.Portal) bool {
			if portalIdentityMetadata(portal).AutoDeletePeriod == chat.Period {
				return false
			}
			return ic.updateTopic(ctx, portal, dialog, chat.Period)
		})
	}

	return ic.discoverReplyThreads(ctx, page)
}

func (ic *InlineClient) syncDialogLoop(ctx context.Context) {
	defer ic.wg.Done()
	var lastLiveRefresh time.Time
	var lastWorkspaceRefresh time.Time

	for {
		recoveringUpgrade := ic.needsBridgeStateRecovery()
		refreshLive := recoveringUpgrade || lastLiveRefresh.IsZero() || time.Since(lastLiveRefresh) >= dialogLiveRefreshInterval
		if lastWorkspaceRefresh.IsZero() || time.Since(lastWorkspaceRefresh) >= dialogLiveRefreshInterval {
			if navErr := ic.refreshWorkspaceNavigation(ctx); navErr != nil {
				ic.UserLogin.Bridge.Log.Warn().Err(navErr).Msg("Inline workspace refresh failed; keeping known navigation")
			} else {
				lastWorkspaceRefresh = time.Now()
			}
		}
		ic.retryIdentityProjection(ctx)
		var err error
		if recoveringUpgrade {
			err = ic.recoverBridgeState(ctx)
		} else {
			err = ic.syncDialogs(ctx, refreshLive)
		}
		if err == nil && refreshLive {
			lastLiveRefresh = time.Now()
		}
		rateLimited := isRateLimitedError(err)
		delay := dialogPollInterval
		if errors.Is(err, errBridgeRecoveryIncomplete) {
			delay = bridgeRecoveryPassDelay
		} else if rateLimited {
			delay = rateLimitRetryDelay(err, dialogRateLimitCooldown)
		}
		if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, errBridgeRecoveryIncomplete) {
			if rateLimited {
				ic.UserLogin.Bridge.Log.Warn().Err(err).Dur("retry_after", delay).Msg("Inline dialog sync rate limited; backing off")
			} else {
				ic.UserLogin.Bridge.Log.Warn().Err(err).Msg("Inline dialog sync failed")
			}
		}

		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (ic *InlineClient) needsBridgeStateRecovery() bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return ic.bridgeStateVersion < currentBridgeStateVersion
}

func (ic *InlineClient) recoverBridgeState(ctx context.Context) error {
	ic.mu.RLock()
	fromVersion := ic.bridgeStateVersion
	recoveryCursor := ic.bridgeRecoveryCursor
	ic.mu.RUnlock()
	ic.UserLogin.Bridge.Log.Info().
		Uint32("from_version", fromVersion).
		Uint32("to_version", currentBridgeStateVersion).
		Msg("Starting one-time Inline bridge state recovery")
	complete, err := ic.reconcileBridgeStateSlice(ctx, recoveryCursor, bridgeRecoveryRPCBudget)
	if err != nil {
		return fmt.Errorf("reconcile Inline bridge state during upgrade: %w", err)
	}
	if !complete {
		return errBridgeRecoveryIncomplete
	}
	if err := ic.persistBridgeStateVersion(ctx, currentBridgeStateVersion); err != nil {
		return err
	}
	ic.UserLogin.Bridge.Log.Info().
		Uint32("version", currentBridgeStateVersion).
		Msg("Completed one-time Inline bridge state recovery")
	return nil
}

func (ic *InlineClient) persistBridgeStateVersion(ctx context.Context, version uint32) error {
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	ic.mu.Lock()
	previous := ic.bridgeStateVersion
	previousCursor := ic.bridgeRecoveryCursor
	if version <= previous {
		ic.mu.Unlock()
		return nil
	}
	ic.bridgeStateVersion = version
	ic.bridgeRecoveryCursor = 0
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if ok {
		meta.BridgeStateVersion = version
		meta.BridgeRecoveryCursor = 0
	}
	ic.mu.Unlock()

	if !ok {
		return errors.New("Inline user login metadata is unavailable")
	}
	if err := ic.UserLogin.Save(ctx); err != nil {
		ic.mu.Lock()
		ic.bridgeStateVersion = previous
		ic.bridgeRecoveryCursor = previousCursor
		meta.BridgeStateVersion = previous
		meta.BridgeRecoveryCursor = previousCursor
		ic.mu.Unlock()
		return fmt.Errorf("save Inline bridge state recovery version: %w", err)
	}
	return nil
}

func (ic *InlineClient) persistBridgeRecoveryCursor(ctx context.Context, cursor int64) error {
	if cursor <= 0 {
		return nil
	}
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	ic.mu.Lock()
	previous := ic.bridgeRecoveryCursor
	if cursor <= previous {
		ic.mu.Unlock()
		return nil
	}
	ic.bridgeRecoveryCursor = cursor
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if ok {
		meta.BridgeRecoveryCursor = cursor
	}
	ic.mu.Unlock()
	if !ok {
		return errors.New("Inline user login metadata is unavailable")
	}
	if err := ic.UserLogin.Save(ctx); err != nil {
		ic.mu.Lock()
		ic.bridgeRecoveryCursor = previous
		meta.BridgeRecoveryCursor = previous
		ic.mu.Unlock()
		return fmt.Errorf("save Inline bridge recovery cursor: %w", err)
	}
	return nil
}

func (ic *InlineClient) persistDialogSyncCursor(ctx context.Context, cursor string) error {
	if ic.UserLogin == nil {
		ic.mu.Lock()
		ic.dialogSyncCursor = cursor
		ic.mu.Unlock()
		return nil
	}
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	ic.mu.Lock()
	previous := ic.dialogSyncCursor
	if cursor == previous {
		ic.mu.Unlock()
		return nil
	}
	ic.dialogSyncCursor = cursor
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if ok {
		meta.DialogSyncCursor = cursor
	}
	ic.mu.Unlock()
	if !ok {
		return errors.New("Inline user login metadata is unavailable")
	}
	if err := ic.UserLogin.Save(ctx); err != nil {
		ic.mu.Lock()
		ic.dialogSyncCursor = previous
		meta.DialogSyncCursor = previous
		ic.mu.Unlock()
		return fmt.Errorf("save Inline dialog sync cursor: %w", err)
	}
	return nil
}

func (ic *InlineClient) effectiveHiddenDialogsPolicy() hiddenDialogsPolicy {
	_, _, effective := ic.hiddenDialogsSettings()
	return effective
}

func (ic *InlineClient) hiddenDialogsSettings() (defaults, override, effective hiddenDialogsPolicy) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	defaults = ic.hiddenDialogsDefault
	if defaults == "" {
		defaults = hiddenDialogsExclude
	}
	override = ic.hiddenDialogsOverride
	if override != "" {
		effective = override
	} else {
		effective = defaults
	}
	return
}

func (ic *InlineClient) shouldProjectDialog(ctx context.Context, dialog sidecar.DialogRecord) bool {
	if ic.dmOnly && !isDMDialog(dialog) {
		return false
	}
	if ic.effectiveHiddenDialogsPolicy() == hiddenDialogsInclude {
		return true
	}
	// A rename can supply chat structure without a dialog. Topic updates
	// bypass projectsTo and can invite the user back into a reply room.
	if dialog.Archived == nil && dialog.ChatListHidden == nil && ic.bridgeReady() {
		project, err := ic.projectsUnlisted(ctx, ic.portalKeyForChat(dialog.ChatID))
		return err == nil && project
	}
	if dialog.ChatListHidden == nil || !*dialog.ChatListHidden {
		return true
	}
	if !ic.bridgeReady() {
		return false
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(dialog.ChatID))
	if err != nil || portal == nil {
		return false
	}
	meta, _ := portal.Metadata.(*PortalMetadata)
	if meta == nil || !meta.Opened {
		return false
	}
	// A one-room exception to hidden_dialogs must end when the user leaves.
	// QueueRemoteEvent would otherwise let MarkInPortal re-invite the user.
	joined, err := ic.isReplyRoomMember(ctx, portal.MXID)
	return err == nil && joined
}

func (ic *InlineClient) shouldProjectChat(ctx context.Context, chatID int64, refresh bool) (bool, error) {
	var dialog *sidecar.DialogRecord
	if cached, ok := ic.cachedDialog(chatID); ok {
		dialog = &cached
	}
	if (refresh || dialog == nil) && (ic.dmOnly || ic.effectiveHiddenDialogsPolicy() != hiddenDialogsInclude) {
		state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
		if err != nil {
			return false, fmt.Errorf("fetch Inline chat %d visibility: %w", chatID, err)
		}
		// Unknown/deleted chats may still need deletion or reconciliation events
		// delivered to a portal that already exists.
		dialog = state.Dialog
		if dialog != nil {
			ic.rememberDialog(*dialog)
		}
	}
	place, err := ic.placeChat(ctx, chatID)
	if err != nil {
		return false, err
	}
	return ic.projectsTo(ctx, place, dialog)
}

func (ic *InlineClient) skipHiddenChatEvent(ctx context.Context, chatID int64, refresh bool, eventType string) (bool, error) {
	project, err := ic.shouldProjectChat(ctx, chatID, refresh)
	if err != nil {
		return false, err
	}
	if project {
		return false, nil
	}
	if ic.UserLogin != nil && ic.UserLogin.Bridge != nil {
		ic.UserLogin.Bridge.Log.Debug().
			Int64("chat_id", chatID).
			Str("inline_event_type", eventType).
			Msg("Skipped Matrix projection for hidden Inline dialog")
	}
	return true, ic.invalidateEdits(ctx, chatID)
}

// skipHiddenChatRemoval is skipHiddenChatEvent for events that only take
// something away. A hidden chat gets nothing new in Matrix, but what was already
// bridged still follows Inline's deletions, so only a chat without a room is skipped.
func (ic *InlineClient) skipHiddenChatRemoval(ctx context.Context, chatID int64, eventType string) (bool, error) {
	skip, err := ic.skipHiddenChatEvent(ctx, chatID, false, eventType)
	if err != nil || !skip {
		return skip, err
	}
	bridged, err := ic.hasMatrixCopy(ctx, chatID)
	return !bridged, err
}

// hasMatrixCopy is true for a chat with a room, and for a thread in one.
func (ic *InlineClient) hasMatrixCopy(ctx context.Context, chatID int64) (bool, error) {
	if hasRoom, err := ic.hasMatrixRoom(ctx, chatID); err != nil || hasRoom || !ic.bridgeReady() {
		return hasRoom, err
	}
	var found bool
	err := ic.UserLogin.Bridge.DB.QueryRow(ctx, `SELECT EXISTS (SELECT 1 `+chatMessageFilter+`)`,
		ic.chatMessageArgs(chatID)...).Scan(&found)
	return found, err
}

// hasMatrixRoom looks the room up without creating a portal row for the chat.
func (ic *InlineClient) hasMatrixRoom(ctx context.Context, chatID int64) (bool, error) {
	if ic.UserLogin == nil || ic.UserLogin.Bridge == nil || ic.UserLogin.Bridge.DB == nil {
		return false, nil
	}
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return false, fmt.Errorf("look up Matrix room for Inline chat %d: %w", chatID, err)
	}
	return portal != nil && portal.MXID != "", nil
}

// reconcileHiddenRemovals applies message deletions missed while disconnected to
// a hidden chat that's already in Matrix. Everything else stays excluded.
func (ic *InlineClient) reconcileHiddenRemovals(ctx context.Context, chatID int64) error {
	if bridged, err := ic.hasMatrixCopy(ctx, chatID); err != nil || !bridged {
		return err
	}
	if err := ic.invalidateEdits(ctx, chatID); err != nil {
		return err
	}
	state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
	if err != nil {
		return fmt.Errorf("fetch hidden Inline chat %d durable state: %w", chatID, err)
	}
	return ic.reconcileMessageDeletes(ctx, chatID, state.DeletedMessageIDs)
}

func (ic *InlineClient) reconcileMessageDeletes(ctx context.Context, chatID int64, messageIDs []int64) error {
	for _, messageID := range messageIDs {
		ic.noteDeleted(chatID, messageID)
		if err := eventHandlingResultError("reconciled message delete", ic.queueInlineMessageDelete(ctx, chatID, messageID)); err != nil {
			return err
		}
	}
	return nil
}

func (ic *InlineClient) persistHiddenDialogsOverride(ctx context.Context, policy hiddenDialogsPolicy) error {
	if policy != "" && policy != hiddenDialogsExclude && policy != hiddenDialogsInclude {
		return fmt.Errorf("unsupported hidden dialog policy %q", policy)
	}
	if ic.UserLogin == nil {
		ic.mu.Lock()
		ic.hiddenDialogsOverride = policy
		ic.dialogSyncCursor = ""
		ic.dialogs = make(map[int64]sidecar.DialogRecord)
		ic.mu.Unlock()
		return nil
	}

	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if !ok || meta == nil {
		return errors.New("Inline user login metadata is unavailable")
	}
	previousPolicy := meta.HiddenDialogs
	previousCursor := meta.DialogSyncCursor
	meta.HiddenDialogs = string(policy)
	meta.DialogSyncCursor = ""
	if err := ic.UserLogin.Save(ctx); err != nil {
		meta.HiddenDialogs = previousPolicy
		meta.DialogSyncCursor = previousCursor
		return fmt.Errorf("save Inline hidden dialog setting: %w", err)
	}

	ic.mu.Lock()
	ic.hiddenDialogsOverride = policy
	ic.dialogSyncCursor = ""
	// Force the next stable scan to treat every included dialog as newly seen.
	ic.dialogs = make(map[int64]sidecar.DialogRecord)
	ic.mu.Unlock()
	return nil
}

func (ic *InlineClient) syncDialogs(ctx context.Context, refreshLive bool) error {
	limit := uint32(startupDialogPageLimit)
	ic.mu.RLock()
	cursor := ic.dialogSyncCursor
	ic.mu.RUnlock()
	seenCursors := make(map[string]struct{})
	remainingRPCs := dialogSyncRPCBudget
	deferredWork := make([]sidecar.DialogRecord, 0)
	pages := 0
	dialogsSeen := 0
	resyncsQueued := 0
	readRetries := 4
	ic.readProjectionMu.Lock()
	readAfter := ic.readProjectionCursor
	ic.readProjectionMu.Unlock()
	readVisited := false

	for {
		if remainingRPCs <= 0 {
			ic.UserLogin.Bridge.Log.Debug().Msg("Inline dialog sync RPC budget exhausted; continuing on next pass")
			break
		}
		request := sidecar.DialogsRequest{Limit: &limit, Cursor: cursor, Order: sidecar.DialogsOrderStableChatID}
		var page *sidecar.DialogsPage
		var err error
		if refreshLive && cursor == "" {
			page, err = ic.Sidecar.Dialogs(ctx, request)
			remainingRPCs--
		} else {
			// Cached pages only read the adapter's store.
			page, err = ic.Sidecar.CachedDialogs(ctx, request)
		}
		if err != nil {
			return err
		}
		pages++
		ic.cacheUsers(page.Users)

		for _, dialog := range page.Dialogs {
			dialogsSeen++
			if err := ctx.Err(); err != nil {
				return err
			}
			changed := ic.rememberDialog(dialog)
			if !dialog.StructureKnown && remainingRPCs <= 0 {
				// Placing it may take a request. Forgetting it makes a later pass
				// treat it as new again.
				ic.forgetDialog(dialog.ChatID)
				continue
			}
			place, project, err := ic.projectDialog(ctx, dialog)
			if place.asked {
				remainingRPCs--
			}
			if err != nil {
				ic.forgetDialog(dialog.ChatID)
				if isRateLimitedError(err) {
					return err
				}
				ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to place Inline chat in Matrix")
				continue
			}
			if project && readRetries > 0 && dialog.ChatID > readAfter {
				ic.retryReadProjection(ctx, dialog.ChatID)
				ic.readProjectionMu.Lock()
				ic.readProjectionCursor = dialog.ChatID
				ic.readProjectionMu.Unlock()
				readVisited = true
				readRetries--
			}
			if project {
				if err := ic.sendMissedEdits(ctx, dialog.ChatID); err != nil {
					ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to compare saved Inline edits")
				}
			}
			if !project || place.threaded() {
				// A thread has no room to sync. Its replies come with its original
				// message; see syncReplyThread.
				continue
			}
			if changed {
				ic.queueDialogResync(ctx, dialog)
				resyncsQueued++
			}
			if _, err := ic.loadHistoryCheckpoint(ctx, dialog.ChatID); err != nil {
				ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to load Inline history checkpoint from bridge database")
			}
			pins, known := ic.cachedPins(dialog.ChatID)
			if err := ic.showPins(ctx, dialog.ChatID, pins); err != nil {
				ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to project Inline pins")
			}
			if (!known && pinDialog(dialog)) || (!isDMDialog(dialog) && ic.needsDialogDetailsSync(dialog.ChatID)) || ic.needsHistoryDelivery(dialog) {
				deferredWork = append(deferredWork, dialog)
			}
		}

		if page.NextCursor == "" {
			if err := ic.persistDialogSyncCursor(ctx, ""); err != nil {
				return err
			}
			break
		}
		if page.NextCursor == cursor {
			return fmt.Errorf("Inline stable dialog sync cursor did not advance: %q", cursor)
		}
		if _, ok := seenCursors[page.NextCursor]; ok {
			return fmt.Errorf("Inline stable dialog sync cursor repeated: %q", page.NextCursor)
		}
		seenCursors[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
		if err := ic.persistDialogSyncCursor(ctx, cursor); err != nil {
			return err
		}
	}
	if !readVisited {
		ic.readProjectionMu.Lock()
		ic.readProjectionCursor = 0
		ic.readProjectionMu.Unlock()
	}
	err := ic.syncDeferredDialogWork(ctx, deferredWork, remainingRPCs)
	if err == nil {
		err = ic.drainReplyThreads(ctx)
	}
	if err == nil && ic.bridgeReady() {
		// A live refresh starts discovery immediately. Bound the work on a
		// large account, and resume at the next successful dialog pass.
		for n := 0; n < 2; n++ {
			if listErr := ic.syncChatSummaries(ctx); listErr != nil {
				if isRateLimitedError(listErr) {
					err = listErr
				} else {
					ic.loginLog().Warn().Err(listErr).Msg("Failed to refresh Inline chat summaries")
				}
				break
			}
			if !refreshLive || ic.chatSummaryCursor == 0 || n == 1 {
				break
			}
			if err = sleepWithContext(ctx, startupRPCThrottle); err != nil {
				break
			}
		}
	}
	if ic.UserLogin != nil && ic.UserLogin.Bridge != nil {
		ic.UserLogin.Bridge.Log.Debug().
			Bool("live_refresh", refreshLive).
			Int("pages", pages).
			Int("dialogs", dialogsSeen).
			Int("resyncs", resyncsQueued).
			Int("deferred", len(deferredWork)).
			Int("rpc_budget_remaining_before_deferred", remainingRPCs).
			Err(err).
			Msg("Inline dialog sync pass finished")
	}
	return err
}

func (ic *InlineClient) syncDeferredDialogWork(ctx context.Context, dialogs []sidecar.DialogRecord, remainingRPCs int) error {
	reservedRPCs := remainingRPCs / 2
	for _, dialog := range dialogs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if remainingRPCs <= reservedRPCs {
			break
		}
		if _, known := ic.cachedPins(dialog.ChatID); known || !pinDialog(dialog) || ic.removedFromChat(dialog.ChatID) {
			continue
		}
		if hasRoom, err := ic.hasMatrixRoom(ctx, dialog.ChatID); err != nil || !hasRoom {
			continue
		}
		if err := ic.fetchPins(ctx, dialog.ChatID); err != nil {
			if isRateLimitedError(err) {
				return err
			}
			ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to sync Inline pins")
		}
		remainingRPCs--
		if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
			return err
		}
	}
	for _, dialog := range ic.prioritizedHistoryDialogs(dialogs) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if remainingRPCs <= 0 {
			ic.UserLogin.Bridge.Log.Debug().Msg("Inline dialog sync RPC budget exhausted; continuing on next pass")
			return nil
		}
		if err := ic.syncRecentHistory(ctx, dialog); err != nil {
			if isRateLimitedError(err) {
				return err
			}
			ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to fetch Inline startup history")
		}
		remainingRPCs--
		if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
			return err
		}
	}

	for _, dialog := range dialogs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !isDMDialog(dialog) && ic.needsDialogDetailsSync(dialog.ChatID) {
			if remainingRPCs <= 0 {
				ic.UserLogin.Bridge.Log.Debug().Msg("Inline dialog sync RPC budget exhausted; continuing on next pass")
				return nil
			}
			if err := ic.syncDialogDetails(ctx, dialog); err != nil {
				if isRateLimitedError(err) {
					return err
				}
				ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to fetch Inline chat details")
			} else {
				ic.markDialogDetailsSynced(dialog.ChatID)
			}
			remainingRPCs--
			if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
				return err
			}
		}
	}
	return nil
}

func (ic *InlineClient) prioritizedHistoryDialogs(dialogs []sidecar.DialogRecord) []sidecar.DialogRecord {
	work := make([]sidecar.DialogRecord, 0, len(dialogs))
	for _, dialog := range dialogs {
		if ic.needsHistoryDelivery(dialog) {
			work = append(work, dialog)
		}
	}
	sort.SliceStable(work, func(i, j int) bool {
		left, right := work[i], work[j]
		leftCheckpointed := ic.historyCheckpoint(left.ChatID) > 0
		rightCheckpointed := ic.historyCheckpoint(right.ChatID) > 0
		if leftCheckpointed != rightCheckpointed {
			return leftCheckpointed
		}
		if isDMDialog(left) != isDMDialog(right) {
			return isDMDialog(left)
		}
		leftLast, rightLast := lastMessageIDValue(left), lastMessageIDValue(right)
		if leftLast != rightLast {
			return leftLast > rightLast
		}
		return left.ChatID < right.ChatID
	})
	return work
}

func (ic *InlineClient) syncDialogDetails(ctx context.Context, dialog sidecar.DialogRecord) error {
	if !ic.shouldProjectDialog(ctx, dialog) {
		return nil
	}
	name := ic.dialogName(dialog)
	info, err := ic.chatInfoForChat(ctx, dialog.ChatID, name)
	if err != nil {
		return err
	}
	return ic.queueDialogDetails(dialog.ChatID, info)
}

func (ic *InlineClient) queueDialogDetails(chatID int64, info *bridgev2.ChatInfo) error {
	result := ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			PortalKey:    ic.portalKeyForChat(chatID),
			Timestamp:    time.Now(),
			CreatePortal: true,
		},
		ChatInfo:        info,
		GetChatInfoFunc: ic.guardedChatInfo(info),
	})
	return eventHandlingResultError("dialog details", result)
}

func (ic *InlineClient) syncRecentHistory(ctx context.Context, dialog sidecar.DialogRecord) error {
	if !ic.shouldProjectDialog(ctx, dialog) || !ic.needsHistoryDelivery(dialog) {
		return nil
	}
	frontier := ic.historyCheckpoint(dialog.ChatID)
	request := historyRequestForDelivery(dialog, frontier, startupHistoryLimit)
	ctx, done := ic.copyHistory(ctx, dialog.ChatID)
	defer done()
	page, err := ic.Sidecar.History(ctx, request)
	if err != nil {
		return err
	}
	ic.cacheUsers(page.Users)
	pageMax, err := cachedHistoryPageMax(page.Messages, frontier)
	if err != nil {
		return err
	}
	for _, msg := range page.Messages {
		if msg.ChatID != dialog.ChatID {
			return errors.New("history returned a foreign chat")
		}
	}

	sort.SliceStable(page.Messages, func(i, j int) bool {
		left, right := page.Messages[i], page.Messages[j]
		if left.Timestamp != right.Timestamp {
			return left.Timestamp < right.Timestamp
		}
		return left.MessageID < right.MessageID
	})

	var deferred bool
	for _, msg := range page.Messages {
		if err := ctx.Err(); err != nil {
			return err
		}
		result, pending := ic.projectInlineMessage(ctx, msg)
		if err := eventHandlingResultError("Inline history message", result); err != nil {
			return err
		}
		deferred = deferred || pending
	}
	if ic.clearedDuringCopy(ctx) {
		return ic.syncRecentHistory(ctx, dialog)
	}
	if deferred {
		// Retry this page after confirmation. Other messages on the page
		// can still arrive now and will be deduplicated by their saved IDs.
		return nil
	}
	if len(page.Messages) == 0 {
		if page.HasMore {
			return errors.New("history returned an empty nonterminal page")
		}
		// A terminal empty source page can follow a deleted latest message.
		pageMax = max(frontier, lastMessageIDValue(dialog))
		if request.BeforeMessageID != nil {
			// An empty first window says nothing about IDs beyond it.
			pageMax = min(pageMax, *request.BeforeMessageID-1)
		}
	}
	if pageMax > frontier {
		if err := ic.persistHistoryCheckpoint(ctx, dialog.ChatID, pageMax); err != nil {
			return err
		}
		ic.rememberHistoryDelivered(dialog.ChatID, pageMax)
	}
	return nil
}

func historyRequestForDelivery(dialog sidecar.DialogRecord, checkpoint int64, limit uint32) sidecar.HistoryRequest {
	request := sidecar.HistoryRequest{
		ChatID: dialog.ChatID,
		Limit:  &limit,
	}
	// Zero is not a valid Inline cursor. The first limit positive IDs fit
	// in a single older page, even if some have already been deleted.
	if checkpoint == 0 {
		request.BeforeMessageID = new(int64(limit) + 1)
	} else {
		request.AfterMessageID = &checkpoint
	}
	return request
}

func (ic *InlineClient) needsHistoryDelivery(dialog sidecar.DialogRecord) bool {
	if dialog.LastMessageID == nil {
		return false
	}
	return *dialog.LastMessageID > ic.historyCheckpoint(dialog.ChatID)
}

func lastMessageIDValue(dialog sidecar.DialogRecord) int64 {
	if dialog.LastMessageID == nil {
		return 0
	}
	return *dialog.LastMessageID
}

func (ic *InlineClient) historyCheckpoint(chatID int64) int64 {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	if ic.history == nil {
		return 0
	}
	return ic.history[chatID]
}

func (ic *InlineClient) rememberHistoryDelivered(chatID, messageID int64) {
	if messageID <= 0 {
		return
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.history == nil {
		ic.history = make(map[int64]int64)
	}
	if ic.historyLoaded == nil {
		ic.historyLoaded = make(map[int64]struct{})
	}
	ic.historyLoaded[chatID] = struct{}{}
	if messageID > ic.history[chatID] {
		ic.history[chatID] = messageID
	}
}

func (ic *InlineClient) loadHistoryCheckpoint(ctx context.Context, chatID int64) (int64, error) {
	ic.mu.RLock()
	_, loaded := ic.historyLoaded[chatID]
	checkpoint := ic.history[chatID]
	ic.mu.RUnlock()
	if loaded {
		return checkpoint, nil
	}
	portal, err := ic.UserLogin.Bridge.GetPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return 0, fmt.Errorf("load Inline portal history checkpoint: %w", err)
	}
	if metadata, ok := portal.Metadata.(*PortalMetadata); ok && metadata != nil && metadata.HistoryCoverageVersion == 1 && metadata.HistoryCheckpoint > 0 {
		checkpoint = metadata.HistoryCheckpoint
		ic.rememberHistoryDelivered(chatID, checkpoint)
		return checkpoint, nil
	}

	// Legacy checkpoints tracked the greatest observed ID, not contiguous history.
	// Rewalk from zero once; existing Matrix mappings make this idempotent.
	checkpoint = 0

	ic.mu.Lock()
	if ic.history == nil {
		ic.history = make(map[int64]int64)
	}
	if ic.historyLoaded == nil {
		ic.historyLoaded = make(map[int64]struct{})
	}
	if checkpoint > ic.history[chatID] {
		ic.history[chatID] = checkpoint
	}
	ic.historyLoaded[chatID] = struct{}{}
	checkpoint = ic.history[chatID]
	ic.mu.Unlock()
	return checkpoint, nil
}

func maxInlineMessageIDForChat(messages []*database.Message, chatID int64) int64 {
	var checkpoint int64
	for _, message := range messages {
		if message == nil {
			continue
		}
		parsedChatID, messageID, err := parseMessageID(message.ID)
		if err == nil && parsedChatID == chatID && messageID > checkpoint {
			checkpoint = messageID
		}
	}
	return checkpoint
}

func sleepWithContext(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		return ctx.Err()
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

func isRateLimitedError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errInlineRateLimited) {
		return true
	}
	var sidecarErr *sidecar.Error
	if errors.As(err, &sidecarErr) {
		category := strings.ToLower(sidecarErr.Category)
		message := strings.ToLower(sidecarErr.Message)
		if strings.Contains(category, "flood") ||
			strings.Contains(category, "rate") ||
			strings.Contains(message, "420") ||
			strings.Contains(message, "flood") ||
			strings.Contains(message, "rate limit") {
			return true
		}
	}
	message := strings.ToLower(err.Error())
	return strings.Contains(message, "http error: 420") ||
		strings.Contains(message, "http 420") ||
		strings.Contains(message, "returned http 420") ||
		strings.Contains(message, "flood") ||
		strings.Contains(message, "rate limit")
}

func rateLimitRetryDelay(err error, fallback time.Duration) time.Duration {
	var sidecarErr *sidecar.Error
	if !errors.As(err, &sidecarErr) || sidecarErr.RetryAfterSeconds == nil || *sidecarErr.RetryAfterSeconds == 0 {
		return fallback
	}
	seconds := *sidecarErr.RetryAfterSeconds
	maxSeconds := uint64(dialogRateLimitMaxDelay / time.Second)
	if seconds > maxSeconds {
		seconds = maxSeconds
	}
	return time.Duration(seconds) * time.Second
}

func (ic *InlineClient) FetchMessages(ctx context.Context, params bridgev2.FetchMessagesParams) (resp *bridgev2.FetchMessagesResponse, err error) {
	if params.ThreadRoot != "" {
		return ic.fetchThreadMessages(ctx, params)
	}

	request, err := historyRequestForBackfill(params)
	if err != nil {
		return nil, err
	}
	var page *sidecar.HistoryPage
	ctx, done := ic.copyHistory(ctx, request.ChatID)
	defer func() { ic.handOverBackfill(ctx, done, params, page, resp) }()
	page, err = ic.Sidecar.History(ctx, request)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch Inline history: %w", err)
	}
	ic.cacheUsers(page.Users)

	messages, cursor, err := ic.backfillMessagesFromHistory(ctx, params.Portal, page.Messages)
	if err != nil {
		return nil, err
	}
	if page.HasMore && cursor == "" {
		return nil, errors.New("Inline backfill returned an empty nonterminal page")
	}
	hasMore := page.HasMore && cursor != ""
	return &bridgev2.FetchMessagesResponse{
		Messages:                withBackfillAnchor(messages, params),
		AggressiveDeduplication: true,
		Cursor:                  cursor,
		HasMore:                 hasMore,
		Forward:                 params.Forward,
		MarkRead:                false,
	}, nil
}

func withBackfillAnchor(messages []*bridgev2.BackfillMessage, params bridgev2.FetchMessagesParams) []*bridgev2.BackfillMessage {
	// Inline pages are ordered by ID. Only a page crossing the timestamp
	// cutoff in mautrix v0.33.0 needs to overlap the anchor. The framework
	// removes that existing ID before converting any messages.
	anchor := params.AnchorMessage
	if anchor == nil || anchor.ID == "" || len(messages) == 0 {
		return messages
	}
	if params.Forward {
		if !messages[0].Timestamp.Before(anchor.Timestamp) {
			return messages
		}
		return append([]*bridgev2.BackfillMessage{{ID: anchor.ID, Timestamp: anchor.Timestamp}}, messages...)
	}
	if !messages[len(messages)-1].Timestamp.After(anchor.Timestamp) {
		return messages
	}
	return append(messages, &bridgev2.BackfillMessage{ID: anchor.ID, Timestamp: anchor.Timestamp})
}

func historyRequestForBackfill(params bridgev2.FetchMessagesParams) (sidecar.HistoryRequest, error) {
	chatID, err := chatIDFromPortal(params.Portal)
	if err != nil {
		return sidecar.HistoryRequest{}, err
	}
	limit := backfillLimit(params.Count)
	request := sidecar.HistoryRequest{
		ChatID: chatID,
		Limit:  limit,
	}
	if params.Forward {
		if params.AnchorMessage != nil && params.AnchorMessage.ID != "" {
			_, messageID, err := parseBackfillAnchor(chatID, params.AnchorMessage.ID)
			if err != nil {
				return sidecar.HistoryRequest{}, err
			}
			request.AfterMessageID = &messageID
		}
		return request, nil
	}

	if params.Cursor != "" {
		_, messageID, err := parseBackfillAnchor(chatID, networkid.MessageID(params.Cursor))
		if err != nil {
			return sidecar.HistoryRequest{}, err
		}
		request.BeforeMessageID = &messageID
		return request, nil
	}
	if params.AnchorMessage != nil && params.AnchorMessage.ID != "" {
		_, messageID, err := parseBackfillAnchor(chatID, threadRootID(params.AnchorMessage))
		if err != nil {
			return sidecar.HistoryRequest{}, err
		}
		request.BeforeMessageID = &messageID
	}
	return request, nil
}

func parseBackfillAnchor(chatID int64, id networkid.MessageID) (int64, int64, error) {
	anchorChatID, messageID, err := parseMessageID(id)
	if err != nil {
		return 0, 0, err
	}
	if anchorChatID != chatID {
		return 0, 0, fmt.Errorf("backfill anchor chat ID %d does not match portal chat ID %d", anchorChatID, chatID)
	}
	return anchorChatID, messageID, nil
}

func backfillLimit(count int) *uint32 {
	limit := uint32(50)
	if count > 0 {
		limit = uint32(count)
	}
	return &limit
}

func (ic *InlineClient) backfillMessagesFromHistory(ctx context.Context, portal *bridgev2.Portal, records []sidecar.MessageRecord) ([]*bridgev2.BackfillMessage, networkid.PaginationCursor, error) {
	var chatID int64
	if portal != nil {
		chatID = portalChatID(portal.PortalKey)
	}
	return ic.backfillChatMessages(ctx, portal, chatID, "", records)
}

// backfillChatMessages converts one chat's history for its place in portal.
// threadRoot is set for a reply thread. Messages Matrix already has are left out
// before conversion, so their media isn't fetched again.
func (ic *InlineClient) backfillChatMessages(ctx context.Context, portal *bridgev2.Portal, chatID int64, threadRoot networkid.MessageID, records []sidecar.MessageRecord) ([]*bridgev2.BackfillMessage, networkid.PaginationCursor, error) {
	var cursor networkid.PaginationCursor
	var cursorChatID, minimumMessageID int64
	seen := make(map[networkid.MessageID]struct{}, len(records))
	for _, record := range records {
		if record.ChatID <= 0 || record.MessageID <= 0 {
			return nil, "", errors.New("invalid Inline message identity in backfill")
		}
		if (portal != nil && record.ChatID != chatID) || (cursorChatID != 0 && record.ChatID != cursorChatID) {
			return nil, "", errors.New("backfill returned a foreign chat")
		}
		messageID := makeMessageID(record.ChatID, record.MessageID)
		if _, duplicate := seen[messageID]; duplicate {
			return nil, "", errors.New("backfill returned a duplicate message identity")
		}
		seen[messageID] = struct{}{}
		if minimumMessageID == 0 || record.MessageID < minimumMessageID {
			cursorChatID = record.ChatID
			minimumMessageID = record.MessageID
		}
	}
	if minimumMessageID > 0 {
		cursor = networkid.PaginationCursor(makeMessageID(cursorChatID, minimumMessageID))
	}

	sort.SliceStable(records, func(i, j int) bool {
		left, right := records[i], records[j]
		if left.Timestamp != right.Timestamp {
			return left.Timestamp < right.Timestamp
		}
		return left.MessageID < right.MessageID
	})

	backfillMessages := make([]*bridgev2.BackfillMessage, 0, len(records))
	for _, record := range records {
		if ic.deletedDuringCopy(ctx, record) {
			continue
		}
		messageID := makeMessageID(record.ChatID, record.MessageID)
		withThread, err := false, error(nil)
		if threadRoot == "" {
			if withThread, err = ic.prepareThreadBackfill(ctx, record); err != nil {
				return nil, "", err
			}
		}

		sender := bridgev2.EventSender{
			Sender:   makeUserID(strconv.FormatInt(record.SenderID, 10)),
			IsFromMe: record.IsOutgoing,
		}
		txnID := transactionIDForMessage(record)
		var intent bridgev2.MatrixAPI
		if portal != nil && portal.Bridge != nil {
			if existing, err := portal.Bridge.DB.Message.GetFirstPartByID(ctx, portal.Receiver, messageID); err != nil {
				return nil, "", fmt.Errorf("check backfill message %s: %w", messageID, err)
			} else if existing != nil {
				continue
			}
			// Batch backfill can bypass the portal's transaction matching.
			// Retrying the whole page leaves its cursor intact.
			var pending bool
			txnID, pending = ic.pendingEcho(chatPlace{key: portal.PortalKey, threadRoot: threadRoot}, record)
			if pending {
				return nil, "", errors.New("Inline backfill is waiting for a Matrix send confirmation")
			}
			var ok bool
			intent, ok = portal.GetIntentFor(ctx, sender, ic.UserLogin, bridgev2.RemoteEventMessage)
			if !ok {
				return nil, "", errors.New("backfill sender intent is unavailable")
			}
		}
		converted, err := convertInlineMessage(ctx, portal, intent, record)
		if err != nil {
			return nil, "", fmt.Errorf("convert backfill message %d: %w", record.MessageID, err)
		}
		if converted == nil {
			return nil, "", errors.New("backfill conversion returned no message")
		}
		converted.ThreadRoot = ptr.NonZero(threadRoot)
		backfillMessages = append(backfillMessages, &bridgev2.BackfillMessage{
			ConvertedMessage: converted,
			Sender:           sender,
			ID:               messageID,
			TxnID:            txnID,
			Timestamp:        inlineTimestamp(record.Timestamp),

			ShouldBackfillThread: withThread,
		})
	}
	return backfillMessages, cursor, nil
}

func (ic *InlineClient) logBackfillConversionError(err error, record sidecar.MessageRecord) {
	if ic == nil || ic.UserLogin == nil || ic.UserLogin.Bridge == nil {
		return
	}
	ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", record.ChatID).Int64("message_id", record.MessageID).Msg("Failed to convert Inline message for backfill")
}

func (ic *InlineClient) consumeSidecarEvents(ctx context.Context) {
	defer ic.wg.Done()

	// failures counts consecutive reconnects without progress. It drives the
	// backoff and decides when a drop is worth reporting as a disconnect.
	failures := 0
	wait := func(reason string, err error, envelope *sidecar.EventEnvelope) bool {
		failures++
		return ic.waitBeforeEventReconnect(ctx, reason, err, failures, envelope) == nil
	}

	for {
		if err := ctx.Err(); err != nil {
			return
		}

		health, err := ic.Sidecar.Health(ctx)
		if err != nil {
			if !wait("health check failed", err, nil) {
				return
			}
			continue
		}
		namespace, generation, afterSequence := ic.sidecarEventCursor()
		if generation == "" {
			if err := ic.persistSidecarEventCursor(ctx, health.EventGeneration, afterSequence); err != nil {
				if !wait("cursor save failed", err, nil) {
					return
				}
				continue
			}
			generation = health.EventGeneration
		} else if health.EventGeneration != generation {
			if err := ic.recoverSidecarGenerationChange(ctx, health.EventGeneration); err != nil {
				if !wait("generation recovery failed", err, nil) {
					return
				}
				continue
			}
			continue
		}
		stream, err := ic.Sidecar.EventsAfterGeneration(ctx, namespace, generation, afterSequence)
		if err != nil {
			if errors.Is(err, sidecar.ErrEventReplayUnavailable) {
				if recoveryErr := ic.recoverSidecarReplayGap(ctx, err); recoveryErr == nil {
					continue
				} else {
					err = recoveryErr
				}
			}
			if !wait("stream open failed", err, nil) {
				return
			}
			continue
		}

		if err := ic.refreshSidecarStatus(ctx); err != nil {
			_ = stream.Close(websocket.StatusNormalClosure, "status check failed")
			if !wait("status check failed", err, nil) {
				return
			}
			continue
		}
		openedAt := time.Now()
		for {
			envelope, err := stream.Recv(ctx)
			if err != nil {
				_ = stream.Close(websocket.StatusNormalClosure, "reconnect")
				if time.Since(openedAt) > sidecarEventReconnectMaxLag {
					// A stream that stayed up for a while dropped once; that's
					// a fresh blip, not part of an earlier failure streak.
					failures = 0
				}
				if !wait("stream dropped", err, nil) {
					return
				}
				break
			}
			_, _, before := ic.sidecarEventCursor()
			if err := ic.handleSequencedSidecarEvent(ctx, envelope); err != nil {
				_ = stream.Close(websocket.StatusNormalClosure, "sequence recovery")
				if !wait("event handling failed", err, envelope) {
					return
				}
				break
			}
			if _, _, after := ic.sidecarEventCursor(); after > before {
				failures = 0
			}
		}
	}
}

func (ic *InlineClient) refreshSidecarStatus(ctx context.Context) error {
	current, err := ic.Sidecar.Status(ctx)
	if err != nil {
		return err
	}
	ic.handleStatusChanged(&sidecar.StatusChangedEvent{
		Status:  current.Status,
		Failure: current.Failure,
	})
	return nil
}

// waitBeforeEventReconnect backs off before the stream is reopened. A failing
// lossless event is replayed, not skipped, so its replays slow down and get
// logged with what the event was.
func (ic *InlineClient) waitBeforeEventReconnect(ctx context.Context, reason string, err error, failures int, envelope *sidecar.EventEnvelope) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	delay := sidecarEventReconnectDelay(failures)
	if isRateLimitedError(err) {
		delay = rateLimitRetryDelay(err, dialogRateLimitCooldown)
	}
	replayGap := errors.Is(err, sidecar.ErrEventReplayUnavailable)

	logEvt := ic.loginLog().Info()
	if failures >= sidecarEventDisconnectReportAfter || replayGap {
		logEvt = ic.loginLog().Warn()
	}
	logEvt = logEvt.Err(err).Str("reason", reason).Int("attempt", failures).Dur("retry_in", delay)
	if envelope != nil {
		logEvt = logEvt.Str("event_type", envelope.Event.Type)
		if envelope.Sequence != nil {
			logEvt = logEvt.Uint64("sequence", *envelope.Sequence)
		}
		if chatID, messageID := sidecarEventTarget(envelope); chatID != 0 {
			logEvt = logEvt.Int64("chat_id", chatID)
			if messageID != 0 {
				logEvt = logEvt.Int64("message_id", messageID)
			}
		}
	}
	logEvt.Msg("Inline event stream interrupted; reconnecting")

	if replayGap {
		ic.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateTransientDisconnect,
			Error:      "inline-sidecar-replay-unavailable",
			Message:    "Inline sidecar event history is no longer retained; bridge reconciliation is required",
		})
	} else if failures >= sidecarEventDisconnectReportAfter {
		ic.UserLogin.BridgeState.Send(status.BridgeState{
			StateEvent: status.StateTransientDisconnect,
			Error:      "inline-sidecar-events-disconnected",
			Message:    "Reconnecting to the Inline adapter",
		})
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(delay):
		return nil
	}
}

func sidecarEventReconnectDelay(failures int) time.Duration {
	delay := sidecarEventReconnectLag
	for i := 1; i < failures && delay < sidecarEventReconnectMaxLag; i++ {
		delay *= 2
	}
	return min(delay, sidecarEventReconnectMaxLag)
}

// sidecarEventTarget names the chat and message an event is about, for logs.
func sidecarEventTarget(envelope *sidecar.EventEnvelope) (chatID, messageID int64) {
	if envelope == nil {
		return 0, 0
	}
	evt := envelope.Event
	switch {
	case evt.MessageStored != nil:
		return evt.MessageStored.Message.ChatID, evt.MessageStored.Message.MessageID
	case evt.NewMessageNotification != nil:
		return evt.NewMessageNotification.Message.ChatID, evt.NewMessageNotification.Message.MessageID
	case evt.MessageUpserted != nil:
		return evt.MessageUpserted.ChatID, evt.MessageUpserted.MessageID
	case evt.MessageDeleted != nil:
		return evt.MessageDeleted.ChatID, evt.MessageDeleted.MessageID
	case evt.ReactionChanged != nil:
		return evt.ReactionChanged.ChatID, evt.ReactionChanged.MessageID
	case evt.ChatUpserted != nil:
		return evt.ChatUpserted.ChatID, 0
	case evt.ChatParticipantsChanged != nil:
		return evt.ChatParticipantsChanged.ChatID, 0
	case evt.ChatHistoryCleared != nil:
		return evt.ChatHistoryCleared.ChatID, 0
	}
	return 0, 0
}

func (ic *InlineClient) recoverSidecarReplayGap(ctx context.Context, eventErr error) error {
	var replayErr *sidecar.EventReplayUnavailableError
	if !errors.As(eventErr, &replayErr) || replayErr.LatestSequence == nil || replayErr.EventGeneration == "" {
		return fmt.Errorf("Inline sidecar replay gap did not include a recovery cursor: %w", eventErr)
	}
	latest := *replayErr.LatestSequence
	ic.UserLogin.Bridge.Log.Warn().
		Uint64("latest_sequence", latest).
		Msg("Reconciling durable Inline state after sidecar replay gap")
	if err := ic.reconcileSidecarState(ctx); err != nil {
		return fmt.Errorf("reconcile Inline state after sidecar replay gap: %w", err)
	}
	if err := ic.persistSidecarEventCursor(ctx, replayErr.EventGeneration, latest); err != nil {
		return err
	}
	if err := ic.Sidecar.AckEventsGeneration(ctx, ic.storeNamespace, replayErr.EventGeneration, latest); err != nil {
		return fmt.Errorf("ack reconciled Inline sidecar cursor: %w", err)
	}
	ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
	return nil
}

func (ic *InlineClient) recoverSidecarGenerationChange(ctx context.Context, generation string) error {
	if strings.TrimSpace(generation) == "" {
		return errors.New("Inline sidecar health omitted its event generation")
	}
	ic.UserLogin.Bridge.Log.Warn().Str("event_generation", generation).Msg("Reconciling after Inline sidecar event-log generation changed")
	if err := ic.reconcileSidecarState(ctx); err != nil {
		return fmt.Errorf("reconcile Inline state after event-log generation change: %w", err)
	}
	return ic.persistSidecarEventCursor(ctx, generation, 0)
}

func (ic *InlineClient) reconcileBridgeStateSlice(ctx context.Context, afterChatID int64, rpcBudget int) (bool, error) {
	if rpcBudget <= 0 {
		return false, nil
	}
	limit := uint32(reconciliationPageLimit)
	cursor := ""
	if afterChatID > 0 {
		cursor = strconv.FormatInt(afterChatID, 10)
	}
	page, err := ic.Sidecar.Dialogs(ctx, sidecar.DialogsRequest{
		Limit:  &limit,
		Cursor: cursor,
		Order:  sidecar.DialogsOrderStableChatID,
	})
	if err != nil {
		return false, fmt.Errorf("fetch Inline stable dialog recovery page: %w", err)
	}
	ic.cacheUsers(page.Users)
	if err := ic.reconcileAccountDeletes(ctx); err != nil {
		return false, err
	}

	// The first reconciliation page is a live dialogs RPC. The rest comes from the
	// sidecar store, but reply threads can make live requests not counted here.
	remainingRPCs := rpcBudget - 1
	for _, dialog := range page.Dialogs {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		ic.rememberDialog(dialog)
		if !dialog.StructureKnown && remainingRPCs <= 0 {
			return false, nil
		}
		place, project, err := ic.projectDialog(ctx, dialog)
		if place.asked {
			remainingRPCs--
		}
		if err != nil {
			return false, fmt.Errorf("place Inline chat %d in Matrix: %w", dialog.ChatID, err)
		}
		if !project {
			if err := ic.reconcileHiddenRemovals(ctx, dialog.ChatID); err != nil {
				return false, err
			}
			if err := ic.persistBridgeRecoveryCursor(ctx, dialog.ChatID); err != nil {
				return false, err
			}
			continue
		}
		if _, err := ic.loadHistoryCheckpoint(ctx, dialog.ChatID); err != nil {
			return false, fmt.Errorf("load Inline history checkpoint for chat %d: %w", dialog.ChatID, err)
		}
		for !place.threaded() && ic.needsHistoryDelivery(dialog) {
			if remainingRPCs <= 0 {
				return false, nil
			}
			before := ic.historyCheckpoint(dialog.ChatID)
			if err := ic.syncRecentHistory(ctx, dialog); err != nil {
				return false, fmt.Errorf("recover Inline history for chat %d: %w", dialog.ChatID, err)
			}
			remainingRPCs--
			if ic.historyCheckpoint(dialog.ChatID) <= before {
				return false, fmt.Errorf("Inline history recovery for chat %d did not advance", dialog.ChatID)
			}
			if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
				return false, err
			}
		}
		if !isDMDialog(dialog) {
			if remainingRPCs <= 0 {
				return false, nil
			}
			remainingRPCs--
		}
		if err := ic.reconcileDialogState(ctx, dialog); err != nil {
			return false, err
		}
		if !isDMDialog(dialog) {
			if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
				return false, err
			}
		}
		if err := ic.persistBridgeRecoveryCursor(ctx, dialog.ChatID); err != nil {
			return false, err
		}
	}
	return page.NextCursor == "", nil
}

func (ic *InlineClient) reconcileAccountDeletes(ctx context.Context) error {
	accountState, err := ic.fetchWorkspaceNavigation(ctx, false)
	if err != nil {
		return fmt.Errorf("fetch Inline account reconciliation state: %w", err)
	}
	for _, chatID := range accountState.DeletedChatIDs {
		if err := eventHandlingResultError("reconciled chat delete", ic.queueChatDelete(chatID, false)); err != nil {
			return err
		}
	}
	return nil
}

func (ic *InlineClient) reconcileSidecarState(ctx context.Context) error {
	dialogs, err := ic.fetchAllDialogsForReconciliation(ctx, 0)
	if err != nil {
		return err
	}
	if err := ic.reconcileAccountDeletes(ctx); err != nil {
		return err
	}

	for _, dialog := range dialogs {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := ic.reconcileDialogState(ctx, dialog); err != nil {
			return err
		}
		if !isDMDialog(dialog) {
			if err := sleepWithContext(ctx, startupRPCThrottle); err != nil {
				return err
			}
		}
	}
	return ic.reconcileUnfollowedThreads(ctx, dialogs)
}

func (ic *InlineClient) reconcileDialogState(ctx context.Context, dialog sidecar.DialogRecord) error {
	ic.forgetPins(dialog.ChatID)
	ic.rememberDialog(dialog)
	place, project, err := ic.projectDialog(ctx, dialog)
	if err != nil {
		return err
	}
	if !project {
		return ic.reconcileHiddenRemovals(ctx, dialog.ChatID)
	}
	if place.threaded() {
		// A thread that isn't in Matrix yet arrives with its original message.
		if bridged, err := ic.bridgedReplies(ctx, place, dialog.ChatID); err != nil || len(bridged) == 0 {
			return err
		}
		return ic.reconcileChatContents(ctx, dialog.ChatID)
	}
	info, err := ic.chatInfoForChat(ctx, dialog.ChatID, ic.dialogName(dialog))
	if err != nil {
		return fmt.Errorf("fetch Inline chat %d reconciliation info: %w", dialog.ChatID, err)
	}
	result := ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			PortalKey:    ic.portalKeyForChat(dialog.ChatID),
			Timestamp:    time.Now(),
			CreatePortal: true,
		},
		ChatInfo:        info,
		GetChatInfoFunc: ic.guardedChatInfo(info),
	})
	if err := eventHandlingResultError("reconciled chat resync", result); err != nil {
		return err
	}
	return ic.reconcileChatContents(ctx, dialog.ChatID)
}

// reconcileChatContents replays the adapter's stored messages, deletions,
// reactions and read state of a chat that's in Matrix.
func (ic *InlineClient) reconcileChatContents(ctx context.Context, chatID int64) error {
	state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
	if err != nil {
		return fmt.Errorf("fetch Inline chat %d durable state: %w", chatID, err)
	}
	if state.Deleted {
		return eventHandlingResultError("reconciled chat delete", ic.queueChatDelete(chatID, false))
	}
	if err := ic.reconcileMessageDeletes(ctx, chatID, state.DeletedMessageIDs); err != nil {
		return err
	}
	threaded, err := ic.isReplyThread(ctx, chatID)
	if err != nil {
		return err
	}
	if err := ic.reconcileCachedHistory(ctx, chatID, func(ctx context.Context, messages []sidecar.MessageRecord) error {
		return ic.replayCachedPage(ctx, chatID, messages, threaded)
	}); err != nil {
		return err
	}
	if err := ic.reconcileReactions(ctx, state); err != nil {
		return err
	}
	return ic.queueReadState(state.ReadState)
}

func (ic *InlineClient) fetchAllDialogsForReconciliation(ctx context.Context, afterChatID int64) ([]sidecar.DialogRecord, error) {
	limit := uint32(reconciliationPageLimit)
	cursor := ""
	if afterChatID > 0 {
		cursor = strconv.FormatInt(afterChatID, 10)
	}
	seen := make(map[string]struct{})
	dialogs := make([]sidecar.DialogRecord, 0)
	for pageIndex := 0; pageIndex < reconciliationMaxPages; pageIndex++ {
		request := sidecar.DialogsRequest{Limit: &limit, Cursor: cursor, Order: sidecar.DialogsOrderStableChatID}
		var page *sidecar.DialogsPage
		var err error
		if pageIndex == 0 {
			page, err = ic.Sidecar.Dialogs(ctx, request)
		} else {
			page, err = ic.Sidecar.CachedDialogs(ctx, request)
		}
		if err != nil {
			return nil, fmt.Errorf("fetch Inline dialogs for reconciliation: %w", err)
		}
		ic.cacheUsers(page.Users)
		dialogs = append(dialogs, page.Dialogs...)
		if page.NextCursor == "" {
			return dialogs, nil
		}
		if _, duplicate := seen[page.NextCursor]; duplicate {
			return nil, fmt.Errorf("Inline dialog reconciliation cursor repeated: %q", page.NextCursor)
		}
		seen[page.NextCursor] = struct{}{}
		cursor = page.NextCursor
	}
	return nil, fmt.Errorf("Inline dialog reconciliation exceeded %d pages", reconciliationMaxPages)
}

func (ic *InlineClient) invalidateEdits(ctx context.Context, chatID int64) error {
	if !ic.bridgeReady() {
		return nil
	}
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	ic.comparingEdits.CompareAndSwap(chatID, 0)
	// Skipping a hidden event must never create a portal.
	if portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID)); err != nil || portal == nil {
		return err
	}
	return ic.updateThreadMetadata(ctx, chatID, func(meta *PortalMetadata) bool {
		changed := meta.EditsCurrent
		meta.EditsCurrent = false
		return changed
	})
}

func (ic *InlineClient) beginEditComparison(ctx context.Context, chatID int64) (bool, error) {
	if !ic.bridgeReady() {
		return false, nil
	}
	ic.metadataSaveMu.Lock()
	ic.comparingEdits.Store(chatID)
	portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
	current := portal != nil && portalIdentityMetadata(portal).EditsCurrent
	ic.metadataSaveMu.Unlock()
	if err != nil || current {
		return false, err
	}
	if bridged, err := ic.hasMatrixCopy(ctx, chatID); err != nil || !bridged {
		return false, err
	}
	// The dialogs page may predate a hide processed while comparing another chat.
	return ic.shouldProjectChat(ctx, chatID, true)
}

// sendMissedEdits compares a visible chat's saved messages with Matrix. A failed
// edit doesn't stop the others, and leaves the chat to be compared again.
func (ic *InlineClient) sendMissedEdits(ctx context.Context, chatID int64) error {
	if visible, err := ic.beginEditComparison(ctx, chatID); err != nil || !visible {
		return err
	}
	var failed error
	convertEdit := func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data sidecar.MessageRecord) (*bridgev2.ConvertedEdit, error) {
		edit, err := convertInlineMessageEdit(ctx, portal, intent, existing, data)
		if err != nil {
			// Every retry would post mautrix's error notice. Ignoring the edit
			// posts none but counts as success, so keep the error here.
			failed = cmp.Or(failed, err)
			err = bridgev2.ErrIgnoringRemoteEvent
		}
		return edit, err
	}
	compare := func(msg sidecar.MessageRecord) error {
		existing, err := ic.bridgedMessage(ctx, makeMessageID(chatID, msg.MessageID))
		if err != nil {
			return err
		}
		if existing != nil && !savedBeforeRevisions(existing, msg) && ic.comparingEdits.Load() == chatID {
			// A parent hide leaves the thread's comparison armed.
			if visible, err := ic.shouldProjectChat(ctx, chatID, false); err != nil || !visible {
				ic.comparingEdits.Store(0)
				failed = cmp.Or(failed, err)
				return nil
			}
			evt := ic.remoteMessageEvent(msg)
			evt.HandleExistingFunc = func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data sidecar.MessageRecord) (bridgev2.UpsertResult, error) {
				result, err := upsertExistingInlineMessage(ctx, portal, intent, existing, data)
				for _, edit := range result.SubEvents {
					edit.(*simplevent.Message[sidecar.MessageRecord]).ConvertEditFunc = convertEdit
				}
				return result, err
			}
			// Inline may delete the message while this waits for the portal.
			// Without this, the bridge would post it again.
			deleted := false
			evt.ConvertMessageFunc = func(context.Context, *bridgev2.Portal, bridgev2.MatrixAPI, sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
				deleted = true
				return nil, bridgev2.ErrIgnoringRemoteEvent
			}
			result, _ := ic.deliverInlineMessage(ctx, chatPlace{key: existing.Room, threadRoot: existing.ThreadRoot}, evt)
			if result.Queued || !deleted {
				failed = cmp.Or(failed, eventHandlingResultError("missed edit", result))
			}
		}
		return nil
	}
	err := ic.reconcileCachedHistory(ctx, chatID, func(_ context.Context, messages []sidecar.MessageRecord) error {
		for _, msg := range messages {
			if err := compare(msg); err != nil {
				return err
			}
		}
		return nil
	})
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	if err != nil || failed != nil || ic.comparingEdits.Load() != chatID {
		return errors.Join(err, failed)
	}
	return ic.updateThreadMetadata(ctx, chatID, func(meta *PortalMetadata) bool {
		meta.EditsCurrent = true
		return true
	})
}

// savedBeforeRevisions reports whether a row from before 0.3.0 has nothing to
// show that Matrix lacks an edit. Its fingerprint covers media links, which
// Inline signs again, and it holds no revision, so a message fetched again
// since the upgrade looks edited when it isn't.
func savedBeforeRevisions(existing *database.Message, now sidecar.MessageRecord) bool {
	metadata, _ := existing.Metadata.(*MessageMetadata)
	if metadata != nil && (metadata.SourceRevision != nil || metadata.MatrixSentTextDigest != "" || strings.HasPrefix(metadata.InlineFingerprint, "v2:")) {
		return false
	}
	return now.Metadata.EditTimestamp == nil || (metadata != nil && metadata.InlineFingerprint == legacyInlineMessageFingerprint(now))
}

// reconcileCachedHistory visits a chat's saved messages a page at a time.
func (ic *InlineClient) reconcileCachedHistory(ctx context.Context, chatID int64, visit func(context.Context, []sidecar.MessageRecord) error) error {
	ctx, done := ic.copyHistory(ctx, chatID)
	defer done()
	limit := uint32(reconciliationPageLimit)
	after := int64(0)
	for pageIndex := 0; pageIndex < reconciliationMaxPages; pageIndex++ {
		page, err := ic.Sidecar.CachedHistory(ctx, sidecar.HistoryRequest{
			ChatID:         chatID,
			Limit:          &limit,
			AfterMessageID: &after,
		})
		if err != nil {
			return fmt.Errorf("fetch cached Inline history for chat %d: %w", chatID, err)
		}
		ic.cacheUsers(page.Users)
		if len(page.Messages) == 0 {
			if page.HasMore {
				return fmt.Errorf("cached Inline history for chat %d did not advance", chatID)
			}
			return nil
		}
		pageMax, err := cachedHistoryPageMax(page.Messages, after)
		if err != nil {
			return fmt.Errorf("validate cached Inline history for chat %d: %w", chatID, err)
		}
		for _, message := range page.Messages {
			if message.ChatID != chatID {
				return errors.New("cached history returned a foreign chat")
			}
		}
		if err := visit(ctx, page.Messages); err != nil {
			return err
		}
		after = pageMax
		if !page.HasMore {
			return nil
		}
	}
	return fmt.Errorf("cached Inline history reconciliation for chat %d exceeded %d pages", chatID, reconciliationMaxPages)
}

// replayCachedPage replays a page of the adapter's store in its stored order.
func (ic *InlineClient) replayCachedPage(ctx context.Context, chatID int64, messages []sidecar.MessageRecord, threaded bool) error {
	if threaded {
		var err error
		if messages, err = ic.currentReplies(ctx, chatID, messages); err != nil {
			return err
		}
	}
	for _, message := range messages {
		if err := eventHandlingResultError("reconciled message upsert", ic.queueInlineMessage(ctx, message)); err != nil {
			return err
		}
	}
	return nil
}

// currentReplies filters stored replies, since the store keeps ones that live
// history has dropped. A reply that Matrix lacks was removed if the checkpoint
// covers it. Otherwise it's kept only if Inline still has it.
func (ic *InlineClient) currentReplies(ctx context.Context, chatID int64, stored []sidecar.MessageRecord) ([]sidecar.MessageRecord, error) {
	checkpoint, err := ic.loadHistoryCheckpoint(ctx, chatID)
	if err != nil {
		return nil, err
	}
	var missed []int64
	// lacked holds each reply Matrix lacks, with its live record if any.
	lacked := map[int64]*sidecar.MessageRecord{}
	for _, message := range stored {
		existing, err := ic.bridgedMessage(ctx, makeMessageID(chatID, message.MessageID))
		if err != nil {
			return nil, err
		}
		if existing != nil {
			continue
		}
		lacked[message.MessageID] = nil
		if message.MessageID > checkpoint {
			missed = append(missed, message.MessageID)
		}
	}
	slices.Sort(missed)
	err = ic.walkLiveReplies(ctx, chatID, missed, func(settled []int64, live map[int64]sidecar.MessageRecord) error {
		for _, id := range settled {
			if message, ok := live[id]; ok {
				lacked[id] = &message
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	replay := make([]sidecar.MessageRecord, 0, len(stored))
	for _, message := range stored {
		if live, ok := lacked[message.MessageID]; !ok {
			replay = append(replay, message)
		} else if live != nil {
			replay = append(replay, *live)
		}
	}
	return replay, nil
}

func cachedHistoryPageMax(messages []sidecar.MessageRecord, previousAfter int64) (int64, error) {
	pageMax := previousAfter
	seen := make(map[int64]struct{}, len(messages))
	for _, message := range messages {
		if message.MessageID <= previousAfter {
			return previousAfter, fmt.Errorf(
				"message ID %d did not advance beyond page boundary %d",
				message.MessageID,
				previousAfter,
			)
		}
		if _, duplicate := seen[message.MessageID]; duplicate {
			return previousAfter, fmt.Errorf("duplicate message ID %d in cached history page", message.MessageID)
		}
		seen[message.MessageID] = struct{}{}
		if message.MessageID > pageMax {
			pageMax = message.MessageID
		}
	}
	if len(messages) > 0 && pageMax <= previousAfter {
		return previousAfter, errors.New("cached history page did not make progress")
	}
	return pageMax, nil
}

func (ic *InlineClient) reconcileReactions(ctx context.Context, state *sidecar.ChatStateSnapshot) error {
	if state == nil {
		return nil
	}
	byMessage := make(map[int64]map[networkid.UserID]*bridgev2.ReactionSyncUser)
	for _, reaction := range state.Reactions {
		users := byMessage[reaction.MessageID]
		if users == nil {
			users = make(map[networkid.UserID]*bridgev2.ReactionSyncUser)
			byMessage[reaction.MessageID] = users
		}
		userID := makeUserID(strconv.FormatInt(reaction.UserID, 10))
		user := users[userID]
		if user == nil {
			user = &bridgev2.ReactionSyncUser{HasAllReactions: true}
			users[userID] = user
		}
		user.Reactions = append(user.Reactions, &bridgev2.BackfillReaction{
			Sender: bridgev2.EventSender{
				Sender:   userID,
				IsFromMe: strconv.FormatInt(reaction.UserID, 10) == ic.AccountID,
			},
			EmojiID: networkid.EmojiID(normalizeReaction(reaction.Reaction)),
			Emoji:   normalizeReaction(reaction.Reaction),
		})
	}
	for _, messageID := range state.ReactionSnapshotMessageIDs {
		users := byMessage[messageID]
		if users == nil {
			users = make(map[networkid.UserID]*bridgev2.ReactionSyncUser)
		}
		room, err := ic.messageRoom(ctx, state.ChatID, messageID)
		if err != nil {
			return err
		}
		result := ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ReactionSync{
			EventMeta: simplevent.EventMeta{
				Type:      bridgev2.RemoteEventReactionSync,
				PortalKey: room,
				Timestamp: time.Now(),
			},
			TargetMessage: makeMessageID(state.ChatID, messageID),
			Reactions: &bridgev2.ReactionSyncData{
				Users:       users,
				HasAllUsers: true,
			},
		})
		if err := eventHandlingResultError("reconciled reaction snapshot", result); err != nil {
			return err
		}
	}
	return nil
}

func (ic *InlineClient) syncReadState(ctx context.Context, chatID int64) error {
	state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
	if err != nil {
		return fmt.Errorf("fetch Inline read state for chat %d: %w", chatID, err)
	}
	return ic.queueReadState(state.ReadState)
}

func (ic *InlineClient) handleSequencedSidecarEvent(ctx context.Context, envelope *sidecar.EventEnvelope) error {
	if envelope == nil {
		return nil
	}
	if envelope.Reliability == sidecar.EventBestEffort {
		if err := ic.handleSidecarEvent(ctx, envelope); err != nil {
			ic.UserLogin.Bridge.Log.Debug().Err(err).Msg("Dropping failed best-effort Inline sidecar event")
		}
		return nil
	}
	if envelope.Sequence == nil {
		return errors.New("lossless Inline sidecar event is missing a sequence")
	}
	namespace, generation, current := ic.sidecarEventCursor()
	if envelope.SessionNamespace != namespace {
		return fmt.Errorf("Inline sidecar event namespace %q does not match login namespace %q", envelope.SessionNamespace, namespace)
	}
	if envelope.Generation != generation {
		return fmt.Errorf("Inline sidecar event generation %q does not match login generation %q", envelope.Generation, generation)
	}
	sequence := *envelope.Sequence
	if sequence <= current {
		return ic.Sidecar.AckEventsGeneration(ctx, namespace, generation, current)
	}
	if sequence != current+1 {
		return fmt.Errorf("Inline sidecar event gap: got %d after %d", sequence, current)
	}

	if err := ic.handleSidecarEvent(ctx, envelope); err != nil {
		return err
	}
	if err := ic.persistSidecarSequence(ctx, sequence); err != nil {
		return err
	}
	return ic.Sidecar.AckEventsGeneration(ctx, namespace, generation, sequence)
}

func (ic *InlineClient) sidecarEventCursor() (string, string, uint64) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	return ic.storeNamespace, ic.sidecarEventGeneration, ic.lastSidecarSequence
}

func (ic *InlineClient) persistSidecarSequence(ctx context.Context, sequence uint64) error {
	ic.mu.RLock()
	generation := ic.sidecarEventGeneration
	ic.mu.RUnlock()
	return ic.persistSidecarEventCursor(ctx, generation, sequence)
}

func (ic *InlineClient) persistSidecarEventCursor(ctx context.Context, generation string, sequence uint64) error {
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	ic.mu.Lock()
	previousSequence := ic.lastSidecarSequence
	previousGeneration := ic.sidecarEventGeneration
	if generation == previousGeneration && sequence <= previousSequence {
		ic.mu.Unlock()
		return nil
	}
	ic.sidecarEventGeneration = generation
	ic.lastSidecarSequence = sequence
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if ok {
		meta.SidecarEventGeneration = generation
		meta.LastSidecarSequence = sequence
	}
	ic.mu.Unlock()

	if !ok {
		return errors.New("Inline user login metadata is unavailable")
	}
	if err := ic.UserLogin.Save(ctx); err != nil {
		ic.mu.Lock()
		ic.sidecarEventGeneration = previousGeneration
		ic.lastSidecarSequence = previousSequence
		meta.SidecarEventGeneration = previousGeneration
		meta.LastSidecarSequence = previousSequence
		ic.mu.Unlock()
		return fmt.Errorf("save Inline sidecar event sequence: %w", err)
	}
	ic.UserLogin.Bridge.Log.Debug().Uint64("sequence", sequence).Msg("Persisted Inline sidecar event cursor")
	return nil
}

func (ic *InlineClient) handleSidecarEvent(ctx context.Context, envelope *sidecar.EventEnvelope) error {
	if envelope == nil {
		return nil
	}
	switch envelope.Event.Type {
	case "ReconcileRequired":
		if envelope.Event.ReconcileRequired == nil || envelope.Sequence == nil || envelope.Reliability != sidecar.EventLossless {
			return errors.New("malformed Inline reconciliation request")
		}
		// The caller persists and acknowledges this sequence only after
		// reconciliation succeeds. Events after it still arrive normally.
		ic.loginLog().Warn().Uint64("event_bytes", envelope.Event.ReconcileRequired.EventBytes).Uint64("sequence", *envelope.Sequence).Msg("Reconciling oversized Inline event")
		return ic.reconcileSidecarState(ctx)
	case "StatusChanged":
		if envelope.Event.StatusChanged == nil {
			return errors.New("malformed StatusChanged sidecar event")
		}
		ic.handleStatusChanged(envelope.Event.StatusChanged)
		return nil
	case "TransactionChanged":
		if envelope.Event.TransactionChanged == nil {
			return errors.New("malformed TransactionChanged sidecar event")
		}
		switch state := sidecar.TransactionState(envelope.Event.TransactionChanged.State); state {
		case sidecar.TransactionQueued, sidecar.TransactionSent, sidecar.TransactionAcked:
			return nil
		case sidecar.TransactionCompleted, sidecar.TransactionFailed, sidecar.TransactionCancelled:
			ic.resolvePendingSend(ctx, envelope.Event.TransactionChanged, state)
			return nil
		default:
			return fmt.Errorf("unsupported Inline transaction state %q", envelope.Event.TransactionChanged.State)
		}
	case "ChatUpserted":
		if envelope.Event.ChatUpserted == nil {
			return errors.New("malformed ChatUpserted sidecar event")
		}
		ic.forgetPins(envelope.Event.ChatUpserted.ChatID)
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.ChatUpserted.ChatID, true, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		ic.markDialogDetailsStale(envelope.Event.ChatUpserted.ChatID)
		return eventHandlingResultError("chat resync", ic.queueChatResyncByID(ctx, envelope.Event.ChatUpserted.ChatID))
	case "UserRemovedFromChat":
		return ic.recordChatRemoval(ctx, envelope.Event.UserRemovedFromChat, true)
	case "UserAddedToChat":
		return ic.recordChatRemoval(ctx, envelope.Event.UserAddedToChat, false)
	case "ChatDeleted":
		if envelope.Event.ChatDeleted == nil {
			return errors.New("malformed ChatDeleted sidecar event")
		}
		return eventHandlingResultError("chat delete", ic.queueChatDelete(envelope.Event.ChatDeleted.ChatID, true))
	case "ChatParticipantsChanged":
		if envelope.Event.ChatParticipantsChanged == nil {
			return errors.New("malformed ChatParticipantsChanged sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.ChatParticipantsChanged.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		ic.markDialogDetailsStale(envelope.Event.ChatParticipantsChanged.ChatID)
		return eventHandlingResultError("participant resync", ic.queueChatResyncByID(ctx, envelope.Event.ChatParticipantsChanged.ChatID))
	case "UserUpserted":
		if envelope.Event.UserUpserted == nil {
			return errors.New("malformed UserUpserted sidecar event")
		}
		return ic.refreshInlineUserProfile(ctx, envelope.Event.UserUpserted.UserID)
	case "SpaceUpserted":
		if envelope.Event.SpaceUpserted == nil {
			return errors.New("malformed SpaceUpserted sidecar event")
		}
		return ic.queueSpaceDialogResync(ctx, envelope.Event.SpaceUpserted.SpaceID)
	case "SpaceMemberChanged":
		if envelope.Event.SpaceMemberChanged == nil {
			return errors.New("malformed SpaceMemberChanged sidecar event")
		}
		return ic.queueSpaceDialogResync(ctx, envelope.Event.SpaceMemberChanged.SpaceID)
	case "UserSettingsChanged":
		if envelope.Event.UserSettingsChanged == nil {
			return errors.New("malformed UserSettingsChanged sidecar event")
		}
		ic.UserLogin.Bridge.Log.Debug().Msg("Handled Inline user settings event with no Matrix projection")
		return nil
	case "MessageActionInvoked":
		if envelope.Event.MessageActionInvoked == nil {
			return errors.New("malformed MessageActionInvoked sidecar event")
		}
		ic.UserLogin.Bridge.Log.Debug().
			Int64("chat_id", envelope.Event.MessageActionInvoked.ChatID).
			Int64("message_id", envelope.Event.MessageActionInvoked.MessageID).
			Msg("Handled Inline message action event with no Matrix projection")
		return nil
	case "MessageActionAnswered":
		if envelope.Event.MessageActionAnswered == nil {
			return errors.New("malformed MessageActionAnswered sidecar event")
		}
		ic.UserLogin.Bridge.Log.Debug().Msg("Handled Inline message action response with no Matrix projection")
		return nil
	case "MessageUpserted":
		if envelope.Event.MessageUpserted == nil {
			return errors.New("malformed MessageUpserted sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.MessageUpserted.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return ic.syncMessageUpsert(ctx, envelope.Event.MessageUpserted.ChatID, envelope.Event.MessageUpserted.MessageID)
	case "MessageStored":
		if envelope.Event.MessageStored == nil {
			return errors.New("malformed MessageStored sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.MessageStored.Message.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return eventHandlingResultError("message upsert", ic.queueInlineMessage(ctx, envelope.Event.MessageStored.Message))
	case "MessageDeleted":
		if envelope.Event.MessageDeleted == nil {
			return errors.New("malformed MessageDeleted sidecar event")
		}
		ic.noteDeleted(envelope.Event.MessageDeleted.ChatID, envelope.Event.MessageDeleted.MessageID)
		if skip, err := ic.skipHiddenChatRemoval(ctx, envelope.Event.MessageDeleted.ChatID, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return eventHandlingResultError("message delete", ic.queueInlineMessageDelete(ctx, envelope.Event.MessageDeleted.ChatID, envelope.Event.MessageDeleted.MessageID))
	case "ChatHistoryCleared":
		if envelope.Event.ChatHistoryCleared == nil {
			return errors.New("malformed ChatHistoryCleared sidecar event")
		}
		ic.noteCleared(envelope.Event.ChatHistoryCleared.ChatID, envelope.Event.ChatHistoryCleared.BeforeDate)
		if skip, err := ic.skipHiddenChatRemoval(ctx, envelope.Event.ChatHistoryCleared.ChatID, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return ic.queueChatHistoryClear(ctx, envelope.Event.ChatHistoryCleared)
	case "ReactionChanged":
		if envelope.Event.ReactionChanged == nil {
			return errors.New("malformed ReactionChanged sidecar event")
		}
		skipHidden := func() (bool, error) {
			if envelope.Event.ReactionChanged.Removed {
				return ic.skipHiddenChatRemoval(ctx, envelope.Event.ReactionChanged.ChatID, envelope.Event.Type)
			}
			return ic.skipHiddenChatEvent(ctx, envelope.Event.ReactionChanged.ChatID, false, envelope.Event.Type)
		}
		if skip, err := skipHidden(); err != nil {
			return err
		} else if skip {
			return nil
		}
		return eventHandlingResultError("reaction", ic.queueInlineReaction(ctx, envelope.Event.ReactionChanged))
	case "ReadStateChanged":
		if envelope.Event.ReadStateChanged == nil {
			return errors.New("malformed ReadStateChanged sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.ReadStateChanged.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return ic.syncReadState(ctx, envelope.Event.ReadStateChanged.ChatID)
	case "Typing":
		if envelope.Event.Typing == nil {
			return errors.New("malformed Typing sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.Typing.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		if hasRoom, err := ic.hasMatrixRoom(ctx, envelope.Event.Typing.ChatID); err != nil || !hasRoom {
			// Matrix can't show who is typing in a thread, only in its whole room.
			return err
		}
		return eventHandlingResultError("typing", ic.queueInlineTyping(envelope.Event.Typing))
	case "UserStatusChanged":
		if envelope.Event.UserStatusChanged == nil {
			return errors.New("malformed UserStatusChanged sidecar event")
		}
		ic.queuePresence(envelope.Event.UserStatusChanged, time.Now())
		return nil
	case "BotPresenceChanged":
		if envelope.Event.BotPresenceChanged == nil {
			return errors.New("malformed BotPresenceChanged sidecar event")
		}
		return nil
	case "NewMessageNotification":
		if envelope.Event.NewMessageNotification == nil {
			return errors.New("malformed NewMessageNotification sidecar event")
		}
		if skip, err := ic.skipHiddenChatEvent(ctx, envelope.Event.NewMessageNotification.Message.ChatID, false, envelope.Event.Type); err != nil {
			return err
		} else if skip {
			return nil
		}
		return eventHandlingResultError("message notification", ic.queueInlineMessage(ctx, envelope.Event.NewMessageNotification.Message))
	default:
		// A newer adapter sent an event this connector doesn't know. Holding
		// it would stall every later event, so it's logged and acknowledged.
		logEvt := ic.loginLog().Debug()
		if _, seen := loggedUnknownSidecarEvents.LoadOrStore(envelope.Event.Type, struct{}{}); !seen {
			logEvt = ic.loginLog().Warn()
		}
		logEvt.Str("event_type", envelope.Event.Type).Msg("Skipping Inline sidecar event this bridge version doesn't know")
		return nil
	}
}

// loggedUnknownSidecarEvents keeps unknown event types to warn about each once.
var loggedUnknownSidecarEvents sync.Map

func (ic *InlineClient) refreshInlineUserProfile(ctx context.Context, userID int64) error {
	limit := uint32(1)
	page, err := ic.Sidecar.CachedDialogs(ctx, sidecar.DialogsRequest{Limit: &limit})
	if err != nil {
		return fmt.Errorf("fetch cached Inline users: %w", err)
	}
	ic.cacheUsers(page.Users)
	user, ok := ic.cachedUser(userID)
	if !ok {
		// Nothing durable to project. Failing would replay this event forever
		// and hold up every later event; the ghost picks up the profile on the
		// next sync that includes the user.
		ic.loginLog().Debug().Int64("user_id", userID).Msg("Updated Inline user isn't in durable state; skipping ghost refresh")
		return nil
	}
	ghost, err := ic.UserLogin.Bridge.GetGhostByID(ctx, makeUserID(strconv.FormatInt(userID, 10)))
	if err != nil {
		return fmt.Errorf("load Matrix ghost for Inline user %d: %w", userID, err)
	}
	ghost.UpdateInfo(ctx, ic.userInfoFromRecord(user))
	if strconv.FormatInt(userID, 10) == ic.AccountID {
		ic.ensureRemoteProfile(ctx)
	}
	return nil
}

func (ic *InlineClient) syncMessageUpsert(ctx context.Context, chatID, messageID int64) error {
	msg, err := ic.inlineMessage(ctx, chatID, messageID)
	if err != nil {
		return fmt.Errorf("fetch Inline message upsert: %w", err)
	}
	if msg != nil {
		return eventHandlingResultError("message upsert", ic.queueInlineMessage(ctx, *msg))
	}
	// The message is no longer in history (deleted since the update). There is
	// nothing to bridge, and failing would replay this event forever.
	ic.loginLog().Debug().Int64("chat_id", chatID).Int64("message_id", messageID).Msg("Updated Inline message is no longer in history; skipping")
	return nil
}

// loginLog is the login's logger, or a no-op one for a client without a login.
func (ic *InlineClient) loginLog() *zerolog.Logger {
	if ic == nil || ic.UserLogin == nil {
		nop := zerolog.Nop()
		return &nop
	}
	return &ic.UserLogin.Log
}

func (ic *InlineClient) handleStatusChanged(evt *sidecar.StatusChangedEvent) {
	switch evt.Status {
	case sidecar.StatusConnected:
		ic.setLoggedIn(true)
		ic.UserLogin.BridgeState.Send(status.BridgeState{StateEvent: status.StateConnected})
	case sidecar.StatusReconnecting:
		ic.setLoggedIn(true)
		bridgeState := status.BridgeState{
			StateEvent: status.StateTransientDisconnect,
			Error:      "inline-sidecar-reconnecting",
			Message:    "Inline sidecar is reconnecting",
		}
		if evt.Failure != nil {
			bridgeState.Message = evt.Failure.Message
		}
		ic.UserLogin.BridgeState.Send(bridgeState)
	case sidecar.StatusAuthRequired, sidecar.StatusAuthExpired, sidecar.StatusLoggedOut:
		ic.setLoggedIn(false)
		ic.markBadCredentials("inline-auth-required", "Inline session needs relogin")
	default:
		ic.setLoggedIn(false)
		bridgeState := status.BridgeState{
			StateEvent: status.StateTransientDisconnect,
			Error:      "inline-not-connected",
			Message:    fmt.Sprintf("Inline sidecar status is %s", evt.Status),
			UserAction: status.UserActionRestart,
		}
		if evt.Failure != nil {
			bridgeState.Message = evt.Failure.Message
		}
		ic.UserLogin.BridgeState.Send(bridgeState)
	}
}

func (ic *InlineClient) queueDialogResync(ctx context.Context, dialog sidecar.DialogRecord) bridgev2.EventHandlingResult {
	if cached, ok := ic.cachedDialog(dialog.ChatID); ok {
		dialog = cached
	}
	place, project, err := ic.projectDialog(ctx, dialog)
	if err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(err)
	}
	if !project || place.threaded() {
		return bridgev2.EventHandlingResultIgnored
	}
	chatInfo := ic.chatInfoForDialog(ctx, dialog, ic.dialogName(dialog))
	chatID := dialog.ChatID
	return ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			PortalKey:    ic.portalKeyForChat(dialog.ChatID),
			Timestamp:    time.Now(),
			CreatePortal: true,
			PostHandleFunc: func(ctx context.Context, portal *bridgev2.Portal) {
				ic.applyPendingTag(ctx, portal, chatID)
			},
		},
		ChatInfo:        chatInfo,
		GetChatInfoFunc: ic.guardedChatInfo(chatInfo),
	})
}

func dialogDisplayName(dialog sidecar.DialogRecord) string {
	if dialog.Title == nil {
		return ""
	}
	title := strings.TrimSpace(*dialog.Title)
	if title == "" {
		return ""
	}
	if dialog.Emoji != nil {
		if emoji := strings.TrimSpace(*dialog.Emoji); emoji != "" {
			return emoji + " " + title
		}
	}
	return title
}

func (ic *InlineClient) queueChatResyncByID(ctx context.Context, chatID int64) bridgev2.EventHandlingResult {
	if dialog, ok := ic.cachedDialog(chatID); ok {
		return ic.queueDialogResync(ctx, dialog)
	}
	return ic.queueDialogResync(ctx, sidecar.DialogRecord{ChatID: chatID})
}

func (ic *InlineClient) queueSpaceDialogResync(ctx context.Context, spaceID int64) error {
	ic.forgetWorkspaceAdmins(spaceID)
	if err := ic.refreshWorkspaceNavigation(ctx); err != nil {
		return err
	}
	dialogs, err := ic.fetchAllDialogsForReconciliation(ctx, 0)
	if err != nil {
		return err
	}
	for _, dialog := range dialogs {
		if dialog.SpaceID == nil || *dialog.SpaceID != spaceID {
			continue
		}
		if !ic.shouldProjectDialog(ctx, dialog) {
			// An unbridged chat may still have an old room. Update only its levels.
			portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(dialog.ChatID))
			if err != nil {
				return err
			}
			if portal == nil || portal.MXID == "" {
				continue
			}
			members := &bridgev2.ChatMemberList{}
			ic.applyWorkspaceDeleteRule(ctx, spaceID, dialog.ChatID, members)
			if members.PowerLevels == nil {
				continue
			}
			if dialog.Kind == "chat" {
				ic.allowRoomActions(members)
			}
			portal.ProcessChatInfoChange(ctx, bridgev2.EventSender{}, ic.UserLogin, &bridgev2.ChatInfoChange{MemberChanges: members}, time.Time{})
			continue
		}
		ic.markDialogDetailsStale(dialog.ChatID)
		if err := eventHandlingResultError("space dialog resync", ic.queueDialogResync(ctx, dialog)); err != nil {
			return err
		}
	}
	return nil
}

// A membership removal is followed by ChatDeleted. Save the distinction before
// acknowledging the removal so replay after a crash cannot erase shared replies.
func (ic *InlineClient) recordChatRemoval(ctx context.Context, evt *sidecar.ChatIDEvent, removed bool) error {
	if evt == nil || evt.ChatID <= 0 {
		return errors.New("malformed Inline chat membership event")
	}
	ic.metadataSaveMu.Lock()
	defer ic.metadataSaveMu.Unlock()
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	if !ok || meta == nil {
		return errors.New("Inline user login metadata is unavailable")
	}
	if meta.RemovedChats[evt.ChatID] == removed {
		return nil
	}
	previous := meta.RemovedChats
	next := make(map[int64]bool, len(previous)+1)
	for k, v := range previous {
		next[k] = v
	}
	if removed {
		next[evt.ChatID] = true
	} else {
		delete(next, evt.ChatID)
	}
	ic.mu.Lock()
	meta.RemovedChats = next
	ic.mu.Unlock()
	if err := ic.UserLogin.Save(ctx); err != nil {
		ic.mu.Lock()
		meta.RemovedChats = previous
		ic.mu.Unlock()
		return fmt.Errorf("save Inline chat membership: %w", err)
	}
	return nil
}

func (ic *InlineClient) removedFromChat(chatID int64) bool {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata)
	return ok && meta != nil && meta.RemovedChats[chatID]
}

func (ic *InlineClient) queueChatDelete(chatID int64, fromEvent bool) bridgev2.EventHandlingResult {
	ctx := ic.UserLogin.Bridge.BackgroundCtx
	ic.noteCleared(chatID, nil)
	// A snapshot tombstone alone cannot distinguish deletion from lost access.
	if fromEvent && !ic.removedFromChat(chatID) {
		if err := ic.removeBridgedMessages(ctx, chatID, nil, ic.portalKeyForChat(chatID).ID); err != nil {
			return bridgev2.EventHandlingResultFailed.WithError(err)
		}
		if err := ic.resetThreadCheckpoint(ctx, chatID); err != nil {
			return bridgev2.EventHandlingResultFailed.WithError(err)
		}
	}
	ic.mu.Lock()
	delete(ic.dialogs, chatID)
	delete(ic.details, chatID)
	for root, threadID := range ic.replyThreads {
		if threadID == chatID {
			// The next Matrix reply there starts a new thread.
			delete(ic.replyThreads, root)
			delete(ic.behindThreads, threadID)
		}
	}
	ic.mu.Unlock()
	if err := ic.removeChatWorkspaceLinks(ctx, chatID); err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(fmt.Errorf("remove deleted Inline chat navigation: %w", err))
	}
	return ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.ChatDelete{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventChatDelete,
			PortalKey: ic.portalKeyForChat(chatID),
			Timestamp: time.Now(),
		},
		OnlyForMe: true,
	})
}

func (ic *InlineClient) cacheUsers(users []sidecar.UserRecord) {
	if len(users) == 0 {
		return
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.users == nil {
		ic.users = make(map[int64]sidecar.UserRecord, len(users))
	}
	for _, user := range users {
		if user.UserID <= 0 {
			continue
		}
		ic.users[user.UserID] = user
	}
}

func (ic *InlineClient) rememberDialog(dialog sidecar.DialogRecord) bool {
	if dialog.ChatID <= 0 {
		return false
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.dialogs == nil {
		ic.dialogs = make(map[int64]sidecar.DialogRecord)
	}
	previous, ok := ic.dialogs[dialog.ChatID]
	tagChanged := false
	if ok {
		dialog = mergeDialogStructure(previous, dialog)
		if dialog.Pinned == nil {
			dialog.Pinned = previous.Pinned
		}
		if dialog.Archived == nil {
			dialog.Archived = previous.Archived
		}
		tagChanged = ic.noteDialogTagChange(previous, dialog)
	}
	ic.dialogs[dialog.ChatID] = dialog
	changed := !ok || tagChanged || !sameDialogRecord(previous, dialog)
	if !ok || !int64PtrEqual(previous.PeerUserID, dialog.PeerUserID) {
		delete(ic.details, dialog.ChatID)
	}
	return changed
}

func (ic *InlineClient) forgetDialog(chatID int64) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	delete(ic.dialogs, chatID)
}

func (ic *InlineClient) cachedDialog(chatID int64) (sidecar.DialogRecord, bool) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	dialog, ok := ic.dialogs[chatID]
	return dialog, ok
}

func sameDialogRecord(left, right sidecar.DialogRecord) bool {
	return sameDialogStructure(left, right) && left.ChatID == right.ChatID &&
		int64PtrEqual(left.PeerUserID, right.PeerUserID) &&
		stringPtrEqual(left.Title, right.Title) &&
		stringPtrEqual(left.Emoji, right.Emoji) &&
		int64PtrEqual(left.LastMessageID, right.LastMessageID) &&
		int64PtrEqual(left.SyncedThroughMessageID, right.SyncedThroughMessageID) &&
		boolPtrEqual(left.ChatListHidden, right.ChatListHidden) &&
		uint32PtrEqual(left.UnreadCount, right.UnreadCount)
}

func boolPtrEqual(left, right *bool) bool {
	return (left == nil && right == nil) || (left != nil && right != nil && *left == *right)
}

func isDMDialog(dialog sidecar.DialogRecord) bool {
	return dialog.Kind != "chat" && dialog.PeerUserID != nil && *dialog.PeerUserID > 0
}

func (ic *InlineClient) needsDialogDetailsSync(chatID int64) bool {
	if chatID <= 0 {
		return false
	}
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	_, ok := ic.details[chatID]
	return !ok
}

func (ic *InlineClient) markDialogDetailsSynced(chatID int64) {
	if chatID <= 0 {
		return
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if ic.details == nil {
		ic.details = make(map[int64]struct{})
	}
	ic.details[chatID] = struct{}{}
}

func (ic *InlineClient) markDialogDetailsStale(chatID int64) {
	if chatID <= 0 {
		return
	}
	ic.mu.Lock()
	defer ic.mu.Unlock()
	delete(ic.details, chatID)
}

func (ic *InlineClient) cachedUser(userID int64) (sidecar.UserRecord, bool) {
	ic.mu.RLock()
	defer ic.mu.RUnlock()
	user, ok := ic.users[userID]
	return user, ok
}

func (ic *InlineClient) chatInfoForChat(ctx context.Context, chatID int64, name *string) (*bridgev2.ChatInfo, error) {
	dialog, known := ic.cachedDialog(chatID)
	if known && isDMDialog(dialog) {
		return ic.chatInfoForDialog(ctx, dialog, name), nil
	}
	if !known || dialog.Kind == "" || dialog.Kind == "unknown" {
		state, err := ic.Sidecar.ChatState(ctx, sidecar.ChatStateRequest{ChatID: chatID})
		if err != nil {
			return nil, fmt.Errorf("failed to fetch Inline conversation identity: %w", err)
		}
		if state.Deleted {
			return nil, fmt.Errorf("Inline chat %d is no longer accessible", chatID)
		}
		if state.Dialog != nil && state.Dialog.ChatID == chatID {
			ic.rememberDialog(*state.Dialog)
			dialog, known = ic.cachedDialog(chatID)
			if isDMDialog(dialog) {
				return ic.chatInfoForDialog(ctx, dialog, name), nil
			}
		}
	}
	page, err := ic.Sidecar.ChatParticipants(ctx, sidecar.ChatParticipantsRequest{ChatID: chatID})
	if err != nil {
		return nil, fmt.Errorf("failed to fetch Inline chat participants: %w", err)
	}
	ic.cacheUsers(page.Users)
	if !known {
		dialog = sidecar.DialogRecord{ChatID: chatID}
	}
	info := ic.chatInfoForDialog(ctx, dialog, name)
	participants := ic.chatMemberListFromParticipants(ctx, page)
	if participants != nil {
		info.Members = participants
	}
	if dialog.SpaceID != nil {
		// Without participants, workspace roles can still show that an admin was
		// demoted. The empty list carries only power levels, not membership.
		if participants == nil {
			hasRoom, err := ic.hasMatrixRoom(ctx, chatID)
			if err != nil {
				return nil, err
			}
			if !hasRoom {
				// Keep the login invite and room levels from chatInfoForDialog.
				return info, nil
			}
			info.Members = &bridgev2.ChatMemberList{}
		}
		ic.applyWorkspaceDeleteRule(ctx, *dialog.SpaceID, chatID, info.Members)
	}
	if dialog.Kind == "chat" {
		ic.allowRoomActions(info.Members)
	}
	return info, nil
}

func (ic *InlineClient) chatInfoForDialog(ctx context.Context, dialog sidecar.DialogRecord, name *string) *bridgev2.ChatInfo {
	info := &bridgev2.ChatInfo{Name: name, CanBackfill: true}
	if ic.mutedAtCreation(dialog) {
		info.UserLocal = mutedForeverInfo()
	}
	if tag := ic.creationTag(dialog); tag != nil {
		if info.UserLocal == nil {
			info.UserLocal = &bridgev2.UserLocalPortalInfo{}
		}
		info.UserLocal.Tag = tag
	}
	if isDMDialog(dialog) {
		roomType := database.RoomTypeDM
		info.Type, info.Name = &roomType, nil
		info.Members = ic.chatMemberListForDM(ctx, *dialog.PeerUserID)
	} else {
		info.Members = ic.chatMemberListForKnownSelf(ctx)
		if dialog.Kind == "chat" {
			roomType := database.RoomTypeDefault
			info.Type = &roomType
			ic.allowRoomActions(info.Members)
		}
	}
	info.ExtraUpdates = func(updateCtx context.Context, portal *bridgev2.Portal) bool {
		changed := ic.updateChildContext(updateCtx, portal, dialog)
		if err := ic.syncDialogWorkspaceLink(updateCtx, portal, dialog); err != nil && ic.UserLogin != nil && ic.UserLogin.Bridge != nil {
			ic.UserLogin.Bridge.Log.Warn().Err(err).Int64("chat_id", dialog.ChatID).Msg("Failed to update Inline workspace navigation")
		}
		return changed
	}
	return info
}

func (ic *InlineClient) chatMemberListFromParticipants(ctx context.Context, page *sidecar.ChatParticipantsPage) *bridgev2.ChatMemberList {
	if page == nil {
		return nil
	}
	members := make(bridgev2.ChatMemberMap, len(page.Participants))
	for _, participant := range page.Participants {
		if participant.UserID <= 0 {
			continue
		}
		userID := makeUserID(strconv.FormatInt(participant.UserID, 10))
		member := bridgev2.ChatMember{
			EventSender: bridgev2.EventSender{
				Sender:   userID,
				IsFromMe: ic.IsThisUser(ctx, userID),
			},
			Membership: event.MembershipJoin,
		}
		keepSelfMembership(&member)
		if user, ok := ic.cachedUser(participant.UserID); ok {
			member.UserInfo = ic.userInfoFromRecord(user)
		} else {
			name := strconv.FormatInt(participant.UserID, 10)
			member.UserInfo = &bridgev2.UserInfo{Name: &name}
		}
		members[userID] = member
	}
	if len(members) == 0 {
		return nil
	}
	if selfID := ic.GetUserID(); selfID != "" {
		if _, ok := members[selfID]; !ok {
			members[selfID] = ic.chatMemberForUserID(ctx, selfID)
		}
	}

	memberList := &bridgev2.ChatMemberList{
		IsFull:                     true,
		CheckAllLogins:             true,
		ExcludeChangesFromTimeline: true,
		TotalMemberCount:           len(members),
		MemberMap:                  members,
	}
	return memberList
}

func (ic *InlineClient) chatMemberListForDM(ctx context.Context, peerUserID int64) *bridgev2.ChatMemberList {
	members := make(bridgev2.ChatMemberMap, 2)
	if selfID := ic.GetUserID(); selfID != "" {
		members[selfID] = ic.chatMemberForUserID(ctx, selfID)
	}
	otherUserID := makeUserID(strconv.FormatInt(peerUserID, 10))
	members[otherUserID] = ic.chatMemberForUserID(ctx, otherUserID)
	return &bridgev2.ChatMemberList{
		IsFull:                     true,
		CheckAllLogins:             true,
		ExcludeChangesFromTimeline: true,
		TotalMemberCount:           len(members),
		OtherUserID:                otherUserID,
		MemberMap:                  members,
	}
}

func (ic *InlineClient) chatMemberListForKnownSelf(ctx context.Context) *bridgev2.ChatMemberList {
	selfID := ic.GetUserID()
	if selfID == "" {
		return nil
	}
	return &bridgev2.ChatMemberList{
		IsFull:                     false,
		CheckAllLogins:             true,
		ExcludeChangesFromTimeline: true,
		MemberMap: bridgev2.ChatMemberMap{
			selfID: ic.chatMemberForUserID(ctx, selfID),
		},
	}
}

func (ic *InlineClient) createDMWithUserID(ctx context.Context, userID int64) (*bridgev2.CreateChatResponse, error) {
	chat, err := ic.Sidecar.CreateDM(ctx, sidecar.CreateDMRequest{UserID: userID})
	if err != nil {
		return nil, inlineRespError(fmt.Errorf("Inline sidecar create DM failed: %w", err))
	}
	if chat != nil {
		ic.rememberDialog(sidecar.DialogRecord{
			ChatID:     chat.ChatID,
			Kind:       "direct_message",
			PeerUserID: &userID,
			Title:      chat.Title,
		})
	}
	participantIDs := []networkid.UserID{makeUserID(strconv.FormatInt(userID, 10))}
	return ic.createChatResponse(ctx, chat, ic.chatInfoForCreatedChat(ctx, chat, participantIDs)), nil
}

func (ic *InlineClient) createChatResponse(ctx context.Context, chat *sidecar.CreatedChat, info *bridgev2.ChatInfo) *bridgev2.CreateChatResponse {
	if chat == nil {
		return &bridgev2.CreateChatResponse{}
	}
	return &bridgev2.CreateChatResponse{
		PortalKey:  ic.portalKeyForChat(chat.ChatID),
		PortalInfo: info,
	}
}

func (ic *InlineClient) chatInfoForCreatedChat(ctx context.Context, chat *sidecar.CreatedChat, participantIDs []networkid.UserID) *bridgev2.ChatInfo {
	var name *string
	if chat != nil && chat.Title != nil {
		name = optionalString(*chat.Title)
	}
	members := make(bridgev2.ChatMemberMap, len(participantIDs)+1)
	if selfID := ic.GetUserID(); selfID != "" {
		members[selfID] = ic.chatMemberForUserID(ctx, selfID)
	}
	for _, userID := range participantIDs {
		if userID == "" {
			continue
		}
		members[userID] = ic.chatMemberForUserID(ctx, userID)
		if name == nil && !ic.IsThisUser(ctx, userID) {
			if parsed, err := strconv.ParseInt(string(userID), 10, 64); err == nil {
				if user, ok := ic.cachedUser(parsed); ok {
					displayName := ic.names.userName(user)
					name = &displayName
				}
			}
		}
	}
	memberList := &bridgev2.ChatMemberList{
		IsFull:                     false,
		CheckAllLogins:             true,
		ExcludeChangesFromTimeline: true,
		TotalMemberCount:           len(members),
		MemberMap:                  members,
	}
	roomType := database.RoomTypeDefault
	if chat != nil {
		if dialog, ok := ic.cachedDialog(chat.ChatID); ok && isDMDialog(dialog) {
			return ic.chatInfoForDialog(ctx, dialog, nil)
		}
	}

	ic.allowRoomActions(memberList)
	return &bridgev2.ChatInfo{
		Type:        &roomType,
		Name:        name,
		Members:     memberList,
		CanBackfill: true,
	}
}

func (ic *InlineClient) chatMemberForUserID(ctx context.Context, userID networkid.UserID) bridgev2.ChatMember {
	member := bridgev2.ChatMember{
		EventSender: bridgev2.EventSender{
			Sender:   userID,
			IsFromMe: ic.IsThisUser(ctx, userID),
		},
		Membership: event.MembershipJoin,
	}
	keepSelfMembership(&member)
	if parsed, err := strconv.ParseInt(string(userID), 10, 64); err == nil {
		member.UserInfo = ic.userInfoForID(parsed)
	}
	return member
}

// keepSelfMembership lets a member list keep the Matrix user in the room
// without rejoining one they left: the join only applies while they're joined.
// Room creation ignores it, and bridgev2 invites the user back when the next
// Inline message arrives.
func keepSelfMembership(member *bridgev2.ChatMember) {
	if member.IsFromMe {
		member.PrevMembership = event.MembershipJoin
	}
}

func (ic *InlineClient) userInfoForID(userID int64) *bridgev2.UserInfo {
	if user, ok := ic.cachedUser(userID); ok {
		return ic.userInfoFromRecord(user)
	}
	name := strconv.FormatInt(userID, 10)
	return &bridgev2.UserInfo{Name: &name}
}

func eventHandlingResultError(kind string, result bridgev2.EventHandlingResult) error {
	if result.Success && !result.Queued && result.Error == nil {
		return nil
	}
	if result.Error != nil {
		return fmt.Errorf("mautrix rejected Inline %s event: %w", kind, result.Error)
	}
	return fmt.Errorf("mautrix rejected Inline %s event", kind)
}

func (ic *InlineClient) queueInlineMessage(ctx context.Context, msg sidecar.MessageRecord) bridgev2.EventHandlingResult {
	// Live events must let the confirmation behind them through. Only a
	// history scan needs to hold its coverage checkpoint at a pending echo.
	result, _ := ic.projectInlineMessage(ctx, msg)
	return result
}

// projectInlineMessage reports whether delivery is deferred for a pending send.
func (ic *InlineClient) projectInlineMessage(ctx context.Context, msg sidecar.MessageRecord) (bridgev2.EventHandlingResult, bool) {
	if msg.ChatID <= 0 || msg.MessageID <= 0 {
		return bridgev2.EventHandlingResultFailed.WithError(errors.New("invalid Inline message identity")), false
	}
	place, bridged, err := ic.placeMessage(ctx, msg.ChatID, msg.MessageID)
	if err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(err), false
	}
	if place.waiting {
		return bridgev2.EventHandlingResultIgnored, false
	}
	if place.threaded() && !bridged {
		if txnID, pending := ic.pendingEcho(place, msg); txnID == "" {
			// A thread starts with its original message's update, which brings every
			// reply in order. Inline also resends each chat's latest message when it
			// connects; on its own that would drop one old reply into every thread.
			if replies, err := ic.bridgedReplies(ctx, place, msg.ChatID); err != nil {
				return bridgev2.EventHandlingResultFailed.WithError(err), false
			} else if len(replies) == 0 || ic.threadBehind(msg.ChatID) {
				return bridgev2.EventHandlingResultIgnored, pending
			}
		}
	}
	result, echoPending := ic.deliverInlineMessage(ctx, place, ic.remoteMessageEvent(msg))
	if !historyDeliveryAccepted(result) || echoPending || ic.deletedDuringCopy(ctx, msg) {
		return result, echoPending
	}
	if err := ic.syncReplyThread(ctx, msg); err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(err), false
	}
	return result, false
}

// deliverInlineMessage puts a message in its place and checks that it got there.
// echoPending means it's a Matrix send whose own confirmation will place it.
func (ic *InlineClient) deliverInlineMessage(ctx context.Context, place chatPlace, evt *simplevent.Message[sidecar.MessageRecord]) (result bridgev2.EventHandlingResult, echoPending bool) {
	msg := evt.Data
	if ic.deletedDuringCopy(ctx, msg) {
		return bridgev2.EventHandlingResultIgnored, false
	}
	evt.PortalKey = place.key
	evt.TransactionID, _ = ic.pendingEcho(place, msg)
	evt.CreatePortal = !place.threaded()
	var refused matrixSendFailure
	var room id.RoomID
	evt.PreHandleFunc = func(_ context.Context, portal *bridgev2.Portal) { room = portal.MXID }
	evt.MutateContextFunc = func(ctx context.Context) context.Context {
		return context.WithValue(ctx, matrixSendErrorKey{}, &refused)
	}
	if evt.ConvertMessageFunc == nil {
		evt.ConvertMessageFunc = ic.convertForPlace(place, &echoPending)
	}
	// Run the edit here because mautrix drops subevent errors from the upsert result.
	upsert := evt.HandleExistingFunc
	if upsert == nil {
		upsert = upsertExistingInlineMessage
	}
	evt.HandleExistingFunc = func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data sidecar.MessageRecord) (bridgev2.UpsertResult, error) {
		res, err := upsert(ctx, portal, intent, existing, data)
		for _, edit := range res.SubEvents {
			refused = matrixSendFailure{eventHandlingResultError("edit", portal.Internal().HandleRemoteEvent(ctx, ic.UserLogin, edit.GetType(), edit)), intent}
		}
		res.SubEvents = nil
		return res, err
	}
	result = ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, evt)
	// A queued handler may still be writing the callback results.
	if result.Queued {
		return result, false
	}
	if refused.err != nil {
		if matrixRefusedForGood(refused.err) && !refused.inEveryRoom(ctx) {
			ic.reportRefusedMessage(ctx, room, msg, refused.err)
			return bridgev2.EventHandlingResultIgnored, false
		}
		return bridgev2.EventHandlingResultFailed.WithError(refused.err), false
	}
	if !historyDeliveryAccepted(result) || echoPending {
		return result, echoPending
	}
	// Completion must have produced a durable, same-portal mapping. In particular,
	// an ignored event can mean either an existing message or a missing room.
	err := ic.verifyMessageDelivery(ctx, msg.ChatID, msg.MessageID)
	deleted := ic.deletedDuringCopy(ctx, msg)
	if err != nil && !deleted {
		return bridgev2.EventHandlingResultFailed.WithError(err), false
	}
	if evt.TransactionID != "" {
		ic.takePendingSend(evt.TransactionID)
	}
	if deleted {
		// The deletion may have looked for the message before it was saved.
		// It won't come again, so finish this even if the bridge is stopping.
		return ic.queueInlineMessageDelete(context.WithoutCancel(ctx), msg.ChatID, msg.MessageID), false
	}
	// Live delivery never advances the historical coverage frontier.
	return result, false
}

func (ic *InlineClient) persistHistoryCheckpoint(ctx context.Context, chatID, messageID int64) error {
	if chatID <= 0 || messageID <= 0 {
		return errors.New("invalid Inline history checkpoint")
	}
	portal, err := ic.UserLogin.Bridge.GetPortalByKey(ctx, ic.portalKeyForChat(chatID))
	if err != nil {
		return fmt.Errorf("load portal for Inline history checkpoint: %w", err)
	}
	metadata, ok := portal.Metadata.(*PortalMetadata)
	if !ok || metadata == nil {
		return errors.New("Inline portal metadata is unavailable")
	}
	if metadata.HistoryCoverageVersion == 1 && messageID <= metadata.HistoryCheckpoint {
		return nil
	}
	previous, previousVersion := metadata.HistoryCheckpoint, metadata.HistoryCoverageVersion
	metadata.HistoryCheckpoint = messageID
	metadata.HistoryCoverageVersion = 1
	if err := portal.Save(ctx); err != nil {
		metadata.HistoryCheckpoint = previous
		metadata.HistoryCoverageVersion = previousVersion
		return fmt.Errorf("save Inline history checkpoint: %w", err)
	}
	return nil
}

func historyDeliveryAccepted(result bridgev2.EventHandlingResult) bool {
	return result.Success && !result.Queued && result.Error == nil
}

func (ic *InlineClient) queueInlineMessageDelete(ctx context.Context, chatID, messageID int64) bridgev2.EventHandlingResult {
	room, err := ic.messageRoom(ctx, chatID, messageID)
	if err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(err)
	}
	return ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, inlineMessageRemoval(room, chatID, messageID))
}

func inlineMessageRemoval(room networkid.PortalKey, chatID, messageID int64) *simplevent.MessageRemove {
	return &simplevent.MessageRemove{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventMessageRemove,
			PortalKey: room,
			Timestamp: time.Now(),
		},
		TargetMessage: makeMessageID(chatID, messageID),
	}
}

func (ic *InlineClient) queueChatHistoryClear(ctx context.Context, evt *sidecar.ChatHistoryClearedEvent) error {
	if evt == nil {
		return nil
	}
	return ic.removeBridgedMessages(ctx, evt.ChatID, evt.BeforeDate, "")
}

// The source chat is part of the message ID even when its replies span rooms.
const chatMessageFilter = `FROM message WHERE bridge_id=$1 AND room_receiver=$2 AND id LIKE $3 AND id >= $4 AND id <= $5`

func (ic *InlineClient) chatMessageArgs(chatID int64) []any {
	prefix := strconv.FormatInt(chatID, 10) + "/"
	return []any{ic.UserLogin.Bridge.ID, ic.UserLogin.ID, prefix + "%", prefix + "0", prefix + "999999999999999999999"}
}

// Other chats in the same rooms stay. A room being deleted needs no redactions.
func (ic *InlineClient) removeBridgedMessages(ctx context.Context, chatID int64, beforeDate *int64, deletingRoom networkid.PortalID) error {
	if !ic.bridgeReady() {
		return nil
	}
	// Database timestamps are int64 nanoseconds, which wrap after 2262.
	end := int64(math.MaxInt64)
	if beforeDate != nil {
		end = time.Unix(*beforeDate, 0).UnixNano() - 1
	}
	rows, err := ic.UserLogin.Bridge.DB.Query(ctx,
		`SELECT id `+chatMessageFilter+` AND timestamp <= $6 AND room_id <> $7 GROUP BY id ORDER BY MIN(timestamp), id`,
		append(ic.chatMessageArgs(chatID), end, deletingRoom)...)
	ids, err := dbutil.NewRowIterWithError(rows, dbutil.ScanSingleColumn[networkid.MessageID], err).AsList()
	if err != nil {
		return fmt.Errorf("query cleared Inline history from bridge database: %w", err)
	}
	for _, id := range ids {
		_, messageID, err := parseMessageID(id)
		if err != nil {
			continue
		}
		if err := eventHandlingResultError("cleared message delete", ic.queueInlineMessageDelete(ctx, chatID, messageID)); err != nil {
			return err
		}
	}
	return nil
}

func (ic *InlineClient) queueInlineReaction(ctx context.Context, evt *sidecar.ReactionChangedEvent) bridgev2.EventHandlingResult {
	if evt == nil || evt.UserID <= 0 || strings.TrimSpace(evt.Reaction) == "" {
		return bridgev2.EventHandlingResultIgnored
	}
	eventType := bridgev2.RemoteEventReaction
	if evt.Removed {
		eventType = bridgev2.RemoteEventReactionRemove
	}
	room, err := ic.messageRoom(ctx, evt.ChatID, evt.MessageID)
	if err != nil {
		return bridgev2.EventHandlingResultFailed.WithError(err)
	}
	userID := strconv.FormatInt(evt.UserID, 10)
	return ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.Reaction{
		EventMeta: simplevent.EventMeta{
			Type:      eventType,
			PortalKey: room,
			Sender: bridgev2.EventSender{
				Sender:   makeUserID(userID),
				IsFromMe: userID == ic.AccountID,
			},
			Timestamp: time.Now(),
		},
		TargetMessage: makeMessageID(evt.ChatID, evt.MessageID),
		EmojiID:       networkid.EmojiID(normalizeReaction(evt.Reaction)),
		Emoji:         normalizeReaction(evt.Reaction),
	})
}

func (ic *InlineClient) queueInlineTyping(evt *sidecar.TypingEvent) bridgev2.EventHandlingResult {
	if evt == nil {
		return bridgev2.EventHandlingResultIgnored
	}
	timeout := 0 * time.Second
	if evt.IsTyping {
		timeout = 5 * time.Second
	}
	return ic.UserLogin.Bridge.QueueRemoteEvent(ic.UserLogin, &simplevent.Typing{
		EventMeta: simplevent.EventMeta{
			Type:      bridgev2.RemoteEventTyping,
			PortalKey: ic.portalKeyForChat(evt.ChatID),
			Sender: bridgev2.EventSender{
				Sender: makeUserID(strconv.FormatInt(evt.UserID, 10)),
			},
			Timestamp: time.Now(),
		},
		Timeout: timeout,
		Type:    bridgev2.TypingTypeText,
	})
}

func (ic *InlineClient) remoteMessageEvent(msg sidecar.MessageRecord) *simplevent.Message[sidecar.MessageRecord] {
	return &simplevent.Message[sidecar.MessageRecord]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessageUpsert,
			PortalKey:    ic.portalKeyForChat(msg.ChatID),
			CreatePortal: true,
			Sender: bridgev2.EventSender{
				Sender:   makeUserID(strconv.FormatInt(msg.SenderID, 10)),
				IsFromMe: msg.IsOutgoing,
			},
			Timestamp: inlineTimestamp(msg.Timestamp),
		},
		Data:            msg,
		ID:              makeMessageID(msg.ChatID, msg.MessageID),
		ConvertEditFunc: convertInlineMessageEdit,
		TargetMessage:   makeMessageID(msg.ChatID, msg.MessageID),
	}
}

func upsertExistingInlineMessage(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data sidecar.MessageRecord) (bridgev2.UpsertResult, error) {
	if len(existing) == 0 {
		return bridgev2.UpsertResult{ContinueMessageHandling: true}, nil
	}
	if metadata, ok := existing[0].Metadata.(*MessageMetadata); ok && metadata != nil {
		if inlineRevisionIsStale(metadata, data) {
			return bridgev2.UpsertResult{}, nil
		}
		fingerprintMatches := metadata.InlineFingerprint == inlineMessageFingerprint(data)
		if len(data.Metadata.Entities) == 0 && data.Metadata.Revision == nil && data.Metadata.EditTimestamp == nil {
			fingerprintMatches = fingerprintMatches || metadata.InlineFingerprint == legacyInlineMessageFingerprint(data)
		}
		// Inline adds a link preview after the message, without a new revision.
		// Only text shows one in Matrix, so a captioned file isn't edited for it.
		showsPreviews := data.Content.Type == "" || data.Content.Type == "text"
		previewsChanged := showsPreviews && metadata.PreviewDigest != "" && metadata.PreviewDigest != inlinePreviewDigest(data)
		if fingerprintMatches && !previewsChanged && (data.Content.Type != "media" || metadata.MediaHandled) {
			return bridgev2.UpsertResult{}, nil
		}
		if adoptInlineCopyOfMatrixText(metadata, data) {
			return bridgev2.UpsertResult{SaveParts: true}, nil
		}
	}
	return bridgev2.UpsertResult{SubEvents: []bridgev2.RemoteEvent{&simplevent.Message[sidecar.MessageRecord]{
		EventMeta: simplevent.EventMeta{Type: bridgev2.RemoteEventEdit, PortalKey: portal.PortalKey, Sender: bridgev2.EventSender{Sender: makeUserID(strconv.FormatInt(data.SenderID, 10)), IsFromMe: data.IsOutgoing}, Timestamp: inlineTimestamp(inlineEditTimestamp(data))},
		Data:      data, TargetMessage: makeMessageID(data.ChatID, data.MessageID), ConvertEditFunc: convertInlineMessageEdit,
	}}}, nil
}

// adoptInlineCopyOfMatrixText recognises Inline's copy of text this bridge sent
// or edited from Matrix. Matrix already shows that text, so instead of posting
// an edit it records Inline's version as the new baseline. Text the server
// changed on the way in still arrives as an edit.
func adoptInlineCopyOfMatrixText(metadata *MessageMetadata, data sidecar.MessageRecord) bool {
	if metadata.MatrixSentTextDigest == "" || metadata.MatrixSentTextDigest != matrixSentTextDigest(inlineRecordText(data)) {
		return false
	}
	if data.Content.Type == "media" && !metadata.MediaHandled {
		return false
	}
	metadata.InlineFingerprint = inlineMessageFingerprint(data)
	metadata.SourceRevision = data.Metadata.Revision
	metadata.SourceEditTimestamp = data.Metadata.EditTimestamp
	if data.Content.Type == "media" {
		metadata.MediaIdentity = inlineMediaIdentity(data.Content)
	}
	metadata.MatrixSentTextDigest = ""
	return true
}

// inlineRecordText is the text Inline shows for a message: the caption for media.
func inlineRecordText(data sidecar.MessageRecord) string {
	if data.Content.Type == "media" {
		if data.Content.Caption != nil {
			return *data.Content.Caption
		}
		return ""
	}
	return data.Content.Text
}

func (meta *MessageMetadata) matrixBodyWasCut(body string) bool {
	if meta == nil || meta.MatrixBodyCut == nil {
		// Older rows have only the notice to identify a cut body.
		return strings.HasSuffix(body, matrixTextCutOffNotice)
	}
	return *meta.MatrixBodyCut
}

func matrixSentMetadata(content *event.MessageEventContent, sentText string) *MessageMetadata {
	meta := &MessageMetadata{MediaHandled: effectiveMatrixMessageType(content) != event.MsgText}
	meta.recordMatrixSend(content, sentText)
	return meta
}

func (meta *MessageMetadata) recordMatrixSend(content *event.MessageEventContent, text string) {
	meta.MatrixContent = cloneMatrixContent(content)
	meta.MatrixBodyCut = new(false)
	meta.MatrixSentTextDigest = matrixSentTextDigest(text)
}

func matrixSentTextDigest(text string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(text)))
	return fmt.Sprintf("%x", digest[:16])
}

func convertInlineMessage(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
	converted, err := convertedContentFromInline(ctx, portal, intent, data)
	if err != nil {
		return nil, err
	}
	if data.ReplyToMessageID != nil {
		converted.ReplyTo = &networkid.MessageOptionalPartID{MessageID: makeMessageID(data.ChatID, *data.ReplyToMessageID)}
	}
	applyInlineMediaPresentation(converted, data, true)
	applyInlineRecordEntities(ctx, portal, converted, data)
	applyInlineForwardNotice(ctx, portal, converted, data.Metadata.Forward)
	actions := appendInlineActionsNotice(converted, portal, data.ChatID, data.MessageID, data.Metadata.Revision, data.Metadata.Actions)
	applyInlineLinkPreviews(ctx, portal, intent, converted, data.Metadata.Attachments)
	finalizeInlineMessage(converted, data, actions)
	return converted, nil
}

func convertInlineMessageEdit(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data sidecar.MessageRecord) (*bridgev2.ConvertedEdit, error) {
	if len(existing) == 0 {
		return nil, bridgev2.ErrTargetMessageNotFound
	}
	if portal == nil || existing[0].Room != portal.PortalKey || existing[0].ID != makeMessageID(data.ChatID, data.MessageID) || (existing[0].ThreadRoot == "" && portalChatID(portal.PortalKey) != data.ChatID) {
		return nil, fmt.Errorf("Inline edit target belongs to another chat or login")
	}
	metadata, _ := existing[0].Metadata.(*MessageMetadata)
	if inlineRevisionIsStale(metadata, data) {
		return &bridgev2.ConvertedEdit{}, nil
	}
	converted := reuseInlineMedia(existing[0], data)
	if converted == nil {
		var err error
		converted, err = convertedContentFromInline(ctx, portal, intent, data)
		if err != nil {
			return nil, err
		}
		applyInlineMediaPresentation(converted, data, false)
	}
	if len(converted.Parts) == 0 {
		return &bridgev2.ConvertedEdit{}, nil
	}
	applyInlineRecordEntities(ctx, portal, converted, data)
	applyInlineForwardNotice(ctx, portal, converted, data.Metadata.Forward)
	actions := appendInlineActionsNotice(converted, portal, data.ChatID, data.MessageID, data.Metadata.Revision, data.Metadata.Actions)
	applyInlineLinkPreviews(ctx, portal, intent, converted, data.Metadata.Attachments)
	finalizeInlineMessage(converted, data, actions)
	// Compare mentions before ToEditPart overwrites the saved content.
	added := addedMentions(metadata, converted.Parts[0].Content.Mentions)
	part := converted.Parts[0].ToEditPart(existing[0])
	part.NewMentions = added
	return &bridgev2.ConvertedEdit{ModifiedParts: []*bridgev2.ConvertedEditPart{part}}, nil
}

func finalizeInlineMessage(converted *bridgev2.ConvertedMessage, data sidecar.MessageRecord, actions string) {
	if converted == nil {
		return
	}
	for _, part := range converted.Parts {
		if part != nil {
			cut := fitInlineTextForMatrix(part.Content, actions)
			saved := cloneMatrixContent(part.Content)
			if saved != nil {
				// Share mentions so the saved content includes the reply author bridgev2 adds at send time.
				saved.Mentions = part.Content.Mentions
			}
			part.DBMetadata = &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(data), MediaHandled: data.Content.Type == "media", SourceRevision: data.Metadata.Revision, SourceEditTimestamp: data.Metadata.EditTimestamp, MatrixContent: saved, MatrixBodyCut: &cut, MediaIdentity: inlineMediaIdentity(data.Content), PreviewDigest: inlinePreviewDigest(data)}
		}
	}
}

func inlineMessageFingerprint(data sidecar.MessageRecord) string {
	payload, err := json.Marshal(struct {
		Legacy        string                        `json:"legacy"`
		Timestamp     int64                         `json:"timestamp"`
		Entities      []sidecar.MessageEntityRecord `json:"entities,omitempty"`
		Revision      *int64                        `json:"revision,omitempty"`
		EditTimestamp *int64                        `json:"edit_timestamp,omitempty"`
	}{legacyInlineMessageFingerprint(data), data.Timestamp, data.Metadata.Entities, data.Metadata.Revision, data.Metadata.EditTimestamp})
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(payload)
	return fmt.Sprintf("v2:%x", digest[:])
}

func legacyInlineMessageFingerprint(data sidecar.MessageRecord) string {
	payload, err := json.Marshal(struct {
		SenderID         int64                  `json:"sender_id"`
		IsOutgoing       bool                   `json:"is_outgoing"`
		Content          sidecar.MessageContent `json:"content"`
		ReplyToMessageID *int64                 `json:"reply_to_message_id,omitempty"`
	}{data.SenderID, data.IsOutgoing, data.Content, data.ReplyToMessageID})
	if err != nil {
		return ""
	}
	digest := sha256.Sum256(payload)
	return fmt.Sprintf("%x", digest[:])
}

func convertedContentFromInline(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, record sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
	content := record.Content
	msgType := event.MsgText
	body := content.Text

	switch content.Type {
	case "", "text":
		if body == "" {
			body = " "
		}
	case "media":
		return convertedInlineMedia(ctx, portal, intent, record)
	default:
		msgType = event.MsgNotice
		body = unsupportedInlineContentNotice(content)
	}

	return &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: msgType,
				Body:    body,
			},
		}},
	}, nil
}

func convertedInlineMedia(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, record sidecar.MessageRecord) (*bridgev2.ConvertedMessage, error) {
	content := record.Content
	if content.SizeBytes != nil && *content.SizeBytes > maxInlineMediaDownload {
		return convertedInlineMediaUnavailable(content), nil
	}
	if strings.TrimSpace(content.URL) == "" || portal == nil || intent == nil {
		return convertedInlineMediaUnavailable(content), nil
	}

	fileName := inlineMediaFileName(content)
	mimeType := inlineMediaMimeType(content)
	info := &event.FileInfo{MimeType: mimeType}
	var mxc id.ContentURIString
	var file *event.EncryptedFileInfo
	var err error
	if mediaID := directMediaID(ctx, portal, record); mediaID != nil {
		mxc, file, err = portal.Bridge.GenerateContentURI(ctx, portal.MXID, mediaID)
		if err != nil {
			return nil, err
		}
		info.Size = uint64PtrToInt(content.SizeBytes)
	} else {
		data, err := downloadInlineMedia(ctx, portal, content)
		if err != nil {
			if isPermanentMediaFailure(err) {
				return convertedInlineMediaUnavailable(content), nil
			}
			return nil, fmt.Errorf("failed to download Inline media: %w", err)
		}

		mxc, file, err = intent.UploadMedia(ctx, portal.MXID, data, fileName, mimeType)
		if err != nil {
			if matrixUploadTooLarge(err) {
				return convertedInlineMediaUnavailable(content), nil
			}
			return nil, fmt.Errorf("failed to upload Inline media to Matrix: %w", err)
		}

		info.Size = len(data)
	}
	if width := uint32PtrToInt(content.Width); width > 0 {
		info.Width = width
	}
	if height := uint32PtrToInt(content.Height); height > 0 {
		info.Height = height
	}
	if duration := uint64PtrToInt(content.DurationMS); duration > 0 {
		info.Duration = duration
	}

	return &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType:      inlineMediaMessageType(content),
				MSC3245Voice: inlineVoiceMetadata(content),
				Body:         inlineMediaBody(content, fileName),
				URL:          mxc,
				File:         file,
				FileName:     fileName,
				Info:         info,
			},
		}},
	}, nil
}

func downloadInlineMedia(ctx context.Context, portal *bridgev2.Portal, media sidecar.MessageContent) ([]byte, error) {
	limit := int64(maxInlineMediaDownload)
	if portal != nil && portal.Bridge != nil {
		if network, ok := portal.Bridge.Network.(*InlineConnector); ok {
			if maxUpload := network.maxUpload.Load(); maxUpload > 0 {
				limit = min(limit, maxUpload)
			}
		}
	}
	if media.SizeBytes != nil && *media.SizeBytes > uint64(limit) {
		return nil, permanentMediaFailure(fmt.Errorf("media exceeds %d byte upload limit", limit))
	}
	return downloadInlineURL(ctx, media.URL, limit, "media")
}

func downloadInlineAvatar(ctx context.Context, rawURL string) ([]byte, error) {
	return downloadInlineURL(ctx, rawURL, maxInlineAvatarDownload, "avatar")
}

func downloadInlineURL(ctx context.Context, rawURL string, maxBytes int64, label string) ([]byte, error) {
	var data []byte
	err := readInlineURL(ctx, rawURL, maxBytes, label, func(r io.Reader) (int64, error) {
		var err error
		data, err = io.ReadAll(r)
		return int64(len(data)), err
	})
	if err != nil {
		return nil, err
	}
	return data, nil
}

func readInlineURL(ctx context.Context, rawURL string, maxBytes int64, label string, read func(io.Reader) (int64, error)) error {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return permanentMediaFailure(fmt.Errorf("parse %s URL: %w", label, err))
	}
	if parsed.Scheme != "https" && parsed.Scheme != "http" {
		return permanentMediaFailure(fmt.Errorf("unsupported %s URL scheme", label))
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, parsed.String(), nil)
	if err != nil {
		return fmt.Errorf("build %s request: %w", label, err)
	}
	resp, err := inlineMediaHTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("download %s: %w", label, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		err := fmt.Errorf("download %s returned HTTP %d", label, resp.StatusCode)
		if resp.StatusCode >= 400 && resp.StatusCode < 500 &&
			resp.StatusCode != http.StatusRequestTimeout &&
			resp.StatusCode != http.StatusTooEarly &&
			resp.StatusCode != http.StatusTooManyRequests {
			return permanentMediaFailure(err)
		}
		return err
	}

	if resp.ContentLength > maxBytes {
		return permanentMediaFailure(fmt.Errorf("%s Content-Length exceeds %d byte bridge download limit", label, maxBytes))
	}
	n, err := read(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", label, err)
	}
	if n > maxBytes {
		return permanentMediaFailure(fmt.Errorf("%s exceeds %d byte bridge download limit", label, maxBytes))
	}
	return nil
}

func convertedInlineMediaUnavailable(content sidecar.MessageContent) *bridgev2.ConvertedMessage {
	return &bridgev2.ConvertedMessage{
		Parts: []*bridgev2.ConvertedMessagePart{{
			Type: event.EventMessage,
			Content: &event.MessageEventContent{
				MsgType: event.MsgNotice,
				Body:    inlineMediaUnavailableNotice(content),
			},
		}},
	}
}

func inlineMediaMessageType(content sidecar.MessageContent) event.MessageType {
	switch content.Kind {
	case "photo":
		return event.MsgImage
	case "video":
		return event.MsgVideo
	case "voice":
		return event.MsgAudio
	case "document":
		if content.MimeType != nil && strings.HasPrefix(strings.ToLower(*content.MimeType), "audio/") {
			return event.MsgAudio
		}
		return event.MsgFile
	default:
		return event.MsgFile
	}
}

func inlineMediaMimeType(content sidecar.MessageContent) string {
	if content.MimeType != nil && strings.TrimSpace(*content.MimeType) != "" {
		return strings.TrimSpace(*content.MimeType)
	}
	switch content.Kind {
	case "photo":
		return "image/jpeg"
	case "video":
		return "video/mp4"
	case "voice":
		return "audio/ogg"
	default:
		return "application/octet-stream"
	}
}

func inlineMediaFileName(content sidecar.MessageContent) string {
	if content.FileName != nil {
		if fileName := sanitizeMatrixFileName(*content.FileName); fileName != "" {
			return fileName
		}
	}

	id := strings.TrimSpace(content.FileID)
	if id == "" {
		id = "media"
	}
	switch content.Kind {
	case "photo":
		return "inline-photo-" + id + extensionForMime(inlineMediaMimeType(content), ".jpg")
	case "video":
		return "inline-video-" + id + extensionForMime(inlineMediaMimeType(content), ".mp4")
	case "voice":
		return "inline-voice-" + id + extensionForMime(inlineMediaMimeType(content), ".ogg")
	default:
		return "inline-file-" + id
	}
}

func inlineMediaBody(content sidecar.MessageContent, fileName string) string {
	if content.Caption != nil && *content.Caption != "" {
		return *content.Caption
	}
	return fileName
}

func inlineMediaUnavailableNotice(content sidecar.MessageContent) string {
	displayName := inlineMediaDisplayName(content)
	notice := "[Inline media unavailable]"
	if displayName != "" {
		notice = fmt.Sprintf("[Inline media unavailable: %s]", displayName)
	} else if content.Kind != "" {
		notice = fmt.Sprintf("[Inline %s unavailable]", content.Kind)
	}
	if content.Caption != nil && strings.TrimSpace(*content.Caption) != "" {
		notice += "\n" + strings.TrimSpace(*content.Caption)
	}
	return notice
}

func inlineMediaDisplayName(content sidecar.MessageContent) string {
	if content.FileName != nil {
		if fileName := sanitizeMatrixFileName(*content.FileName); fileName != "" {
			return fileName
		}
	}
	return strings.TrimSpace(content.FileID)
}

func sanitizeMatrixFileName(value string) string {
	value = strings.TrimSpace(value)
	value = strings.ReplaceAll(value, "/", "_")
	value = strings.ReplaceAll(value, "\\", "_")
	value = strings.ReplaceAll(value, "\x00", "")
	return value
}

func extensionForMime(mimeType, fallback string) string {
	switch strings.ToLower(strings.TrimSpace(mimeType)) {
	case "image/png":
		return ".png"
	case "image/gif":
		return ".gif"
	case "image/webp":
		return ".webp"
	case "video/webm":
		return ".webm"
	case "audio/mpeg":
		return ".mp3"
	case "audio/mp4", "audio/aac":
		return ".m4a"
	default:
		return fallback
	}
}

func uint32PtrToInt(value *uint32) int {
	if value == nil || *value == 0 {
		return 0
	}
	if uint64(*value) > uint64(maxInt()) {
		return 0
	}
	return int(*value)
}

func uint64PtrToInt(value *uint64) int {
	if value == nil || *value == 0 {
		return 0
	}
	if *value > uint64(maxInt()) {
		return 0
	}
	return int(*value)
}

func maxInt() int {
	return int(^uint(0) >> 1)
}

func effectiveMatrixMessageType(content *event.MessageEventContent) event.MessageType {
	if content == nil {
		return ""
	}
	msgType := content.MsgType
	if msgType == event.MsgEmote {
		return event.MsgText
	}
	if msgType == event.MsgFile && content.Info != nil {
		mimeType := strings.ToLower(strings.TrimSpace(content.Info.MimeType))
		switch {
		case strings.HasPrefix(mimeType, "image/"):
			return event.MsgImage
		case strings.HasPrefix(mimeType, "video/"):
			return event.MsgVideo
		case strings.HasPrefix(mimeType, "audio/"):
			return event.MsgAudio
		}
	}
	return msgType
}

func sidecarUploadKindForMatrix(content *event.MessageEventContent) string {
	switch effectiveMatrixMessageType(content) {
	case event.MsgImage, event.CapMsgSticker:
		return "photo"
	case event.MsgVideo:
		// Inline only takes MP4 videos. Others still arrive as files.
		if matrixMediaMimeType(content) == "video/mp4" {
			return "video"
		}
		return "document"
	case event.MsgAudio:
		if content.MSC3245Voice != nil && inlineVoiceMimeType(matrixMediaMimeType(content)) {
			return "voice"
		}
		// Inline keeps voice in Ogg or MP4; other recordings arrive as audio files.
		return "document"
	default:
		return "document"
	}
}

func inlineVoiceMimeType(mimeType string) bool {
	switch baseMediaType(mimeType) {
	case "audio/ogg", "audio/mp4", "audio/x-m4a":
		return true
	}
	return false
}

func baseMediaType(mimeType string) string {
	base, _, _ := strings.Cut(mimeType, ";")
	return strings.ToLower(strings.TrimSpace(base))
}

func matrixMediaMimeType(content *event.MessageEventContent) string {
	if content != nil && content.Info != nil && strings.TrimSpace(content.Info.MimeType) != "" {
		if effectiveMatrixMessageType(content) == event.MsgVideo {
			return baseMediaType(content.Info.MimeType)
		}
		return strings.TrimSpace(content.Info.MimeType)
	}
	switch effectiveMatrixMessageType(content) {
	case event.MsgImage:
		return "image/jpeg"
	case event.MsgVideo:
		return "video/mp4"
	case event.MsgAudio:
		return "audio/ogg"
	default:
		return "application/octet-stream"
	}
}

func inlineUserDisplayName(user sidecar.UserRecord) string {
	if value := optionalStringValue(user.DisplayName); value != "" {
		return value
	}
	first := optionalStringValue(user.FirstName)
	last := optionalStringValue(user.LastName)
	if first != "" && last != "" {
		return first + " " + last
	}
	if first != "" {
		return first
	}
	if last != "" {
		return last
	}
	if value := optionalStringValue(user.Username); value != "" {
		return value
	}
	return strconv.FormatInt(user.UserID, 10)
}

func inlineUserAvatar(user sidecar.UserRecord) *bridgev2.Avatar {
	rawURL := optionalStringValue(user.AvatarURL)
	if rawURL == "" {
		return nil
	}
	// Keyed on the URL without its signature, which Inline renews.
	hash := sha256.Sum256([]byte(stableMediaURL(rawURL)))
	avatarID := networkid.AvatarID(fmt.Sprintf("inline-user-%d-%x", user.UserID, hash[:8]))
	return &bridgev2.Avatar{
		ID: avatarID,
		Get: func(ctx context.Context) ([]byte, error) {
			return downloadInlineAvatar(ctx, rawURL)
		},
	}
}

func optionalStringValue(value *string) string {
	if value == nil {
		return ""
	}
	return strings.TrimSpace(*value)
}

func optionalString(value string) *string {
	value = strings.TrimSpace(value)
	if value == "" {
		return nil
	}
	return &value
}

func stringPtrEqual(left, right *string) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func int64PtrEqual(left, right *int64) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func uint32PtrEqual(left, right *uint32) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func uint64Ptr(value uint64) *uint64 {
	if value == 0 {
		return nil
	}
	return &value
}

func uint32PtrFromInt(value int) *uint32 {
	if value <= 0 {
		return nil
	}
	converted := uint32(value)
	if int(converted) != value {
		return nil
	}
	return &converted
}

func uint64PtrFromInt(value int) *uint64 {
	if value <= 0 {
		return nil
	}
	converted := uint64(value)
	return &converted
}

func unsupportedInlineContentNotice(content sidecar.MessageContent) string {
	switch {
	case content.Caption != nil && *content.Caption != "":
		return *content.Caption
	case content.FileName != nil && *content.FileName != "":
		return fmt.Sprintf("[Unsupported Inline %s: %s]", content.Type, *content.FileName)
	case content.Type != "":
		return fmt.Sprintf("[Unsupported Inline %s]", content.Type)
	default:
		return "[Unsupported Inline message]"
	}
}

func (ic *InlineClient) portalKeyForChat(chatID int64) networkid.PortalKey {
	return networkid.PortalKey{
		ID:       makePortalID(strconv.FormatInt(chatID, 10)),
		Receiver: ic.UserLogin.ID,
	}
}

// portalChatID is the chat a room is for, or 0 for a room that isn't a chat.
func portalChatID(key networkid.PortalKey) int64 {
	chatID, err := strconv.ParseInt(string(key.ID), 10, 64)
	if err != nil || chatID <= 0 {
		return 0
	}
	return chatID
}

func chatIDFromPortal(portal *bridgev2.Portal) (int64, error) {
	if portal == nil {
		return 0, errors.New("Inline backfill requires a portal")
	}
	chatID, err := strconv.ParseInt(string(portal.PortalKey.ID), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("Inline portal ID %q is not a numeric chat ID yet: %w", portal.PortalKey.ID, err)
	}
	return chatID, nil
}

func parseInlineUserID(value string) (int64, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, fmt.Errorf("Inline user ID must not be empty")
	}
	userID, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("Inline user ID must be numeric: %w", err)
	}
	if userID <= 0 {
		return 0, fmt.Errorf("Inline user ID must be positive")
	}
	return userID, nil
}

func makeMessageID(chatID, messageID int64) networkid.MessageID {
	return networkid.MessageID(strconv.FormatInt(chatID, 10) + "/" + strconv.FormatInt(messageID, 10))
}

func parseMessageID(messageID networkid.MessageID) (chatID, inlineMessageID int64, err error) {
	parts := strings.Split(string(messageID), "/")
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("expected chat/message Inline message ID, got %q", messageID)
	}
	chatID, err = strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse chat ID: %w", err)
	}
	inlineMessageID, err = strconv.ParseInt(parts[1], 10, 64)
	if err != nil {
		return 0, 0, fmt.Errorf("parse message ID: %w", err)
	}
	return chatID, inlineMessageID, nil
}

func transactionIDForMessage(msg sidecar.MessageRecord) networkid.TransactionID {
	if msg.Transaction == nil {
		return ""
	}
	return networkid.TransactionID(msg.Transaction.TransactionID)
}

func inlineTimestamp(ts int64) time.Time {
	if ts <= 0 {
		return time.Now()
	}
	return time.Unix(ts, 0)
}

func (ic *InlineClient) setLoggedIn(loggedIn bool) {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	ic.loggedIn = loggedIn
	if !loggedIn {
		ic.pendingClear = nil
	}
}

func (ic *InlineClient) markBadCredentials(code status.BridgeStateErrorCode, message string) {
	ic.UserLogin.BridgeState.Send(status.BridgeState{
		StateEvent: status.StateBadCredentials,
		Error:      code,
		Message:    message,
		UserAction: status.UserActionRelogin,
	})
}

func matrixExternalID(msg *bridgev2.MatrixMessage) *sidecar.ExternalID {
	if msg == nil {
		return nil
	}
	return matrixEventExternalID(msg.Event)
}

func matrixEventExternalID(evt *event.Event) *sidecar.ExternalID {
	if evt == nil || evt.ID == "" {
		return nil
	}
	return &sidecar.ExternalID{
		Source: "matrix-event",
		ID:     string(evt.ID),
	}
}

func matrixRandomID(msg *bridgev2.MatrixMessage) *int64 {
	if msg.Event == nil || msg.Event.ID == "" {
		return nil
	}
	hash := sha256.Sum256([]byte(string(msg.Event.ID) + "\x00" + msg.Content.Body))
	value := int64(binary.BigEndian.Uint64(hash[:8]) & 0x7fff_ffff_ffff_ffff)
	return &value
}
