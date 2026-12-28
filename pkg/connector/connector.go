package connector

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"go.mau.fi/util/configupgrade"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const (
	loginFlowEmail = "chat.inline.matrix.email"
	loginFlowPhone = "chat.inline.matrix.phone"

	inlineRemoteDisplayName = "Inline"

	defaultDisplayName               = "Inline"
	defaultNetworkURL                = "https://inline.chat"
	defaultNetworkIcon               = "mxc://matrix.org/ITxccqHQkLCnPQDouWfsPhqs"
	defaultNetworkID                 = "inline"
	defaultBeeperBridgeType          = "github.com/inline-chat/matrix-inline"
	defaultPort                      = 29343
	defaultCommandPrefix             = "!inline"
	currentBridgeStateVersion uint32 = 4
)

type hiddenDialogsPolicy string

const (
	hiddenDialogsExclude hiddenDialogsPolicy = "exclude"
	hiddenDialogsInclude hiddenDialogsPolicy = "include"
)

type InlineConnector struct {
	maxUpload      atomic.Int64
	emojiAssets    *emojiAssets
	useDirectMedia bool
	br             *bridgev2.Bridge
	Config         Config
	names          *nameTemplates
}

type Config struct {
	DisplayName   string `yaml:"displayname" json:"displayname"`
	NetworkURL    string `yaml:"network_url" json:"network_url"`
	NetworkIcon   string `yaml:"network_icon" json:"network_icon"`
	SidecarURL    string `yaml:"sidecar_url" json:"sidecar_url"`
	HiddenDialogs string `yaml:"hidden_dialogs" json:"hidden_dialogs"`

	EmojiAvatarDir         string `yaml:"emoji_avatar_dir" json:"emoji_avatar_dir"`
	WorkspaceAvatarInRooms bool   `yaml:"workspace_avatar_in_rooms" json:"workspace_avatar_in_rooms"`
	BridgePresence         bool   `yaml:"bridge_presence" json:"bridge_presence"`
	DMOnly                 bool   `yaml:"dm_only" json:"dm_only"`
	MuteChannelsByDefault  bool   `yaml:"mute_channels_by_default" json:"mute_channels_by_default"`
	ArchiveToLowPriority   bool   `yaml:"archive_to_low_priority" json:"archive_to_low_priority"`
	DisplaynameTemplate    string `yaml:"displayname_template" json:"displayname_template"`
	ChatNameTemplate       string `yaml:"chat_name_template" json:"chat_name_template"`
	WorkspaceNameTemplate  string `yaml:"workspace_name_template" json:"workspace_name_template"`
}

type UserLoginMetadata struct {
	// The Rust client also emits ChatDeleted when this login is removed.
	RemovedChats           map[int64]bool                  `json:"removed_chats,omitempty"`
	AccountID              string                          `json:"account_id"`
	RemoteName             string                          `json:"remote_name,omitempty"`
	ProfileAvatarID        string                          `json:"profile_avatar_id,omitempty"`
	SidecarURL             string                          `json:"sidecar_url,omitempty"`
	StoreNamespace         string                          `json:"store_namespace,omitempty"`
	LastSidecarSequence    uint64                          `json:"last_sidecar_sequence,omitempty"`
	SidecarEventGeneration string                          `json:"sidecar_event_generation,omitempty"`
	BridgeStateVersion     uint32                          `json:"bridge_state_version,omitempty"`
	BridgeRecoveryCursor   int64                           `json:"bridge_recovery_cursor,omitempty"`
	DialogSyncCursor       string                          `json:"dialog_sync_cursor,omitempty"`
	HiddenDialogs          string                          `json:"hidden_dialogs,omitempty"`
	WorkspaceNavigation    map[string]*WorkspaceNavigation `json:"workspace_navigation,omitempty"`
	SessionInvalidated     bool                            `json:"session_invalidated,omitempty"`
}

type MessageMetadata struct {
	InlineFingerprint   string                     `json:"inline_fingerprint,omitempty"`
	MediaHandled        bool                       `json:"media_handled,omitempty"`
	SourceRevision      *int64                     `json:"source_revision,omitempty"`
	SourceEditTimestamp *int64                     `json:"source_edit_timestamp,omitempty"`
	MatrixContent       *event.MessageEventContent `json:"matrix_content,omitempty"`
	MatrixBodyCut       *bool                      `json:"matrix_body_cut,omitempty"`
	MediaIdentity       string                     `json:"media_identity,omitempty"`
	// MatrixSentTextDigest identifies the text last sent to Inline from Matrix
	// for this message. Inline's copy of that text is not an edit.
	MatrixSentTextDigest string `json:"matrix_sent_text_digest,omitempty"`
	// PreviewDigest names the link previews the message was bridged with.
	PreviewDigest string `json:"preview_digest,omitempty"`
}

type PortalMetadata struct {
	// An unset value means compare saved edits when the chat is next visible.
	EditsCurrent           bool                      `json:"edits_current,omitempty"`
	DeleteGrants           map[id.UserID]deleteGrant `json:"delete_grants,omitempty"`
	Opened                 bool                      `json:"opened,omitempty"`
	PendingPins            *[]id.EventID             `json:"pending_pins,omitempty"`
	PinnedEvents           []id.EventID              `json:"pinned_events,omitempty"`
	HistoryCheckpoint      int64                     `json:"history_checkpoint,omitempty"`
	ChildTopicOwned        bool                      `json:"child_topic_owned,omitempty"`
	AutoDeletePeriod       int32                     `json:"auto_delete_period,omitempty"`
	OwnedChildTopic        string                    `json:"owned_child_topic,omitempty"`
	UserTopic              bool                      `json:"user_topic,omitempty"`
	InlineParentChatID     *int64                    `json:"inline_parent_chat_id,omitempty"`
	InlineParentMessageID  *int64                    `json:"inline_parent_message_id,omitempty"`
	ClassificationRepair   *RoomClassificationRepair `json:"classification_repair,omitempty"`
	HistoryCoverageVersion uint32                    `json:"history_coverage_version,omitempty"`
}

func (meta *PortalMetadata) CopyFrom(other any) {
	switch source := other.(type) {
	case *PortalMetadata:
		if source != nil {
			*meta = *source
		}
	case PortalMetadata:
		*meta = source
	}
}

func (meta *MessageMetadata) CopyFrom(other any) {
	switch source := other.(type) {
	case *MessageMetadata:
		if source != nil {
			*meta = *source
		}
	case MessageMetadata:
		*meta = source
	}
}

var _ bridgev2.DirectMediableNetwork = (*InlineConnector)(nil)
var _ bridgev2.NetworkConnector = (*InlineConnector)(nil)

func (ic *InlineConnector) Init(bridge *bridgev2.Bridge) {
	ic.br = bridge
	// A buffered portal queue reports success while an event only sits in
	// memory, which would let a crash lose an acknowledged lossless event.
	// Portals are created after Init, so they all see the unbuffered value.
	if bridge.Config != nil {
		bridge.Config.PortalEventBuffer = 0
	}
	// Queue Matrix events by room while keeping Inline delivery synchronous.
	if mx, ok := bridge.Matrix.(*matrix.Connector); ok {
		queueMatrixRooms(mx)
	}
	registerInlineCommands(bridge)
}

func (ic *InlineConnector) Start(ctx context.Context) error {
	if _, ok := ic.br.Matrix.(bridgev2.MatrixConnectorWithServer); !ok {
		return fmt.Errorf("matrix connector does not implement MatrixConnectorWithServer")
	}
	if err := ic.validateConfig(); err != nil {
		return err
	}
	if mx, ok := ic.br.Matrix.(*matrix.Connector); ok && mx.Config != nil {
		if dm := mx.Config.DirectMedia; dm.Enabled && dm.ServerName == "" {
			return fmt.Errorf("direct_media.server_name is required when direct media is enabled")
		}
	}
	if err := validatePortalEventDelivery(ic.br.Config); err != nil {
		return err
	}
	go ic.retryLogouts(ic.br.BackgroundCtx)
	return nil
}

func validatePortalEventDelivery(cfg *bridgeconfig.BridgeConfig) error {
	if cfg == nil || cfg.PortalEventBuffer == 0 {
		if bridgev2.EventHandlingTimeoutTicks != int(^uint(0)>>1) {
			return fmt.Errorf("Inline delivery requires waiting for handler completion without backgrounding")
		}
		return nil
	}
	return fmt.Errorf(
		"bridge.portal_event_buffer must be 0 for durable Inline event delivery (got %d)",
		cfg.PortalEventBuffer,
	)
}

func (ic *InlineConnector) GetBridgeInfoVersion() (info, capabilities int) {
	return 2, 3
}

func (ic *InlineConnector) GetCapabilities() *bridgev2.NetworkGeneralCapabilities {
	return &bridgev2.NetworkGeneralCapabilities{
		AggressiveUpdateInfo: true,
		ImplicitReadReceipts: true,
		// A send Inline hasn't confirmed when the request returns waits for its
		// echo or failure; this bounds how long the Matrix event stays pending.
		OutgoingMessageTimeouts: &bridgev2.OutgoingTimeoutConfig{
			CheckInterval: 30 * time.Second,
			NoEchoTimeout: pendingSendTimeout,
			NoEchoMessage: "Inline didn't confirm this message. Check Inline before sending it again.",
		},
		Provisioning: bridgev2.ProvisioningCapabilities{
			ResolveIdentifier: bridgev2.ResolveIdentifierCapabilities{
				LookupUsername: true,
				Search:         true,
				ContactList:    false,
				CreateDM:       true,
			},
			GroupCreation: ic.groupCreationCapabilities(),
		},
	}
}

func (ic *InlineConnector) GetName() bridgev2.BridgeName {
	// Before Init, mautrix inserts the display name into unquoted example YAML.
	displayName := defaultDisplayName
	if ic.br != nil {
		displayName = configString(ic.Config.DisplayName, defaultDisplayName)
	}
	return bridgev2.BridgeName{
		DisplayName:          displayName,
		NetworkURL:           configString(ic.Config.NetworkURL, defaultNetworkURL),
		NetworkIcon:          id.ContentURIString(configString(ic.Config.NetworkIcon, defaultNetworkIcon)),
		NetworkID:            defaultNetworkID,
		BeeperBridgeType:     defaultBeeperBridgeType,
		DefaultPort:          defaultPort,
		DefaultCommandPrefix: defaultCommandPrefix,
	}
}

func (ic *InlineConnector) GetConfig() (example string, data any, upgrader configupgrade.Upgrader) {
	return `displayname: Inline
network_url: https://inline.chat
# Defaults to the official Inline bridge icon. Override with a Matrix Content URI (mxc://...).
network_icon: ""
sidecar_url: http://127.0.0.1:29342
# Whether dialogs hidden from Inline's normal chat list should be projected to Matrix.
# Per-account bridge bot settings can override this default.
hidden_dialogs: exclude
# Forward online/offline updates to ghosts in private rooms. The homeserver
# must support presence. Matrix sets its own last-active time.
bridge_presence: false
# Optional local directory of emoji PNGs named by codepoint (e.g. 1f680.png).
# With matching art, the default room name shows just the title.
emoji_avatar_dir: ""
# Reuse the workspace photo on non-DM rooms without an emoji image.
workspace_avatar_in_rooms: false
# Bridge only direct messages. Threads, workspace channels and workspace Spaces
# are skipped. Rooms that already exist are kept.
dm_only: false
# Start new workspace channel rooms muted. Applied once, when the room is made,
# so unmuting in Matrix sticks. Chats muted in Inline always start muted.
mute_channels_by_default: false
# Pinned Inline chats are Favourites in Matrix, both ways. Low priority in Matrix
# archives the chat in Inline. Turn this on to also put chats archived in Inline
# under Low priority. Tags are set when the room is made and when the chat is
# pinned or archived; later Matrix changes stay.
archive_to_low_priority: false
# Go templates for names. {{.Name}} is the bridge's built-in name.
# People: .Name, .DisplayName, .FirstName, .LastName, .Username, .ID, .IsBot
# e.g. "{{.Name}}{{if .IsBot}} (bot){{end}}"
displayname_template: "{{.Name}}"
# Chats: .Name (emoji and title), .Title, .Emoji, .IsPublic, .ID
chat_name_template: "{{.Name}}"
# Workspace Spaces: .Name, .ID
workspace_name_template: "{{.Name}}"
`, &ic.Config, configupgrade.SimpleUpgrader(upgradeNetworkConfig)
}

func upgradeNetworkConfig(helper configupgrade.Helper) {
	// Let the YAML decoder interpret each scalar using the destination field's type.
	const scalar = configupgrade.Str | configupgrade.Int | configupgrade.Float | configupgrade.Bool | configupgrade.Timestamp
	for _, key := range []string{
		"displayname", "network_url", "network_icon", "sidecar_url",
		"hidden_dialogs", "bridge_presence", "emoji_avatar_dir", "workspace_avatar_in_rooms",
		"dm_only", "mute_channels_by_default", "archive_to_low_priority",
		"displayname_template", "chat_name_template", "workspace_name_template",
	} {
		helper.Copy(scalar, key)
	}
}

func (ic *InlineConnector) GetDBMetaTypes() database.MetaTypes {
	return database.MetaTypes{
		Portal: func() any {
			return &PortalMetadata{}
		},
		Message: func() any {
			return &MessageMetadata{}
		},
		UserLogin: func() any {
			return &UserLoginMetadata{}
		},
	}
}

func (ic *InlineConnector) LoadUserLogin(ctx context.Context, login *bridgev2.UserLogin) error {
	meta := login.Metadata.(*UserLoginMetadata)
	sidecarURL := ic.sidecarURL(meta.SidecarURL)
	if err := sidecar.ValidateURL(sidecarURL); err != nil {
		return err
	}
	login.Client = newInlineClient(login, meta, sidecarURL)
	return nil
}

func (ic *InlineConnector) GetLoginFlows() []bridgev2.LoginFlow {
	return []bridgev2.LoginFlow{
		{
			Name:        "Email login",
			Description: "Login to Inline with an email verification code",
			ID:          loginFlowEmail,
		},
		{
			Name:        "SMS login",
			Description: "Login to Inline with an SMS verification code",
			ID:          loginFlowPhone,
		},
	}
}

func (ic *InlineConnector) CreateLogin(ctx context.Context, user *bridgev2.User, flowID string) (bridgev2.LoginProcess, error) {
	kind := sidecar.AuthContactEmail
	switch flowID {
	case "", loginFlowEmail:
		kind = sidecar.AuthContactEmail
	case loginFlowPhone:
		kind = sidecar.AuthContactPhone
	default:
		return nil, bridgev2.ErrInvalidLoginFlowID
	}
	storeNamespace, err := newLoginStoreNamespace()
	if err != nil {
		return nil, err
	}
	sidecarURL := ic.sidecarURL("")
	if err := sidecar.ValidateURL(sidecarURL); err != nil {
		return nil, err
	}
	return &InlineCodeLogin{
		User:           user,
		SidecarURL:     sidecarURL,
		StoreNamespace: storeNamespace,
		Kind:           kind,
	}, nil
}

func (ic *InlineConnector) sidecarURL(override string) string {
	if strings.TrimSpace(override) != "" {
		return override
	}
	if envURL := strings.TrimSpace(os.Getenv("INLINE_SIDECAR_URL")); envURL != "" {
		return envURL
	}
	if strings.TrimSpace(ic.Config.SidecarURL) != "" {
		return ic.Config.SidecarURL
	}
	return sidecar.DefaultBaseURL
}

func (ic *InlineConnector) validateConfig() error {
	if err := sidecar.ValidateURL(ic.sidecarURL("")); err != nil {
		return err
	}
	if _, err := parseHiddenDialogsPolicy(ic.Config.HiddenDialogs); err != nil {
		return fmt.Errorf("invalid hidden_dialogs setting: %w", err)
	}
	names, err := parseNameTemplates(ic.Config)
	if err != nil {
		return err
	}
	ic.names = names
	ic.emojiAssets = nil
	if dir := strings.TrimSpace(ic.Config.EmojiAvatarDir); dir != "" {
		stat, err := os.Stat(dir)
		if err != nil || !stat.IsDir() {
			return fmt.Errorf("emoji_avatar_dir must point to a readable directory")
		}
		ic.emojiAssets = &emojiAssets{dir: dir}
	}
	icon := strings.TrimSpace(ic.Config.NetworkIcon)
	if icon == "" {
		return nil
	}
	if _, err := id.ParseContentURI(icon); err != nil {
		return fmt.Errorf("invalid network_icon %q: %w", icon, err)
	}
	return nil
}

func parseHiddenDialogsPolicy(value string) (hiddenDialogsPolicy, error) {
	switch normalized := strings.ToLower(strings.TrimSpace(value)); normalized {
	case "":
		return "", nil
	case string(hiddenDialogsExclude):
		return hiddenDialogsExclude, nil
	case string(hiddenDialogsInclude):
		return hiddenDialogsInclude, nil
	default:
		return "", fmt.Errorf("must be %q or %q", hiddenDialogsExclude, hiddenDialogsInclude)
	}
}

func (ic *InlineConnector) hiddenDialogsPolicy() hiddenDialogsPolicy {
	policy, err := parseHiddenDialogsPolicy(ic.Config.HiddenDialogs)
	if err != nil || policy == "" {
		return hiddenDialogsExclude
	}
	return policy
}

func configString(value, fallback string) string {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		return trimmed
	}
	return fallback
}

func newInlineClient(login *bridgev2.UserLogin, meta *UserLoginMetadata, sidecarURL string) *InlineClient {
	storeNamespace := strings.TrimSpace(meta.StoreNamespace)
	if storeNamespace == "" {
		storeNamespace = strings.TrimSpace(meta.AccountID)
		meta.StoreNamespace = storeNamespace
	}
	client := &InlineClient{
		UserLogin:              login,
		AccountID:              meta.AccountID,
		Sidecar:                sidecar.NewClient(sidecarURL).WithSessionNamespace(storeNamespace),
		storeNamespace:         storeNamespace,
		lastSidecarSequence:    meta.LastSidecarSequence,
		sidecarEventGeneration: meta.SidecarEventGeneration,
		bridgeStateVersion:     meta.BridgeStateVersion,
		bridgeRecoveryCursor:   meta.BridgeRecoveryCursor,
		dialogSyncCursor:       meta.DialogSyncCursor,
		hiddenDialogsDefault:   hiddenDialogsPolicyForLogin(login),
		hiddenDialogsOverride:  hiddenDialogsPolicyFromMetadata(meta.HiddenDialogs),
		loggedIn:               !meta.SessionInvalidated,
		users:                  make(map[int64]sidecar.UserRecord),
		dialogs:                make(map[int64]sidecar.DialogRecord),
		details:                make(map[int64]struct{}),
		history:                make(map[int64]int64),
		historyLoaded:          make(map[int64]struct{}),
	}
	if connector := connectorForLogin(login); connector != nil {
		client.emojiAssets = connector.emojiAssets
		client.workspaceAvatarInRooms = connector.Config.WorkspaceAvatarInRooms
		client.bridgePresence = connector.Config.BridgePresence
		client.dmOnly = connector.Config.DMOnly
		client.muteChannelsByDefault = connector.Config.MuteChannelsByDefault
		client.archiveToLowPriority = connector.Config.ArchiveToLowPriority
		client.names = connector.names
	}
	return client
}

func hiddenDialogsPolicyForLogin(login *bridgev2.UserLogin) hiddenDialogsPolicy {
	if connector := connectorForLogin(login); connector != nil {
		return connector.hiddenDialogsPolicy()
	}
	return hiddenDialogsExclude
}

func hiddenDialogsPolicyFromMetadata(value string) hiddenDialogsPolicy {
	policy, err := parseHiddenDialogsPolicy(value)
	if err != nil {
		return ""
	}
	return policy
}

func makeUserID(userID string) networkid.UserID {
	return networkid.UserID(userID)
}

func makePortalID(chatID string) networkid.PortalID {
	return networkid.PortalID(chatID)
}
