package sidecar

import (
	"encoding/json"
	"fmt"
)

const (
	// ProtocolVersion is the sidecar command/event protocol version expected by
	// this bridge.
	ProtocolVersion = 8

	// DefaultBaseURL is the loopback sidecar endpoint.
	DefaultBaseURL = "http://127.0.0.1:29342"
)

type Health struct {
	OK              bool         `json:"ok"`
	Protocol        ProtocolInfo `json:"protocol"`
	Status          ClientStatus `json:"status"`
	EventGeneration string       `json:"event_generation"`
}

type ProtocolInfo struct {
	ProtocolVersion        int    `json:"protocol_version"`
	ClientVersion          string `json:"client_version"`
	CoreSyncSchemaRevision uint32 `json:"core_sync_schema_revision"`
}

type ClientStatus string

const (
	StatusDisconnected ClientStatus = "Disconnected"
	StatusConnecting   ClientStatus = "Connecting"
	StatusConnected    ClientStatus = "Connected"
	StatusReconnecting ClientStatus = "Reconnecting"
	StatusAuthRequired ClientStatus = "AuthRequired"
	StatusAuthExpired  ClientStatus = "AuthExpired"
	StatusLoggedOut    ClientStatus = "LoggedOut"
	StatusShuttingDown ClientStatus = "ShuttingDown"
)

type AuthCredential struct {
	Type  string `json:"type"`
	Token string `json:"token,omitempty"`
}

func AccessToken(token string) AuthCredential {
	return AuthCredential{Type: "access_token", Token: token}
}

type ConnectRequest struct {
	Auth             AuthCredential `json:"auth"`
	AccountNamespace string         `json:"account_namespace,omitempty"`
}

type AuthContactKind string

const (
	AuthContactEmail AuthContactKind = "email"
	AuthContactPhone AuthContactKind = "phone"
)

type AuthStartRequest struct {
	Contact    string          `json:"contact"`
	Kind       AuthContactKind `json:"kind"`
	DeviceName string          `json:"device_name,omitempty"`
}

type AuthStartResult struct {
	ExistingUser    bool   `json:"existing_user"`
	NeedsInviteCode bool   `json:"needs_invite_code"`
	ChallengeToken  string `json:"challenge_token,omitempty"`
}

type AuthVerifyRequest struct {
	Contact          string          `json:"contact"`
	Kind             AuthContactKind `json:"kind"`
	Code             string          `json:"code"`
	ChallengeToken   string          `json:"challenge_token,omitempty"`
	DeviceName       string          `json:"device_name,omitempty"`
	AccountNamespace string          `json:"account_namespace,omitempty"`
}

type AuthVerifyResult struct {
	UserID           int64  `json:"user_id"`
	AccountNamespace string `json:"account_namespace"`
	Status           Status `json:"status"`
}

type Status struct {
	Protocol ProtocolInfo `json:"protocol"`
	Status   ClientStatus `json:"status"`
	Failure  *Failure     `json:"failure,omitempty"`
}

type Failure struct {
	Category string `json:"category"`
	Message  string `json:"message"`
}

type ErrorReason string

const ReasonChildThreads ErrorReason = "ChildThreads"

type Error struct {
	Reason            ErrorReason `json:"reason,omitempty"`
	Category          string      `json:"category"`
	Message           string      `json:"message"`
	RetryAfterSeconds *uint64     `json:"retry_after_seconds,omitempty"`
}

func (err *Error) Error() string {
	if err == nil {
		return "<nil>"
	}
	if err.Category == "" {
		return err.Message
	}
	return err.Category + ": " + err.Message
}

type Response struct {
	ProtocolVersion int             `json:"protocol_version"`
	ID              string          `json:"id"`
	Outcome         ResponseOutcome `json:"outcome"`
}

type ResponseOutcome struct {
	Status string          `json:"status"`
	Data   json.RawMessage `json:"data"`
}

type Result struct {
	Type string          `json:"type"`
	Data json.RawMessage `json:"data"`
}

type DialogsRequest struct {
	Limit  *uint32 `json:"limit,omitempty"`
	Cursor string  `json:"cursor,omitempty"`
	Order  string  `json:"order,omitempty"`
}

const DialogsOrderStableChatID = "stable_chat_id"

type ConversationKind string

const (
	ConversationUnknown       ConversationKind = "unknown"
	ConversationDirectMessage ConversationKind = "direct_message"
	ConversationChat          ConversationKind = "chat"
)

type DialogRecord struct {
	Kind                   ConversationKind `json:"kind"`
	StructureKnown         bool             `json:"structure_known"`
	StructureSeq           *int32           `json:"structure_seq,omitempty"`
	Description            *string          `json:"description,omitempty"`
	ParentChatID           *int64           `json:"parent_chat_id,omitempty"`
	ParentMessageID        *int64           `json:"parent_message_id,omitempty"`
	ChatID                 int64            `json:"chat_id"`
	PeerUserID             *int64           `json:"peer_user_id,omitempty"`
	Title                  *string          `json:"title,omitempty"`
	Emoji                  *string          `json:"emoji,omitempty"`
	LastMessageID          *int64           `json:"last_message_id,omitempty"`
	SyncedThroughMessageID *int64           `json:"synced_through_message_id,omitempty"`
	UnreadCount            *uint32          `json:"unread_count,omitempty"`
	SpaceID                *int64           `json:"space_id,omitempty"`
	IsPublic               *bool            `json:"is_public,omitempty"`
	Archived               *bool            `json:"archived,omitempty"`
	Pinned                 *bool            `json:"pinned,omitempty"`
	Open                   *bool            `json:"open,omitempty"`
	ChatListHidden         *bool            `json:"chat_list_hidden,omitempty"`
	Order                  *string          `json:"order,omitempty"`
	PinnedOrder            *string          `json:"pinned_order,omitempty"`
	NotificationMode       *string          `json:"notification_mode,omitempty"`
	FollowMode             *string          `json:"follow_mode,omitempty"`
	PinnedMessageIDs       []int64          `json:"pinned_message_ids,omitempty"`
}

type DialogsPage struct {
	Dialogs    []DialogRecord `json:"dialogs"`
	Users      []UserRecord   `json:"users,omitempty"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

type AccountStateSnapshot struct {
	Spaces           []SpaceRecord       `json:"spaces"`
	SpaceMemberships []SpaceMemberRecord `json:"space_memberships"`
	RemovedSpaceIDs  []int64             `json:"removed_space_ids"`
	SpacesComplete   bool                `json:"spaces_complete"`
	DeletedChatIDs   []int64             `json:"deleted_chat_ids"`
}

// Workspace records are navigation facts, never permission to mutate.
type SpaceRecord struct {
	SpaceID     int64  `json:"space_id"`
	Name        string `json:"name"`
	Creator     bool   `json:"creator"`
	Date        int64  `json:"date"`
	IsPublic    *bool  `json:"is_public,omitempty"`
	Seq         *int32 `json:"seq,omitempty"`
	GridEnabled *bool  `json:"grid_enabled,omitempty"`
	// PhotoURL is signed and expires; PhotoFileUniqueID names the photo.
	PhotoURL          *string `json:"photo_url,omitempty"`
	PhotoFileUniqueID *string `json:"photo_file_unique_id,omitempty"`
}

type SpaceMemberRecord struct {
	SpaceID              int64   `json:"space_id"`
	UserID               int64   `json:"user_id"`
	Role                 *string `json:"role,omitempty"`
	Date                 int64   `json:"date"`
	CanAccessPublicChats bool    `json:"can_access_public_chats"`
}

type SpaceMembersRequest struct {
	SpaceID int64   `json:"space_id"`
	Limit   *uint32 `json:"limit,omitempty"`
	Cursor  string  `json:"cursor,omitempty"`
	Refresh bool    `json:"refresh"`
}

type SpaceMembersPage struct {
	Members    []SpaceMemberRecord `json:"members"`
	Users      []UserRecord        `json:"users"`
	Complete   bool                `json:"complete"`
	NextCursor string              `json:"next_cursor,omitempty"`
}

type SearchUsersRequest struct {
	Query string  `json:"query"`
	Limit *uint32 `json:"limit,omitempty"`
}

type UsersRequest struct {
	UserIDs []int64 `json:"user_ids"`
}

// Complete is false for search: visible search results aren't a full directory.
type UsersPage struct {
	Users    []UserRecord `json:"users"`
	Complete bool         `json:"complete"`
}

type ChatSummariesRequest struct {
	AfterChatID int64 `json:"after_chat_id"`
}

type ChatSummariesPage struct {
	Threads         []ReplyThread      `json:"threads"`
	Chats           []AutoDeletePeriod `json:"chats"`
	NextAfterChatID int64              `json:"next_after_chat_id"`
}

type AutoDeletePeriod struct {
	ChatID int64 `json:"chat_id"`
	Period int32 `json:"period"` // Seconds, or zero when disabled.
}

type ChatStateRequest struct {
	ChatID int64 `json:"chat_id"`
}

type ReactionRecord struct {
	ChatID    int64  `json:"chat_id"`
	MessageID int64  `json:"message_id"`
	UserID    int64  `json:"user_id"`
	Reaction  string `json:"reaction"`
}

type ReadStateRecord struct {
	ChatID       int64   `json:"chat_id"`
	ReadMaxID    *int64  `json:"read_max_id,omitempty"`
	UnreadCount  *uint32 `json:"unread_count,omitempty"`
	MarkedUnread bool    `json:"marked_unread"`
}

type ChatStateSnapshot struct {
	ChatID                     int64                   `json:"chat_id"`
	Dialog                     *DialogRecord           `json:"dialog,omitempty"`
	Deleted                    bool                    `json:"deleted"`
	DeletedMessageIDs          []int64                 `json:"deleted_message_ids"`
	Reactions                  []ReactionRecord        `json:"reactions"`
	ReactionSnapshotMessageIDs []int64                 `json:"reaction_snapshot_message_ids"`
	ReadState                  *ReadStateRecord        `json:"read_state,omitempty"`
	Participants               []ChatParticipantRecord `json:"participants"`
	ParticipantsComplete       bool                    `json:"participants_complete"`
}

type UserRecord struct {
	UserID      int64   `json:"user_id"`
	DisplayName *string `json:"display_name,omitempty"`
	Username    *string `json:"username,omitempty"`
	FirstName   *string `json:"first_name,omitempty"`
	LastName    *string `json:"last_name,omitempty"`
	AvatarURL   *string `json:"avatar_url,omitempty"`
	IsBot       *bool   `json:"is_bot,omitempty"`
}

type HistoryRequest struct {
	ChatID          int64   `json:"chat_id"`
	Limit           *uint32 `json:"limit,omitempty"`
	BeforeMessageID *int64  `json:"before_message_id,omitempty"`
	AfterMessageID  *int64  `json:"after_message_id,omitempty"`
}

type HistoryPage struct {
	Messages   []MessageRecord `json:"messages"`
	Users      []UserRecord    `json:"users,omitempty"`
	HasMore    bool            `json:"has_more"`
	NextCursor string          `json:"next_cursor,omitempty"`
}

type ChatParticipantsRequest struct {
	ChatID int64 `json:"chat_id"`
}

type AddChatParticipantRequest struct {
	ChatID int64 `json:"chat_id"`
	UserID int64 `json:"user_id"`
}

type RemoveChatParticipantRequest struct {
	ChatID int64 `json:"chat_id"`
	UserID int64 `json:"user_id"`
}

type UpdateChatInfoRequest struct {
	ChatID int64   `json:"chat_id"`
	Title  *string `json:"title,omitempty"`
	Emoji  *string `json:"emoji,omitempty"`
}

type ClearHistoryRequest struct {
	ChatID             int64 `json:"chat_id"`
	KeepLastDays       int32 `json:"keep_last_days"`
	DeleteReplyThreads bool  `json:"delete_reply_threads"`
}

type DeleteChatRequest struct {
	ChatID int64 `json:"chat_id"`
}

type ChatParticipantRecord struct {
	UserID int64  `json:"user_id"`
	Date   *int64 `json:"date,omitempty"`
}

type ChatParticipantsPage struct {
	Participants []ChatParticipantRecord `json:"participants"`
	Users        []UserRecord            `json:"users,omitempty"`
}

type ChatCreateParticipant struct {
	UserID int64 `json:"user_id"`
}

type CreateDMRequest struct {
	UserID int64 `json:"user_id"`
}

type CreateThreadRequest struct {
	Title        *string                 `json:"title,omitempty"`
	SpaceID      *int64                  `json:"space_id,omitempty"`
	Description  *string                 `json:"description,omitempty"`
	Emoji        *string                 `json:"emoji,omitempty"`
	IsPublic     bool                    `json:"is_public"`
	Participants []ChatCreateParticipant `json:"participants,omitempty"`
}

type CreateReplyThreadRequest struct {
	ParentChatID    int64                   `json:"parent_chat_id"`
	ParentMessageID *int64                  `json:"parent_message_id,omitempty"`
	Title           *string                 `json:"title,omitempty"`
	Description     *string                 `json:"description,omitempty"`
	Emoji           *string                 `json:"emoji,omitempty"`
	Participants    []ChatCreateParticipant `json:"participants,omitempty"`
}

type CreatedChat struct {
	ChatID          int64   `json:"chat_id"`
	Title           *string `json:"title,omitempty"`
	ParentChatID    *int64  `json:"parent_chat_id,omitempty"`
	ParentMessageID *int64  `json:"parent_message_id,omitempty"`
}

// ReplyThreadAnchorRequest asks which message a reply thread hangs off. It only
// reads: asking never opens the thread or adds it to the account's chat list.
type ReplyThreadAnchorRequest struct {
	ChatID int64 `json:"chat_id"`
}

type ReplyThreadAnchor struct {
	ChatID          int64 `json:"chat_id"`
	ParentChatID    int64 `json:"parent_chat_id"`
	ParentMessageID int64 `json:"parent_message_id"`
}

type ReplyThread struct {
	ReplyThreadAnchor
	LastMessageID int64 `json:"last_message_id"`
}

// ReplyThreadAnchorResult has no anchor when the chat isn't a reply thread, or
// its parent isn't visible to this account.
type ReplyThreadAnchorResult struct {
	Anchor *ReplyThreadAnchor `json:"anchor,omitempty"`
}

// MessageReplyThreadRecord is the reply thread hanging off a message.
type MessageReplyThreadRecord struct {
	ChatID     int64  `json:"chat_id"`
	ReplyCount uint32 `json:"reply_count"`
}

type MessageRecord struct {
	Metadata         MessageMetadata      `json:"metadata"`
	ChatID           int64                `json:"chat_id"`
	MessageID        int64                `json:"message_id"`
	SenderID         int64                `json:"sender_id"`
	Timestamp        int64                `json:"timestamp"`
	IsOutgoing       bool                 `json:"is_outgoing"`
	Content          MessageContent       `json:"content"`
	ReplyToMessageID *int64               `json:"reply_to_message_id,omitempty"`
	Transaction      *TransactionIdentity `json:"transaction,omitempty"`
}

// Offsets and lengths are original source UTF-16 code units.
type MessageEntityRecord struct {
	Kind    string  `json:"kind"`
	Offset  int64   `json:"offset"`
	Length  int64   `json:"length"`
	UserID  *int64  `json:"user_id,omitempty"`
	AgentID *int64  `json:"agent_id,omitempty"`
	GroupID *int64  `json:"group_id,omitempty"`
	ChatID  *int64  `json:"chat_id,omitempty"`
	Value   *string `json:"value,omitempty"`
}

type MessageAttachmentRecord struct {
	AttachmentID int64   `json:"attachment_id"`
	Kind         string  `json:"kind"`
	Title        *string `json:"title,omitempty"`
	URL          *string `json:"url,omitempty"`
	Provider     *string `json:"provider,omitempty"`
	// Link preview card fields (kind url_preview).
	Description *string `json:"description,omitempty"`
	ImageURL    *string `json:"image_url,omitempty"`
	ImageWidth  *uint32 `json:"image_width,omitempty"`
	ImageHeight *uint32 `json:"image_height,omitempty"`
}

type MessageActionRecord struct {
	ActionID string  `json:"action_id"`
	Label    string  `json:"label"`
	Kind     string  `json:"kind"`
	URL      *string `json:"url,omitempty"` // open_url buttons
}

// MessageForwardRecord says where a forwarded message came from.
type MessageForwardRecord struct {
	FromUserID    *int64 `json:"from_user_id,omitempty"`
	FromChatID    *int64 `json:"from_chat_id,omitempty"` // nil when forwarded from a DM
	FromMessageID *int64 `json:"from_message_id,omitempty"`
}

type AgentSessionMessageMetadata struct {
	AgentSessionID int64 `json:"agent_session_id"`
	Provider       int32 `json:"provider"`
	Role           int32 `json:"role"`
	Relation       int32 `json:"relation"`
}

type MessageMetadata struct {
	Mentioned     *bool                        `json:"mentioned,omitempty"`
	EditTimestamp *int64                       `json:"edit_timestamp,omitempty"`
	Revision      *int64                       `json:"revision,omitempty"`
	SenderIsBot   *bool                        `json:"sender_is_bot,omitempty"`
	IsService     bool                         `json:"is_service"`
	Entities      []MessageEntityRecord        `json:"entities"`
	Attachments   []MessageAttachmentRecord    `json:"attachments"`
	Actions       []MessageActionRecord        `json:"actions"`
	AgentSession  *AgentSessionMessageMetadata `json:"agent_session,omitempty"`
	Forward       *MessageForwardRecord        `json:"forward,omitempty"`
	IsSticker     bool                         `json:"is_sticker,omitempty"`
	IsAnimated    bool                         `json:"is_animated,omitempty"` // a GIF sent as video
	// Voice waveform, one value (0-255) per sample. Not []byte, which JSON
	// would encode as base64.
	Waveform []int `json:"waveform,omitempty"`
	// ReplyThread is set on the message a reply thread hangs off.
	ReplyThread *MessageReplyThreadRecord `json:"reply_thread,omitempty"`
	// Retain future source metadata while persisting or forwarding this record.
	Extra map[string]json.RawMessage `json:"-"`
}

func (m *MessageMetadata) UnmarshalJSON(data []byte) error {
	type known MessageMetadata
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(data, &fields); err != nil {
		return err
	}
	var value known
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	*m = MessageMetadata(value)
	for _, name := range []string{"mentioned", "edit_timestamp", "revision", "sender_is_bot", "is_service", "entities", "attachments", "actions", "agent_session", "forward", "is_sticker", "is_animated", "waveform", "reply_thread"} {
		delete(fields, name)
	}
	m.Extra = fields
	return nil
}

func (m MessageMetadata) MarshalJSON() ([]byte, error) {
	type known MessageMetadata
	data, err := json.Marshal(known(m))
	if err != nil {
		return nil, err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(data, &fields); err != nil {
		return nil, err
	}
	for name, value := range m.Extra {
		if _, present := fields[name]; !present {
			fields[name] = value
		}
	}
	return json.Marshal(fields)
}

type MessageContent struct {
	Type       string  `json:"type"`
	Text       string  `json:"text,omitempty"`
	Kind       string  `json:"kind,omitempty"`
	FileID     string  `json:"file_id,omitempty"`
	URL        string  `json:"url,omitempty"`
	MimeType   *string `json:"mime_type,omitempty"`
	FileName   *string `json:"file_name,omitempty"`
	Caption    *string `json:"caption,omitempty"`
	SizeBytes  *uint64 `json:"size_bytes,omitempty"`
	Width      *uint32 `json:"width,omitempty"`
	Height     *uint32 `json:"height,omitempty"`
	DurationMS *uint64 `json:"duration_ms,omitempty"`
	Reason     string  `json:"reason,omitempty"`
}

type Peer struct {
	Type     string `json:"type"`
	UserID   int64  `json:"user_id,omitempty"`
	ChatID   int64  `json:"chat_id,omitempty"`
	ThreadID int64  `json:"thread_id,omitempty"`
}

func ChatPeer(chatID int64) Peer {
	return Peer{Type: "chat", ChatID: chatID}
}

func UserPeer(userID int64) Peer {
	return Peer{Type: "user", UserID: userID}
}

type ExternalID struct {
	Source string `json:"source"`
	ID     string `json:"id"`
}

type SendTextRequest struct {
	Entities         []MessageEntityRecord `json:"entities,omitempty"`
	Peer             Peer                  `json:"peer"`
	Text             string                `json:"text"`
	ExternalID       *ExternalID           `json:"external_id,omitempty"`
	RandomID         *int64                `json:"random_id,omitempty"`
	ReplyToMessageID *int64                `json:"reply_to_message_id,omitempty"`
}

type UploadRequest struct {
	Entities         []MessageEntityRecord `json:"entities,omitempty"`
	Peer             Peer                  `json:"peer"`
	Kind             string                `json:"kind"`
	FileName         *string               `json:"file_name,omitempty"`
	MimeType         *string               `json:"mime_type,omitempty"`
	SizeBytes        *uint64               `json:"size_bytes,omitempty"`
	Caption          *string               `json:"caption,omitempty"`
	Width            *uint32               `json:"width,omitempty"`
	Height           *uint32               `json:"height,omitempty"`
	DurationMS       *uint64               `json:"duration_ms,omitempty"`
	ExternalID       *ExternalID           `json:"external_id,omitempty"`
	RandomID         *int64                `json:"random_id,omitempty"`
	ReplyToMessageID *int64                `json:"reply_to_message_id,omitempty"`
	IsSticker        bool                  `json:"is_sticker,omitempty"`
	IsAnimated       bool                  `json:"is_animated,omitempty"`
	Waveform         []int                 `json:"waveform,omitempty"` // 0-255 per sample
}

type EditMessageRequest struct {
	Entities   []MessageEntityRecord `json:"entities,omitempty"`
	ChatID     int64                 `json:"chat_id"`
	MessageID  int64                 `json:"message_id"`
	Text       string                `json:"text"`
	ExternalID *ExternalID           `json:"external_id,omitempty"`
}

type PressButtonRequest struct {
	ChatID    int64  `json:"chat_id"`
	MessageID int64  `json:"message_id"`
	Code      string `json:"code"`
}

type PressButtonResult struct {
	Label                string `json:"label"`
	RequiresConfirmation bool   `json:"requires_confirmation"`
}

type DeleteMessageRequest struct {
	ChatID     int64       `json:"chat_id"`
	MessageID  int64       `json:"message_id"`
	ExternalID *ExternalID `json:"external_id,omitempty"`
}

type PinMessageRequest struct {
	ChatID    int64 `json:"chat_id"`
	MessageID int64 `json:"message_id"`
	Unpin     bool  `json:"unpin"`
}

type ReactRequest struct {
	ChatID     int64       `json:"chat_id"`
	MessageID  int64       `json:"message_id"`
	Reaction   string      `json:"reaction"`
	Remove     bool        `json:"remove"`
	ExternalID *ExternalID `json:"external_id,omitempty"`
}

type ReadRequest struct {
	ChatID       int64  `json:"chat_id"`
	MaxMessageID *int64 `json:"max_message_id,omitempty"`
}

type SetMarkedUnreadRequest struct {
	ChatID int64 `json:"chat_id"`
	Unread bool  `json:"unread"`
}

type SetDialogPinnedRequest struct {
	ChatID int64 `json:"chat_id"`
	Pinned bool  `json:"pinned"`
}

type SetDialogArchivedRequest struct {
	ChatID   int64 `json:"chat_id"`
	Archived bool  `json:"archived"`
}

type DialogNotificationMode string

const (
	DialogNotificationAll      DialogNotificationMode = "all"
	DialogNotificationMentions DialogNotificationMode = "mentions"
	DialogNotificationNone     DialogNotificationMode = "none"
)

type UpdateDialogNotificationsRequest struct {
	ChatID int64                   `json:"chat_id"`
	Mode   *DialogNotificationMode `json:"mode,omitempty"`
}

type TypingRequest struct {
	ChatID   int64 `json:"chat_id"`
	IsTyping bool  `json:"is_typing"`
}

type MessageMutation struct {
	Transaction TransactionIdentity `json:"transaction"`
	MessageID   *int64              `json:"message_id,omitempty"`
	State       TransactionState    `json:"state"`
	Failure     *Failure            `json:"failure,omitempty"`
}

type TransactionState string

const (
	TransactionQueued    TransactionState = "Queued"
	TransactionSent      TransactionState = "Sent"
	TransactionAcked     TransactionState = "Acked"
	TransactionCompleted TransactionState = "Completed"
	TransactionFailed    TransactionState = "Failed"
	TransactionCancelled TransactionState = "Cancelled"
)

type TransactionIdentity struct {
	TransactionID      string      `json:"transaction_id"`
	ExternalID         *ExternalID `json:"external_id,omitempty"`
	RandomID           int64       `json:"random_id"`
	TemporaryMessageID *int64      `json:"temporary_message_id,omitempty"`
	FinalMessageID     *int64      `json:"final_message_id,omitempty"`
}

type EventReliability string

const (
	EventLossless   EventReliability = "Lossless"
	EventBestEffort EventReliability = "BestEffort"
)

type EventEnvelope struct {
	ProtocolVersion  int              `json:"protocol_version"`
	SessionNamespace string           `json:"session_namespace"`
	Generation       string           `json:"generation"`
	Sequence         *uint64          `json:"sequence,omitempty"`
	Reliability      EventReliability `json:"reliability"`
	Event            ClientEvent      `json:"event"`
}

type EventAckRequest struct {
	SessionNamespace string `json:"session_namespace"`
	Generation       string `json:"generation"`
	Sequence         uint64 `json:"sequence"`
}

type EventAckResponse struct {
	Generation           string `json:"generation"`
	AcknowledgedSequence uint64 `json:"acknowledged_sequence"`
}

type ClientEvent struct {
	Type string

	ReconcileRequired       *ReconcileRequiredEvent
	StatusChanged           *StatusChangedEvent
	TransactionChanged      *TransactionEvent
	ChatUpserted            *ChatIDEvent
	ChatDeleted             *ChatIDEvent
	UserRemovedFromChat     *ChatIDEvent
	UserAddedToChat         *ChatIDEvent
	ChatParticipantsChanged *ChatIDEvent
	UserUpserted            *UserIDEvent
	SpaceUpserted           *SpaceIDEvent
	SpaceMemberChanged      *SpaceMemberChangedEvent
	UserSettingsChanged     *struct{}
	MessageActionInvoked    *MessageActionInvokedEvent
	MessageActionAnswered   *MessageActionAnsweredEvent
	MessageUpserted         *MessageIDEvent
	MessageStored           *MessageStoredEvent
	MessageDeleted          *MessageIDEvent
	ChatHistoryCleared      *ChatHistoryClearedEvent
	ReactionChanged         *ReactionChangedEvent
	ReadStateChanged        *ChatIDEvent
	Typing                  *TypingEvent
	UserStatusChanged       *UserStatusChangedEvent
	BotPresenceChanged      *BotPresenceChangedEvent
	NewMessageNotification  *NewMessageNotificationEvent
}

func (evt *ClientEvent) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if len(raw) != 1 {
		return fmt.Errorf("Inline sidecar event must contain exactly one variant, got %d", len(raw))
	}
	for typ, payload := range raw {
		evt.Type = typ
		switch typ {
		case "ReconcileRequired":
			var value ReconcileRequiredEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			if value.EventBytes <= maxEventBytes {
				return fmt.Errorf("invalid oversized event length %d", value.EventBytes)
			}
			evt.ReconcileRequired = &value
		case "StatusChanged":
			var value StatusChangedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.StatusChanged = &value
		case "TransactionChanged":
			var value TransactionEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.TransactionChanged = &value
		case "ChatUpserted":
			var value ChatIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ChatUpserted = &value
		case "ChatDeleted":
			var value ChatIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ChatDeleted = &value
		case "UserAddedToChat", "UserRemovedFromChat":
			var value ChatIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			if typ == "UserAddedToChat" {
				evt.UserAddedToChat = &value
			} else {
				evt.UserRemovedFromChat = &value
			}
		case "ChatParticipantsChanged":
			var value ChatIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ChatParticipantsChanged = &value
		case "UserUpserted":
			var value UserIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.UserUpserted = &value
		case "SpaceUpserted":
			var value SpaceIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.SpaceUpserted = &value
		case "SpaceMemberChanged":
			var value SpaceMemberChangedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.SpaceMemberChanged = &value
		case "UserSettingsChanged":
			evt.UserSettingsChanged = &struct{}{}
		case "MessageActionInvoked":
			var value MessageActionInvokedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.MessageActionInvoked = &value
		case "MessageActionAnswered":
			var value MessageActionAnsweredEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.MessageActionAnswered = &value
		case "MessageUpserted":
			var value MessageIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.MessageUpserted = &value
		case "MessageStored":
			var value MessageStoredEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.MessageStored = &value
		case "MessageDeleted":
			var value MessageIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.MessageDeleted = &value
		case "ChatHistoryCleared":
			var value ChatHistoryClearedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ChatHistoryCleared = &value
		case "ReactionChanged":
			var value ReactionChangedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ReactionChanged = &value
		case "ReadStateChanged":
			var value ChatIDEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.ReadStateChanged = &value
		case "Typing":
			var value TypingEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.Typing = &value
		case "UserStatusChanged":
			var value UserStatusChangedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.UserStatusChanged = &value
		case "BotPresenceChanged":
			var value BotPresenceChangedEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.BotPresenceChanged = &value
		case "NewMessageNotification":
			var value NewMessageNotificationEvent
			if err := json.Unmarshal(payload, &value); err != nil {
				return err
			}
			evt.NewMessageNotification = &value
		default:
			// A newer adapter's event: keep the type so the connector can log
			// and acknowledge it instead of stalling the stream.
		}
		return nil
	}
	return fmt.Errorf("Inline sidecar event did not contain a variant")
}

type ReconcileRequiredEvent struct {
	EventBytes uint64 `json:"event_bytes"`
}

type StatusChangedEvent struct {
	Status  ClientStatus `json:"status"`
	Failure *Failure     `json:"failure,omitempty"`
}

type TransactionEvent struct {
	Identity TransactionIdentity `json:"identity"`
	State    string              `json:"state"`
	Failure  *Failure            `json:"failure,omitempty"`
}

type ChatIDEvent struct {
	ChatID int64 `json:"chat_id"`
}

type UserIDEvent struct {
	UserID int64 `json:"user_id"`
}

type SpaceIDEvent struct {
	SpaceID int64 `json:"space_id"`
}

type SpaceMemberChangedEvent struct {
	SpaceID int64 `json:"space_id"`
	UserID  int64 `json:"user_id"`
	Removed bool  `json:"removed"`
}

type MessageActionInvokedEvent struct {
	InteractionID int64  `json:"interaction_id"`
	ChatID        int64  `json:"chat_id"`
	MessageID     int64  `json:"message_id"`
	ActorUserID   int64  `json:"actor_user_id"`
	ActionID      string `json:"action_id"`
	Data          []byte `json:"data"`
}

type MessageActionAnsweredEvent struct {
	InteractionID int64   `json:"interaction_id"`
	Toast         *string `json:"toast,omitempty"`
}

type MessageIDEvent struct {
	ChatID    int64 `json:"chat_id"`
	MessageID int64 `json:"message_id"`
}

type ChatHistoryClearedEvent struct {
	ChatID     int64  `json:"chat_id"`
	BeforeDate *int64 `json:"before_date,omitempty"`
}

type MessageStoredEvent struct {
	Message MessageRecord `json:"message"`
}

type ReactionChangedEvent struct {
	ChatID    int64  `json:"chat_id"`
	MessageID int64  `json:"message_id"`
	UserID    int64  `json:"user_id"`
	Reaction  string `json:"reaction"`
	Removed   bool   `json:"removed"`
}

type TypingEvent struct {
	ChatID   int64 `json:"chat_id"`
	UserID   int64 `json:"user_id"`
	IsTyping bool  `json:"is_typing"`
}

type UserStatusChangedEvent struct {
	UserID     int64  `json:"user_id"`
	IsOnline   *bool  `json:"is_online,omitempty"`
	LastOnline *int64 `json:"last_online,omitempty"`
}

type BotPresenceChangedEvent struct {
	BotUserID     int64   `json:"bot_user_id"`
	ChatID        *int64  `json:"chat_id,omitempty"`
	Kind          string  `json:"kind"`
	Comment       *string `json:"comment,omitempty"`
	AvatarChanged bool    `json:"avatar_changed"`
}

type NewMessageNotificationEvent struct {
	Message MessageRecord `json:"message"`
	Reason  string        `json:"reason"`
}

// MessageAcksRequest identifies one message in its source chat.
type MessageAcksRequest struct {
	ChatID    int64 `json:"chat_id"`
	MessageID int64 `json:"message_id"`
}

type AcknowledgeMessageRequest struct {
	ActorID int64 `json:"actor_id"`
	MessageAcksRequest
	Clear            bool  `json:"clear"`
	ExpectedRevision int64 `json:"expected_revision"`
}

type MessageAck struct {
	UserID   int64 `json:"user_id"`
	Revision int64 `json:"revision"`
	Cleared  bool  `json:"cleared"`
}

type MessageAcksResult struct {
	Acks  []MessageAck `json:"acks"`
	Users []UserRecord `json:"users"`
}
