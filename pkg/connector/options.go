package connector

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"io"
	"strings"
	"text/template"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"github.com/rivo/uniseg"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
)

// Operator options from the network config. Every default keeps the bridge's
// built-in behavior, because older configs are not upgraded with new keys.

type userNameParams struct {
	Name        string // the bridge's built-in name
	DisplayName string
	FirstName   string
	LastName    string
	Username    string
	ID          int64
	IsBot       bool
}

type chatNameParams struct {
	Name     string // emoji and title, the bridge's built-in name
	Title    string
	Emoji    string
	IsPublic bool
	ID       int64
}

type workspaceNameParams struct {
	Name string
	ID   int64
}

// nameTemplates is nil when every template is the default. A template that
// fails or renders blank falls back to the built-in name, so one bad record
// never blanks a room or a ghost.
type nameTemplates struct {
	user      *template.Template
	chat      *template.Template
	workspace *template.Template
}

func parseNameTemplates(cfg Config) (*nameTemplates, error) {
	names := &nameTemplates{}
	for _, field := range []struct {
		key    string
		value  string
		sample any
		dest   **template.Template
	}{
		{"displayname_template", cfg.DisplaynameTemplate, userNameParams{}, &names.user},
		{"chat_name_template", cfg.ChatNameTemplate, chatNameParams{}, &names.chat},
		{"workspace_name_template", cfg.WorkspaceNameTemplate, workspaceNameParams{}, &names.workspace},
	} {
		value := strings.TrimSpace(field.value)
		if value == "" || value == "{{.Name}}" {
			continue
		}
		parsed, err := template.New(field.key).Parse(value)
		if err == nil {
			// A misspelled field only fails when run, so run it once now.
			err = parsed.Execute(io.Discard, field.sample)
		}
		if err != nil {
			return nil, fmt.Errorf("invalid %s: %w", field.key, err)
		}
		*field.dest = parsed
	}
	if names.user == nil && names.chat == nil && names.workspace == nil {
		return nil, nil
	}
	return names, nil
}

func renderName(tpl *template.Template, data any, fallback string) string {
	if tpl == nil {
		return fallback
	}
	var out bytes.Buffer
	if err := tpl.Execute(&out, data); err != nil {
		return fallback
	}
	if name := strings.TrimSpace(out.String()); name != "" {
		return name
	}
	return fallback
}

func (n *nameTemplates) userName(user sidecar.UserRecord) string {
	name := inlineUserDisplayName(user)
	if n == nil || n.user == nil {
		return name
	}
	return renderName(n.user, userNameParams{
		Name:        name,
		DisplayName: optionalStringValue(user.DisplayName),
		FirstName:   optionalStringValue(user.FirstName),
		LastName:    optionalStringValue(user.LastName),
		Username:    optionalStringValue(user.Username),
		ID:          user.UserID,
		IsBot:       user.IsBot != nil && *user.IsBot,
	}, name)
}

// chatName is empty when the chat has no title, as before, so callers keep
// falling back to the chat ID.
func (n *nameTemplates) chatName(dialog sidecar.DialogRecord) string {
	name := dialogDisplayName(dialog)
	if n == nil || n.chat == nil || name == "" {
		return name
	}
	return renderName(n.chat, chatNameParams{
		Name:     name,
		Title:    optionalStringValue(dialog.Title),
		Emoji:    optionalStringValue(dialog.Emoji),
		IsPublic: dialog.IsPublic != nil && *dialog.IsPublic,
		ID:       dialog.ChatID,
	}, name)
}

// chatTitle reads a new room name the way chat_name_template writes it, so what
// the template adds around the title never reaches Inline. A name that doesn't
// fit the template gives no title. The emoji is set when the name changes it.
func (n *nameTemplates) chatTitle(name string, dialog sidecar.DialogRecord) (string, *string) {
	if n == nil || n.chat == nil {
		return "", nil
	}
	icon := optionalStringValue(dialog.Emoji)
	icons := []string{icon, ""}
	if icon != "" {
		var first, last string
		for clusters := uniseg.NewGraphemes(name); clusters.Next(); first = cmp.Or(first, last) {
			last = clusters.Str()
		}
		icons = []string{first, last, icon, ""}
	}
	for _, candidate := range icons {
		if candidate != "" && candidate != icon && !isRoomEmoji(candidate) {
			continue
		}
		title := "\ue000" // private use, so it can't be in the template
		dialog.Title, dialog.Emoji = &title, &candidate
		prefix, suffix, found := strings.Cut(n.chatName(dialog), title)
		if !found || strings.Contains(suffix, title) || candidate == "" && prefix+suffix == "" {
			return "", nil
		}
		rest, hasPrefix := strings.CutPrefix(name, prefix)
		rest, hasSuffix := strings.CutSuffix(rest, suffix)
		if rest = strings.TrimSpace(rest); !hasPrefix || !hasSuffix || rest == "" {
			continue
		}
		if candidate != icon && candidate != "" && strings.Contains(prefix+suffix, candidate) {
			return rest, &candidate
		}
		return rest, nil
	}
	return "", nil
}

func (n *nameTemplates) workspaceName(space *WorkspaceNavigation) string {
	if n == nil || n.workspace == nil {
		return space.Name
	}
	return renderName(n.workspace, workspaceNameParams{Name: space.Name, ID: space.SpaceID}, space.Name)
}

func (ic *InlineClient) userInfoFromRecord(user sidecar.UserRecord) *bridgev2.UserInfo {
	name := ic.names.userName(user)
	return &bridgev2.UserInfo{
		Name:   &name,
		Avatar: inlineUserAvatar(user),
		IsBot:  user.IsBot,
	}
}

func (ic *InlineClient) dialogName(dialog sidecar.DialogRecord) *string {
	if displayName := ic.names.chatName(dialog); displayName != "" {
		return optionalString(displayName)
	}
	return optionalString(fmt.Sprint(dialog.ChatID))
}

// With dm_only a new group chat would never reach Matrix, so none is offered.
func (ic *InlineConnector) groupCreationCapabilities() map[string]bridgev2.GroupTypeCapabilities {
	if ic.Config.DMOnly {
		return nil
	}
	return inlineGroupCreationCapabilities()
}

var errDMOnlyGroupCreation = mautrix.MForbidden.WithMessage("This bridge only bridges Inline direct messages, so it can't create group chats.")

func connectorForLogin(login *bridgev2.UserLogin) *InlineConnector {
	if login != nil && login.Bridge != nil {
		if connector, ok := login.Bridge.Network.(*InlineConnector); ok {
			return connector
		}
	}
	return nil
}

// mutedAtCreation checks the DM's own setting and the operator's channel
// default. For non-DMs, inheritedMute reads the chat's own setting from
// the stored record before checking its parents.
func (ic *InlineClient) mutedAtCreation(dialog sidecar.DialogRecord) bool {
	if isDMDialog(dialog) {
		return dialog.NotificationMode != nil && *dialog.NotificationMode == string(sidecar.DialogNotificationNone)
	}
	return ic.muteChannelsByDefault && dialog.SpaceID != nil
}

// The creation mute comes back from Matrix as a mute event. Recording it lets
// HandleMute skip that echo instead of muting the chat in Inline too.
const seededMuteEchoWindow = 10 * time.Minute

func (ic *InlineClient) chatInfoForPortal(ctx context.Context, portal *bridgev2.Portal, info *bridgev2.ChatInfo) (*bridgev2.ChatInfo, error) {
	info = preserveExistingRoomClassification(portal, info)
	if info == nil || portal == nil {
		return info, nil
	}
	info = ic.withRoomAvatar(ctx, portal, info)
	if portal.MXID != "" {
		if info.UserLocal == nil {
			return info, nil
		}
		// The mute is a creation default (mute_channels_by_default must not
		// repeat). The tag follows Inline on resync when the operator turned
		// off tag_only_on_create.
		copy := *info
		copy.UserLocal = nil
		if info.UserLocal.Tag != nil {
			copy.UserLocal = &bridgev2.UserLocalPortalInfo{Tag: info.UserLocal.Tag}
		}
		return &copy, nil
	}
	chatID, err := chatIDFromPortal(portal)
	if err != nil {
		return info, nil
	}
	if info.UserLocal == nil || info.UserLocal.MutedUntil == nil {
		muted, err := ic.inheritedMute(ctx, chatID)
		if err != nil {
			return nil, err
		}
		if !muted {
			return info, nil
		}
		copy := *info
		copy.UserLocal = mutedForeverInfo()
		if info.UserLocal != nil {
			copy.UserLocal.Tag = info.UserLocal.Tag
		}
		info = &copy
	}
	ic.mu.Lock()
	if ic.seededMutes == nil {
		ic.seededMutes = make(map[int64]time.Time)
	}
	ic.seededMutes[chatID] = time.Now()
	ic.mu.Unlock()
	return info, nil
}

// Follow saved links only. The depth limit also bounds malformed cycles.
func (ic *InlineClient) inheritedMute(ctx context.Context, chatID int64) (bool, error) {
	dialog, ok := ic.cachedDialog(chatID)
	if isDMDialog(dialog) {
		return ic.mutedAtCreation(dialog), nil
	}
	for depth := 0; depth < 16; depth++ {
		// Use the cached child only if the adapter has no record of it.
		stored, known, err := ic.storedDialog(ctx, chatID)
		if err != nil {
			return false, err
		}
		if known || !ok || depth > 0 {
			dialog = stored
		}
		if depth == 0 && ic.mutedAtCreation(dialog) {
			return true, nil
		}
		if dialog.NotificationMode != nil {
			return *dialog.NotificationMode == string(sidecar.DialogNotificationNone), nil
		}
		if dialog.ParentChatID != nil {
			chatID = *dialog.ParentChatID
			continue
		}
		if dialog.StructureKnown || !ic.bridgeReady() {
			break
		}
		portal, err := ic.UserLogin.Bridge.GetExistingPortalByKey(ctx, ic.portalKeyForChat(chatID))
		if err != nil || portal == nil {
			return false, err
		}
		meta, _ := portal.Metadata.(*PortalMetadata)
		if meta == nil || meta.InlineParentChatID == nil {
			break
		}
		chatID = *meta.InlineParentChatID
	}
	return false, nil
}

func (ic *InlineClient) takeSeededMute(chatID int64) bool {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	seededAt, ok := ic.seededMutes[chatID]
	delete(ic.seededMutes, chatID)
	return ok && time.Since(seededAt) < seededMuteEchoWindow
}

func mutedForeverInfo() *bridgev2.UserLocalPortalInfo {
	mutedUntil := event.MutedForever
	return &bridgev2.UserLocalPortalInfo{MutedUntil: &mutedUntil}
}
