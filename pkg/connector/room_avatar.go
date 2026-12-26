package connector

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"image/png"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/singleflight"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

const emojiAvatarPrefix = "inline-emoji-"
const workspaceRoomPrefix = "inline-room-space-"

// Local artwork is optional. Cache only successful uploads, shared by
// every room and login using this bridge. No image bytes are kept here.
type emojiAssets struct {
	dir      string
	uploaded sync.Map
	loading  singleflight.Group
}

// Twemoji file names are lowercase hexadecimal Unicode scalars. Its
// standalone glyphs omit VS16, but joined sequences can include it.
func emojiFileName(emoji string) string {
	emoji = strings.TrimSpace(emoji)
	if !strings.ContainsRune(emoji, '\u200d') {
		emoji = strings.ReplaceAll(emoji, "\ufe0f", "")
	}
	if emoji == "" || len(emoji) > 128 {
		return ""
	}
	parts := make([]string, 0, 8)
	for _, r := range emoji {
		parts = append(parts, strconv.FormatInt(int64(r), 16))
	}
	name := strings.Join(parts, "-") + ".png"
	if len(name) > 255 {
		return ""
	}
	return name
}

func readEmojiPNG(dir, name string) ([]byte, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	const limit = 1 << 20
	if !info.Mode().IsRegular() || info.Size() > limit {
		return nil, errors.New("expected a regular emoji PNG up to 1 MiB")
	}
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, err
	}
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.Width > 512 || cfg.Height > 512 || len(data) > limit {
		return nil, errors.New("expected an emoji PNG up to 512 by 512")
	}
	if _, err = png.Decode(bytes.NewReader(data)); err != nil {
		return nil, err
	}
	return data, nil
}

func (assets *emojiAssets) avatar(ctx context.Context, portal *bridgev2.Portal, emoji string) (*bridgev2.Avatar, error) {
	name := emojiFileName(emoji)
	if name == "" || assets == nil {
		return nil, nil
	}
	if cached, ok := assets.uploaded.Load(name); ok {
		return cached.(*bridgev2.Avatar), nil
	}
	value, err, _ := assets.loading.Do(name, func() (any, error) {
		if cached, ok := assets.uploaded.Load(name); ok {
			return cached, nil
		}
		data, err := readEmojiPNG(assets.dir, name)
		if err != nil {
			return nil, err
		}
		hash := sha256.Sum256(data)
		avatar := &bridgev2.Avatar{ID: networkid.AvatarID(fmt.Sprintf("%s%x", emojiAvatarPrefix, hash[:12])), Hash: hash}
		if portal.AvatarID == avatar.ID && portal.AvatarHash == hash && portal.AvatarMXC != "" {
			avatar.MXC = portal.AvatarMXC
		} else {
			ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			avatar.MXC, _, err = portal.Bridge.Bot.UploadMedia(ctx, "", data, name, "image/png")
			if err != nil {
				return nil, err
			}
			if avatar.MXC == "" {
				return nil, errors.New("empty emoji upload result")
			}
		}
		assets.uploaded.Store(name, avatar)
		return avatar, nil
	})
	if err != nil {
		return nil, err
	}
	return value.(*bridgev2.Avatar), nil
}

func (ic *InlineClient) workspaceRoomAvatar(ctx context.Context, dialog sidecar.DialogRecord) *bridgev2.Avatar {
	if !ic.workspaceAvatarInRooms || dialog.SpaceID == nil || !ic.bridgeReady() {
		return nil
	}
	// Do not clone the full navigation (including every room link) for each room.
	ic.metadataSaveMu.Lock()
	var space *WorkspaceNavigation
	if meta, ok := ic.UserLogin.Metadata.(*UserLoginMetadata); ok && meta != nil {
		if current := meta.WorkspaceNavigation[strconv.FormatInt(*dialog.SpaceID, 10)]; current != nil {
			copy := *current
			space = &copy
		}
	}
	ic.metadataSaveMu.Unlock()
	if space == nil || !space.Active || space.RoomID == "" || space.PhotoURL == "" {
		return nil
	}
	key := networkid.PortalKey{ID: ic.workspacePortalID(space.SpaceID), Receiver: ic.UserLogin.ID}
	room, err := ic.UserLogin.Bridge.DB.Portal.GetByKey(ctx, key)
	if err != nil || room == nil || room.MXID != space.RoomID || room.RoomType != database.RoomTypeSpace || room.AvatarMXC == "" || room.AvatarID != workspaceAvatar(space).ID {
		return nil
	}
	return &bridgev2.Avatar{ID: networkid.AvatarID(workspaceRoomPrefix + string(room.AvatarID)), MXC: room.AvatarMXC, Hash: room.AvatarHash}
}

// A local Matrix avatar, including a deliberate removal, takes precedence.
func canUpdateRoomAvatar(ctx context.Context, portal *bridgev2.Portal) bool {
	if portal.MXID == "" {
		return true
	}
	reader, ok := portal.Bridge.Matrix.(bridgev2.MatrixConnectorWithArbitraryRoomState)
	if !ok {
		return false
	}
	state, err := reader.GetStateEvent(ctx, portal.MXID, event.StateRoomAvatar, "")
	if errors.Is(err, mautrix.MNotFound) {
		return portal.AvatarMXC == ""
	}
	if err != nil || state == nil {
		return false
	}
	if state.Content.Parsed == nil && state.Content.ParseRaw(event.StateRoomAvatar) != nil {
		return false
	}
	content, ok := state.Content.Parsed.(*event.RoomAvatarEventContent)
	return ok && content.MSC3414File == nil && content.URL == portal.AvatarMXC && content.URL != ""
}

func (ic *InlineClient) withRoomAvatar(ctx context.Context, portal *bridgev2.Portal, info *bridgev2.ChatInfo) *bridgev2.ChatInfo {
	owned := strings.HasPrefix(string(portal.AvatarID), emojiAvatarPrefix) || strings.HasPrefix(string(portal.AvatarID), workspaceRoomPrefix)
	if !owned && (ic.emojiAssets == nil && !ic.workspaceAvatarInRooms || portal.AvatarMXC != "" || portal.AvatarID != "") {
		return info
	}
	dialog, ok := ic.cachedDialog(portalChatID(portal.PortalKey))
	if !ok || !dialog.StructureKnown || dialog.Kind != "chat" || portal.OtherUserID != "" || portal.RoomType == database.RoomTypeSpace || info.Avatar != nil {
		return info
	}
	avatar, err := ic.emojiAssets.avatar(ctx, portal, optionalStringValue(dialog.Emoji))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		ic.loginLog().Warn().Err(err).Msg("Couldn't load Inline room emoji")
		return info
	}
	hasEmoji := avatar != nil
	if avatar == nil {
		avatar = ic.workspaceRoomAvatar(ctx, dialog)
	}
	if avatar == nil {
		if !owned {
			return info
		}
		avatar = &bridgev2.Avatar{Remove: true}
	}
	if (portal.AvatarID != avatar.ID || !portal.AvatarSet) && !canUpdateRoomAvatar(ctx, portal) {
		return info
	}
	copy := *info
	copy.Avatar = avatar
	if hasEmoji && info.Name != nil && (ic.names == nil || ic.names.chat == nil) {
		if title := optionalStringValue(dialog.Title); title != "" {
			copy.Name = &title
		}
	}
	return &copy
}
