package connector

import (
	"context"
	_ "embed"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
)

const (
	inlineLogoFileName      = "inline-logo.png"
	inlineLogoMIMEType      = "image/png"
	remoteProfileSaveWindow = 30 * time.Second
)

//go:embed assets/inline-logo.png
var inlineLogoPNG []byte

// The account shows as "Inline" with the user's own name and photo, so two
// connected accounts can be told apart. Without a photo it shows the logo.
const inlineLogoAvatarID = "inline-logo"

func (ic *InlineClient) ensureRemoteProfile(ctx context.Context) {
	if ic == nil || ic.UserLogin == nil {
		return
	}
	ul := ic.UserLogin
	self, known := ic.selfUser(ctx)
	name := inlineRemoteDisplayName
	if known {
		if own := inlineUserDisplayName(self); own != strconv.FormatInt(self.UserID, 10) {
			name = own
		}
	}
	changed := pinRemoteNameProfile(ul, name)
	var avatar *bridgev2.Avatar
	if known {
		avatar = inlineUserAvatar(self)
	}
	avatarID := inlineLogoAvatarID
	if avatar != nil {
		avatarID = string(avatar.ID)
	}
	meta, _ := ul.Metadata.(*UserLoginMetadata)
	if meta != nil && meta.ProfileAvatarID == "" && avatarID == inlineLogoAvatarID && ul.RemoteProfile.Avatar != "" {
		// Logins from before photos were bridged already have the logo.
		meta.ProfileAvatarID = avatarID
		changed = true
	}
	if meta != nil && (ul.RemoteProfile.Avatar == "" || meta.ProfileAvatarID != avatarID) && ul.Bridge != nil && ul.Bridge.Bot != nil {
		uploadCtx, cancel := context.WithTimeout(ctx, remoteProfileSaveWindow)
		defer cancel()
		data, fileName, mimeType := inlineLogoPNG, inlineLogoFileName, inlineLogoMIMEType
		if avatar != nil {
			photo, err := avatar.Get(uploadCtx)
			if err != nil {
				// Keep what is there; the next connect tries again.
				ul.Bridge.Log.Warn().Err(err).Msg("Failed to download Inline account photo")
				avatarID, data = "", nil
			} else {
				data, fileName, mimeType = photo, "", http.DetectContentType(photo)
			}
		}
		if len(data) > 0 {
			mxc, _, err := ul.Bridge.Bot.UploadMedia(uploadCtx, "", data, fileName, mimeType)
			if err != nil {
				ul.Bridge.Log.Warn().Err(err).Msg("Failed to upload Inline account avatar")
			} else if mxc != "" {
				ul.RemoteProfile.Avatar = mxc
				meta.ProfileAvatarID = avatarID
				changed = true
			}
		}
	}
	if !changed {
		return
	}
	if ul.Bridge == nil {
		return
	}
	saveCtx, cancel := context.WithTimeout(ctx, remoteProfileSaveWindow)
	defer cancel()
	if err := ul.Save(saveCtx); err != nil {
		ul.Bridge.Log.Warn().Err(err).Msg("Failed to save Inline account profile")
	}
}

func pinRemoteNameProfile(ul *bridgev2.UserLogin, profileName string) bool {
	if ul == nil {
		return false
	}
	changed := false
	if ul.RemoteName != inlineRemoteDisplayName {
		ul.RemoteName = inlineRemoteDisplayName
		changed = true
	}
	if ul.RemoteProfile.Name != profileName {
		ul.RemoteProfile.Name = profileName
		changed = true
	}
	return changed
}

// selfUser is the logged-in user's profile, looked up once when no sync has
// brought it yet.
func (ic *InlineClient) selfUser(ctx context.Context) (sidecar.UserRecord, bool) {
	selfID, err := strconv.ParseInt(strings.TrimSpace(ic.AccountID), 10, 64)
	if err != nil || selfID <= 0 {
		return sidecar.UserRecord{}, false
	}
	if user, ok := ic.cachedUser(selfID); ok {
		return user, true
	}
	if ic.Sidecar == nil {
		return sidecar.UserRecord{}, false
	}
	lookupCtx, cancel := context.WithTimeout(ctx, remoteProfileSaveWindow)
	defer cancel()
	page, err := ic.Sidecar.Users(lookupCtx, sidecar.UsersRequest{UserIDs: []int64{selfID}})
	if err != nil || page == nil {
		return sidecar.UserRecord{}, false
	}
	ic.cacheUsers(page.Users)
	return ic.cachedUser(selfID)
}
