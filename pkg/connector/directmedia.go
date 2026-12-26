package connector

import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func (ic *InlineConnector) SetUseDirectMedia() { ic.useDirectMedia = true }

func directMediaID(ctx context.Context, portal *bridgev2.Portal, message sidecar.MessageRecord) networkid.MediaID {
	// inlineMediaIdentity falls back to the signed URL when there is no
	// stable file ID. Such a URL must never appear in a public media ID.
	if portal == nil || portal.Bridge == nil || portal.Receiver == "" || message.Content.FileID == "" || message.ChatID <= 0 || message.MessageID <= 0 {
		return nil
	}
	network, ok := portal.Bridge.Network.(*InlineConnector)
	if !ok || !network.useDirectMedia {
		return nil
	}
	// Direct media without FLOE would serve clear bytes in encrypted rooms.
	// Keep using ordinary encrypted uploads unless explicitly configured.
	if mx, ok := portal.Bridge.Matrix.(*matrix.Connector); ok {
		if mx.Config == nil || portal.MXID == "" {
			return nil
		}
		if !mx.Config.DirectMedia.Encrypted {
			if mx.Config.Encryption.Require || mx.StateStore == nil {
				return nil
			}
			encrypted, err := mx.StateStore.IsEncrypted(ctx, portal.MXID)
			if err != nil || encrypted {
				return nil
			}
		}
	}
	return networkid.MediaID(string(portal.Receiver) + "/" + string(makeMessageID(message.ChatID, message.MessageID)) + "/" + inlineMediaIdentity(message.Content))
}

func (ic *InlineConnector) Download(ctx context.Context, mediaID networkid.MediaID, _ map[string]string) (mediaproxy.GetMediaResponse, error) {
	parts := strings.SplitN(string(mediaID), "/", 4)
	if len(parts) != 4 {
		return nil, mautrix.MNotFound
	}
	chatID, messageID, err := parseMessageID(networkid.MessageID(parts[1] + "/" + parts[2]))
	if err != nil || chatID <= 0 || messageID <= 0 || parts[0] == "" || parts[3] == "" {
		return nil, mautrix.MNotFound
	}
	client := inlineClientForLogin(ic.br, networkid.UserLoginID(parts[0]))
	if client == nil || client.Sidecar == nil || !client.IsLoggedIn() || client.UserLogin == nil || string(client.UserLogin.ID) != parts[0] || client.removedFromChat(chatID) {
		return nil, mautrix.MNotFound
	}
	message, err := client.inlineMessage(ctx, chatID, messageID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", mediaproxy.ErrNetworkError, err)
	}
	if message == nil || message.Content.FileID == "" || inlineMediaIdentity(message.Content) != parts[3] || strings.TrimSpace(message.Content.URL) == "" {
		return nil, mautrix.MNotFound
	}
	return &mediaproxy.GetMediaResponseFile{Callback: func(w *os.File) (*mediaproxy.FileMeta, error) {
		err := readInlineURL(ctx, message.Content.URL, maxInlineMediaDownload, "media", func(r io.Reader) (int64, error) {
			return io.Copy(w, r)
		})
		if err != nil {
			if isPermanentMediaFailure(err) {
				return nil, fmt.Errorf("%w: %w", mautrix.MNotFound, err)
			}
			return nil, fmt.Errorf("%w: %w", mediaproxy.ErrNetworkError, err)
		}
		return &mediaproxy.FileMeta{ContentType: inlineMediaMimeType(message.Content)}, nil
	}}, nil
}
