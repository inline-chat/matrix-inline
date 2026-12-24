package connector

import (
	"context"
	"os"
	"strings"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func (ic *InlineConnector) SetUseDirectMedia() { ic.useDirectMedia = true }

func directMediaID(portal *bridgev2.Portal, message sidecar.MessageRecord) networkid.MediaID {
	// Without a file ID inlineMediaIdentity would put the signed URL in the MXC.
	if portal.Bridge == nil || portal.Receiver == "" || message.Content.FileID == "" {
		return nil
	}
	network, ok := portal.Bridge.Network.(*InlineConnector)
	if !ok || !network.useDirectMedia {
		return nil
	}
	return networkid.MediaID(string(portal.Receiver) + "/" + string(makeMessageID(message.ChatID, message.MessageID)) + "/" + inlineMediaIdentity(message.Content))
}

func (ic *InlineConnector) Download(ctx context.Context, mediaID networkid.MediaID, _ map[string]string) (mediaproxy.GetMediaResponse, error) {
	parts := strings.SplitN(string(mediaID), "/", 4)
	if len(parts) != 4 {
		return nil, mautrix.MNotFound
	}
	chatID, messageID, err := parseMessageID(networkid.MessageID(parts[1] + "/" + parts[2]))
	if err != nil || messageID <= 0 || parts[3] == "" {
		return nil, mautrix.MNotFound
	}
	login := ic.br.GetCachedUserLoginByID(networkid.UserLoginID(parts[0]))
	if login == nil {
		return nil, mautrix.MNotFound
	}
	client, ok := login.Client.(*InlineClient)
	if !ok {
		return nil, mautrix.MNotFound
	}
	message, err := client.inlineMessage(ctx, chatID, messageID)
	if err != nil {
		return nil, err
	}
	if message == nil || inlineMediaIdentity(message.Content) != parts[3] || strings.TrimSpace(message.Content.URL) == "" {
		return nil, mautrix.MNotFound
	}
	return &mediaproxy.GetMediaResponseFile{Callback: func(w *os.File) (*mediaproxy.FileMeta, error) {
		if err := copyInlineURL(ctx, w, message.Content.URL, maxInlineMediaDownload, "media"); err != nil {
			return nil, err
		}
		return &mediaproxy.FileMeta{ContentType: inlineMediaMimeType(message.Content)}, nil
	}}, nil
}
