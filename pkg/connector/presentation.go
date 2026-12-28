package connector

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// What Inline shows around a message besides its text: where it was
// forwarded from, sticker and GIF presentation, voice waveforms, link preview
// cards, and who it notifies.

const forwardedNotice = "↷ Forwarded"

func inlineClientForPortal(portal *bridgev2.Portal) *InlineClient {
	if portal == nil || portal.Bridge == nil {
		return nil
	}
	return inlineClientForLogin(portal.Bridge, portal.Receiver)
}

func inlineClientForLogin(br *bridgev2.Bridge, id networkid.UserLoginID) *InlineClient {
	if login := br.GetCachedUserLoginByID(id); login != nil {
		client, _ := login.Client.(*InlineClient)
		return client
	}
	return nil
}

// applyInlineMediaPresentation marks stickers, GIFs and voice waveforms the
// way Matrix clients render them. A sticker with a caption stays an image, and
// edits keep the image type, since Matrix can't turn a message into a sticker.
func applyInlineMediaPresentation(converted *bridgev2.ConvertedMessage, data sidecar.MessageRecord, allowSticker bool) {
	if converted == nil || len(converted.Parts) == 0 || converted.Parts[0] == nil || data.Content.Type != "media" {
		return
	}
	part := converted.Parts[0]
	content := part.Content
	if content == nil || (content.URL == "" && content.File == nil) {
		return
	}
	switch content.MsgType {
	case event.MsgImage:
		if data.Metadata.IsSticker && allowSticker && content.Body == content.FileName {
			part.Type = event.EventSticker
			content.MsgType = ""
			content.FileName = ""
		}
	case event.MsgVideo:
		if data.Metadata.IsAnimated {
			if content.Info == nil {
				content.Info = &event.FileInfo{}
			}
			content.Info.MauGIF = true
			content.Info.IsAnimated = true
		}
	case event.MsgAudio:
		if content.MSC3245Voice != nil && len(data.Metadata.Waveform) > 0 {
			duration := 0
			if content.Info != nil {
				duration = content.Info.Duration
			}
			content.MSC1767Audio = &event.MSC1767Audio{Duration: duration, Waveform: matrixWaveform(data.Metadata.Waveform)}
		}
	}
}

// applyMatrixMediaPresentation carries a Matrix sticker, GIF or voice waveform
// to Inline. Media that had to go as a file loses the flags.
func applyMatrixMediaPresentation(request *sidecar.UploadRequest, content *event.MessageEventContent) {
	request.IsSticker = request.Kind == "photo" && content.MsgType == event.CapMsgSticker
	request.IsAnimated = request.Kind == "video" && content.Info != nil && content.Info.MauGIF
	if audio := content.MSC1767Audio; request.Kind == "voice" && audio != nil {
		request.Waveform = inlineWaveform(audio.Waveform)
		if request.DurationMS == nil {
			request.DurationMS = uint64PtrFromInt(audio.Duration)
		}
	}
}

// Matrix waveforms run 0-1024 and clients draw about a hundred bars. Inline's
// run 0-255 with up to 2048 samples. Each bar keeps its bucket's peak.
const matrixWaveformBars = 100

func matrixWaveform(samples []int) []int {
	return resampleWaveform(samples, matrixWaveformBars, 255, 1024)
}

func inlineWaveform(samples []int) []int {
	return resampleWaveform(samples, 2048, 1024, 255)
}

func resampleWaveform(samples []int, maxLen, fromMax, toMax int) []int {
	if len(samples) == 0 {
		return nil
	}
	n := min(len(samples), maxLen)
	out := make([]int, n)
	for i := range out {
		peak := 0
		for _, value := range samples[i*len(samples)/n : (i+1)*len(samples)/n] {
			peak = max(peak, min(max(value, 0), fromMax))
		}
		out[i] = peak * toMax / fromMax
	}
	return out
}

// applyInlineForwardNotice puts "↷ Forwarded from <name>" above the message,
// in the shape mautrix-whatsapp uses, so clients that know
// data-mx-forwarded-notice can style it. It links to the original when that
// message is bridged for this login.
func applyInlineForwardNotice(ctx context.Context, portal *bridgev2.Portal, converted *bridgev2.ConvertedMessage, forward *sidecar.MessageForwardRecord) {
	if forward == nil || converted == nil || len(converted.Parts) == 0 || converted.Parts[0] == nil {
		return
	}
	part := converted.Parts[0]
	content := part.Content
	if content == nil || part.Type == event.EventSticker {
		return
	}
	notice := forwardedNotice
	if name := forwardedFromName(portal, forward); name != "" {
		notice += " from " + name
	}
	noticeHTML := html.EscapeString(notice)
	if link := forwardedFromLink(ctx, portal, forward); link != "" {
		noticeHTML = `<a href="` + html.EscapeString(link) + `">` + noticeHTML + `</a>`
	}
	body := content.Body
	if (content.URL != "" || content.File != nil) && body == content.FileName {
		// Media without a caption: the notice becomes the caption.
		body = ""
	}
	formatted := content.FormattedBody
	if content.Format != event.FormatHTML {
		formatted = strings.ReplaceAll(html.EscapeString(body), "\n", "<br>")
	}
	content.Format = event.FormatHTML
	content.FormattedBody = "<p data-mx-forwarded-notice><em>" + noticeHTML + "</em></p>" + formatted
	if body == "" {
		content.Body = notice
	} else {
		content.Body = notice + "\n" + body
	}
}

func forwardedFromName(portal *bridgev2.Portal, forward *sidecar.MessageForwardRecord) string {
	client := inlineClientForPortal(portal)
	if client == nil || forward.FromUserID == nil {
		return ""
	}
	user, ok := client.cachedUser(*forward.FromUserID)
	if !ok {
		return ""
	}
	return client.names.userName(user)
}

func forwardedFromLink(ctx context.Context, portal *bridgev2.Portal, forward *sidecar.MessageForwardRecord) string {
	if forward.FromChatID == nil || forward.FromMessageID == nil {
		return ""
	}
	return matrixEventLink(ctx, portal, *forward.FromChatID, *forward.FromMessageID, false)
}

func matrixEventLink(ctx context.Context, portal *bridgev2.Portal, chatID, messageID int64, sameRoom bool) string {
	if portal == nil || portal.Bridge == nil || portal.Bridge.DB == nil {
		return ""
	}
	original, err := portal.Bridge.DB.Message.GetFirstPartByID(ctx, portal.Receiver, makeMessageID(chatID, messageID))
	if err != nil || original == nil || original.MXID == "" || original.HasFakeMXID() || (sameRoom && original.Room != portal.PortalKey) {
		return ""
	}
	room, err := portal.Bridge.GetExistingPortalByKey(ctx, original.Room)
	if err != nil || room == nil || room.MXID == "" {
		return ""
	}
	return room.MXID.EventURI(original.MXID).MatrixToURL()
}

// matrixLinkEventID splits the link before decoding it, because room version 3
// event IDs can contain "/".
func matrixLinkEventID(value string, room id.RoomID) id.EventID {
	path, _, _ := strings.Cut(strings.TrimPrefix(value, "https://matrix.to/#/"), "?")
	roomPart, eventPart, _ := strings.Cut(path, "/")
	roomID, _ := url.PathUnescape(roomPart)
	eventID, _ := url.PathUnescape(eventPart)
	if id.RoomID(roomID) != room || !strings.HasPrefix(eventID, "$") {
		return ""
	}
	return id.EventID(eventID)
}

func (ic *InlineClient) matrixChatLink(ctx context.Context, portal *bridgev2.Portal, value string) string {
	path, ok := strings.CutPrefix(value, "https://matrix.to/#/")
	if !ok {
		return ""
	}
	roomID, err := url.PathUnescape(path)
	if err != nil || !strings.HasPrefix(roomID, "!") {
		return ""
	}
	target, err := portal.Bridge.GetPortalByMXID(ctx, id.RoomID(roomID))
	if err != nil {
		return ""
	}
	chatID, err := ic.validateMessagePortal(target)
	if err != nil {
		return ""
	}
	return fmt.Sprintf("inline://chat/%d", chatID)
}

func (ic *InlineClient) matrixMessageLinkResolver(ctx context.Context, portal *bridgev2.Portal) func(string) string {
	return func(value string) string {
		if matrixEventLinks.FindString(value) != value {
			return ic.matrixChatLink(ctx, portal, value)
		}
		eventID := matrixLinkEventID(value, portal.MXID)
		if eventID == "" {
			return ""
		}
		target, err := portal.Bridge.DB.Message.GetPartByMXID(ctx, eventID)
		if err != nil {
			return ""
		}
		chatID, messageID, err := ic.validatedTarget(portal, target)
		if err != nil {
			return ""
		}
		return fmt.Sprintf("inline://chat/%d/message/%d", chatID, messageID)
	}
}

var inlineMessagePath = regexp.MustCompile(`^(?:inline|in)://(?:chat|thread)/([1-9][0-9]*)/message/([1-9][0-9]*)$`)

func inlineMessageLink(value string, chatLink func(int64, int64) string) string {
	if chatLink == nil {
		return ""
	}
	match := inlineMessagePath.FindStringSubmatch(value)
	if match == nil {
		return ""
	}
	chatID, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil {
		return ""
	}
	messageID, err := strconv.ParseInt(match[2], 10, 64)
	if err != nil {
		return ""
	}
	return chatLink(chatID, messageID)
}

// chatLinkResolver turns an Inline chat link into a link to its room, when
// that chat is bridged for this login.
func chatLinkResolver(ctx context.Context, portal *bridgev2.Portal) func(int64, int64) string {
	return func(chatID, messageID int64) string {
		if messageID > 0 {
			return matrixEventLink(ctx, portal, chatID, messageID, true)
		}
		if chatID <= 0 || portal == nil || portal.Bridge == nil {
			return ""
		}
		target, err := portal.Bridge.GetExistingPortalByKey(ctx, networkid.PortalKey{ID: makePortalID(strconv.FormatInt(chatID, 10)), Receiver: portal.Receiver})
		if err != nil || target == nil || target.MXID == "" {
			return ""
		}
		return target.MXID.URI().MatrixToURL()
	}
}

// addViewerMention notifies the Matrix user when Inline says the message
// mentions them, which covers group mentions and replies Matrix can't infer.
func addViewerMention(portal *bridgev2.Portal, content *event.MessageEventContent, data sidecar.MessageRecord) {
	if content == nil || data.IsOutgoing || data.Metadata.Mentioned == nil || !*data.Metadata.Mentioned {
		return
	}
	client := inlineClientForPortal(portal)
	if client == nil || client.UserLogin == nil || client.UserLogin.UserMXID == "" {
		return
	}
	if content.Mentions == nil {
		content.Mentions = &event.Mentions{}
	}
	content.Mentions.Add(client.UserLogin.UserMXID)
}

// applyInlineLinkPreviews turns Inline's link preview cards into Beeper link
// previews. A preview image that can't be fetched is left out; the card stays.
func applyInlineLinkPreviews(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, converted *bridgev2.ConvertedMessage, attachments []sidecar.MessageAttachmentRecord) {
	if converted == nil || len(converted.Parts) == 0 || converted.Parts[0] == nil {
		return
	}
	content := converted.Parts[0].Content
	if content == nil || content.MsgType != event.MsgText {
		return
	}
	var previews []*event.BeeperLinkPreview
	for _, attachment := range attachments {
		if attachment.Kind != "url_preview" || attachment.URL == nil {
			continue
		}
		link := safeEntityURL(*attachment.URL)
		if !strings.HasPrefix(link, "http") {
			continue
		}
		preview := &event.BeeperLinkPreview{
			MatchedURL: link,
			LinkPreview: event.LinkPreview{
				CanonicalURL: link,
				Title:        optionalStringValue(attachment.Title),
				Description:  optionalStringValue(attachment.Description),
				SiteName:     optionalStringValue(attachment.Provider),
			},
		}
		if imageURL := optionalStringValue(attachment.ImageURL); imageURL != "" && portal != nil && intent != nil {
			uploadLinkPreviewImage(ctx, portal, intent, preview, imageURL, attachment)
		}
		previews = append(previews, preview)
	}
	if len(previews) > 0 {
		content.BeeperLinkPreviews = previews
	}
}

func uploadLinkPreviewImage(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, preview *event.BeeperLinkPreview, imageURL string, attachment sidecar.MessageAttachmentRecord) {
	// Preview images share the avatar size limit: they are thumbnails.
	data, err := downloadInlineAvatar(ctx, imageURL)
	if err != nil {
		return
	}
	mimeType := http.DetectContentType(data)
	if !strings.HasPrefix(mimeType, "image/") {
		return
	}
	mxc, file, err := intent.UploadMedia(ctx, portal.MXID, data, "", mimeType)
	if err != nil {
		return
	}
	preview.ImageURL, preview.ImageEncryption = mxc, file
	preview.ImageType = mimeType
	preview.ImageSize = event.IntOrString(len(data))
	preview.ImageWidth = event.IntOrString(uint32PtrToInt(attachment.ImageWidth))
	preview.ImageHeight = event.IntOrString(uint32PtrToInt(attachment.ImageHeight))
}

// inlinePreviewDigest names the link previews a message was bridged with.
// "none" marks a message bridged since previews were, so a preview that
// arrives later edits it; older rows have no digest and are left alone.
func inlinePreviewDigest(data sidecar.MessageRecord) string {
	type preview struct {
		URL, Title, Description, Provider, Image string
	}
	var previews []preview
	for _, attachment := range data.Metadata.Attachments {
		if attachment.Kind != "url_preview" || attachment.URL == nil {
			continue
		}
		previews = append(previews, preview{
			URL:         optionalStringValue(attachment.URL),
			Title:       optionalStringValue(attachment.Title),
			Description: optionalStringValue(attachment.Description),
			Provider:    optionalStringValue(attachment.Provider),
			Image:       stableMediaURL(optionalStringValue(attachment.ImageURL)),
		})
	}
	if len(previews) == 0 {
		return "none"
	}
	payload, _ := json.Marshal(previews)
	digest := sha256.Sum256(payload)
	return fmt.Sprintf("%x", digest[:12])
}

// stableMediaURL drops the signature and expiry Inline adds to media URLs, so
// the same file keeps the same key when its URL is signed again.
func stableMediaURL(rawURL string) string {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed.RawQuery == "" {
		return strings.TrimSpace(rawURL)
	}
	query := parsed.Query()
	for key := range query {
		switch lower := strings.ToLower(key); {
		case strings.HasPrefix(lower, "x-amz-"), lower == "exp", lower == "expires", lower == "sig", lower == "signature", lower == "key-pair-id", lower == "policy", lower == "token":
			query.Del(key)
		}
	}
	parsed.RawQuery = query.Encode() // sorted by key
	parsed.Fragment = ""
	return parsed.String()
}
