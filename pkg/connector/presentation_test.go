package connector

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"
)

func mediaMessage(msgType event.MessageType, caption string) *bridgev2.ConvertedMessage {
	body := "file.bin"
	if caption != "" {
		body = caption
	}
	return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
		Type: event.EventMessage,
		Content: &event.MessageEventContent{
			MsgType: msgType, Body: body, FileName: "file.bin", URL: "mxc://test/file",
			Info: &event.FileInfo{Duration: 3000},
		},
	}}}
}

func TestInlineStickersGIFsAndWaveformsLookNativeInMatrix(t *testing.T) {
	media := sidecar.MessageRecord{Content: sidecar.MessageContent{Type: "media"}}

	sticker := media
	sticker.Metadata.IsSticker = true
	converted := mediaMessage(event.MsgImage, "")
	applyInlineMediaPresentation(converted, sticker, true)
	if part := converted.Parts[0]; part.Type != event.EventSticker || part.Content.MsgType != "" || part.Content.FileName != "" {
		t.Fatalf("sticker = %s %q %q", part.Type.Type, part.Content.MsgType, part.Content.FileName)
	}
	for name, test := range map[string]struct {
		caption string
		allow   bool
	}{"captioned": {"look", true}, "edit": {"", false}} {
		converted = mediaMessage(event.MsgImage, test.caption)
		applyInlineMediaPresentation(converted, sticker, test.allow)
		if converted.Parts[0].Type != event.EventMessage {
			t.Fatalf("%s sticker became an m.sticker", name)
		}
	}

	gif := media
	gif.Metadata.IsAnimated = true
	converted = mediaMessage(event.MsgVideo, "")
	applyInlineMediaPresentation(converted, gif, true)
	if info := converted.Parts[0].Content.Info; !info.MauGIF || !info.IsAnimated {
		t.Fatal("animated video not marked as a GIF")
	}

	voice := media
	voice.Metadata.Waveform = []int{0, 255, 128}
	converted = mediaMessage(event.MsgAudio, "")
	converted.Parts[0].Content.MSC3245Voice = &event.MSC3245Voice{}
	applyInlineMediaPresentation(converted, voice, true)
	audio := converted.Parts[0].Content.MSC1767Audio
	if audio == nil || audio.Duration != 3000 || len(audio.Waveform) != 3 || audio.Waveform[1] != 1024 || audio.Waveform[2] != 514 {
		t.Fatalf("voice waveform = %+v", audio)
	}
}

func TestWaveformsResampleByPeakBetweenRanges(t *testing.T) {
	long := make([]int, 2048)
	long[2047] = 255
	bars := matrixWaveform(long)
	if len(bars) != matrixWaveformBars || bars[len(bars)-1] != 1024 || bars[0] != 0 {
		t.Fatalf("matrix bars = %d, last %d", len(bars), bars[len(bars)-1])
	}
	if got := inlineWaveform([]int{-5, 0, 512, 1024, 4000}); len(got) != 5 || got[0] != 0 || got[2] != 127 || got[3] != 255 || got[4] != 255 {
		t.Fatalf("inline waveform = %v", got)
	}
	if inlineWaveform(nil) != nil {
		t.Fatal("empty waveform sent")
	}
}

func TestMatrixStickersGIFsAndVoiceCarryTheirFlags(t *testing.T) {
	sticker := &event.MessageEventContent{MsgType: event.CapMsgSticker, Info: &event.FileInfo{MimeType: "image/webp"}}
	if kind := sidecarUploadKindForMatrix(sticker); kind != "photo" {
		t.Fatalf("sticker kind = %q", kind)
	}
	request := sidecar.UploadRequest{Kind: "photo"}
	applyMatrixMediaPresentation(&request, sticker)
	if !request.IsSticker {
		t.Fatal("sticker flag dropped")
	}
	request = sidecar.UploadRequest{Kind: "document"} // couldn't be converted
	applyMatrixMediaPresentation(&request, sticker)
	if request.IsSticker {
		t.Fatal("a sticker sent as a file kept the sticker flag")
	}

	gif := &event.MessageEventContent{MsgType: event.MsgVideo, Body: "animation.mp4", Info: &event.FileInfo{MimeType: "video/mp4", MauGIF: true}}
	request = sidecar.UploadRequest{Kind: sidecarUploadKindForMatrix(gif)}
	applyMatrixMediaPresentation(&request, gif)
	if request.Kind != "video" || !request.IsAnimated {
		t.Fatalf("GIF = %q animated %v", request.Kind, request.IsAnimated)
	}

	voice := &event.MessageEventContent{MsgType: event.MsgAudio, Info: &event.FileInfo{MimeType: "audio/ogg"}, MSC3245Voice: &event.MSC3245Voice{}, MSC1767Audio: &event.MSC1767Audio{Duration: 1500, Waveform: []int{1024, 0}}}
	request = sidecar.UploadRequest{Kind: sidecarUploadKindForMatrix(voice)}
	applyMatrixMediaPresentation(&request, voice)
	if request.Kind != "voice" || len(request.Waveform) != 2 || request.Waveform[0] != 255 || request.DurationMS == nil || *request.DurationMS != 1500 {
		t.Fatalf("voice = %+v", request)
	}
	encoded, _ := json.Marshal(request)
	if !strings.Contains(string(encoded), `"waveform":[255,0]`) {
		t.Fatalf("waveform isn't a JSON number list: %s", encoded)
	}
	webm := *voice
	webm.Info = &event.FileInfo{MimeType: "audio/webm"}
	if kind := sidecarUploadKindForMatrix(&webm); kind != "document" {
		t.Fatalf("webm voice kind = %q, want an audio file", kind)
	}
}

func TestForwardedMessagesSayWhereTheyCameFrom(t *testing.T) {
	forward := &sidecar.MessageForwardRecord{FromUserID: fidelityInt(11)}
	text := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "a <b>\nc"}}}}
	applyInlineForwardNotice(context.Background(), nil, text, forward)
	content := text.Parts[0].Content
	if content.Body != "↷ Forwarded\na <b>\nc" {
		t.Fatalf("body = %q", content.Body)
	}
	if content.FormattedBody != "<p data-mx-forwarded-notice><em>↷ Forwarded</em></p>a &lt;b&gt;<br>c" {
		t.Fatalf("formatted = %q", content.FormattedBody)
	}

	media := mediaMessage(event.MsgImage, "")
	applyInlineForwardNotice(context.Background(), nil, media, forward)
	if content := media.Parts[0].Content; content.Body != "↷ Forwarded" || content.FileName != "file.bin" {
		t.Fatalf("uncaptioned media = %q %q", content.Body, content.FileName)
	}

	// Editing it in Matrix doesn't send the notice back to Inline.
	edited := &event.MessageEventContent{MsgType: event.MsgText, Body: "↷ Forwarded\nfixed", Format: event.FormatHTML, FormattedBody: "<p data-mx-forwarded-notice><em>↷ Forwarded</em></p>fixed"}
	if got, _, err := matrixTextToInline(edited, false, nil, nil); err != nil || got != "fixed" {
		t.Fatalf("edit text = %q, %v", got, err)
	}
}

func TestInlineLinkPreviewsBecomeBeeperPreviews(t *testing.T) {
	text := func() *bridgev2.ConvertedMessage {
		return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Type: event.EventMessage, Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "see https://inline.chat"}}}}
	}
	attachments := []sidecar.MessageAttachmentRecord{
		{Kind: "url_preview", URL: stringPtr("https://inline.chat"), Title: stringPtr("Inline"), Description: stringPtr("Chat for work"), Provider: stringPtr("inline.chat")},
		{Kind: "url_preview", URL: stringPtr("javascript:alert(1)")},
		{Kind: "external_task", URL: stringPtr("https://linear.app/x")},
	}
	converted := text()
	applyInlineLinkPreviews(context.Background(), nil, nil, converted, attachments)
	previews := converted.Parts[0].Content.BeeperLinkPreviews
	if len(previews) != 1 || previews[0].MatchedURL != "https://inline.chat" || previews[0].Title != "Inline" || previews[0].Description != "Chat for work" || previews[0].SiteName != "inline.chat" {
		t.Fatalf("previews = %+v", previews)
	}
	notice := text()
	notice.Parts[0].Content.MsgType = event.MsgNotice
	applyInlineLinkPreviews(context.Background(), nil, nil, notice, attachments)
	if notice.Parts[0].Content.BeeperLinkPreviews != nil {
		t.Fatal("a notice got a preview card")
	}
}

func TestLatePreviewEditsOnlyMessagesBridgedSincePreviews(t *testing.T) {
	data := sidecar.MessageRecord{ChatID: 7, MessageID: 9, SenderID: 2, Content: sidecar.MessageContent{Type: "text", Text: "see https://inline.chat"}}
	bridged := inlinePreviewDigest(data)
	if bridged != "none" {
		t.Fatalf("digest without previews = %q", bridged)
	}
	data.Metadata.Attachments = []sidecar.MessageAttachmentRecord{{Kind: "url_preview", URL: stringPtr("https://inline.chat"), ImageURL: stringPtr("https://cdn.inline.chat/p.jpg?X-Amz-Signature=a&X-Amz-Expires=60")}}
	withPreview := inlinePreviewDigest(data)
	data.Metadata.Attachments[0].ImageURL = stringPtr("https://cdn.inline.chat/p.jpg?X-Amz-Signature=b&X-Amz-Expires=90")
	if inlinePreviewDigest(data) != withPreview {
		t.Fatal("re-signed preview image changed the digest")
	}

	for name, test := range map[string]struct {
		digest   string
		wantEdit bool
	}{"bridged before previews": {"", false}, "no preview yet": {bridged, true}, "same preview": {withPreview, false}} {
		existing := &database.Message{Metadata: &MessageMetadata{InlineFingerprint: inlineMessageFingerprint(data), PreviewDigest: test.digest}}
		result, err := upsertExistingInlineMessage(context.Background(), testPortal("7"), nil, []*database.Message{existing}, data)
		if err != nil {
			t.Fatal(err)
		}
		if edited := len(result.SubEvents) == 1; edited != test.wantEdit {
			t.Fatalf("%s: edit = %v, want %v", name, edited, test.wantEdit)
		}
	}
}

func TestStableMediaURLDropsOnlySignatures(t *testing.T) {
	for raw, want := range map[string]string{
		"https://r2.example/a/b.jpg?X-Amz-Algorithm=x&X-Amz-Signature=y&X-Amz-Expires=3": "https://r2.example/a/b.jpg",
		"https://api.inline.chat/f?id=abc&exp=1&sig=2":                                   "https://api.inline.chat/f?id=abc",
		"https://example.com/p.png":                                                      "https://example.com/p.png",
	} {
		if got := stableMediaURL(raw); got != want {
			t.Fatalf("stableMediaURL(%q) = %q, want %q", raw, got, want)
		}
	}
	first := inlineUserAvatar(sidecar.UserRecord{UserID: 4, AvatarURL: stringPtr("https://api.inline.chat/f?id=abc&exp=1&sig=2")})
	second := inlineUserAvatar(sidecar.UserRecord{UserID: 4, AvatarURL: stringPtr("https://api.inline.chat/f?id=abc&exp=9&sig=8")})
	if first.ID != second.ID {
		t.Fatal("a re-signed avatar URL changed the avatar ID")
	}
}

func TestURLButtonsBecomeLinks(t *testing.T) {
	converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "Ready"}}}}
	appendInlineActionsNotice(converted, nil, 7, 11, nil, []sidecar.MessageActionRecord{{Label: "Docs", Kind: "open_url", URL: stringPtr("https://inline.chat/docs")}, {Label: "Bad", Kind: "open_url", URL: stringPtr("javascript:x")}})
	content := converted.Parts[0].Content
	if content.Body != "Ready\n\nButtons: Docs (https://inline.chat/docs), Bad. Open Inline to use them." {
		t.Fatalf("body = %q", content.Body)
	}
	if content.FormattedBody != `Ready<br><br><em>Buttons: <a href="https://inline.chat/docs">Docs</a>, Bad. Open Inline to use them.</em>` {
		t.Fatalf("formatted = %q", content.FormattedBody)
	}
	links := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "Ready"}}}}
	appendInlineActionsNotice(links, nil, 7, 11, nil, []sidecar.MessageActionRecord{{Label: "Docs", URL: stringPtr("https://inline.chat/docs")}})
	if links.Parts[0].Content.Body != "Ready\n\nLinks: Docs (https://inline.chat/docs)" {
		t.Fatalf("links-only body = %q", links.Parts[0].Content.Body)
	}

	const baseURL = "https://example.org/"
	url := baseURL + strings.Repeat("x", 1989-len(baseURL))
	actions := make([]sidecar.MessageActionRecord, 14)
	for i := range actions {
		actions[i] = sidecar.MessageActionRecord{Kind: "open_url", Label: "Docs", URL: &url}
	}
	*content = event.MessageEventContent{MsgType: event.MsgText, Body: "Ready"}
	linksNotice := appendInlineActionsNotice(converted, nil, 7, 11, nil, actions)
	fitInlineTextForMatrix(content, linksNotice)
	if got := strings.Count(content.Body, "Docs ("+url+")"); got != 14 {
		t.Fatalf("got %d Docs links, want 14 when the whole message fits", got)
	}

	url = baseURL + strings.Repeat("x", 2000)
	actions = append([]sidecar.MessageActionRecord{{Kind: "open_url", Label: "Home", URL: stringPtr(baseURL)}}, actions...)
	actions = append(actions,
		sidecar.MessageActionRecord{Kind: "callback", ActionID: "approve", Label: "Approve"},
		sidecar.MessageActionRecord{Kind: "callback", ActionID: "deny", Label: "Deny"},
	)
	*content = event.MessageEventContent{MsgType: event.MsgText, Body: strings.Repeat("x", 30_000)}
	notice := appendInlineActionsNotice(converted, nil, 7, 11, nil, actions)
	fitInlineTextForMatrix(content, notice)
	want := matrixTextCutOffNotice + "\n\nButtons (reply with !inline inline-press <code>):\n" +
		"Link: Home (" + baseURL + ")\n" + strings.Repeat("Link: Docs ("+url+")\n", 13) +
		"Only in Inline: Docs\n[5153c944] Approve\n[d1aebbce] Deny"
	if !strings.HasSuffix(content.Body, want) {
		t.Fatalf("expected only the last link to lose its address and both press lines to remain, got %d links with addresses", strings.Count(content.Body, "Link: "))
	}
	if len(mustConnectorJSON(t, content.Body)) > maxMatrixTextBytes+2 {
		t.Fatal("cut body with buttons exceeds the Matrix limit")
	}
}

func TestChatLinksPointAtBridgedRooms(t *testing.T) {
	content := &event.MessageEventContent{Body: "see Design"}
	applyInlineEntities(content, content.Body, []sidecar.MessageEntityRecord{{Kind: "TYPE_THREAD", Offset: 4, Length: 6, ChatID: fidelityInt(5)}, {Kind: "TYPE_THREAD", Offset: 0, Length: 3, ChatID: fidelityInt(6)}}, nil, func(chatID, messageID int64) string {
		if chatID == 5 && messageID == 0 {
			return "https://matrix.to/#/!design:test"
		}
		return ""
	})
	if content.FormattedBody != `see <a href="https://matrix.to/#/!design:test">Design</a>` {
		t.Fatalf("formatted = %q", content.FormattedBody)
	}
}

func TestWorkspacePhotoIsTheSpaceAvatar(t *testing.T) {
	space := &WorkspaceNavigation{SpaceID: 3, PhotoURL: "https://cdn/p.jpg?sig=1", PhotoID: "uniq"}
	avatar := workspaceAvatar(space)
	if avatar.Remove || avatar.ID != "inline-space-3-uniq" || avatar.Get == nil {
		t.Fatalf("avatar = %+v", avatar)
	}
	space.PhotoID = ""
	resigned := &WorkspaceNavigation{SpaceID: 3, PhotoURL: "https://cdn/p.jpg?sig=2"}
	if workspaceAvatar(space).ID != workspaceAvatar(resigned).ID {
		t.Fatal("re-signed workspace photo URL changed the avatar ID")
	}
	if !workspaceAvatar(&WorkspaceNavigation{SpaceID: 3}).Remove {
		t.Fatal("a cleared workspace photo doesn't remove the avatar")
	}
}

func TestNewMetadataFieldsDecodeAndStayOutOfExtra(t *testing.T) {
	var metadata sidecar.MessageMetadata
	if err := json.Unmarshal([]byte(`{"is_service":false,"forward":{"from_user_id":11},"is_sticker":true,"is_animated":true,"waveform":[0,255],"via":{"name":"Codex"}}`), &metadata); err != nil {
		t.Fatal(err)
	}
	if metadata.Forward == nil || *metadata.Forward.FromUserID != 11 || !metadata.IsSticker || !metadata.IsAnimated || len(metadata.Waveform) != 2 {
		t.Fatalf("metadata = %+v", metadata)
	}
	if len(metadata.Extra) != 1 || metadata.Extra["via"] == nil {
		t.Fatalf("extra = %v", metadata.Extra)
	}
}
