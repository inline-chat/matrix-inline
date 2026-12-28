package connector

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
)

func noSidecarRequests(t *testing.T) *sidecar.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("unexpected Inline sidecar request %s %s", r.Method, r.URL.Path)
		http.Error(w, "unexpected", http.StatusInternalServerError)
	}))
	t.Cleanup(server.Close)
	return sidecar.NewClient(server.URL)
}

func requireFailedStatus(t *testing.T, err error, wantText string) {
	t.Helper()
	if err == nil {
		t.Fatal("error = nil, want a failed message status")
	}
	var status bridgev2.MessageStatus
	if !errors.As(err, &status) {
		t.Fatalf("error = %T %v, want bridgev2.MessageStatus", err, err)
	}
	if status.Status != event.MessageStatusFail || status.ErrorReason != event.MessageStatusUnsupported {
		t.Fatalf("status = %q/%q, want fail/unsupported", status.Status, status.ErrorReason)
	}
	if !strings.Contains(err.Error(), wantText) {
		t.Fatalf("error = %q, want it to mention %q", err.Error(), wantText)
	}
}

func TestRoomCapabilitiesOnlyAdvertiseWhatInlineAccepts(t *testing.T) {
	ic := &InlineClient{}
	for _, portal := range []*bridgev2.Portal{testPortal("7"), nil} {
		features := ic.GetCapabilities(context.Background(), portal)
		if features.ReactionCount != 0 {
			t.Errorf("reaction limit = %d, want unlimited", features.ReactionCount)
		}
		if features.CustomEmojiReactions {
			t.Fatal("custom emoji reactions advertised; Inline accepts a single Unicode emoji only")
		}
		for _, feature := range []event.FormattingFeature{event.FmtCustomEmoji, event.FmtTable, event.FmtSuperscript} {
			if features.Formatting[feature] != event.CapLevelPartialSupport {
				t.Errorf("text fallback for %s not advertised", feature)
			}
		}
		if features.Thread != event.CapLevelFullySupported {
			t.Fatalf("thread capability = %v, want fully supported", features.Thread)
		}
		if features.Poll != event.CapLevelRejected {
			t.Fatalf("poll capability = %v, want rejected", features.Poll)
		}
		if features.MaxTextLength != maxInlineTextUTF16Units {
			t.Fatalf("max text length = %d, want %d", features.MaxTextLength, maxInlineTextUTF16Units)
		}
		video := features.File[event.MsgVideo].MimeTypes
		if video["video/mp4"] != event.CapLevelFullySupported || video["video/*"] != event.CapLevelPartialSupport || len(video) != 2 {
			t.Errorf("expected full video support only for MP4 and file fallback for other videos, got %v", video)
		}
		for msgType, file := range features.File {
			if msgType == event.CapMsgSticker {
				if file.Caption != event.CapLevelRejected {
					t.Fatal("stickers advertise captions")
				}
				continue
			}
			if file.MaxCaptionLength != maxInlineTextUTF16Units {
				t.Fatalf("%s max caption length = %d, want %d", msgType, file.MaxCaptionLength, maxInlineTextUTF16Units)
			}
		}
	}

	group := ic.GetCapabilities(context.Background(), testPortal("7"))
	if group.DeleteChat || !group.DeleteChatForEveryone {
		t.Fatalf("group delete options = for me %v, for everyone %v; want only for everyone", group.DeleteChat, group.DeleteChatForEveryone)
	}
}

func TestDeleteChatForMeNeverDeletesTheInlineThread(t *testing.T) {
	ic := &InlineClient{Sidecar: noSidecarRequests(t)}
	for name, content := range map[string]*event.BeeperChatDeleteEventContent{
		"for me":     {DeleteForEveryone: false},
		"no content": nil,
	} {
		err := ic.HandleMatrixDeleteChat(context.Background(), &bridgev2.MatrixDeleteChat{
			Portal:  testPortal("7"),
			Content: content,
		})
		t.Run(name, func(t *testing.T) {
			requireFailedStatus(t, err, "only delete this chat for everyone")
		})
	}
}

func TestThreadReplyWithoutItsOriginalIsNotPostedToTheParentChat(t *testing.T) {
	ic := &InlineClient{
		Sidecar:   noSidecarRequests(t),
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: networkid.UserLoginID("1")}},
	}
	portal := testPortal("7")
	portal.Receiver = "1"
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "in a thread"}
	content.RelatesTo = (&event.RelatesTo{}).SetThread("$root", "$root")
	_, err := ic.HandleMatrixMessage(context.Background(), &bridgev2.MatrixMessage{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.MessageEventContent]{
			Event:   &event.Event{ID: "$reply"},
			Portal:  portal,
			Content: content,
		},
	})
	var status bridgev2.MessageStatus
	if !errors.As(err, &status) || status.Status != event.MessageStatusFail || !strings.Contains(status.Message, "Nothing was sent") {
		t.Fatalf("thread reply without its original = %v (%+v), want a clear refusal", err, status)
	}
}

func TestCustomEmojiReactionIsRejectedBeforeInline(t *testing.T) {
	ic := &InlineClient{Sidecar: noSidecarRequests(t)}
	_, err := ic.PreHandleMatrixReaction(context.Background(), &bridgev2.MatrixReaction{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{
			Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: "$target", Key: "mxc://example.org/party"}},
		},
	})
	requireFailedStatus(t, err, "custom emoji")

	resp, err := ic.PreHandleMatrixReaction(context.Background(), &bridgev2.MatrixReaction{
		MatrixEventBase: bridgev2.MatrixEventBase[*event.ReactionEventContent]{
			Content: &event.ReactionEventContent{RelatesTo: event.RelatesTo{Type: event.RelAnnotation, EventID: "$target", Key: "👍"}},
		},
	})
	if err != nil || resp.Emoji != "👍" {
		t.Fatalf("unicode reaction = %#v, %v; want accepted", resp, err)
	}
}

func TestMatrixTextUpToInlineLimitIsAccepted(t *testing.T) {
	long := strings.Repeat("a", 60_000)
	text, _, err := matrixTextToInline(&event.MessageEventContent{MsgType: event.MsgText, Body: long}, false, nil, nil)
	if err != nil || text != long {
		t.Fatalf("60,000 unit plain text error = %v, length %d", err, len(text))
	}
	formatted := &event.MessageEventContent{MsgType: event.MsgText, Body: long, Format: event.FormatHTML, FormattedBody: "<b>" + long + "</b>"}
	if text, entities, err := matrixTextToInline(formatted, false, nil, nil); err != nil || text != long || len(entities) != 1 {
		t.Fatalf("60,000 unit formatted text = %d units, %d entities, %v", len(text), len(entities), err)
	}

	tooLong := strings.Repeat("a", maxInlineTextUTF16Units+1)
	if _, _, err := matrixTextToInline(&event.MessageEventContent{MsgType: event.MsgText, Body: tooLong}, false, nil, nil); !errors.Is(err, errInlineTextTooLong) {
		t.Fatalf("over-limit plain text error = %v, want errInlineTextTooLong", err)
	}
	if _, _, err := matrixTextToInline(&event.MessageEventContent{MsgType: event.MsgText, Body: tooLong, Format: event.FormatHTML, FormattedBody: "<i>" + tooLong + "</i>"}, false, nil, nil); !errors.Is(err, errInlineTextTooLong) {
		t.Fatalf("over-limit formatted text error = %v, want errInlineTextTooLong", err)
	}
}

func TestLongInlineTextIsCutToFitAMatrixEvent(t *testing.T) {
	short, err := convertInlineMessage(context.Background(), testPortal("7"), nil, sidecar.MessageRecord{
		ChatID: 7, MessageID: 11, Content: sidecar.MessageContent{Type: "text", Text: "hello"},
	})
	if err != nil || short.Parts[0].Content.Body != "hello" {
		t.Fatalf("short message = %#v, %v", short, err)
	}

	t.Run("buttons", func(t *testing.T) {
		b := newThreadBridge(t)
		data := b.original()
		data.Metadata.Actions = []sidecar.MessageActionRecord{
			{Kind: "callback", ActionID: "yes", Label: "Yes, proceed"},
			{Kind: "callback", ActionID: "no", Label: "Deny"},
		}
		const buttons = "\n\nButtons (reply with !inline inline-press <code>):\n[369a2c3d] Yes, proceed\n[abc8cba0] Deny"
		room := maxMatrixTextBytes - jsonStringLen(buttons)
		for _, size := range []int{room, room + 1, 30_000} {
			data.Content.Text = strings.Repeat("x", size)
			converted, err := convertInlineMessage(t.Context(), b.room, &b.matrix.out, data)
			mustNoError(t)(err)
			want := data.Content.Text + buttons
			if size > room {
				want = data.Content.Text[:room-jsonStringLen(matrixTextCutOffNotice)] + matrixTextCutOffNotice + buttons
			}
			if got := converted.Parts[0].Content.Body; got != want {
				t.Errorf("%d bytes of text, got ending %q", size, strings.TrimLeft(got, "x"))
			}
		}
	})

	for name, text := range map[string]string{
		"ascii":       strings.Repeat("log line\n", 11_000),
		"multibyte":   strings.Repeat("سلام 👋 ", 12_000),
		"html-escape": strings.Repeat("<a&b> ", 16_000),
	} {
		t.Run(name, func(t *testing.T) {
			converted, err := convertInlineMessage(context.Background(), testPortal("7"), nil, sidecar.MessageRecord{
				ChatID: 7, MessageID: 12, Content: sidecar.MessageContent{Type: "text", Text: text},
			})
			if err != nil {
				t.Fatalf("convertInlineMessage() error = %v", err)
			}
			content := converted.Parts[0].Content
			if content.FormattedBody != "" || content.Format != "" {
				t.Fatal("formatted body kept on a cut message")
			}
			if !strings.HasSuffix(content.Body, matrixTextCutOffNotice) {
				t.Fatalf("cut body does not end with the cut-off notice: %q", content.Body[len(content.Body)-40:])
			}
			encoded := mustConnectorJSON(t, content.Body)
			if len(encoded) > maxMatrixTextBytes+2 {
				t.Fatalf("encoded body = %d bytes, want at most %d", len(encoded), maxMatrixTextBytes)
			}
			prefix := strings.TrimSuffix(content.Body, matrixTextCutOffNotice)
			if !strings.HasPrefix(text, prefix) {
				t.Fatal("cut body is not a prefix of the Inline text")
			}
		})
	}
}

func TestLongFormattedInlineTextDropsFormattingBeforeCutting(t *testing.T) {
	content := &event.MessageEventContent{
		MsgType:       event.MsgText,
		Body:          strings.Repeat("x", 20_000),
		Format:        event.FormatHTML,
		FormattedBody: "<b>" + strings.Repeat("x", 20_000) + "</b>",
	}
	if !fitMatrixContentText(content, "") {
		t.Fatal("fitMatrixContentText() = false, want the formatted body dropped")
	}
	if content.FormattedBody != "" || content.Body != strings.Repeat("x", 20_000) {
		t.Fatalf("content = %d body bytes, %d formatted bytes; want the whole plain body only", len(content.Body), len(content.FormattedBody))
	}
}
