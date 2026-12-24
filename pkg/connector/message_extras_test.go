package connector

import (
	"strings"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestMatrixListsHeadingsAndQuotesReachInline(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML,
		Body:          "fallback",
		FormattedBody: `<h2>Plan</h2><ul><li>one</li><li>two<ol start="3"><li>three</li><li>four</li></ol></li></ul><blockquote>quoted</blockquote>`}
	text, entities, err := matrixTextToInline(content, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := "Plan\n• one\n• two\n  3. three\n  4. four\nquoted"
	if text != want {
		t.Fatalf("text = %q, want %q", text, want)
	}
	bounds := utf16Boundaries(text) // offsets are UTF-16 units
	kinds := map[string]string{}
	for _, entity := range entities {
		kinds[entity.Kind] = text[bounds[entity.Offset]:bounds[entity.Offset+entity.Length]]
	}
	if kinds["TYPE_BOLD"] != "Plan" || kinds["TYPE_BLOCKQUOTE"] != "quoted" {
		t.Fatalf("entities = %+v", entities)
	}
}

func TestInlineBlockquoteRendersInMatrix(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Body: "said: hi"}
	applyInlineEntities(content, "said: hi", []sidecar.MessageEntityRecord{{Kind: "TYPE_BLOCKQUOTE", Offset: 6, Length: 2}}, nil, nil)
	if !strings.Contains(content.FormattedBody, "<blockquote>hi</blockquote>") {
		t.Fatalf("formatted = %q", content.FormattedBody)
	}
}

func TestReactionsUseTheFullyQualifiedEmoji(t *testing.T) {
	if got := normalizeReaction(" ❤ "); got != "❤️" {
		t.Fatalf("normalizeReaction = %q", got)
	}
	if got := normalizeReaction("👍"); got != "👍" {
		t.Fatalf("normalizeReaction = %q", got)
	}
}

func TestMatrixLocationBecomesAMapLink(t *testing.T) {
	text, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, Body: "Office", GeoURI: "geo:51.5008,0.1247;u=35"})
	if err != nil || text != "Office\nhttps://maps.apple.com/?ll=51.500800,0.124700" {
		t.Fatalf("text = %q, %v", text, err)
	}
	text, _ = matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, Body: "Location geo:1,2", GeoURI: "geo:1,2"})
	if text != "https://maps.apple.com/?ll=1.000000,2.000000" {
		t.Fatalf("text = %q", text)
	}
	if _, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, GeoURI: "geo:999,2"}); err == nil {
		t.Fatal("invalid coordinates accepted")
	}
}

func TestVCardCaptionIsReadable(t *testing.T) {
	card := "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Ada\r\n  Lovelace\r\nitem1.TEL;TYPE=CELL:+1 555 0100\r\nEMAIL:ada@example.com\r\nEND:VCARD\r\n"
	if got := vCardCaption([]byte(card)); got != "Contact: Ada Lovelace\nPhone: +1 555 0100\nEmail: ada@example.com" {
		t.Fatalf("caption = %q", got)
	}
	if !isMatrixVCard(&event.MessageEventContent{MsgType: event.MsgFile, Body: "ada.vcf"}) {
		t.Fatal(".vcf file not recognized")
	}
}

func TestBotButtonsAreListed(t *testing.T) {
	converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: &event.MessageEventContent{MsgType: event.MsgText, Body: "Deploy?"}}}}
	b := newThreadBridge(t)
	b.UserLogin.Bridge.Config.CommandPrefix = "!inline"
	appendInlineActionsNotice(b.room, converted, []sidecar.MessageActionRecord{{Kind: "callback", ActionID: "a", Label: "Approve"}, {Kind: "callback", ActionID: "b", Label: "Deny"}})
	if converted.Parts[0].Content.Body != "Deploy?\n\nButtons: Approve, Deny. Reply to this message with !inline inline-press <label>." {
		t.Fatalf("body = %q", converted.Parts[0].Content.Body)
	}
}
