package connector

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestMatrixListsHeadingsAndQuotesReachInline(t *testing.T) {
	content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML,
		Body:          "fallback",
		FormattedBody: `<h2>Plan</h2><ul><li>one</li><li>two<ol start="3"><li>three</li><li>four</li></ol></li></ul><blockquote>quoted</blockquote>`}
	text, entities, err := matrixTextToInline(content, false, nil, nil)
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
	text, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, Body: "Office", GeoURI: "geo:51.5008,0.1247;u=35"}, event.Content{}, false)
	if err != nil || text != "Office\nhttps://maps.apple.com/?ll=51.500800,0.124700" {
		t.Fatalf("text = %q, %v", text, err)
	}
	const link = "https://maps.apple.com/?ll=1.000000,2.000000"
	for _, tc := range []struct{ body, uri, want string }{
		{"Pickup at north gate (geo:1,2)", "geo:1,2", "Pickup at north gate\n" + link},
		{"Pickup at north gate\ngeo:1,2", "geo:1,2", "Pickup at north gate\n" + link},
		{"Pickup geo:1,2;u=35—closed today", "geo:1,2", "Pickup—closed today\n" + link},
		{"Location geo:1,2 at noon", "geo:1,2", "Location at noon\n" + link},
		{"Meet geo:1,2 after lunch", "geo:1,2", "Meet after lunch\n" + link},
		{`User Location "north gate" geo:1,2 at 2026-01-01T12:00:00.000Z`, "geo:1,2", "north gate\n" + link},
		{"Location geo:1,2 at 2026-01-01T12:00:00Z", "geo:1,2", link},
		{"Location geo:1,2", "geo:1,2", link},
		{"Location was shared at geo:1,2", "geo:1,2", link},
		{"geo:1,2", "geo:1,2", link},
		{"Location: Office\nMain Street", "geo:1,2", "Location: Office\nMain Street\n" + link},
		{"Location geo:1,2", "geo:1,2;u=35", link},
		{"Location geo:1,2;u=35", "geo:1,2", link},
		{"Location geo:1,2;floor=3", "geo:1,2;floor=3", link},
		{"Location (geo:1,2)", "geo:1,2", link},
		{"Meet at geo:1,2,3", "geo:1,2", "Meet at geo:1,2,3\n" + link},
		{"Meet at geo:1,23", "geo:1,2", "Meet at geo:1,23\n" + link},
		{"Detour via geo:1,23 then geo:1,2", "geo:1,2", "Detour via geo:1,23 then\n" + link},
		{"Pickup geo:1,2 geo:1,2", "geo:1,2", "Pickup\n" + link},
		{`Location "geo:1,2" geo:1,2 at 2026-01-01T12:00:00Z`, "geo:1,2", link},
		{`Location "Pickup geo:1,2" geo:1,2 at 2026-01-01T12:00:00Z`, "geo:1,2", "Pickup\n" + link},
		{"Location \"North gate\nRing twice\" geo:1,2 at 2026-01-01T12:00:00Z", "geo:1,2", "North gate\nRing twice\n" + link},
		{"North gate\ngeo:1,2\nRing twice", "geo:1,2", "North gate\nRing twice\n" + link},
		{"Meet at geo:1,2, bring ID", "geo:1,2", "Meet at, bring ID\n" + link},
	} {
		text, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, Body: tc.body, GeoURI: tc.uri}, event.Content{}, false)
		if err != nil || text != tc.want {
			t.Errorf("body %q: text = %q, %v, want %q", tc.body, text, err, tc.want)
		}
	}
	for _, tc := range []struct{ key, description, want string }{
		{"m.location", "North gate", "North gate"},
		{"org.matrix.msc3488.location", "South gate", "South gate"},
		{"m.location", "geo:1,2", "Office"},
		{"m.location", " ", "Office"},
		{"m.location", "geo:1,2;u=35", "Office"},
		{"m.location", "North gate (geo:1,2;u=35)", "North gate"},
		{"m.location", "geo:1,23", "geo:1,23"},
	} {
		raw := map[string]any{tc.key: map[string]any{"description": tc.description}}
		text, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, Body: "Office (geo:1,2)", GeoURI: "geo:1,2"}, event.Content{Raw: raw}, false)
		if err != nil || text != tc.want+"\n"+link {
			t.Errorf("%s description %q: text = %q, %v", tc.key, tc.description, text, err)
		}
	}
	if _, err := matrixLocationText(&event.MessageEventContent{MsgType: event.MsgLocation, GeoURI: "geo:999,2"}, event.Content{}, false); err == nil {
		t.Fatal("invalid coordinates accepted")
	}
}

func TestMatrixLocationHandler(t *testing.T) {
	const defaultFormat = "<b>{{ .Sender.DisambiguatedName }}</b> sent a location{{ if .Caption }}: {{ .Caption }}{{ end }}"
	const withMessage = "<b>{{ .Sender.DisambiguatedName }}</b>: {{ .Message }}"
	for _, tc := range []struct{ body, description, format, want string }{
		{"Location geo:1,2", "North gate", "", "North gate"},
		{"Location geo:1,2", "North gate", defaultFormat, "**Alice** sent a location\nNorth gate"},
		{"Location geo:1,2", "A", defaultFormat, "**Alice** sent a location\nA"},
		{"Pickup geo:1,2;closed today", "", "", "Pickup;closed today"},
		{"Pickup at north gate (geo:1,2)", "", defaultFormat, "**Alice** sent a location"},
		{"North gate (geo:1,2)", "North gate", withMessage, "**Alice**: North gate\nNorth gate"},
		{"North gate (geo:1,2)", "", withMessage, "**Alice**: North gate"},
		{`User Location "north gate" geo:1,2 at 2026-01-01T12:00:00Z`, "", withMessage, "**Alice**: north gate"},
	} {
		b := newThreadBridge(t)
		msg := b.matrixReply("$location", nil)
		msg.Content = &event.MessageEventContent{MsgType: event.MsgLocation, GeoURI: "geo:1,2", Body: tc.body}
		msg.ThreadRoot, msg.Event.Content.Parsed = nil, msg.Content
		if tc.description != "" {
			msg.Event.Content.Raw = map[string]any{"m.location": map[string]any{"description": tc.description}}
		}
		if tc.format != "" {
			formatLocationRelay(t, msg, tc.format)
		}
		_, err := b.HandleMatrixMessage(t.Context(), msg)
		if err != nil || len(b.inline.sends) != 1 || b.inline.sends[0].Text != tc.want+"\nhttps://maps.apple.com/?ll=1.000000,2.000000" {
			t.Errorf("body %q: sent %+v, %v, want %q before link", tc.body, b.inline.sends, err, tc.want)
		}
	}
}

func formatLocationRelay(t *testing.T, msg *bridgev2.MatrixMessage, format string) {
	t.Helper()
	var relay bridgeconfig.RelayConfig
	mustNoError(t)(yaml.Unmarshal([]byte("message_formats:\n  m.location: '"+format+"'"), &relay))
	msg.OrigSender = &bridgev2.OrigSender{DisambiguatedName: "Alice"}
	var err error
	msg.Content, err = relay.FormatMessage(msg.Content, msg.OrigSender)
	mustNoError(t)(err)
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
	const richHeading = "Buttons (reply with !inline inline-press &lt;code&gt;):"
	const heading = "Buttons (reply with !inline inline-press <code>):"
	b := newThreadBridge(t)
	data := b.original()
	data.Content.Text = "Deploy?"
	data.Metadata.Actions = []sidecar.MessageActionRecord{
		{Kind: "open_url", Label: "Docs", URL: stringPtr("https://example.org/")},
		{Kind: "copy_text", Label: "inline-press 42/7/11 Deny"},
		{Kind: "callback", ActionID: "yes", Label: "Yes, proceed"},
		{Kind: "callback", ActionID: "no", Label: "Deny"},
	}
	original, err := convertInlineMessage(t.Context(), b.room, &b.matrix.out, data)
	mustNoError(t)(err)
	content := original.Parts[0].Content
	const lines = "\nLink: Docs (https://example.org/)\nOnly in Inline: inline-press 42/7/11 Deny\n[369a2c3d] Yes, proceed\n[abc8cba0] Deny"
	const richLines = `<br>Link: <a href="https://example.org/">Docs</a><br>Only in Inline: inline-press 42/7/11 Deny<br>[369a2c3d] Yes, proceed<br>[abc8cba0] Deny`
	if content.Body != "Deploy?\n\n"+heading+lines ||
		content.FormattedBody != "Deploy?<br><br><em>"+richHeading+richLines+"</em>" {
		t.Fatalf("%+v", content)
	}

	for _, kind := range []event.MessageType{event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile} {
		for _, tc := range []struct{ body, plain, rich string }{
			{"file.bin", "", ""},
			{"Caption", "Caption\n\n", "Caption<br><br>"},
		} {
			content := &event.MessageEventContent{MsgType: kind, URL: "mxc://test/file", Body: tc.body, FileName: "file.bin"}
			converted := &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{Content: content}}}
			appendInlineActionsNotice(converted, b.room, 7, 11, nil, data.Metadata.Actions)
			if content.FileName != "file.bin" || content.Body != tc.plain+heading+lines ||
				content.Format != event.FormatHTML || content.FormattedBody != tc.rich+"<em>"+richHeading+richLines+"</em>" {
				t.Errorf("%s %q: %+v", kind, tc.body, content)
			}
		}
	}

	row := &database.Message{Room: b.room.PortalKey, ID: makeMessageID(7, 11), Metadata: original.Parts[0].DBMetadata}
	data.Metadata.Actions = []sidecar.MessageActionRecord{{Kind: "callback", ActionID: "retry", Label: "Retry"}}
	edit, err := convertInlineMessageEdit(t.Context(), b.room, &b.matrix.out, []*database.Message{row}, data)
	mustNoError(t)(err)
	if len(edit.ModifiedParts) != 1 || edit.ModifiedParts[0].Content.Body != "Deploy?\n\n"+heading+"\n[08689239] Retry" {
		t.Fatalf("unexpected edit: %+v", edit)
	}
}
