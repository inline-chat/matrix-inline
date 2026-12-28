package connector

import (
	"reflect"
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

func TestMatrixListParagraphsStayWithMarkers(t *testing.T) {
	for html, want := range map[string]string{
		`<ol><li><p>Pack</p></li><li><p>Ship</p></li></ol>`:                              "1. Pack\n2. Ship",
		`<ol><li><p><code> x </code></p></li></ol>`:                                      "1.  x ",
		"<ol>\n<li>\n<!-- note -->\n<p>Pack</p>\n</li>\n<li>\n<p>Ship</p>\n</li>\n</ol>": "\n1. Pack\n\n\n2. Ship\n\n\n",
		"<ul>\n<li>\n<p>Pack</p>\n</li>\n<li>\n<p>Ship</p>\n</li>\n</ul>":                "\n• Pack\n\n\n• Ship\n\n\n",
		`<ol><li></li><li><p>Pack</p><p>Use tape.</p></li></ol>`:                         "1. \n2. Pack\nUse tape.",
		`<ol><li><ul><li><p>deep</p></li></ul></li></ol>`:                                "1. \n  • deep",
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML, FormattedBody: html}
		text, _, err := matrixTextToInline(content, false, nil, nil)
		if err != nil || text != want {
			t.Errorf("%s => %q (want %q), err=%v", html, text, want, err)
		}
	}
}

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

func TestMatrixTextAfterBlockStartsOnNewLine(t *testing.T) {
	for html, want := range map[string]string{
		`<p>Paid: $10</p>25 orders pending.`:            "Paid: $10\n25 orders pending.",
		`<del><p>Paid: $10</p></del>25`:                 "Paid: $10\n25",
		`<ol><li>Paid: $10</li></ol>25 orders pending.`: "1. Paid: $10\n25 orders pending.",
		`<ul><li>one</li></ul>two`:                      "• one\ntwo",
		`<blockquote>Approved</blockquote>No, hold it.`: "Approved\nNo, hold it.",
		`<h2>Plan</h2>Details`:                          "Plan\nDetails",
		`<pre><code>run</code></pre>Done`:               "run\nDone",
		"<p>one</p>\ntwo":                               "one\ntwo",
		`<p>one</p> <p>two</p>`:                         "one \ntwo",
		"<ul><li>one</li></ul>\t<p>two</p>":             "• one\t\ntwo",
		"<p>one</p>  \n<p>two</p>":                      "one  \ntwo",
		`<p>one</p> `:                                   "one ",
		`<p>one</p><!--note--><br>two`:                  "one\ntwo",
		"<p>one</p><span>\ntwo</span>":                  "one\ntwo",
		`<p>one</p><br><br>two`:                         "one\n\ntwo",
		`<p>one</p><br>two`:                             "one\ntwo",
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML, FormattedBody: html}
		text, _, err := matrixTextToInline(content, false, nil, nil)
		if err != nil || text != want {
			t.Errorf("%s => %q (want %q), err=%v", html, text, want, err)
		}
	}
}

func TestMatrixHorizontalRulesAndDetails(t *testing.T) {
	for _, tc := range []struct {
		html, want string
		entities   []sidecar.MessageEntityRecord
	}{
		{"Batch 41<hr>23 units left", "Batch 41\n---\n23 units left", nil},
		{"<hr>", "---", nil},
		{"Batch 41<hr>", "Batch 41\n---", nil},
		{"<p>a</p>\n<hr>\n<p>b</p>", "a\n---\nb", nil},
		{"See<details><summary>Batch 41</summary>23 units left</details>Done", "See\nBatch 41\n23 units left\nDone", nil},
		{"<ul><li><details><summary>Batch 41</summary>23 left</details></li><li>Other</li></ul>", "• Batch 41\n23 left\n• Other", nil},
		{"<ul><li><details><ul><li>x</li></ul></details></li></ul>", "• \n  • x", nil},
		{"<ul><li><details><summary></summary><ul><li>x</li></ul></details></li></ul>", "• \n  • x", nil},
		{"<ul><li><details><summary><span></span></summary><ul><li>x</li></ul></details></li></ul>", "• \n  • x", nil},
		{"<ul><li>&nbsp;<details><summary>T</summary>B</details></li><li>C</li></ul>", "• \u00a0T\nB\n• C", nil},
		{"<ul><li><details>\n<summary>T</summary>B</details></li></ul>", "• \nT\nB", nil},
		{"<ul><li><details></details></li><li>Other</li></ul>", "• \n• Other", nil},
		{"<details>\n<summary>T</summary>\ntext\n</details>\nDone", "\nT\ntext\n\nDone", nil},
		{"<b>😀<hr>23</b><hr><i>left</i>", "😀\n---\n23\n---\nleft", []sidecar.MessageEntityRecord{
			{Kind: "TYPE_BOLD", Offset: 0, Length: 9},
			{Kind: "TYPE_ITALIC", Offset: 14, Length: 4},
		}},
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML, FormattedBody: tc.html}
		text, entities, err := matrixTextToInline(content, false, nil, nil)
		if err != nil || text != tc.want || !slices.Equal(entities, tc.entities) {
			t.Errorf("%s => %q (want %q), entities = %+v, err=%v", tc.html, text, tc.want, entities, err)
		}
	}
}

func TestMatrixEntityAfterBlock(t *testing.T) {
	for html, kind := range map[string]string{
		"<strong>two</strong>":                        "TYPE_BOLD",
		"<strong><br>two</strong>":                    "TYPE_BOLD",
		"https://matrix.to/#/!room:example.org/$root": "TYPE_TEXT_URL",
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML,
			FormattedBody: "<p>😀</p>" + html}
		text, entities, err := matrixTextToInline(content, false, nil, func(string) string { return "two" })
		if err != nil || text != "😀\ntwo" || len(entities) != 1 ||
			entities[0].Kind != kind || entities[0].Offset != 3 || entities[0].Length != 3 {
			t.Errorf("%s => %q, entities = %+v, err=%v", content.FormattedBody, text, entities, err)
		}
	}
	href := "https://example.org"
	bold := sidecar.MessageEntityRecord{Kind: "TYPE_BOLD", Offset: 4, Length: 3}
	for _, tc := range []struct {
		block, want string
		entities    []sidecar.MessageEntityRecord
	}{
		{"<p>😀</p>", "😀 \ntwo", []sidecar.MessageEntityRecord{
			bold, {Kind: "TYPE_TEXT_URL", Offset: 4, Length: 3, Value: &href},
		}},
		{"<table><tr><td>😀</td></tr></table>", "😀\n two", []sidecar.MessageEntityRecord{
			{Kind: "TYPE_TEXT_URL", Offset: 3, Length: 4, Value: &href}, bold,
		}},
	} {
		content := &event.MessageEventContent{MsgType: event.MsgText, Format: event.FormatHTML,
			FormattedBody: tc.block + `<a href="https://example.org"> <b>two</b></a>`}
		text, entities, err := matrixTextToInline(content, false, nil, nil)
		if err != nil || text != tc.want || !reflect.DeepEqual(entities, tc.entities) {
			t.Errorf("%s => %q, entities = %+v, err=%v", content.FormattedBody, text, entities, err)
		}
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
	for _, geo := range []string{"geo:91,0", "geo:0,181", "geo:NaN,2", "geo:1,Inf"} {
		if text, err := matrixLocationText(&event.MessageEventContent{GeoURI: geo}, event.Content{}, false); err == nil {
			t.Errorf("%s became %q", geo, text)
		}
	}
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
	card := "BEGIN:VCARD\r\nVERSION:2.1\r\nN:Lovelace;Ada;;;\r\n" +
		"FN:Ada\ufeff\r\n  Lovelace\r\nitem1.TEL;TYPE=CELL:+1 555 0100\r\nEMAIL:ada@example.com\r\n" +
		"NOTE;ENCODING=QUOTED-PRINTABLE:Log: BEGIN:VCARD END:VCARDTEL:+15550102=0A=\r\n" +
		"BEGIN:VCARD\r\nEND:VCARD\r\n"
	if got := vCardCaption([]byte(card)); got != "Contact: Ada\ufeff Lovelace\nPhone: +1 555 0100\nEmail: ada@example.com" {
		t.Fatalf("caption = %q", got)
	}
	if !isMatrixVCard(&event.MessageEventContent{MsgType: event.MsgFile, Body: "ada.vcf"}) {
		t.Fatal(".vcf file not recognized")
	}
}

func TestVCardCaptionDoesNotMixContacts(t *testing.T) {
	cards := "BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Ada Example\r\nEMAIL:ada@example.org\r\nEND:VCARD\r\n" +
		"BEGIN:VCARD\r\nVERSION:3.0\r\nFN:Zoe Example\r\nTEL:+15550102\r\nEMAIL:zoe@example.org\r\nEND:VCARD\r\n"
	for _, tc := range []struct {
		name string
		file string
	}{
		{"missing VERSION", strings.Replace(cards, "VERSION:3.0\r\nFN:Zoe", "FN:Zoe", 1)},
		{"byte order mark", "\ufeff" + cards},
		{"cut-off Zoe", strings.TrimSuffix(cards, "END:VCARD\r\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := vCardCaption([]byte(tc.file)); got != "2 contacts" {
				t.Fatalf("caption = %q", got)
			}
		})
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

	data.Content.Text = strings.Repeat("计划&", 5_000)
	edit, err = convertInlineMessageEdit(t.Context(), b.room, &b.matrix.out, []*database.Message{row}, data)
	mustNoError(t)(err)
	body := edit.ModifiedParts[0].Content.Body
	if !strings.HasSuffix(body, matrixTextCutOffNotice+"\n\n"+heading+"\n[08689239] Retry") ||
		len(mustConnectorJSON(t, body)) > maxMatrixTextBytes+2 {
		t.Fatal("long edit must fit Matrix and keep the complete Retry line")
	}
}
