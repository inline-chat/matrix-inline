package connector

import (
	"context"
	"errors"
	"fmt"
	"html"
	"net/url"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
	xhtml "golang.org/x/net/html"
	"golang.org/x/net/html/atom"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// Inline's server accepts message text and captions up to 100,000 UTF-16 units
// (MAX_MESSAGE_TEXT_UTF16_UNITS).
const maxInlineTextUTF16Units = 100_000

var errInlineTextTooLong = errors.New("This message is too long for Inline (100,000 characters at most)")

// Native entity offsets count UTF-16 code units, not bytes or Unicode scalars.
// A -1 boundary is the middle of a surrogate pair and must never be sliced.
func utf16Boundaries(text string) []int {
	bounds := []int{0}
	for offset, r := range text {
		if r > 0xffff {
			bounds = append(bounds, -1)
		}
		bounds = append(bounds, offset+utf8.RuneLen(r))
	}
	return bounds
}
func utf16Length(text string) int { return len(utf16Boundaries(text)) - 1 }

func safeEntityURL(value string) string {
	if strings.ContainsAny(value, "\x00\r\n") {
		return ""
	}
	parsed, err := url.Parse(strings.TrimSpace(value))
	if err != nil {
		return ""
	}
	switch strings.ToLower(parsed.Scheme) {
	case "http", "https":
		if parsed.Host == "" || parsed.User != nil {
			return ""
		}
	case "mailto", "tel":
		if parsed.Opaque == "" && parsed.Path == "" {
			return ""
		}
	default:
		return ""
	}
	return parsed.String()
}

type nativeMentionResolver func(int64) id.UserID

func inlineMentionResolver(portal *bridgev2.Portal) nativeMentionResolver {
	return func(userID int64) id.UserID {
		if userID <= 0 || portal == nil || portal.Bridge == nil || portal.Bridge.Matrix == nil {
			return ""
		}
		client := inlineClientForPortal(portal)
		if client == nil || client.UserLogin == nil {
			return ""
		}
		if strconv.FormatInt(userID, 10) == client.AccountID && client.UserLogin.UserMXID != "" {
			// Mentioning the logged-in user pings their real account.
			return client.UserLogin.UserMXID
		}
		if _, known := client.cachedUser(userID); !known {
			return ""
		}
		intent := portal.Bridge.Matrix.GhostIntent(makeUserID(strconv.FormatInt(userID, 10)))
		if intent == nil {
			return ""
		}
		return intent.GetMXID()
	}
}

func (ic *InlineClient) matrixMentionResolver(mxid id.UserID) *int64 {
	if ic.UserLogin == nil || ic.UserLogin.Bridge == nil || ic.UserLogin.Bridge.Matrix == nil {
		return nil
	}
	nativeID, ok := ic.UserLogin.Bridge.Matrix.ParseGhostMXID(mxid)
	if !ok {
		return nil
	}
	userID, err := strconv.ParseInt(string(nativeID), 10, 64)
	if err != nil || userID <= 0 {
		return nil
	}
	if _, known := ic.cachedUser(userID); !known {
		return nil
	}
	return &userID
}

const server = `(?:[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)*|%5B(?:[0-9A-Fa-f.]|%3A)+%5D)(?:(?::|%3A)[0-9]+)?`

// Only group 1, the link itself, is replaced.
var matrixEventLinks = regexp.MustCompile(`(?:^|[\s\p{Z}\p{Ps}\p{Pi}<"'])` +
	`(https://matrix\.to/#/(?:!|%21)[^/?\s<>"]+/(?:\$|%24)(?:[A-Za-z0-9_+=-]|%2F)+(?:(?::|%3A)` + server + `)?` +
	`(?:\?via=` + server + `(?:&via=` + server + `)*)?)`)

var linkEnds = regexp.MustCompile(`^[?.:;,!]*(?:$|[\s\p{Z}\p{Pe}\p{Pf}>"'。、！？，])`)

// Inline detects visible web URLs even over explicit link entities, so a label
// that is itself a link to the same message is rewritten too.
func rewriteLinkLabel(node *xhtml.Node, link string, messageLink func(string) string) {
	for node.FirstChild != nil && node.FirstChild.NextSibling == nil {
		node = node.FirstChild
	}
	if node.Type == xhtml.TextNode && messageLink(node.Data) == link {
		node.Data = link
	}
}

var superscript = map[rune]rune{
	'0': '⁰', '1': '¹', '2': '²', '3': '³', '4': '⁴',
	'5': '⁵', '6': '⁶', '7': '⁷', '8': '⁸', '9': '⁹',
	'+': '⁺', '-': '⁻', '−': '⁻', '=': '⁼', '(': '⁽', ')': '⁾',
	'™': '™', '®': '®', '℠': '℠', '©': '©',
	'⁰': '⁰', '¹': '¹', '²': '²', '³': '³', '⁴': '⁴',
	'⁵': '⁵', '⁶': '⁶', '⁷': '⁷', '⁸': '⁸', '⁹': '⁹',
	'⁺': '⁺', '⁻': '⁻', '⁼': '⁼', '⁽': '⁽', '⁾': '⁾',
	'ª': 'ª', 'º': 'º', '°': '°',
	'ᵃ': 'ᵃ', 'ᵇ': 'ᵇ', 'ᶜ': 'ᶜ', 'ᵈ': 'ᵈ', 'ᵉ': 'ᵉ', 'ᶠ': 'ᶠ', 'ᵍ': 'ᵍ', 'ʰ': 'ʰ', 'ⁱ': 'ⁱ',
	'ʲ': 'ʲ', 'ᵏ': 'ᵏ', 'ˡ': 'ˡ', 'ᵐ': 'ᵐ', 'ⁿ': 'ⁿ', 'ᵒ': 'ᵒ', 'ᵖ': 'ᵖ', '𐞥': '𐞥', 'ʳ': 'ʳ',
	'ˢ': 'ˢ', 'ᵗ': 'ᵗ', 'ᵘ': 'ᵘ', 'ᵛ': 'ᵛ', 'ʷ': 'ʷ', 'ˣ': 'ˣ', 'ʸ': 'ʸ', 'ᶻ': 'ᶻ',
	'ᴬ': 'ᴬ', 'ᴮ': 'ᴮ', 'ꟲ': 'ꟲ', 'ᴰ': 'ᴰ', 'ᴱ': 'ᴱ', 'ꟳ': 'ꟳ', 'ᴳ': 'ᴳ', 'ᴴ': 'ᴴ',
	'ᴵ': 'ᴵ', 'ᴶ': 'ᴶ', 'ᴷ': 'ᴷ', 'ᴸ': 'ᴸ', 'ᴹ': 'ᴹ', 'ᴺ': 'ᴺ', 'ᴼ': 'ᴼ', 'ᴾ': 'ᴾ',
	'ꟴ': 'ꟴ', 'ᴿ': 'ᴿ', '꟱': '꟱', 'ᵀ': 'ᵀ', 'ᵁ': 'ᵁ', 'ⱽ': 'ⱽ', 'ᵂ': 'ᵂ',
}

func superscriptRune(r rune) rune {
	if unicode.IsSpace(r) {
		return r
	}
	return superscript[r]
}

var bareSuperscript = regexp.MustCompile(`^(?:.|\([^()[\]{}]*\)|\[[^()[\]{}]*\]|\{[^()[\]{}]*\})$`)

// Match the last rune already written followed by the suffix.
var plainSuperscript = regexp.MustCompile(`(?is)^(?:.(?:th|tm|sm)|\p{Nd}(?:st|nd|rd|er|re|ère|ème))$`)

// Choose one representation for the whole exponent, even across formatting.
func superscriptPrefix(node *xhtml.Node, before string) (prefix string, raise bool) {
	var text strings.Builder
	raise = true
	for child := range node.Descendants() {
		// The walker renders image labels and nested powers independently.
		if child.DataAtom == atom.Img || child.DataAtom == atom.Sup {
			return "^(", false
		}
		if child.Type == xhtml.TextNode {
			text.WriteString(child.Data)
			if strings.ContainsFunc(child.Data, func(r rune) bool { return superscriptRune(r) == 0 }) {
				raise = false
			}
		}
	}
	if raise {
		return "", true
	}
	value := strings.TrimSpace(text.String())
	last, _ := utf8.DecodeLastRuneInString(before)
	if plainSuperscript.MatchString(string(last) + value) {
		return "", false
	}
	if bareSuperscript.MatchString(value) {
		return "^", false
	}
	return "^(", false
}

// matrixTextToInline walks the Matrix HTML tree directly. Markdown is not an
// intermediate representation, so literal punctuation and nested entities survive.
func matrixTextToInline(content *event.MessageEventContent, caption bool, resolve func(id.UserID) *int64, messageLink func(string) string) (string, []sidecar.MessageEntityRecord, error) {
	entities := make([]sidecar.MessageEntityRecord, 0)
	if content == nil {
		return "", entities, fmt.Errorf("missing Matrix message content")
	}
	text := content.Body
	if caption {
		text = content.GetCaption()
	}
	raiseText := false
	nodes := []*xhtml.Node{{Type: xhtml.TextNode, Data: text}}
	if content.Format == event.FormatHTML && content.FormattedBody != "" && (!caption || text != "") {
		if len(content.FormattedBody) > 1<<20 {
			return "", nil, fmt.Errorf("Matrix formatted message is too large")
		}
		var err error
		nodes, err = xhtml.ParseFragment(strings.NewReader(content.FormattedBody), &xhtml.Node{Type: xhtml.ElementNode, Data: "div", DataAtom: atom.Div})
		if err != nil {
			return "", nil, fmt.Errorf("parse Matrix formatted text: %w", err)
		}
	} else if !utf8.ValidString(text) {
		return "", nil, fmt.Errorf("Inline text must be valid UTF-8")
	}
	var body strings.Builder
	units := int64(0)
	// Keep an initial paragraph inside its cell instead of breaking the row.
	cellStart := int64(-1)
	needsBreak := func() bool {
		return units != cellStart && body.Len() > 0 && !strings.HasSuffix(body.String(), "\n")
	}
	// Wait for rendered content: comments and inline wrappers can hide a break.
	pendingBreak := false
	write := func(value string) int64 {
		if pendingBreak {
			if rest := strings.TrimLeft(value, " \t"); rest != "" {
				if !strings.HasPrefix(rest, "\n") && needsBreak() {
					body.WriteByte('\n')
					units++
				}
				pendingBreak = false
			}
		}
		start := units
		body.WriteString(value)
		units += int64(utf16Length(value))
		return start
	}
	newline := func() {
		if needsBreak() {
			write("\n")
		}
	}
	// Open lists, innermost last: Inline has no list entity, so items get
	// written markers, indented by nesting.
	type openList struct {
		ordered bool
		next    int
	}
	var lists []openList
	markerEnd := -1 // Where the last list marker ended: a collapsible title stays beside it.
	var walk func(*xhtml.Node, int, bool, bool) error
	walk = func(node *xhtml.Node, depth int, inPre, skipLinks bool) error {
		if depth > 128 {
			return fmt.Errorf("Matrix formatted text nesting is too deep")
		}
		if node.Type == xhtml.TextNode {
			if raiseText {
				write(strings.Map(superscriptRune, node.Data))
				return nil
			}
			if node.Parent != nil && !inPre {
				switch node.Parent.Data {
				case "table", "thead", "tbody", "tfoot", "tr", "colgroup":
					// Source indentation between structural elements isn't a cell.
					if strings.TrimSpace(node.Data) == "" {
						return nil
					}
				}
			}
			last := 0
			if !skipLinks && messageLink != nil {
				// inline-client refuses more than 1,024 entities.
				for _, match := range matrixEventLinks.FindAllStringSubmatchIndex(node.Data, max(0, 1024-len(entities))) {
					start, end := match[2], match[3]
					if href := messageLink(node.Data[start:end]); href != "" && linkEnds.MatchString(node.Data[end:]) {
						write(node.Data[last:start])
						offset := write(href)
						entities = append(entities, sidecar.MessageEntityRecord{Kind: "TYPE_TEXT_URL", Offset: offset, Length: units - offset, Value: &href})
						last = end
					}
				}
			}
			write(node.Data[last:])
			return nil
		}
		if node.Type != xhtml.ElementNode {
			return nil
		}
		tag := strings.ToLower(node.Data)
		switch tag {
		case "script", "style", "mx-reply":
			return nil
		}
		customEmoji := false
		for _, a := range node.Attr {
			if a.Key == "data-mx-emoticon" {
				customEmoji = true
			}
			if a.Key == "data-mx-forwarded-notice" {
				// The bridge's own "Forwarded from" line, back in an edit.
				return nil
			}
		}
		switch tag {
		case "br":
			write("\n")
			return nil
		}
		heading := len(tag) == 2 && tag[0] == 'h' && tag[1] >= '1' && tag[1] <= '6'
		deferNestedBreak := tag == "hr" || tag == "details" || tag == "summary"
		block := deferNestedBreak || heading || tag == "table" || tag == "caption" || tag == "tr" || tag == "p" || tag == "div" || tag == "blockquote" || tag == "li" || tag == "pre" || tag == "ul" || tag == "ol"
		if block && (markerEnd < 0 || tag != "details" && tag != "summary" || strings.TrimSpace(body.String()[markerEnd:]) != "") {
			newline()
		}
		attr := func(name string) string {
			for _, a := range node.Attr {
				if a.Key == name {
					return a.Val
				}
			}
			return ""
		}
		switch tag {
		case "hr":
			write("---")
		case "img":
			// Inline has no embedded Matrix images. Keep the visible label
			// as literal text, without resolving the image URL or parsing HTML.
			label := attr("alt")
			if customEmoji && strings.TrimSpace(label) == "" {
				label = attr("title")
				if strings.TrimSpace(label) == "" {
					label = ":unnamed-emoji:"
				}
			}
			write(label)
			return nil
		case "ul", "ol":
			list := openList{ordered: tag == "ol", next: 1}
			if n, err := strconv.Atoi(attr("start")); err == nil && list.ordered {
				list.next = n
			}
			lists = append(lists, list)
			defer func() { lists = lists[:len(lists)-1] }()
		case "li":
			if len(lists) > 0 {
				list := &lists[len(lists)-1]
				write(strings.Repeat("  ", len(lists)-1))
				if list.ordered {
					write(strconv.Itoa(list.next) + ". ")
					list.next++
				} else {
					write("• ")
				}
				markerEnd = body.Len()
			}
		}
		startByte, afterBlock := body.Len(), pendingBreak
		entity := sidecar.MessageEntityRecord{Offset: units}
		if heading {
			entity.Kind = "TYPE_BOLD"
		}
		switch tag {
		case "blockquote":
			entity.Kind = "TYPE_BLOCKQUOTE"
		case "sup":
			prefix, raise := superscriptPrefix(node, body.String())
			if raise {
				raiseText = true
				defer func() { raiseText = false }()
			} else {
				write(prefix)
				if prefix == "^(" {
					defer write(")")
				}
			}
		case "b", "strong":
			entity.Kind = "TYPE_BOLD"
		case "i", "em":
			entity.Kind = "TYPE_ITALIC"
		case "u":
			entity.Kind = "TYPE_UNDERLINE"
		case "s", "del", "strike":
			entity.Kind = "TYPE_STRIKETHROUGH"
		case "code":
			if !inPre {
				entity.Kind = "TYPE_CODE"
			}
		case "pre":
			entity.Kind = "TYPE_PRE"
			if child := node.FirstChild; child != nil && child.Type == xhtml.ElementNode && child.Data == "code" {
				for _, a := range child.Attr {
					if a.Key == "class" {
						for _, cls := range strings.Fields(a.Val) {
							if strings.HasPrefix(cls, "language-") {
								value := strings.TrimPrefix(cls, "language-")
								entity.Value = &value
							}
						}
					}
				}
			}
		case "a":
			href := safeEntityURL(attr("href"))
			if href != "" {
				entity.Kind = "TYPE_TEXT_URL"
				entity.Value = &href
				if !skipLinks && messageLink != nil {
					if link := messageLink(href); link != "" {
						rewriteLinkLabel(node, link, messageLink)
						href = link
					}
				}
				parsed, _ := url.Parse(href)
				if parsed.Host == "matrix.to" && strings.HasPrefix(parsed.Fragment, "/@") && resolve != nil {
					target := strings.SplitN(strings.TrimPrefix(parsed.Fragment, "/"), "?", 2)[0]
					if userID := resolve(id.UserID(target)); userID != nil {
						entity.Kind = "TYPE_MENTION"
						entity.UserID = userID
						entity.Value = nil
					}
				}
			}
		}
		cells := 0
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			previousStart := cellStart
			if tag == "li" && units == entity.Offset && !inPre {
				// Ignore Markdown's indentation until the item produces output.
				if child.Type == xhtml.TextNode && strings.Trim(child.Data, " \t\r\n\f") == "" {
					continue
				}
				if child.DataAtom == atom.P {
					cellStart = units
				}
			}
			if tag == "tr" && child.Type == xhtml.ElementNode && (child.Data == "th" || child.Data == "td") {
				if cells > 0 {
					write("\t")
				}
				cells++
				cellStart, pendingBreak = units, false
			}
			if err := walk(child, depth+1, inPre || tag == "pre", skipLinks || tag == "pre" || tag == "code" || tag == "a"); err != nil {
				return err
			}
			cellStart = previousStart
		}
		// A separator emitted inside an inline wrapper belongs outside its entity.
		if rest := strings.TrimLeft(body.String()[startByte:], " \t"); afterBlock && strings.HasPrefix(rest, "\n") {
			entity.Offset = units - int64(utf16Length(rest)) + 1
		}
		entity.Length = units - entity.Offset
		if entity.Kind != "" && entity.Length > 0 {
			entities = append(entities, entity)
			if len(entities) > 2048 {
				return fmt.Errorf("Matrix formatted text has too many entities")
			}
		}
		if block && tag != "tr" {
			if !deferNestedBreak && depth > 0 && node.NextSibling != nil {
				newline()
			} else {
				pendingBreak = needsBreak()
			}
		}
		if units > maxInlineTextUTF16Units {
			return errInlineTextTooLong
		}
		return nil
	}
	for i, node := range nodes {
		if err := walk(node, 0, false, false); err != nil {
			return "", nil, err
		}
		// ParseFragment detaches its top-level nodes, so a table here
		// has no NextSibling even when more text follows.
		if node.DataAtom == atom.Table && i+1 < len(nodes) {
			newline()
		}
	}
	text = body.String()
	if !utf8.ValidString(text) {
		return "", nil, fmt.Errorf("invalid Inline message text")
	}
	if units > maxInlineTextUTF16Units {
		return "", nil, errInlineTextTooLong
	}
	sort.SliceStable(entities, func(i, j int) bool {
		if entities[i].Offset == entities[j].Offset {
			return entities[i].Length > entities[j].Length
		}
		return entities[i].Offset < entities[j].Offset
	})
	return text, entities, nil
}

type formattedSpan struct {
	start, end  int
	open, close string
	mention     id.UserID
}

func applyInlineEntities(content *event.MessageEventContent, text string, entities []sidecar.MessageEntityRecord, resolve nativeMentionResolver, chatLink func(int64, int64) string) {
	// An explicit empty mention set disables legacy @room/display-name inference.
	content.Mentions = &event.Mentions{}
	if text == "" || !utf8.ValidString(text) || len(text) > 1<<20 || len(entities) > 2048 {
		return
	}
	bounds := utf16Boundaries(text)
	spans := make([]formattedSpan, 0, len(entities))
	points := map[int]bool{0: true, len(text): true}
	for _, entity := range entities {
		if entity.Offset < 0 || entity.Length <= 0 || entity.Offset >= int64(len(bounds)) || entity.Length > int64(len(bounds))-1-entity.Offset {
			continue
		}
		start, end := bounds[int(entity.Offset)], bounds[int(entity.Offset+entity.Length)]
		if start < 0 || end < 0 {
			continue
		}
		span := formattedSpan{start: start, end: end}
		switch entity.Kind {
		case "TYPE_BOLD":
			span.open, span.close = "<strong>", "</strong>"
		case "TYPE_ITALIC":
			span.open, span.close = "<em>", "</em>"
		case "TYPE_UNDERLINE":
			span.open, span.close = "<u>", "</u>"
		case "TYPE_STRIKETHROUGH":
			span.open, span.close = "<del>", "</del>"
		case "TYPE_CODE":
			span.open, span.close = "<code>", "</code>"
		case "TYPE_BLOCKQUOTE":
			span.open, span.close = "<blockquote>", "</blockquote>"
		case "TYPE_PRE":
			span.open, span.close = "<pre><code>", "</code></pre>"
			if entity.Value != nil && *entity.Value != "" {
				span.open = "<pre><code class=\"language-" + html.EscapeString(*entity.Value) + "\">"
			}
		case "TYPE_URL", "TYPE_TEXT_URL", "TYPE_EMAIL", "TYPE_PHONE", "TYPE_PHONE_NUMBER":
			value := text[start:end]
			if entity.Kind == "TYPE_TEXT_URL" {
				if entity.Value == nil {
					continue
				}
				value = *entity.Value
			}
			if entity.Kind == "TYPE_EMAIL" {
				value = "mailto:" + value
			}
			if entity.Kind == "TYPE_PHONE" || entity.Kind == "TYPE_PHONE_NUMBER" {
				value = "tel:" + value
			}
			href := safeEntityURL(value)
			if href == "" && (entity.Kind == "TYPE_URL" || entity.Kind == "TYPE_TEXT_URL") {
				href = inlineMessageLink(value, chatLink)
			}
			if href == "" {
				continue
			}
			span.open, span.close = "<a href=\""+html.EscapeString(href)+"\">", "</a>"
		case "TYPE_MENTION":
			if entity.UserID == nil || resolve == nil {
				continue
			}
			span.mention = resolve(*entity.UserID)
			if span.mention == "" {
				continue
			}
			span.open, span.close = "<a href=\"https://matrix.to/#/"+html.EscapeString(url.PathEscape(string(span.mention)))+"\">", "</a>"
			content.Mentions.Add(span.mention)
		case "TYPE_THREAD":
			// A link to another Inline chat goes to its room when it is bridged.
			if entity.ChatID == nil || chatLink == nil {
				continue
			}
			href := chatLink(*entity.ChatID, 0)
			if href == "" {
				continue
			}
			span.open, span.close = "<a href=\""+html.EscapeString(href)+"\">", "</a>"
		default:
			continue
		}
		spans = append(spans, span)
		points[start] = true
		points[end] = true
	}
	if len(spans) == 0 {
		return
	}
	sort.SliceStable(spans, func(i, j int) bool {
		if spans[i].start == spans[j].start {
			if spans[i].end == spans[j].end {
				return spans[i].open < spans[j].open
			}
			return spans[i].end > spans[j].end
		}
		return spans[i].start < spans[j].start
	})
	positions := make([]int, 0, len(points))
	for point := range points {
		positions = append(positions, point)
	}
	sort.Ints(positions)
	var output strings.Builder
	// Keep the common nesting prefix. Only crossing spans need to close and
	// reopen, keeping normal nested formatting compact and linear in text size.
	previous := make([]int, 0)
	for i := 0; i < len(positions)-1; i++ {
		start, end := positions[i], positions[i+1]
		active := make([]int, 0)
		link := false
		for index, span := range spans {
			if span.start <= start && span.end >= end {
				if span.close == "</a>" {
					if link {
						continue
					}
					link = true
				}
				active = append(active, index)
			}
		}
		common := 0
		for common < len(previous) && common < len(active) && previous[common] == active[common] {
			common++
		}
		for j := len(previous) - 1; j >= common; j-- {
			output.WriteString(spans[previous[j]].close)
		}
		for j := common; j < len(active); j++ {
			output.WriteString(spans[active[j]].open)
		}
		output.WriteString(strings.ReplaceAll(html.EscapeString(text[start:end]), "\n", "<br>"))
		if output.Len() > 1<<20 {
			content.Mentions = &event.Mentions{}
			return
		}
		previous = active
	}
	for j := len(previous) - 1; j >= 0; j-- {
		output.WriteString(spans[previous[j]].close)
	}

	content.Format = event.FormatHTML
	content.FormattedBody = output.String()
}

func applyInlineRecordEntities(ctx context.Context, portal *bridgev2.Portal, converted *bridgev2.ConvertedMessage, data sidecar.MessageRecord) {
	if converted == nil {
		return
	}
	for _, part := range converted.Parts {
		if part == nil || part.Content == nil {
			continue
		}
		text := data.Content.Text
		if data.Content.Type == "media" {
			if part.Content.URL == "" && part.Content.File == nil {
				part.Content.Mentions = &event.Mentions{}
				continue
			}
			text = ""
			if data.Content.Caption != nil {
				text = *data.Content.Caption
			}
		}
		applyInlineEntities(part.Content, text, data.Metadata.Entities, inlineMentionResolver(portal), chatLinkResolver(ctx, portal))
		addViewerMention(portal, part.Content, data)
	}
}

// Matrix rejects events over 64 KiB, and Inline allows far longer text. An
// edit carries its text twice (the fallback and m.new_content), so one budget
// that fits twice keeps both new messages and edits deliverable.
const maxMatrixTextBytes = 28_000

const matrixTextCutOffNotice = "\n\n… (message cut off, open Inline to read the rest)"

// fitInlineTextForMatrix keeps converted text under maxMatrixTextBytes. It
// drops the formatted body first and cuts the plain body only when that alone
// is still too long.
func fitInlineTextForMatrix(converted *bridgev2.ConvertedMessage) {
	if converted == nil {
		return
	}
	for _, part := range converted.Parts {
		if part != nil && part.Content != nil {
			fitMatrixContentText(part.Content)
		}
	}
}

func fitMatrixContentText(content *event.MessageEventContent) bool {
	if jsonStringLen(content.Body)+jsonStringLen(content.FormattedBody) <= maxMatrixTextBytes {
		return false
	}
	content.Format = ""
	content.FormattedBody = ""
	if jsonStringLen(content.Body) <= maxMatrixTextBytes {
		return true
	}
	budget := maxMatrixTextBytes - jsonStringLen(matrixTextCutOffNotice)
	used, cut := 0, 0
	for offset, r := range content.Body {
		size := jsonRuneLen(r, utf8.RuneLen(r))
		if used+size > budget {
			break
		}
		used += size
		cut = offset + utf8.RuneLen(r)
	}
	lastLine := strings.LastIndexByte(content.Body[:cut], '\n') + 1
	if line := content.Body[lastLine:]; len(line) > 10 && line[0] == '[' && line[9:11] == "] " && validButtonCode(line[1:9]) {
		cut = lastLine
	}
	content.Body = strings.TrimRightFunc(content.Body[:cut], func(r rune) bool { return r == ' ' || r == '\n' || r == '\t' }) + matrixTextCutOffNotice
	return true
}

// jsonStringLen approximates the encoded size of s inside a JSON event, using
// encoding/json's escaping (including its HTML escapes).
func jsonStringLen(s string) int {
	total := 0
	for _, r := range s {
		total += jsonRuneLen(r, utf8.RuneLen(r))
	}
	return total
}

func jsonRuneLen(r rune, size int) int {
	switch {
	case r == '"' || r == '\\' || r == '\n' || r == '\r' || r == '\t':
		return 2
	case r < 0x20, r == '<', r == '>', r == '&', r == ' ', r == ' ', r == utf8.RuneError:
		return 6
	case size < 1:
		return 6
	default:
		return size
	}
}
