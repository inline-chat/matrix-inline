package connector

import (
	"errors"
	"fmt"
	"html"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/util/variationselector"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

// normalizeReaction uses the fully-qualified emoji form Inline's own clients
// send, so the same emoji from either side is one reaction.
func normalizeReaction(reaction string) string {
	return variationselector.FullyQualify(strings.TrimSpace(reaction))
}

// matrixLocationText turns an m.location event into a description and an
// Apple Maps link, which opens in Maps on Apple devices and on the web
// elsewhere.
func matrixLocationText(content *event.MessageEventContent, source event.Content, relayed bool) (string, error) {
	geo := strings.TrimPrefix(strings.TrimSpace(content.GeoURI), "geo:")
	coordinates, _, _ := strings.Cut(geo, ";")
	coords := strings.Split(coordinates, ",")
	if len(coords) < 2 {
		return "", errors.New("This location has no coordinates")
	}
	lat, latErr := strconv.ParseFloat(strings.TrimSpace(coords[0]), 64)
	lon, lonErr := strconv.ParseFloat(strings.TrimSpace(coords[1]), 64)
	if latErr != nil || lonErr != nil || lat < -90 || lat > 90 || lon < -180 || lon > 180 {
		return "", errors.New("This location has invalid coordinates")
	}
	text := fmt.Sprintf("https://maps.apple.com/?ll=%.6f,%.6f", lat, lon)
	uri := "geo:" + coordinates
	body, relayLine := content.Body, ""
	if relayed {
		original := source.AsMessage().Body
		relayLine = strings.TrimSpace(strings.ReplaceAll(body, original, locationBodyDescription(original, uri)))
		body = ""
	}
	if desc := locationDescription(source.Raw, body, uri); desc != "" {
		text = desc + "\n" + text
	}
	if relayLine != "" {
		text = relayLine + "\n" + text
	}
	return text, nil
}

func locationDescription(raw map[string]any, body, uri string) string {
	for _, key := range []string{"m.location", "org.matrix.msc3488.location"} {
		location, _ := raw[key].(map[string]any)
		description, _ := location["description"].(string)
		if desc := locationBodyDescription(description, uri); desc != "" {
			return desc
		}
	}
	return locationBodyDescription(body, uri)
}

// Match complete coordinates and parameters without swallowing adjacent prose.
const geoToken = `\bgeo:-?\d+(?:\.\d+)?(?:,-?\d+(?:\.\d+)?){1,2}(?:;[A-Za-z0-9-]+=[\w%+-]+(?:\.[\w%+-]+)*)*`
const locationToken = `(?:\(` + geoToken + `\)|` + geoToken + `)`

var locationURI = regexp.MustCompile(`(?m)^[ \t]*` + locationToken + `[ \t]*(?:\r?\n)?|[ \t]*` + locationToken)

// The Matrix JS SDK wraps the description in quotes and adds a timestamp.
var locationStandardBody = regexp.MustCompile(`^(?:(?:User )?Location(?: "((?s:.*))")?|Location was shared at)\s+(` + locationToken + `)(?: at (\S+))?$`)

func locationBodyDescription(body, uri string) string {
	matches := func(token string) bool {
		coordinates, _, _ := strings.Cut(strings.Trim(token, " \t\r\n()"), ";")
		return coordinates == uri
	}
	body = strings.TrimSpace(body)
	if m := locationStandardBody.FindStringSubmatch(body); m != nil && matches(m[2]) {
		if _, err := time.Parse(time.RFC3339, m[3]); m[3] == "" || err == nil {
			body = m[1]
		}
	}
	body = locationURI.ReplaceAllStringFunc(body, func(token string) string {
		if matches(token) {
			return ""
		}
		return token
	})
	return strings.TrimSpace(body)
}

func isMatrixVCard(content *event.MessageEventContent) bool {
	if content == nil || content.MsgType != event.MsgFile {
		return false
	}
	if content.Info != nil {
		switch strings.ToLower(strings.TrimSpace(strings.SplitN(content.Info.MimeType, ";", 2)[0])) {
		case "text/vcard", "text/x-vcard", "text/directory":
			return true
		}
	}
	return strings.HasSuffix(strings.ToLower(content.GetFileName()), ".vcf")
}

// vCardCaption summarizes a contact card as a few readable lines: the name,
// phone numbers and email addresses. Other fields stay in the attached file.
// A file with several contacts gets only their count.
func vCardCaption(data []byte) string {
	text := strings.ReplaceAll(string(data), "\r\n", "\n")
	// Folded lines continue with a leading space or tab.
	text = strings.NewReplacer("\n ", "", "\n\t", "", "=\nBEGIN:", "=BEGIN:").Replace(text)
	var name string
	var cards int
	var phones, emails []string
	for _, line := range strings.Split(text, "\n") {
		key, value, ok := strings.Cut(strings.TrimPrefix(line, "\ufeff"), ":")
		if !ok {
			continue
		}
		key = strings.ToUpper(strings.SplitN(key, ";", 2)[0])
		if dot := strings.LastIndexByte(key, '.'); dot >= 0 {
			key = key[dot+1:] // grouped property, e.g. item1.TEL
		}
		value = strings.TrimSpace(strings.NewReplacer(`\n`, " ", `\N`, " ", `\,`, ",", `\;`, ";", `\\`, `\`).Replace(value))
		if value == "" || key == "BEGIN" && !strings.EqualFold(value, "VCARD") {
			continue
		}
		switch key {
		case "BEGIN": // each contact starts with BEGIN:VCARD
			cards++
		case "FN":
			if name == "" {
				name = value
			}
		case "TEL":
			if len(phones) < 5 {
				phones = append(phones, strings.TrimPrefix(value, "tel:"))
			}
		case "EMAIL":
			if len(emails) < 5 {
				emails = append(emails, value)
			}
		}
	}
	if cards > 1 {
		return fmt.Sprintf("%d contacts", cards)
	}
	lines := []string{"Contact: " + name}
	if name == "" {
		lines[0] = "Contact card"
	}
	for _, phone := range phones {
		lines = append(lines, "Phone: "+phone)
	}
	for _, email := range emails {
		lines = append(lines, "Email: "+email)
	}
	caption := strings.Join(lines, "\n")
	if utf16Length(caption) > 2000 {
		return "Contact card"
	}
	return caption
}

// appendInlineActionsNotice lists a bot message's buttons and explains how
// to press callbacks. Buttons that open a web page become links.
func appendInlineActionsNotice(converted *bridgev2.ConvertedMessage, portal *bridgev2.Portal, chatID, messageID int64, revision *int64, actions []sidecar.MessageActionRecord) string {
	if converted == nil || len(converted.Parts) == 0 || converted.Parts[0].Content == nil {
		return ""
	}
	plain := make([]string, 0, len(actions))
	compact := make([]string, 0, len(actions))
	rich := make([]string, 0, len(actions))
	callback := slices.ContainsFunc(actions, func(a sidecar.MessageActionRecord) bool {
		return a.Kind == "callback" && a.ActionID != "" && strings.TrimSpace(a.Label) != ""
	})
	linkPrefix := ""
	if callback {
		linkPrefix = "Link: "
	}
	pressable, linked := false, false
	for _, action := range actions {
		label := strings.Join(strings.Fields(action.Label), " ")
		if label == "" {
			continue
		}
		href := ""
		if action.Kind == "callback" && action.ActionID != "" {
			label = fmt.Sprintf("[%s] %s", buttonCode(chatID, messageID, revision, action), label)
		} else if action.URL != nil {
			if href = safeEntityURL(*action.URL); !strings.HasPrefix(href, "http") {
				href = ""
			}
		}
		if href == "" {
			if callback && (action.Kind != "callback" || action.ActionID == "") {
				label = "Only in Inline: " + label
			}
			pressable = true
			plain = append(plain, label)
			compact = append(compact, label)
			rich = append(rich, html.EscapeString(label))
			continue
		}
		linked = true
		plain = append(plain, linkPrefix+label+" ("+href+")")
		compact = append(compact, "Only in Inline: "+label)
		rich = append(rich, linkPrefix+`<a href="`+html.EscapeString(href)+`">`+html.EscapeString(label)+`</a>`)
	}
	content := converted.Parts[0].Content
	if len(plain) == 0 {
		return ""
	}
	switch content.MsgType {
	case event.MsgText, event.MsgNotice, event.MsgImage, event.MsgVideo, event.MsgAudio, event.MsgFile:
	default:
		return ""
	}
	if (content.URL != "" || content.File != nil) && content.Body == content.FileName {
		content.Body, content.Format, content.FormattedBody = "", "", ""
	}
	prefix, suffix := "Links: ", ""
	sep := ", "
	if callback {
		cmd := defaultCommandPrefix
		if portal != nil && portal.Bridge != nil && portal.Bridge.Config != nil && portal.Bridge.Config.CommandPrefix != "" {
			cmd = portal.Bridge.Config.CommandPrefix
		}
		prefix = "Buttons (reply with " + cmd + " inline-press <code>):\n"
		sep = "\n"
	} else if pressable {
		prefix, suffix = "Buttons: ", ". Open Inline to use them."
	}
	if content.Format != event.FormatHTML && linked {
		content.Format = event.FormatHTML
		content.FormattedBody = strings.ReplaceAll(html.EscapeString(content.Body), "\n", "<br>")
	}
	if content.Format == event.FormatHTML {
		notice := html.EscapeString(prefix) + strings.Join(rich, sep) + html.EscapeString(suffix)
		if content.FormattedBody != "" {
			content.FormattedBody += "<br><br>"
		}
		content.FormattedBody += "<em>" + strings.ReplaceAll(notice, "\n", "<br>") + "</em>"
	}
	if content.Body != "" {
		prefix = "\n\n" + prefix
	}
	notice := prefix + strings.Join(plain, sep) + suffix
	for i := len(plain) - 1; i >= 0 && jsonStringLen(notice) > maxMatrixTextBytes-jsonStringLen(matrixTextCutOffNotice) && jsonStringLen(content.Body+notice) > maxMatrixTextBytes; i-- {
		plain[i] = compact[i]
		notice = prefix + strings.Join(plain, sep) + suffix
	}
	content.Body += notice
	return notice
}
