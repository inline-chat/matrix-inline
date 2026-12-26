package connector

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"maunium.net/go/mautrix/bridgev2/commands"
	"maunium.net/go/mautrix/id"

	"github.com/inline-chat/matrix-inline/pkg/sidecar"
)

var commandInlinePress = &commands.FullHandler{
	Func: fnInlinePress, Name: "inline-press", Aliases: []string{"ipress"}, RequiresLogin: true,
	Help: commands.HelpMeta{Section: commands.HelpSectionMisc, Description: "Reply to an Inline bot message with a button code or use its message link in your private management room", Args: "[<message link>] <code>"},
}

// Keep in sync with button_code in the adapter. The selector identifies
// one version of a button without exposing account IDs or callback payloads.
func buttonCode(chatID, messageID int64, revision *int64, action sidecar.MessageActionRecord) string {
	var rev int64
	if revision != nil {
		rev = *revision
	}
	sum := sha256.Sum256(fmt.Appendf(nil, "%d/%d/%d/%s/%s", chatID, messageID, rev, action.ActionID, action.Label))
	return hex.EncodeToString(sum[:4])
}

func validButtonCode(value string) bool {
	if len(value) != 8 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// Commands do not go through the ordinary Matrix message deduplication
// path. Suppress redeliveries of the same event, even after a timeout.
func (ic *InlineClient) claimButtonPress(evt id.EventID) bool {
	ic.mu.Lock()
	defer ic.mu.Unlock()
	if evt == "" || slices.Contains(ic.recentPresses, evt) {
		return false
	}
	const limit = 128
	if len(ic.recentPresses) == limit {
		ic.recentPresses = ic.recentPresses[1:]
	}
	ic.recentPresses = append(ic.recentPresses, evt)
	return true
}

func fnInlinePress(ce *commands.Event) {
	target := resolveCommandTarget(ce, "Reply to the bot message with `$cmdprefix inline-press <code>`.", "Usage: `$cmdprefix inline-press <message link> <code>`.",
		func(args []string) bool { return len(args) == 1 && validButtonCode(args[0]) })
	if target == nil || !target.client.claimButtonPress(ce.EventID) {
		return
	}
	result, err := target.client.Sidecar.PressButton(ce.Ctx, sidecar.PressButtonRequest{ChatID: target.chatID, MessageID: target.messageID, Code: strings.ToLower(target.args[0])})
	if err != nil {
		target.reply(ce, inlineMutationError(actionPress, err).Message)
		return
	}
	label := strings.Join(strings.Fields(result.Label), " ")
	if result.RequiresConfirmation {
		target.reply(ce, fmt.Sprintf("“%s” requires confirmation or is destructive. Open Inline to use it.", label))
		return
	}
	target.reply(ce, fmt.Sprintf("Sent “%s” to the bot. Check Inline for its response.", label))
}
