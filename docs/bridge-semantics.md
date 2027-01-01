# Bridge semantics and upgrade notes

## Upgrading

Upgrade the **Go bridge and Rust adapter together** to protocol **8**. Release
0.3.1 uses 6.
Use the [pinned Inline client revision](../.github/workflows/ci.yml). The local
adapter accepts `X-Inline-Protocol-Version: 8` on bare `/rpc/*` requests and
checks the versioned envelope on `/rpc`. Use `/health` to check the process.
`/status` and account RPCs need the login namespace. Use the
[account probe](smoke-test.md#local-checks) to supply it privately.
The paired update adds thread and chat lookups, pins,
acks, bot button presses, history clears and a typed child-thread refusal.

Back up both databases before upgrading. Native client structure and directory
state use additive SQLite changes; preserve the backup if rolling back binaries.
The bridge retains existing Matrix room IDs and message mappings.

For local validation without Docker, use `SKIP_DOCKER_CHECKS=1 scripts/check.sh`.
This explicitly skips Compose validation; container validation remains a separate
check. Do not interpret the skipped check as a tested container build.

## Conversations and workspace navigation

New channels are ordinary Matrix rooms; direct messages remain DMs. Unknown
legacy source structure is refreshed before assigning a type. A child
conversation that isn't a [reply thread](#reply-threads) keeps a separate room
and its own history and audience. Its topic
can show parent context and a backlink when the parent is accessible and already
mapped for that login. Private child details are never written into the parent.
If Inline confirms that the parent is inaccessible, the bridge removes its
link even on an existing hidden room. A temporary failure preserves the link.
This cleanup does not invite the user back. Hidden dialogs remain excluded
by default.

User-authored Matrix topics are preserved. An [auto-delete](#auto-delete)
change in these rooms appears in a separate notice. Pending child context and
workspace links retry in bounded passes even when the room is idle. If Matrix
refuses to add a chat to a workspace Space or remove it, the bridge saves the
pending change and continues processing live events. The link may be missing
or stale until a retry succeeds, even across restarts. If the bridge cannot
verify Inline chat access, it logs a warning and keeps the add pending.
Pending adds wait for a bounded retry pass, which checks access again.
When a chat moves, the bridge can link it in the new Space while removal from
the old Space is pending. If the same room returns to the old Space before
removal succeeds, the bridge cancels that removal and checks access again.

Workspace Spaces are scoped to the source account. Confirmed workspace
removal schedules navigation cleanup. A temporary refresh failure retains
known navigation. Neither cached membership nor a Matrix Space grants source
permissions or causes independently accessible chat history to be deleted.

Workspace detail refreshes rotate through at most eight workspaces per pass
within a ten-second budget. Partial successes are retained, and an incomplete
pass does not erase previously proven membership. Larger accounts may need
multiple passes before every workspace has current detail.

If an Inline chat's icon is 🚀, renaming its Matrix room from "🚀 Launch" to
"🌲 Launch" changes the icon to 🌲 and keeps the title "Launch". The icon changes
only when the new name replaces that icon at the start of the old name with a
different emoji followed by text.

Resyncs and participant refreshes respect a Matrix leave. Ordinary bridged
chats can invite you again on a new message. For an explicitly opened hidden
reply room under `exclude`, leaving stops that room's exception.

In a workspace chat, only workspace admins and owners can delete other people's
messages, so only they get the Matrix power level to redact others. Roles are
read from Inline when the room's members are synced and again after a workspace
member changes. If they can't be read, the room keeps its power levels and
Inline still enforces the rule.

The bridge records each new grant before raising a Matrix power level. If
storage fails, it skips the promotion and still applies confirmed demotions.
On demotion, the bridge restores the previous Matrix level (or the
room default) for each user or ghost it promoted to 50. It leaves pre-existing
grants and changes to other levels alone. This includes separate reply rooms
and existing hidden rooms. An incomplete list or unknown role cannot confirm
a demotion. A room admin must review grants made before this upgrade, when the
bridge didn't record who it promoted.

In group chats, logged-in users get one Matrix power level above the room
default (normally 1), enough to rename the room and remove ordinary members. A
login set by hand to any level below the room default stays there. Existing
rooms get this at their next sync, hidden ones once bridged again or when a
workspace role changes. Syncs also reset hand-set levels for renaming and
removing. A room keeps its levels if that one would also allow bans, other room
settings, deleting other people's messages, or posting or inviting that an admin
had limited. It also keeps them if someone else has a level in between, as they
would gain the same rights. Workspace admins and owners listed as participants
are at 50, so remove them in Inline. If Inline refuses a change, the bridge
restores the name or the removed person at once.

Existing rooms previously classified as group DMs require an explicit repair:

```text
inline-repair-room 123
inline-repair-room 123 apply
```

The first command previews. Apply updates bridge room classification in place and
saves the previous classification in bridge metadata. It preserves room/message
IDs, user topics and notification preferences. Run repairs without concurrent
administrators editing room presentation; Matrix state writes do not provide an
atomic compare-and-swap against those edits.

## Reply threads

An Inline reply thread shows up as a Matrix thread under its original message,
whether or not the account follows it in Inline. A reply in a Matrix thread goes
to the Inline thread on that message, which is created if there isn't one. As in
Inline's own apps, replying follows the thread. Reading one doesn't follow it,
and reading a thread the account never opened changes nothing in Inline.

- A thread that already had its own room keeps it. Reply in that room. Sending under the
  original message fails without disclosing the other room’s name.
- A thread inside a thread, a subthread that isn't about one message, and a
  followed thread whose original message or parent chat isn't available keep a
  room of their own. A thread the account never opened gets no room unless
  explicitly opened with `inline-open-replies`.
- If a deletion or Inline history clear removes the original message but keeps
  the thread, new replies go to a room of its own, unless it's hidden or was
  never opened and hidden chats are excluded. Replies already in Matrix stay put
  and aren't posted again. Clearing or deleting the thread later removes them
  there too. Losing access to a thread does not authorize redacting its
  replies from the shared parent timeline.
- If Matrix refuses a thread's original message, the thread can't appear under
  it. A thread never opened in Inline then isn't shown when hidden chats are
  excluded, even replies from other people.
- If Matrix has refused every reply in a thread and there are more than about
  50, another person's reply there can arrive late. With several hundred, it
  may not arrive while refused replies keep coming.
- A quiet thread loads once its original message is in Matrix. The bridge looks
  for these during paginated dialog scans. Large accounts may need several passes.
- In a new room, a thread starts with its first replies, up to
  `backfill.threads.max_initial_messages` (50 by default). The rest follow in
  order, except around a restart.
- Old replies can notify when they arrive, on Beeper too.
- A quote from outside the thread fails with a status. So does a thread reply
  if neither its original message nor the thread message it follows is bridged.
- Matrix can't show who is typing in one thread, so typing there isn't bridged
  from Inline.
- Main and thread reads stay separate in both directions. A public Matrix
  receipt for a reply can advance only the corresponding Inline thread. If the
  receipt names the wrong thread or the bridge cannot establish coverage, it
  withholds the read. A main receipt never advances a child. Private read
  markers sent to Matrix use `thread_id: main` or the exact thread root.

Inline doesn't tell Matrix clients which threads the account follows. Each
client decides which threads notify.

### Opening replies

Choose **Reply** on the original message and send `!inline inline-open-replies`
or send `inline-open-replies <message link>` to the bridge bot. For a Matrix
thread the bot returns the original message link. Otherwise it can open a
separate room for just that reply chat after checking access and verifying
both directions of the reply link. A separate room's link appears only in
the private management room. The bridge never follows
a thread on your behalf. An inaccessible or missing chat gets the same answer.

Opening a separate room starts with up to 20 recent replies. A partial page
cannot advance the completed history checkpoint over a gap. Reopening checks
membership and can catch up from a saved checkpoint. Leaving the room ends
its exception to hidden chat filtering.

### Private message commands

For opening replies, message acks, pins and bot buttons, use a link in the
management room with only you and the bridge bot. You can also explicitly
reply to a bridged message in a private room where the only other accounts
are the bridge bot and its ghosts. Both kinds of room must be invite-only
with no public history. The bridge checks current room state, including
pending invitations, the room’s login and the message mapping. It tries
to redact the command in the bridged room. Anyone with access to room
history may see the command and answer.

If a client supplies a fallback reply for a thread, or encryption prevents
a second read of the command, send the bot a message link instead. Commands
through `sudo` or a different room are refused.

## Auto-delete

The bridge shows the current Inline timer in the room topic when it manages
that topic. It removes its warning when the timer is disabled. A Matrix topic
set or cleared by a user stays intact. The bot posts a notice there when the
timer changes. The warning also explains that deleting an expired message
can remove **recent replies** beneath it.

The bridge cycles through accessible chats in batches of 100, normally every
30 seconds. Excluded rooms and threads without a separate room do not get a
topic. A failed lookup leaves the last known setting intact. Change the timer
in Inline.

## Message acks

Reply with `!inline inline-ack` or send `inline-ack <message link>` to the bot
to see current acknowledgments. Append `set` or `clear` to change your own
ack on that message only. Multiple messages can have independent acks. The
bridge checks the current revision before writing. Reads, delivery and
reactions do not change acks.

## People and chat creation

Lookup accepts positive source user IDs or canonical usernames and uses the
current login's source directory. Search is bounded; an incomplete result is not
a complete global contact list. Ambiguous usernames produce an error. Phone and
email directory searches are not supported.

Creation types are `thread` (ordinary private chat), `private_channel`, and
`public_channel`. Workspace channel types require this login's Inline workspace
as the parent. For `thread` or `private_channel`, add at least one other person.
For `public_channel`, leave the list empty because everyone in the workspace
can join. Source permissions decide creation and participant access.
Native child creation and true group-DM creation are not advertised.

Removing someone in Matrix removes their own access to the chat. If a workspace
group in that chat still lets them in, the bridge says so and adds them back to
the Matrix room. Change the group in Inline.

Deleting a thread or channel room from Matrix deletes it in Inline for every
participant, so rooms offer only "delete for everyone". A "delete for me"
request fails without changing Inline. If the chat still has child threads,
including ones Matrix doesn't show, Inline refuses, nothing is deleted and
you're told why.

## Clearing a chat's history

**This deletes messages for everyone in the Inline chat.** Either participant
can clear a DM. A chat's creator or a workspace admin or owner can clear a
thread or channel when Inline permits it.

In the private room's main timeline, send `!inline inline-clear-history 30`
to keep the last 30 days. In the management room, send
`inline-clear-history <message link> 30` with a link to a main timeline
message. A number from 1 through 36500 keeps that many days. Use `all` to
remove the entire history. A reply or a command inside a Matrix thread
cannot clear its parent room.

- By default, replies to removed messages remain and may move to their own
  room as described in [reply threads](#reply-threads).
- Adding `--threads` deletes the threads under those messages, **including
  recent and nested replies and threads with their own rooms**.
- Review the bot's warning. To proceed, send the exact command it provides
  with `--confirm` and the code within two minutes. Only the latest prompt
  for the login works, with the same sender, room, chat and options. A lost
  response consumes the code. Check Inline before starting over.
- The bridge waits for Inline's removal updates before redacting Matrix copies.
  A history clear is a one-time action. It leaves the auto-delete timer alone.

## Rich messages, edits and media

Matrix `/me` messages and edits arrive in Inline as normal text.

Supported formatting includes bold, italic, underline, strikethrough, code,
preformatted text and safe links. Supported user mentions retain verified
identity; unknown identities remain readable text. When Inline says a message
mentions the logged-in user (a group mention, for one), the Matrix event
mentions them too, never `@room`. An edit that adds a mention can notify only
users not mentioned in the version the bridge last saved. A link to another
Inline chat links to its room when that chat is bridged for the login. In new
messages and edits from Matrix, formatted links to those rooms open their Inline
chats only when the URL has no query string. A link to an already bridged
message in the same room opens it on the other side, keeping its label. Other
Matrix room and message links are sent unchanged. Other `inline://` message
links show as text, including those to the same batch of imported history and
those the sending app didn't mark as links. Unicode ranges use checked UTF-16
coordinates.

Matrix horizontal rules appear as `---` on their own line in Inline. Collapsible
sections appear expanded, with the summary and body on separate lines.

Text and captions from Matrix are accepted up to Inline's 100,000 UTF-16 unit
limit. Inline text that would not fit in a Matrix event first loses its
formatting, then is cut with a notice pointing to Inline for the rest. Any
buttons stay below the notice. If their list is too long to fit, its web links
show as `Only in Inline: <label>`, without their addresses, one at a time from
the end, only until the list fits. Editing a cut message or caption in Matrix
fails with a status that says to edit it in Inline.
Custom-emoji reactions and polls fail with an explicit status instead of being
dropped.

A Matrix reply whose original message isn't bridged fails with a status instead
of being sent without its quote.

Blockquotes bridge both ways. Matrix lists become written markers (`•`, `1.`)
indented by nesting, and headings become bold lines. Matrix tables become text
with tabs between cells and line breaks between rows. Custom emoji keep their
text label. The bridge never downloads an inline image to read its label.
Matrix superscripts keep their whitespace and use raised digits and signs
(`10⁻³`) or a caret (`2^n`, `2^(n+1)`, `note^[1]`).
The bridge leaves `th`, `TM`, `SM`, ™, ®, ℠ and © as written, and does the
same for `st`, `nd`, `rd`, `er`, `re`, `ère` and `ème` after a digit, regardless
of letter case.
A Matrix location is sent
as an Apple Maps link with its description; a contact card keeps its file and
gets a caption with the name, phone numbers and emails, or only the count
("2 contacts") if it holds more than one. Reactions use the fully-qualified
emoji form. A bot message's buttons are listed under its text;
[bot buttons](#bot-buttons) covers pressing them.
A forwarded Inline message starts with "↷ Forwarded from <name>" (marked
`data-mx-forwarded-notice`, linked to the original when it is bridged), and the
line isn't sent back when the message is edited in Matrix. Inline link preview
cards arrive as Beeper link previews; a card Inline adds after the message
edits it in. Messages bridged before this, and messages sent from Matrix, are
not edited for previews. A photo or file shows no preview card, so a link in its
caption doesn't mark it as edited.

Failed Matrix actions get a status by cause, with a fixed message: permission,
rejected input, a missing message or an expired session are final; rate limits
and an unreachable Inline are retriable; an unknown outcome asks the user to
check Inline before sending again. Adapter error text stays in the logs. Login
re-prompts only for a wrong code or contact; rate limits, an unreachable Inline,
a required invite and a missing account end the login with an error code.

Source revisions prevent stale edits from overwriting accepted content, including
formatting-only changes. Attachment caption edits reuse the saved Matrix media
object and encryption envelope across restart. Replacing an attachment through
an edit is unsupported. Legacy attachments require retrieval of their original
Matrix event before a caption change can be validated.

Matrix uploads use the configured authenticated media transport with a 100 MiB
limit on declared and actual bytes while reading. Encrypted attachment hashes
are verified before plaintext is uploaded. Invalid/oversized attachments fail
explicitly; transient network errors remain retryable. An unsupported Matrix
backend without bounded transport fails explicitly rather than downloading
without a limit. Ordinary audio uses a file with its audio MIME type; explicit
voice-note metadata is retained where supported. Invalid video metadata uses a
file fallback.

Stickers, GIFs and voice messages bridge as themselves both ways. An Inline
sticker is an `m.sticker` (with a caption it stays an image); a Matrix sticker
goes to Inline as a sticker photo, converted like any photo, or as a file when
it can't be. An Inline GIF is an `m.video` marked `fi.mau.gif`; a Matrix GIF in
MP4 is sent as an animated video. Voice messages carry their waveform, scaled
between Inline's 0-255 and Matrix's 0-1024. Voice in Ogg or MP4 is sent as
voice, other recordings as audio files.

Inline takes JPEG and PNG photos, and its apps remove camera and location
metadata before upload; the bridge does the same. JPEG and PNG keep their
pixels and colour profile and lose EXIF, GPS, XMP, IPTC, comments and text
chunks. A rotated photo keeps an orientation-only EXIF block, which Inline
applies. HEIC, AVIF, WebP, BMP and TIFF are converted to JPEG (PNG when
transparent), upright and with the source's colour profile, by decoders built
into the bridge (WebAssembly; no system libraries needed). Matrix images and
files with an image type go as photos unless they are over 40 MB, their width
and height add up to more than 15,000 pixels, or one side is more than 20 times
the other. In those cases the bridge sends the stripped or converted image as a
file. GIFs, SVGs, images that need conversion and exceed 50 megapixels, and anything that fails
to decode go as files unchanged.

Inline only takes MP4 videos. A Matrix video with the type `video/mp4`, or with
no type, goes as a video when it has a width, height and duration, and its name
gets a `.mp4` ending if it lacks one. MOV, M4V and other videos arrive as files.

A workspace Space shows the workspace photo, which is uploaded once per photo
and removed when the photo is cleared. The connected account shows the user's
own Inline name and photo (the Inline logo without one), so two accounts can
be told apart. Ghost avatars are keyed on the photo URL without its signature,
which Inline renews, so they upload only when the photo changes; existing
ghosts re-upload once.

### Direct media

With [direct media](deployment.md#direct-media) on, only newly bridged files are
links to the bridge; avatars and link preview images are still uploaded. A file
opens only while the bridge runs, its message exists with the same file, and the
account that bridged it can read it. Copies already cached by a homeserver or
client can outlast that.

To go back to uploading without breaking old links, keep `enabled: true` and add
`serve_only: true`.

Encrypted rooms keep the usual encrypted upload unless you set
`direct_media.encrypted: true` to opt into FLOE, which many clients cannot open.
A file without a stable Inline file ID also uses the usual upload. Anyone who
has a direct media link may fetch the file while the bridging account has
access. Inline cannot check the identity of the Matrix viewer.

### View-once media

Inline currently has no view-once message type. Ordinary uploads can persist
on Matrix. When Inline introduces single-view media, the agreed default is a
notice directing the recipient to open Inline. The bridge should neither copy
the bytes nor create a direct media link. Any future option to copy media
will require explicit operator opt-in because Matrix cannot enforce a single
view. No such setting or sending command exists today.

## Bot buttons

A bot message or media caption can show a short code next to a callback,
for example `[5153c944] Approve`. Use **Reply** and send
`!inline inline-press 5153c944` or send `inline-press <message link> 5153c944`
in the management room. The alias is `ipress`. Use the code displayed on
your own message. A code is specific to its chat, message, revision, button
ID and label. It cannot grant access. The bridge looks up the current message
in Inline and accepts only one matching callback.

- Destructive actions, buttons asking for confirmation, forms and widgets
  require Inline. Web buttons can appear as links. Sticker events or messages
  bridged before this version may lack codes.
- A successful press means Inline accepted the interaction. The bridge cannot
  safely attribute a bot's toast or alert to a message because interaction IDs
  are scoped to each bot. Check Inline for the bot's answer.
- The bridge suppresses recent duplicate command events in memory. An
  uncertain press is never retried by the command handler. Check Inline
  before sending a fresh command, which can press a button again.

## Delivery and read state

The bridge waits for completed framework handling and verifies durable message
mappings. A queued/backgrounded response cannot acknowledge lossless source
work. History coverage is separate from live arrivals; a newer live message does
not skip an older history page. Failed backfill conversion returns an error so
its cursor does not silently advance. Older history and reply threads are
matched against Matrix by message ID, not by time, so a message isn't left out
because its sender's clock is off. Backfill itself does not mark the room read.
A message deleted in Inline while its history is being copied is left out, or
removed again if it was already on its way to Matrix.

A send that Inline hasn't confirmed when the request returns stays pending
until Inline's copy of the message arrives or the transaction fails, for at most
two minutes. Until the transaction identifies the message, history can
defer untagged outgoing messages in that same chat and thread. The bridge
keeps the previous history checkpoint and matches the original Matrix event
by transaction or confirmed Inline ID. Incoming messages still arrive.
Inline’s copy of text sent or edited from Matrix sets the baseline. Only
later changes in Inline appear as edits.

A failing source event is replayed with backoff rather than skipped, unless
Matrix permanently refuses the message or edit. Lifting the block doesn't
normally bring a skipped message back, but a later history sync or resync can.
A later read can cover a skipped message.

Before skipping a message that Matrix answers with `M_FORBIDDEN`, the bridge
checks that the homeserver still lets it act for the sender. If not, for example
because the registration was made again with a different user pattern, no room
would take the message. It then waits and arrives once that is corrected.

An update for a message that is no longer in history, or a profile update for a
user not in durable state, has nothing to project and is acknowledged. So is an
event type from a newer adapter that this connector doesn't know; it is logged
once per type. Malformed events still stall the stream.

Source read intents are stored durably per login and account namespace. With the
supported double-puppet transport, the bridge sends private read/fully-read
markers only for a verified prefix of the Matrix timeline. An unread message or an
unknown message type normally stops the marker. Inspection is limited to
20 pages of 500 events and a five-second deadline; unproven work remains pending
and retries during dialog scans. Large or partially mapped timelines can delay
read projection.

In both directions, read sync skips unmapped events that are redacted or
sent by the bridge bot, even in encrypted rooms. Other unmapped messages
stop read sync unless they are verified plaintext edits by the original
sender. Encrypted or unverifiable edits still stop it.

In the other direction, an explicit public Matrix receipt needs a real mapped
event, completed source history coverage through that message, and verified
Matrix timeline order. A lower source message delivered later must not be read
by an earlier Matrix receipt. Opening/viewing a room alone performs no source
read mutation. Unverifiable timelines withhold receipts rather than guessing.

Automatic source-driven marked-unread and mute writes are not performed:
they can overwrite later Matrix user choices. The one exception is a new room,
which starts muted if the chat is muted in Inline, or if it's a workspace
channel and `mute_channels_by_default` is on. A thread with no setting of its
own follows the nearest one above it that the bridge can find through saved
links. That mute is never reapplied, and it isn't echoed back to Inline.
Unmuting the room clears only that chat's own setting in Inline, so Inline's
apps still follow a mute above it. Once the user unmutes the room, later mutes
are theirs and do reach Inline.

A pinned Inline chat is a Favourite in Matrix, and Low priority in Matrix
archives the chat in Inline. Chats archived in Inline go to Low priority only
with `archive_to_low_priority`. Inline sets the tag when the room is made and
when the chat is pinned, unpinned, archived or unarchived while the bridge is
running; resyncs leave tags alone. From Matrix, only the tag that changed is
sent, and tags Inline already matches are skipped, so the bridge's own writes
don't loop. Private marker writes do not
clear the Matrix marked-unread flag. Explicit Matrix user unread/mute changes
still reach Inline. The pinned framework forwards public Matrix receipts but
not private user receipts; that direction remains a framework limitation.

## Pinned messages

Pins from existing Inline dialogs appear in their corresponding Matrix rooms
once the message is mapped. The bridge fetches the latest list from Inline,
preserves unrelated Matrix pins and retries incomplete state writes. A
Matrix client's native pin button changes Matrix only.

Use **Reply** with `!inline inline-pin` or `!inline inline-unpin` to change
a pin for everyone in Inline. In the management room, use `inline-pin <link>`
or `inline-unpin <link>`. The room updates after the bridge reads Inline's
current pin list. Replies in a Matrix thread cannot be pinned this way.
Threads with their own rooms have their own pins.
