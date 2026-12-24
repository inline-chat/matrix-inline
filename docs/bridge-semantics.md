# Bridge semantics and upgrade notes

## Upgrading

Upgrade the Go bridge and Rust adapter together: this source uses adapter
protocol **8**. Bare `/rpc/*` requests require the
`X-Inline-Protocol-Version: 8` header; `/rpc` validates its versioned envelope.
`/health` and `/status` remain usable for diagnostics. Build the native client revision pinned in the CI workflows.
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
Hidden dialogs remain excluded by default.

User-authored Matrix topics are preserved. Pending child context and workspace
links retry in bounded passes even when the room is idle. Workspace Spaces are
scoped to the source account. Confirmed workspace removal removes navigation;
a temporary refresh failure retains known navigation. Neither cached membership
nor a Matrix Space grants source permissions or causes independently accessible
chat history to be deleted.

Workspace detail refreshes rotate through at most eight workspaces per pass
within a ten-second budget. Partial successes are retained, and an incomplete
pass does not erase previously proven membership. Larger accounts may need
multiple passes before every workspace has current detail.

Leaving a bridged room in Matrix keeps you out of it: resyncs and participant
refreshes don't add you back. A new message in that chat brings you back in,
the same as other mautrix bridges.

In a workspace chat, only workspace admins and owners can delete other people's
messages, so only they get the Matrix power level to redact others. Roles are
read from Inline when the room's members are synced and again after a workspace
member changes. If they can't be read, the room keeps its power levels and
Inline still enforces the rule. Someone demoted in Inline keeps the Matrix level
until a member change refreshes the room.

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

- A thread that already had its own room keeps it. Replying under the original
  message fails with a status that names that room.
- A thread inside a thread, a subthread that isn't about one message, and a
  followed thread whose original message or parent chat isn't available keep a
  room of their own. A thread the account never opened gets no room.
- After an upgrade, a thread that was already quiet appears on its next reply,
  with up to 20 of its latest messages. Backfill of a new room brings up to 50
  per thread, set by `backfill.threads.max_initial_messages`.
- A quote from outside the thread fails with a status. So does a thread reply
  whose original message isn't bridged.
- Matrix can't show who is typing in one thread, so typing there isn't bridged
  from Inline.
- Inline keeps separate reads for a chat and its threads. Reading the chat in
  Matrix leaves its threads unread in Inline. A receipt on a thread message that
  isn't limited to that thread also reads the chat up to that point.
- Reading the chat in Inline clears everything before that point in the Matrix
  room, thread messages included.

Inline doesn't tell Matrix clients which threads the account follows. Each
client decides which threads notify.

## People and chat creation

Lookup accepts positive source user IDs or canonical usernames and uses the
current login's source directory. Search is bounded; an incomplete result is not
a complete global contact list. Ambiguous usernames produce an error. Phone and
email directory searches are not supported.

Creation types are `thread` (ordinary private chat), `private_channel`, and
`public_channel`. Workspace channel types require this login's Inline workspace
as the parent. Source permissions decide creation and participant access.
Native child creation and true group-DM creation are not advertised.

Deleting a thread or channel room from Matrix deletes it in Inline for every
participant, so rooms offer only "delete for everyone". A "delete for me"
request fails without changing Inline.

## Rich messages, edits and media

Supported formatting includes bold, italic, underline, strikethrough, code,
preformatted text and safe links. Supported user mentions retain verified
identity; unknown identities remain readable text. When Inline says a message
mentions the logged-in user (a group mention, for one), the Matrix event
mentions them too, never `@room`. A link to another Inline chat links to its
room when that chat is bridged for the login. Unicode ranges use checked UTF-16
coordinates.

Text and captions from Matrix are accepted up to Inline's 100,000 UTF-16 unit
limit. Inline text that would not fit in a Matrix event first loses its
formatting, then is cut with a notice pointing to Inline for the rest.
Custom-emoji reactions and polls fail with an explicit status instead of being
dropped.

A Matrix reply whose original message isn't bridged fails with a status instead
of being sent without its quote.

Blockquotes bridge both ways. Matrix lists become written markers (`•`, `1.`)
indented by nesting, and headings become bold lines. A Matrix location is sent
as an Apple Maps link with its description; a contact card keeps its file and
gets a caption with the name, phone numbers and emails. Reactions use the
fully-qualified emoji form. A bot message's buttons are listed under its text;
[bot buttons](#bot-buttons) covers pressing them.
A forwarded Inline message starts with "↷ Forwarded from <name>" (marked
`data-mx-forwarded-notice`, linked to the original when it is bridged), and the
line isn't sent back when the message is edited in Matrix. Inline link preview
cards arrive as Beeper link previews; a card Inline adds after the message
edits it in. Messages bridged before this, and messages sent from Matrix, are
not edited for previews.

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
into the bridge (WebAssembly; no system libraries needed). GIFs, SVGs, images over
50 megapixels and anything that fails to decode go as files with their
original bytes. Videos other than MP4 and QuickTime also go as files, since
Inline's apps can't play them. As before, a Matrix file with an image type is
sent as a photo.

A workspace Space shows the workspace photo, which is uploaded once per photo
and removed when the photo is cleared. The connected account shows the user's
own Inline name and photo (the Inline logo without one), so two accounts can
be told apart. Ghost avatars are keyed on the photo URL without its signature,
which Inline renews, so they upload only when the photo changes; existing
ghosts re-upload once.

## Bot buttons

A bot's message, or the caption of its photo, video, audio or file, lists its
buttons. To press one, reply to that message with `!inline inline-press <label>`,
or `ipress` for short. If the bridge has another command prefix, the list shows
it. Buttons that open a web page are links; other kinds only work in Inline.

The bridge replies to the command with "Pressed “Approve”." or the reason it
didn't work. If nothing was pressed, or Inline didn't confirm the press, the
command is also marked failed. Without a confirmation, check Inline before
pressing again. Buttons can be pressed again until the bot changes them.

- The bot's own short answer isn't shown in Matrix, so a refusal it sends that
  way is only visible in Inline.
- The command must be a reply to the bot's message, inside a thread too. It
  presses as your own Inline account, and Inline decides whether you may.
- Type the label exactly as listed, with any spaces and emoji. It must match one
  current button in Inline; if none or several match, nothing is pressed.
- Editing a command doesn't run it, and read sync stops at the edit, so send a
  new command instead.
- A button that asks for confirmation can only be pressed in Inline.
- Everyone in the Matrix room can see the command and the reply to it.
- Messages bridged before this don't change until the bot edits them, but the
  command works on them.

## Delivery and read state

The bridge waits for completed framework handling and verifies durable message
mappings. A queued/backgrounded response cannot acknowledge lossless source
work. History coverage is separate from live arrivals; a newer live message does
not skip an older history page. Failed backfill conversion returns an error so
its cursor does not silently advance. Backfill itself does not mark the room read.

A send that Inline hasn't confirmed when the request returns stays pending
until Inline's copy of the message arrives or the transaction fails, for at most
two minutes. Inline's copy of text sent or edited from Matrix is recorded as the
baseline rather than shown as an edit; only text Inline changed afterwards
arrives as an edit.

A failing source event is replayed with backoff rather than skipped. An update
for a message that is no longer in history, or a profile update for a user not
in durable state, has nothing to project and is acknowledged. So is an event
type from a newer adapter that this connector doesn't know; it is logged once
per type. Malformed events still stall the stream.

Source read intents are stored durably per login and account namespace. With the
supported double-puppet transport, the bridge sends private read/fully-read
markers only for a verified prefix of the Matrix timeline. An unread or unmapped
event is a barrier, including unknown message types. Bridge commands and the
bridge bot's own messages are not barriers, but a message that failed to bridge
still is, even with an error notice after it. Inspection is limited to
20 pages of 500 events and a five-second deadline; unproven work remains pending
and retries during dialog scans. Large or partially mapped timelines can delay
read projection.

Verified plaintext edits by the original sender can be traversed. Encrypted or
unverifiable edits, and redacted events whose durable mapping has been removed,
remain barriers. So does an encrypted command the bridge can't decrypt again, as
with `delete_keys.ratchet_on_decrypt`.

In the other direction, an explicit public Matrix receipt needs a real mapped
event, completed source history coverage through that message, and verified
Matrix timeline order. A lower source message delivered later must not be read
by an earlier Matrix receipt. Opening/viewing a room alone performs no source
read mutation. Unverifiable timelines withhold receipts rather than guessing.

Automatic source-driven marked-unread and mute writes are not performed:
they can overwrite later Matrix user choices. The one exception is a new room,
which starts muted if the chat is muted in Inline, or if it's a workspace
channel and `mute_channels_by_default` is on. That mute is never reapplied, and
it isn't echoed back to Inline. Once the user unmutes the room, later mutes are
theirs and do reach Inline.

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
