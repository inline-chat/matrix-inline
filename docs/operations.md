# Operations

This runbook covers routine operation for `matrix-inline`.

## Start and Stop

Docker:

```sh
docker compose pull
docker compose up -d
docker compose logs -f matrix-inline
docker compose down
```

systemd:

```sh
sudo systemctl start matrix-inline-adapter.service matrix-inline.service
sudo systemctl stop matrix-inline.service matrix-inline-adapter.service
sudo systemctl restart matrix-inline-adapter.service matrix-inline.service
```

Start the adapter before the bridge. Stop the bridge before the adapter.

## Health

Adapter health:

```sh
curl -fsS http://127.0.0.1:29342/health | jq .
```

Health without an account header describes the adapter process. The
`/status` and `/rpc/*` endpoints require the bridge's private session
namespace header. Use `inline-status` in your private bridge management
room or the [SQLite account check](smoke-test.md#local-checks). Keep
namespaces out of shell history.

Bridge status from Matrix:

```text
inline-status
```

Status values:

- `AuthRequired`: no Inline account is logged in yet.
- `Connected`: Inline session is active.
- `AuthExpired`: log in again.
- `Reconnecting`: temporary network or realtime recovery.
- `Disconnected`: adapter is stopped or logged out.

## Logs

Docker:

```sh
docker compose logs -f matrix-inline
```

systemd:

```sh
journalctl -u matrix-inline-adapter.service -u matrix-inline.service -f
```

Logging defaults:

```text
RUST_LOG=info
```

Useful troubleshooting setting:

```text
RUST_LOG=matrix_inline_adapter=debug,inline_client=debug,info
```

Do not enable request body or token logging in production.

At debug level, the adapter logs lossless event sequence assignment,
replay, acknowledgement, and replay gaps; the bridge logs persisted cursors,
dialog-sync summaries, and rate-limit retry delays. The adapter retains up to
10,000 lossless events per account namespace and runs durable state
reconciliation if a bridge cursor falls behind that window.

The Rust client also keeps committed lossless events in its SQLite outbox until
the adapter has stored them. The adapter uses the client delivery ID to make
that handoff idempotent, then acknowledges the client event. A crash before or
after either write therefore replays the same logical event instead of silently
advancing the Inline sync cursor or assigning duplicate adapter sequences.

Adapter event cursors are `(generation, sequence)` pairs. If the adapter SQLite
database is restored behind the Matrix database, the adapter rotates to a new
generation and returns a structured reset. The Go bridge then performs
authoritative reconciliation and atomically replaces its saved cursor before
resuming replay. Protocol v8 requires the Go bridge and Rust sidecar to be
upgraded together. Stored events replay under the current version.

Reconciliation also corrects replies already in Matrix for threads the account
never opened. If Inline refuses or can't load part of a thread's history,
earlier corrections stay and the rest is unchanged. The bridge logs
`Skipping reply thread history that Inline can't load` and goes on.

The adapter and bridge allow 8 MiB per live or replayed WebSocket event,
including JSON escaping and metadata. For a larger message the adapter sends
its chat and message IDs at the same sequence. The bridge fetches the message
over HTTP. Other oversized durable events request state reconciliation.
The bridge only acknowledges the sequence after successful recovery. Matrix
event size limits still apply to the displayed text.

Dialog reconciliation uses stable chat-ID keyset pagination and persists its
next cursor in login metadata. Activity reordering cannot skip rows. Only the
live refresh counts against the Inline request budget when listing chats.
Cached pages are local. After a restart or RPC-budget yield, the scan resumes
from the last completed page.
History coverage advances only after every message in a source-ID page has a
durable Matrix mapping or was permanently refused by Matrix. Live arrivals do
not advance this frontier. On the first upgrade, legacy greatest-ID checkpoints
are rechecked from the oldest source page; existing mappings retain their
room/event IDs.

When copying a file to Matrix, the bridge uses the smaller of 100 MiB and
the homeserver's advertised upload limit. It checks the declared size before
downloading and bounds the bytes read even when the size is missing or wrong.
Direct media does not upload to Matrix and keeps the 100 MiB bridge limit.

Permanent failures such as an unsupported URL, a missing source file, a local
size refusal, or a Matrix or proxy HTTP 413 produce one unavailable notice
with the caption. The bridge saves that notice as the message and continues.
Timeouts, 429, 5xx and 413 with `Retry-After` remain retryable.
Keep `homeserver.async_media` off (the default) to observe the final upload
result. With background uploads the framework may already have returned a
media link when the server refuses the bytes.

See [bridge semantics](bridge-semantics.md) for workspace navigation, room repair,
rich messages, bot buttons, read projection and protocol upgrade details.

### Hidden Inline dialogs

The network config defaults `hidden_dialogs` to `exclude`. Dialogs whose Inline
state has `showInChatList: false` remain in the durable Rust cache but do not
create Matrix portals, fill history, or project inbound events. This reduces
reply-thread and other hidden-dialog noise without putting bridge policy in the
generic Inline client.

Each login can override the operator default through the bridge bot:

```text
inline-settings
inline-hidden-chats exclude
inline-hidden-chats include
inline-hidden-chats default
```

The override is stored in user-login metadata. Changing it resets the stable
dialog scan and reconnects the Go event loops so newly included dialogs are
reconciled. Excluding a dialog is non-destructive: an existing Matrix room is
not left or deleted automatically, but new Inline events for the hidden dialog
are no longer projected. The exception is removals: deleted messages, cleared
history and removed reactions still reach a room that already exists, including
deletions missed while the bridge was offline. Once the dialog is visible, missing history
arrives. The next dialog sync applies missed edits. While visible, each later sync retries failures.

To open replies to one message, send `inline-open-replies <message link>`
in your private management room. You can also choose **Reply** on the exact
message in a private bridged room and send `!inline inline-open-replies`.
The bridge checks membership and Inline access. It refuses thread fallbacks,
redirected commands and shared rooms. If the bridge cannot decrypt an event
again, use a link in the management room.

An existing Matrix thread gets a link to its root. Only the private management
room gets a link to a separate room. Commands in the parent just confirm
that the room opened. A separate reply room can open with
up to 20 recent replies. A partial fetch leaves earlier history eligible for
recovery. Only the selected room is included under `exclude` while you remain
joined or invited. Leaving the room ends the exception. Under `dm_only` the
command opens no separate room. It never creates an Inline thread.

### DMs only, muted channels, archive tags and names

These network options default to the bridge's built-in behavior:

```yaml
network:
  # Bridge only direct messages. Threads, workspace channels and workspace
  # Spaces are skipped, and creating group chats from Matrix is turned off.
  dm_only: false
  bridge_presence: false
  emoji_avatar_dir: ""
  workspace_avatar_in_rooms: false
  # Start new workspace channel rooms muted, once, when the room is made.
  mute_channels_by_default: false
  # Put chats archived in Inline under Low priority in Matrix. Low priority in
  # Matrix always archives in Inline; pins and Favourites always match.
  archive_to_low_priority: false
  # Go templates. {{.Name}} is the built-in name.
  displayname_template: "{{.Name}}{{if .IsBot}} (bot){{end}}"
  chat_name_template: "{{if .IsPublic}}#{{end}}{{.Title}}"
  workspace_name_template: "{{.Name}}"
```

`dm_only` works like `hidden_dialogs: exclude` for every chat that isn't a DM:
rooms that already exist are kept, and nothing is changed in Inline.

Tags from Inline need double puppeting, as bridgev2's own room tags do, and
follow `only_bridge_tags` in the bridge section.

Templates can use `.Name`, `.DisplayName`, `.FirstName`, `.LastName`,
`.Username`, `.ID` and `.IsBot` for people; `.Name`, `.Title`, `.Emoji`,
`.IsPublic` and `.ID` for chats; `.Name` and `.ID` for workspaces. DM rooms take
the other person's name. A template that doesn't parse, or names a field that
doesn't exist, stops the bridge at startup. A template that renders blank falls
back to the built-in name. When someone renames a room in Matrix, the bridge
leaves out what the chat template added. Existing rooms and ghosts pick up a
change on their next info refresh.

### Room avatars

To use local artwork, point `network.emoji_avatar_dir` to a readable directory
of PNGs. For Docker you can place it under `data/emoji` and configure
`/data/emoji`. Use lowercase hexadecimal Unicode code points separated by
hyphens, such as `1f680.png` or `1f469-200d-1f4bb.png`. This matches the
[Twemoji 72x72 directory](https://github.com/jdecked/twemoji/tree/main/assets/72x72).
Supply your own artwork or follow your provider's license and attribution
terms. The bridge downloads no emoji assets.

Use regular files up to 1 MiB and 512 by 512 pixels. Restart after replacing
artwork. Rooms with matching art show the title alone by default. Missing
artwork leaves the emoji in the name. Custom name templates keep control
of the full name. Set `network.workspace_avatar_in_rooms` to reuse the
Matrix Space photo in rooms without emoji artwork on the next room refresh.
DM avatars stay tied to the contact. Set workspace photos in Inline.

### Ghost presence

`network.bridge_presence` is off by default. Enable it only on a homeserver
with presence support. The bridge forwards live online and offline updates
for existing ghosts whose joined rooms are private to the same Matrix
account and backed by accessible Inline chats. Unknown status, self updates
and ghosts with an unverified audience are skipped. The bridge keeps the
latest change and attempts at most one update per ghost every 30 seconds.

[Matrix sets its own activity time](https://spec.matrix.org/latest/client-server-api/#put_matrixclientv3presenceuseridstatus).
It can differ from Inline. The bridge never publishes an Inline last-seen
timestamp or focus status and never sends Matrix presence to Inline. A
homeserver may silently ignore presence or time it out. If it reports the
endpoint as unsupported, the bridge stops trying until reconnect.

## Backups

Stop the bridge before making filesystem-level backups.

Docker paths:

```text
data/config.yaml
data/registration.yaml
data/matrix-inline.db*
data/inline-client/inline-client.sqlite3*
data/inline-client/inline-client.v1.sqlite*
data/inline-client/accounts/
```

systemd paths:

```text
/etc/matrix-inline/config.yaml
/etc/matrix-inline/registration.yaml
/var/lib/matrix-inline/*
/var/lib/inline-client/inline-client.sqlite3*
/var/lib/inline-client/inline-client.v1.sqlite*
/var/lib/inline-client/accounts/
```

Per-account Inline client stores contain session credentials, and the base
store may retain a legacy credential after a non-destructive migration. Store
backups encrypted and restrict access to the bridge operator.

## Upgrade

1. Read the release notes for config or migration notes.
2. Stop the bridge.
3. Back up config, registration, bridge database, and Inline client store.
4. Pull the new image or install the new binaries.
5. Start the adapter.
6. Start the bridge.
7. Run `inline-status`.
8. Run the checklist in [smoke-test.md](smoke-test.md).

When upgrading from 0.3.1 or earlier, check `network` in `config.yaml` before
starting the bridge. Those versions replaced the settings there with defaults
at every start, so a recent backup may hold only defaults too. Enter your
values again. Rooms bridged while `dm_only` was ignored stay in Matrix. With it
on, they get no new Inline messages, but what you send there still reaches
Inline. Don't delete the chat for everyone: that deletes it in Inline too.

The settings that now take effect can also stop the bridge at startup: a
template or `hidden_dialogs` value that isn't valid, `direct_media.enabled`
without a `server_name`, or an `emoji_avatar_dir` that can't be read. In Docker,
`MATRIX_INLINE_NETWORK_DISPLAYNAME`, `MATRIX_INLINE_NETWORK_URL` and
`MATRIX_INLINE_NETWORK_ICON` used to be lost too, so check for old values. The
bot's avatar was reset to the Inline icon at every start. Set it again if you
want another one.

When upgrading from 0.3.1 or earlier, the adapter copies each
`<name>.sqlite3` client store into a new `<name>.v1.sqlite` beside it. Logins
stay signed in. Leave room on the disk for the second copy. The old file stays
and still holds a session credential. An older release starts on it, but
it doesn't get anything that happened after the upgrade. If you go back and then
upgrade again, restore your backup first, as the adapter keeps using the copy
from the first time. Upgrade the bridge and
the adapter together: they refuse to talk to each other across this version.

When upgrading from the initial PoC release, do not remove
`inline-client.sqlite3` or `matrix-inline.db`. The adapter non-destructively
imports the legacy credential into the matching per-account store. Existing
login metadata with an older recovery version automatically triggers one live
dialog refresh followed by durable chat, message, deletion, reaction, read,
membership, and previously unavailable media reconciliation. Recovery is split
into bounded RPC passes, throttles group-member requests, and persists the last
completed chat ID. Chat cold repair owns the current snapshot and latest 50
messages; older history is streamed separately from the Matrix delivery
checkpoint instead of being downloaded in one unbounded account walk. The
recovery version is persisted only after mautrix accepts the complete
reconciliation, so an interrupted upgrade resumes safely.
Look for `Completed one-time Inline bridge state recovery` before declaring the
upgrade healthy.

For the server sync-metadata transition, upgrade to `v0.2.2` or newer before
deploying a server that omits `core_sync_schema_revision`. The sidecar continues
to validate explicit sequence accounting and page structure; the health field
with that name is informational and retained only for protocol-v4 compatibility.

`v0.3.0` moves the adapter to protocol 6 and mautrix-go to `v0.33.0`, which
migrates the bridge database from schema v29 to v33 on first start. Keep the
backup until the update is verified; see
[agent-update-v0.3.0.md](agent-update-v0.3.0.md).

`v0.4.0` moves the adapter to protocol 8 and gives each client store a new file.
Check the `network` settings before the first start; see
[agent-update-v0.4.0.md](agent-update-v0.4.0.md).

Docker image updates:

```sh
docker compose pull
docker compose up -d
```

## User Commands

See the [command table](../README.md#commands) for account controls, reply
links, acks, pins and bot buttons. Use a private management room with the
bridge bot. The bridged room prefix defaults to `!inline`. Confirm a
[history clear](bridge-semantics.md#clearing-a-chats-history) only after
reviewing its scope. It affects every participant.

## Troubleshooting

### Adapter Unreachable

The bridge keeps retrying with backoff (2 seconds up to 5 minutes) while the
adapter is unreachable or its session is still resuming, and starts syncing as
soon as it is ready. No restart is needed once the adapter is up. If it stays
down:

- Confirm the adapter process is running.
- Confirm it is bound to `127.0.0.1:29342`.
- Confirm `network.sidecar_url` or `INLINE_SIDECAR_URL` points to the same URL.
- Check adapter logs before restarting the bridge.

### Login Fails

- Confirm the Inline account already exists.
- Confirm the email or phone number is entered in the same format used by
  Inline.
- Request a new verification code and try again.
- If the account requires an invite code, complete signup in Inline first.

### Auth Expired

- Run `inline-status`.
- Use `login` again from the bridge bot.
- Logging in to the same account again keeps your `inline-hidden-chats` choice.
- If the old login should be removed, run `logout <login ID>`.

### Logout While The Adapter Is Down

`logout` always removes the login from the bridge. If the adapter doesn't
answer, the bridge can't end the Inline session. It then sends a notice to your
management room, saves the logout and tries again every minute, also after a
restart. To end the session yourself, open **Active Sessions** in Inline's
settings and remove `matrix-inline bridge`.

If the adapter answers but can't reach Inline, it deletes its copy of the
session without ending it. Check **Active Sessions** if you logged out during an
Inline outage.

### Messages Do Not Send

A slow message doesn't hold up messages sent from Matrix in other rooms, but a
file may wait while two others are being sent. A large backlog can delay all
rooms. If the bridge stops, you may need to resend messages still waiting.

- Confirm adapter status is `Connected`.
- Check adapter logs for send or upload errors.
- Check whether the message contains unsupported media.
- Run `inline-reconnect` and try again.

### Messages Stop Arriving From Inline

Events from Inline are delivered in order. If one keeps failing, the bridge
replays it with backoff (3 seconds up to 1 minute) and logs
`Inline event stream interrupted` with the event type, sequence, chat and
message, so later messages wait behind it.

- Search the bridge log for that line to find the stuck event.
- Check the homeserver is reachable and accepting events from the bridge.
- Check adapter logs for errors on the same chat or message.

If Matrix permanently refuses a message or edit, the bridge skips it and logs
`Skipping Inline message refused by Matrix`. Causes include a banned sender, a
raised send level, an oversized message and, for senders not already in the
room, a removed bridge bot. The bot sends one notice per room to your management
room, and can repeat it after a restart.

### Rooms Have Missing Members

- Open the Matrix room again to trigger a membership refresh.
- Run `inline-reconnect`.
- Check adapter logs for participant fetch errors.

### Restart Does Not Resume Login

- Confirm the adapter store path is stable.
- Confirm the service user owns the store directory.
- Run `inline-status` in your private bridge management room. Use
  `inline-reconnect` to request a reconnect, then check `inline-status` again.
- For a local SQLite bridge, the [account check](smoke-test.md#local-checks)
  calls resume for the selected login and prints only status and counts.
