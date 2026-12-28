# matrix-inline

Matrix bridge for Inline, built with mautrix-go bridgev2 for Beeper and
self-hosted Matrix deployments.

The bridge lets Matrix users log in with an existing Inline account, sync Inline
chats into Matrix rooms, and send messages between Matrix/Beeper and Inline.

## Features

- [x] Login with Inline email or SMS verification code
- [x] Session resume after bridge restart
- [x] Startup chat sync
- [x] Recent history sync and bridgev2 backfill
- [x] Text messages
- [x] Normal message replies
- [x] Message edits
- [x] Message deletes/redactions
- [x] Reactions
- [x] Conservative private read projection and Matrix-to-Inline marked-unread changes
- [x] Permanent per-room mute/unmute
- [x] Typing notifications
- [x] Images, videos, files, audio, and voice/audio files
- [x] Inline member list sync for bridged rooms
- [x] Matrix ghosts with Inline display names and avatars when available
- [x] Configurable bridge bot and network profile metadata
- [x] DM creation by source-verified Inline ID or canonical username
- [x] Private chats and public/private workspace channel creation from Matrix
- [x] Add/remove Inline thread participants from Matrix membership changes
- [x] Rename Inline threads from Matrix
- [x] Explicit Inline thread deletion from Beeper/Matrix (for everyone)
- [x] Management commands for status and reconnect
- [ ] New Inline account signup or invite-code onboarding
- [x] Inline reply threads as Matrix threads, both ways
- [x] Auto-delete warnings in room topics or notices
- [x] Per-message acknowledgments and confirmed history clears
- [x] Bounded source-account people search for DM creation
- [x] Supported rich text, verified user mentions, and attachment caption edits
- [x] Press Inline bot buttons by command
- [x] Inline link previews, forwards, stickers, GIFs and voice waveforms
- [x] Pinned and archived chats as Favourite and Low priority tags
- [x] Workspace Space avatars and the account's own name and photo
- [x] Inline's pinned messages in Matrix rooms
- [x] Pinning and unpinning messages from Matrix by command
- [x] Optional emoji and workspace photo avatars for rooms
- [ ] Room topic/description editing
- [x] Account-scoped workspace Spaces and separate child-chat context
- [x] Optional online and offline status on Inline ghosts
- [ ] Timed mute expiration (permanent mute is supported)
- [ ] Calls

See [bridge semantics and upgrade notes](docs/bridge-semantics.md) for supported
formatting, read-state limits, workspace access and repairing existing channel rooms.

## Requirements

- An existing Inline account
- A Matrix homeserver or Beeper bridge deployment
- Docker and Docker Compose, or Go 1.26 plus Rust 1.96 for native builds
- A published container image from `ghcr.io/inline-chat/matrix-inline`

Source builds require a local checkout of `inline-chat/inline` named `inline-public` next to this repo
because the bridge builds against the Rust Inline client crates. Use the revision in
[CI](.github/workflows/ci.yml) and keep the Go bridge and Rust adapter together
on protocol **8**.

```text
inline-chat/
  inline-public/
  matrix-inline/
```

For agent-assisted deployment, use [PROMPT.md](PROMPT.md) as a concise handoff
that points back to the current setup docs.

## Docker Setup

Create a data directory:

```sh
mkdir -p data
```

Pull the published image:

```sh
docker compose pull
```

Published images are built for `linux/amd64` and `linux/arm64`.
`latest` is the newest tagged release. `main` is the newest merged code, released
or not. Set `MATRIX_INLINE_IMAGE` to use `main` or a fixed version.

### Beeper

Generate a bridgev2 config with the bridge type assigned by your Beeper
deployment:

```sh
bbctl c --type bridgev2 <inline-bridge-type> > data/config.yaml
```

Start the bridge:

```sh
docker compose up -d
```

The container uses the Beeper-issued appservice tokens from `data/config.yaml`
and writes `data/registration.yaml` on first start.

### Self-hosted Matrix

Start once to generate `data/config.yaml`:

```sh
docker compose up
```

Edit `data/config.yaml` and set at least:

- `homeserver.address`
- `homeserver.domain`
- `appservice.address`
- `bridge.permissions`

Start again to generate `data/registration.yaml`:

```sh
docker compose up
```

Register `data/registration.yaml` with your homeserver, restart the homeserver,
then run the bridge detached:

```sh
docker compose up -d
```

When the homeserver and bridge are on the same Docker network,
`appservice.address` usually looks like:

```text
http://matrix-inline:29343
```

The URL must be reachable by the homeserver container or host.

### Build from source

Use the build override when developing or testing unreleased code:

```sh
docker compose -f docker-compose.yml -f docker-compose.build.yml up --build
```

## Native Build

Build the Rust adapter:

```sh
cargo build --release -p matrix-inline-adapter
```

Build the Go bridge:

```sh
go build -tags goolm -o ./matrix-inline ./cmd/matrix-inline
```

For systemd installation, see [deploy/systemd](deploy/systemd).

## Login

Use Beeper Desktop settings or the Matrix bridge bot to add an Inline account.
The login flow asks for your Inline email address or phone number, then asks for
the verification code sent by Inline.

## Commands

In the private management room with the bridge bot, send `login` to connect.
Use `inline-status`, `inline-settings`, `inline-reconnect` and
`inline-hidden-chats <exclude|include|default>` to manage the account.
To disconnect, send `logout <login ID>`.

For message commands, copy the Matrix message link into the management room
or use **Reply** on the exact message in a private bridged room. Include the
configured prefix (default `!inline`) in a bridged room. Without it, your text
can be sent to Inline as an ordinary message.

| Action | Management room | Reply in a private room |
| --- | --- | --- |
| [Open replies](docs/bridge-semantics.md#opening-replies) | `inline-open-replies <link>` | `!inline inline-open-replies` |
| [See or change an ack](docs/bridge-semantics.md#message-acks) | `inline-ack <link> [set\|clear]` | `!inline inline-ack [set\|clear]` |
| [Pin for everyone](docs/bridge-semantics.md#pinned-messages) | `inline-pin <link>` | `!inline inline-pin` |
| Unpin for everyone | `inline-unpin <link>` | `!inline inline-unpin` |
| [Press a bot button](docs/bridge-semantics.md#bot-buttons) | `inline-press <link> <code>` | `!inline inline-press <code>` |

The bridge checks membership and declines ambiguous thread replies. Use the
management room if the room is shared or the bridge cannot decrypt a command
again. The command aliases are `istatus`, `isettings`, `ireconnect`, `ihidden`,
`ireplies`, `iack` and `ipress`.

**[Clear history](docs/bridge-semantics.md#clearing-a-chats-history) deletes
messages for everyone.** Send `!inline inline-clear-history 30` in the room's
main timeline to preview keeping 30 days. Review the scope before confirming.
A request alone deletes nothing. You can also send
`inline-clear-history <link> 30` to the bridge bot using a main timeline link.

Hidden Inline dialogs are excluded from Matrix by default. These are dialogs
whose Inline state has `showInChatList: false`; excluding them prevents new
portal creation, history fill, and inbound event projection. Users can change
the behavior for their account with `inline-hidden-chats`, while operators can
set the default in the network configuration:

```yaml
network:
  hidden_dialogs: exclude # exclude or include
```

Changing the policy does not delete Matrix rooms that were already created.

See [network options](docs/operations.md#dms-only-muted-channels-archive-tags-and-names)
for DM-only mode, mutes, tags, names, presence and optional local emoji artwork.

## Configuration

The Docker entrypoint stores bridge state in `/data`:

```text
/data/config.yaml
/data/registration.yaml
/data/matrix-inline.db
/data/inline-client/inline-client.sqlite3
/data/inline-client/accounts/<session-namespace>.sqlite3
```

The client keeps its data in `<name>.v1.sqlite` next to each of those paths. A
`.sqlite3` file from 0.3.1 or earlier is copied into it once and then kept.

Useful environment variables:

```text
MATRIX_INLINE_IMAGE=ghcr.io/inline-chat/matrix-inline:latest
INLINE_SIDECAR_BIND=127.0.0.1:29342
INLINE_SIDECAR_URL=http://127.0.0.1:29342
INLINE_CLIENT_STORE=/data/inline-client/inline-client.sqlite3
INLINE_CLIENT_ACCOUNT_STORE_DIR=/data/inline-client/accounts
MATRIX_INLINE_DB_URI=file:/data/matrix-inline.db?_txlock=immediate
MATRIX_INLINE_HOMESERVER_ADDRESS=http://synapse:8008
MATRIX_INLINE_HOMESERVER_DOMAIN=example.com
MATRIX_INLINE_APPSERVICE_ADDRESS=http://matrix-inline:29343
MATRIX_INLINE_APPSERVICE_HOSTNAME=0.0.0.0
MATRIX_INLINE_NETWORK_DISPLAYNAME=Inline
MATRIX_INLINE_NETWORK_URL=https://inline.chat
MATRIX_INLINE_NETWORK_ICON=mxc://matrix.org/ITxccqHQkLCnPQDouWfsPhqs
MATRIX_INLINE_BOT_DISPLAYNAME=Inline bridge bot
MATRIX_INLINE_BOT_AVATAR=
INLINE_API_BASE_URL=https://api.inline.chat/v1
INLINE_REALTIME_URL=wss://api.inline.chat/realtime
RUST_LOG=info
```

The Inline client store contains session credentials. Keep it private and back
it up with the bridge database.

Upgrades from the initial bridge release are in-place. Keep both the bridge
database and the existing Inline client store: the adapter imports the legacy
session into the per-account store, starts the new durable bucket sync from a
safe lookback, and the bridge runs a checkpointed dialog/state reconciliation
in bounded, rate-limited passes. Recent history is repaired first and older
history continues from per-room Matrix delivery checkpoints. Users should not
need to log in again or delete old rooms to recover, and an interrupted recovery
continues from its last completed chat.

### Bridge Profile

matrix-inline ships with the official Inline display name, URL, and bridge icon.
The generated config uses the Inline icon for the appservice bot. Docker keeps
the configured icon and bot avatar unless you set an override.

```yaml
appservice:
  bot:
    displayname: Inline bridge bot
    avatar: mxc://matrix.org/ITxccqHQkLCnPQDouWfsPhqs
network:
  displayname: Inline
  network_url: https://inline.chat
  network_icon: mxc://matrix.org/ITxccqHQkLCnPQDouWfsPhqs
```

For custom branding, set `MATRIX_INLINE_NETWORK_ICON`. Use
`MATRIX_INLINE_BOT_AVATAR` only when the bot avatar should be different from the
bridge icon.

## Development

Run local checks:

```sh
scripts/check.sh
```

Run a local adapter smoke test with a disposable store. Leave
`INLINE_CLIENT_STORE` unset. To check a running account, see the
[account checks](docs/smoke-test.md#local-checks).

```sh
scripts/smoke-local.sh --start-adapter
```

Run the local Matrix/appservice E2E smoke harness:

```sh
scripts/e2e-local.sh smoke
```

Local Go commands use `-tags goolm` so development builds do not require system
libolm headers.

## Documentation

- [Deployment](docs/deployment.md)
- [Operations](docs/operations.md)
- [Smoke test](docs/smoke-test.md)
- [Local E2E harness](docs/local-e2e.md)
- [systemd units](deploy/systemd)

## License

Apache-2.0. See [LICENSE](LICENSE).
