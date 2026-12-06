# Agent update: matrix-inline v0.3.0

Update the existing Matrix Inline deployment to `v0.3.0`. This release embeds
`inline-client` `0.7.0` from public commit
[`a3c19c1ed13c4bf6e1dcbb4370b3b6e6cdb2289d`](https://github.com/inline-chat/inline/commit/a3c19c1ed13c4bf6e1dcbb4370b3b6e6cdb2289d),
moves the Go bridge and Rust adapter to protocol version 6, and upgrades
mautrix-go from `v0.28.0` to `v0.33.0`. It needs no Inline server change.

## What changed

- Delivery: connect is retried with backoff; a failing event is replayed with
  backoff instead of blocking the login silently; event types from a newer
  adapter are logged and skipped; messages sent from Matrix no longer come back
  as edits.
- Rooms advertise only what Inline accepts. Long text fits both ways. Send and
  login failures carry a clear reason.
- Formatting: quotes, lists, headings, locations, contact cards, bot buttons
  (URL buttons as links), forwards, stickers, GIFs, voice waveforms, link
  previews and thread links.
- Media: HEIC, AVIF and WebP become JPEG; photo metadata, including GPS, is
  stripped before upload.
- Rooms: a left room stays left until a new message; workspace admins can
  delete others' messages; pinned chats are favourites both ways; low priority
  archives the Inline chat; workspace Spaces and the account profile get their
  Inline photos.
- New config, all off or unchanged by default: `dm_only`,
  `mute_channels_by_default`, `archive_to_low_priority`, `displayname_template`,
  `chat_name_template`, `workspace_name_template`. See
  [operations.md](operations.md).

## Safety rules

- Preserve the existing data directory. Do not delete or recreate
  `matrix-inline.db`, `inline-client.sqlite3`, or `inline-client/accounts/`.
- Back up the whole data directory before updating.
- Stop the bridge before replacing it. Protocol 6 needs the bundled bridge and
  adapter from the same release; the published container has both.
- Use the versioned `v0.3.0` image tag or the immutable digest recorded on the
  GitHub release, not `latest`.
- On first start, mautrix migrates the bridge database from schema v29 to v33.
  The new schema stays readable by `v0.2.x`, but keep the backup until the
  update is verified.

## Update

```sh
export MATRIX_INLINE_IMAGE=ghcr.io/inline-chat/matrix-inline:v0.3.0
docker compose pull
docker compose up -d
```

## Verify

```sh
docker compose ps
docker compose logs --tail=300 matrix-inline
```

Confirm `/health` reports adapter protocol `6` and a non-empty event
generation, then run `inline-status` in the bridge management room and the
[smoke checklist](smoke-test.md). Events stored by the old adapter replay under
protocol 6; watch the acknowledgements advance.

Existing Inline ghost avatars re-upload once, because their IDs no longer
include signed URL parameters.
