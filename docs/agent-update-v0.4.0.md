# Agent update: matrix-inline v0.4.0

Update the existing Matrix Inline deployment to `v0.4.0`. This release embeds
`inline-client` `0.7.0` from public commit
[`fa34da11d61ad731d782a089873844973cd45935`](https://github.com/inline-chat/inline/commit/fa34da11d61ad731d782a089873844973cd45935)
and moves the Go bridge and Rust adapter from protocol version 6 to 8.
mautrix-go stays at `v0.33.0`. It needs no Inline server change.

## What changed

- Threads: Inline reply threads are Matrix threads, both ways, with their
  history in order. Open one from Matrix with `inline-open-replies`.
- Commands: see or set acks, pin and unpin, press a bot's buttons, and clear a
  chat's history. See the [command table](../README.md#commands).
- Delivery: one message that Matrix refuses, or a file over the homeserver's
  size limit, no longer stops every other chat. A slow send holds up only its
  own room. Large events no longer drop the connection.
- Recovery: edits made while a chat was hidden and replies deleted while the
  bridge was offline are corrected in Matrix.
- Rooms: people can rename group chats and remove members from Matrix. The
  bridge undoes a change that Inline refuses. Changing the emoji at the start
  of a room name changes the chat's icon.
- Messages: several reactions per person, `/me`, superscripts, horizontal rules
  and collapsible sections. Long messages keep their buttons. Oversized photos
  and MOV or M4V videos arrive as files.
- New config, all off by default: `bridge_presence`, `emoji_avatar_dir` and
  `workspace_avatar_in_rooms`, plus mautrix's `direct_media`. See
  [operations.md](operations.md).

## Safety rules

- Preserve the existing data directory. Do not delete or recreate
  `matrix-inline.db`, `inline-client.sqlite3`, or `inline-client/accounts/`.
- Back up the whole data directory before updating.
- Stop the bridge before replacing it. The bridge and adapter must come from
  the same release; the published container has both.
- Use the versioned `v0.4.0` image tag or the immutable digest recorded on the
  GitHub release, not `latest`.

## Before you start it

Version 0.3.1 and earlier reset the settings under `network` in `config.yaml` at
every start. Now they are kept and take effect, so check them first:

- Enter your own values again, such as `dm_only`, `hidden_dialogs` and the name
  templates. A template or `hidden_dialogs` value that isn't valid now stops the
  bridge at startup.
- In Docker, `MATRIX_INLINE_NETWORK_DISPLAYNAME`, `MATRIX_INLINE_NETWORK_URL` and
  `MATRIX_INLINE_NETWORK_ICON` now work. Remove old values you don't want.
- Set `appservice.bot.avatar` again if you use your own. It was reset too.
- Leave free disk space for a second copy of each client store.
- If ghosts have never appeared, look at the user pattern in
  `registration.yaml`. One that 0.3.1 generated from existing tokens can read
  `@inline_\.+`, which matches nobody. Correct it to `@inline_.+` and load it on
  the homeserver again. The bridge doesn't rewrite an existing file.

## Update

```sh
export MATRIX_INLINE_IMAGE=ghcr.io/inline-chat/matrix-inline:v0.4.0
docker compose pull
docker compose up -d
```

## Verify

```sh
docker compose ps
docker compose logs --tail=300 matrix-inline
```

Confirm `/health` reports adapter protocol `8` and a non-empty event
generation, then run `inline-status` in the bridge management room and the
[smoke checklist](smoke-test.md).

On the first start:

- The adapter copies each `<name>.sqlite3` client store to `<name>.v1.sqlite`.
  Logins stay signed in, and the old files stay for a rollback.
- Rooms get their new features and levels at their next sync. The bridge also
  compares each visible chat with Matrix once, so some missed edits can appear.
- Don't wait for `Completed one-time Inline bridge state recovery` when coming
  from 0.3.0 or later. It doesn't run again.

In workspace rooms made by an older release, a room admin should review who can
delete other people's messages. The bridge only takes back rights it recorded
giving, and older releases kept no record.

## Roll back

Stop the bridge, restore the backup of the whole data directory and start the
previous image. An older release still starts on the old client stores, but it
doesn't get anything that happened after the upgrade, and 0.3.1 resets the
`network` settings again. Restore the backup before you upgrade a second time
too, as the adapter keeps using the store it copied the first time.
