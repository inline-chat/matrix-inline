# Smoke Test

Run this checklist after a fresh install, config change, or upgrade.

## Local Checks

From the repo root:

```sh
scripts/check.sh
scripts/smoke-local.sh --start-adapter
scripts/e2e-local.sh fixture-check
scripts/e2e-local.sh fixture-restart-check
scripts/e2e-local.sh fixture-thread-check
```

`fixture-check` uses a deterministic local sidecar to verify Matrix portal
creation, backfill, outbound messages, and inbound realtime delivery without an
Inline account. `fixture-restart-check` extends that coverage to bridge restart
catch-up and realtime delivery after reconnecting an existing login.

`scripts/smoke-local.sh --start-adapter` builds the adapter and checks
`/health`, `/status` and resume against a disposable store. It expects
`AuthRequired`. Leave `INLINE_CLIENT_STORE` unset for this test. If you
supply an existing store the script checks process health only, unless you
also supply the paired bridge database.

For an installed bridge, check process health from the adapter host.

```sh
curl -fsS http://127.0.0.1:29342/health | jq '.ok, .protocol'
```

Check a login with `inline-status` in your private bridge management room.
For a running adapter with a local SQLite bridge database, you can also run
the following from the matching source checkout with Go and a C compiler.
Use the bridge service user and the database paired with that adapter.

```sh
MATRIX_INLINE_BRIDGE_DB=/data/matrix-inline.db \
  MATRIX_INLINE_MXID='@alice:example.org' scripts/smoke-local.sh
```

The script reads the login in read-only mode. You can omit `MATRIX_INLINE_MXID`
if the database has only one login. It refuses to choose between multiple
matching logins. With no login it checks health only and reports `login: false`.
This avoids claiming an older unassigned session. Never copy a session
namespace into a shell command.

- `Connected` means the account has an active session.
- `Reconnecting` means the client is recovering its connection.
- `AuthRequired` or `AuthExpired` means the account needs to sign in.

## Login

1. Open a chat with the bridge bot.
2. Send `login`.
3. Choose email or phone login when prompted.
4. Enter the verification code sent by Inline.
5. Run `inline-status`.
6. Confirm the account ID and sidecar status are shown.
7. For the local E2E harness, run `scripts/e2e-local.sh live-check`.
8. For local restart validation, run `scripts/e2e-local.sh live-restart-check`.
9. Confirm `live-check` reports at least one Matrix-visible portal for a
   non-empty Inline account.

## Messaging

Verify both directions:

1. Existing Inline chats appear as Matrix rooms.
2. Recent messages appear when a room is opened.
3. Sending text from Matrix appears in Inline.
4. Sending text from Inline appears in Matrix.
5. Normal replies work in both directions.
6. Matrix edits update the Inline message.
7. Matrix redactions delete or unsend the Inline message.
8. Reactions bridge in both directions.
9. Typing notifications appear where supported.
10. Opening a Matrix room alone does not mark Inline messages read. A public
    receipt for a delivered message advances Inline only after history and
    Matrix timeline order are verified.
11. Read in Inline and confirm a private Matrix marker stops before an unread
    message or an unknown unbridged message. A manually marked-unread Matrix
    room stays marked unread.
12. Send nested formatting with emoji, then make a formatting-only edit. Confirm
    formatting and verified user mentions survive in both directions.
13. In a bridged room, reply to a message with `!inline inline-pin`, then with
    `!inline inline-unpin`. Each time, the command message is deleted, the bot
    replies `Pinned in Inline.` or `Unpinned in Inline.`, and the pin changes in
    Inline, then in the room.

## Private commands

1. In a private bridged room, choose **Reply** on an Inline reply and send
   `!inline inline-ack`. Check the acknowledgment list or use
   `inline-ack <message link>` in the management room if the command cannot
   be decrypted again. A thread fallback alone must not select a message.
2. Repeat with `set` and `clear`. Check that the selected message changes
   and that a second message's ack is unaffected.
3. Invite another Matrix user in a test room. Verify that a command returns
   only the private-room hint, without names or a thread link.
4. Read past a redacted command and its bot answer. Confirm the parent
   room and thread read positions still advance independently.
5. Have a test bot post a harmless callback. Send
   `inline-press <message link> <code>` to the bridge bot and verify one
   interaction. Edit the message and verify the old code no longer works.
6. In a disposable chat, preview `!inline inline-clear-history 30`. Check
   that no message disappears. Test a mismatched confirmation code and an
   attempt in a thread. Both must leave the chat intact.

## Media

1. Send an image from Matrix and confirm it appears in Inline.
2. Send a file from Matrix and confirm it appears in Inline.
3. Send an image or video from Inline and confirm it appears in Matrix.
4. Send a voice or audio file and confirm it appears as playable media or a
   clear unavailable notice.
5. Edit and clear an attachment caption before and after restarting the bridge.
   Confirm the Matrix media URI/encryption metadata stays unchanged.
6. Confirm oversized attachments fail explicitly and a transient download error
   can be retried.

## Rooms and Members

1. Confirm the Matrix member list includes current Inline members.
2. Confirm ghost display names match Inline users where available.
3. Create a DM using a numeric Inline user ID and a canonical username. An
   inaccessible or ambiguous lookup must not choose an arbitrary person.
4. Create a private chat and public/private workspace channels. Confirm the
   workspace, visibility and participants match the requested source intent.
5. Confirm channels are ordinary rooms and DMs remain DMs. Preview an old
   group-DM-classified channel with `inline-repair-room <chat-id>`, then apply
   explicitly and verify the room ID, message IDs and user topic are preserved.
6. Confirm accessible workspaces appear as account-scoped Matrix Spaces. A
   temporary refresh failure preserves navigation; source revocation removes
   the link without deleting independently accessible history.
7. Reply in a thread from Inline and from Matrix. Both show up under the same
   message on the other side, and no new room appears.
8. Confirm child chats that don't hang off a message keep separate rooms and
   audiences. Parent context appears only inside an authorized child, without
   overwriting a user topic.

## Restart

1. Restart the bridge and adapter.
2. For the local E2E harness, run `scripts/e2e-local.sh live-restart-check`.
3. Confirm `inline-status` returns `Connected`.
4. Confirm existing rooms keep their Matrix mappings.
5. Send a message after restart in both directions.
6. Confirm messages sent during downtime are synced after reconnect.

The local `live-check` and `live-restart-check` commands catch the common
failure where the bridge has created portal rows internally but the Matrix user
has not been invited to or joined to those rooms.

## Known Limitations

- Login requires an existing Inline account.
- Invite-code signup is not handled inside the bridge.
- DM lookup supports source IDs and canonical usernames, not phone/email search.
- A reply thread that already had its own Matrix room keeps that room.
- Emoji avatars require local artwork. Set source descriptions and workspace photos in Inline.
- Permanent room mute/unmute is supported; timed mute expiration is not.
- Calls are not bridged.

See [bridge semantics](bridge-semantics.md) for upgrade requirements, bounded
read inspection, and the supported creation/formatting/media subset.
