# X bridge contract: sidecar (Go) <-> device stack (Node) <-> app (React)

Owner: X bridge chat. Written 18 Dec 2026. Both sides are built against this file. If code must differ, change this file first.

## 0. Rules that never bend
- The X Chat passcode (4 digits) is typed once in the connect flow. Each time the user presses the button = exactly ONE
  `Recover` call. No loop, no automatic retry, no retry on timeout. It lives in memory only: never logged, never written to disk,
  never put in an event, a state blob, a credential or an error message. It travels app -> localapi (this device) -> sidecar (unix socket).
- Never call: library `Logout`, `AddXChatPublicKey`, juiceboxgo `Register` / `Delete`. We never create or replace keys.
- Never log cookies, keys, passcode, message text. Library log level stays above trace (trace prints passcode-derived keys).
- Tests never touch the network and never use a real account.

## 1. Identity and id rules (the no-duplicates rules)
- account_id = X numeric user id (`^\d{1,20}$`).
- thread_id is always the LEGACY form: 1:1 = `<low>-<high>` (numeric order), group = bare digits. X Chat ids are mapped:
  `a:b` -> `a-b`, `g123` -> `123`. Never emit `a:b` or `g123`.
- external_id = `x:` + legacy message id (snowflake), or `x:` + X Chat sequence id. Always the `x:` prefix.
- Party.handle = numeric user id. Party.username = @handle without `@`. Party.name = display name. Party.avatar_url (23 Dec) =
  their picture link as `contact` gives it, never ours: the inbox can name someone before the message that adds them.
- DM: `other_party` is always set (the other user's numeric id), also on outbound.
- Every id that points at a message has the `x:` form too: `reply_to_id`, and the targets of reaction / edit / delete events.
- thread_kind `dm` or `group`; `thread_name` for groups when X gives one.

## 2. RPC (JSON-RPC over the unix socket, same framing as today)

### login
`{channel:"x", cookies:{auth_token, ct0, twid?, ...}, user_agent?, keys?: XKeys, state?: {db?: <store file name>}}`
- `state.db` (added 18 Dec): on a reconnect the server puts the account's last store in the data dir first. Loaded as resume does
  (missing = empty): conversation keys kept, the cached session in it ignored (login always loads the page once). After login
  (and after x_passcode) `export_store` returns the merged store, so the worker's `resume` reuses that session: `full:false`.
- `user_agent` is not sent by the server today: empty = the login window's UA (commands.rs LOGIN_WEBVIEW_USER_AGENT), never the library's.
- One page load (LoadMessagesPage), who-am-I, then GetPublicKeys(self) + juicebox CheckRegistration (burns no guess).
- XKeys = `{secret_key: <b64>, signing_key: <b64>, signing_key_version: <string>}`.
- Result (LoginResult plus two fields):
  `{status, channel:"x", account_id, username, display_name, avatar_url, cookies, xchat, keys?}`
  - status `success`: session is good and nothing more is needed. `xchat` says why:
    - `ready`: the keys passed in still match the account (same signing key version / public key). `keys` echoed back.
    - `not_set_up`: the account has no X Chat keys. Connects without keys (old chats only).
    - `locked`: X Chat has no guesses left. Connects without keys.
  - status `pin_required`: X Chat is set up and we hold no matching keys. The connector stays alive in this process,
    waiting for `x_passcode`. Nothing else runs (no socket, no polling).
  - status `token_invalidated`: X says the session is dead: its own error 32 ("could not authenticate you"), nothing
    else. A bare 401 or 403 without X's code is NOT a dead session (X answers that way on a bad day too): back off and
    report "waiting", never `token_invalidated`.
  - status `restricted`: account locked or suspended (63, 141 on session, 326, /account/access). `detail` = short code.
  - status `rate_limited`: 88 / 429.
  - Anything else: RPC error (-32000), the connect says "couldn't finish, try again".
- `cookies` in the result = the jar after the page load (ct0 can change).

### x_passcode (new method)
`{account_id, pin?: "1234", skip?: true}`
- Only valid while a login is waiting (`pin_required`). Otherwise -32602.
- `pin` must match `^[0-9]{4}$`, checked before anything else (a malformed string would burn a guess): else -32602.
- With `pin`: ONE `Recover(ctx, pin, "")`. Result:
  - `{status:"success", keys: XKeys}`
  - `{status:"wrong_pin", guesses_left: <n>}` (n >= 1). The login keeps waiting; the user may type again.
  - `{status:"locked"}` (0 left). The login finishes WITHOUT keys.
  - `{status:"not_set_up"}` if the registration vanished meanwhile. Finishes without keys.
  - Network or realm failure: RPC error -32000 with `data.reason:"xchat_unreachable"`. The login keeps waiting. Nothing retried.
- With `skip:true`: `{status:"skipped"}`. Finishes without keys.
- The passcode string is zeroed/dropped right after the call.
- One check at a time: a second `x_passcode` while one is running is refused (-32000, `data.reason:"busy"`) and is
  never a second try.
  ADDED 19 Dec: one at a time for the whole helper, not per sign-in. A new `login` that replaces the waiting one while
  a check is still on its way gets `busy` too, until that check has ended.
- Time: the helper answers by itself in under 75 s, always (the stack waits 90 s, X_BRIDGE_WAIT_MS in
  server/src/api/bridge.ts, and stops the process when that ends; the connect window waits 100 s). The steps that
  spend no try get at most 15 s; the one `Recover` starts only with 60 s left (its three phases wait up to 20 s each). Out of time before the try:
  `xchat_unreachable`, no try spent.
- `login` answers by itself in under 75 s too.

### resume
`{channel:"x", account_id, cookies, user_agent?, keys?: XKeys, state:{db?: <store file name>, sg?, x?...}, linked_at}`
- Result `{status:"resumed", full: <bool>, username, display_name, avatar_url}`; or status `token_invalidated` | `rate_limited`.
  `full` = true when the X page had to be loaded again (no usable cached session).
- Account id from the session must equal `account_id`, else `token_invalidated`.
- A restricted account resumes and then reports `account_status {state:"restricted"}`.
- `keys` absent = keyless mode: legacy transport only. See 4.

### begin_events `{account_id, backfilled}` (unchanged)
Start = live transports + import. `backfilled:false` -> first import of every conversation (paced). `true` -> only what changed.

### send_message (unchanged shape)
`{account_id, thread_id, text, client_id, reply_to_id?, reply_text?, attachment?{data,mime,name}, new_chat?, queued?}`
- `thread_id` is the legacy form. A new 1:1 chat arrives as `<low>-<high>` too (the server builds it from the two ids).
- Result `{external_id:"x:<id>", thread_id:<legacy form>, sent_at, attachment?}`.
  ADDED 23 Dec: a sent file's `attachment` can come with no `media_ref` (X Chat's unencrypted upload, or X's answer with no
  link yet). The server stores it anyway, from the bytes it just sent (sync/bridge.ts `held`, media.ts cacheSentMedia).
- Errors use the existing kinds: safeguard wait -32010 (`retry_after_ms`), provider said no -32011 (`reason`), never left -32012.
  Reasons (snake case, prefix `x_`): `x_refused`, `x_cannot_message` (recipient doesn't accept DMs), `x_encrypted_needs_passcode`
  (X Chat conversation and no keys), `x_too_long`, `x_media_rejected`, `x_rate_limited`, `x_restricted`, `not_connected`.
- ADDED 19 Dec: -32010 with `reason:"x_chats_not_listed"`, `retry_after_ms:30000`: keys are held and X Chat has not
  listed its chats yet (first catch-up not in), so a plain send could land in a chat that is encrypted. It is held, spends
  no send limit, and the server sends it again after the wait. Without keys (passcode skipped) nothing is held.
  House reasons shared with the other channels (never left, -32012): `invalid_chat` (not a conversation of this account),
  `not_sent` (nothing to send), `upload_failed`. `x_encrypted_needs_passcode` has both kinds: -32012 when we hold no key
  (nothing left), -32011 when X refused the message for its key version after the one refresh.
- ADDED 19 Dec, accept on reply: a send into a chat that is still a message request (X's `trusted:false`; its messages carry
  `platform_status:"pending"`) accepts the request first: one POST, about 1.5 s, then the message. X takes no reply before the
  accept (the send answers 349, real X 19 Dec 2026). Only a send does it, after every check and safeguard passed and before
  an upload. X's 279 to the accept means accepted already, and the send goes on. A failed accept: nothing of the message left.
  -32011 `x_cannot_message` (X said no; counted as a refusal), -32011 `x_restricted`, -32010 (X's rate limit), -32012
  `not_connected` (session dead), -32012 `not_sent` (no answer, 5xx, 130, 131: may be sent again; a second accept is harmless).
  141 to the accept = this account is X Chat only: the send goes the encrypted road, as a 141 to a send does.
- ADDED 19 Dec, how a send goes with keys held (find 8, real X 19 Dec: a reply into a chat X Chat listed, with no key on
  X's side, failed `x_encrypted_needs_passcode`). A chat X Chat lists (and any chat once legacy is off) goes through X Chat:
  1. we hold the chat's key: encrypted;
  2. X has a key for the chat that we can't open (a key change listed or seen, a message sealed with a key version, a key
     sealed for another of our key versions): -32012 `x_encrypted_needs_passcode`. Never unencrypted;
  3. X's own data of the chat, asked for this send or seen while the socket stayed up (10 min at most), shows no key: X
     Chat's unencrypted message (the library's `SendUnencryptedMessage`; x.com's composer calls it "Unencrypted message").
     One more look at what we know right before the POST: a key seen since stops it (-32012 `not_sent`);
  4. X did not give the chat's data: -32012 `not_sent`, never unencrypted on a guess (X's rate limit to the ask: -32010).
  In 3 a file goes up the legacy way (nothing sealed) and is named by X's media key: images, gifs and videos only, any
  other file is -32011 `x_media_rejected` before anything is asked of the chat.
  Accept on reply works there too: X Chat's own accept (`AcceptMessageRequest`, one request naming the other user), about
  1.5 s, then the message, with the error kinds of the legacy accept. A request is what X Chat's newest word on the chat
  says (the inbox item's newest event, a live message), else legacy's `trusted:false`. A group request is not accepted there.
- X Chat replies carry the quote (CHANGED 23 Dec, was: ignored since 18 Dec). Its reply preview names the replied-to
  message's uuid, sequence id and sender; `reply_to_id` carries only the sequence id, so the helper keeps the uuid and
  sender of every X Chat message it fetches or sends (the newest 5000, x_chat.go `remember`), adds the sender's name and
  `reply_text` (the server's words of it), and sends that in the one send request. A message it has not seen since it
  started (an old one, after a restart) goes as text alone, with success, as on LinkedIn: no extra request to X to look
  it up. Legacy sends carry the reply by its id.
- `mentions` / `mention_labels` are ignored: on X a mention is `@username` in the text.

### fetch_history (unchanged shape)
`{account_id, thread_id, before_id?, before_ms?, cursor?, count}` -> `{count, has_more, cursor?}`. Messages arrive as history events.

### download_media `{account_id, media_ref}` -> `{data, mime, name?}`
- `media_ref` forms (opaque to the server): JSON for an X Chat attachment (conversation id, media hash key, key version,
  attachment key info), JSON for a legacy attachment (url), and a bare `https://` URL on X's own media hosts
  (ton.twitter.com, ton.x.com, pbs.twimg.com, video.twimg.com) for rows imported by the old paid API route.
  Any other host: refused.
- ADDED 19 Dec (find 9): an X Chat attachment with no key version and X's own link is a file of an unencrypted message
  that came through X Chat (the library leaves the key version out only on plaintext): fetched by that link the legacy
  way. With a key version it is always opened with the conversation key, never fetched plain.
- ADDED 20 Dec (live find): an attachment's `size` in an event is what X says, and for an X Chat file sent from X's
  own site that is the sealed length (the file plus 24 bytes and 17 for each 1,024). Nothing tells the two apart
  before the file is opened, so the event keeps X's number and the stack stores the file's own length when it
  fetches it (sync/media.ts fetchPendingMedia). What the bridge sends carries the file's own length.

### export_store `{account_id}` -> `{name:"x-<account_id>.json", data:<b64>}` or `{none:true}` when there is nothing to keep
- Holds conversation keys (per conversation, per key version) and the cached X session. Never the account's own keys, never cookies, never the passcode.
- At resume the server writes the last sealed copy to `<data-dir>/<state.db>`. A missing or unreadable file is not an error: start empty.

### delete_for_me `{account_id, thread_id, external_id}` -> `{ok:true}` (ADDED 23 Dec)
- X's own "Delete for you": the message leaves the user's copy of the chat, sent or received. The other side keeps
  theirs. Never delete for everyone: X Chat's `DeleteForAll` stays false (`x_never_test.go` holds both calls to their lines).
- A chat with keys: X Chat's signed delete (twittermeow messaging.go `DeleteXChatMessage`, for self). Every other chat:
  legacy GraphQL `DMMessageDeleteMutation` (messaging.go `DeleteMessageForMe`), as mautrix-twitter routes it
  (handlematrix.go `HandleMatrixMessageRemove`). Legacy answering 141: the same delete through X Chat.
- One action from the budget (§7), taken once the call can go out. Errors as a send: -32010 held (action budget, X's rate
  limit, X Chat's chat list not in yet), -32011 `x_restricted` | `x_refused`, -32012 `invalid_chat` | `invalid_message` |
  `not_connected` | `x_encrypted_needs_passcode`, -32000 not known whether it landed (the stack asks again).
- Other channels answer -32011 `delete_unsupported`.

### group_members `{account_id, thread_id}` -> `{members, left}` (ADDED 23 Dec)
- The composer's "@" list for a group, from what the helper already holds: the legacy inbox's participants and X Chat's
  participant, member and admin lists minus its removed users, whichever came last (a page without a list keeps the last
  one). Nothing is asked of X. Each member: `{token, handle}` = their user id, `name`, `username` (no "@"), `self`.
- A group not listed yet: `{members:[]}` (the stack offers who wrote there). A group the account left: `left:true`. A 1:1:
  `{none:true}`.

### find_person `{account_id, by, value}` -> `{handle, name?, username?}` | `{none:true}` | `{none:true, closed:true, handle, name?, username?}` (ADDED 28 Dec)
- Who an "@name" is, asked before a first message to someone the stack has never seen. `by` is `"username"`; `value` is
  the name, with or without "@". Only an exact match, upper or lower case, is an answer. `handle` is what `send_message`
  takes and their messages carry.
- `closed`: there is such a person, and this account can't start a chat with them. `handle` is still there, for a chat
  they already have.
- X: the people search of "New message" (legacy REST), then x.com's own "may this account message them" (legacy REST,
  `dm/permissions`). Someone already in the inbox, or the account itself, isn't asked about.
- Instagram: the search box of "New message". LinkedIn: the profile by its name; anyone who isn't a first-degree
  connection is `closed`, as LinkedIn refuses the message and a refusal counts towards the pause. When LinkedIn doesn't
  say whether they are one, the answer is the person, and the send finds out.
- One lookup, one person, because the user asked. Each request comes out of the account's read limit and never waits for
  it: with none left, or the channel answering "too many", -32010 (`retry_after_ms`). The whole of it takes 25 s at most.
  Other errors as a send. Channels with no lookup (WhatsApp, Messenger), and any other `by`: -32601.
- `send_message` takes `to_person:true` (Instagram only, ignored elsewhere): `thread_id` is the person's id and the stack
  knows of no chat with them. If Instagram has none either, a text goes to the person and Instagram makes the chat. A
  file doesn't: it answers `instagram_thread_not_found`, as without the flag. Such a send counts as a new chat, whatever
  `new_chat` says.

### Not in v1 (answer as the other channels do for "unsupported")
react, edit, unsend (for everyone), set_mute, set_viewing (no-op), mark_read (no-op success), list_chats, fetch_latest, avatar.
Accepting, declining or deleting a message request as its own action (a reply accepts, as on x.com; nothing else does).
logout = drop our copy only (never X's logout).

## 3. Events (unchanged shapes from events.go)
- `message_received` (Message). `encrypted:true` for every message that came through X Chat, sealed or not (nothing reads
  it yet). History flag as today.
- `message_edited`, `message_deleted`, `reaction` for what the transports deliver (inbound only).
- `contact` `{handle, name, username, avatar_url, source:"profile"}` for every user seen (deduped in memory).
- `chat_state` `{thread_id, name}` for group names.
- `receipt` `{thread_id, external_ids:["x:<last read id>"], type:"read_self"|"read", from, at, read_up_to}` (ADDED 23 Dec):
  how far a chat is read on X. `read_self` = this account read it (on X's app or x.com), so those messages clear here;
  `read` = the other person did. From X's read events (legacy conversation_read, X Chat mark-read, live and on X Chat
  pages) and from the inbox's last read id. This account's newest is kept per conversation and sent after each page's
  messages (inbox, conversation and history pages, and X Chat pages; an X Chat page with a newer one of ours sends it
  even with no message); the stack keeps it per chat (059), so a message older than it that comes later is read too.
  A read of someone else's on an X Chat page is not sent. Inbound only: nothing is sent to X (ANTI_BAN T4).
- `cookies_updated {cookies}` after any page load that changed the jar.
- `sync_progress {backfill:"complete"}` once the first import is done; `sync_progress {state:{...}}` for small non-secret cursors
  (polling cursor, max handled sequence id, safeguards `sg`). Nothing secret goes in `state`: it is stored unsealed.
- `account_status`:
  - `connected`
  - `waiting` reason `disconnected` | `rate_limited`
  - `needs_user` reason `token_invalidated` (dead session), `xchat_passcode_needed` (keys missing or no longer matching
    and the account now needs them: legacy answered 141 "X Chat only", or encrypted events arrive that we can't open,
    or the account's key version changed)
  - `restricted` reason `x_locked` | `x_suspended` | `x_restricted`, `detail` short.

## 4. Keyless mode (no keys: not set up, locked, or skipped)
- Legacy transport only (inbox + polling). Old unencrypted chats read and send as today.
- Encrypted conversations: no messages emitted, sends fail `x_encrypted_needs_passcode`.
- With keys held: `send_message` above says how a send goes (encrypted, unencrypted through X Chat, or not at all).
- The moment the account needs keys (see `xchat_passcode_needed` above) -> `account_status needs_user`. The card says
  "Sign in again"; the connect flow then asks for the passcode.

## 5. Credential and state on the device (server side)
- Credential (sealed, provider `chat_bridge`, external = X user id):
  `{channel:"x", cookies, x_keys?: {key}, store?: {key, name}, consent, linked_at, revoked?}`
- `sync_state` stream `device`, cursor `{backfilled, state:{sg, x:{...}}}`.
- CHANGED 18 Dec: the API cannot open an old credential (only the worker can), so the account's own keys live in their own sealed
  file, like Messenger's device store: `u/<user>/bridge/x-<id>/keys` sealed with the user's key. The credential carries
  `x_keys: {key}` (where the file is), never the keys. Reconnect: the API finds the file by the `twid` cookie's id, opens it,
  passes `keys` to `login`; `xchat:"ready"` means no passcode step. The worker opens the same file and passes `keys` to `resume`.

## 6. API actions (provider-admin, on this device)
- `meta_connect {channel:"x", cookies, consent}` ->
  `{status:"success", accountId, xchat}` | `{status:"pin_required", loginId}` | `{status:"token_invalidated"}` |
  `{status:"restricted", detail}` | `{status:"rate_limited"}` | `{error, code?}`
- `x_passcode {loginId, pin}` or `{loginId, skip:true}` ->
  `{status:"success", accountId, xchat:"ready"}` | `{status:"wrong_pin", guessesLeft}` |
  `{status:"success", accountId, xchat:"locked"|"not_set_up"|"skipped"}` | `{status:"expired"}` | `{error}`
- `x_passcode {loginId, cancel:true}` (the connect sheet closed) -> `{ok:true}`; the waiting process stops. If a passcode is with
  the sidecar at that moment, it finishes that one check, then stops, and its answer is `{status:"expired"}`. Not rate limited.
- `x_passcode` errors with a code: `busy` (a check is running: the second press is never a second try), `bad_request` (not 4
  digits: never reaches the sidecar), `xchat_unreachable` (the key service didn't answer, or the call timed out: the login keeps
  waiting, nothing is tried again), `rate_limited` (the API's own attempt limit, pin only).
- The waiting login is held in memory for 10 minutes (one per user), then its process is stopped. A wrong passcode or an
  unreachable answer starts the 10 minutes again.
- An X account with no sign-in (moved from the paid API): the worker records `x_moved` (sync/bridge.ts X_MOVED), health
  `needs_reconnect`.

## 7. Pacing (first numbers; docs/ANTI_BAN.md has an X section with them)
- One page load per connect; cached session reused on restart (library limits: 24 h since save, 48 h since init).
- Legacy polling 60-120 s jittered (library). Websocket reconnect backoff 1 s -> 5 min (library).
- First import: inbox pages one at a time, 2-4 s apart; per conversation at most one page (50) at import, 3-6 s apart; older on demand.
  ADDED 18 Dec: this holds for BOTH transports. X Chat's first import = its inbox snapshot (2-4 s between pages), then one
  page (50) per conversation it is a member of. The per-conversation pages of both transports go through ONE gate
  (`importGate`): one import request per 3-6 s in total, never two streams side by side.
- ADDED 18 Dec, no doubles: legacy feeds nothing (inbox, import, polling) before X Chat's first catch-up has learned which
  chats it owns (`waitCaught`, gives up after 20 min; at once when keyless). A chat X Chat owns is never fed by legacy.
- ADDED 18 Dec: `backfill: complete` goes out only when both imports ended whole. One cut short (rate limit past the tries,
  dead session, restricted, 3 unclassified failures in a row) = no complete, the next start imports again.
  ADDED 19 Dec: also cut short = an older inbox page X never answered, twice (offline, asleep, out of time). An X Chat
  catch-up still not in after 20 min = no complete from the plain import; X Chat sends it itself if its import ends
  whole later in the same run. The encrypted import's rate-limit wait is its own status source (`chat_import`).
- ADDED 19 Dec: an X Chat reconnect asks from the saved checkpoint only (never the processor's own mark); a gap repair
  sends what the chat missed after its own last handled event, up to the last catch-up as history, newer as live.
- ADDED 19 Dec: upload status asks are at least 1 s apart, whatever X says. X's answer bodies are never logged (the
  library's two "Request failed" lines are replaced by ours without the body).
- fetch_history: one page per call; the server already caps pages per day.
- Sends: Safeguards limits for "x" (per minute / hour / day, new-chat quiet period) in safeguards.go; server CAPS.x.
- 429 / 88: honour reset headers, report `waiting rate_limited`, never hammer.
