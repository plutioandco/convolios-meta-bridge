# meta-bridge (chat-bridge)

The chat bridge for WhatsApp (whatsmeow), Instagram and Messenger (mautrix-meta's messagix), and X
(mautrix-twitter's twittermeow; `x*.go`). One process
holds one person's connection, like one of their devices, and speaks newline-delimited JSON-RPC 2.0 over a
Unix socket (`rpc.go` for the protocol, `bridge.go` for the methods).

The app ships it (`externalBin` `binaries/meta-bridge`, built by `scripts/build-sidecars.sh`), and the
device's stack runs one per account (`server/src/sync/bridge.ts`; `BRIDGE_BIN` is set in
`src-tauri/src/local_stack.rs`). Sessions are sealed with the user's key.

Behaving like a person's own device (send spacing, caps, backoff) lives in `safeguards.go`; the plan is
`docs/CHATS_PLAN.md` and `docs/ANTI_BAN.md`.

## Build

```
go build -o meta-bridge .
```

Flags: `--socket <path>` and `--data-dir <dir>` (both required), or `--versions` to print the chat
libraries this binary was built with, as JSON. Tests: `go test ./...`.

## Methods

`login`, `resume`, `wa_link` / `wa_cancel_link` (WhatsApp's QR or phone-code link), `x_passcode` (X's chat
passcode: one check, or skip), `begin_events`,
`send_message`, `mark_read`, `react`, `edit`, `unsend`, `set_mute`, `set_viewing`, `fetch_history`,
`download_media`, `avatar`, `group_info`, `export_store`, `logout`, `exit_ip`, `health` (dispatch in
`rpc.go`). Events go back as notifications (`events.go`); rotated cookies as `cookies_updated`.

`exit_ip` returns the public address this process's traffic leaves from, read from
`https://www.cloudflare.com/cdn-cgi/trace` (`bridge.go`). On the device that is the user's own connection. The stack
calls it on each connect and records it in the account's history on the device (`log_account_connect`), with a
warning in its log when it changed (`server/src/sync/bridge.ts`).

## Licensing

This sidecar imports `go.mau.fi/mautrix-meta` and `go.mau.fi/mautrix-twitter` and is therefore distributed
under the **GNU AGPL-3.0** — see the `LICENSE` file in this folder. The
Convolios parent app remains proprietary: the IPC boundary (this JSON-RPC
socket) is a separate-program boundary per the FSF's own AGPL FAQ, so only
**this folder's** source is AGPL, not the rest of Convolios.

### Corresponding-source obligation

The Convolios app bundles a compiled `meta-bridge` binary, so AGPL requires
that users of the app can obtain the corresponding source for this folder.
Because the main `convolios` repo is private, that source is published
separately:

- Public mirror: `https://github.com/plutioandco/convolios-meta-bridge`
  (this folder, kept in sync with each shipped release tag).

When cutting a release, push this folder's exact source to the public mirror
under the matching tag so the published source corresponds to the distributed
binary.
