# meta-bridge

The on-device Meta (Instagram + Facebook Messenger) bridge sidecar for
Convolios.

- Runs locally on the user's Mac, spawned by the Tauri parent process.
- Connects to Instagram / Messenger from the user's home IP and saved
  session — **not** from a Convolios server.
- Credentials never leave the device. The Tauri parent stores cookies +
  device tokens in the macOS Keychain and hands them back to this sidecar
  on resume.
- IPC with the parent is a single Unix domain socket speaking
  newline-delimited JSON-RPC 2.0. See `rpc.go` for the protocol and
  `bridge.go` for the method list.

## Build

```
go build -o meta-bridge .
```

A debug build is fine for development. For shipped builds, Tauri's sidecar
bundler invokes `go build -ldflags="-s -w"` through the build hook to
produce a stripped binary.

## Run standalone (for protocol debugging)

```
./meta-bridge --socket /tmp/meta-bridge.sock --mock
```

`--mock` makes the bridge accept any non-empty credentials and emit a
synthetic inbound message every 45 s. Use this to exercise the full Rust →
frontend → Supabase pipeline before wiring up messagix.

The special username `challenge@me` triggers the 2FA path in mock mode.
The accepted 2FA code is `123456`.

## Implementation status

The bridge imports `go.mau.fi/mautrix-meta` and uses messagix for cookie-based
login, resume, contact discovery, inbound event handling, and outbound send.

- `Login` / `Resume`: implemented.
- Event loop / inbound messages: implemented.
- Cookie rotation: implemented via `cookies_updated` notifications.
- `SendMessage`: implemented for text DMs via messagix `SendMessageTask`
  (mirrors mautrix-meta's send path); returns the server message id as
  `external_id`. Attachment send is not offered for on-device accounts.

## Licensing

This sidecar imports `go.mau.fi/mautrix-meta` and is therefore distributed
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

The app conveys this offer to users via the in-app About / Open-source
licenses entry and the website licenses page. When cutting a release, push
this folder's exact source to the public mirror under the matching tag so the
published source corresponds to the distributed binary.
