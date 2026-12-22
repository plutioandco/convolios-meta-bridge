# linkedingo (vendored)

LinkedIn messaging client from https://github.com/mautrix/linkedin `pkg/linkedingo`
(AGPL-3.0, same licence as mautrix-meta which this sidecar already builds on).

- Upstream commit: 5f7b5dc027d53326e9158fade7da886e85a7017f (2026-12-14)
- Why vendored: upstream needs mautrix v0.33, which needs `encoding/json/v2`
  (GOEXPERIMENT=jsonv2) and would move mautrix-meta and whatsmeow. The package only
  touched mautrix in two places, both removed here:
  - media.go: `event.FileInfo` replaced by a local `FileInfo` struct.
  - messages.go: `Message.MessageID()` (bridgev2 networkid) removed.
- Convolios additions, kept apart so an update can carry them over:
  - convolios.go (ours entirely): SetProxy (the account's fixed address), and the three
    reads/writes outreach needs, which upstream doesn't have: ResolveProfile (profile by
    vanity name or member id), NetworkDistance (is this person a connection yet) and
    SendInvitation (a connection request, with or without a note).
  - self.go: PlainID (the account's numeric member id, our account id).
- Everything else is byte-for-byte upstream. To update: copy the non-test .go and .json
  files from upstream (except convolios.go), re-apply the two edits above, and keep PlainID.
