package main

import "time"

// Normalized events. Every connector (WhatsApp, Instagram, Messenger) emits
// the same shapes so the Rust parent and the backend handle one contract.
// Wire format: JSON-RPC notification `event` with
// {type, account_id, channel, payload}.

const (
	EvAccountStatus = "account_status"
	EvMessage       = "message_received"
	EvMessageEdit   = "message_edited"
	EvMessageDelete = "message_deleted"
	// EvMessageKept: someone tapped "Keep" on a disappearing message (or undid it).
	EvMessageKept    = "message_kept"
	EvReaction       = "reaction"
	EvReceipt        = "receipt"
	EvChatState      = "chat_state"
	EvCookiesUpdated = "cookies_updated"
	EvLinkCode       = "link_code"
	EvSyncProgress   = "sync_progress"
	EvConnState      = "conn_state" // Messenger/Instagram connection state to keep for the next resume
	EvContact        = "contact"
	// EvHandles: who "@tokens" in message text are, sent unasked (WhatsApp: the account's own
	// tokens on every connect). Payload Handles.
	EvHandles = "handles"
)

// Mention: who a "@token" in a message's text points at. The text stays exactly as the provider
// sent it; the server names the token when it shows the message. Username: the member's Instagram
// username (group_members), which is what "@" is followed by when they are mentioned there.
type Mention struct {
	Token     string `json:"token"`  // exactly what follows "@" in the text (WhatsApp: the JID's user part)
	Handle    string `json:"handle"` // same forms Party uses; a group's JID for a group mention
	AltHandle string `json:"alt_handle,omitempty"`
	Username  string `json:"username,omitempty"`
	Name      string `json:"name,omitempty"` // address book beats push name; a group's subject
	Self      bool   `json:"self,omitempty"` // the account's own user
}

// Handles is the EvHandles payload and the resolve_handles result.
type Handles struct {
	Handles []Mention `json:"handles"`
}

// ContactInfo names a person (address-book or push name) and where their
// picture is, so the owner can fill in names and profile pictures.
type ContactInfo struct {
	Handle    string `json:"handle"`
	AltHandle string `json:"alt_handle,omitempty"`
	Name      string `json:"name,omitempty"`
	Source    string `json:"source,omitempty"` // address_book | push_name | profile
	Username  string `json:"username,omitempty"`
	AvatarURL string `json:"avatar_url,omitempty"`
}

// Health states (CHATS_PLAN §3.1 item 14). Never mixed up:
//   - connected: live.
//   - waiting: network/provider trouble; we retry, the user does nothing.
//   - needs_user: logged out, checkpoint, challenge, consent, passkey; the
//     user must act (Reconnect / verify in the app). No automatic login retry.
//   - restricted: temporary ban, reach-out time-lock, suspension. Outbound
//     pauses until `until`; no login retries.
const (
	StateConnected  = "connected"
	StateWaiting    = "waiting"
	StateNeedsUser  = "needs_user"
	StateRestricted = "restricted"
)

type AccountStatus struct {
	State  string     `json:"state"`
	Reason string     `json:"reason,omitempty"`
	Detail string     `json:"detail,omitempty"`
	Until  *time.Time `json:"until,omitempty"`
	// NewChatsBlockedUntil is set while WhatsApp's reach-out time-lock is
	// active: replies still work, new conversations don't.
	NewChatsBlockedUntil *time.Time `json:"new_chats_blocked_until,omitempty"`
}

type Party struct {
	Handle string `json:"handle"`
	// AltHandle is the other identifier for the same person (WhatsApp: the
	// phone number when Handle is a LID).
	AltHandle string `json:"alt_handle,omitempty"`
	Name      string `json:"name,omitempty"`
	Username  string `json:"username,omitempty"`
	// AvatarURL (X): their profile picture link, as the contact event gives it, so the
	// message that brings someone new brings their picture too.
	AvatarURL string `json:"avatar_url,omitempty"`
}

type Attachment struct {
	Kind     string `json:"kind"` // image, video, audio, voice, document, sticker, gif, location, contact, link, unsupported
	Mime     string `json:"mime,omitempty"`
	Name     string `json:"name,omitempty"`
	Size     int64  `json:"size,omitempty"`
	Width    int    `json:"width,omitempty"`
	Height   int    `json:"height,omitempty"`
	Duration int    `json:"duration_s,omitempty"`
	URL      string `json:"url,omitempty"` // direct CDN URL when the provider gives one (expires)
	// MediaRef is opaque to everything but this sidecar: pass it back to
	// `download_media` to get the bytes (decrypting / re-requesting as needed).
	MediaRef string `json:"media_ref,omitempty"`
	Caption  string `json:"caption,omitempty"`
	// Share: a post, reel, story or link (Kind "share"); see share.go.
	Share *Share `json:"share,omitempty"`
}

type Message struct {
	ExternalID string       `json:"external_id"`
	ThreadID   string       `json:"thread_id"`
	ThreadKind string       `json:"thread_kind"` // dm | group
	ThreadName string       `json:"thread_name,omitempty"`
	Direction  string       `json:"direction"` // inbound | outbound
	Sender     Party        `json:"sender"`
	OtherParty *Party       `json:"other_party,omitempty"` // DMs: the person on the other side
	BodyText   string       `json:"body_text,omitempty"`
	SentAt     time.Time    `json:"sent_at"`
	Attach     []Attachment `json:"attachments,omitempty"`
	ReplyToID  string       `json:"reply_to_id,omitempty"`
	QuotedText string       `json:"quoted_text,omitempty"`
	// History is true for backfill and offline replay: store it, but don't
	// notify or auto-read.
	History bool `json:"history,omitempty"`
	// PlatformStatus mirrors the provider's own request folder into our Gate:
	// "" (no signal), "pending" (message requests), "blocked".
	PlatformStatus string `json:"platform_status,omitempty"`
	IsKnownContact bool   `json:"is_known_contact,omitempty"`
	Encrypted      bool   `json:"encrypted,omitempty"`
	Unsupported    string `json:"unsupported,omitempty"` // provider type we can't render yet
	// Content: something sent that isn't text or media (a poll, an event, a place, a contact).
	// Activity: something that happened in the chat (a call, a pin, a member change). Both are
	// data; the server words them the same for every channel (server/src/core/messageKinds.ts).
	Content  *Content  `json:"content,omitempty"`
	Activity *Activity `json:"activity,omitempty"`
	// ExpiresAt is when a disappearing message disappears for everyone (the sender's timer).
	// Convolios erases it then (PRIVACY_PLAN U2).
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
	// Mentions: the "@tokens" in BodyText and who they are. Mentioned (inbound, groups only): the
	// account's own user is among them, or the message replies to one of the account's own (as Telegram's flag).
	Mentions  []Mention `json:"mentions,omitempty"`
	Mentioned bool      `json:"mentioned,omitempty"`
}

type MessageEdit struct {
	ExternalID string    `json:"external_id"`
	ThreadID   string    `json:"thread_id"`
	BodyText   string    `json:"body_text"`
	EditedAt   time.Time `json:"edited_at"`
	// The new state of a poll/event (Content) or of a call once it ends (Activity).
	Content  *Content  `json:"content,omitempty"`
	Activity *Activity `json:"activity,omitempty"`
	Mentions []Mention `json:"mentions,omitempty"`
}

// Content mirrors MessageContent in server/src/core/messageKinds.ts.
type Content struct {
	Kind     string     `json:"kind"` // poll, event, location, contact, invite, scheduled_call, dice, game, invoice
	Title    string     `json:"title,omitempty"`
	Options  []string   `json:"options,omitempty"`
	StartsAt *time.Time `json:"starts_at,omitempty"`
	Place    string     `json:"place,omitempty"`
	Lat      *float64   `json:"lat,omitempty"`
	Lng      *float64   `json:"lng,omitempty"`
	Live     bool       `json:"live,omitempty"`
	Contacts []Card     `json:"contacts,omitempty"` // shared contacts: name, numbers, emails
}

// Activity mirrors MessageActivity in server/src/core/messageKinds.ts.
type Activity struct {
	Kind      string `json:"kind"` // call, pin, member, group, timer, notice
	Video     bool   `json:"video,omitempty"`
	Outcome   string `json:"outcome,omitempty"` // missed, answered, declined, incoming, outgoing
	DurationS int    `json:"duration_s,omitempty"`
	Text      string `json:"text,omitempty"`
	Seconds   int    `json:"seconds,omitempty"`
	// Log: the phone's record of a call that ended. The server joins it to the call this device saw
	// ring (an "Incoming call" line stored just before), so it survives restarts and repeats.
	Log bool `json:"log,omitempty"`
}

type MessageDelete struct {
	ExternalID string `json:"external_id"`
	ThreadID   string `json:"thread_id"`
	ForAll     bool   `json:"for_all"`
}

type Reaction struct {
	ExternalID string    `json:"external_id"` // the message reacted to
	ThreadID   string    `json:"thread_id"`
	Sender     Party     `json:"sender"`
	Emoji      string    `json:"emoji"` // "" = removed
	At         time.Time `json:"at"`
	FromMe     bool      `json:"from_me"`
}

type Receipt struct {
	ThreadID    string    `json:"thread_id"`
	ExternalIDs []string  `json:"external_ids,omitempty"`
	Type        string    `json:"type"` // delivered | read | played | read_self
	From        Party     `json:"from"`
	At          time.Time `json:"at"`
	// ReadUpTo marks everything in the thread up to this time read (Meta
	// watermarks, WhatsApp app-state mark-read).
	ReadUpTo *time.Time `json:"read_up_to,omitempty"`
}

// MuteState is a chat's mute on the user's own app, as the provider says it (CHATS_PLAN §8):
// EndMs -1 = forever, otherwise ms (WhatsApp, Messenger); Muted false = not muted. At is when it was
// decided there. Without At: Live = a change as it happens with no time of its own (Instagram,
// Messenger: its arrival counts), otherwise a snapshot (a chat list, the session store).
type MuteState struct {
	Muted bool       `json:"muted"`
	EndMs int64      `json:"end_ms"`
	At    *time.Time `json:"at,omitempty"`
	Live  bool       `json:"live,omitempty"`
}

// ChatState is thread-level state synced from the provider's other clients.
type ChatState struct {
	ThreadID string     `json:"thread_id"`
	Archived *bool      `json:"archived,omitempty"`
	Pinned   *bool      `json:"pinned,omitempty"`
	Mute     *MuteState `json:"mute,omitempty"`
	Unread   *bool      `json:"marked_unread,omitempty"`
	Name     string     `json:"name,omitempty"`
	Deleted  bool       `json:"deleted,omitempty"`
	// Cleared: every message in the chat was removed on the phone (the chat itself stays).
	Cleared bool `json:"cleared,omitempty"`
	// UpTo bounds Deleted/Cleared: only messages sent at or before it (WhatsApp replays old clears
	// on a full app-state sync; newer messages must survive).
	UpTo *time.Time `json:"up_to,omitempty"`
}

type MessageKept struct {
	ExternalID string `json:"external_id"`
	ThreadID   string `json:"thread_id"`
	Keep       bool   `json:"keep"`
}
