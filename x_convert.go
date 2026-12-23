package main

// X: what the library hands us -> our events (CONTRACT.md §3). Both transports arrive as the
// same library types: legacy REST inbox pages and polling entries (types.Message & co., ids are
// snowflakes) and the X Chat events the library decrypts (xchat_convert.go builds the same
// types; ids are sequence ids). The reference is mautrix-twitter's connector (msgconv.go,
// handletwit.go, twitterfmt/convert.go), ported because it depends on bridgev2. Where it and
// the old paid API route (server sync/x.ts) differ, a moved account's history must look the
// same, so the old route wins.
//
// Pure: no network, no logging, no state. Every function returns ok=false / nil for "nothing to
// emit"; there is nothing a caller could do with an error.
//
// Attachments are in x_convert_attach.go.

import (
	"encoding/base64"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"

	"go.mau.fi/util/variationselector"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xConvCtx is what the caller knows about the conversation. Passed by value, never changed.
type xConvCtx struct {
	Self       string                 // own numeric user id (required)
	SelfName   string                 // own screen name without "@" (mention check)
	Users      map[string]*types.User // users seen so far, keyed by numeric id; may be nil
	ThreadName string                 // group title if known (ignored for DMs)
	Pending    bool                   // the conversation is a message request
	History    bool                   // backfill / offline replay
	Encrypted  bool                   // true = X Chat transport
	// DecryptName opens an encrypted X Chat group title with the conversation key the caller
	// holds. nil or ok=false: a title that looks encrypted is skipped, never shown.
	DecryptName func(convID, enc string) (name string, ok bool)
}

// xConvOut is one event for the server: Type is an events.go constant, Payload its struct.
type xConvOut struct {
	Type    string
	Payload any
}

// xConvServiceAccount is the account X Chat posts call notices as (connector/notices.go:108).
const xConvServiceAccount = "1928879631526141952"

// xConvEvent turns one library event into ours. Types we don't turn into anything return nil:
//   - legacy: ConversationCreate, ConversationDelete, ConversationJoin, ParticipantsJoin,
//     ParticipantsLeave, ConversationAvatarUpdate, ConversationMetadataUpdate,
//     TrustConversation, EndAVBroadcast, PollingError (connector work: portals, members,
//     trust, errors; CONTRACT §3 has no event for them).
//   - X Chat: XChatKeyChange (key handling), XChatMessageFailure (the send path),
//     XChatGroupAdminChange, XChatConversationMuteChange / ArchiveChange, XChatPinnedConversations,
//     XChatConversationTTLChange, XChatTyping.
func xConvEvent(c xConvCtx, evt types.TwitterEvent) []xConvOut {
	if c.Self == "" || evt == nil {
		return nil
	}
	switch e := evt.(type) {
	case *types.Message:
		m, ok := xConvMessage(c, e)
		if !ok {
			return nil
		}
		out := []xConvOut{{EvMessage, m}}
		// A legacy message edited before we saw it: the row we may already hold gets the new words.
		if !c.Encrypted && e.MessageData.EditCount > 0 && m.Activity == nil {
			out = append(out, xConvOut{EvMessageEdit, &MessageEdit{
				ExternalID: m.ExternalID, ThreadID: m.ThreadID, BodyText: m.BodyText, EditedAt: m.SentAt,
			}})
		}
		// The legacy inbox hands a message's reactions over inside the message; old chats have no
		// other way to get them. They are about this message in this chat, whatever they say.
		if !c.Encrypted && m.Activity == nil {
			id := strings.TrimPrefix(m.ExternalID, "x:")
			for _, r := range e.MessageReactions { // r is a copy: library values are never changed
				r.ConversationID, r.MessageID = e.ConversationID, id
				if r.Time == "" && r.ID == "" {
					r.Time = strconv.FormatInt(m.SentAt.UnixMilli(), 10)
				}
				if rr, ok := xConvReaction(c, &r, false); ok {
					out = append(out, xConvOut{EvReaction, rr})
				}
			}
		}
		return out
	case *types.MessageEdit:
		if ed, ok := xConvEdit(c, e); ok {
			return []xConvOut{{EvMessageEdit, ed}}
		}
	case *types.MessageReactionCreate:
		if r, ok := xConvReaction(c, (*types.MessageReaction)(e), false); ok {
			return []xConvOut{{EvReaction, r}}
		}
	case *types.MessageReactionDelete:
		if r, ok := xConvReaction(c, (*types.MessageReaction)(e), true); ok {
			return []xConvOut{{EvReaction, r}}
		}
	case *types.MessageDelete:
		var out []xConvOut
		for _, d := range xConvDeletes(c, e) {
			out = append(out, xConvOut{EvMessageDelete, &d})
		}
		return out
	case *types.ConversationNameUpdate:
		if s, ok := xConvGroupName(c, e); ok {
			return []xConvOut{{EvChatState, s}}
		}
	case *types.ConversationRead:
		if r, ok := xConvRead(c, e); ok {
			return []xConvOut{{EvReceipt, r}}
		}
	case *types.XChatUnsupportedMessage:
		if m, ok := xConvUnsupported(c, e); ok {
			return []xConvOut{{EvMessage, m}}
		}
	}
	return nil
}

// xConvMessage: a message (either transport) -> our Message. ok=false: no id, thread, time or
// sender, an outbound DM whose other side we can't name, an undecryptable notice, or nothing
// to show at all.
func xConvMessage(c xConvCtx, m *types.Message) (*Message, bool) {
	if c.Self == "" || m == nil {
		return nil, false
	}
	md := &m.MessageData
	if md.Notice != nil {
		act := xConvNotice(md.Notice)
		if act == nil {
			return nil, false
		}
		out, ok := xConvHeader(c, m, true)
		if !ok {
			return nil, false
		}
		out.Activity = act
		return out, true
	}
	out, ok := xConvHeader(c, m, false)
	if !ok {
		return nil, false
	}
	id := strings.TrimPrefix(out.ExternalID, "x:")
	attach, spans := xConvAttachments(c, m, id, out.ThreadID)
	out.Attach = attach
	out.BodyText = xConvText(md.Text, md.Entities, spans, md.EditCount > 0)
	if xDigitsRe.MatchString(md.ReplyData.ID) && md.ReplyData.ID != id {
		out.ReplyToID = xExternalID(md.ReplyData.ID)
		out.QuotedText = strings.TrimSpace(xConvUnescape(md.ReplyData.Text))
	}
	if md.TTL > 0 {
		exp := out.SentAt.Add(md.TTL)
		out.ExpiresAt = &exp
	}
	if out.ThreadKind == "group" && out.Direction == "inbound" {
		out.Mentioned = xConvMentionsSelf(c, md)
	}
	if out.BodyText == "" && len(out.Attach) == 0 {
		// Only attachments we can't show (a payment, money, a bot card): the server words it as
		// "not shown here" (like instagram_<type>), rather than the message vanishing.
		if u := xConvUnshown(md); u != "" {
			out.Unsupported = u
			return out, true
		}
		return nil, false
	}
	return out, true
}

var xConvKindRe = regexp.MustCompile(`^[a-z0-9_]{1,40}$`)

// xConvUnshown: "x_<X Chat attachment kind>" for a message whose attachments are all things we
// don't show, "x_unsupported" when X gives no kind, "" when it has none.
func xConvUnshown(md *types.MessageData) string {
	list := md.Attachments
	if len(list) == 0 && md.Attachment != nil {
		list = []*types.Attachment{md.Attachment}
	}
	for _, a := range list {
		if a == nil {
			continue
		}
		if xConvKindRe.MatchString(a.XChatKind) {
			return "x_" + a.XChatKind
		}
		return "x_unsupported"
	}
	return ""
}

// xConvHeader: what every message has: id, thread, time, sender, direction, the other side of
// a DM, pending and history. A notice's sender is worked out as X Chat posts them: as its
// service account, and the call cards carry no caller, so a DM's notice is the other person's
// and a group's (no one to put it on) is skipped.
func xConvHeader(c xConvCtx, m *types.Message, notice bool) (*Message, bool) {
	md := &m.MessageData
	id := xConvMessageID(c, m)
	thread := xThreadID(m.ConversationID)
	if id == "" || !xValidThread(thread) {
		return nil, false
	}
	sent := xConvTime(c, id, md.Time, m.Time)
	if sent.IsZero() {
		return nil, false
	}
	group := xIsGroup(thread)
	other := ""
	if !group {
		other = xOtherParty(thread, c.Self)
	}

	sender := md.SenderID
	if notice {
		if s := md.Notice.SenderID; xDigitsRe.MatchString(s) && s != xConvServiceAccount {
			sender = s
		}
		if sender == xConvServiceAccount || !xDigitsRe.MatchString(sender) {
			if group || other == "" {
				return nil, false
			}
			sender = other
		}
	}
	if !xDigitsRe.MatchString(sender) {
		return nil, false
	}
	out := &Message{
		ExternalID: xExternalID(id),
		ThreadID:   thread,
		ThreadKind: "dm",
		Direction:  "inbound",
		Sender:     xConvParty(c, sender),
		SentAt:     sent,
		History:    c.History,
		Encrypted:  c.Encrypted,
	}
	if sender == c.Self {
		out.Direction = "outbound"
	}
	if c.Pending || (m.Trusted != nil && !*m.Trusted) {
		out.PlatformStatus = "pending"
	}
	if group {
		out.ThreadKind, out.ThreadName = "group", c.ThreadName
	} else {
		if !xConvInDM(c, thread, sender) {
			return nil, false
		}
		p := xConvParty(c, other)
		out.OtherParty = &p
	}
	return out, true
}

// xConvInDM: a 1:1 chat is ours only when we are one of its two sides, and only its two sides
// write in it. Anything else filed here would be a chat the account was never in.
func xConvInDM(c xConvCtx, thread, sender string) bool {
	other := xOtherParty(thread, c.Self)
	return other != "" && (sender == c.Self || sender == other)
}

// xConvOurs: the thread is one this account is in. A group's id doesn't say who is in it; a
// 1:1 chat's names both sides.
func xConvOurs(c xConvCtx, thread string) bool {
	return xIsGroup(thread) || xOtherParty(thread, c.Self) != ""
}

// xConvTimeOK: a time X could have stamped (it started in 2006). Anything else is a broken
// field, and a year past 9999 can't even be written as JSON: the event would be lost in silence.
func xConvTimeOK(t time.Time) bool {
	y := t.Year()
	return y >= 2006 && y <= 2100
}

// xConvMessageID: X Chat = the sequence id (xchat_convert.go:22-31); legacy = MessageData.ID,
// else the entry id (handletwit.go:950-1041). "" unless digits.
func xConvMessageID(c xConvCtx, m *types.Message) string {
	var cands []string
	if c.Encrypted {
		cands = []string{m.SequenceID, m.ID, m.MessageData.ID}
	} else {
		cands = []string{m.MessageData.ID, m.ID}
	}
	for _, id := range cands {
		if id != "" {
			if xDigitsRe.MatchString(id) {
				return id
			}
			return ""
		}
	}
	return ""
}

// xConvTime: the first msec timestamp that parses to a time X could have stamped; legacy ids
// are snowflakes, so they carry their own time as a last resort.
func xConvTime(c xConvCtx, id string, msecs ...string) time.Time {
	for _, s := range msecs {
		if t := methods.ParseMsecTimestamp(s); xConvTimeOK(t) {
			return t
		}
	}
	if !c.Encrypted && xDigitsRe.MatchString(id) {
		if t := methods.ParseSnowflake(id); xConvTimeOK(t) {
			return t
		}
	}
	return time.Time{}
}

// xConvNotice: an X Chat call notice -> a call activity (connector/msgconv.go convertXChatNotice;
// the server words it, core/messageKinds.ts activityText).
func xConvNotice(n *types.MessageNotice) *Activity {
	a := &Activity{Kind: "call", Video: !n.AudioOnly}
	switch n.Type {
	case types.MessageNoticeCallStarted:
	case types.MessageNoticeCallEnded:
		a.Outcome = "answered"
		if n.DurationSeconds > 0 {
			a.DurationS = int(n.DurationSeconds)
		}
	case types.MessageNoticeCallMissed:
		a.Outcome = "missed"
	default:
		return nil
	}
	return a
}

// xConvUndecryptable: an X Chat entry the library couldn't open because the key version it
// names is missing. No event; the caller raises xchat_passcode_needed (CONTRACT §3).
func xConvUndecryptable(m *types.Message) (keyVersion string, ok bool) {
	if m == nil || m.MessageData.Notice == nil || m.MessageData.Notice.Type != types.MessageNoticeUndecryptable {
		return "", false
	}
	kv := m.MessageData.Notice.KeyVersion
	if kv == "" {
		kv = m.MessageData.ConversationKeyVersion
	}
	if kv == "" {
		kv = m.ConversationKeyVersion
	}
	return kv, true
}

// xConvEdit: an edit -> MessageEdit. The target is MessageData.ID: on X Chat the library puts
// the edited message's sequence id there, else its uuid, else the edit's own sequence id
// (xchat_convert.go:159-166), so only a sequence id that isn't the edit's own is kept.
func xConvEdit(c xConvCtx, e *types.MessageEdit) (*MessageEdit, bool) {
	if c.Self == "" || e == nil {
		return nil, false
	}
	md := &e.MessageData
	target := md.ID
	if c.Encrypted {
		if target == e.SequenceID || target == e.ID {
			return nil, false
		}
	} else if target == "" {
		target = e.ID
	}
	thread := xThreadID(e.ConversationID)
	if !xDigitsRe.MatchString(target) || !xValidThread(thread) || !xConvOurs(c, thread) {
		return nil, false
	}
	at := xConvTime(c, e.ID, md.Time, e.Time)
	if at.IsZero() {
		return nil, false
	}
	_, spans := xConvAttachments(c, (*types.Message)(e), target, thread)
	return &MessageEdit{
		ExternalID: xExternalID(target),
		ThreadID:   thread,
		BodyText:   xConvText(md.Text, md.Entities, spans, true),
		EditedAt:   at,
	}, true
}

// xConvLegacyReactions: what the legacy inbox calls reactions when it gives no emoji.
var xConvLegacyReactions = map[string]string{
	"funny":     "😂",
	"surprised": "😲",
	"sad":       "😢",
	"like":      "❤️",
	"excited":   "🔥",
	"agree":     "👍",
	"disagree":  "👎",
}

// xConvReaction: a reaction added or removed -> Reaction (Emoji "" = removed). On X Chat the
// target falls back to the uuid or the reaction's own sequence id (xchat_convert.go:403-409);
// those are skipped.
func xConvReaction(c xConvCtx, r *types.MessageReaction, removed bool) (*Reaction, bool) {
	if c.Self == "" || r == nil {
		return nil, false
	}
	thread := xThreadID(r.ConversationID)
	if !xDigitsRe.MatchString(r.MessageID) || !xValidThread(thread) || (c.Encrypted && r.MessageID == r.ID) {
		return nil, false
	}
	sender := r.SenderID
	if sender == "" {
		sender = c.Self
	}
	if !xDigitsRe.MatchString(sender) || (!xIsGroup(thread) && !xConvInDM(c, thread, sender)) {
		return nil, false
	}
	emoji := ""
	if !removed {
		emoji = variationselector.FullyQualify(strings.TrimSpace(r.EmojiReaction))
		if emoji == "" {
			emoji = xConvLegacyReactions[strings.ToLower(r.ReactionKey)]
		}
		if emoji == "" {
			return nil, false
		}
	}
	at := xConvTime(c, r.ID, r.Time)
	if at.IsZero() {
		return nil, false
	}
	return &Reaction{
		ExternalID: xExternalID(r.MessageID),
		ThreadID:   thread,
		Sender:     xConvParty(c, sender),
		Emoji:      emoji,
		At:         at,
		FromMe:     sender == c.Self,
	}, true
}

// xConvRead: someone read a chat up to a message (legacy conversation_read; X Chat's
// MarkConversationReadEvent, xchat_convert.go convertXChatMarkReadEvent). No sender is ours, as
// the reference reads it (connector/handletwit.go:40). Ours is read_self: what it covers is read
// here too (read on X's app or site, or before the import). Anyone else's is read. Up to: the
// message's own time when its id is a snowflake (legacy), never past when it was read; X Chat's
// sequence ids are no times, so there it is when it was read. Nothing ever goes back to X
// (ANTI_BAN T4): this only listens.
func xConvRead(c xConvCtx, r *types.ConversationRead) (*Receipt, bool) {
	if c.Self == "" || r == nil {
		return nil, false
	}
	thread := xThreadID(r.ConversationID)
	if !xDigitsRe.MatchString(r.LastReadEventID) || !xValidThread(thread) {
		return nil, false
	}
	sender := r.SenderID
	if sender == "" {
		sender = c.Self
	}
	if !xDigitsRe.MatchString(sender) || (!xIsGroup(thread) && !xConvInDM(c, thread, sender)) {
		return nil, false
	}
	at := xConvTime(c, r.ID, r.Time)
	upTo := xConvTime(c, r.LastReadEventID)
	if upTo.IsZero() || (!at.IsZero() && at.Before(upTo)) {
		upTo = at
	}
	if upTo.IsZero() {
		return nil, false
	}
	if at.IsZero() {
		at = upTo
	}
	typ := "read"
	if sender == c.Self {
		typ = "read_self"
	}
	return &Receipt{
		ThreadID:    thread,
		ExternalIDs: []string{xExternalID(r.LastReadEventID)},
		Type:        typ,
		From:        xConvParty(c, sender),
		At:          at,
		ReadUpTo:    &upTo,
	}, true
}

// xConvDeletes: one MessageDelete per message removed (handletwit.go:457-475). X removes a
// message for everyone.
func xConvDeletes(c xConvCtx, d *types.MessageDelete) []MessageDelete {
	if c.Self == "" || d == nil {
		return nil
	}
	thread := xThreadID(d.ConversationID)
	if !xValidThread(thread) || !xConvOurs(c, thread) {
		return nil
	}
	var out []MessageDelete
	seen := map[string]bool{}
	for _, m := range d.Messages {
		if !xDigitsRe.MatchString(m.MessageID) || seen[m.MessageID] {
			continue
		}
		seen[m.MessageID] = true
		out = append(out, MessageDelete{ExternalID: xExternalID(m.MessageID), ThreadID: thread, ForAll: true})
	}
	return out
}

// xConvEncryptedName: an X Chat group title before it's opened ("<key version>:" then base64 of
// nonce + sealed box, 40 bytes or more), connector/chatsync.go:604 isProbablyEncryptedGroupName.
func xConvEncryptedName(s string) bool {
	if s == "" {
		return false
	}
	if kv, rest, ok := strings.Cut(s, ":"); ok && kv != "" {
		s = rest
	}
	b, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		if b, err = base64.RawStdEncoding.DecodeString(s); err != nil {
			return false
		}
	}
	return len(b) >= 40
}

// xConvGroupName: a group renamed -> ChatState{Name}. A title that looks encrypted and that the
// caller can't open is skipped, never shown as ciphertext (handletwit.go:505-520).
func xConvGroupName(c xConvCtx, u *types.ConversationNameUpdate) (*ChatState, bool) {
	if c.Self == "" || u == nil {
		return nil, false
	}
	thread := xThreadID(u.ConversationID)
	if !xValidThread(thread) || !xIsGroup(thread) {
		return nil, false
	}
	name := u.ConversationName
	opened := false
	if c.DecryptName != nil && name != "" {
		if plain, ok := c.DecryptName(u.ConversationID, name); ok && strings.TrimSpace(plain) != "" {
			name, opened = plain, true
		}
	}
	if !opened && xConvEncryptedName(name) {
		return nil, false
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return nil, false
	}
	return &ChatState{ThreadID: thread, Name: name}, true
}

// xConvUnsupported: an X Chat message newer than the library understands -> a Message the
// server words as "not shown here" (Unsupported "x_unsupported").
func xConvUnsupported(c xConvCtx, u *types.XChatUnsupportedMessage) (*Message, bool) {
	if c.Self == "" || u == nil {
		return nil, false
	}
	m := &types.Message{
		ID: u.SequenceID, SequenceID: u.SequenceID, ConversationID: u.ConversationID, Time: u.Time,
		MessageData: types.MessageData{ID: u.SequenceID, Time: u.Time, SenderID: u.SenderID},
	}
	cc := c
	cc.Encrypted = true
	out, ok := xConvHeader(cc, m, false)
	if !ok {
		return nil, false
	}
	out.Unsupported = "x_unsupported"
	return out, true
}

// xConvContact: a user -> ContactInfo (source "profile"). id is the map key; it falls back to
// the user's own id.
func xConvContact(id string, u *types.User) (ContactInfo, bool) {
	if u == nil {
		return ContactInfo{}, false
	}
	if id == "" {
		id = u.IDStr
	}
	if id == "" && u.ID > 0 {
		id = strconv.FormatInt(u.ID, 10)
	}
	if !xDigitsRe.MatchString(id) {
		return ContactInfo{}, false
	}
	avatar := xConvAvatar(u.ProfileImageURLHTTPS)
	if avatar == "" {
		avatar = xConvAvatar(u.ProfileImageURL)
	}
	return ContactInfo{
		Handle:    id,
		Name:      strings.TrimSpace(u.Name),
		Source:    "profile",
		Username:  strings.TrimPrefix(strings.TrimSpace(u.ScreenName), "@"),
		AvatarURL: avatar,
	}, true
}

// xConvAvatar keeps a profile picture link only when it is https on X's picture host.
func xConvAvatar(s string) string {
	u := xMediaNormalizeURL(s)
	if !strings.HasPrefix(u, "https://pbs.twimg.com/") {
		return ""
	}
	return u
}

// xConvParty: a user id -> Party (handle = the numeric id), with their picture link as
// xConvContact gives it (not ours: the account's own comes with the sign-in).
func xConvParty(c xConvCtx, id string) Party {
	p := Party{Handle: id}
	if u := c.Users[id]; u != nil {
		p.Name = strings.TrimSpace(u.Name)
		p.Username = strings.TrimPrefix(strings.TrimSpace(u.ScreenName), "@")
		if ci, ok := xConvContact(id, u); ok && id != c.Self {
			p.AvatarURL = ci.AvatarURL
		}
	}
	return p
}

// xConvMentionsSelf: a group message names the account's own user (an entity with our id or
// screen name, or the "@name" text an X Chat entity spans, since those carry only indices), or
// replies to one of ours.
func xConvMentionsSelf(c xConvCtx, md *types.MessageData) bool {
	if md.ReplyData.SenderID != "" && md.ReplyData.SenderID == c.Self {
		return true
	}
	if md.Entities == nil {
		return false
	}
	text := []rune(md.Text)
	self := strings.TrimPrefix(c.SelfName, "@")
	for _, um := range md.Entities.UserMentions {
		if um.IDStr == c.Self || (um.ID > 0 && strconv.FormatInt(um.ID, 10) == c.Self) {
			return true
		}
		if self == "" {
			continue
		}
		if strings.EqualFold(strings.TrimPrefix(um.ScreenName, "@"), self) {
			return true
		}
		if len(um.Indices) >= 2 {
			s, e := um.Indices[0], um.Indices[1]
			if s >= 0 && e > s && e <= len(text) && strings.EqualFold(string(text[s:e]), "@"+self) {
				return true
			}
		}
	}
	return false
}

// ─── text ──────────────────────────────────────────────────────────────────

// xConvSpan is a stretch of the text to replace: a link written out in full, or a media link
// X adds for an attachment, which goes (the attachment shows itself).
type xConvSpan struct {
	start, end int
	media      bool
	repl       string
}

var (
	xConvTrailingTco = regexp.MustCompile(`\s*https://t\.co/\w+\s*$`)
	xConvUnescaper   = strings.NewReplacer("&lt;", "<", "&gt;", ">", "&amp;", "&")
)

const xConvURLTokenTrim = ".,;:!?)]}>\"'"

// xConvText writes a message's text the way the reference does (twitterfmt/convert.go Parse):
// t.co links become the address they stand for, or the raw token when X gives none (X Chat).
// Media links come out like msgconv.go removeEntityLinkFromText, with the space before them; a
// media link at the very start goes too (the reference keeps it). With media but no indices, a
// trailing t.co goes (old route x.ts dmText). Only &lt; &gt; &amp; are unescaped (x.ts xText).
// edited strips X's "Edited: " prefix (msgconv.go:71). Indices count characters (runes).
func xConvText(raw string, ent *types.Entities, media []xConvSpan, edited bool) string {
	text := []rune(raw)
	n := len(text)
	spans := make([]xConvSpan, 0, len(media)+4)
	mediaIndexed, mediaAny := false, false
	for _, m := range media {
		mediaAny = true
		if m.start < 0 || m.end <= m.start || m.end > n {
			continue
		}
		mediaIndexed = true
		if m.start > 0 && unicode.IsSpace(text[m.start-1]) {
			m.start--
		}
		m.media = true
		spans = append(spans, m)
	}
	if ent != nil {
		for _, u := range ent.URLs {
			if len(u.Indices) < 2 {
				continue
			}
			s, e := xConvClamp(u.Indices[0], n), xConvClamp(u.Indices[1], n)
			if e < s {
				e = s
			}
			repl := u.ExpandedURL
			if repl == "" {
				e = xConvURLTokenEnd(text, s, e)
				if s < e {
					repl = string(text[s:e])
				}
			}
			if repl == "" {
				continue
			}
			spans = append(spans, xConvSpan{start: s, end: e, repl: repl})
		}
	}
	sort.SliceStable(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].media && !spans[j].media
	})
	var b strings.Builder
	cur := 0
	for _, sp := range spans {
		if sp.start < cur {
			continue
		}
		b.WriteString(string(text[cur:sp.start]))
		if !sp.media {
			b.WriteString(sp.repl)
		}
		cur = sp.end
	}
	b.WriteString(string(text[cur:]))
	out := b.String()
	if mediaAny && !mediaIndexed {
		out = xConvTrailingTco.ReplaceAllString(out, "")
	}
	out = xConvUnescape(out)
	if edited {
		out = strings.TrimPrefix(out, "Edited: ")
	}
	return strings.TrimSpace(out)
}

func xConvUnescape(s string) string { return xConvUnescaper.Replace(s) }

func xConvClamp(i, n int) int {
	if i < 0 {
		return 0
	}
	if i > n {
		return n
	}
	return i
}

// xConvURLTokenEnd is twitterfmt/convert.go urlTokenEnd: the link runs to a space or <>(),
// minus trailing punctuation; fallback when that leaves nothing.
func xConvURLTokenEnd(text []rune, start, fallback int) int {
	end := start
	for end < len(text) && !unicode.IsSpace(text[end]) && !strings.ContainsRune("<>()", text[end]) {
		end++
	}
	for end > start && strings.ContainsRune(xConvURLTokenTrim, text[end-1]) {
		end--
	}
	if end == start {
		return fallback
	}
	return end
}
