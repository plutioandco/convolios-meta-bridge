package main

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strconv"
	"strings"
	"unicode/utf16"

	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/whatsmeow/proto/waE2E"
	watypes "go.mau.fi/whatsmeow/types"
)

// WhatsApp mentions. The text carries "@<user part>" of the mentioned JID (a LID or a phone number)
// and ContextInfo.MentionedJID the JIDs. The text is stored as sent; Mentions tell the server who
// each token is, because only this process knows LID <-> phone (whatsmeow's LID map and contacts).
//
// What is asked of WhatsApp, and when (docs/ANTI_BAN.md):
//   - Naming and resolving mentions read the local store only (the LID map, the contacts, the saved
//     group members): nothing is asked of WhatsApp.
//   - A group's member list (group_members, members.go) is one GetGroupInfo, paced as a read. The app
//     asks for it only when the user first types "@" in a WhatsApp group, never when a chat opens; the
//     server keeps the answer 10 minutes (60 s after a failure), and only one read per group runs here
//     at a time (a second ask waits for it).
//   - Sending to a group with mentions reads whatsmeow's own data about that group, which every group
//     send fetches anyway (whatsmeow send.go, getCachedGroupData): nothing more is asked.

// mentionSpan: one "@token" in a text, by byte offsets: at is the "@", end is just past the digits.
type mentionSpan struct {
	at, end int
	token   string
}

// mentionSpans: every "@token" in text, by the rule the server reads them by (core/mentions.ts TOKEN):
// "@" then a run of 5 to 24 digits, with no ASCII letter or digit just before the "@" and no digit
// just after the run. Anything else may touch it ("_" for italics, an Arabic letter, "さん").
func mentionSpans(text string) []mentionSpan {
	var out []mentionSpan
	for i := 0; i < len(text); i++ {
		if text[i] != '@' || (i > 0 && isASCIIAlnum(text[i-1])) {
			continue
		}
		j := i + 1
		for j < len(text) && text[j] >= '0' && text[j] <= '9' {
			j++
		}
		if n := j - i - 1; n >= 5 && n <= 24 {
			out = append(out, mentionSpan{at: i, end: j, token: text[i+1 : j]})
		}
		i = j - 1
	}
	return out
}

func isASCIIAlnum(b byte) bool {
	return b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// mentionTokens: every distinct "@token" in text (mentionSpans), in order. A token is the whole
// digit run, so "@12345" is not in "@123456".
func mentionTokens(text string) []string {
	var out []string
	seen := map[string]bool{}
	for _, s := range mentionSpans(text) {
		if !seen[s.token] {
			seen[s.token] = true
			out = append(out, s.token)
		}
	}
	return out
}

func digitsOnly(s string) bool {
	if s == "" {
		return false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// mentionedIn: the mentioned users and groups whose "@token" is really in text. A client can list
// JIDs the text no longer shows (an edit removed them); those mention no one.
func mentionedIn(ci *waE2E.ContextInfo, text string) (users []watypes.JID, groups []*waE2E.GroupMention) {
	if ci == nil || text == "" {
		return nil, nil
	}
	inText := map[string]bool{}
	for _, t := range mentionTokens(text) {
		inText[t] = true
	}
	seen := map[string]bool{}
	for _, s := range ci.GetMentionedJID() {
		j, err := watypes.ParseJID(s)
		if err != nil || !inText[j.User] || seen[j.User] {
			continue
		}
		seen[j.User] = true
		users = append(users, j.ToNonAD())
	}
	for _, g := range ci.GetGroupMentions() {
		j, err := watypes.ParseJID(g.GetGroupJID())
		if err != nil || !inText[j.User] || seen[j.User] {
			continue
		}
		seen[j.User] = true
		groups = append(groups, g)
	}
	return users, groups
}

// isOwn: user is the account's own phone user or LID user.
func isOwn(user, ownPN, ownLID string) bool {
	return user != "" && (user == ownPN || user == ownLID)
}

// mentionsMe: the account is among the mentioned users, or the message replies to one of its own
// (the quoted message's Participant is us, in either form).
func mentionsMe(users []watypes.JID, ci *waE2E.ContextInfo, ownPN, ownLID string) bool {
	for _, u := range users {
		if isOwn(u.User, ownPN, ownLID) {
			return true
		}
	}
	if ci.GetStanzaID() == "" {
		return false
	}
	q, err := watypes.ParseJID(ci.GetParticipant())
	return err == nil && isOwn(q.User, ownPN, ownLID)
}

// classifyToken: the JID a bare "@token" means, or false when nothing local knows it (never
// invented). As a LID first (ours, or one the store knows: known), then as a phone number.
func classifyToken(token, ownPN, ownLID string, known func(watypes.JID) bool) (watypes.JID, bool) {
	if !digitsOnly(token) {
		return watypes.JID{}, false
	}
	lid := watypes.NewJID(token, watypes.HiddenUserServer)
	if token == ownLID || known(lid) {
		return lid, true
	}
	pn := watypes.NewJID(token, watypes.DefaultUserServer)
	if token == ownPN || known(pn) {
		return pn, true
	}
	return watypes.JID{}, false
}

// memberForm: who "@token" names among a group's members, in the form the group lists them: the
// token's own form (LID first), else its other form (other: the phone number of a LID, the LID of a
// phone number), so a phone token of a member the group lists by LID becomes their LID, and the
// reverse. False when it names no member.
func memberForm(token string, members map[watypes.JID]bool, other func(watypes.JID) watypes.JID) (watypes.JID, bool) {
	if len(members) == 0 || !digitsOnly(token) {
		return watypes.JID{}, false
	}
	forms := []watypes.JID{watypes.NewJID(token, watypes.HiddenUserServer), watypes.NewJID(token, watypes.DefaultUserServer)}
	for _, j := range forms {
		if members[j] {
			return j, true
		}
	}
	for _, j := range forms {
		if o := other(j).ToNonAD(); !o.IsEmpty() && members[o] {
			return o, true
		}
	}
	return watypes.JID{}, false
}

// outgoingMentions: the text to send to a group and its MentionedJID. Each "@token" the resolver
// knows is a mention of that JID, written as "@" + the JID's user (the recipients' apps match it
// against the text, so a token resolved to its other form is rewritten to it); each JID is listed
// once. A token it doesn't know is written "@" + its label (labels, from the server) so the group
// never sees bare digits, or left as it is when there's no label. The message always goes out.
func outgoingMentions(text string, labels map[string]string, resolve func(string) (watypes.JID, bool)) (string, []string) {
	spans := mentionSpans(text)
	if len(spans) == 0 {
		return text, nil
	}
	type resolved struct {
		j  watypes.JID
		ok bool
	}
	asked := map[string]resolved{}
	listed := map[string]bool{}
	var jids []string
	var b strings.Builder
	last := 0
	for _, s := range spans {
		r, done := asked[s.token]
		if !done {
			r.j, r.ok = resolve(s.token)
			asked[s.token] = r
		}
		b.WriteString(text[last:s.at])
		last = s.end
		switch {
		case r.ok:
			b.WriteString("@" + r.j.User)
			if js := r.j.String(); !listed[js] {
				listed[js] = true
				jids = append(jids, js)
			}
		case labels[s.token] != "":
			b.WriteString("@" + labels[s.token])
		default:
			b.WriteString(text[s.at:s.end])
		}
	}
	b.WriteString(text[last:])
	return b.String(), jids
}

// ownUser: the account's own user in both forms, and its name.
type ownUser struct {
	pn, lid watypes.JID
	name    string
}

func (c *waConn) own() ownUser {
	o := ownUser{lid: c.cli.Store.LID.ToNonAD(), name: c.cli.Store.PushName}
	if c.cli.Store.ID != nil {
		o.pn = c.cli.Store.ID.ToNonAD()
	}
	return o
}

// mention: the account's own user, in the forms Party gives it (LID first, phone as alt).
func (o ownUser) mention(token string) Mention {
	m := Mention{Token: token, Name: o.name, Self: true}
	if !o.lid.IsEmpty() {
		m.Handle = o.lid.String()
		if !o.pn.IsEmpty() {
			m.AltHandle = o.pn.String()
		}
	} else {
		m.Handle = o.pn.String()
	}
	return m
}

// ownHandles: the account's own tokens (its LID user and its phone user), so the server can tell
// "@<our LID>" is the user even before anything else names it.
func (c *waConn) ownHandles() []Mention {
	o := c.own()
	var out []Mention
	if o.lid.User != "" {
		out = append(out, o.mention(o.lid.User))
	}
	if o.pn.User != "" {
		out = append(out, o.mention(o.pn.User))
	}
	return out
}

// userMentionOf: who a user's "@token" is: the account itself, or the party as lookup names it.
// alt is the user's other form (LID or phone) when the caller was given one.
func userMentionOf(token string, j, alt watypes.JID, own ownUser, lookup func(jid, alt watypes.JID) Party) Mention {
	if isOwn(j.User, own.pn.User, own.lid.User) || isOwn(alt.User, own.pn.User, own.lid.User) {
		return own.mention(token)
	}
	p := lookup(j, alt)
	return Mention{Token: token, Handle: p.Handle, AltHandle: p.AltHandle, Name: p.Name}
}

// lookupParty: a user as Party names them, from the local store (address book beats push name).
func (c *waConn) lookupParty(jid, alt watypes.JID) Party { return c.party(jid, alt, "") }

func (c *waConn) userMention(token string, j watypes.JID) Mention {
	return userMentionOf(token, j, watypes.EmptyJID, c.own(), c.lookupParty)
}

// mentions: who the "@tokens" in text are, from the message's ContextInfo.
func (c *waConn) mentions(ci *waE2E.ContextInfo, text string) []Mention {
	users, groups := mentionedIn(ci, text)
	var out []Mention
	for _, u := range users {
		out = append(out, c.userMention(u.User, u))
	}
	for _, g := range groups {
		j, _ := watypes.ParseJID(g.GetGroupJID())
		j = j.ToNonAD()
		name := g.GetGroupSubject()
		if name == "" {
			// Only a subject already known: naming a mention never asks WhatsApp.
			c.mu.Lock()
			name = c.groupNames[j.String()]
			c.mu.Unlock()
		}
		out = append(out, Mention{Token: j.User, Handle: j.String(), Name: name})
	}
	return out
}

// resolveToken: what a bare "@token" means, from the local store only: the LID map, the contacts,
// and the members WhatsApp listed for a group (group_members), who may be in neither.
func (c *waConn) resolveToken(ctx context.Context, token string) (watypes.JID, bool) {
	o := c.own()
	// Each lookup ends before the next starts: the store has one connection (openSessionStore).
	known := func(j watypes.JID) bool {
		if !c.otherForm(ctx, j).IsEmpty() {
			return true
		}
		if ci, err := c.cli.Store.Contacts.GetContact(ctx, j); err == nil && ci.Found {
			return true
		}
		return c.groupMember(ctx, j)
	}
	return classifyToken(token, o.pn.User, o.lid.User, known)
}

// otherForm: a user's other JID from whatsmeow's LID map (a LID's phone number, a phone number's
// LID), or the empty JID when the map has no pair for them.
func (c *waConn) otherForm(ctx context.Context, j watypes.JID) watypes.JID {
	var other watypes.JID
	var err error
	if j.Server == watypes.HiddenUserServer {
		other, err = c.cli.Store.LIDs.GetPNForLID(ctx, j)
	} else {
		other, err = c.cli.Store.LIDs.GetLIDForPN(ctx, j)
	}
	if err != nil {
		return watypes.EmptyJID
	}
	return other
}

// groupMentionTo: what "@token" means in a message to a group whose members are known (members): the
// member it names, in the form the group lists them (memberForm). A token that names no member, or a
// group with no known members, resolves as it would anywhere (resolveToken).
func (c *waConn) groupMentionTo(ctx context.Context, members map[watypes.JID]bool, token string) (watypes.JID, bool) {
	if j, ok := memberForm(token, members, func(j watypes.JID) watypes.JID { return c.otherForm(ctx, j) }); ok {
		return j, true
	}
	return c.resolveToken(ctx, token)
}

// ResolveHandles names tokens the server found in stored text (resolve_handles). Unknown tokens
// are left out.
func (c *waConn) ResolveHandles(ctx context.Context, tokens []string) []Mention {
	out := []Mention{}
	seen := map[string]bool{}
	for _, t := range tokens {
		if seen[t] {
			continue
		}
		seen[t] = true
		if j, ok := c.resolveToken(ctx, t); ok {
			out = append(out, c.userMention(t, j))
		}
	}
	return out
}

// sendMentions: the text as it goes out to a group and its MentionedJID (outgoingMentions). Without
// MentionedJID the other phones show the raw "@number" and nobody is notified. Each token is matched
// against the group's members first (groupMemberSet), so it follows the group's addressing whatever
// form it was written in; labels are what each token reads as, for one that can't be mentioned.
// WhatsApp has no mentions in a DM: any other chat's text goes out as written.
func (c *waConn) sendMentions(ctx context.Context, chat watypes.JID, text string, labels map[string]string) (string, []string) {
	if chat.Server != watypes.GroupServer || len(mentionSpans(text)) == 0 {
		return text, nil
	}
	members := c.groupMemberSet(ctx, chat)
	return outgoingMentions(text, labels, func(t string) (watypes.JID, bool) { return c.groupMentionTo(ctx, members, t) })
}

// Instagram and Messenger mentions. The text goes out exactly as typed and each mention travels as a
// range over it with the member's id, the way Meta's own apps send them. Ranges are UTF-16 units,
// the unit Meta delivers them in (mautrix-meta textfmt/mentions.go), so they go out unchanged.

// mentionRange: one mention the server checked against the text sent. At and Len are UTF-16 units
// over the text (Len covers the "@" too); ID is the member's token from group_members.
type mentionRange struct {
	At  int    `json:"at"`
	Len int    `json:"len"`
	ID  string `json:"id"`
}

// UnmarshalJSON never fails, so a range in a shape this process doesn't expect can't fail the send
// it travels with (rpc.go call): an id sent as a number is read as its digits, and anything else
// that doesn't decode is left empty, which metaMentions drops with its log line.
func (r *mentionRange) UnmarshalJSON(b []byte) error {
	var v struct {
		At  int             `json:"at"`
		Len int             `json:"len"`
		ID  json.RawMessage `json:"id"`
	}
	*r = mentionRange{}
	if json.Unmarshal(b, &v) != nil {
		return nil
	}
	var n json.Number
	if json.Unmarshal(v.ID, &r.ID) != nil && json.Unmarshal(v.ID, &n) == nil {
		r.ID = n.String()
	}
	r.At, r.Len = v.At, v.Len
	return nil
}

// metaMentions turns the server's ranges into the library's mentions, in text order. A range that
// doesn't fit the text, overlaps another, cuts a character in half or has no user id is dropped with
// one log line: that part of the text goes out plain and the send goes on. Nothing kept is nil.
func metaMentions(channel, text string, ranges []mentionRange) socket.Mentions {
	if len(ranges) == 0 {
		return nil
	}
	units := utf16.Encode([]rune(text))
	// midChar: i falls between the two halves of an emoji (or any character outside the BMP).
	midChar := func(i int) bool { return i > 0 && i < len(units) && units[i] >= 0xDC00 && units[i] <= 0xDFFF }
	sorted := slices.Clone(ranges)
	slices.SortStableFunc(sorted, func(a, b mentionRange) int { return cmp.Compare(a.At, b.At) })
	var out socket.Mentions
	end := 0
	for _, r := range sorted {
		id, err := strconv.ParseInt(r.ID, 10, 64)
		var why string
		switch {
		case r.At < 0 || r.Len <= 0 || r.At > len(units) || r.Len > len(units)-r.At:
			why = "outside the text"
		case r.At < end:
			why = "overlaps another mention"
		case midChar(r.At) || midChar(r.At+r.Len):
			why = "splits a character"
		case !digitsOnly(r.ID) || err != nil || id <= 0:
			why = "not a user id"
		}
		if why != "" {
			logf("%s mention dropped, sent as plain text: at %d len %d (%s)", channel, r.At, r.Len, why)
			continue
		}
		// UTF-16 units as given: Meta's own come in so (textfmt/mentions.go), not bytes as in from-matrix.go.
		out = append(out, socket.Mention{ID: id, Offset: r.At, Length: r.Len, Type: socket.MentionTypePerson})
		end = r.At + r.Len
	}
	return out
}

// e2eeMentionText: an encrypted Messenger text and its MentionedJID, as the library's own bridge
// writes them (mautrix-meta textfmt/from-matrix.go): each mentioned range becomes "@<id>@msgr" and
// the JID is listed. The other apps show the person's name in its place. Mentions come from
// metaMentions: in order, inside the text, not overlapping.
func e2eeMentionText(text string, mentions socket.Mentions) (string, []string) {
	if len(mentions) == 0 {
		return text, nil
	}
	units := utf16.Encode([]rune(text))
	var out []uint16
	var jids []string
	last := 0
	for _, m := range mentions {
		jid := watypes.NewJID(strconv.FormatInt(m.ID, 10), watypes.MessengerServer).String()
		out = append(out, units[last:m.Offset]...)
		out = append(out, utf16.Encode([]rune("@"+jid))...)
		last = m.Offset + m.Length
		if !slices.Contains(jids, jid) {
			jids = append(jids, jid)
		}
	}
	out = append(out, units[last:]...)
	return string(utf16.Decode(out)), jids
}

// nameFBMentions: a received encrypted Messenger text with each "@<id>@msgr" from MentionedJID
// replaced by the person's name, as the library's own bridge shows it (mautrix-meta
// msgconv/from-whatsapp.go: the name takes the place of "@" + JID). Someone this process can't name
// reads "@<id>", never the JID.
func nameFBMentions(text string, jids []string, name func(int64) string) string {
	for _, s := range jids {
		j, err := watypes.ParseJID(s)
		if err != nil || j.User == "" {
			continue
		}
		label := "@" + j.User
		if id, err := strconv.ParseInt(j.User, 10, 64); err == nil {
			if n := name(id); n != "" {
				label = n
			}
		}
		text = strings.ReplaceAll(text, "@"+s, label)
	}
	return text
}
