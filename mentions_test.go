package main

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"unicode/utf16"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/whatsmeow/proto/waArmadilloXMA"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waE2E"
	watypes "go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// One rule with the server (core/mentions.ts TOKEN): "@" then 5 to 24 digits, no ASCII letter or
// digit before the "@", no digit after the run; anything else may touch it.
func TestMentionTokens(t *testing.T) {
	for text, want := range map[string][]string{
		"@45550100000001 wanna go ?":            {"45550100000001"},
		"hi @447700900123 and @1234, @12345":    {"447700900123", "12345"},
		"(@971501234567)":                       {"971501234567"},
		"mail me a@b.com @ noon @x":             nil,
		"@123abc @12345abc":                     {"12345"},
		"و@45550100000001":                      {"45550100000001"},
		"_@45550100000001_":                     {"45550100000001"},
		"@45550100000001さん":                     {"45550100000001"},
		"a@12345678 9@12345678":                 nil,
		"@1234567890123456789012345":            nil,
		"@123456789012345678901234":             {"123456789012345678901234"},
		"@447700900123 @447700900123 @44770090": {"447700900123", "44770090"},
		"":                                      nil,
	} {
		if got := mentionTokens(text); !reflect.DeepEqual(got, want) {
			t.Errorf("mentionTokens(%q) = %v, want %v", text, got, want)
		}
	}
}

// Only JIDs whose "@token" is in the text count; "@12345" is not in "@123456".
func TestMentionedIn(t *testing.T) {
	ci := &waE2E.ContextInfo{
		MentionedJID: []string{"45550100000001@lid", "447700900123@s.whatsapp.net", "12345@s.whatsapp.net", "55555@lid", "45550100000001@lid"},
		GroupMentions: []*waE2E.GroupMention{
			{GroupJID: proto.String("120363000000000001@g.us"), GroupSubject: proto.String("Team")},
			{GroupJID: proto.String("120363000000000002@g.us")},
		},
	}
	users, groups := mentionedIn(ci, "@45550100000001 @447700900123 @123456 see @120363000000000001")
	var got []string
	for _, u := range users {
		got = append(got, u.String())
	}
	if want := []string{"45550100000001@lid", "447700900123@s.whatsapp.net"}; !reflect.DeepEqual(got, want) {
		t.Errorf("users = %v, want %v", got, want)
	}
	if len(groups) != 1 || groups[0].GetGroupSubject() != "Team" {
		t.Errorf("groups = %v, want only Team", groups)
	}
	if u, g := mentionedIn(nil, "@1"); u != nil || g != nil {
		t.Errorf("nil context info mentions someone")
	}
}

func TestMentionsMe(t *testing.T) {
	const pn, lid = "971500000001", "45550100000001"
	jids := func(s ...string) (out []watypes.JID) {
		for _, x := range s {
			j, _ := watypes.ParseJID(x)
			out = append(out, j)
		}
		return
	}
	cases := []struct {
		name  string
		users []watypes.JID
		ci    *waE2E.ContextInfo
		want  bool
	}{
		{"our LID mentioned", jids(lid + "@lid"), nil, true},
		{"our phone mentioned", jids(pn + "@s.whatsapp.net"), nil, true},
		{"someone else", jids("447700900123@s.whatsapp.net"), nil, false},
		{"reply to our message (LID)", nil, &waE2E.ContextInfo{StanzaID: proto.String("ABC"), Participant: proto.String(lid + "@lid")}, true},
		{"reply to our message (phone, device)", nil, &waE2E.ContextInfo{StanzaID: proto.String("ABC"), Participant: proto.String(pn + ":3@s.whatsapp.net")}, true},
		{"reply to someone else", nil, &waE2E.ContextInfo{StanzaID: proto.String("ABC"), Participant: proto.String("447700900123@s.whatsapp.net")}, false},
		{"participant without a reply", nil, &waE2E.ContextInfo{Participant: proto.String(lid + "@lid")}, false},
	}
	for _, tc := range cases {
		if got := mentionsMe(tc.users, tc.ci, pn, lid); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
	if isOwn("", "", "") {
		t.Errorf("empty user is own")
	}
}

func TestClassifyToken(t *testing.T) {
	const pn, lid = "971500000001", "45550100000001"
	known := map[string]bool{"111111111111111@lid": true, "447700900123@s.whatsapp.net": true}
	isKnown := func(j watypes.JID) bool { return known[j.String()] }
	for token, want := range map[string]string{
		lid:               lid + "@lid",
		pn:                pn + "@s.whatsapp.net",
		"111111111111111": "111111111111111@lid",
		"447700900123":    "447700900123@s.whatsapp.net",
		"999":             "",
		"12a":             "",
		"":                "",
	} {
		j, ok := classifyToken(token, pn, lid, isKnown)
		got := ""
		if ok {
			got = j.String()
		}
		if got != want {
			t.Errorf("classifyToken(%q) = %q, want %q", token, got, want)
		}
	}
}

// A token names a member in the form the group lists them: its own form, else its other form.
func TestMemberForm(t *testing.T) {
	saraLID, saraPN := watypes.NewJID("40990000000002", watypes.HiddenUserServer), watypes.NewJID("971500000002", watypes.DefaultUserServer)
	tomPN, tomLID := watypes.NewJID("447700900123", watypes.DefaultUserServer), watypes.NewJID("40990000000004", watypes.HiddenUserServer)
	pairs := map[watypes.JID]watypes.JID{saraLID: saraPN, saraPN: saraLID, tomPN: tomLID, tomLID: tomPN}
	other := func(j watypes.JID) watypes.JID { return pairs[j] }
	members := map[watypes.JID]bool{saraLID: true, tomPN: true}
	for token, want := range map[string]string{
		saraLID.User:   saraLID.String(), // listed as written
		saraPN.User:    saraLID.String(), // phone token of a member listed by LID
		tomLID.User:    tomPN.String(),   // LID token of a member listed by phone
		tomPN.User:     tomPN.String(),
		"447700900999": "", // not a member
		"4479a":        "",
	} {
		j, ok := memberForm(token, members, other)
		got := ""
		if ok {
			got = j.String()
		}
		if got != want {
			t.Errorf("memberForm(%q) = %q, want %q", token, got, want)
		}
	}
	if _, ok := memberForm(saraLID.User, nil, other); ok {
		t.Errorf("a group with no known members named someone")
	}
}

// What goes out: a resolved token as "@" + the JID's user, listed once; an unresolved one as
// "@" + its label, or as written when it has none; the rest of the text untouched.
func TestOutgoingMentions(t *testing.T) {
	asked := map[string]int{}
	resolve := func(t string) (watypes.JID, bool) {
		asked[t]++
		switch t {
		case "45550100000001":
			return watypes.NewJID(t, watypes.HiddenUserServer), true
		case "447700900123":
			return watypes.NewJID(t, watypes.DefaultUserServer), true
		case "971500000002": // written as a phone number, the group lists them by LID
			return watypes.NewJID("40990000000002", watypes.HiddenUserServer), true
		}
		return watypes.JID{}, false
	}
	labels := map[string]string{"447700900999": "Tom Lee", "971500000002": "Sara"}
	text, jids := outgoingMentions("@45550100000001 and @447700900123, @971500000002 and @447700900999 or @447700900888 @999 call @447700900123!", labels, resolve)
	if want := "@45550100000001 and @447700900123, @40990000000002 and @Tom Lee or @447700900888 @999 call @447700900123!"; text != want {
		t.Errorf("text = %q\nwant   %q", text, want)
	}
	if want := []string{"45550100000001@lid", "447700900123@s.whatsapp.net", "40990000000002@lid"}; !reflect.DeepEqual(jids, want) {
		t.Errorf("jids = %v, want %v", jids, want)
	}
	if asked["447700900123"] != 1 {
		t.Errorf("a repeated token was resolved %d times", asked["447700900123"])
	}
	if text, jids := outgoingMentions("no mentions", labels, resolve); text != "no mentions" || jids != nil {
		t.Errorf("plain text = %q, %v", text, jids)
	}
}

// The wire shape the server reads.
func TestMentionJSON(t *testing.T) {
	b, _ := json.Marshal(Handles{Handles: []Mention{
		{Token: "45550100000001", Handle: "45550100000001@lid", AltHandle: "971500000001@s.whatsapp.net", Name: "Leo", Self: true},
		{Token: "120363000000000001", Handle: "120363000000000001@g.us"},
	}})
	want := `{"handles":[{"token":"45550100000001","handle":"45550100000001@lid","alt_handle":"971500000001@s.whatsapp.net","name":"Leo","self":true},{"token":"120363000000000001","handle":"120363000000000001@g.us"}]}`
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
	b, _ = json.Marshal(Handles{Handles: []Mention{}})
	if string(b) != `{"handles":[]}` {
		t.Errorf("empty result = %s", b)
	}
}

// Instagram and Messenger: the server's ranges (UTF-16 units over the text, the "@" included) go out
// unchanged and in text order, whatever comes before them (an emoji is 2 units, Arabic 1 a letter).
func TestMetaMentions(t *testing.T) {
	person := func(id int64, at, n int) socket.Mention {
		return socket.Mention{ID: id, Offset: at, Length: n, Type: socket.MentionTypePerson}
	}
	for _, tc := range []struct {
		text   string
		ranges []mentionRange
		want   socket.Mentions
	}{
		{"😀 @Sam hi", []mentionRange{{At: 3, Len: 4, ID: "101"}}, socket.Mentions{person(101, 3, 4)}},
		{"مرحبا @سارة", []mentionRange{{At: 6, Len: 5, ID: "102"}}, socket.Mentions{person(102, 6, 5)}},
		{"😀 @Sam and @Sara", []mentionRange{{At: 12, Len: 5, ID: "102"}, {At: 3, Len: 4, ID: "101"}},
			socket.Mentions{person(101, 3, 4), person(102, 12, 5)}},
	} {
		got := metaMentions("test", tc.text, tc.ranges)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%q: %+v\nwant %+v", tc.text, got, tc.want)
		}
		units := utf16.Encode([]rune(tc.text))
		for _, m := range got {
			if s := string(utf16.Decode(units[m.Offset : m.Offset+m.Length])); !strings.HasPrefix(s, "@") {
				t.Errorf("%q: range %d+%d reads %q, not the mention", tc.text, m.Offset, m.Length, s)
			}
		}
	}
}

// A range that can't go out is dropped and the rest still goes: a mention never fails a send.
func TestMetaMentionsDropBadSpans(t *testing.T) {
	const text = "😀 @Sam and @Sara" // 17 UTF-16 units: the emoji takes 2
	good := mentionRange{At: 3, Len: 4, ID: "101"}
	want := socket.Mentions{{ID: 101, Offset: 3, Length: 4, Type: socket.MentionTypePerson}}
	for _, tc := range []struct {
		name string
		bad  mentionRange
	}{
		{"runs past the end", mentionRange{At: 12, Len: 6, ID: "102"}},
		{"starts past the end", mentionRange{At: 18, Len: 1, ID: "102"}},
		{"negative start", mentionRange{At: -1, Len: 4, ID: "102"}},
		{"empty", mentionRange{At: 12, Len: 0, ID: "102"}},
		{"starts inside the emoji", mentionRange{At: 1, Len: 1, ID: "102"}},
		{"ends inside the emoji", mentionRange{At: 0, Len: 1, ID: "102"}},
		{"a name, not an id", mentionRange{At: 12, Len: 5, ID: "sara"}},
		{"id zero", mentionRange{At: 12, Len: 5, ID: "0"}},
		{"negative id", mentionRange{At: 12, Len: 5, ID: "-102"}},
		{"no id", mentionRange{At: 12, Len: 5, ID: ""}},
		{"id too long", mentionRange{At: 12, Len: 5, ID: "99999999999999999999"}},
	} {
		if got := metaMentions("test", text, []mentionRange{tc.bad, good}); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %+v, want only the good one", tc.name, got)
		}
		if got := metaMentions("test", text, []mentionRange{tc.bad}); got != nil {
			t.Errorf("%s alone: %+v, want none", tc.name, got)
		}
	}
	// Two ranges over the same letters: the one that starts first is kept, the other is dropped.
	if got := metaMentions("test", text, []mentionRange{{At: 5, Len: 4, ID: "102"}, good}); !reflect.DeepEqual(got, want) {
		t.Errorf("overlapping: %+v, want only the first", got)
	}
	// Nothing kept sends exactly what a send without mentions sends.
	if got := metaMentions("test", text, nil); got != nil {
		t.Errorf("no ranges: %+v", got)
	}
	if d := socket.Mentions(nil).ToData(); d != nil {
		t.Errorf("Messenger with no mentions: %+v, want no mention data", d)
	}
	if m, ids, cmds := slidetypes.SocketMentionsToInput(nil); m != nil || ids != nil || cmds != nil {
		t.Errorf("Instagram with no mentions: %v %v %v", m, ids, cmds)
	}
}

// send_message params as the server writes them, through the RPC decoder: the ranges come out as
// metaMentions reads them. A range in another shape decodes empty and is dropped; the send still
// decodes.
func TestSendParamsMentionsJSON(t *testing.T) {
	decode := func(raw string) sendParams {
		t.Helper()
		var got sendParams
		if _, e := call(json.RawMessage(raw), func(p sendParams) (any, *rpcErr) { got = p; return nil, nil }); e != nil {
			t.Fatalf("decode %s: %+v", raw, e)
		}
		return got
	}
	p := decode(`{"account_id":"a1","thread_id":"340282366841710300949128100000000001","text":"😀 @Sam and @Sara","client_id":"c1","mentions":[{"at":3,"len":4,"id":"17841400000000001"},{"at":12,"len":5,"id":"17841400000000002"}]}`)
	want := []mentionRange{{At: 3, Len: 4, ID: "17841400000000001"}, {At: 12, Len: 5, ID: "17841400000000002"}}
	if p.Text != "😀 @Sam and @Sara" || !reflect.DeepEqual(p.Mentions, want) {
		t.Errorf("decoded %q %+v, want %+v", p.Text, p.Mentions, want)
	}

	p = decode(`{"account_id":"a1","thread_id":"t","text":"😀 @Sam and @Sara","mentions":[{"at":3,"len":4,"id":101},{"at":"12","len":5,"id":"102"},{"at":12,"len":5},"x",{"at":12,"len":5,"id":"102","bare":true}]}`)
	want = []mentionRange{{At: 3, Len: 4, ID: "101"}, {}, {At: 12, Len: 5}, {}, {At: 12, Len: 5, ID: "102"}}
	if !reflect.DeepEqual(p.Mentions, want) {
		t.Errorf("odd shapes decoded %+v, want %+v", p.Mentions, want)
	}
	kept := socket.Mentions{{ID: 101, Offset: 3, Length: 4, Type: socket.MentionTypePerson}, {ID: 102, Offset: 12, Length: 5, Type: socket.MentionTypePerson}}
	if got := metaMentions("test", p.Text, p.Mentions); !reflect.DeepEqual(got, kept) {
		t.Errorf("odd shapes kept %+v, want %+v", got, kept)
	}
}

// The same mentions as each channel sends them: Instagram as offset/length/fbid plus the ids, plain
// Messenger as comma lists, encrypted Messenger as "@<id>@msgr" in the text plus the JIDs.
func TestMetaMentionEncodings(t *testing.T) {
	const text = "😀 @Sam and @Sara"
	ranges := []mentionRange{{At: 12, Len: 5, ID: "102"}, {At: 3, Len: 4, ID: "101"}}

	ig, ids, _ := slidetypes.SocketMentionsToInput(metaMentions("instagram", text, ranges))
	if want := []slidetypes.InputMention{{Offset: 3, Length: 4, FBID: 101}, {Offset: 12, Length: 5, FBID: 102}}; !reflect.DeepEqual(ig, want) {
		t.Errorf("Instagram mentions = %+v\nwant %+v", ig, want)
	}
	if want := []string{"101", "102"}; !reflect.DeepEqual(ids, want) {
		t.Errorf("Instagram mentioned ids = %v, want %v", ids, want)
	}
	if b, _ := json.Marshal(ig[0]); string(b) != `{"offset":3,"length":4,"fbid":"101"}` {
		t.Errorf("Instagram wire = %s", b)
	}

	data := metaMentions("messenger", text, ranges).ToData()
	if want := (&socket.MentionData{MentionIDs: "101,102", MentionOffsets: "3,12", MentionLengths: "4,5", MentionTypes: "p,p"}); !reflect.DeepEqual(data, want) {
		t.Errorf("Messenger mention data = %+v\nwant %+v", data, want)
	}

	e2ee, jids := e2eeMentionText(text, metaMentions("messenger", text, ranges))
	if e2ee != "😀 @101@msgr and @102@msgr" || !reflect.DeepEqual(jids, []string{"101@msgr", "102@msgr"}) {
		t.Errorf("encrypted = %q %v", e2ee, jids)
	}
	// Arabic before each mention, and the same person twice: listed once.
	const arabic = "مرحبا @سارة و @سارة"
	e2ee, jids = e2eeMentionText(arabic, metaMentions("messenger", arabic, []mentionRange{{At: 6, Len: 5, ID: "101"}, {At: 14, Len: 5, ID: "101"}}))
	if e2ee != "مرحبا @101@msgr و @101@msgr" || !reflect.DeepEqual(jids, []string{"101@msgr"}) {
		t.Errorf("encrypted Arabic = %q %v", e2ee, jids)
	}
	if s, j := e2eeMentionText(text, nil); s != text || j != nil {
		t.Errorf("encrypted with no mentions = %q %v, want the text as typed", s, j)
	}
}

// A received encrypted Messenger mention reads as the person's name, never the raw JID.
func TestNameFBMentions(t *testing.T) {
	names := map[int64]string{101: "Sara Ali"}
	name := func(id int64) string { return names[id] }
	const text = "hi @101@msgr and @102@msgr"
	if got := nameFBMentions(text, []string{"101@msgr", "102@msgr"}, name); got != "hi Sara Ali and @102" {
		t.Errorf("named = %q", got)
	}
	if got := nameFBMentions(text, nil, name); got != text {
		t.Errorf("no mentions = %q", got)
	}
	c := newTestMessenger(t)
	c.recordThreads(&table.LSTable{LSVerifyContactRowExists: []*table.LSVerifyContactRowExists{{ContactId: 101, Name: "Sara Ali"}}})
	if got := c.namedMentions("@101@msgr look", []string{"101@msgr"}); got != "Sara Ali look" {
		t.Errorf("from the contacts held = %q", got)
	}
}

// Encrypted Messenger texts and captions keep who they mention, for nameFBMentions.
func TestFBMentionedJID(t *testing.T) {
	jids := []string{"101@msgr"}
	mt := &waCommon.MessageText{Text: proto.String("hi @101@msgr"), MentionedJID: jids}
	for _, tc := range []struct {
		name string
		c    *waConsumerApplication.ConsumerApplication_Content
	}{
		{"text", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_MessageText{MessageText: mt}}},
		{"extended text", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_ExtendedTextMessage{
			ExtendedTextMessage: &waConsumerApplication.ConsumerApplication_ExtendedTextMessage{Text: mt}}}},
	} {
		if p := classifyConsumer(tc.c); p.Text != "hi @101@msgr" || !reflect.DeepEqual(p.MentionedJID, jids) {
			t.Errorf("%s: %q %v", tc.name, p.Text, p.MentionedJID)
		}
	}
	for _, tc := range []struct {
		name string
		c    *waConsumerApplication.ConsumerApplication_Content
		want []string
	}{
		{"photo caption", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_ImageMessage{
			ImageMessage: &waConsumerApplication.ConsumerApplication_ImageMessage{Caption: mt}}}, jids},
		{"video caption", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_VideoMessage{
			VideoMessage: &waConsumerApplication.ConsumerApplication_VideoMessage{Caption: mt}}}, jids},
		// A view-once one has no caption here at all (TestMessengerViewOnceIsAMarker).
		{"view-once video caption", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_ViewOnceMessage{
			ViewOnceMessage: &waConsumerApplication.ConsumerApplication_ViewOnceMessage{ViewOnceContent: &waConsumerApplication.ConsumerApplication_ViewOnceMessage_VideoMessage{
				VideoMessage: &waConsumerApplication.ConsumerApplication_VideoMessage{Caption: mt}}}}}, nil},
		{"no caption", &waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_ImageMessage{
			ImageMessage: &waConsumerApplication.ConsumerApplication_ImageMessage{}}}, nil},
	} {
		if got := fbCaptionMentions(tc.c); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, got, tc.want)
		}
	}
	if p := fbExtended(&waArmadilloXMA.ExtendedContentMessage{MessageText: proto.String("hi @101@msgr"), MentionedJID: jids}); p.Text != "hi @101@msgr" || !reflect.DeepEqual(p.MentionedJID, jids) {
		t.Errorf("extended content: %q %v", p.Text, p.MentionedJID)
	}
}
