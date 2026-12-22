package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/plutioandco/convolios-meta-bridge/linkedingo"
)

const (
	liTestSelf  = "ACoAAAselfSELFselfSELFselfSELF"
	liTestSara  = "ACoAABsaraSARAsaraSARAsaraSARA"
	liTestOmar  = "ACoAACoMarOMARomarOMARomarOMAR"
	liTestThird = "ACoAADthirdTHIRDthirdTHIRDthird"
)

// reasonOf is the code an error reaches the parent with.
func reasonOf(err error) string {
	var le *limitError
	var pr *providerRefusal
	var ns *notSent
	switch {
	case errors.As(err, &le):
		return le.kind.Error()
	case errors.As(err, &pr):
		return pr.reason
	case errors.As(err, &ns):
		return ns.reason
	case err == nil:
		return ""
	}
	return "raw:" + err.Error()
}

func TestLinkedInMentionsCountRunes(t *testing.T) {
	text := "Hi 👋 @Sara Lee, and @Omar"
	resolve := func(id string) (string, bool) { return id, liMemberRe.MatchString(id) }
	// UTF-16: "Hi " 3, the emoji 2, " " 1, so "@Sara Lee" starts at 6; in runes it starts at 5.
	got := linkedinMentions(text, []mentionRange{{At: 6, Len: 9, ID: liTestSara}, {At: 21, Len: 5, ID: liTestOmar}}, resolve)
	if len(got) != 2 {
		t.Fatalf("want 2 mentions, got %d", len(got))
	}
	if got[0].Start != 5 || got[0].Length != 9 {
		t.Fatalf("first mention at %d len %d, want 5 len 9", got[0].Start, got[0].Length)
	}
	if got[1].Start != 20 || got[1].Length != 5 {
		t.Fatalf("second mention at %d len %d, want 20 len 5", got[1].Start, got[1].Length)
	}
	if u := got[0].AttributeKindUnion.Entity.URN.String(); u != "urn:li:fsd_profile:"+liTestSara {
		t.Fatalf("entity urn %q", u)
	}
	b, _ := json.Marshal(got[0])
	if !strings.Contains(string(b), `"attributeKindUnion":{"entity":{"urn":"urn:li:fsd_profile:`+liTestSara+`"}}`) {
		t.Fatalf("wire shape %s", b)
	}
}

func TestLinkedInMentionsDropWhatDoesNotLineUp(t *testing.T) {
	text := "Hi 👋 @Sara"
	resolve := func(id string) (string, bool) { return id, id == liTestSara }
	cases := map[string]mentionRange{
		"splits the emoji": {At: 4, Len: 6, ID: liTestSara},
		"past the end":     {At: 6, Len: 50, ID: liTestSara},
		"unknown member":   {At: 6, Len: 5, ID: liTestOmar},
		"empty":            {At: 6, Len: 0, ID: liTestSara},
	}
	for name, r := range cases {
		if got := linkedinMentions(text, []mentionRange{r}, resolve); len(got) != 0 {
			t.Errorf("%s: want dropped, got %+v", name, got)
		}
	}
	over := linkedinMentions(text, []mentionRange{{At: 6, Len: 5, ID: liTestSara}, {At: 7, Len: 2, ID: liTestSara}}, resolve)
	if len(over) != 1 {
		t.Fatalf("overlap: want 1 kept, got %d", len(over))
	}
	if linkedinMentions(text, nil, resolve) != nil {
		t.Fatal("no ranges must give no attributes")
	}
}

func TestLinkedInURNRoundTrip(t *testing.T) {
	c := &linkedinConn{selfURN: linkedingo.NewURN(liTestSelf).AsFsdProfile()}
	conv := c.convURN("2-abcDEF==")
	if conv.String() != "urn:li:msg_conversation:(urn:li:fsd_profile:"+liTestSelf+",2-abcDEF==)" {
		t.Fatalf("conversation urn %q", conv.String())
	}
	if got := liBareID(conv.ID()); got != "2-abcDEF==" {
		t.Fatalf("bare id %q", got)
	}
	parsed := linkedingo.NewURN(conv.String())
	if liBareID(parsed.ID()) != "2-abcDEF==" {
		t.Fatalf("parsed bare id %q", liBareID(parsed.ID()))
	}
	if got := liBareID(c.msgURN("2-msg").ID()); got != "2-msg" {
		t.Fatalf("message bare id %q", got)
	}
	if liBareID("plain") != "plain" {
		t.Fatal("a plain id must come back unchanged")
	}
}

func TestLinkedInSlug(t *testing.T) {
	cases := map[string]string{
		"https://www.linkedin.com/in/sara-lee-12ab/":             "sara-lee-12ab",
		"https://www.linkedin.com/in/sara.lee?trk=profile":       "sara.lee",
		"https://www.linkedin.com/company/acme":                  "",
		"https://www.linkedin.com/in/" + strings.Repeat("a", 70): "",
	}
	for in, want := range cases {
		if got := liSlug(in); got != want {
			t.Errorf("liSlug(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestLinkedInProfileIdentity(t *testing.T) {
	cases := map[string]string{
		"https://www.linkedin.com/in/sara-lee-12ab/":        "sara-lee-12ab",
		"linkedin.com/in/sara-lee?miniProfileUrn=x":         "sara-lee",
		"https://www.linkedin.com/in/jos%C3%A9-garc%C3%ADa": "josé-garcía",
		"sara-lee":                              "sara-lee",
		liTestSara:                              liTestSara,
		"urn:li:fsd_profile:" + liTestSara:      liTestSara,
		"https://www.linkedin.com/company/acme": "",
		"":                                      "",
		"two words":                             "",
	}
	for in, want := range cases {
		got, ok := liProfileIdentity(in)
		if got != want || ok != (want != "") {
			t.Errorf("liProfileIdentity(%q) = %q %v, want %q", in, got, ok, want)
		}
	}
}

func TestLinkedInSendErrorCodes(t *testing.T) {
	sg := NewSafeguards("linkedin", time.Now())
	cases := []struct {
		err  error
		want string
	}{
		{&linkedingo.ResponseError{StatusCode: http.StatusUnauthorized}, "linkedin_logged_out"},
		{linkedingo.ErrTokenInvalidated, "linkedin_logged_out"},
		{&linkedingo.ResponseError{StatusCode: http.StatusForbidden}, "linkedin_refused"},
		{&linkedingo.ResponseError{StatusCode: http.StatusNotFound}, "linkedin_thread_not_found"},
		{&linkedingo.ResponseError{StatusCode: http.StatusTooManyRequests}, "provider_rate_limited"},
		{&linkedingo.ResponseError{StatusCode: 999}, "provider_rate_limited"},
		{linkedingo.ErrClientIsNil, "not_connected"},
		{&notSent{reason: "caption_unsupported", err: errors.New("x")}, "caption_unsupported"},
		{&limitError{ErrNewChatBudget, time.Hour}, "new_chat_budget"},
		{errors.New("timeout"), "raw:timeout"},
	}
	for _, tc := range cases {
		if got := reasonOf(linkedinSendError(tc.err, sg)); got != tc.want {
			t.Errorf("%v: got %q, want %q", tc.err, got, tc.want)
		}
	}
	// The codes must be the ones the parent sorts: -32011 refused, -32012 not sent, -32010 later.
	if e := sendError(linkedinSendError(&linkedingo.ResponseError{StatusCode: 404}, sg)); e.Code != -32011 {
		t.Fatalf("404 code %d", e.Code)
	}
	if e := sendError(linkedinSendError(linkedingo.ErrClientIsNil, sg)); e.Code != -32012 {
		t.Fatalf("no client code %d", e.Code)
	}
	if e := sendError(linkedinSendError(&linkedingo.ResponseError{StatusCode: 429}, sg)); e.Code != -32010 {
		t.Fatalf("429 code %d", e.Code)
	}
}

func liMsg(t *testing.T, raw string) linkedingo.Message {
	t.Helper()
	var m linkedingo.Message
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func TestLinkedInBuildMessage(t *testing.T) {
	img := liBuildMessage(liMsg(t, `{"body":{"text":"look"},"deliveredAt":1765000000000,"renderContent":[{"vectorImage":{"rootUrl":"https://media.licdn.com/x/","artifacts":[{"width":100,"height":80,"fileIdentifyingUrlPathSegment":"small"},{"width":800,"height":600,"fileIdentifyingUrlPathSegment":"big"}]}}]}`), false)
	if img.Direction != "inbound" || img.BodyText != "look" || len(img.Attach) != 1 {
		t.Fatalf("image message %+v", img)
	}
	if a := img.Attach[0]; a.Kind != "image" || a.URL != "https://media.licdn.com/x/big" || a.Width != 800 || a.MediaRef != "li:https://media.licdn.com/x/big" {
		t.Fatalf("image attachment %+v", a)
	}
	if img.SentAt.UnixMilli() != 1765000000000 {
		t.Fatalf("sent at %v", img.SentAt)
	}

	file := liBuildMessage(liMsg(t, `{"renderContent":[{"file":{"name":"deck.pdf","mediaType":"application/pdf","byteSize":2048,"url":"https://f/x"}}]}`), true)
	if file.Direction != "outbound" || len(file.Attach) != 1 || file.Attach[0].Kind != "document" || file.Attach[0].Name != "deck.pdf" || file.Attach[0].Size != 2048 {
		t.Fatalf("file message %+v", file)
	}

	voice := liBuildMessage(liMsg(t, `{"renderContent":[{"audio":{"duration":4200,"url":"https://a/v"}}]}`), false)
	if len(voice.Attach) != 1 || voice.Attach[0].Kind != "voice" || voice.Attach[0].Duration != 4 {
		t.Fatalf("voice message %+v", voice.Attach)
	}

	reply := liBuildMessage(liMsg(t, `{"body":{"text":"yes"},"renderContent":[{"repliedMessageContent":{"originalMessage":{"entityUrn":"urn:li:msg_message:(urn:li:fsd_profile:`+liTestSelf+`,2-orig)","body":{"text":"lunch?"}}}}]}`), false)
	if reply.ReplyToID != "2-orig" || reply.QuotedText != "lunch?" {
		t.Fatalf("reply %+v", reply)
	}

	call := liBuildMessage(liMsg(t, `{"renderContent":[{"callMessageContent":{"callStatus":"MISSED"}}]}`), false)
	if call.Activity == nil || call.Activity.Kind != "call" || call.Activity.Outcome != "missed" {
		t.Fatalf("call %+v", call.Activity)
	}

	sys := liBuildMessage(liMsg(t, `{"body":{"text":"Sara joined"},"messageBodyRenderFormat":"SYSTEM"}`), false)
	if sys.Activity == nil || sys.Activity.Kind != "notice" || sys.BodyText != "" {
		t.Fatalf("system %+v", sys)
	}

	fallback := liBuildMessage(liMsg(t, `{"renderContentFallbackText":"Sent a post","renderContent":[{"hostUrnData":{}}]}`), false)
	if fallback.BodyText != "Sent a post" {
		t.Fatalf("fallback %q", fallback.BodyText)
	}
}

func TestLinkedInMentionsSelf(t *testing.T) {
	body := linkedingo.AttributedText{Text: "@Leo hi", Attributes: []linkedingo.Attribute{{Start: 0, Length: 4,
		AttributeKind: linkedingo.AttributeKind{Entity: &linkedingo.Entity{URN: linkedingo.NewURN("urn:li:fsd_profile:" + liTestSelf)}}}}}
	if !liMentionsSelf(body, liTestSelf) {
		t.Fatal("a mention of the account must count")
	}
	if liMentionsSelf(body, liTestSara) {
		t.Fatal("a mention of someone else must not count")
	}
	if liMentionsSelf(linkedingo.AttributedText{Text: "@Leo hi"}, liTestSelf) {
		t.Fatal("plain text is not a mention")
	}
}

// ─── Outreach ─────────────────────────────────────────────────────────────────

type fakeLiAPI struct {
	invites   []string // "<urn>|<note>"
	resolves  int
	checks    int
	inviteErr error
	distance  string
	profiles  map[string]*linkedingo.ProfileRef
}

func (f *fakeLiAPI) ResolveProfile(_ context.Context, id string) (*linkedingo.ProfileRef, error) {
	f.resolves++
	if p := f.profiles[id]; p != nil {
		return p, nil
	}
	return nil, &linkedingo.ResponseError{StatusCode: 404}
}

func (f *fakeLiAPI) NetworkDistance(context.Context, string) (string, error) {
	f.checks++
	return f.distance, nil
}

func (f *fakeLiAPI) SendInvitation(_ context.Context, m linkedingo.URN, note string) error {
	f.invites = append(f.invites, m.String()+"|"+note)
	return f.inviteErr
}

type liClock struct{ t time.Time }

func (c *liClock) now() time.Time      { return c.t }
func (c *liClock) add(d time.Duration) { c.t = c.t.Add(d) }

func newTestOutreach(known map[string]bool) (*liOutreach, *fakeLiAPI, *liClock) {
	api := &fakeLiAPI{profiles: map[string]*linkedingo.ProfileRef{
		"sara-lee": {ID: liTestSara, PublicID: "sara-lee", FirstName: "Sara", LastName: "Lee"},
	}}
	clk := &liClock{t: time.Date(2026, 12, 15, 9, 0, 0, 0, time.Local)}
	o := newLiOutreach(api, nil, nil, func(id string) (string, bool) {
		for real, first := range known {
			if strings.EqualFold(real, id) {
				return real, first
			}
		}
		return id, false
	})
	o.now = clk.now
	return o, api, clk
}

func TestLinkedInInviteWithNote(t *testing.T) {
	o, api, _ := newTestOutreach(nil)
	res, err := o.Invite(context.Background(), liInviteParams{Profile: "https://www.linkedin.com/in/sara-lee/", Note: "Hi Sara, loved your talk.", ClientID: "c1"})
	if err != nil {
		t.Fatal(err)
	}
	if len(api.invites) != 1 || api.invites[0] != "urn:li:fsd_profile:"+liTestSara+"|Hi Sara, loved your talk." {
		t.Fatalf("invites %v", api.invites)
	}
	if res["member_id"] != liTestSara || res["state"] != liInvPending || res["invites_today"] != 1 || res["invite_cap"] != liInviteCapWeekOne {
		t.Fatalf("result %v", res)
	}
	st := o.State()
	if st["notes_month"] != 1 || st["invites_today"] != 1 || st["status"] != liOutOK {
		t.Fatalf("state %v", st)
	}
	per := o.st.People[liTestSara]
	if per == nil || per.State != liInvPending || per.Name != "Sara Lee" || per.PublicID != "sara-lee" || !per.Note {
		t.Fatalf("person %+v", per)
	}

	// The same client id again: the first answer, nothing sent.
	again, err := o.Invite(context.Background(), liInviteParams{Profile: "sara-lee", ClientID: "c1"})
	if err != nil || again["duplicate"] != true || len(api.invites) != 1 {
		t.Fatalf("duplicate: %v %v, %d invites", again, err, len(api.invites))
	}
}

func TestLinkedInInviteSpacingCapAndHours(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	ids := []string{"ACoAAA1aaaaaaaaaaaaaaaaaaaaaaa", "ACoAAA2aaaaaaaaaaaaaaaaaaaaaaa", "ACoAAA3aaaaaaaaaaaaaaaaaaaaaaa",
		"ACoAAA4aaaaaaaaaaaaaaaaaaaaaaa", "ACoAAA5aaaaaaaaaaaaaaaaaaaaaaa", "ACoAAA6aaaaaaaaaaaaaaaaaaaaaaa"}
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: ids[0], ClientID: "a0"}); err != nil {
		t.Fatal(err)
	}
	// Straight after: the gap between invites.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: ids[1], ClientID: "a1"}); reasonOf(err) != "rate_limited" {
		t.Fatalf("spacing: %v", err)
	}
	for i := 1; i < 5; i++ {
		clk.add(61 * time.Minute)
		if _, err := o.Invite(context.Background(), liInviteParams{Profile: ids[i], ClientID: "b" + ids[i]}); err != nil {
			t.Fatalf("invite %d: %v", i, err)
		}
	}
	clk.add(61 * time.Minute)
	_, err := o.Invite(context.Background(), liInviteParams{Profile: ids[5], ClientID: "c5"})
	if reasonOf(err) != "new_chat_budget" {
		t.Fatalf("cap: %v", err)
	}
	if wait, _ := RetryAfter(err); wait <= 0 || wait > 24*time.Hour {
		t.Fatalf("cap retry %v", wait)
	}
	if len(api.invites) != 5 {
		t.Fatalf("%d invites sent, want 5", len(api.invites))
	}
	// The next morning the day starts over.
	clk.t = time.Date(2026, 12, 16, 8, 30, 0, 0, time.Local)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: ids[5], ClientID: "c5"}); err != nil {
		t.Fatalf("next day: %v", err)
	}
	// Night: nothing goes.
	clk.t = time.Date(2026, 12, 16, 23, 10, 0, 0, time.Local)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "ACoAAA7aaaaaaaaaaaaaaaaaaaaaaa", ClientID: "n"}); reasonOf(err) != "rate_limited" {
		t.Fatalf("night: %v", err)
	}
}

func TestLinkedInInviteCapAfterWeekOne(t *testing.T) {
	o, _, clk := newTestOutreach(nil)
	o.st.FirstInviteAt = clk.t.Add(-8 * 24 * time.Hour).UnixMilli()
	if got := o.State()["invite_cap"]; got != liInviteCapAfter {
		t.Fatalf("cap after week one %v", got)
	}
}

func TestLinkedInInviteNotes(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, Note: strings.Repeat("é", liNoteMax+1), ClientID: "x"}); reasonOf(err) != "linkedin_note_too_long" {
		t.Fatalf("long note: %v", err)
	}
	o.st.Month, o.st.NotesMonth = clk.t.Format("2006-01"), liNoteCapMonth
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "ACoAAA1aaaaaaaaaaaaaaaaaaaaaaa", Note: "hi", ClientID: "y"}); reasonOf(err) != "linkedin_note_budget" {
		t.Fatalf("note budget: %v", err)
	}
	// Without a note it still goes.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "ACoAAA1aaaaaaaaaaaaaaaaaaaaaaa", ClientID: "z"}); err != nil {
		t.Fatalf("no note: %v", err)
	}
	o.st.NotesMonth = 0
	o.st.NoteHashes[noteHash("Same  note")] = liIdenticalNotes
	clk.add(2 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "ACoAAA2aaaaaaaaaaaaaaaaaaaaaaa", Note: "same note", ClientID: "w"}); reasonOf(err) != "identical_text" {
		t.Fatalf("identical: %v", err)
	}
	if len(api.invites) != 1 {
		t.Fatalf("%d invites, want 1", len(api.invites))
	}
}

func TestLinkedInInviteCantResendYet(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	api.inviteErr = &linkedingo.ResponseError{StatusCode: 400, Code: "CANT_RESEND_YET"}
	_, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, Note: "hello", ClientID: "r1"})
	if reasonOf(err) != "linkedin_cant_resend_yet" {
		t.Fatalf("cant resend: %v", err)
	}
	if o.st.NotesMonth != 0 {
		t.Fatalf("a refused note must not count: %d", o.st.NotesMonth)
	}
	api.inviteErr = nil
	clk.add(2 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, ClientID: "r2"}); reasonOf(err) != "linkedin_cant_resend_yet" {
		t.Fatalf("second try: %v", err)
	}
	if len(api.invites) != 1 {
		t.Fatalf("the wait must hold without asking LinkedIn: %d", len(api.invites))
	}
	// Once the wait is over it can go again.
	clk.add(liCantResendWait)
	clk.t = time.Date(clk.t.Year(), clk.t.Month(), clk.t.Day(), 10, 0, 0, 0, time.Local)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, ClientID: "r3"}); err != nil {
		t.Fatalf("after the wait: %v", err)
	}
}

func TestLinkedInInviteRestrictedClearsItself(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	api.inviteErr = &linkedingo.ResponseError{StatusCode: 429}
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, ClientID: "q1"}); reasonOf(err) != "account_restricted" {
		t.Fatalf("429: %v", err)
	}
	if o.State()["status"] != liOutRestricted {
		t.Fatal("status must be restricted")
	}
	api.inviteErr = nil
	clk.add(3 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestOmar, ClientID: "q2"}); reasonOf(err) != "account_restricted" {
		t.Fatalf("while restricted: %v", err)
	}
	if len(api.invites) != 1 {
		t.Fatalf("nothing may go while restricted: %d", len(api.invites))
	}
	clk.t = time.Date(2026, 12, 23, 10, 0, 0, 0, time.Local)
	if o.State()["status"] != liOutOK {
		t.Fatal("restriction must clear by itself")
	}
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestOmar, ClientID: "q3"}); err != nil {
		t.Fatalf("after: %v", err)
	}

	// A limit code in a 4xx counts the same.
	o2, api2, _ := newTestOutreach(nil)
	api2.inviteErr = &linkedingo.ResponseError{StatusCode: 400, Code: "FUSE_LIMIT_EXCEEDED"}
	if _, err := o2.Invite(context.Background(), liInviteParams{Profile: liTestSara, ClientID: "l"}); reasonOf(err) != "account_restricted" {
		t.Fatalf("limit code: %v", err)
	}
}

func TestLinkedInInviteLoggedOut(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	api.inviteErr = &linkedingo.ResponseError{StatusCode: 401}
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestSara, ClientID: "o1"}); reasonOf(err) != "linkedin_logged_out" {
		t.Fatalf("401: %v", err)
	}
	if o.State()["status"] != liOutNeedsUser {
		t.Fatal("status must need the user")
	}
	clk.add(2 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestOmar, ClientID: "o2"}); reasonOf(err) != "linkedin_logged_out" {
		t.Fatalf("after: %v", err)
	}
	// A good connect loads the state without the "needs user".
	b, _ := json.Marshal(o.st)
	var raw map[string]any
	_ = json.Unmarshal(b, &raw)
	o2, _, _ := newTestOutreach(nil)
	o2.load(raw)
	if o2.State()["status"] != liOutOK || o2.st.InvitesToday != 1 {
		t.Fatalf("restored %v", o2.State())
	}
}

func TestLinkedInInviteWho(t *testing.T) {
	o, api, clk := newTestOutreach(map[string]bool{liTestOmar: true, liTestThird: false})
	// A connection already.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: strings.ToLower(liTestOmar), ClientID: "w1"}); reasonOf(err) != "linkedin_already_connected" {
		t.Fatalf("connected: %v", err)
	}
	// Lowercased and never seen: can't rebuild the id.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: strings.ToLower(liTestSara), ClientID: "w2"}); reasonOf(err) != "not_found" {
		t.Fatalf("lowercased: %v", err)
	}
	// Lowercased but seen in a chat: the real id goes.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: strings.ToLower(liTestThird), ClientID: "w3"}); err != nil {
		t.Fatalf("seen: %v", err)
	}
	if !strings.HasSuffix(api.invites[0], liTestThird+"|") {
		t.Fatalf("invite %v", api.invites)
	}
	// Pending already.
	clk.add(2 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: liTestThird, ClientID: "w4"}); reasonOf(err) != "linkedin_already_invited" {
		t.Fatalf("pending: %v", err)
	}
	// A vanity name nobody has.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "https://www.linkedin.com/in/nobody-here", ClientID: "w5"}); reasonOf(err) != "not_found" {
		t.Fatalf("unknown: %v", err)
	}
	// A vanity name is read once, then known.
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "sara-lee", ClientID: "w6"}); err != nil {
		t.Fatal(err)
	}
	before := api.resolves
	clk.add(2 * time.Hour)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "https://www.linkedin.com/in/sara-lee", ClientID: "w7"}); reasonOf(err) != "linkedin_already_invited" {
		t.Fatalf("again: %v", err)
	}
	if api.resolves != before {
		t.Fatal("a known vanity name must not be read again")
	}
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "https://www.linkedin.com/company/acme", ClientID: "w8"}); reasonOf(err) != "not_found" {
		t.Fatalf("company: %v", err)
	}
}

func TestLinkedInAcceptance(t *testing.T) {
	o, api, clk := newTestOutreach(nil)
	if _, err := o.Invite(context.Background(), liInviteParams{Profile: "sara-lee", ClientID: "a"}); err != nil {
		t.Fatal(err)
	}
	// Not due yet: no request.
	if o.checkOne(context.Background()) || api.checks != 0 {
		t.Fatal("a check before it is due")
	}
	clk.add(9 * time.Hour) // 18:00, past the first check
	api.distance = "DISTANCE_2"
	if !o.checkOne(context.Background()) || api.checks != 1 {
		t.Fatal("the due check must run once")
	}
	per := o.st.People[liTestSara]
	if per.State != liInvPending || per.Checks != 1 || per.NextCheck <= clk.t.UnixMilli() {
		t.Fatalf("after a miss %+v", per)
	}
	// Night: no checks.
	clk.t = time.Date(2026, 12, 17, 3, 0, 0, 0, time.Local)
	if o.checkOne(context.Background()) {
		t.Fatal("no checks at night")
	}
	clk.t = time.Date(2026, 12, 18, 12, 0, 0, 0, time.Local)
	api.distance = "DISTANCE_1"
	o.checkOne(context.Background())
	if o.st.People[liTestSara].State != liInvAccepted {
		t.Fatalf("accept by check %+v", o.st.People[liTestSara])
	}

	// Pushed: they show up as a connection in a chat.
	o2, _, _ := newTestOutreach(nil)
	if _, err := o2.Invite(context.Background(), liInviteParams{Profile: liTestOmar, ClientID: "p"}); err != nil {
		t.Fatal(err)
	}
	o2.accepted(liTestOmar)
	if o2.st.People[liTestOmar].State != liInvAccepted {
		t.Fatal("accept by push")
	}
	o2.accepted(liTestSara) // never invited: nothing happens
	if o2.st.People[liTestSara] != nil {
		t.Fatal("an accept for someone never invited must not add them")
	}
	var nilOut *liOutreach
	nilOut.accepted(liTestOmar) // a connection without outreach must not panic

	// Pending past a month goes stale and stops being checked.
	o3, api3, clk3 := newTestOutreach(nil)
	if _, err := o3.Invite(context.Background(), liInviteParams{Profile: liTestOmar, ClientID: "s"}); err != nil {
		t.Fatal(err)
	}
	clk3.add(liPendingStale + 24*time.Hour)
	clk3.t = time.Date(clk3.t.Year(), clk3.t.Month(), clk3.t.Day(), 12, 0, 0, 0, time.Local)
	if o3.checkOne(context.Background()) || api3.checks != 0 || o3.st.People[liTestOmar].State != liInvStale {
		t.Fatalf("stale %+v", o3.st.People[liTestOmar])
	}
}

func TestLinkedInOutreachRPCCodes(t *testing.T) {
	if e := sendError(&limitError{ErrCantResendYet, time.Hour}); e.Code != -32010 || e.Data.(map[string]any)["reason"] != "linkedin_cant_resend_yet" {
		t.Fatalf("cant resend rpc %+v", e)
	}
	if e := sendError(&providerRefusal{reason: "linkedin_already_invited", err: errors.New("x")}); e.Code != -32011 {
		t.Fatalf("already invited rpc %+v", e)
	}
}

func TestLinkedInEditCarriesTags(t *testing.T) {
	c := &linkedinConn{lower: map[string]string{strings.ToLower(liTestSara): liTestSara}}
	var p editParams
	// As the worker sends it: the new text, and the people tagged in it by place (Sara's id lowercased on the way).
	raw := `{"account_id":"1","thread_id":"2-x==","external_id":"m1","text":"Hi @Sara Lee, see you","mentions":[{"at":3,"len":9,"id":"` + strings.ToLower(liTestSara) + `"}]}`
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		t.Fatal(err)
	}
	body := c.editBody(p)
	if body.Text != "Hi @Sara Lee, see you" || len(body.Attributes) != 1 || body.Attributes[0].Start != 3 || body.Attributes[0].Length != 9 {
		t.Fatalf("body %+v", body)
	}
	if u := body.Attributes[0].AttributeKindUnion.Entity.URN.String(); u != "urn:li:fsd_profile:"+liTestSara {
		t.Fatalf("entity urn %q", u)
	}
	// No tags: the text alone, no attributes on the wire.
	b, _ := json.Marshal(c.editBody(editParams{Text: "plain"}))
	if string(b) != `{"text":"plain"}` {
		t.Fatalf("plain edit %s", b)
	}
}

func TestLinkedInOriginToken(t *testing.T) {
	key := "3f2b6a10-7c4d-4e8f-9a1b-2c3d4e5f6a7b"
	if got := linkedinOriginToken(key); got != key {
		t.Fatalf("a UUID key goes as it is, got %q", got)
	}
	if got := linkedinOriginToken(strings.ToUpper(key)); got != key {
		t.Fatalf("an upper-case UUID goes in LinkedIn's form, got %q", got)
	}
	part := linkedinOriginToken(key + ":1")
	if _, err := uuid.Parse(part); err != nil || len(part) != 36 || part == key {
		t.Fatalf("a part's token is its own UUID, got %q", part)
	}
	if linkedinOriginToken(key+":1") != part || linkedinOriginToken(key+":2") == part {
		t.Fatal("a part's token is the same on every try and different for the next part")
	}
	a, b := linkedinOriginToken(""), linkedinOriginToken("")
	if _, err := uuid.Parse(a); err != nil || a == b {
		t.Fatalf("no key: a fresh UUID each time, got %q %q", a, b)
	}
}

func TestLinkedInAvatarLink(t *testing.T) {
	const listed, kept, self = "https://media.licdn.com/dms/image/sara?e=2&t=new", "https://media.licdn.com/dms/image/omar?e=1&t=old", "https://media.licdn.com/dms/image/me?e=1&t=x"
	c := &linkedinConn{accountID: "123456789", selfID: liTestSelf, avatar: self,
		pics:  map[string]string{liTestSara: listed},
		lower: map[string]string{strings.ToLower(liTestSara): liTestSara}}
	for _, tc := range []struct {
		handle, kept, want string
		fromKept           bool
	}{
		{liTestSara, kept, listed, false},                     // this session's chat list wins over a kept link
		{strings.ToLower(liTestSara), "", listed, false},      // handles arrive lowercased
		{liTestOmar, kept, kept, true},                        // not in this session's list: the kept link
		{liTestOmar, "", "", false},                           // nothing known: no read at all
		{"123456789", "", self, false},                        // the account itself, by its number
		{strings.ToLower(liTestSelf), "", self, false},        // and by its member id
		{liTestOmar, "https://evil.example/x.jpg", "", false}, // a kept link off LinkedIn's media host is never read
		{liTestOmar, "http://media.licdn.com/x", "", false},
		{liTestOmar, "https://media.licdn.com.evil.example/x", "", false},
	} {
		if u, k := c.avatarLink(tc.handle, tc.kept); u != tc.want || k != tc.fromKept {
			t.Errorf("%s %q: got %q %v, want %q %v", tc.handle, tc.kept, u, k, tc.want, tc.fromKept)
		}
	}
}

func TestLinkedInKeptLinkGone(t *testing.T) {
	for code, gone := range map[int]bool{403: true, 404: true, 410: true, 429: false, 500: false} {
		if got := liLinkGone(fmt.Errorf("download: %w", &linkedingo.ResponseError{StatusCode: code})); got != gone {
			t.Errorf("%d: %v", code, got)
		}
	}
	if liLinkGone(errors.New("dial tcp: timeout")) || liLinkGone(nil) {
		t.Error("a network fault is not a gone link")
	}
}

// fakeLiReader is LinkedIn's inbox for catch-up: sync-token answers in turn, the inbox's first
// page, and each chat's newest messages.
type fakeLiReader struct {
	mu         sync.Mutex
	syncs      []*linkedingo.CollectionResponse[linkedingo.ConversationSyncMetadata, linkedingo.Conversation]
	token      string // the newest token handed out, which a read with nothing changed hands out again
	inbox      []linkedingo.Conversation
	pages      map[string][]linkedingo.Message
	fail       map[string]bool
	read       []string // chats whose messages were read, in order
	inboxReads int
}

func (f *fakeLiReader) GetConversationsBySyncToken(context.Context) (*linkedingo.CollectionResponse[linkedingo.ConversationSyncMetadata, linkedingo.Conversation], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.syncs) == 0 {
		return &linkedingo.CollectionResponse[linkedingo.ConversationSyncMetadata, linkedingo.Conversation]{
			Metadata: linkedingo.ConversationSyncMetadata{NewSyncToken: f.token}}, nil
	}
	r := f.syncs[0]
	f.syncs = f.syncs[1:]
	f.token = r.Metadata.NewSyncToken
	return r, nil
}

func (f *fakeLiReader) GetConversationsPage(_ context.Context, cursor string) (*linkedingo.CollectionResponse[linkedingo.ConversationCursorMetadata, linkedingo.Conversation], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.inboxReads++
	if cursor != "" {
		return &linkedingo.CollectionResponse[linkedingo.ConversationCursorMetadata, linkedingo.Conversation]{}, nil
	}
	return &linkedingo.CollectionResponse[linkedingo.ConversationCursorMetadata, linkedingo.Conversation]{Elements: f.inbox}, nil
}

func (f *fakeLiReader) GetMessagesBefore(_ context.Context, conv linkedingo.URN, _ time.Time, _ int) (*linkedingo.CollectionResponse[linkedingo.MessageMetadata, linkedingo.Message], error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	bare := liBareID(conv.ID())
	f.read = append(f.read, bare)
	if f.fail[bare] {
		return nil, errors.New("read failed")
	}
	return &linkedingo.CollectionResponse[linkedingo.MessageMetadata, linkedingo.Message]{Elements: f.pages[bare]}, nil
}

func (f *fakeLiReader) reads() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.read)
}

func (f *fakeLiReader) setFail(bare string, fail bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fail[bare] = fail
}

func (f *fakeLiReader) changed(token string, convs ...linkedingo.Conversation) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syncs = append(f.syncs, &linkedingo.CollectionResponse[linkedingo.ConversationSyncMetadata, linkedingo.Conversation]{
		Metadata: linkedingo.ConversationSyncMetadata{NewSyncToken: token}, Elements: convs})
}

type liEvents struct {
	mu  sync.Mutex
	all []map[string]any
}

func (e *liEvents) list() []map[string]any {
	e.mu.Lock()
	defer e.mu.Unlock()
	return slices.Clone(e.all)
}

// messages are the messages told to the server, by id (the last one told wins).
func (e *liEvents) messages() map[string]Message {
	out := map[string]Message{}
	for _, ev := range e.list() {
		if m, ok := ev["payload"].(Message); ok && ev["type"] == EvMessage {
			out[m.ExternalID] = m
		}
	}
	return out
}

// saved is the sync state the last catch-up saved, and where among the events it came.
func (e *liEvents) saved() (map[string]any, int) {
	evs := e.list()
	for i := len(evs) - 1; i >= 0; i-- {
		if p, ok := evs[i]["payload"].(map[string]any); ok && evs[i]["type"] == EvSyncProgress {
			if st, ok := p["state"].(map[string]any); ok {
				return st, i
			}
		}
	}
	return nil, -1
}

func newCatchUpConn(t *testing.T, f *fakeLiReader, syncedAt time.Time) (*linkedinConn, *liEvents) {
	t.Helper()
	b := NewBridge(t.TempDir())
	ev := &liEvents{}
	b.SetNotifier(func(method string, params any) {
		if p, ok := params.(map[string]any); ok && method == "event" {
			ev.mu.Lock()
			ev.all = append(ev.all, p)
			ev.mu.Unlock()
		}
	})
	if f.pages == nil {
		f.pages = map[string][]linkedingo.Message{}
	}
	if f.fail == nil {
		f.fail = map[string]bool{}
	}
	c := &linkedinConn{
		b: b, reader: f, jar: linkedingo.NewEmptyStringCookieJar(), accountID: "1", selfID: liTestSelf,
		selfURN: linkedingo.NewURN(liTestSelf).AsFsdProfile(), sg: NewSafeguards("linkedin", time.Now().Add(-90*24*time.Hour)),
		syncedAt: syncedAt, threads: map[string]*liThread{}, names: map[string]string{}, users: map[string]string{},
		pics: map[string]string{}, first: map[string]bool{}, lower: map[string]string{}, msgMeta: map[string]liMsgMeta{},
		myReact: map[string]string{}, acked: map[string]bool{}, stop: make(chan struct{}), lastCookies: map[string]string{},
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	t.Cleanup(c.cancel)
	c.sg.reads = newBucket(1000, time.Millisecond)
	return c, ev
}

func liPart(id, first string) string {
	return `{"entityUrn":"urn:li:msg_messagingParticipant:urn:li:fsd_profile:` + id + `","participantType":{"member":{"firstName":{"text":"` + first + `"},"distance":"DISTANCE_1"}}}`
}

// liConv is a chat as the sync-token read and the inbox page carry it: its people, when it last
// changed, and LinkedIn's preview of its newest message, which has no sender.
func liConv(t *testing.T, bare string, at time.Time, other string, preview string) linkedingo.Conversation {
	t.Helper()
	raw := fmt.Sprintf(`{"entityUrn":"urn:li:msg_conversation:(urn:li:fsd_profile:%s,%s)","lastActivityAt":%d,"conversationParticipants":[%s,%s],"messages":{"elements":[{"entityUrn":"urn:li:msg_message:(urn:li:fsd_profile:%s,%s-preview)","deliveredAt":%d,"body":{"text":%q}}]}}`,
		liTestSelf, bare, at.UnixMilli(), liPart(liTestSelf, "Leo"), liPart(other, "Them"), liTestSelf, bare, at.UnixMilli(), preview)
	var conv linkedingo.Conversation
	if err := json.Unmarshal([]byte(raw), &conv); err != nil {
		t.Fatal(err)
	}
	return conv
}

// liPageMsg is a message as the chat's own page carries it, with its sender.
func liPageMsg(t *testing.T, bare, id, from string, at time.Time, text string) linkedingo.Message {
	return liMsg(t, fmt.Sprintf(`{"entityUrn":"urn:li:msg_message:(urn:li:fsd_profile:%s,%s)","deliveredAt":%d,"body":{"text":%q},"sender":%s}`,
		liTestSelf, bare+"-"+id, at.UnixMilli(), text, liPart(from, "Who")))
}

// 18 Dec 2026: replies and new chats sent from LinkedIn's site while the Mac slept never reached
// the app. The sync-token read on reconnect carried only previews with no sender, which the store
// drops, and the token was saved anyway. Each changed chat's newest page brings them in.
func TestLinkedInCatchUpReadsChangedChats(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, ev := newCatchUpConn(t, f, now.Add(-3*time.Hour))
	f.changed("tok-2",
		liConv(t, "2-john", now.Add(-time.Hour), liTestSara, "Thanks John"),
		liConv(t, "2-new", now.Add(-50*time.Minute), liTestOmar, "Hi Omar"))
	f.pages["2-john"] = []linkedingo.Message{
		liPageMsg(t, "2-john", "a", liTestSara, now.Add(-20*time.Hour), "My turn"),
		liPageMsg(t, "2-john", "b", liTestSelf, now.Add(-time.Hour), "Thanks John"),
	}
	f.pages["2-new"] = []linkedingo.Message{liPageMsg(t, "2-new", "a", liTestSelf, now.Add(-50*time.Minute), "Hi Omar")}

	c.catchUp()

	if got := f.reads(); !slices.Equal(got, []string{"2-john", "2-new"}) {
		t.Fatalf("chats read %v, want both changed chats", got)
	}
	msgs := ev.messages()
	for id, want := range map[string]string{"2-john-b": liTestSara, "2-new-a": liTestOmar} {
		m, ok := msgs[id]
		if !ok {
			t.Fatalf("%s never told: %v", id, msgs)
		}
		if m.Direction != "outbound" || m.Sender.Handle != liTestSelf || m.OtherParty == nil || m.OtherParty.Handle != want {
			t.Fatalf("%s told as %+v, the store would drop it", id, m)
		}
	}
	if m := msgs["2-john-a"]; m.Direction != "inbound" || m.Sender.Handle != liTestSara {
		t.Fatalf("John's own message told as %+v", m)
	}
	st, at := ev.saved()
	if st["li_sync_token"] != "tok-2" || st["li_synced_at"] == nil {
		t.Fatalf("saved %v", st)
	}
	if at != len(ev.list())-1 {
		t.Fatal("the token was saved before the chats' messages were told")
	}
}

// A token saved by an older version may already be past chats it never brought in: the first
// catch-up without li_synced_at reads the inbox's newest chats once.
func TestLinkedInCatchUpRepairsAnOldToken(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, ev := newCatchUpConn(t, f, time.Time{})
	f.changed("tok-2") // the old token is past the morning: nothing changed since
	f.inbox = []linkedingo.Conversation{liConv(t, "2-john", now.Add(-5*time.Hour), liTestSara, "Thanks John")}
	f.pages = map[string][]linkedingo.Message{"2-john": {liPageMsg(t, "2-john", "b", liTestSelf, now.Add(-5*time.Hour), "Thanks John")}}

	c.catchUp()

	if f.inboxReads != 1 || !slices.Equal(f.reads(), []string{"2-john"}) {
		t.Fatalf("inbox reads %d, chats read %v", f.inboxReads, f.reads())
	}
	if m, ok := ev.messages()["2-john-b"]; !ok || m.OtherParty == nil || m.OtherParty.Handle != liTestSara {
		t.Fatalf("the missed reply %+v", m)
	}
	if st, _ := ev.saved(); st["li_sync_token"] != "tok-2" || st["li_synced_at"] == nil {
		t.Fatalf("saved %v", st)
	}

	f.changed("tok-3")
	c.catchUp()
	if f.inboxReads != 1 || len(f.reads()) != 1 {
		t.Fatalf("repaired twice: inbox reads %d, chats read %v", f.inboxReads, f.reads())
	}
}

// A chat whose messages can't be read keeps the token where it was, and is read first next time;
// one that keeps failing stops holding up the rest.
func TestLinkedInCatchUpSavesOnlyWhatCameIn(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, ev := newCatchUpConn(t, f, now.Add(-3*time.Hour))
	f.changed("tok-2", liConv(t, "2-john", now.Add(-time.Hour), liTestSara, "Thanks John"))
	f.setFail("2-john", true)

	c.catchUp()
	if st, _ := ev.saved(); st != nil {
		t.Fatalf("saved %v with a chat still unread", st)
	}

	f.changed("tok-3", liConv(t, "2-new", now.Add(-time.Minute), liTestOmar, "Hi Omar"))
	f.setFail("2-john", false)
	c.catchUp()
	if got := f.reads(); !slices.Equal(got, []string{"2-john", "2-john", "2-new"}) {
		t.Fatalf("chats read %v, want the failed one first", got)
	}
	if st, _ := ev.saved(); st["li_sync_token"] != "tok-3" {
		t.Fatalf("saved %v", st)
	}

	f.changed("tok-4", liConv(t, "2-gone", now, liTestThird, "?"))
	f.setFail("2-gone", true)
	for range liCatchUpTries {
		if st, _ := ev.saved(); st["li_sync_token"] == "tok-4" {
			t.Fatal("saved past a chat still being tried")
		}
		c.catchUp()
	}
	if st, _ := ev.saved(); st["li_sync_token"] != "tok-4" {
		t.Fatalf("a chat that never reads holds the token: saved %v", st)
	}
	if len(c.owed) != 0 {
		t.Fatalf("still owed %v", c.owed)
	}
}

// Chats with nothing newer than the last catch-up, or than what the store already has, aren't read.
func TestLinkedInCatchUpSkipsChatsAlreadyIn(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, _ := newCatchUpConn(t, f, now.Add(-time.Hour))
	in := now.Add(-10 * time.Minute)
	c.threads["2-in"] = &liThread{seenMsgAt: in}
	f.changed("tok-2",
		liConv(t, "2-old", now.Add(-2*time.Hour), liTestSara, "old"),
		liConv(t, "2-in", in, liTestOmar, "already in"),
		liConv(t, "2-fresh", now.Add(-time.Minute), liTestThird, "new"))

	c.catchUp()

	if got := f.reads(); !slices.Equal(got, []string{"2-fresh"}) {
		t.Fatalf("chats read %v, want only the fresh one", got)
	}
}

// More changed chats than one catch-up reads: the rest wait for the next one, and so does the token.
func TestLinkedInCatchUpReadsInTurns(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, ev := newCatchUpConn(t, f, now.Add(-time.Hour))
	var convs []linkedingo.Conversation
	for i := range liCatchUpReads + 5 {
		convs = append(convs, liConv(t, fmt.Sprintf("2-c%02d", i), now.Add(-time.Minute), liTestSara, "hi"))
	}
	f.changed("tok-2", convs...)

	c.catchUp()
	if n := len(f.reads()); n != liCatchUpReads {
		t.Fatalf("read %d chats in one turn", n)
	}
	if st, _ := ev.saved(); st != nil || len(c.owed) != 5 {
		t.Fatalf("saved %v, owed %d", st, len(c.owed))
	}
	c.catchUp()
	if n := len(f.reads()); n != liCatchUpReads+5 {
		t.Fatalf("read %d chats after two turns", n)
	}
	if st, _ := ev.saved(); st == nil {
		t.Fatal("not saved once every chat was in")
	}
}

// A chat just started on LinkedIn's site sends its first message before anything names its
// people; the store can't keep it, so a catch-up learns the chat and reads its newest page.
func TestLinkedInLiveMessageInUnknownChatCatchesUp(t *testing.T) {
	now := time.Now()
	f := &fakeLiReader{}
	c, ev := newCatchUpConn(t, f, now.Add(-time.Hour))
	f.changed("tok-2", liConv(t, "2-new", now, liTestOmar, "Hi Omar"))
	f.pages["2-new"] = []linkedingo.Message{liPageMsg(t, "2-new", "a", liTestSelf, now, "Hi Omar")}

	c.emitMessage("2-new", liPageMsg(t, "2-new", "a", liTestSelf, now, "Hi Omar"), false)

	deadline := time.Now().Add(5 * time.Second)
	for {
		if m, ok := ev.messages()["2-new-a"]; ok && m.OtherParty != nil {
			if m.OtherParty.Handle != liTestOmar {
				t.Fatalf("told as %+v", m)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("no catch-up after a message the store can't keep: chats read %v", f.reads())
		}
		time.Sleep(10 * time.Millisecond)
	}
}
