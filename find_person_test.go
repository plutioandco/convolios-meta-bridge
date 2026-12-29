package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/whatsmeow"
	watypes "go.mau.fi/whatsmeow/types"

	"github.com/plutioandco/convolios-meta-bridge/linkedingo"
)

type fpConn struct {
	Connector
	asked string
	find  func(ctx context.Context) (*FoundPerson, error)
}

func (c *fpConn) AccountID() string { return "acct" }
func (c *fpConn) FindPerson(ctx context.Context, name string) (*FoundPerson, error) {
	c.asked = name
	return c.find(ctx)
}

// The answer the server reads: a person, nobody, or somebody closed to this account with their id
// kept. Channels with no lookup, and anything but a name, say so (-32601); a wait and a refusal come
// as a send's do. No lookup outlasts the server's 30 s.
func TestFindPersonAnswers(t *testing.T) {
	ask := func(c Connector, by, value string) (string, *rpcErr) {
		t.Helper()
		raw, _ := json.Marshal(map[string]string{"account_id": "acct", "by": by, "value": value})
		res, e := NewServer(&Bridge{conn: c}).dispatch(context.Background(), "find_person", raw)
		out, _ := json.Marshal(res)
		return string(out), e
	}
	if _, e := ask(noUnreadConn{}, "username", "sara"); e == nil || e.Code != -32601 {
		t.Errorf("a channel with no lookup: %+v", e)
	}
	c := &fpConn{}
	c.find = func(ctx context.Context) (*FoundPerson, error) {
		if end, ok := ctx.Deadline(); !ok || time.Until(end) > findPersonTime || time.Until(end) < findPersonTime-5*time.Second {
			t.Errorf("the lookup ends at %v (%v)", end, ok)
		}
		return &FoundPerson{Handle: "7", Name: "Sara Ali", Username: "sara.ali"}, nil
	}
	if _, e := ask(c, "phone", "+4479460000"); e == nil || e.Code != -32601 || c.asked != "" {
		t.Errorf("a number: %+v, asked %q", e, c.asked)
	}
	if got, e := ask(c, "username", " @sara.ali "); e != nil || got != `{"handle":"7","name":"Sara Ali","username":"sara.ali"}` || c.asked != "sara.ali" {
		t.Errorf("found = %s %+v, asked %q", got, e, c.asked)
	}
	c.asked = ""
	if got, e := ask(c, "username", " @ "); e != nil || got != `{"none":true}` || c.asked != "" {
		t.Errorf("an empty name = %s %+v, asked %q", got, e, c.asked)
	}
	c.find = func(context.Context) (*FoundPerson, error) { return nil, nil }
	if got, e := ask(c, "username", "sara"); e != nil || got != `{"none":true}` {
		t.Errorf("nobody = %s %+v", got, e)
	}
	c.find = func(context.Context) (*FoundPerson, error) {
		return &FoundPerson{Handle: "7", None: true, Closed: true}, nil
	}
	if got, e := ask(c, "username", "sara"); e != nil || got != `{"handle":"7","none":true,"closed":true}` {
		t.Errorf("closed = %s %+v", got, e)
	}
	c.find = func(context.Context) (*FoundPerson, error) {
		return nil, &limitError{ErrProviderRateLimited, 90 * time.Second}
	}
	if _, e := ask(c, "username", "sara"); e == nil || e.Code != -32010 || !reflect.DeepEqual(e.Data, map[string]any{"reason": ErrProviderRateLimited.Error(), "retry_after_ms": int64(90000)}) {
		t.Errorf("a wait = %+v", e)
	}
}

// ─── Instagram ──────────────────────────────────────────────────────────────

const fpIG = "17841400000000001"

func fpInstagram(t *testing.T) *instagramConn {
	t.Helper()
	jar, err := buildCookieJar(mtypes.Instagram, map[string]string{"sessionid": "s", "csrftoken": "c", "ds_user_id": "200"})
	if err != nil {
		t.Fatal(err)
	}
	search, fetch, send := igSearchUsers, igFetchThreadID, igSendText
	t.Cleanup(func() { igSearchUsers, igFetchThreadID, igSendText = search, fetch, send })
	igSearchUsers = func(context.Context, *instameow.Client, string) (*slidetypes.SearchResponse, error) {
		t.Error("searched")
		return nil, errors.New("no network")
	}
	igFetchThreadID = func(context.Context, *instameow.Client, int64) (*instameow.ThreadIGIDs, error) {
		return nil, instameow.ErrThreadNotFound
	}
	igSendText = func(context.Context, *instameow.Client, *slidetypes.SendTextRequest) (*slidetypes.SendTextResponse, error) {
		t.Error("sent")
		return nil, errors.New("no network")
	}
	return &instagramConn{jar: jar, sg: NewSafeguards("instagram", time.Now().Add(-90*24*time.Hour)), threads: map[string]*igThreadIDs{}, stop: make(chan struct{})}
}

// Only the person whose username is exactly the one asked for, whatever its case: a search also
// answers people who merely look like it, and a message to one of those would reach a stranger.
func TestInstagramFindPerson(t *testing.T) {
	c := fpInstagram(t)
	igSearchUsers = func(_ context.Context, _ *instameow.Client, q string) (*slidetypes.SearchResponse, error) {
		res := &slidetypes.SearchResponse{}
		res.Data.Results = []*slidetypes.SearchResult{nil,
			{InteropMessagingUserFBID: 17841400000000009, Username: q + ".official", FullName: "Someone Else"},
			{InteropMessagingUserFBID: 0, Username: "no.inbox"},
			{InteropMessagingUserFBID: 17841400000000001, Username: "sara.ali", FullName: "Sara Ali"}}
		return res, nil
	}
	ctx := context.Background()
	got, err := c.FindPerson(ctx, "Sara.Ali")
	if err != nil || !reflect.DeepEqual(got, &FoundPerson{Handle: fpIG, Name: "Sara Ali", Username: "sara.ali"}) {
		t.Fatalf("found = %+v, %v", got, err)
	}
	if c.names[fpIG] != "Sara Ali" || c.users[fpIG] != "sara.ali" {
		t.Errorf("kept %v %v", c.names, c.users)
	}
	for _, name := range []string{"sara", "no.inbox"} {
		if got, err := c.FindPerson(ctx, name); got != nil || err != nil {
			t.Errorf("%s = %+v, %v; want nobody", name, got, err)
		}
	}
	igSearchUsers = func(context.Context, *instameow.Client, string) (*slidetypes.SearchResponse, error) {
		return nil, httpclient.ErrRateLimited
	}
	if _, err := c.FindPerson(ctx, "sara.ali"); reasonOf(err) != ErrProviderRateLimited.Error() {
		t.Errorf("too many requests = %v", err)
	}
	igSearchUsers = func(context.Context, *instameow.Client, string) (*slidetypes.SearchResponse, error) {
		t.Error("searched with the read budget spent")
		return nil, nil
	}
	c.sg.reads = newBucket(0, time.Hour)
	if _, err := c.FindPerson(ctx, "sara.ali"); reasonOf(err) != ErrRateLimited.Error() {
		t.Errorf("budget spent = %v", err)
	}
}

// A first message to a person with no chat yet goes to the person, and only when the server says it
// is one. A file, or any other send whose chat Instagram doesn't know, is refused as before.
func TestInstagramFirstMessage(t *testing.T) {
	c := fpInstagram(t)
	ctx := context.Background()
	is := true
	first := sendParams{ThreadID: fpIG, Text: "Hi Sara", NewChat: &is}
	if _, err := c.Send(ctx, first); reasonOf(err) != "instagram_thread_not_found" {
		t.Fatalf("without to_person = %v", err)
	}
	file := first
	file.Text, file.ToPerson, file.Attachment = "", true, &MediaBlob{Data: []byte("x"), Mime: "image/png"}
	if _, err := c.Send(ctx, file); reasonOf(err) != "instagram_thread_not_found" {
		t.Fatalf("a file = %v", err)
	}
	var sent []*slidetypes.SendTextRequest
	igSendText = func(_ context.Context, _ *instameow.Client, r *slidetypes.SendTextRequest) (*slidetypes.SendTextResponse, error) {
		sent = append(sent, r)
		return &slidetypes.SendTextResponse{Message: slidetypes.SentMessage{MessageID: "mid.1"}}, nil
	}
	first.ToPerson = true
	res, err := c.Send(ctx, first)
	if err != nil || res.ExternalID != "mid.1" || res.ThreadID != fpIG {
		t.Fatalf("first message = %+v, %v", res, err)
	}
	if len(sent) != 1 || sent[0].IGThreadIGID != nil || !slices.Equal(sent[0].RecipientIGIDs, []string{fpIG}) || sent[0].Text.Value != "Hi Sara" {
		t.Fatalf("sent %+v", sent)
	}
	igFetchThreadID = func(context.Context, *instameow.Client, int64) (*instameow.ThreadIGIDs, error) {
		return &instameow.ThreadIGIDs{ShortID: "short", LongID: "long"}, nil
	}
	if _, err := c.Send(ctx, first); err != nil {
		t.Fatal(err)
	}
	if r := sent[1]; r.IGThreadIGID == nil || *r.IGThreadIGID != "short" || len(r.RecipientIGIDs) != 0 {
		t.Errorf("a chat that is there: %+v", r)
	}
	// It takes from the new chats of the day even when the caller says it is no new chat.
	for len(c.sg.newChats.events) < 100 {
		c.sg.newChats.add(time.Now())
	}
	first.Text = "Hi again Sara"
	no := false
	first.NewChat = &no
	if _, err := c.Send(ctx, first); reasonOf(err) != ErrNewChatBudget.Error() || len(sent) != 2 {
		t.Errorf("no new chats left = %v, sent %d", err, len(sent))
	}
}

// ─── X ──────────────────────────────────────────────────────────────────────

func fpX(t *testing.T, users []types.User, may map[string]response.PermissionDetails) (*xConn, *xtLeg, func() []string) {
	t.Helper()
	leg := &xtLeg{}
	_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
	leg.search = func(context.Context, payload.SearchQuery) (*response.SearchResponse, error) {
		return &response.SearchResponse{Users: users}, nil
	}
	leg.may = func(context.Context, payload.GetDMPermissionsQuery) (*response.GetDMPermissionsResponse, error) {
		return &response.GetDMPermissionsResponse{Permissions: response.Permissions{IDKeys: may}}, nil
	}
	asked := func() (out []string) {
		for _, call := range leg.callList() {
			if strings.HasPrefix(call, "search:") || strings.HasPrefix(call, "may:") {
				out = append(out, call)
			}
		}
		return out
	}
	return c, leg, asked
}

func TestXFindPerson(t *testing.T) {
	const sara, shut, silent = "9000000001", "9000000002", "9000000003"
	users := []types.User{
		{IDStr: "9000000009", ScreenName: "sara_ali_fan"}, {IDStr: "", ScreenName: "sara_ali"},
		{IDStr: sara, ScreenName: "Sara_Ali", Name: "Sara Ali"}, {IDStr: shut, ScreenName: "shut"},
		{IDStr: silent, ScreenName: "silent"}, {IDStr: xtSelf, ScreenName: "me"},
	}
	c, leg, asked := fpX(t, users, map[string]response.PermissionDetails{sara: {CanDM: true}, shut: {CanDM: false, ErrorCode: 349}})
	ctx := context.Background()

	got, err := c.FindPerson(ctx, "sara_ali")
	if err != nil || !reflect.DeepEqual(got, &FoundPerson{Handle: sara, Name: "Sara Ali", Username: "Sara_Ali"}) {
		t.Fatalf("found = %+v, %v", got, err)
	}
	if want := []string{"search:sara_ali:users", "may:" + sara}; !slices.Equal(asked(), want) {
		t.Errorf("asked X %v, want %v", asked(), want)
	}
	if got, err := c.FindPerson(ctx, "sara"); got != nil || err != nil {
		t.Errorf("nobody = %+v, %v", got, err)
	}
	if got, err := c.FindPerson(ctx, "shut"); err != nil || got == nil || !got.None || !got.Closed || got.Handle != shut {
		t.Errorf("closed = %+v, %v", got, err)
	}
	if got, err := c.FindPerson(ctx, "silent"); got != nil || err == nil {
		t.Errorf("X said nothing about them = %+v, %v; want an error, never a yes", got, err)
	}

	// Someone there is a chat with, and the account itself: X isn't asked whether it may write.
	n := len(asked())
	c.mu.Lock()
	c.convs = map[string]*xConvInfo{xDMThread(xtSelf, shut): {ID: xDMThread(xtSelf, shut), Trusted: true, Member: true}}
	c.mu.Unlock()
	for _, name := range []string{"shut", "me"} {
		if got, err := c.FindPerson(ctx, name); err != nil || got == nil || got.None {
			t.Errorf("%s = %+v, %v", name, got, err)
		}
	}
	if more := asked()[n:]; !slices.Equal(more, []string{"search:shut:users", "search:me:users"}) {
		t.Errorf("asked X %v", more)
	}

	// X's wait is kept; its error text isn't passed on.
	leg.mu.Lock()
	leg.search = func(context.Context, payload.SearchQuery) (*response.SearchResponse, error) {
		return nil, twittermeow.RateLimitError{Reset: time.Now().Add(10 * time.Minute)}
	}
	leg.mu.Unlock()
	_, err = c.FindPerson(ctx, "sara_ali")
	if wait, ok := RetryAfter(err); !ok || wait < 9*time.Minute || reasonOf(err) != ErrProviderRateLimited.Error() {
		t.Errorf("rate limited = %v, %v", err, wait)
	}
	leg.mu.Lock()
	leg.search = func(context.Context, payload.SearchQuery) (*response.SearchResponse, error) {
		return nil, xtTwitterErrs(500, 131)
	}
	leg.mu.Unlock()
	if _, err = c.FindPerson(ctx, "sara_ali"); err == nil || strings.Contains(err.Error(), "invented") {
		t.Errorf("X failed = %v", err)
	}
	n = len(asked())
	c.sg.mu.Lock()
	c.sg.reads = newBucket(0, time.Hour)
	c.sg.mu.Unlock()
	if _, err = c.FindPerson(ctx, "sara_ali"); reasonOf(err) != ErrRateLimited.Error() || len(asked()) != n {
		t.Errorf("budget spent = %v, asked %v", err, asked()[n:])
	}
}

// ─── LinkedIn ───────────────────────────────────────────────────────────────

type fpLiAPI struct {
	*fakeLiAPI
	resolveErr, distanceErr error
}

func (f *fpLiAPI) ResolveProfile(ctx context.Context, id string) (*linkedingo.ProfileRef, error) {
	if f.resolveErr != nil {
		return nil, f.resolveErr
	}
	return f.fakeLiAPI.ResolveProfile(ctx, id)
}

func (f *fpLiAPI) NetworkDistance(ctx context.Context, id string) (string, error) {
	if f.distanceErr != nil {
		f.checks++
		return "", f.distanceErr
	}
	return f.fakeLiAPI.NetworkDistance(ctx, id)
}

func fpLinkedIn(t *testing.T, distance string) (*linkedinConn, *fpLiAPI) {
	t.Helper()
	c, _ := newCatchUpConn(t, &fakeLiReader{}, time.Now())
	api := &fpLiAPI{fakeLiAPI: &fakeLiAPI{distance: distance, profiles: map[string]*linkedingo.ProfileRef{
		"sara-lee": {ID: liTestSara, PublicID: "sara-lee", FirstName: "Sara", LastName: "Lee"},
	}}}
	c.out = newLiOutreach(api, c.sg, nil, c.knownMember)
	return c, api
}

func TestLinkedInFindPerson(t *testing.T) {
	ctx := context.Background()
	want := FoundPerson{Handle: liTestSara, Name: "Sara Lee", Username: "sara-lee"}

	c, api := fpLinkedIn(t, liConnection)
	got, err := c.FindPerson(ctx, "sara-lee")
	if err != nil || !reflect.DeepEqual(got, &want) {
		t.Fatalf("a connection = %+v, %v", got, err)
	}
	// The server stores handles lower-case: the first message must still find the real id.
	if id, ok := c.member(strings.ToLower(liTestSara)); !ok || id != liTestSara {
		t.Errorf("the send would go to %q, %v", id, ok)
	}
	if _, err := c.FindPerson(ctx, "sara-lee"); err != nil || api.checks != 1 {
		t.Errorf("a known connection was asked about again: %d checks, %v", api.checks, err)
	}
	if got, err := c.FindPerson(ctx, "nobody-here"); got != nil || err != nil {
		t.Errorf("nobody = %+v, %v", got, err)
	}

	for _, far := range []string{"DISTANCE_2", "OUT_OF_NETWORK", ""} {
		c, _ := fpLinkedIn(t, far)
		shut := want
		shut.None, shut.Closed = true, true
		if got, err := c.FindPerson(ctx, "sara-lee"); err != nil || !reflect.DeepEqual(got, &shut) {
			t.Errorf("%q = %+v, %v", far, got, err)
		}
	}

	c, api = fpLinkedIn(t, "")
	api.distanceErr = errors.New("changed page")
	if got, err := c.FindPerson(ctx, "sara-lee"); err != nil || !reflect.DeepEqual(got, &want) {
		t.Errorf("connected or not is unknown = %+v, %v", got, err)
	}
	api.distanceErr = &linkedingo.ResponseError{StatusCode: http.StatusTooManyRequests}
	if _, err := c.FindPerson(ctx, "sara-lee"); reasonOf(err) != ErrProviderRateLimited.Error() {
		t.Errorf("too many requests = %v", err)
	}

	// A refused lookup is no refused message: three of them must not pause sending.
	api.resolveErr = &linkedingo.ResponseError{StatusCode: http.StatusForbidden}
	for range 4 {
		if _, err := c.FindPerson(ctx, "sara-lee"); reasonOf(err) != "linkedin_refused" {
			t.Errorf("refused = %v", err)
		}
	}
	if err := c.sg.CheckSend(SendIntent{ThreadID: "2-known", Text: "hello"}); err != nil {
		t.Errorf("sending after refused lookups = %v", err)
	}
	api.resolveErr = nil
	c.sg.reads = newBucket(0, time.Hour)
	n := api.resolves
	if _, err := c.FindPerson(ctx, "sara-lee"); reasonOf(err) != ErrRateLimited.Error() || api.resolves != n {
		t.Errorf("budget spent = %v, %d lookups", err, api.resolves-n)
	}
}

// ─── WhatsApp ───────────────────────────────────────────────────────────────

// One number, asked for as it is: on WhatsApp under the number WhatsApp knows it by, not on it, or no
// answer, which is an error and never "not on WhatsApp".
func TestWhatsAppNumber(t *testing.T) {
	was := waOnWhatsApp
	t.Cleanup(func() { waOnWhatsApp = was })
	var asked [][]string
	answer := func(res []watypes.IsOnWhatsAppResponse, err error) {
		asked = nil
		waOnWhatsApp = func(_ context.Context, _ *whatsmeow.Client, phones []string) ([]watypes.IsOnWhatsAppResponse, error) {
			asked = append(asked, phones)
			return res, err
		}
	}
	ask := func(by, value string) (string, *rpcErr) {
		t.Helper()
		c := &waConn{sg: NewSafeguards("whatsapp", time.Now().Add(-90*24*time.Hour))}
		raw, _ := json.Marshal(map[string]string{"account_id": c.AccountID(), "by": by, "value": value})
		res, e := NewServer(&Bridge{conn: c}).dispatch(context.Background(), "find_person", raw)
		out, _ := json.Marshal(res)
		return string(out), e
	}
	pn := func(n string) watypes.JID { return watypes.NewJID(n, watypes.DefaultUserServer) }
	lid := watypes.NewJID("123456789012345", watypes.HiddenUserServer)

	answer([]watypes.IsOnWhatsAppResponse{{Query: "+447700900123", JID: lid, IsIn: true, PhoneNumber: pn("447700900123")}}, nil)
	if got, e := ask("phone", "+447700900123"); e != nil || got != `{"handle":"+447700900123"}` {
		t.Errorf("on WhatsApp = %s %+v", got, e)
	}
	if !reflect.DeepEqual(asked, [][]string{{"+447700900123"}}) {
		t.Errorf("asked %v: one number, once", asked)
	}
	// Brazil's older numbers have one digit fewer on WhatsApp than people write.
	answer([]watypes.IsOnWhatsAppResponse{{JID: pn("553188887777"), IsIn: true}}, nil)
	if got, e := ask("phone", "+5531988887777"); e != nil || got != `{"handle":"+553188887777"}` {
		t.Errorf("under another spelling = %s %+v", got, e)
	}
	// Only a hidden id came back: the number asked about stays.
	answer([]watypes.IsOnWhatsAppResponse{{JID: lid, IsIn: true}}, errors.New("couldn't keep it"))
	if got, e := ask("phone", "+447700900123"); e != nil || got != `{"handle":"+447700900123"}` {
		t.Errorf("a hidden id = %s %+v", got, e)
	}
	answer([]watypes.IsOnWhatsAppResponse{{JID: pn("447700900123")}}, nil)
	if got, e := ask("phone", "+447700900123"); e != nil || got != `{"none":true}` {
		t.Errorf("not on WhatsApp = %s %+v", got, e)
	}
	answer(nil, nil)
	if got, e := ask("phone", "+447700900123"); e == nil {
		t.Errorf("no answer = %s, want an error", got)
	}
	answer(nil, whatsmeow.ErrIQRateOverLimit)
	if _, e := ask("phone", "+447700900123"); e == nil || e.Code != -32010 || !reflect.DeepEqual(e.Data, map[string]any{"reason": ErrProviderRateLimited.Error(), "retry_after_ms": waNumberWait.Milliseconds()}) {
		t.Errorf("too many requests = %+v", e)
	}
	answer(nil, nil)
	for _, bad := range []string{"447700900123", "+0123456789", "+44", "+447700900123,+447700900124", "+44 7700 900123"} {
		if _, e := ask("phone", bad); e == nil || len(asked) != 0 {
			t.Errorf("%q: %+v, asked %v", bad, e, asked)
		}
	}
	if _, e := ask("username", "sara"); e == nil || e.Code != -32601 || len(asked) != 0 {
		t.Errorf("a username on WhatsApp: %+v", e)
	}
}
