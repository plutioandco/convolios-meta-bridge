package main

// Legacy send, upload and download tests: invented fixtures, fakes for every X call.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

const xtSentMs = "1766000000000"

var xtPNG = append([]byte("\x89PNG\r\n\x1a\n"), make([]byte, 64)...)

// xtSendConn is a resumed account with its inbox known and sends unthrottled.
func xtSendConn(t *testing.T, leg *xtLeg, o xtLegOpts) (*Bridge, *xConn, *xtRec) {
	t.Helper()
	b, c, rec, _ := xtLegacyConn(t, leg, o)
	if !c.pageLoaded.Load() {
		t.Fatal("resume left the page unloaded")
	}
	c.mergeInbox(xtInbox(t))
	c.sg.mu.Lock()
	c.sg.sends = newBucket(1000, time.Millisecond)
	c.sg.mu.Unlock()
	old := xSendPace
	t.Cleanup(func() { xSendPace = old })
	return b, c, rec
}

func xtSpent(c *xConn) int {
	c.sg.mu.Lock()
	defer c.sg.mu.Unlock()
	return len(c.sg.sendsMin.events)
}

// xtHeld: how long a send is told to wait while the account is restricted; 0 = not held.
func xtHeld(c *xConn) time.Duration {
	c.sg.mu.Lock()
	defer c.sg.mu.Unlock()
	return c.sg.heldRetry
}

func xtRefusals(c *xConn) int {
	c.sg.mu.Lock()
	defer c.sg.mu.Unlock()
	return len(c.sg.refusals.events)
}

func xtSentMsg(id, conv, sender, reqID string) *types.Message {
	return &types.Message{ID: id, Time: xtSentMs, RequestID: reqID, ConversationID: conv,
		MessageData: types.MessageData{ID: id, Time: xtSentMs, SenderID: sender, Text: "invented"}}
}

func xtSentAnswer(t *testing.T, msgs ...*types.Message) *response.TwitterInboxData {
	t.Helper()
	d := &response.TwitterInboxData{Users: xtUsers(),
		Conversations: map[string]*types.Conversation{xtOneToOne: xtConvOf(xtOneToOne, xtSentMs, "")}}
	for _, m := range msgs {
		raw, err := json.Marshal(map[string]any{"message": m})
		if err != nil {
			t.Fatal(err)
		}
		d.Entries = append(d.Entries, types.RawTwitterEvent(raw))
	}
	return d
}

// xtEcho answers a send with our message (its request_id), id xtID(n).
func xtEcho(t *testing.T, n int, got *[]*payload.SendDirectMessagePayload, mu *sync.Mutex) func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
	return func(_ context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		if got != nil {
			mu.Lock()
			cp := *pl
			*got = append(*got, &cp)
			mu.Unlock()
		}
		return xtSentAnswer(t, xtSentMsg(xtID(n), pl.ConversationID, xtSelf, pl.RequestID)), nil
	}
}

func xtNo() *bool { f := false; return &f }

func xtSendP(thread, text string) sendParams {
	return sendParams{AccountID: xtSelf, ThreadID: thread, Text: text, ClientID: "client-1", NewChat: xtNo()}
}

func xtRPC(t *testing.T, e *rpcErr) (code int, reason string) {
	t.Helper()
	if e == nil {
		return 0, ""
	}
	m, _ := e.Data.(map[string]any)
	r, _ := m["reason"].(string)
	return e.Code, r
}

var xtUUIDv4 = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

// ─── send: payload, answer, echo ───────────────────────────────────────────

func TestXLegSend(t *testing.T) {
	var mu sync.Mutex
	var got []*payload.SendDirectMessagePayload
	leg := &xtLeg{}
	leg.send = xtEcho(t, 200, &got, &mu)
	b, c, rec := xtSendConn(t, leg, xtLegOpts{})

	p := xtSendP(xtThread, "hello there")
	p.ReplyToID = "x:" + xtID(150)
	res, rerr := b.SendMessage(context.Background(), p)
	if rerr != nil {
		t.Fatal(rerr.Message)
	}
	r := res.(*SendResult)
	if r.ExternalID != "x:"+xtID(200) || r.ThreadID != xtThread || !r.SentAt.Equal(time.UnixMilli(1766000000000)) || r.Attachment != nil {
		t.Fatalf("result %+v", r)
	}
	if calls := leg.callList(); len(calls) != 1 || calls[0] != "send:"+xtOneToOne {
		t.Fatalf("requests %v, want one POST to X's own conversation id", calls)
	}
	pl := got[0]
	if pl.Text != "hello there" || pl.CardsPlatform != "Web-12" || pl.IncludeCards != 1 || pl.ReplyToDMID != xtID(150) ||
		pl.MediaID != "" || pl.RecipientIDs || pl.DMUsers {
		t.Fatalf("payload %+v", pl)
	}
	if !xtUUIDv4.MatchString(pl.RequestID) || pl.RequestID != xLegRequestID(xtSelf, xtThread, "client-1") {
		t.Fatalf("request_id %q", pl.RequestID)
	}
	if xtSpent(c) != 1 {
		t.Fatalf("safeguards counted %d sends", xtSpent(c))
	}

	// The polling echo of our own message is dropped; another message still goes out.
	before := len(rec.msgs())
	if n := c.feed(xtSentMsg(xtID(200), xtOneToOne, xtSelf, ""), false, true); n != 0 {
		t.Fatal("polling echo of a sent message fed again")
	}
	if n := c.feed(xtSentMsg(xtID(201), xtOneToOne, xtOther, ""), false, true); n != 1 || len(rec.msgs()) != before+1 {
		t.Fatal("a new message after the send not fed")
	}

	// A reply id that isn't digits is left out; the same client_id gives the same request_id.
	p.ReplyToID = "x:abc"
	if _, rerr := b.SendMessage(context.Background(), p); rerr != nil {
		t.Fatal(rerr.Message)
	}
	if got[1].ReplyToDMID != "" || got[1].RequestID != got[0].RequestID {
		t.Fatalf("second payload %+v", got[1])
	}
}

func TestXLegRequestID(t *testing.T) {
	a := xLegRequestID(xtSelf, xtThread, "c1")
	if a != xLegRequestID(xtSelf, xtThread, "c1") || !xtUUIDv4.MatchString(a) {
		t.Fatalf("not stable / not v4: %q", a)
	}
	for _, other := range []string{xLegRequestID(xtSelf, xtThread, "c2"), xLegRequestID(xtSelf, xtGroup, "c1"), xLegRequestID(xtOther, xtThread, "c1")} {
		if other == a {
			t.Fatal("request_id does not depend on account, thread and client_id")
		}
	}
	r1, r2 := xLegRequestID(xtSelf, xtThread, ""), xLegRequestID(xtSelf, xtThread, "")
	if r1 == r2 || !xtUUIDv4.MatchString(r1) {
		t.Fatalf("random request_ids %q %q", r1, r2)
	}
}

func TestXLegSendPicksOurMessage(t *testing.T) {
	leg := &xtLeg{}
	leg.send = func(_ context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		return xtSentAnswer(t,
			xtSentMsg(xtID(300), pl.ConversationID, xtSelf, "someone-else"), // newer, another request
			xtSentMsg(xtID(299), pl.ConversationID, xtSelf, pl.RequestID),   // ours
			xtSentMsg(xtID(301), xtSecond, xtSelf, pl.RequestID),            // another conversation
			xtSentMsg(xtID(302), pl.ConversationID, xtOther, ""),            // not from us
		), nil
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})
	res, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
	if rerr != nil || res.(*SendResult).ExternalID != "x:"+xtID(299) {
		t.Fatalf("%v %+v", rerr, res)
	}

	// No request_id match: the newest of ours in the thread.
	leg.mu.Lock()
	leg.send = func(_ context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		return xtSentAnswer(t, xtSentMsg(xtID(310), pl.ConversationID, xtSelf, ""), xtSentMsg(xtID(311), pl.ConversationID, xtSelf, ""),
			xtSentMsg(xtID(312), pl.ConversationID, xtOther, "")), nil
	}
	leg.mu.Unlock()
	res, rerr = b.SendMessage(context.Background(), xtSendP(xtThread, "hi again"))
	if rerr != nil || res.(*SendResult).ExternalID != "x:"+xtID(311) {
		t.Fatalf("%v %+v", rerr, res)
	}

	// No message of ours at all: it went (X answered 200), so unknown, never not_sent.
	leg.mu.Lock()
	leg.send = func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		return &response.TwitterInboxData{}, nil
	}
	leg.mu.Unlock()
	_, rerr = b.SendMessage(context.Background(), xtSendP(xtThread, "third"))
	if code, _ := xtRPC(t, rerr); code != -32000 {
		t.Fatalf("answer without an id: %+v", rerr)
	}
}

// ─── attachments ───────────────────────────────────────────────────────────

func TestXLegMedia(t *testing.T) {
	cases := []struct {
		mime string
		data []byte
		want string
		cat  payload.MediaCategory
		kind string
	}{
		{"image/png", xtPNG, "image/png", payload.MEDIA_CATEGORY_DM_IMAGE, "image"},
		{" Image/JPG; q=1", []byte("x"), "image/jpeg", payload.MEDIA_CATEGORY_DM_IMAGE, "image"},
		{"image/pjpeg", []byte("x"), "image/jpeg", payload.MEDIA_CATEGORY_DM_IMAGE, "image"},
		{"image/webp", []byte("x"), "image/webp", payload.MEDIA_CATEGORY_DM_IMAGE, "image"},
		{"image/gif", []byte("x"), "image/gif", payload.MEDIA_CATEGORY_DM_GIF, "gif"},
		{"video/mp4", []byte("x"), "video/mp4", payload.MEDIA_CATEGORY_DM_VIDEO, "video"},
		{"video/quicktime", []byte("x"), "video/quicktime", payload.MEDIA_CATEGORY_DM_VIDEO, "video"},
		{"video/webm", []byte("x"), "video/webm", payload.MEDIA_CATEGORY_DM_VIDEO, "video"},
		{"", xtPNG, "image/png", payload.MEDIA_CATEGORY_DM_IMAGE, "image"}, // sniffed
	}
	for _, tc := range cases {
		mime, cat, kind, err := xLegMedia(&MediaBlob{Data: tc.data, Mime: tc.mime})
		if err != nil || mime != tc.want || cat != tc.cat || kind != tc.kind {
			t.Errorf("%q: %q %q %q %v", tc.mime, mime, cat, kind, err)
		}
	}
	for _, m := range []string{"application/pdf", "audio/mpeg", "image/heic", "text/plain"} {
		var pr *providerRefusal
		if _, _, _, err := xLegMedia(&MediaBlob{Data: []byte("x"), Mime: m}); !errors.As(err, &pr) || pr.reason != "x_media_rejected" {
			t.Errorf("%s: %v", m, err)
		}
	}
	big := &MediaBlob{Data: make([]byte, xSendPace.imageMax+1), Mime: "image/png"}
	if _, _, _, err := xLegMedia(big); err == nil {
		t.Error("image over 5 MiB accepted")
	}
	gif := &MediaBlob{Data: make([]byte, xSendPace.imageMax+1), Mime: "image/gif"}
	if _, _, _, err := xLegMedia(gif); err != nil {
		t.Errorf("gif under 15 MiB refused: %v", err)
	}
}

func TestXLegSendAttachment(t *testing.T) {
	var mu sync.Mutex
	var got []*payload.SendDirectMessagePayload
	var upQ *payload.UploadMediaQuery
	var upData []byte
	withPhoto := true
	leg := &xtLeg{}
	leg.upload = func(_ context.Context, q *payload.UploadMediaQuery, data []byte) (*response.FinalizedUploadMediaResponse, error) {
		mu.Lock()
		upQ, upData = q, data
		mu.Unlock()
		return &response.FinalizedUploadMediaResponse{MediaIDString: "7770001"}, nil
	}
	leg.send = func(_ context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		mu.Lock()
		cp := *pl
		got = append(got, &cp)
		photo := withPhoto
		mu.Unlock()
		m := xtSentMsg(xtID(400), pl.ConversationID, xtSelf, pl.RequestID)
		m.MessageData.Text = ""
		if photo {
			m.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{
				MediaURLHTTPS: "https://ton.twitter.com/1.1/ton/data/dm/400/401/abc.png", OriginalInfo: types.OriginalInfo{Width: 8, Height: 8}}}
		}
		return xtSentAnswer(t, m), nil
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})

	p := xtSendP(xtThread, "")
	p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "Invented Photo.png"}
	res, rerr := b.SendMessage(context.Background(), p)
	if rerr != nil {
		t.Fatal(rerr.Message)
	}
	if calls := leg.callList(); len(calls) != 2 || calls[0] != "upload:dm_image" || calls[1] != "send:"+xtOneToOne {
		t.Fatalf("requests %v", calls)
	}
	if upQ.MediaType != "image/png" || upQ.MediaCategory != payload.MEDIA_CATEGORY_DM_IMAGE || !bytes.Equal(upData, xtPNG) || got[0].MediaID != "7770001" {
		t.Fatalf("upload %+v, media id %q", upQ, got[0].MediaID)
	}
	a := res.(*SendResult).Attachment
	if a == nil || a.Kind != "image" || a.MediaRef == "" || a.Size != int64(len(xtPNG)) || a.Width != 8 {
		t.Fatalf("attachment from X's answer: %+v", a)
	}
	if r, err := xMediaParseRef(a.MediaRef); err != nil || r.Kind != xMediaLegacy {
		t.Fatalf("media_ref %q: %v", a.MediaRef, err)
	}

	// X's answer without the attachment: what we sent, no media_ref.
	mu.Lock()
	withPhoto = false
	mu.Unlock()
	p.Text = "caption"
	res, rerr = b.SendMessage(context.Background(), p)
	if rerr != nil {
		t.Fatal(rerr.Message)
	}
	a = res.(*SendResult).Attachment
	if a == nil || a.Kind != "image" || a.Mime != "image/png" || a.Size != int64(len(xtPNG)) || a.MediaRef != "" || a.Name == "" {
		t.Fatalf("fallback attachment %+v", a)
	}
}

func TestXLegSendAttachmentRefused(t *testing.T) {
	cases := []struct {
		name   string
		mime   string
		size   int
		upload func() (*response.FinalizedUploadMediaResponse, error)
		code   int
		reason string
		sent   bool // the upload was tried (safeguards counted it)
	}{
		{"pdf", "application/pdf", 10, nil, -32011, "x_media_rejected", false},
		{"too big", "image/png", 5<<20 + 1, nil, -32011, "x_media_rejected", false},
		{"rejected code", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(400, 324) }, -32011, "x_media_rejected", true},
		{"rejected 415", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(415) }, -32011, "x_media_rejected", true},
		{"processing failed", "video/mp4", 10, func() (*response.FinalizedUploadMediaResponse, error) {
			return &response.FinalizedUploadMediaResponse{MediaIDString: "1", ProcessingInfo: response.ProcessingInfo{State: "failed"}}, nil
		}, -32011, "x_media_rejected", true},
		{"5xx", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(503) }, -32012, "upload_failed", true},
		{"network", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, errXtNoNetwork }, -32012, "upload_failed", true},
		{"no media id", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) {
			return &response.FinalizedUploadMediaResponse{}, nil
		}, -32012, "upload_failed", true},
		{"141", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(403, 141) }, -32012, "upload_failed", true},
		{"rate", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(429, 88) }, -32010, "provider_rate_limited", true},
		{"token", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(401, 32) }, -32012, "not_connected", true},
		{"locked", "image/png", 10, func() (*response.FinalizedUploadMediaResponse, error) { return nil, xtTwitterErrs(403, 326) }, -32011, "x_restricted", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			if tc.upload != nil {
				up := tc.upload
				leg.upload = func(context.Context, *payload.UploadMediaQuery, []byte) (*response.FinalizedUploadMediaResponse, error) {
					return up()
				}
			}
			leg.send = xtEcho(t, 500, nil, nil)
			b, c, _ := xtSendConn(t, leg, xtLegOpts{})
			p := xtSendP(xtThread, "with a file")
			p.Attachment = &MediaBlob{Data: make([]byte, tc.size), Mime: tc.mime}
			_, rerr := b.SendMessage(context.Background(), p)
			if code, reason := xtRPC(t, rerr); code != tc.code || reason != tc.reason {
				t.Fatalf("%d %q, want %d %q (%+v)", code, reason, tc.code, tc.reason, rerr)
			}
			for _, call := range leg.callList() {
				if strings.HasPrefix(call, "send:") {
					t.Fatal("message posted after a failed upload")
				}
			}
			if spent := xtSpent(c) == 1; spent != tc.sent {
				t.Fatalf("safeguards counted: %v, want %v", spent, tc.sent)
			}
			if strings.Contains(rerr.Message, "with a file") {
				t.Fatalf("message text in the error: %q", rerr.Message)
			}
		})
	}
}

// ─── send failures ─────────────────────────────────────────────────────────

func TestXLegSendErrors(t *testing.T) {
	cases := []struct {
		name    string
		err     error
		code    int
		reason  string
		refusal bool
		status  string // account status it raises
	}{
		{"cannot message", xtTwitterErrs(403, 349), -32011, "x_cannot_message", true, ""},
		{"not following", xtTwitterErrs(403, 150), -32011, "x_cannot_message", true, ""},
		{"no conversation", xtTwitterErrs(404, 279), -32011, "x_cannot_message", true, ""},
		{"too long", xtTwitterErrs(403, 354), -32011, "x_too_long", false, ""},
		{"media", xtTwitterErrs(400, 324), -32011, "x_media_rejected", false, ""},
		{"daily limit", xtTwitterErrs(403, 185), -32011, "x_rate_limited", true, ""},
		{"restricted 64", xtTwitterErrs(403, 64), -32011, "x_restricted", true, "restricted"},
		{"locked", xtTwitterErrs(403, 326), -32011, "x_restricted", true, "restricted"},
		{"other code", xtTwitterErrs(403, 999), -32011, "x_refused", true, ""},
		{"4xx no code", xtTwitterErrs(400), -32011, "x_refused", true, ""},
		{"5xx", xtTwitterErrs(503), -32000, "", false, ""},
		{"131", xtTwitterErrs(500, 131), -32000, "", false, ""},
		{"over capacity", xtTwitterErrs(503, 130), -32000, "", false, ""},
		{"redirect", xtTwitterErrs(302), -32000, "", false, ""},
		{"connection lost", errors.New("read tcp: connection reset by peer"), -32000, "", false, ""},
		{"never built", fmt.Errorf("%w: invented", twittermeow.ErrRequestCreateFailed), -32012, "not_sent", false, ""},
		{"rate", xtTwitterErrs(429, 88), -32010, "provider_rate_limited", false, ""},
		{"token", xtTwitterErrs(401, 32), -32012, "not_connected", false, "needs_user"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			e := tc.err
			leg.send = func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
				return nil, e
			}
			b, c, rec := xtSendConn(t, leg, xtLegOpts{})
			before := len(rec.statuses())
			_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "a secret text"))
			if code, reason := xtRPC(t, rerr); code != tc.code || reason != tc.reason {
				t.Fatalf("%d %q, want %d %q (%+v)", code, reason, tc.code, tc.reason, rerr)
			}
			if got := xtRefusals(c) == 1; got != tc.refusal {
				t.Fatalf("refusal counted %v, want %v", got, tc.refusal)
			}
			after := rec.statuses()[before:]
			if tc.status != "" && !slicesHasState(after, tc.status) {
				t.Fatalf("no %s status: %+v", tc.status, after)
			}
			if tc.status == "" && len(after) > 0 {
				t.Fatalf("status changed: %+v", after)
			}
			if strings.Contains(rerr.Message, "secret") {
				t.Fatalf("message text in the error: %q", rerr.Message)
			}
			if tc.code == -32010 {
				if ms, _ := rerr.Data.(map[string]any)["retry_after_ms"].(int64); ms <= 0 {
					t.Fatalf("retry_after_ms %v", rerr.Data)
				}
			}
			if n := len(leg.callList()); n != 1 {
				t.Fatalf("%d requests, want 1", n)
			}
		})
	}
}

// xtRequestConn is a send connection whose 1:1 chat is still a message request.
func xtRequestConn(t *testing.T, leg *xtLeg, o xtLegOpts) (*Bridge, *xConn, *xtRec) {
	t.Helper()
	b, c, rec := xtSendConn(t, leg, o)
	in := xtInbox(t)
	in.Conversations[xtOneToOne].Trusted = false
	c.mergeInbox(in)
	if !c.convCtx(xtThread, false).Pending {
		t.Fatal("the chat is not a request, so nothing would be tested")
	}
	xSendPace.acceptGap = 30 * time.Millisecond
	return b, c, rec
}

// A reply into a chat that is still a message request accepts it first: X takes no message
// there before (349 on the send, real X 19 Dec 2026). One accept, a pause, then the message;
// the chat is no request after it and the next message goes alone.
func TestXLegSendAcceptsTheRequest(t *testing.T) {
	for name, answer := range map[string]error{"accepted": nil, "accepted before, somewhere else": xtTwitterErrs(404, 279)} {
		t.Run(name, func(t *testing.T) {
			leg := &xtLeg{}
			var c *xConn
			var requestAtSend atomic.Bool
			echo := xtEcho(t, 300, nil, nil)
			// X's answer to the send names the chat as accepted too (xtSentAnswer); ours says so
			// before, for a message that arrives in between.
			leg.send = func(ctx context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
				requestAtSend.Store(c.convCtx(xtThread, false).Pending)
				return echo(ctx, pl)
			}
			leg.accept = func(context.Context, string) error { return answer }
			b, conn, rec := xtRequestConn(t, leg, xtLegOpts{})
			c = conn
			before := len(rec.statuses())
			if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hello back")); rerr != nil {
				t.Fatal(rerr.Message)
			}
			if requestAtSend.Load() {
				t.Fatal("still a request when the message left")
			}
			calls := leg.callList()
			if !slices.Equal(calls, []string{"accept:" + xtOneToOne, "send:" + xtOneToOne}) {
				t.Fatalf("requests %v, want the accept, then the message, both to X's own conversation id", calls)
			}
			leg.mu.Lock()
			gap := leg.times[1].Sub(leg.times[0])
			leg.mu.Unlock()
			if gap < 20*time.Millisecond {
				t.Fatalf("the message left %v after the accept, want the pause", gap)
			}
			if c.convCtx(xtThread, false).Pending {
				t.Fatal("still a request after the accept")
			}
			if xtRefusals(c) != 0 || len(rec.statuses()) != before {
				t.Fatalf("refusals %d, statuses %+v", xtRefusals(c), rec.statuses()[before:])
			}
			p := xtSendP(xtThread, "and again")
			p.ClientID = "client-2"
			if _, rerr := b.SendMessage(context.Background(), p); rerr != nil {
				t.Fatal(rerr.Message)
			}
			if calls := leg.callList(); len(calls) != 3 || calls[2] != "send:"+xtOneToOne {
				t.Fatalf("second message: requests %v, want no second accept", calls)
			}
		})
	}
	// With a picture: the accept comes before the upload, so nothing is uploaded into a chat
	// X will not let us answer.
	t.Run("before the upload", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 301, nil, nil)
		leg.accept = func(context.Context, string) error { return nil }
		leg.upload = func(context.Context, *payload.UploadMediaQuery, []byte) (*response.FinalizedUploadMediaResponse, error) {
			return &response.FinalizedUploadMediaResponse{MediaIDString: xtID(900)}, nil
		}
		b, _, _ := xtRequestConn(t, leg, xtLegOpts{})
		p := xtSendP(xtThread, "")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
		if _, rerr := b.SendMessage(context.Background(), p); rerr != nil {
			t.Fatal(rerr.Message)
		}
		if calls := leg.callList(); !slices.Equal(calls, []string{"accept:" + xtOneToOne, "upload:dm_image", "send:" + xtOneToOne}) {
			t.Fatalf("requests %v", calls)
		}
	})
}

// An accept that fails: the message does not go, in any case. What may pass by itself is
// "never left" (the server may try again; accepting twice is harmless), what X refused is a
// refusal, and the chat stays a request.
func TestXLegSendAcceptFails(t *testing.T) {
	const marker = "invented-answer-body-41d7"
	cases := []struct {
		name    string
		err     error
		code    int
		reason  string
		refusal bool
		status  string
	}{
		{"cannot message", xtTwitterErrs(403, 349), -32011, "x_cannot_message", true, ""},
		{"other code", xtTwitterErrs(403, 999), -32011, "x_cannot_message", true, ""},
		{"4xx no code", xtTwitterErrs(400), -32011, "x_cannot_message", true, ""},
		{"restricted 64", xtTwitterErrs(403, 64), -32011, "x_restricted", true, "restricted"},
		{"locked", xtTwitterErrs(403, 326), -32011, "x_restricted", true, "restricted"},
		{"5xx", xtTwitterErrs(503), -32012, "not_sent", false, ""},
		{"131", xtTwitterErrs(500, 131), -32012, "not_sent", false, ""},
		{"over capacity", xtTwitterErrs(503, 130), -32012, "not_sent", false, ""},
		{"redirect", xtTwitterErrs(302), -32012, "not_sent", false, ""},
		{"connection lost", errors.New("read tcp: connection reset by peer"), -32012, "not_sent", false, ""},
		// the library's own words for an answer it did not expect (messaging.go:1470)
		{"odd answer", errors.New("failed to accept conversation id=1-2 (status_code=205, response_body=" + marker + ")"), -32012, "not_sent", false, ""},
		{"rate", xtTwitterErrs(429, 88), -32010, "provider_rate_limited", false, ""},
		{"token", xtTwitterErrs(401, 32), -32012, "not_connected", false, "needs_user"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			leg.send = xtEcho(t, 310, nil, nil)
			e := tc.err
			leg.accept = func(context.Context, string) error { return e }
			log := &xtLog{}
			b, c, rec := xtRequestConn(t, leg, xtLegOpts{})
			c.log = zerolog.New(log)
			before := len(rec.statuses())
			_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "a secret text"))
			if code, reason := xtRPC(t, rerr); code != tc.code || reason != tc.reason {
				t.Fatalf("%d %q, want %d %q (%+v)", code, reason, tc.code, tc.reason, rerr)
			}
			if calls := leg.callList(); !slices.Equal(calls, []string{"accept:" + xtOneToOne}) {
				t.Fatalf("requests %v, want the accept alone: the message must not go", calls)
			}
			if got := xtRefusals(c) == 1; got != tc.refusal {
				t.Fatalf("refusal counted %v, want %v", got, tc.refusal)
			}
			after := rec.statuses()[before:]
			if tc.status != "" && !slicesHasState(after, tc.status) {
				t.Fatalf("no %s status: %+v", tc.status, after)
			}
			if tc.status == "" && len(after) > 0 {
				t.Fatalf("status changed: %+v", after)
			}
			if !c.convCtx(xtThread, false).Pending {
				t.Fatal("the chat stopped being a request though the accept failed")
			}
			if got := rerr.Message + log.String(); strings.Contains(got, "secret") || strings.Contains(got, marker) {
				t.Fatalf("message text or X's answer in the error or the log: %q", got)
			}
			if tc.code == -32010 {
				if ms, _ := rerr.Data.(map[string]any)["retry_after_ms"].(int64); ms <= 0 {
					t.Fatalf("retry_after_ms %v", rerr.Data)
				}
			}
		})
	}
	// 141 on the accept is 141 on any plain call: this account is X Chat only now. The message
	// goes to that side (not running in these tests), never out plain.
	t.Run("141", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 311, nil, nil)
		leg.accept = func(context.Context, string) error { return xtTwitterErrs(403, 141) }
		b, c, _ := xtRequestConn(t, leg, xtLegOpts{})
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
		if code, reason := xtRPC(t, rerr); code != -32012 || reason != "not_connected" || !c.legacyOff.Load() {
			t.Fatalf("%d %q, legacyOff %v (%+v)", code, reason, c.legacyOff.Load(), rerr)
		}
		if calls := leg.callList(); !slices.Equal(calls, []string{"accept:" + xtOneToOne}) {
			t.Fatalf("requests %v", calls)
		}
	})
	// The accept still running at its deadline: the message does not go.
	t.Run("no answer in time", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 312, nil, nil)
		release := make(chan struct{})
		t.Cleanup(func() { close(release) })
		leg.accept = func(context.Context, string) error { <-release; return nil }
		b, _, _ := xtRequestConn(t, leg, xtLegOpts{})
		xSendPace.sendBudget, xSendPace.sendGrace = 30*time.Millisecond, 20*time.Millisecond
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
		if code, reason := xtRPC(t, rerr); code != -32012 || reason != "not_sent" {
			t.Fatalf("%d %q (%+v)", code, reason, rerr)
		}
		if calls := leg.callList(); !slices.Equal(calls, []string{"accept:" + xtOneToOne}) {
			t.Fatalf("requests %v", calls)
		}
	})
}

// Nothing but the user's own reply accepts a request: a send the safeguards hold or refuse,
// and one that can't be sent at all, accept nothing.
func TestXLegAcceptOnlyWithAMessageThatGoes(t *testing.T) {
	leg := &xtLeg{}
	leg.send = xtEcho(t, 320, nil, nil)
	leg.accept = func(context.Context, string) error { return nil }
	b, c, _ := xtRequestConn(t, leg, xtLegOpts{})
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, strings.Repeat("😀", 5001))); rerr == nil {
		t.Fatal("too long a text sent")
	}
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "  ")); rerr == nil {
		t.Fatal("blank message sent")
	}
	c.sg.mu.Lock()
	c.sg.sends = newBucket(0, time.Hour)
	c.sg.mu.Unlock()
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "held")); rerr == nil || rerr.Code != -32010 {
		t.Fatalf("a send over the limit was not held: %+v", rerr)
	}
	if calls := leg.callList(); len(calls) != 0 {
		t.Fatalf("requests %v, want none", calls)
	}
	if !c.convCtx(xtThread, false).Pending {
		t.Fatal("the chat stopped being a request")
	}
}

func slicesHasState(sts []AccountStatus, state string) bool {
	for _, s := range sts {
		if s.State == state {
			return true
		}
	}
	return false
}

// A POST that never got a connection never reached X: not_sent. One that got one: unknown.
func TestXLegSendTrace(t *testing.T) {
	for _, connected := range []bool{false, true} {
		leg := &xtLeg{}
		leg.send = func(ctx context.Context, _ *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
			tr := httptrace.ContextClientTrace(ctx)
			tr.GetConn("x.com:443")
			if connected {
				tr.GotConn(httptrace.GotConnInfo{})
			}
			return nil, errors.New("invented transport failure")
		}
		b, _, _ := xtSendConn(t, leg, xtLegOpts{})
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
		code, reason := xtRPC(t, rerr)
		if connected && code != -32000 || !connected && (code != -32012 || reason != "not_sent") {
			t.Fatalf("connected=%v: %d %q", connected, code, reason)
		}
	}

	// More connection attempts than sendConnMax: the call is cancelled.
	var ctxErr error
	leg := &xtLeg{}
	leg.send = func(ctx context.Context, _ *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		tr := httptrace.ContextClientTrace(ctx)
		for range xSendPace.sendConnMax + 1 {
			tr.GetConn("x.com:443")
		}
		ctxErr = ctx.Err()
		return nil, errors.New("invented")
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})
	_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
	if ctxErr == nil {
		t.Fatal("send not cancelled past its connection cap")
	}
	if code, reason := xtRPC(t, rerr); code != -32012 || reason != "not_sent" {
		t.Fatalf("%d %q", code, reason)
	}
}

func TestXLegSendDeadline(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	leg := &xtLeg{}
	leg.send = func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		<-release // ignores its context, like the library's retry sleep
		return nil, errors.New("late")
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})
	xSendPace.sendBudget, xSendPace.sendGrace = 20*time.Millisecond, 20*time.Millisecond
	start := time.Now()
	_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
	if code, _ := xtRPC(t, rerr); code != -32000 || !strings.Contains(rerr.Message, "unconfirmed") {
		t.Fatalf("abandoned send: %+v", rerr)
	}
	if el := time.Since(start); el > 2*time.Second {
		t.Fatalf("answered after %v", el)
	}

	// An answer that comes within the grace still counts.
	leg.mu.Lock()
	leg.send = func(ctx context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
		<-ctx.Done()
		return xtSentAnswer(t, xtSentMsg(xtID(600), pl.ConversationID, xtSelf, pl.RequestID)), nil
	}
	leg.mu.Unlock()
	xSendPace.sendGrace = 2 * time.Second
	res, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi again"))
	if rerr != nil || res.(*SendResult).ExternalID != "x:"+xtID(600) {
		t.Fatalf("late answer: %v %+v", rerr, res)
	}
}

// ─── routing and pre-send checks ───────────────────────────────────────────

func TestXLegSendRouting(t *testing.T) {
	legCalls := func(leg *xtLeg) int {
		n := 0
		for _, c := range leg.callList() {
			if strings.HasPrefix(c, "send:") || strings.HasPrefix(c, "upload:") {
				n++
			}
		}
		return n
	}
	t.Run("X Chat thread without keys", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 700, nil, nil)
		b, c, _ := xtSendConn(t, leg, xtLegOpts{keyless: true})
		c.mu.Lock()
		c.chatOwns = func(th string) bool { return th == xtThread }
		c.mu.Unlock()
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
		if code, reason := xtRPC(t, rerr); code != -32012 || reason != "x_encrypted_needs_passcode" {
			t.Fatalf("%d %q", code, reason)
		}
		if legCalls(leg) != 0 || xtSpent(c) != 0 {
			t.Fatal("an encrypted thread went out unencrypted, or counted")
		}
	})
	t.Run("X Chat thread with keys", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 701, nil, nil)
		b, c, _ := xtSendConn(t, leg, xtLegOpts{})
		c.mu.Lock()
		c.chatOwns = func(th string) bool { return th == xtThread }
		c.mu.Unlock()
		// X Chat is not running in these tests (xtSeams): its own "not running" answer proves the routing.
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
		if code, reason := xtRPC(t, rerr); code != -32012 || reason != "not_connected" || !strings.Contains(rerr.Message, "x chat") {
			t.Fatalf("%d %q %+v", code, reason, rerr)
		}
		if legCalls(leg) != 0 {
			t.Fatal("an X Chat thread went to the legacy POST")
		}
	})
	t.Run("legacy off without keys", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 702, nil, nil)
		b, c, _ := xtSendConn(t, leg, xtLegOpts{keyless: true})
		c.legacyOff.Store(true)
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtSecond, "hi"))
		if _, reason := xtRPC(t, rerr); reason != "x_encrypted_needs_passcode" || legCalls(leg) != 0 {
			t.Fatalf("%q, %d legacy calls", reason, legCalls(leg))
		}
	})
	for _, keyless := range []bool{false, true} {
		t.Run(fmt.Sprintf("141 keyless=%v", keyless), func(t *testing.T) {
			leg := &xtLeg{}
			leg.send = func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
				return nil, xtTwitterErrs(403, 141)
			}
			b, c, rec := xtSendConn(t, leg, xtLegOpts{keyless: keyless})
			_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi"))
			if rerr == nil || !c.legacyOff.Load() || legCalls(leg) != 1 || xtSpent(c) != 1 {
				t.Fatalf("err %+v, legacyOff %v, calls %d, counted %d", rerr, c.legacyOff.Load(), legCalls(leg), xtSpent(c))
			}
			_, reason := xtRPC(t, rerr)
			if keyless && (reason != "x_encrypted_needs_passcode" || !rec.hasStatus("needs_user", "xchat_passcode_needed")) {
				t.Fatalf("keyless 141: %q %+v", reason, rec.statuses())
			}
			if !keyless && reason == "x_encrypted_needs_passcode" {
				t.Fatal("an account with keys asked for its passcode")
			}
			// The next send goes straight to X Chat.
			_, _ = b.SendMessage(context.Background(), xtSendP(xtThread, "again"))
			if legCalls(leg) != 1 {
				t.Fatal("legacy POST tried again after 141")
			}
		})
	}
	t.Run("pre-send checks", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 703, nil, nil)
		b, c, _ := xtSendConn(t, leg, xtLegOpts{})
		checks := []struct {
			thread, text string
			code         int
			reason       string
		}{
			{xtHidden, "hi", -32011, "x_cannot_message"},
			{xtStranger, "hi", -32012, "invalid_chat"},
			{"not-a-thread", "hi", -32012, "invalid_chat"},
			{xtThread, strings.Repeat("😀", 5001), -32011, "x_too_long"},
		}
		for _, ck := range checks {
			_, rerr := b.SendMessage(context.Background(), xtSendP(ck.thread, ck.text))
			if code, reason := xtRPC(t, rerr); code != ck.code || reason != ck.reason {
				t.Errorf("%s: %d %q, want %d %q", ck.thread, code, reason, ck.code, ck.reason)
			}
		}
		if legCalls(leg) != 0 || xtSpent(c) != 0 {
			t.Fatal("a refused-before-sending message reached X or was counted")
		}
		if _, err := c.Send(context.Background(), xtSendP(xtThread, "  ")); err == nil {
			t.Fatal("blank message sent")
		}
		if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, strings.Repeat("a", 10000))); rerr != nil {
			t.Fatalf("10000 units refused: %+v", rerr)
		}
		c.pageLoaded.Store(false)
		if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi")); rerr == nil || rerr.Code != -32012 {
			t.Fatalf("send before the page loaded: %+v", rerr)
		}
	})
}

func TestXLegLocalNewChat(t *testing.T) {
	leg := &xtLeg{}
	leg.send = xtEcho(t, 800, nil, nil)
	b, c, _ := xtSendConn(t, leg, xtLegOpts{})
	if !c.localNewChat(xtThread) {
		t.Fatal("a conversation last active a year ago is not a new chat")
	}
	if !c.localNewChat("900000000000000077-" + xtSelf) {
		t.Fatal("an unknown conversation is not a new chat")
	}
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hi")); rerr != nil {
		t.Fatal(rerr.Message)
	}
	if c.localNewChat(xtThread) {
		t.Fatal("just sent, still a new chat")
	}
	// A later inbox with an older sort timestamp doesn't undo our send.
	c.mergeInbox(xtInbox(t))
	if c.localNewChat(xtThread) {
		t.Fatal("inbox merge reset the last send")
	}
	// TrustConversation copies: a reader holding the old info sees it unchanged.
	c.mu.Lock()
	old := c.convs[xtThread]
	old.Trusted = false
	c.mu.Unlock()
	c.feed(&types.TrustConversation{ID: xtID(801), ConversationID: xtOneToOne}, false, true)
	c.mu.Lock()
	now := c.convs[xtThread]
	c.mu.Unlock()
	if old.Trusted || !now.Trusted || now == old {
		t.Fatal("TrustConversation wrote in place")
	}
}

// ─── download_media ────────────────────────────────────────────────────────

type xtDL struct {
	mu   sync.Mutex
	reqs []*http.Request
	h    func(r *http.Request) *http.Response
	err  error
}

func (f *xtDL) RoundTrip(r *http.Request) (*http.Response, error) {
	f.mu.Lock()
	f.reqs = append(f.reqs, r)
	f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	resp := f.h(r)
	resp.Request = r
	if resp.Header == nil {
		resp.Header = http.Header{}
	}
	if resp.Body == nil {
		resp.Body = io.NopCloser(bytes.NewReader(nil))
	}
	return resp, nil
}

func xtResp(status int, body []byte, hdr ...string) *http.Response {
	h := http.Header{}
	for i := 0; i+1 < len(hdr); i += 2 {
		h.Set(hdr[i], hdr[i+1])
	}
	return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}
}

func xtDLConn(t *testing.T, rt *xtDL) *Bridge {
	t.Helper()
	b, _, _ := xtSendConn(t, &xtLeg{}, xtLegOpts{})
	oldT, oldA := xLegTransport, xLegDLAuth
	xLegTransport = func(*xConn) http.RoundTripper {
		if rt == nil {
			return nil
		}
		return rt
	}
	xLegDLAuth = func(*xConn) (http.Header, string) {
		return http.Header{"User-Agent": {"UA-INVENTED"}, "X-Base": {"1"}}, "auth_token=INVENTED; ct0=INVENTED"
	}
	t.Cleanup(func() { xLegTransport, xLegDLAuth = oldT, oldA })
	return b
}

func xtLegRef(t *testing.T, u, mime, name string) string {
	t.Helper()
	ref, err := xMediaBuildRef(xMediaRef{Kind: xMediaLegacy, URL: u, Mime: mime, Name: name})
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func TestXLegDownload(t *testing.T) {
	ton := "https://ton.twitter.com/1.1/ton/data/dm/1/2/abc.jpg"
	pbs := "https://pbs.twimg.com/dm_gif_preview/1/abc.jpg"

	t.Run("ton gets the cookie", func(t *testing.T) {
		rt := &xtDL{h: func(*http.Request) *http.Response { return xtResp(200, xtPNG, "Content-Type", "image/png") }}
		b := xtDLConn(t, rt)
		res, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: xtLegRef(t, ton, "image/jpeg", "photo.jpg")})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		blob := res.(*MediaBlob)
		if !bytes.Equal(blob.Data, xtPNG) || blob.Mime != "image/jpeg" || blob.Name != "photo.jpg" {
			t.Fatalf("blob %q %q", blob.Mime, blob.Name)
		}
		h := rt.reqs[0].Header
		if len(rt.reqs) != 1 || rt.reqs[0].Method != http.MethodGet || h.Get("cookie") == "" || h.Get("X-Base") != "1" || h.Get("accept") != "*/*" {
			t.Fatalf("request %v %v", rt.reqs[0].Method, h)
		}
	})
	t.Run("pbs gets no cookie, mime from the answer", func(t *testing.T) {
		rt := &xtDL{h: func(*http.Request) *http.Response {
			return xtResp(200, xtPNG, "Content-Type", "Image/PNG; charset=binary")
		}}
		b := xtDLConn(t, rt)
		res, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: pbs})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		if res.(*MediaBlob).Mime != "image/png" {
			t.Fatalf("mime %q", res.(*MediaBlob).Mime)
		}
		h := rt.reqs[0].Header
		if h.Get("cookie") != "" || h.Get("X-Base") != "" || h.Get("User-Agent") != "UA-INVENTED" {
			t.Fatalf("headers to pbs: %v", h)
		}
	})
	t.Run("octet-stream sniffed", func(t *testing.T) {
		rt := &xtDL{h: func(*http.Request) *http.Response {
			return xtResp(200, xtPNG, "Content-Type", "application/octet-stream")
		}}
		b := xtDLConn(t, rt)
		res, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: pbs})
		if rerr != nil || res.(*MediaBlob).Mime != "image/png" {
			t.Fatalf("%v %+v", rerr, res)
		}
	})
	t.Run("redirect to pbs drops the cookie", func(t *testing.T) {
		rt := &xtDL{h: func(r *http.Request) *http.Response {
			if r.URL.Host == "ton.twitter.com" {
				return xtResp(302, nil, "Location", pbs)
			}
			return xtResp(200, xtPNG)
		}}
		b := xtDLConn(t, rt)
		if _, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: ton}); rerr != nil {
			t.Fatal(rerr.Message)
		}
		if len(rt.reqs) != 2 || rt.reqs[0].Header.Get("cookie") == "" || rt.reqs[1].Header.Get("cookie") != "" || rt.reqs[1].Header.Get("X-Base") != "" {
			t.Fatalf("%d requests; second headers %v", len(rt.reqs), rt.reqs[len(rt.reqs)-1].Header)
		}
	})
	refusals := []struct {
		name string
		h    func(r *http.Request) *http.Response
		err  error
		max  int64
		want string
		reqs int
	}{
		{"redirect off X", func(*http.Request) *http.Response {
			return xtResp(302, nil, "Location", "https://invented.example/a.jpg")
		}, nil, 0, errXLegDLHost.Error(), 1},
		{"redirect to http", func(*http.Request) *http.Response { return xtResp(302, nil, "Location", "http://pbs.twimg.com/a.jpg") }, nil, 0, errXLegDLHost.Error(), 1},
		{"redirect with a port", func(*http.Request) *http.Response {
			return xtResp(302, nil, "Location", "https://pbs.twimg.com:8443/a.jpg")
		}, nil, 0, errXLegDLHost.Error(), 1},
		{"redirect loop", func(r *http.Request) *http.Response {
			return xtResp(302, nil, "Location", "https://pbs.twimg.com/r"+fmt.Sprint(len(r.URL.Path)))
		}, nil, 0, errXLegDLRedirect.Error(), 4},
		{"404", func(*http.Request) *http.Response { return xtResp(404, []byte("not found")) }, nil, 0, "x media: HTTP 404", 1},
		{"too big", func(*http.Request) *http.Response { return xtResp(200, make([]byte, 11)) }, nil, 10, errXLegDLTooBig.Error(), 1},
		{"too big, no length", func(*http.Request) *http.Response {
			r := xtResp(200, make([]byte, 11))
			r.ContentLength = -1
			return r
		}, nil, 10, errXLegDLTooBig.Error(), 1},
		{"network", nil, errors.New("dial tcp ton.twitter.com: invented"), 0, "x media: request failed", 1},
	}
	for _, tc := range refusals {
		t.Run(tc.name, func(t *testing.T) {
			rt := &xtDL{h: tc.h, err: tc.err}
			b := xtDLConn(t, rt)
			if tc.max > 0 {
				xSendPace.downloadMax = tc.max
			}
			_, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: ton})
			if rerr == nil || rerr.Message != tc.want || len(rt.reqs) != tc.reqs {
				t.Fatalf("%+v after %d requests, want %q after %d", rerr, len(rt.reqs), tc.want, tc.reqs)
			}
			if strings.Contains(rerr.Message, "twimg") || strings.Contains(rerr.Message, "ton.") {
				t.Fatalf("URL in the error: %q", rerr.Message)
			}
		})
	}
	t.Run("not an X host, no request", func(t *testing.T) {
		rt := &xtDL{h: func(*http.Request) *http.Response { return xtResp(200, xtPNG) }}
		b := xtDLConn(t, rt)
		refs := []string{"https://invented.example/a.jpg", `{"v":1,"t":"legacy","url":"https://invented.example/a.jpg"}`,
			"ftp://ton.x.com/a", "https://ton.x.com:8443/a.jpg", "http://ton.x.com/a.jpg"}
		for _, ref := range refs {
			if _, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: ref}); rerr == nil {
				t.Fatalf("%s fetched", ref)
			}
		}
		if len(rt.reqs) != 0 {
			t.Fatal("a request went out")
		}
	})
	t.Run("no client", func(t *testing.T) {
		b := xtDLConn(t, nil)
		if _, rerr := b.DownloadMedia(context.Background(), mediaParams{AccountID: xtSelf, MediaRef: ton}); rerr == nil {
			t.Fatal("download without a client")
		}
	})
}

// The library's upload status loop asks again as soon as X says, and X saying nothing is at once
// (media.go:135-149). The file's own requests go as they come; after them two asks are never
// closer than uploadStatusGap.
func TestXLegUploadAsksAreSpaced(t *testing.T) {
	const gap = 80 * time.Millisecond
	var own, all time.Duration
	leg := &xtLeg{}
	leg.upload = func(ctx context.Context, _ *payload.UploadMediaQuery, _ []byte) (*response.FinalizedUploadMediaResponse, error) {
		ask := httptrace.ContextClientTrace(ctx).GetConn
		start := time.Now()
		for range 3 { // INIT, the one chunk, FINALIZE
			ask("upload.x.com:443")
		}
		own = time.Since(start)
		for range 3 { // status asks, back to back
			ask("upload.x.com:443")
		}
		all = time.Since(start)
		return nil, errors.New("invented")
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})
	xSendPace.uploadStatusGap = gap
	p := xtSendP(xtThread, "")
	p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "Invented Photo.png"}
	if _, rerr := b.SendMessage(context.Background(), p); rerr == nil {
		t.Fatal("the invented upload failure was lost")
	}
	if all == 0 {
		t.Fatal("the upload was never asked for")
	}
	if own > gap/2 {
		t.Fatalf("the file's own requests were held back: %v", own)
	}
	if all < 3*gap {
		t.Fatalf("three status asks in %v, want %v apart", all, gap)
	}
}

// The wait between two asks ends with the call: a cancelled upload is not kept by it.
func TestXSendTraceGapEndsWithTheCall(t *testing.T) {
	tr := xSendTrace{gap: 12 * time.Second}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ask := httptrace.ContextClientTrace(tr.with(ctx, 100, cancel)).GetConn
	start := time.Now()
	ask("upload.x.com:443") // nothing before it: at once
	if d := time.Since(start); d > time.Second {
		t.Fatalf("the first ask waited %v", d)
	}
	time.AfterFunc(40*time.Millisecond, cancel)
	start = time.Now()
	ask("upload.x.com:443")
	if d := time.Since(start); d < 30*time.Millisecond || d > 10*time.Second {
		t.Fatalf("the second ask waited %v, want until the cancel", d)
	}
}
