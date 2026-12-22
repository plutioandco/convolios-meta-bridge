// X Chat send: how a message goes (route), the accept of a message request, unencrypted
// attachments (x_chat_send.go), and what X Chat says about a chat (x_chat.go). Everything here
// is invented; nothing reaches X.
package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// ─── fixtures ──────────────────────────────────────────────────────────────

// xcEvt is one event of the test chat as X's inbox item or conversation data carries it (base64
// thrift). d nil = a message with no key version.
func xcEvt(t *testing.T, seq string, trusted *bool, d *payload.MessageEventDetail) string {
	t.Helper()
	if d == nil {
		d = &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{}}
	}
	b, err := payload.Encode(&payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(xtOther), ConversationId: ptr.Ptr(xchatConvID(xtThread)), CreatedAtMsec: ptr.Ptr(xtSentMs),
		IsTrusted: trusted, Detail: d})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// xcKeyChange is a key change event; xcSealed a message sealed with a key version.
func xcKeyChange() *payload.MessageEventDetail {
	return &payload.MessageEventDetail{ConversationKeyChangeEvent: &payload.ConversationKeyChangeEvent{ConversationKeyVersion: ptr.Ptr("7")}}
}

func xcSealed() *payload.MessageEventDetail {
	return &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{ConversationKeyVersion: ptr.Ptr("7")}}
}

// xcData is X's conversation data of conv holding events.
func xcData(conv string, events ...string) *response.XChatInboxItem {
	it := &response.XChatInboxItem{EncodedMessageEvents: events}
	it.ConversationDetail.ConversationID = conv
	return it
}

// xcNoKey is the data of a chat X has no key for.
func xcNoKey(conv string) *response.XChatInboxItem { return xcData(conv) }

// xcLooks makes a key refresh hand X's conversation data over as the library does: on a
// goroutine of its own.
func xcLooks(fx *xChat, lib *xcLib, data func(conv string) *response.XChatInboxItem) {
	lib.refresh = func(_ context.Context, conv string) error {
		go fx.onConvData(context.Background(), conv, data(conv))
		return nil
	}
}

// xcSent is what the unencrypted sends were asked to send.
type xcSent struct {
	mu   sync.Mutex
	opts []twittermeow.SendEncryptedMessageOpts
}

func (s *xcSent) all() []twittermeow.SendEncryptedMessageOpts {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.opts)
}

// xcPlainOK makes every unencrypted send succeed with X's answer for seq.
func xcPlainOK(t *testing.T, lib *xcLib, seq string) *xcSent {
	t.Helper()
	ans := xcSendAnswer(t, seq)
	s := &xcSent{}
	lib.plain = func(_ context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
		s.mu.Lock()
		s.opts = append(s.opts, o)
		s.mu.Unlock()
		return ans, nil
	}
	return s
}

// xcAccepted is X's answer to an accept that went through.
func xcAccepted() *payload.MessageEvent {
	return &payload.MessageEvent{Detail: &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{}}}
}

func xcAcceptOK(lib *xcLib) {
	lib.accept = func(context.Context, string, string) (*payload.MessageEvent, error) { return xcAccepted(), nil }
}

// xcRequest makes the test chat a message request: as X Chat says it ("x chat": the latest
// event X lists is untrusted) or as legacy's inbox says it ("legacy").
func xcRequest(t *testing.T, c *xConn, fx *xChat, by string) {
	t.Helper()
	if by == "x chat" {
		fx.learn(xcData(xchatConvID(xtThread), xcEvt(t, "5", xtNo(), nil)))
	} else {
		in := xtInbox(t)
		in.Conversations[xtOneToOne].Trusted = false
		c.mergeInbox(in)
	}
	if !fx.pending(xtThread) {
		t.Fatal("the chat is not a request, so nothing would be tested")
	}
	xSendPace.acceptGap = 30 * time.Millisecond
}

// xcUpload makes the unencrypted (legacy) upload answer with up.
func xcUpload(c *xConn, up *response.FinalizedUploadMediaResponse) *xtLeg {
	leg := c.leg.(*xtLeg)
	leg.mu.Lock()
	leg.upload = func(context.Context, *payload.UploadMediaQuery, []byte) (*response.FinalizedUploadMediaResponse, error) {
		return up, nil
	}
	leg.mu.Unlock()
	return leg
}

func xcReqs(rt *xtDL) []*http.Request {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	return slices.Clone(rt.reqs)
}

// ─── route ─────────────────────────────────────────────────────────────────

// A chat X's own data shows without a key goes as X Chat's unencrypted message: one look, one
// POST, never the encrypted send.
func TestXChatSendPlain(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcLooks(fx, lib, xcNoKey)
	sent := xcPlainOK(t, lib, "710")
	xcSendOK(t, lib, "999")
	fx.markOwned(xtThread)
	res, err := c.Send(context.Background(), xtSendP(xtThread, "hello"))
	if err != nil || res == nil || res.ExternalID != xExternalID("710") || res.ThreadID != xtThread {
		t.Fatalf("%+v %v", res, err)
	}
	if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv, "plain:" + conv}) {
		t.Fatalf("requests %v", got)
	}
	o := sent.all()
	if len(o) != 1 || o[0].ConversationID != conv || o[0].Text != "hello" || !xtUUIDv4.MatchString(o[0].MessageID) || len(o[0].Attachments) != 0 {
		t.Fatalf("sent %+v", o)
	}
	if len(c.leg.(*xtLeg).callList()) != 0 {
		t.Fatalf("legacy was asked: %v", c.leg.(*xtLeg).callList())
	}
}

// The look is kept while the socket is up (a key made since would reach us as a live key
// change) and for lookHold at most. A live key change ends it: never unencrypted from there on.
func TestXChatSendPlainLookKept(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcLooks(fx, lib, xcNoKey)
	xcPlainOK(t, lib, "711")
	n := 0
	send := func(what string, wantRefreshes, wantPlain int, want string) {
		t.Helper()
		n++
		p := xtSendP(xtThread, "hello")
		p.ClientID = fmt.Sprintf("client-%d", n)
		_, err := fx.send(context.Background(), p)
		if got := xcReason(err); got != want {
			t.Fatalf("%s: %q (%v), want %q", what, got, err, want)
		}
		if r, pl := lib.count("refresh:"), lib.count("plain:"); r != wantRefreshes || pl != wantPlain {
			t.Fatalf("%s: %d looks and %d unencrypted sends, want %d and %d (%v)", what, r, pl, wantRefreshes, wantPlain, lib.list())
		}
	}
	send("first", 1, 1, "")
	send("socket down: asked again", 2, 2, "")
	fx.up.Store(true)
	send("socket up: the look is kept", 2, 3, "")
	xChatPace.lookHold = time.Millisecond
	time.Sleep(5 * time.Millisecond)
	send("the look is old: asked again", 3, 4, "")
	xChatPace.lookHold = 10 * time.Minute
	send("kept again", 3, 5, "")

	fx.onEvent(context.Background(), &types.XChatKeyChange{ConversationID: conv, NewKeyVersion: "7"})
	send("a key was made: one look for it, nothing sent", 4, 5, "not_sent:x_encrypted_needs_passcode")
	send("and not asked again right away", 4, 5, "not_sent:x_encrypted_needs_passcode")
	if lib.count("send:") != 0 || xtRefusals(c) != 0 {
		t.Fatalf("encrypted sends %d, refusals %d", lib.count("send:"), xtRefusals(c))
	}
}

// A chat X has a key for is never sent unencrypted, however we came to know of the key, and a
// request there is not accepted either: the reply can't go.
func TestXChatSendKeyedNeverPlain(t *testing.T) {
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	listed := func(events ...string) func(string) *response.XChatInboxItem {
		return func(conv string) *response.XChatInboxItem {
			it := xcData(conv)
			it.LatestConversationKeyChangeEvents = events
			return it
		}
	}
	cases := []struct {
		name string
		data func(t *testing.T) func(string) *response.XChatInboxItem // what the look brings (nil: no key)
		prep func(t *testing.T, c *xConn, fx *xChat)
	}{
		{name: "the data lists a key change", data: func(t *testing.T) func(string) *response.XChatInboxItem {
			return listed(xcEvt(t, "8", nil, xcKeyChange()))
		}},
		{name: "the data lists a key change we can't read", data: func(*testing.T) func(string) *response.XChatInboxItem {
			return listed("not-an-event")
		}},
		{name: "an event of the data is a key change", data: func(t *testing.T) func(string) *response.XChatInboxItem {
			e := xcEvt(t, "8", nil, xcKeyChange())
			return func(conv string) *response.XChatInboxItem { return xcData(conv, e) }
		}},
		{name: "a message of the data has a key version", data: func(t *testing.T) func(string) *response.XChatInboxItem {
			e := xcEvt(t, "8", nil, xcSealed())
			return func(conv string) *response.XChatInboxItem { return xcData(conv, xcEvt(t, "7", nil, nil), e) }
		}},
		{name: "a live key change", prep: func(_ *testing.T, _ *xConn, fx *xChat) {
			fx.onEvent(ctx, &types.XChatKeyChange{ConversationID: conv, NewKeyVersion: "7"})
		}},
		{name: "a message with a key version", prep: func(_ *testing.T, _ *xConn, fx *xChat) {
			m := xcMsg("9", conv, xtOther)
			m.ConversationKeyVersion = "7"
			fx.onEvent(ctx, m)
		}},
		{name: "a message we couldn't open", prep: func(_ *testing.T, _ *xConn, fx *xChat) {
			fx.onEvent(ctx, xcUndec("9", conv))
		}},
		{name: "a key sealed for another of our key versions", prep: func(t *testing.T, c *xConn, _ *xChat) {
			if err := c.store.PutConversationKeyNotForUs(ctx, conv, "7"); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "the inbox item lists a key change", prep: func(_ *testing.T, _ *xConn, fx *xChat) {
			fx.learn(listed("not-an-event")(conv))
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, _, fx, lib, _ := xcConn(t, false)
			xcRequest(t, c, fx, "legacy")
			xcAcceptOK(lib)
			data := xcNoKey
			if tc.data != nil {
				data = tc.data(t)
			}
			xcLooks(fx, lib, data)
			xcPlainOK(t, lib, "712")
			xcSendOK(t, lib, "713")
			fx.up.Store(true)
			if tc.prep != nil {
				tc.prep(t, c, fx)
			}
			for i := range 2 {
				p := xtSendP(xtThread, "hello")
				p.ClientID = fmt.Sprintf("client-%d", i)
				res, err := fx.send(ctx, p)
				if xcReason(err) != "not_sent:x_encrypted_needs_passcode" || res != nil {
					t.Fatalf("send %d: %+v %v (%s)", i, res, err, xcReason(err))
				}
			}
			if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv}) {
				t.Fatalf("requests %v, want one look and nothing else", got)
			}
			if !fx.pending(xtThread) || xtRefusals(c) != 0 {
				t.Fatalf("pending %v, refusals %d", fx.pending(xtThread), xtRefusals(c))
			}
		})
	}
}

// X did not give the chat's data: not sent, and never unencrypted on a guess.
func TestXChatSendNoData(t *testing.T) {
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	t.Run("the refresh answers and hands nothing over", func(t *testing.T) {
		_, _, fx, lib, _ := xcConn(t, false)
		lib.refresh = func(context.Context, string) error { return nil }
		xcPlainOK(t, lib, "714")
		res, err := fx.send(ctx, xtSendP(xtThread, "hi"))
		if xcReason(err) != "not_sent:not_sent" || res != nil || lib.count("plain:") != 0 || lib.count("send:") != 0 {
			t.Fatalf("%+v %v, calls %v", res, err, lib.list())
		}
	})
	t.Run("the refresh fails, and is not asked again right away", func(t *testing.T) {
		_, _, fx, lib, _ := xcConn(t, false)
		xcPlainOK(t, lib, "714")
		for i := range 2 {
			res, err := fx.send(ctx, xtSendP(xtThread, "hi"))
			if xcReason(err) != "not_sent:not_sent" || res != nil {
				t.Fatalf("send %d: %+v %v", i, res, err)
			}
		}
		if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv}) {
			t.Fatalf("requests %v", got)
		}
	})
	t.Run("the refresh is rate limited", func(t *testing.T) {
		_, _, fx, lib, _ := xcConn(t, false)
		lib.refresh = func(context.Context, string) error { return xtTwitterErrs(429, 88) }
		xcPlainOK(t, lib, "714")
		_, err := fx.send(ctx, xtSendP(xtThread, "hi"))
		var le *limitError
		if !errors.As(err, &le) || le.kind != ErrProviderRateLimited || lib.count("plain:") != 0 {
			t.Fatalf("%v, calls %v", err, lib.list())
		}
	})
	t.Run("the data is another chat's", func(t *testing.T) {
		_, _, fx, lib, _ := xcConn(t, false)
		xcLooks(fx, lib, func(string) *response.XChatInboxItem { return xcData(xchatConvID(xtSecond)) })
		xcPlainOK(t, lib, "714")
		res, err := fx.send(ctx, xtSendP(xtThread, "hi"))
		if xcReason(err) != "not_sent:not_sent" || res != nil || lib.count("plain:") != 0 {
			t.Fatalf("%+v %v, calls %v", res, err, lib.list())
		}
	})
	t.Run("the socket is up and nothing was ever seen", func(t *testing.T) {
		_, _, fx, lib, _ := xcConn(t, false)
		fx.up.Store(true)
		lib.refresh = func(context.Context, string) error { return nil }
		xcPlainOK(t, lib, "714")
		_, err := fx.send(ctx, xtSendP(xtThread, "hi"))
		if xcReason(err) != "not_sent:not_sent" || lib.count("refresh:") != 1 || lib.count("plain:") != 0 {
			t.Fatalf("%v, calls %v", err, lib.list())
		}
	})
}

// ─── the accept of a message request ───────────────────────────────────────

// A reply into a DM that is still a message request accepts it first, on either word (X
// Chat's or legacy's): one accept naming the other user, a pause, then the message. The chat
// is no request after it and the next message goes alone.
func TestXChatSendAcceptsTheRequest(t *testing.T) {
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	accept := "accept:" + conv + "|" + xtOther
	for _, by := range []string{"x chat", "legacy"} {
		for _, mode := range []string{"encrypted", "unencrypted"} {
			t.Run(by+" says request, "+mode, func(t *testing.T) {
				c, rec, fx, lib, _ := xcConn(t, false)
				xcRequest(t, c, fx, by)
				xcAcceptOK(lib)
				msg, want := "send:", []string{accept, "send:" + conv}
				if mode == "encrypted" {
					xcKey(t, c, conv)
					xcSendOK(t, lib, "720")
				} else {
					xcLooks(fx, lib, xcNoKey)
					xcPlainOK(t, lib, "720")
					msg, want = "plain:", []string{"refresh:" + conv, accept, "plain:" + conv}
				}
				before := len(rec.statuses())
				if _, err := fx.send(ctx, xtSendP(xtThread, "hello back")); err != nil {
					t.Fatal(err)
				}
				if got := lib.list(); !slices.Equal(got, want) {
					t.Fatalf("requests %v, want %v", got, want)
				}
				if gap := lib.timesOf(msg)[0].Sub(lib.timesOf("accept:")[0]); gap < 20*time.Millisecond {
					t.Fatalf("the message left %v after the accept, want the pause", gap)
				}
				if fx.pending(xtThread) || fx.convCtx(xtThread, false).Pending || c.convCtx(xtThread, false).Pending {
					t.Fatal("still a request after the accept")
				}
				if xtRefusals(c) != 0 || len(rec.statuses()) != before {
					t.Fatalf("refusals %d, statuses %+v", xtRefusals(c), rec.statuses()[before:])
				}
				p := xtSendP(xtThread, "and again")
				p.ClientID = "client-2"
				if _, err := fx.send(ctx, p); err != nil {
					t.Fatal(err)
				}
				if lib.count("accept:") != 1 || lib.count(msg) != 2 {
					t.Fatalf("second message: requests %v, want no second accept", lib.list())
				}
			})
		}
	}
	// With a picture: the accept comes before the upload, so nothing is uploaded into a chat X
	// will not let us answer.
	t.Run("before the upload", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcRequest(t, c, fx, "x chat")
		xcAcceptOK(lib)
		xcLooks(fx, lib, xcNoKey)
		xcPlainOK(t, lib, "721")
		leg := xcUpload(c, &response.FinalizedUploadMediaResponse{MediaIDString: "7770001", MediaKey: "3_7770001"})
		p := xtSendP(xtThread, "")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
		if _, err := fx.send(ctx, p); err != nil {
			t.Fatal(err)
		}
		if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv, accept, "plain:" + conv}) {
			t.Fatalf("requests %v", got)
		}
		if got := leg.callList(); !slices.Equal(got, []string{"upload:dm_image"}) {
			t.Fatalf("uploads %v", got)
		}
		leg.mu.Lock()
		up := leg.times[0]
		leg.mu.Unlock()
		if up.Before(lib.timesOf("accept:")[0]) || lib.timesOf("plain:")[0].Before(up) {
			t.Fatal("the upload did not come between the accept and the message")
		}
	})
	// A chat that is no request is never accepted.
	t.Run("not a request", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcAcceptOK(lib)
		xcKey(t, c, conv)
		xcSendOK(t, lib, "722")
		if _, err := fx.send(ctx, xtSendP(xtThread, "hi")); err != nil {
			t.Fatal(err)
		}
		if got := lib.list(); !slices.Equal(got, []string{"send:" + conv}) {
			t.Fatalf("requests %v", got)
		}
	})
}

// An accept that fails: the message does not go, in any case, and nothing is uploaded. X's no
// is a refusal (counted); no answer, or X busy, is "never left"; the chat stays a request.
// Nothing of X's answer but its code reaches the error or the log.
func TestXChatSendAcceptFails(t *testing.T) {
	const marker = "invented-answer-words-93c1"
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	failure := func(ft payload.FailureType) *payload.MessageEvent {
		return &payload.MessageEvent{Detail: &payload.MessageEventDetail{
			MessageFailureEvent: &payload.MessageFailureEvent{FailureType: ptr.Ptr(int32(ft))}}}
	}
	gql := func(code int) error {
		return fmt.Errorf("user_add_trust returned GraphQL errors: %w", response.XChatGraphQLError{Message: marker, Code: code})
	}
	cases := []struct {
		name    string
		evt     *payload.MessageEvent
		err     error
		want    string // xcReason, or "wait" for a safeguard wait
		refusal bool
		status  string
		detail  string // in the error's text
	}{
		{name: "graphql error", err: gql(0), want: "refused:x_cannot_message", refusal: true},
		{name: "graphql error with a code", err: gql(349), want: "refused:x_cannot_message", refusal: true, detail: "x_error_349"},
		{name: "x's own error code", err: errors.New("accept message request failed: InvalidRequest"), want: "refused:x_cannot_message", refusal: true, detail: "x_accept_InvalidRequest"},
		{name: "odd words in place of a code", err: errors.New("accept message request failed: " + marker + " and more"), want: "refused:x_cannot_message", refusal: true},
		{name: "failure event", evt: failure(payload.FailureTypeRecipientNotMessageable), want: "refused:x_cannot_message", refusal: true},
		{name: "cannot message", err: xtTwitterErrs(403, 349), want: "refused:x_cannot_message", refusal: true},
		{name: "4xx no code", err: xtTwitterErrs(400), want: "refused:x_cannot_message", refusal: true},
		{name: "restricted 64", err: xtTwitterErrs(403, 64), want: "refused:x_restricted", refusal: true, status: "restricted"},
		{name: "locked", err: xtTwitterErrs(403, 326), want: "refused:x_restricted", refusal: true, status: "restricted"},
		{name: "token", err: xtTwitterErrs(401, 32), want: "not_sent:not_connected", status: "needs_user"},
		{name: "rate", err: xtTwitterErrs(429, 88), want: "wait"},
		{name: "5xx", err: xtTwitterErrs(503), want: "not_sent:not_sent"},
		{name: "over capacity", err: xtTwitterErrs(503, 130), want: "not_sent:not_sent"},
		{name: "no conversation token", err: fmt.Errorf("get conversation token: %w", errors.New("read tcp: connection reset by peer")), want: "not_sent:not_sent"},
		{name: "connection lost", err: errors.New("read tcp: connection reset by peer"), want: "not_sent:not_sent"},
		// the library's own words for answers it did not expect (messaging.go AcceptMessageRequest)
		{name: "no result", err: errors.New("accept message request response had no user_add_trust result"), want: "not_sent:not_sent"},
		{name: "no rebound event", err: errors.New("missing rebound event in accept message request response"), want: "not_sent:not_sent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c, rec, fx, lib, _ := xcConn(t, false)
			xcRequest(t, c, fx, "x chat")
			xcLooks(fx, lib, xcNoKey)
			xcPlainOK(t, lib, "730")
			leg := xcUpload(c, &response.FinalizedUploadMediaResponse{MediaIDString: "7770001", MediaKey: "3_7770001"})
			log := &xtLog{}
			c.log = zerolog.New(log)
			evt, e := tc.evt, tc.err
			lib.accept = func(context.Context, string, string) (*payload.MessageEvent, error) { return evt, e }
			before := len(rec.statuses())
			p := xtSendP(xtThread, "a secret text")
			p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
			res, err := fx.send(ctx, p)
			got := xcReason(err)
			var le *limitError
			if errors.As(err, &le) {
				got = "wait"
			}
			if got != tc.want || res != nil {
				t.Fatalf("%q (%v), want %q", got, err, tc.want)
			}
			if calls := lib.list(); !slices.Equal(calls, []string{"refresh:" + conv, "accept:" + conv + "|" + xtOther}) {
				t.Fatalf("requests %v, want the look and the accept alone: the message must not go", calls)
			}
			if up := leg.callList(); len(up) != 0 {
				t.Fatalf("uploaded after a failed accept: %v", up)
			}
			if counted := xtRefusals(c) == 1; counted != tc.refusal {
				t.Fatalf("refusal counted %v, want %v", counted, tc.refusal)
			}
			if !fx.pending(xtThread) {
				t.Fatal("no request any more after a failed accept")
			}
			after := rec.statuses()[before:]
			if tc.status != "" && !slicesHasState(after, tc.status) {
				t.Fatalf("no %s status: %+v", tc.status, after)
			}
			if tc.status == "" && len(after) > 0 {
				t.Fatalf("status changed: %+v", after)
			}
			if tc.detail != "" && !strings.Contains(err.Error(), tc.detail) {
				t.Fatalf("error %q, want %q in it", err, tc.detail)
			}
			if all := err.Error() + log.String(); strings.Contains(all, marker) || strings.Contains(all, "a secret text") {
				t.Fatalf("X's words or the message in the error or the log: %q / %q", err, log.String())
			}
		})
	}
	t.Run("timeout", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcRequest(t, c, fx, "x chat")
		xcKey(t, c, conv)
		xcSendOK(t, lib, "731")
		xChatPace.sendTimeout = 50 * time.Millisecond
		lib.accept = func(ctx context.Context, _, _ string) (*payload.MessageEvent, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		res, err := fx.send(ctx, xtSendP(xtThread, "hi"))
		if xcReason(err) != "not_sent:not_sent" || res != nil || lib.count("send:") != 0 || !fx.pending(xtThread) {
			t.Fatalf("%+v %v, calls %v", res, err, lib.list())
		}
	})
}

// A key that shows up between the route and the one unencrypted POST stops it.
func TestXChatSendPlainStopsAtALateKey(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcRequest(t, c, fx, "x chat")
	xcLooks(fx, lib, xcNoKey)
	xcPlainOK(t, lib, "740")
	xcSendOK(t, lib, "741")
	lib.accept = func(context.Context, string, string) (*payload.MessageEvent, error) {
		fx.note(xtThread, true, nil) // the other side turned encryption on meanwhile
		return xcAccepted(), nil
	}
	res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if xcReason(err) != "not_sent:not_sent" || res != nil || lib.count("plain:") != 0 || lib.count("send:") != 0 {
		t.Fatalf("%+v %v, calls %v", res, err, lib.list())
	}
}

// ─── unencrypted attachments ───────────────────────────────────────────────

// A file into an unencrypted chat goes up the legacy way (nothing sealed) and is named in the
// message by the media key X gave.
func TestXChatSendPlainAttachment(t *testing.T) {
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	t.Run("a picture", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcLooks(fx, lib, xcNoKey)
		sent := xcPlainOK(t, lib, "750")
		up := &response.FinalizedUploadMediaResponse{MediaIDString: "7770001", MediaKey: "3_7770001", Size: 4096}
		up.Image.W, up.Image.H = 40, 30
		leg := xcUpload(c, up)
		p := xtSendP(xtThread, "see")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
		res, err := fx.send(ctx, p)
		if err != nil || res == nil || res.Attachment == nil {
			t.Fatalf("%+v %v", res, err)
		}
		if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv, "plain:" + conv}) {
			t.Fatalf("requests %v (the sealed upload must not be used)", got)
		}
		if got := leg.callList(); !slices.Equal(got, []string{"upload:dm_image"}) {
			t.Fatalf("uploads %v", got)
		}
		o := sent.all()
		if len(o) != 1 || o[0].Text != "see" || len(o[0].Attachments) != 1 || o[0].Attachments[0].Media == nil {
			t.Fatalf("sent %+v", o)
		}
		m := o[0].Attachments[0].Media
		if ptr.Val(m.MediaHashKey) != "3_7770001" || ptr.Val(m.AttachmentId) != "7770001" || ptr.Val(m.FilesizeBytes) != 4096 ||
			ptr.Val(m.Type) != int32(payload.MediaTypeImage) || ptr.Val(m.Filename) != "a.png" ||
			m.Dimensions == nil || ptr.Val(m.Dimensions.Width) != 40 || ptr.Val(m.Dimensions.Height) != 30 {
			t.Fatalf("attachment %+v", m)
		}
		a := res.Attachment
		if a.Kind != "image" || a.Mime != "image/png" || a.Name != "a.png" || a.Size != int64(len(xtPNG)) || a.Width != 40 || a.Height != 30 || a.MediaRef != "" {
			t.Fatalf("result attachment %+v", a)
		}
	})
	t.Run("a video and a gif", func(t *testing.T) {
		for _, k := range []struct {
			mime, cat, kind string
			typ             payload.MediaType
		}{
			{"video/mp4", "upload:dm_video", "video", payload.MediaTypeVideo},
			{"image/gif", "upload:dm_gif", "gif", payload.MediaTypeImage},
		} {
			c, _, fx, lib, _ := xcConn(t, false)
			xcLooks(fx, lib, xcNoKey)
			sent := xcPlainOK(t, lib, "751")
			leg := xcUpload(c, &response.FinalizedUploadMediaResponse{MediaIDString: "7770002", MediaKey: "7_7770002"})
			p := xtSendP(xtThread, "")
			p.Attachment = &MediaBlob{Data: []byte("invented bytes, not a real file"), Mime: k.mime, Name: "clip"}
			res, err := fx.send(ctx, p)
			if err != nil || res == nil || res.Attachment == nil || res.Attachment.Kind != k.kind {
				t.Fatalf("%s: %+v %v", k.mime, res, err)
			}
			if got := leg.callList(); !slices.Equal(got, []string{k.cat}) {
				t.Fatalf("%s: uploads %v", k.mime, got)
			}
			o := sent.all()
			if len(o) != 1 || len(o[0].Attachments) != 1 || o[0].Attachments[0].Media == nil {
				t.Fatalf("%s: sent %+v", k.mime, o)
			}
			m := o[0].Attachments[0].Media
			if ptr.Val(m.Type) != int32(k.typ) || ptr.Val(m.MediaHashKey) != "7_7770002" || m.Dimensions != nil ||
				ptr.Val(m.FilesizeBytes) != int64(len(p.Attachment.Data)) {
				t.Fatalf("%s: attachment %+v", k.mime, m)
			}
		}
	})
	// What X takes in an unencrypted chat is what a legacy DM takes. Refused before anything is
	// asked of the chat: no accept, no upload.
	t.Run("a document", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcRequest(t, c, fx, "x chat")
		xcAcceptOK(lib)
		xcLooks(fx, lib, xcNoKey)
		xcPlainOK(t, lib, "752")
		leg := xcUpload(c, &response.FinalizedUploadMediaResponse{MediaIDString: "7770003", MediaKey: "3_7770003"})
		p := xtSendP(xtThread, "the report")
		p.Attachment = &MediaBlob{Data: []byte("%PDF-1.4 invented"), Mime: "application/pdf", Name: "report.pdf"}
		res, err := fx.send(ctx, p)
		if xcReason(err) != "refused:x_media_rejected" || res != nil {
			t.Fatalf("%+v %v", res, err)
		}
		if got := lib.list(); !slices.Equal(got, []string{"refresh:" + conv}) || len(leg.callList()) != 0 || !fx.pending(xtThread) {
			t.Fatalf("requests %v, uploads %v, pending %v", got, leg.callList(), fx.pending(xtThread))
		}
	})
	t.Run("the upload gives no media key", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcLooks(fx, lib, xcNoKey)
		xcPlainOK(t, lib, "753")
		xcUpload(c, &response.FinalizedUploadMediaResponse{MediaIDString: "7770004"})
		p := xtSendP(xtThread, "see")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
		res, err := fx.send(ctx, p)
		if xcReason(err) != "not_sent:upload_failed" || res != nil || lib.count("plain:") != 0 {
			t.Fatalf("%+v %v, calls %v", res, err, lib.list())
		}
	})
	t.Run("the upload fails", func(t *testing.T) {
		c, _, fx, lib, _ := xcConn(t, false)
		xcLooks(fx, lib, xcNoKey)
		xcPlainOK(t, lib, "754")
		p := xtSendP(xtThread, "see")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "a.png"}
		res, err := fx.send(ctx, p) // the fake legacy upload has no answer: no network
		if err == nil || res != nil || lib.count("plain:") != 0 {
			t.Fatalf("%+v %v, calls %v", res, err, lib.list())
		}
		if got := c.leg.(*xtLeg).callList(); !slices.Equal(got, []string{"upload:dm_image"}) {
			t.Fatalf("uploads %v", got)
		}
	})
}

// A file of an unencrypted message that came through X Chat (no key version, X's own link) is
// fetched by that link the legacy way. One sealed with a key never is.
func TestXChatPlainMediaDownload(t *testing.T) {
	const link = "https://ton.x.com/i/ton/data/dm/1/2/abc.jpg"
	f := xdConn(t, false)
	f.rt.h = func(*http.Request) *http.Response { return xtResp(200, []byte("not a sealed file")) }
	legRT := &xtDL{h: func(*http.Request) *http.Response { return xtResp(200, xtPNG, "Content-Type", "image/png") }}
	oldT, oldA := xLegTransport, xLegDLAuth
	xLegTransport = func(*xConn) http.RoundTripper { return legRT }
	xLegDLAuth = func(*xConn) (http.Header, string) {
		return http.Header{"User-Agent": {"UA-INVENTED"}}, "auth_token=INVENTED; ct0=INVENTED"
	}
	t.Cleanup(func() { xLegTransport, xLegDLAuth = oldT, oldA })
	ctx := context.Background()

	blob, err := f.c.DownloadMedia(ctx, xdRef(t, xMediaRef{ConversationID: f.conv, URL: link, Mime: "image/jpeg", Name: "photo-1.jpg"}))
	if err != nil || blob == nil || !bytes.Equal(blob.Data, xtPNG) || blob.Mime != "image/jpeg" || blob.Name != "photo-1.jpg" {
		t.Fatalf("%+v %v", blob, err)
	}
	if got := xcReqs(legRT); len(got) != 1 || got[0].URL.String() != link || len(xcReqs(f.rt)) != 0 {
		t.Fatalf("legacy fetches %d, X Chat fetches %d", len(got), len(xcReqs(f.rt)))
	}

	if _, err := f.c.DownloadMedia(ctx, xdRef(t, xMediaRef{ConversationID: f.conv, URL: link, KeyVersion: "1", Mime: "image/jpeg", Name: "photo-1.jpg"})); err == nil {
		t.Fatal("a sealed file that does not open came back as a file")
	}
	got := xcReqs(f.rt)
	if len(xcReqs(legRT)) != 1 || len(got) != 1 || !strings.HasPrefix(got[0].URL.String(), xChatMediaBase) {
		t.Fatalf("legacy fetches %d, X Chat fetches %d", len(xcReqs(legRT)), len(got))
	}
}

// ─── what X Chat says about a chat ─────────────────────────────────────────

func TestXChatItemFacts(t *testing.T) {
	yes := ptr.Ptr(true)
	item := func(latest, encoded, keys []string, notifiable string) *response.XChatInboxItem {
		return &response.XChatInboxItem{LatestMessageEvents: latest, EncodedMessageEvents: encoded,
			LatestConversationKeyChangeEvents: keys, LatestNotifiableMessageCreateEvent: notifiable}
	}
	said := func(b *bool) string {
		if b == nil {
			return "nothing"
		}
		return fmt.Sprint(*b)
	}
	cases := []struct {
		name    string
		item    *response.XChatInboxItem
		keyed   bool
		trusted string
	}{
		{"no item", nil, false, "nothing"},
		{"an empty item", item(nil, nil, nil, ""), false, "nothing"},
		{"events that don't decode", item([]string{"%%%", "AAAA"}, []string{"zzzz"}, nil, "!!"), false, "nothing"},
		{"messages that say nothing", item([]string{xcEvt(t, "5", nil, nil)}, nil, nil, ""), false, "nothing"},
		{"the newest event's word, newest listed first", item([]string{xcEvt(t, "9", xtNo(), nil)}, []string{xcEvt(t, "5", yes, nil)}, nil, ""), false, "false"},
		{"the newest event's word, newest listed last", item([]string{xcEvt(t, "5", xtNo(), nil)}, []string{xcEvt(t, "12", yes, nil)}, nil, ""), false, "true"},
		{"the notifiable message counts", item([]string{xcEvt(t, "5", yes, nil)}, nil, nil, xcEvt(t, "20", xtNo(), nil)), false, "false"},
		{"a listed key change", item(nil, nil, []string{xcEvt(t, "8", yes, xcKeyChange())}, ""), true, "true"},
		{"a listed key change that doesn't decode", item(nil, nil, []string{"zzzz"}, ""), true, "nothing"},
		{"a key change among the events", item(nil, []string{xcEvt(t, "8", nil, xcKeyChange())}, nil, ""), true, "nothing"},
		{"a message with a key version", item([]string{xcEvt(t, "8", nil, xcSealed())}, nil, nil, ""), true, "nothing"},
	}
	for _, tc := range cases {
		keyed, trusted := xChatItemFacts(tc.item)
		if keyed != tc.keyed || said(trusted) != tc.trusted {
			t.Errorf("%s: keyed %v trusted %s, want %v %s", tc.name, keyed, said(trusted), tc.keyed, tc.trusted)
		}
	}
}

// X Chat's word on a message request: the inbox item's, and a live message's. A message of the
// history says what was true then, so nothing. A chat accepted once stays accepted.
func TestXChatTrust(t *testing.T) {
	conv := xchatConvID(xtThread)
	ctx := context.Background()
	c, _, fx, _, _ := xcConn(t, false)
	if _, said := fx.trust(xtThread); said || fx.pending(xtThread) {
		t.Fatal("a request before X said anything")
	}
	old := xcMsg("3", conv, xtOther)
	old.Trusted = xtNo()
	fx.onEvent(ctx, old)
	if _, said := fx.trust(xtThread); said || fx.pending(xtThread) {
		t.Fatal("a message of the history made the chat a request")
	}
	xtiCaught(fx)
	live := xcMsg("4", conv, xtOther)
	live.Trusted = xtNo()
	fx.onEvent(ctx, live)
	if !fx.pending(xtThread) || !fx.convCtx(xtThread, false).Pending {
		t.Fatal("a live untrusted message did not make the chat a request")
	}
	ok := xcMsg("5", conv, xtOther)
	ok.Trusted = ptr.Ptr(true)
	fx.onEvent(ctx, ok)
	again := xcMsg("6", conv, xtOther)
	again.Trusted = xtNo()
	fx.onEvent(ctx, again)
	if fx.pending(xtThread) || fx.convCtx(xtThread, false).Pending {
		t.Fatal("an accepted chat became a request again")
	}

	// The inbox item, for a chat legacy knows as accepted and for one only X Chat knows.
	c2, _, fx2, _, _ := xcConn(t, false)
	fx2.learn(xcData(conv, xcEvt(t, "5", xtNo(), nil)))
	if !fx2.pending(xtThread) || !fx2.convCtx(xtThread, false).Pending {
		t.Fatal("the inbox item's untrusted event did not make the chat a request")
	}
	if c2.convCtx(xtThread, false).Pending {
		t.Fatal("what legacy knows of the chat was changed")
	}
	fx2.learn(xcData(xchatConvID(xtThird), xcEvt(t, "5", xtNo(), nil)))
	if !fx2.pending(xtThird) || !c2.convCtx(xtThird, false).Pending {
		t.Fatal("a chat only X Chat knows, with an untrusted event, is not a request")
	}
	_ = c
}
