package main

// delete_for_me on X: the user's own "Delete for you", sent or received, never for everyone.

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
)

func xdP(thread, id string) unsendParams {
	return unsendParams{AccountID: xtSelf, ThreadID: thread, ExternalID: id}
}

func xdDone(context.Context, *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
	r := &response.DMMessageDeleteMutationResponse{}
	r.Data.DmMessageHideDelete = "Done"
	return r, nil
}

// xdActions: actions taken from the account's hourly budget.
func xdActions(c *xConn) int {
	c.sg.mu.Lock()
	defer c.sg.mu.Unlock()
	return len(c.sg.actionsHour.events)
}

// A chat without keys: one legacy POST for that message, one action spent.
func TestXDeleteForMeLegacy(t *testing.T) {
	var got []*payload.DMMessageDeleteMutationVariables
	leg := &xtLeg{}
	leg.del = func(ctx context.Context, v *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
		got = append(got, v)
		return xdDone(ctx, v)
	}
	b, c, _ := xtSendConn(t, leg, xtLegOpts{})
	if _, rerr := b.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150))); rerr != nil {
		t.Fatalf("delete failed: %+v", rerr)
	}
	if calls := leg.callList(); !slices.Equal(calls, []string{"delete:" + xtID(150)}) {
		t.Fatalf("requests %v, want the one delete", calls)
	}
	if len(got) != 1 || got[0].MessageID != xtID(150) {
		t.Fatalf("payload %+v", got)
	}
	if n := xdActions(c); n != 1 {
		t.Fatalf("%d actions spent, want 1", n)
	}
	if n := xtSpent(c); n != 0 {
		t.Fatalf("a delete spent %d sends", n)
	}
	// A group, and an id without the x: prefix.
	if _, rerr := b.DeleteForMe(context.Background(), xdP(xtGroup, xtID(151))); rerr != nil {
		t.Fatalf("group delete failed: %+v", rerr)
	}
	if len(got) != 2 || got[1].MessageID != xtID(151) {
		t.Fatalf("payload %+v", got)
	}
}

// X answering without a result (its errors alone, which the library does not read) is no delete.
func TestXDeleteForMeLegacyNeedsAResult(t *testing.T) {
	leg := &xtLeg{}
	leg.del = func(context.Context, *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
		return &response.DMMessageDeleteMutationResponse{}, nil
	}
	b, _, _ := xtSendConn(t, leg, xtLegOpts{})
	_, rerr := b.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150)))
	if code, _ := xtRPC(t, rerr); code != -32000 {
		t.Fatalf("an empty answer passed as a delete: %+v", rerr)
	}
}

// A chat with keys goes to X Chat's signed delete, for self only, with X Chat's conversation id.
func TestXDeleteForMeXChat(t *testing.T) {
	for _, thread := range []string{xtThread, xtGroup} {
		c, _, _, lib, _ := xcConn(t, false)
		conv := xchatConvID(thread)
		xcKey(t, c, conv)
		var got []twittermeow.DeleteXChatMessageOpts
		lib.del = func(_ context.Context, o twittermeow.DeleteXChatMessageOpts) error {
			got = append(got, o)
			return nil
		}
		if err := c.DeleteForMe(context.Background(), xdP(thread, "x:"+xtID(160))); err != nil {
			t.Fatalf("%s: %v", thread, err)
		}
		if len(got) != 1 || got[0].ConversationID != conv || !slices.Equal(got[0].SequenceIDs, []string{xtID(160)}) || got[0].DeleteForAll {
			t.Fatalf("%s: delete %+v, want for self in %s", thread, got, conv)
		}
		if calls := c.leg.(*xtLeg).callList(); len(calls) != 0 {
			t.Fatalf("%s: legacy asked too: %v", thread, calls)
		}
		if n := xdActions(c); n != 1 {
			t.Fatalf("%s: %d actions spent, want 1", thread, n)
		}
	}
}

// Without the user's own keys nothing signed can go: x_encrypted_needs_passcode, nothing asked,
// nothing spent. Once legacy is gone every chat is X Chat's.
func TestXDeleteForMeKeylessXChat(t *testing.T) {
	c, _, _, lib, _ := xcConn(t, true)
	c.legacyOff.Store(true)
	err := c.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(160)))
	if r := xcReason(err); r != "not_sent:x_encrypted_needs_passcode" {
		t.Fatalf("got %s (%v)", r, err)
	}
	if len(lib.calls) != 0 || len(c.leg.(*xtLeg).callList()) != 0 || xdActions(c) != 0 {
		t.Fatalf("asked %v / %v, spent %d", lib.calls, c.leg.(*xtLeg).callList(), xdActions(c))
	}
}

// Before X Chat has listed its chats, whether a chat has keys is not known: a wait that spends
// nothing. Once listed, a chat without keys goes legacy.
func TestXDeleteForMeWaitsForTheChatList(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	leg := c.leg.(*xtLeg)
	leg.del = xdDone
	err := c.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150)))
	var le *limitError
	if !errors.As(err, &le) || le.kind != errXChatsNotListed || le.retryAfter <= 0 {
		t.Fatalf("got %v, want a wait", err)
	}
	if len(leg.callList()) != 0 || len(lib.calls) != 0 || xdActions(c) != 0 {
		t.Fatalf("asked %v / %v, spent %d", leg.callList(), lib.calls, xdActions(c))
	}
	xtiCaught(fx)
	if err := c.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150))); err != nil {
		t.Fatal(err)
	}
	if calls := leg.callList(); !slices.Equal(calls, []string{"delete:" + xtID(150)}) || len(lib.calls) != 0 {
		t.Fatalf("requests %v / %v", calls, lib.calls)
	}
}

// Over the action budget: held (-32010), nothing asked.
func TestXDeleteForMeActionLimit(t *testing.T) {
	leg := &xtLeg{}
	leg.del = xdDone
	b, c, _ := xtSendConn(t, leg, xtLegOpts{})
	c.sg.mu.Lock()
	for len(c.sg.actionsHour.events) < c.sg.actionsHour.limit {
		c.sg.actionsHour.add(time.Now())
	}
	c.sg.mu.Unlock()
	_, rerr := b.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150)))
	if code, _ := xtRPC(t, rerr); code != -32010 {
		t.Fatalf("over the limit: %+v", rerr)
	}
	if calls := leg.callList(); len(calls) != 0 {
		t.Fatalf("requests %v, want none", calls)
	}
}

// What can't be a delete of ours fails before anything is asked.
func TestXDeleteForMeRefusesBadInput(t *testing.T) {
	leg := &xtLeg{}
	leg.del = xdDone
	b, c, _ := xtSendConn(t, leg, xtLegOpts{})
	for _, tc := range []struct {
		p      unsendParams
		reason string
	}{
		{xdP(xtStranger, "x:"+xtID(150)), "invalid_chat"},
		{xdP("not-a-thread", "x:"+xtID(150)), "invalid_chat"},
		{xdP(xtThread, "x:abc"), "invalid_message"},
		{xdP(xtThread, ""), "invalid_message"},
		{xdP(xtThread, "x:"+xtID(150)+":1"), "invalid_message"},
	} {
		_, rerr := b.DeleteForMe(context.Background(), tc.p)
		if code, reason := xtRPC(t, rerr); code != -32012 || reason != tc.reason {
			t.Fatalf("%+v: %d %q, want %s", tc.p, code, reason, tc.reason)
		}
	}
	c.stopping.Store(true)
	if _, rerr := b.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150))); rerr == nil || xtRPCReason(t, rerr) != "not_connected" {
		t.Fatalf("a stopped connector deleted: %+v", rerr)
	}
	if calls := leg.callList(); len(calls) != 0 || xdActions(c) != 0 {
		t.Fatalf("requests %v, spent %d", calls, xdActions(c))
	}
}

func xtRPCReason(t *testing.T, e *rpcErr) string {
	_, r := xtRPC(t, e)
	return r
}

// A legacy delete X answered with an error, mapped as an accept is, except that X refusing one
// message is not a refusal that pauses sending (the parent asks again, three asks would pause it).
func TestXDeleteForMeLegacyErrors(t *testing.T) {
	for _, tc := range []struct {
		name    string
		err     error
		code    int
		reason  string
		refusal bool
		status  string
	}{
		{"rate", xtTwitterErrs(429, 88), -32010, "provider_rate_limited", false, ""},
		{"token", xtTwitterErrs(401, 32), -32012, "not_connected", false, "needs_user"},
		{"locked", xtTwitterErrs(403, 326), -32011, "x_restricted", true, "restricted"},
		{"restricted 64", xtTwitterErrs(403, 64), -32011, "x_restricted", true, "restricted"},
		{"not found", xtTwitterErrs(404, 34), -32011, "x_refused", false, ""},
		{"4xx no code", xtTwitterErrs(400), -32011, "x_refused", false, ""},
		{"5xx", xtTwitterErrs(503), -32000, "", false, ""},
		{"redirect", xtTwitterErrs(302), -32000, "", false, ""},
		{"connection lost", errors.New("read tcp: connection reset by peer"), -32000, "", false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			e := tc.err
			leg.del = func(context.Context, *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
				return nil, e
			}
			b, c, rec := xtSendConn(t, leg, xtLegOpts{})
			before := len(rec.statuses())
			_, rerr := b.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150)))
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
		})
	}
}

// 141 on the legacy delete: this account is X Chat only now. The same delete goes to X Chat,
// for self, on the action already taken.
func TestXDeleteForMeLegacy141GoesToXChat(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xtiCaught(fx)
	leg := c.leg.(*xtLeg)
	leg.del = func(context.Context, *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
		return nil, xtTwitterErrs(403, 141)
	}
	var got []twittermeow.DeleteXChatMessageOpts
	lib.del = func(_ context.Context, o twittermeow.DeleteXChatMessageOpts) error {
		got = append(got, o)
		return nil
	}
	if err := c.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(150))); err != nil {
		t.Fatal(err)
	}
	if !c.legacyOff.Load() {
		t.Fatal("141 did not end legacy")
	}
	if len(got) != 1 || got[0].DeleteForAll || got[0].ConversationID != xchatConvID(xtThread) {
		t.Fatalf("X Chat delete %+v", got)
	}
	if n := xdActions(c); n != 1 {
		t.Fatalf("%d actions spent, want 1", n)
	}
}

// An X Chat delete X answered with an error.
func TestXDeleteForMeXChatErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		code   int
		reason string
	}{
		{"rate", xtTwitterErrs(429, 88), -32010, "provider_rate_limited"},
		{"token", xtTwitterErrs(401, 32), -32012, "not_connected"},
		{"locked", xtTwitterErrs(403, 326), -32011, "x_restricted"},
		{"refused", xtTwitterErrs(400), -32011, "x_refused"},
		{"X's own error in the answer", errors.New("delete message mutation error: invented"), -32000, ""},
		{"5xx", xtTwitterErrs(503), -32000, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _, _, lib, _ := xcConn(t, false)
			xcKey(t, c, xchatConvID(xtThread))
			e := tc.err
			lib.del = func(context.Context, twittermeow.DeleteXChatMessageOpts) error { return e }
			rerr := sendError(c.DeleteForMe(context.Background(), xdP(xtThread, "x:"+xtID(160))))
			if code, reason := xtRPC(t, rerr); code != tc.code || reason != tc.reason {
				t.Fatalf("%d %q, want %d %q (%+v)", code, reason, tc.code, tc.reason, rerr)
			}
			if strings.Contains(rerr.Message, xtID(160)) {
				t.Fatalf("message id in the error: %q", rerr.Message)
			}
		})
	}
}

// A channel without a delete for you only answers so; X's own Unsend (for everyone) stays refused.
func TestXDeleteForMeOnlyWhereItExists(t *testing.T) {
	var _ ForMeDeleter = (*xConn)(nil)
	if r := xcReason((&xConn{}).Unsend(context.Background(), xdP(xtThread, "x:"+xtID(150)))); r != "refused:x_unsupported" {
		t.Fatalf("X unsend: %s", r)
	}
	for _, c := range []Connector{(*waConn)(nil), (*instagramConn)(nil), (*messengerConn)(nil), (*linkedinConn)(nil)} {
		if _, ok := c.(ForMeDeleter); ok {
			t.Fatalf("%T claims a delete for you only", c)
		}
	}
}
