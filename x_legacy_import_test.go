package main

// First import, its pacing and stops, the wait on X Chat, and the guards from the 22:35 / 22:50
// reviews. Invented fixtures only; the xtLeg fake stands in for every X call.

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// ─── helpers ───────────────────────────────────────────────────────────────

// xtiConv is an invented 1:1 with us (n >= 100); its id is already in our sorted form.
func xtiConv(n int) string { return fmt.Sprintf("90000000000000%04d-%s", n, xtSelf) }

// xtiInbox is a first inbox page listing convs, the first one newest, with no older page.
func xtiInbox(convs ...string) *response.TwitterInboxData {
	d := &response.TwitterInboxData{
		Cursor:         "CUR-INBOX",
		InboxTimelines: response.InboxTimelines{Trusted: response.Trusted{Status: types.PaginationStatusAtEnd}},
		Users:          xtUsers(),
		Conversations:  map[string]*types.Conversation{},
	}
	for i, id := range convs {
		d.Conversations[id] = xtConvOf(id, strconv.FormatInt(1765000000000-int64(i)*1000, 10), "")
	}
	return d
}

// xtiLeg answers the first inbox with inbox and each conversation page with conv.
func xtiLeg(inbox *response.TwitterInboxData, conv func(id string) (*response.ConversationDMResponse, error)) *xtLeg {
	return &xtLeg{
		initial: func(context.Context) (*response.InboxInitialStateResponse, error) {
			return &response.InboxInitialStateResponse{InboxInitialState: inbox}, nil
		},
		conv: func(_ context.Context, id string, _ *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			return conv(id)
		},
	}
}

// An X Chat library and processor that are there but never called (start is a no-op once
// started, and returns before them without keys).
type xtiNoLib struct{ xChatLib }
type xtiNoProc struct{ xChatProc }

// xtiFake puts a fake X Chat transport on c (before begin_events).
func xtiFake(c *xConn, lib xChatLib, proc xChatProc, started bool) *xChat {
	fx := newXChatWith(c, lib, proc)
	fx.started.Store(started)
	c.xchat = fx
	c.mu.Lock()
	c.chatOwns = fx.owns
	c.mu.Unlock()
	return fx
}

// xtiCaught: X Chat's first catch-up is in.
func xtiCaught(fx *xChat) {
	fx.caughtOnce.Do(func() {
		fx.caughtUp.Store(true)
		close(fx.caught)
	})
}

// xtiImported: X Chat's first import ended (cut = cut short).
func xtiImported(fx *xChat, cut bool) {
	if cut {
		fx.importCut.Store(true)
	}
	fx.importDone.Store(true)
	close(fx.imported)
}

func xtiCookieEvents(rec *xtRec) int {
	n := 0
	for _, e := range rec.all() {
		if e.typ == EvCookiesUpdated {
			n++
		}
	}
	return n
}

func xtiLastStatus(t *testing.T, rec *xtRec) AccountStatus {
	t.Helper()
	st := rec.statuses()
	if len(st) == 0 {
		t.Fatal("no account_status sent")
	}
	return st[len(st)-1]
}

func xtiRunEnds(t *testing.T, c *xConn) {
	t.Helper()
	select {
	case <-c.runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("the legacy goroutine did not end")
	}
}

// xtiCalls counts the calls starting with prefix.
func xtiCalls(leg *xtLeg, prefix string) int {
	n := 0
	for _, s := range leg.callList() {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}
	return n
}

// xtiTimes is the time of each call starting with prefix.
func xtiTimes(leg *xtLeg, prefix string) []time.Time {
	leg.mu.Lock()
	defer leg.mu.Unlock()
	var out []time.Time
	for i, s := range leg.calls {
		if strings.HasPrefix(s, prefix) {
			out = append(out, leg.times[i])
		}
	}
	return out
}

func xtiRateLimited(d time.Duration) error {
	return fmt.Errorf("x: %w", twittermeow.RateLimitError{Reset: time.Now().Add(d)})
}

func xtiParse(t *testing.T, raw types.RawTwitterEvent) types.TwitterEvent {
	t.Helper()
	evt, _, err := raw.Parse()
	if err != nil {
		t.Fatal(err)
	}
	return evt
}

// ─── import pacing ─────────────────────────────────────────────────────────

func TestXLegacyImportPacing(t *testing.T) {
	leg := xtImportLeg(t)
	b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xPace.convGap, xPace.pageGap = 60*time.Millisecond, 60*time.Millisecond // 40-80 ms jittered
	xtBegin(t, b, false)
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })

	leg.mu.Lock()
	calls, times := slices.Clone(leg.calls), slices.Clone(leg.times)
	leg.mu.Unlock()
	if len(calls) != 6 {
		t.Fatalf("calls %v", calls)
	}
	// Each conversation page and the older inbox page waits its gap after the request before it.
	for i := 1; i < len(times); i++ {
		if d := times[i].Sub(times[i-1]); d < 39*time.Millisecond {
			t.Fatalf("%s went out %v after %s", calls[i], d, calls[i-1])
		}
	}
}

// ─── import stops ──────────────────────────────────────────────────────────

func TestXLegacyImportConvStops(t *testing.T) {
	t.Run("rate limited past the tries", func(t *testing.T) {
		leg := xtImportLeg(t)
		leg.conv = func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			return nil, xtiRateLimited(80 * time.Millisecond)
		}
		b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		xtBegin(t, b, false)
		xtiRunEnds(t, c)
		want := []string{"initial", "conv:" + xtOneToOne + ":50:", "conv:" + xtOneToOne + ":50:", "conv:" + xtOneToOne + ":50:"}
		if got := leg.callList(); !slices.Equal(got, want) {
			t.Fatalf("calls\n got %v\nwant %v", got, want)
		}
		ts := xtiTimes(leg, "conv:")
		for i := 1; i < len(ts); i++ { // each try waits for the reset
			if d := ts[i].Sub(ts[i-1]); d < 60*time.Millisecond {
				t.Fatalf("try %d went out %v after the one before, inside the rate limit", i+1, d)
			}
		}
		if n := rec.completes(); n != 0 {
			t.Fatalf("backfill complete sent %d times for an unfinished import", n)
		}
		if st := xtiLastStatus(t, rec); st.State != StateWaiting || st.Reason != "rate_limited" {
			t.Fatalf("status %+v, want waiting rate_limited", st)
		}
	})
	for _, tc := range []struct {
		name          string
		err           error
		state, reason string
	}{
		{"token", xtTwitterErrs(401, 32), StateNeedsUser, "token_invalidated"},
		{"restricted", xtTwitterErrs(403, 326), StateRestricted, "x_locked"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := xtImportLeg(t)
			leg.conv = func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
				return nil, tc.err
			}
			b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
			xtBegin(t, b, false)
			xtiRunEnds(t, c)
			if got := leg.callList(); !slices.Equal(got, []string{"initial", "conv:" + xtOneToOne + ":50:"}) {
				t.Fatalf("calls %v: the import must stop at once", got)
			}
			if n := rec.completes(); n != 0 {
				t.Fatalf("backfill complete sent %d times", n)
			}
			if !rec.hasStatus(tc.state, tc.reason) {
				t.Fatalf("statuses %+v, want %s %s", rec.statuses(), tc.state, tc.reason)
			}
		})
	}
}

func TestXLegacyOlderInboxStops(t *testing.T) {
	for _, tc := range []struct {
		name          string
		err           func() error
		tries         int
		state, reason string
	}{
		{"token", func() error { return xtTwitterErrs(401, 32) }, 1, StateNeedsUser, "token_invalidated"},
		{"restricted", func() error { return xtTwitterErrs(403, 326) }, 1, StateRestricted, "x_locked"},
		{"rate limited past the tries", func() error { return xtiRateLimited(80 * time.Millisecond) }, 3, StateWaiting, "rate_limited"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := xtImportLeg(t)
			leg.trusted = func(string) (*response.InboxTimelineResponse, error) { return nil, tc.err() }
			b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
			xtBegin(t, b, false)
			xtiRunEnds(t, c)
			if n := xtiCalls(leg, "trusted:"); n != tc.tries {
				t.Fatalf("%d older page tries, want %d (%v)", n, tc.tries, leg.callList())
			}
			if n := xtiCalls(leg, "conv:"+xtThird); n != 0 {
				t.Fatal("a conversation only on the older page was fetched")
			}
			if n := rec.completes(); n != 0 {
				t.Fatalf("backfill complete sent %d times", n)
			}
			if st := xtiLastStatus(t, rec); st.State != tc.state || st.Reason != tc.reason {
				t.Fatalf("status %+v, want %s %s", st, tc.state, tc.reason)
			}
		})
	}
}

// Fix 8: the import waiting out a rate limit has its own status source; a poll that works in
// the meantime does not show the account as connected.
func TestXLegacyImportOwnStatus(t *testing.T) {
	leg := xtImportLeg(t)
	orig := leg.conv
	var n atomic.Int32
	leg.conv = func(ctx context.Context, id string, q *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
		if n.Add(1) == 1 {
			return nil, xtiRateLimited(400 * time.Millisecond)
		}
		return orig(ctx, id, q)
	}
	b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, false)
	xtWait(t, "rate limited", func() bool { return rec.hasStatus(StateWaiting, "rate_limited") })
	c.onPoll(nil, &response.TwitterInboxData{}) // a poll gets through while the import waits
	if st := xtiLastStatus(t, rec); st.State != StateWaiting || st.Reason != "rate_limited" {
		t.Fatalf("status %+v after a poll: the import is still waiting", st)
	}
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })
	if st := xtiLastStatus(t, rec); st.State != StateConnected {
		t.Fatalf("status %+v after the import, want connected", st)
	}
}

// Fix 3: unclassified failures skip one chat; three in a row end the import (no complete).
// 279 and 141 don't count; a success resets the count.
func TestXLegacyImportBreaker(t *testing.T) {
	convs := []string{xtiConv(100), xtiConv(101), xtiConv(102), xtiConv(103), xtiConv(104), xtiConv(105)}
	for _, tc := range []struct {
		name     string
		errs     []error // per conversation, newest first; nil = a page
		calls    int     // conversations asked for
		complete int
	}{
		{"three in a row", []error{errXtNoNetwork, errXtNoNetwork, errXtNoNetwork, errXtNoNetwork, errXtNoNetwork, errXtNoNetwork}, 3, 0},
		{"279 and 141 don't count", []error{errXtNoNetwork, errXtNoNetwork, xtTwitterErrs(404, 279), xtTwitterErrs(403, 141), errXtNoNetwork, nil}, 5, 0},
		{"a page resets it", []error{errXtNoNetwork, errXtNoNetwork, nil, errXtNoNetwork, errXtNoNetwork, nil}, 6, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := xtiLeg(xtiInbox(convs...), func(id string) (*response.ConversationDMResponse, error) {
				if err := tc.errs[slices.Index(convs, id)]; err != nil {
					return nil, err
				}
				return xtPage(), nil
			})
			b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
			xtBegin(t, b, false)
			xtiRunEnds(t, c)
			want := []string{"initial"}
			for _, id := range convs[:tc.calls] {
				want = append(want, "conv:"+id+":50:")
			}
			if got := leg.callList(); !slices.Equal(got, want) {
				t.Fatalf("calls\n got %v\nwant %v", got, want)
			}
			if n := rec.completes(); n != tc.complete {
				t.Fatalf("backfill complete %d times, want %d", n, tc.complete)
			}
		})
	}
}

// Fix 4: an older inbox page that fails (unclassified) is tried once more after a pause.
func TestXLegacyOlderInboxRetry(t *testing.T) {
	noAnswer := fmt.Errorf("%w: %w: %w", twittermeow.ErrMaxRetriesReached, twittermeow.ErrRequestFailed, errXtNoNetwork)
	for _, tc := range []struct {
		name     string
		fails    int
		err      error
		third    int // conversation pages for the chat only on the older page
		complete int
	}{
		{"second try works", 1, errXtNoNetwork, 1, 1},
		{"no answer, then the second try works", 1, noAnswer, 1, 1},
		// X answered, twice, and it was no page: the import ends with what it has.
		{"both fail", 2, errXtNoNetwork, 0, 1},
		{"X answers an error twice", 2, xtTwitterErrs(500), 0, 1},
		// X never answered (offline, asleep): nothing says the inbox ends here. Not complete,
		// so the next start imports again.
		{"no answer twice", 2, noAnswer, 0, 0},
		{"an answer cut off twice", 2, fmt.Errorf("%w: %w", twittermeow.ErrResponseReadFailed, errXtNoNetwork), 0, 0},
		{"out of time twice", 2, fmt.Errorf("x: %w", context.DeadlineExceeded), 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := xtImportLeg(t)
			orig := leg.trusted
			var n atomic.Int32
			leg.trusted = func(maxID string) (*response.InboxTimelineResponse, error) {
				if int(n.Add(1)) <= tc.fails {
					return nil, tc.err
				}
				return orig(maxID)
			}
			b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
			xPace.olderRetry = 60 * time.Millisecond // 40-80 ms jittered
			xtBegin(t, b, false)
			xtiRunEnds(t, c)
			ts := xtiTimes(leg, "trusted:")
			if len(ts) != 2 {
				t.Fatalf("%d older page tries, want 2 (%v)", len(ts), leg.callList())
			}
			if d := ts[1].Sub(ts[0]); d < 39*time.Millisecond {
				t.Fatalf("second try %v after the first, want the pause", d)
			}
			if n := xtiCalls(leg, "conv:"+xtThird); n != tc.third {
				t.Fatalf("%d pages of the older page's chat, want %d", n, tc.third)
			}
			if n := rec.completes(); n != tc.complete {
				t.Fatalf("backfill complete %d times, want %d", n, tc.complete)
			}
		})
	}
}

// ─── older pages: the cap, a page that doesn't move back, dedupe ───────────

func TestXLegacyOlderPageCap(t *testing.T) {
	leg := xtImportLeg(t)
	var n atomic.Int32
	leg.trusted = func(string) (*response.InboxTimelineResponse, error) {
		k := int(n.Add(1))
		return &response.InboxTimelineResponse{InboxTimeline: &response.TwitterInboxData{
			Status: types.PaginationStatusHasMore, MinEntryID: xtID(50 - 10*k)}}, nil
	}
	b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xPace.olderPages = 2
	xtBegin(t, b, false)
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })
	want := []string{"trusted:" + xtID(50), "trusted:" + xtID(40)}
	var got []string
	for _, s := range leg.callList() {
		if strings.HasPrefix(s, "trusted:") {
			got = append(got, s)
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("older pages %v, want %v", got, want)
	}
}

// Fix 2: a page that did not move back ends the walk, but its chats still get their page.
func TestXLegacyOlderPageStuck(t *testing.T) {
	leg := xtImportLeg(t)
	leg.trusted = func(maxID string) (*response.InboxTimelineResponse, error) {
		return &response.InboxTimelineResponse{InboxTimeline: &response.TwitterInboxData{
			Status: types.PaginationStatusHasMore, MinEntryID: maxID, // the same page again
			Entries:       []types.RawTwitterEvent{xtEntry(t, xtID(96), xtThird, "900000000000000008", xtOldMs)},
			Conversations: map[string]*types.Conversation{xtThird: xtConvOf(xtThird, "1765000000050", "")},
		}}, nil
	}
	b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, false)
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })
	if n := xtiCalls(leg, "trusted:"); n != 1 {
		t.Fatalf("%d older pages: a page that did not move back must not be asked again", n)
	}
	if n := xtiCalls(leg, "conv:"+xtThird+":50:"); n != 1 {
		t.Fatalf("the stuck page's chat got %d pages, want 1", n)
	}
}

func TestXLegacyImportDedupe(t *testing.T) {
	leg := xtImportLeg(t)
	leg.trusted = func(string) (*response.InboxTimelineResponse, error) {
		return &response.InboxTimelineResponse{InboxTimeline: &response.TwitterInboxData{
			Status: types.PaginationStatusAtEnd, MinEntryID: xtID(10),
			Conversations: map[string]*types.Conversation{ // xtSecond was on the first page too
				xtSecond: xtConvOf(xtSecond, "1765000000100", ""),
				xtThird:  xtConvOf(xtThird, "1765000000050", ""),
			},
		}}, nil
	}
	b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, false)
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })
	if n := xtiCalls(leg, "conv:"+xtSecond); n != 1 {
		t.Fatalf("a chat on two inbox pages was fetched %d times", n)
	}
	if n := xtiCalls(leg, "conv:"+xtThird); n != 1 {
		t.Fatalf("the older page's own chat was fetched %d times", n)
	}
}

func TestXLegacyImportStop(t *testing.T) {
	leg := xtImportLeg(t)
	b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	orig := leg.conv
	leg.mu.Lock()
	leg.conv = func(ctx context.Context, id string, q *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
		if id == xtGroup {
			c.Stop() // Stop lands while this page is with X
		}
		return orig(ctx, id, q)
	}
	leg.mu.Unlock()
	xtBegin(t, b, false)
	xtiRunEnds(t, c)
	time.Sleep(20 * time.Millisecond)
	want := []string{"initial", "conv:" + xtOneToOne + ":50:", "conv:" + xtGroup + ":50:"}
	if got := leg.callList(); !slices.Equal(got, want) {
		t.Fatalf("calls after Stop\n got %v\nwant %v", got, want)
	}
	if slices.Contains(rec.msgIDs(), "x:"+xtID(98)) {
		t.Fatal("the page that came back after Stop was sent")
	}
	if n := rec.completes(); n != 0 {
		t.Fatalf("backfill complete sent %d times after Stop", n)
	}
}

// ─── the wait on X Chat (22:50 item A) ─────────────────────────────────────

func TestXLegacyWaitsForXChat(t *testing.T) {
	t.Run("hand-off", func(t *testing.T) {
		leg := xtImportLeg(t)
		b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		fx := xtiFake(c, nil, nil, true) // running, catch-up not in
		xtBegin(t, b, false)
		xtWait(t, "first inbox", func() bool { return len(leg.callList()) == 1 })
		time.Sleep(100 * time.Millisecond)
		if got := leg.callList(); !slices.Equal(got, []string{"initial"}) {
			t.Fatalf("calls before X Chat's catch-up: %v", got)
		}
		if len(rec.msgs()) != 0 || len(rec.contacts()) != 0 || len(rec.chatStates()) != 0 {
			t.Fatalf("fed before X Chat's catch-up: %d messages, %d contacts, %d chat states",
				len(rec.msgs()), len(rec.contacts()), len(rec.chatStates()))
		}
		if p := leg.pollList(); len(p) != 0 {
			t.Fatal("polling started before X Chat's catch-up")
		}

		fx.markOwned(xtThread) // X Chat learned the 1:1
		xtiCaught(fx)
		want := []string{
			"initial",
			"conv:" + xtGroup + ":50:",
			"conv:" + xtSecond + ":50:",
			"trusted:" + xtID(50),
			"conv:" + xtThird + ":50:",
		}
		xtWait(t, "the legacy import", func() bool { return len(leg.callList()) >= len(want) })
		if p := leg.pollList(); len(p) != 1 {
			t.Fatalf("polling %v after the catch-up", p)
		}
		time.Sleep(50 * time.Millisecond)
		if got := leg.callList(); !slices.Equal(got, want) {
			t.Fatalf("calls\n got %v\nwant %v", got, want)
		}
		ids := rec.msgIDs()
		for _, id := range []string{xtID(101), xtID(99)} {
			if slices.Contains(ids, "x:"+id) {
				t.Fatalf("legacy fed x:%s of a thread X Chat owns", id)
			}
		}
		if !slices.Contains(ids, "x:"+xtID(95)) {
			t.Fatalf("messages %v: the other chats were not imported", ids)
		}
		if n := rec.completes(); n != 0 {
			t.Fatal("backfill complete before X Chat's import ended")
		}
		xtiImported(fx, false)
		xtWait(t, "backfill complete", func() bool { return rec.completes() == 1 })
		xtiRunEnds(t, c)

		// A live poll of the owned thread is not fed either; X Chat-only (141) ends nothing twice.
		c.onPoll(xtiParse(t, xtEntry(t, xtID(200), xtOneToOne, xtOther, xtOldMs)), nil)
		if slices.Contains(rec.msgIDs(), "x:"+xtID(200)) {
			t.Fatal("a poll fed a thread X Chat owns")
		}
		c.onPoll(&types.PollingError{Error: xtTwitterErrs(403, 141), Gen: xGen}, nil)
		if n := rec.completes(); n != 1 {
			t.Fatalf("backfill complete %d times", n)
		}
	})
	t.Run("X Chat import cut short", func(t *testing.T) {
		leg := xtImportLeg(t)
		b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		fx := xtiFake(c, nil, nil, true)
		xtBegin(t, b, false)
		xtiCaught(fx)
		xtWait(t, "the legacy import", func() bool { return xtiCalls(leg, "conv:"+xtThird) == 1 })
		xtiImported(fx, true)
		xtiRunEnds(t, c)
		if n := rec.completes(); n != 0 {
			t.Fatalf("backfill complete sent %d times though X Chat's import was cut short", n)
		}
	})
	t.Run("keyless: no wait", func(t *testing.T) {
		leg := xtImportLeg(t)
		b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{keyless: true})
		xtiFake(c, xtiNoLib{}, xtiNoProc{}, false) // start must not run it without keys
		xtBegin(t, b, false)
		xtWait(t, "backfill complete", func() bool { return rec.completes() == 1 })
		if p := leg.pollList(); len(p) != 1 {
			t.Fatalf("polling %v", p)
		}
	})
}

// fetch_history on the legacy route waits for X Chat's catch-up too.
func TestXFetchHistoryWaitsForXChat(t *testing.T) {
	leg := &xtLeg{conv: func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
		return xtPage(), nil
	}}
	b, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
	fx := xtiFake(c, xtiNoLib{}, xtiNoProc{}, true) // running (with keys), catch-up not in
	p := historyParams{AccountID: xtSelf, ThreadID: xtThread}
	_, rerr := b.FetchHistory(context.Background(), p)
	if rerr == nil || rerr.Code != -32012 || xtReason(rerr) != "not_connected" {
		t.Fatalf("before the catch-up: %+v, want -32012 not_connected", rerr)
	}
	if n := len(leg.callList()); n != 0 {
		t.Fatalf("%d requests before the catch-up", n)
	}
	xtiCaught(fx)
	if _, rerr := b.FetchHistory(context.Background(), p); rerr != nil {
		t.Fatalf("after the catch-up: %s", rerr.Message)
	}
	if got := leg.callList(); !slices.Equal(got, []string{"conv:" + xtThread + ":20:"}) {
		t.Fatalf("calls %v", got)
	}
}

// ─── review fixes 5, 6, 7 and item B ───────────────────────────────────────

func TestXNoCookiesAfterStop(t *testing.T) {
	_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
	before := xtiCookieEvents(rec)
	stale := func() {
		c.mu.Lock()
		c.lastCookies = map[string]string{"stale": "1"}
		c.mu.Unlock()
	}
	stale()
	c.maybeCookieUpdate()
	if n := xtiCookieEvents(rec) - before; n != 1 {
		t.Fatalf("%d cookies_updated for changed cookies, want 1", n)
	}
	stale()
	c.Stop()
	c.maybeCookieUpdate()
	if n := xtiCookieEvents(rec) - before; n != 1 {
		t.Fatal("cookies_updated sent after Stop")
	}
}

func TestXFetchHistoryOneAtATime(t *testing.T) {
	var mu sync.Mutex
	in, peak := 0, 0
	leg := &xtLeg{conv: func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
		mu.Lock()
		in++
		peak = max(peak, in)
		mu.Unlock()
		time.Sleep(50 * time.Millisecond)
		mu.Lock()
		in--
		mu.Unlock()
		return xtPage(), nil
	}}
	_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
	var wg sync.WaitGroup
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, errs[i] = c.FetchHistory(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread})
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	if n := len(leg.callList()); n != 2 {
		t.Fatalf("%d requests, want 2", n)
	}
	if peak != 1 {
		t.Fatalf("%d fetch_history requests with X at once, want 1", peak)
	}
}

// Fix 7: an id-only profile (the library's fallback) does not blank the saved one.
func TestXIDOnlyProfileKept(t *testing.T) {
	t.Run("resume", func(t *testing.T) {
		now := time.Now()
		api := &xtAPI{prof: xtProf()}
		api.prof.ScreenName = ""
		xtSeams(t, api, &xtJB{})
		b := NewBridge(t.TempDir())
		old := &twittermeow.CachedSession{InitializedAt: now.Add(-72 * time.Hour), LastSaved: now.Add(-30 * time.Hour), CacheVersion: twittermeow.CurrentCacheVersion}
		state := map[string]any{"db": xtWriteStore(t, b.dataDir, old)}
		res, rerr := b.Resume(context.Background(), resumeParams{Channel: "x", AccountID: xtSelf, Cookies: xtCookies(), State: state, Keys: xtKeys()})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		if conn, err := b.current(xtSelf); err == nil {
			t.Cleanup(conn.(*xConn).Stop)
		}
		r := res.(map[string]any)
		if r["status"] != "resumed" || r["username"] != "saved" || r["display_name"] != "Saved Name" || api.loads != 1 {
			t.Fatalf("%v loads %d", r, api.loads)
		}
	})
	t.Run("first inbox", func(t *testing.T) {
		leg := xtImportLeg(t)
		b, c, _, api := xtLegacyConn(t, leg, xtLegOpts{})
		c.pageLoaded.Store(false) // this connect loads the messages page
		api.prof.ScreenName = ""
		xtBegin(t, b, true)
		xtWait(t, "polling", func() bool { return len(leg.pollList()) == 1 })
		if u := c.store.getProfile().Username; u != "saved" || api.loads != 1 {
			t.Fatalf("username %q after an id-only profile (loads %d)", u, api.loads)
		}
	})
}

// Item B: both transports' import requests pass one gate, never closer than the gap.
func TestXImportGate(t *testing.T) {
	_, c, _, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
	var wg sync.WaitGroup
	var aDone, bDone time.Time
	var aOK, bOK bool
	wg.Add(1)
	go func() {
		defer wg.Done()
		aOK = c.importGate(240 * time.Millisecond) // 160-320 ms
		aDone = time.Now()
	}()
	deadline := time.Now().Add(2 * time.Second)
	for c.importMu.TryLock() { // until the first importer is inside the gate
		c.importMu.Unlock()
		if time.Now().After(deadline) {
			t.Fatal("the import gate never held importMu")
		}
		time.Sleep(time.Millisecond)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		bOK = c.importGate(60 * time.Millisecond) // 40-80 ms, after the first one is through
		bDone = time.Now()
	}()
	wg.Wait()
	if !aOK || !bOK {
		t.Fatal("the gate said stopped")
	}
	if d := bDone.Sub(aDone); d < 30*time.Millisecond {
		t.Fatalf("the second importer went %v after the first, want at least its gap", d)
	}
	c.Stop()
	if c.importGate(time.Millisecond) {
		t.Fatal("the gate let a request through after Stop")
	}
}

// ─── feed: keyless undecryptable, history chat_state, trust, undescribed group

func TestXLegacyFeed(t *testing.T) {
	undecryptable := func() *types.Message {
		return &types.Message{ID: xtID(120), Time: xtOldMs, ConversationID: xtOneToOne, MessageData: types.MessageData{
			ID: xtID(120), Time: xtOldMs, SenderID: xtOther,
			Notice: &types.MessageNotice{Type: types.MessageNoticeUndecryptable}}}
	}
	t.Run("keyless undecryptable needs the passcode", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{keyless: true})
		if n := c.feed(undecryptable(), false, true); n != 0 {
			t.Fatalf("%d messages sent for one we can't open", n)
		}
		if !rec.hasStatus(StateNeedsUser, "xchat_passcode_needed") {
			t.Fatalf("statuses %+v", rec.statuses())
		}
	})
	t.Run("with keys it does not", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.feed(undecryptable(), false, true)
		if rec.hasStatus(StateNeedsUser, "xchat_passcode_needed") {
			t.Fatal("passcode asked for with keys")
		}
	})
	t.Run("history drops chat_state", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.keepInbox(xtInbox(t))
		rename := &types.ConversationNameUpdate{ID: xtID(121), Time: xtOldMs, ConversationID: xtGroup, ConversationName: "Renamed"}
		c.feed(rename, true, false)
		if cs := rec.chatStates(); len(cs) != 0 {
			t.Fatalf("an old rename from a history page was sent: %+v", cs)
		}
		c.feed(rename, false, false)
		if cs := rec.chatStates(); len(cs) != 1 || cs[0].ThreadID != xtGroup || cs[0].Name != "Renamed" {
			t.Fatalf("live rename %+v", cs)
		}
	})
	t.Run("a trust update clears pending", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		inbox := xtInbox(t)
		inbox.Conversations[xtOneToOne].Trusted = false // a message request
		c.keepInbox(inbox)
		c.feed(xtiParse(t, xtEntry(t, xtID(130), xtOneToOne, xtOther, xtOldMs)), true, false)
		c.feed(&types.TrustConversation{ID: xtID(131), Time: xtOldMs, ConversationID: xtOneToOne}, true, false)
		c.feed(xtiParse(t, xtEntry(t, xtID(132), xtOneToOne, xtOther, xtOldMs)), true, false)
		ms := rec.msgs()
		if len(ms) != 2 || ms[0].PlatformStatus != "pending" || ms[1].PlatformStatus != "" {
			t.Fatalf("messages %+v: pending before the trust update, not after", ms)
		}
	})
	t.Run("a group X never described is fed", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		const undescribed = "1700000000000000009"
		if !c.feeds(undescribed) {
			t.Fatal("a group with no inbox entry is not fed")
		}
		if n := c.feed(xtiParse(t, xtEntry(t, xtID(140), undescribed, xtOther, xtOldMs)), true, false); n != 1 {
			t.Fatalf("%d messages sent for a group X never described", n)
		}
		c.keepInbox(xtInbox(t))
		if c.feeds(xtHidden) {
			t.Fatal("a group we are not in is fed")
		}
		if !c.feeds(xtGroup) || !c.feeds(undescribed) {
			t.Fatal("a group we are in is not fed")
		}
		if ms := rec.msgs(); len(ms) != 1 || ms[0].ThreadID != undescribed {
			t.Fatalf("messages %+v", ms)
		}
	})
}

// ─── read state: how far the account has read each conversation on X ───────

// xtAfter: in order, every "m <id>" of ids comes before the last entry that is want.
func xtAfter(t *testing.T, order []string, want string, ids ...string) {
	t.Helper()
	last := -1
	for i := len(order) - 1; i >= 0; i-- {
		if order[i] == want {
			last = i
			break
		}
	}
	if last < 0 {
		t.Fatalf("no %q in %v", want, order)
	}
	for _, id := range ids {
		if i := slices.Index(order, "m x:"+id); i < 0 || i > last {
			t.Fatalf("message %s is not before %q: %v", id, want, order)
		}
	}
}

func TestXLegacyReadState(t *testing.T) {
	readThread := "r " + xtThread + " x:" + xtID(101) + " read_self"
	readGroup := "r " + xtGroup + " x:" + xtID(98) + " read_self"
	t.Run("the first import: each conversation's read goes after its messages", func(t *testing.T) {
		leg := xtImportLeg(t)
		leg.initial = func(context.Context) (*response.InboxInitialStateResponse, error) {
			d := xtInbox(t)
			d.Conversations[xtOneToOne].LastReadEventID = xtID(101)             // the conversation's own
			d.Conversations[xtGroup].Participants[0].LastReadEventID = xtID(98) // the account's entry
			d.Conversations[xtHidden].LastReadEventID = xtID(103)               // a group we are not in
			return &response.InboxInitialStateResponse{InboxInitialState: d}, nil
		}
		b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		xtBegin(t, b, false)
		xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })
		order := rec.readOrder()
		// The conversation pages come after the inbox page: the read goes again after each.
		xtAfter(t, order, readThread, xtID(101), xtID(99))
		xtAfter(t, order, readGroup, xtID(102), xtID(98))
		for _, r := range rec.receipts() {
			switch r.ThreadID {
			case xtThread:
				up := methods.ParseSnowflake(xtID(101))
				if r.From.Handle != xtSelf || r.ReadUpTo == nil || !r.ReadUpTo.Equal(up) || !r.At.Equal(up) {
					t.Fatalf("1:1 read %+v", r)
				}
			case xtGroup:
				if r.ReadUpTo == nil || !r.ReadUpTo.Equal(methods.ParseSnowflake(xtID(98))) {
					t.Fatalf("group read %+v", r)
				}
			default:
				t.Fatalf("a read for %s, which said none or is not ours: %v", r.ThreadID, order)
			}
		}
	})
	t.Run("kept: newest wins, a page that says less or nothing keeps it", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		read := func() string {
			c.mu.Lock()
			defer c.mu.Unlock()
			return c.convs[xtThread].Read
		}
		d := xtInbox(t)
		d.Conversations[xtOneToOne].LastReadEventID = xtID(101)
		c.keepInbox(d)
		older := xtInbox(t)
		older.Conversations[xtOneToOne].LastReadEventID = xtID(90)
		c.keepInbox(older)
		c.keepInbox(xtInbox(t))
		if got := read(); got != xtID(101) {
			t.Fatalf("kept %q, want %s", got, xtID(101))
		}
		// Read on X's app while connected (a poll's conversation_read): sent, and kept.
		c.feed(&types.ConversationRead{ID: xtID(150), Time: xtOldMs, ConversationID: xtOneToOne, LastReadEventID: xtID(149)}, false, true)
		if got := read(); got != xtID(149) {
			t.Fatalf("after our read on X: %q", got)
		}
		// The other person's read is theirs: sent as read, not kept.
		c.feed(&types.ConversationRead{ID: xtID(151), Time: xtOldMs, ConversationID: xtOneToOne, LastReadEventID: xtID(149), SenderID: xtOther}, false, true)
		if got := read(); got != xtID(149) {
			t.Fatalf("after their read: %q", got)
		}
		rs := rec.receipts()
		if len(rs) != 2 || rs[0].Type != "read_self" || rs[1].Type != "read" || rs[1].From.Handle != xtOther {
			t.Fatalf("receipts %+v", rs)
		}
		// A history page of the 1:1 that says no read: the kept one goes after it.
		c.deliver(xtPage(xtEntry(t, xtID(140), xtOneToOne, xtOther, xtOldMs)).ConversationTimeline, xtThread, "", true, false)
		if o := rec.readOrder(); o[len(o)-1] != "r "+xtThread+" x:"+xtID(149)+" read_self" || o[len(o)-2] != "m x:"+xtID(140) {
			t.Fatalf("order %v", o)
		}
	})
	t.Run("only the asked conversation; a live page alone sends none", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		d := xtInbox(t)
		d.Conversations[xtOneToOne].LastReadEventID = xtID(101)
		d.Conversations[xtGroup].LastReadEventID = xtID(102)
		c.keepInbox(d)
		page := &response.TwitterInboxData{Entries: []types.RawTwitterEvent{
			xtEntry(t, xtID(99), xtOneToOne, xtOther, xtOldMs), xtEntry(t, xtID(98), xtGroup, xtOther, xtOldMs)}}
		c.deliver(page, xtThread, "", true, false)
		if rs := rec.receipts(); len(rs) != 1 || rs[0].ThreadID != xtThread {
			t.Fatalf("receipts %+v", rs)
		}
		c.deliver(page, "", "", false, false) // live: no conversations on the page, no reads
		if rs := rec.receipts(); len(rs) != 1 {
			t.Fatalf("a live page without conversations sent reads: %+v", rs)
		}
	})
}
