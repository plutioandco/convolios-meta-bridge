package main

// Legacy transport tests: invented fixtures only, the fake below stands in for every X call.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

var errXtNoNetwork = errors.New("test: no network")

// xtLeg is the legacy transport fake. A nil func answers errXtNoNetwork.
type xtLeg struct {
	mu      sync.Mutex
	cl      *twittermeow.Client
	initial func(ctx context.Context) (*response.InboxInitialStateResponse, error)
	trusted func(maxID string) (*response.InboxTimelineResponse, error)
	conv    func(ctx context.Context, id string, q *payload.DMRequestQuery) (*response.ConversationDMResponse, error)
	send    func(ctx context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error)
	upload  func(ctx context.Context, q *payload.UploadMediaQuery, data []byte) (*response.FinalizedUploadMediaResponse, error)
	accept  func(ctx context.Context, id string) error
	del     func(ctx context.Context, v *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error)
	search  func(ctx context.Context, q payload.SearchQuery) (*response.SearchResponse, error)
	may     func(ctx context.Context, q payload.GetDMPermissionsQuery) (*response.GetDMPermissionsResponse, error)

	calls   []string
	times   []time.Time
	polls   []uint64
	stream  bool
	handler twittermeow.EventHandler
	cursor  func(context.Context)
}

func (f *xtLeg) record(s string) {
	f.mu.Lock()
	f.calls = append(f.calls, s)
	f.times = append(f.times, time.Now())
	f.mu.Unlock()
}

func (f *xtLeg) GetInitialInboxState(ctx context.Context, q *payload.DMRequestQuery) (*response.InboxInitialStateResponse, error) {
	s := "initial"
	if q.FilterLowQuality {
		s += "!lowq"
	}
	f.record(s)
	f.mu.Lock()
	fn := f.initial
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx)
}

func (f *xtLeg) GetTrustedInboxTimeline(_ context.Context, q *payload.DMRequestQuery) (*response.InboxTimelineResponse, error) {
	s := "trusted:" + q.MaxID
	if q.FilterLowQuality {
		s += "!lowq"
	}
	f.record(s)
	f.mu.Lock()
	fn := f.trusted
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(q.MaxID)
}

func (f *xtLeg) FetchConversationContext(ctx context.Context, id string, q *payload.DMRequestQuery, ci payload.ContextInfo) (*response.ConversationDMResponse, error) {
	s := fmt.Sprintf("conv:%s:%d:%s", id, q.Count, q.MaxID)
	if ci != payload.CONTEXT_FETCH_DM_CONVERSATION_HISTORY {
		s += "!ctx"
	}
	f.record(s)
	f.mu.Lock()
	fn := f.conv
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, id, q)
}

func (f *xtLeg) SetEventHandler(h twittermeow.EventHandler, sh twittermeow.StreamEventHandler, onCursor func(context.Context)) {
	f.mu.Lock()
	f.handler, f.stream, f.cursor = h, sh != nil, onCursor
	f.mu.Unlock()
}

func (f *xtLeg) StartPolling(_ context.Context, gen uint64) {
	f.mu.Lock()
	f.polls = append(f.polls, gen)
	f.mu.Unlock()
}

func (f *xtLeg) GetSession() *twittermeow.CachedSession {
	if f.cl == nil {
		return nil
	}
	return f.cl.GetSession()
}

func (f *xtLeg) SendDirectMessage(ctx context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
	f.record("send:" + pl.ConversationID)
	f.mu.Lock()
	fn := f.send
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, pl)
}

func (f *xtLeg) UploadMedia(ctx context.Context, q *payload.UploadMediaQuery, data []byte) (*response.FinalizedUploadMediaResponse, error) {
	f.record("upload:" + string(q.MediaCategory))
	f.mu.Lock()
	fn := f.upload
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, q, data)
}

func (f *xtLeg) AcceptConversation(ctx context.Context, id string) error {
	f.record("accept:" + id)
	f.mu.Lock()
	fn := f.accept
	f.mu.Unlock()
	if fn == nil {
		return errXtNoNetwork
	}
	return fn(ctx, id)
}

func (f *xtLeg) DeleteMessageForMe(ctx context.Context, v *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
	f.record("delete:" + v.MessageID)
	f.mu.Lock()
	fn := f.del
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, v)
}

func (f *xtLeg) Search(ctx context.Context, q payload.SearchQuery) (*response.SearchResponse, error) {
	f.record("search:" + q.Query + ":" + string(q.ResultType))
	f.mu.Lock()
	fn := f.search
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, q)
}

func (f *xtLeg) GetDMPermissions(ctx context.Context, q payload.GetDMPermissionsQuery) (*response.GetDMPermissionsResponse, error) {
	f.record("may:" + q.RecipientIDs)
	f.mu.Lock()
	fn := f.may
	f.mu.Unlock()
	if fn == nil {
		return nil, errXtNoNetwork
	}
	return fn(ctx, q)
}

func (f *xtLeg) callList() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.calls)
}

func (f *xtLeg) pollList() []uint64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.polls)
}

// ─── what the bridge sent ──────────────────────────────────────────────────

type xtEvt struct {
	typ     string
	payload any
}

type xtRec struct {
	mu   sync.Mutex
	evts []xtEvt
}

func (r *xtRec) notify(method string, params any) {
	if method != "event" {
		return
	}
	m, _ := params.(map[string]any)
	typ, _ := m["type"].(string)
	r.mu.Lock()
	r.evts = append(r.evts, xtEvt{typ, m["payload"]})
	r.mu.Unlock()
}

func (r *xtRec) all() []xtEvt {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.evts)
}

func (r *xtRec) msgs() []Message {
	var out []Message
	for _, e := range r.all() {
		if m, ok := e.payload.(Message); ok && e.typ == EvMessage {
			out = append(out, m)
		}
	}
	return out
}

func (r *xtRec) msgIDs() []string {
	var out []string
	for _, m := range r.msgs() {
		out = append(out, m.ExternalID)
	}
	return out
}

func (r *xtRec) statuses() []AccountStatus {
	var out []AccountStatus
	for _, e := range r.all() {
		if s, ok := e.payload.(AccountStatus); ok && e.typ == EvAccountStatus {
			out = append(out, s)
		}
	}
	return out
}

func (r *xtRec) hasStatus(state, reason string) bool {
	for _, s := range r.statuses() {
		if s.State == state && s.Reason == reason {
			return true
		}
	}
	return false
}

// xStates is every sync_progress state.x map, in order.
func (r *xtRec) xStates() []map[string]any {
	var out []map[string]any
	for _, e := range r.all() {
		p, _ := e.payload.(map[string]any)
		if e.typ != EvSyncProgress || p == nil {
			continue
		}
		st, _ := p["state"].(map[string]any)
		if x, ok := st["x"].(map[string]any); ok { // state.db alone is the store file's name
			out = append(out, x)
		}
	}
	return out
}

func (r *xtRec) completes() int {
	n := 0
	for _, e := range r.all() {
		if p, ok := e.payload.(map[string]any); ok && e.typ == EvSyncProgress && p["backfill"] == "complete" {
			n++
		}
	}
	return n
}

func (r *xtRec) contacts() []ContactInfo {
	var out []ContactInfo
	for _, e := range r.all() {
		if c, ok := e.payload.(ContactInfo); ok && e.typ == EvContact {
			out = append(out, c)
		}
	}
	return out
}

func (r *xtRec) chatStates() []ChatState {
	var out []ChatState
	for _, e := range r.all() {
		if c, ok := e.payload.(ChatState); ok && e.typ == EvChatState {
			out = append(out, c)
		}
	}
	return out
}

func (r *xtRec) receipts() []Receipt {
	var out []Receipt
	for _, e := range r.all() {
		if c, ok := e.payload.(*Receipt); ok && e.typ == EvReceipt {
			out = append(out, *c)
		}
	}
	return out
}

// readOrder is every message ("m <id>") and receipt ("r <thread> <id> <type>") sent, in order.
func (r *xtRec) readOrder() []string {
	var out []string
	for _, e := range r.all() {
		switch p := e.payload.(type) {
		case Message:
			out = append(out, "m "+p.ExternalID)
		case *Receipt:
			out = append(out, "r "+p.ThreadID+" "+strings.Join(p.ExternalIDs, ",")+" "+p.Type)
		}
	}
	return out
}

// ─── setup ─────────────────────────────────────────────────────────────────

// xtFastPace makes every legacy gap a few milliseconds for one test.
func xtFastPace(t *testing.T) {
	old := xPace
	xPace.convGap, xPace.pageGap = 2*time.Millisecond, 2*time.Millisecond
	xPace.retry, xPace.retryMax = 5*time.Millisecond, 20*time.Millisecond
	xPace.restrictedWait = 20 * time.Millisecond
	xPace.historyBudget = 2 * time.Second
	t.Cleanup(func() { xPace = old })
}

type xtLegOpts struct {
	state     map[string]any
	keyless   bool
	noSession bool // nothing saved: resume loads the messages page (api)
	loadErr   error
}

// xtLegacyConn resumes an X account on a bridge whose legacy transport is leg. The saved
// session is fresh, so resume makes no request; its polling cursor is CUR-SAVED.
func xtLegacyConn(t *testing.T, leg *xtLeg, o xtLegOpts) (*Bridge, *xConn, *xtRec, *xtAPI) {
	t.Helper()
	xtFastPace(t)
	api := &xtAPI{prof: xtProf(), loadErr: o.loadErr}
	xtSeams(t, api, &xtJB{})
	newXLegacy = func(cl *twittermeow.Client) xLegacy { leg.cl = cl; return leg }
	b := NewBridge(t.TempDir())
	rec := &xtRec{}
	b.SetNotifier(rec.notify)
	state := map[string]any{}
	for k, v := range o.state {
		state[k] = v
	}
	if !o.noSession {
		now := time.Now()
		sess := &twittermeow.CachedSession{InitializedAt: now.Add(-time.Hour), LastSaved: now.Add(-time.Hour),
			CacheVersion: twittermeow.CurrentCacheVersion, PollingCursor: "CUR-SAVED"}
		state["db"] = xtWriteStore(t, b.dataDir, sess)
	}
	keys := xtKeys()
	if o.keyless {
		keys = nil
	}
	res, rerr := b.Resume(context.Background(), resumeParams{Channel: "x", AccountID: xtSelf, Cookies: xtCookies(), State: state, Keys: keys})
	if rerr != nil {
		t.Fatal(rerr.Message)
	}
	if st, _ := res.(map[string]any)["status"].(string); st != "resumed" {
		t.Fatalf("resume status %q", st)
	}
	conn, err := b.current(xtSelf)
	if err != nil {
		t.Fatal(err)
	}
	c := conn.(*xConn)
	c.sg.mu.Lock()
	c.sg.reads = newBucket(1000, time.Millisecond)
	c.sg.mu.Unlock()
	t.Cleanup(func() {
		c.Stop()
		if c.runDone == nil {
			return
		}
		select { // Stop doesn't wait; the test's pace is restored only once the goroutine is gone
		case <-c.runDone:
		case <-time.After(5 * time.Second):
			t.Error("legacy goroutine still running 5 s after Stop")
		}
	})
	return b, c, rec, api
}

func xtBegin(t *testing.T, b *Bridge, backfilled bool) {
	t.Helper()
	if _, rerr := b.BeginEvents(context.Background(), beginEventsParams{AccountID: xtSelf, Backfilled: backfilled}); rerr != nil {
		t.Fatal(rerr.Message)
	}
}

func xtWait(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// ─── fixtures ──────────────────────────────────────────────────────────────

const (
	xtOldMs    = "1765000000000"                         // Dec 2025: history
	xtOneToOne = xtSelf + "-" + xtOther                  // X's id for the 1:1 (unsorted)
	xtThread   = xtOther + "-" + xtSelf                  // ours for it
	xtSecond   = "900000000000000007-" + xtSelf          // a second 1:1
	xtThird    = "900000000000000008-" + xtSelf          // a third, only on the older inbox page
	xtHidden   = "1700000000000000004"                   // a group we are not in
	xtStranger = "900000000000000002-900000000000000007" // a 1:1 between two others
)

// xtID is an invented entry id; higher n is newer.
func xtID(n int) string { return fmt.Sprintf("1800000000000000%03d", n) }

func xtEntry(t *testing.T, id, conv, sender, ms string) types.RawTwitterEvent {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"message": map[string]any{
		"id": id, "time": ms, "conversation_id": conv,
		"message_data": map[string]any{"id": id, "time": ms, "sender_id": sender, "text": "invented"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return types.RawTwitterEvent(raw)
}

func xtConvOf(id, sort, name string, members ...string) *types.Conversation {
	cv := &types.Conversation{ConversationID: id, SortTimestamp: sort, Name: name, Trusted: true}
	for _, m := range members {
		cv.Participants = append(cv.Participants, types.Participant{UserID: m})
	}
	return cv
}

func xtUsers() map[string]*types.User {
	return map[string]*types.User{
		xtOther: {IDStr: xtOther, Name: "Invented Other", ScreenName: "invented_other"},
		xtSelf:  {IDStr: xtSelf, Name: "Invented Person", ScreenName: "invented"},
	}
}

func xtInbox(t *testing.T) *response.TwitterInboxData {
	return &response.TwitterInboxData{
		Cursor: "CUR-INBOX",
		InboxTimelines: response.InboxTimelines{Trusted: response.Trusted{
			Status: types.PaginationStatusHasMore, MinEntryID: xtID(50)}},
		Entries: []types.RawTwitterEvent{
			xtEntry(t, xtID(101), xtOneToOne, xtOther, xtOldMs),
			xtEntry(t, xtID(102), xtGroup, xtOther, xtOldMs),
			xtEntry(t, xtID(103), xtHidden, xtOther, xtOldMs),
		},
		Users: xtUsers(),
		Conversations: map[string]*types.Conversation{
			xtOneToOne: xtConvOf(xtOneToOne, "1765000000300", ""),
			xtGroup:    xtConvOf(xtGroup, "1765000000200", "Invented Group", xtSelf, xtOther),
			xtSecond:   xtConvOf(xtSecond, "1765000000100", ""),
			xtHidden:   xtConvOf(xtHidden, "1765000000400", "Hidden Group", xtOther),
		},
	}
}

func xtPage(entries ...types.RawTwitterEvent) *response.ConversationDMResponse {
	return &response.ConversationDMResponse{ConversationTimeline: &response.TwitterInboxData{
		Status: types.PaginationStatusAtEnd, Entries: entries}}
}

// xtImportLeg answers the whole first import.
func xtImportLeg(t *testing.T) *xtLeg {
	pages := map[string]*response.ConversationDMResponse{
		xtOneToOne: xtPage(xtEntry(t, xtID(101), xtOneToOne, xtOther, xtOldMs), xtEntry(t, xtID(99), xtOneToOne, xtOther, xtOldMs)),
		xtGroup:    xtPage(xtEntry(t, xtID(102), xtGroup, xtOther, xtOldMs), xtEntry(t, xtID(98), xtGroup, xtOther, xtOldMs)),
		xtSecond:   xtPage(xtEntry(t, xtID(97), xtSecond, "900000000000000007", xtOldMs)),
		xtThird: xtPage(xtEntry(t, xtID(96), xtThird, "900000000000000008", xtOldMs),
			xtEntry(t, xtID(95), xtThird, xtSelf, xtOldMs)),
	}
	return &xtLeg{
		initial: func(context.Context) (*response.InboxInitialStateResponse, error) {
			return &response.InboxInitialStateResponse{InboxInitialState: xtInbox(t)}, nil
		},
		trusted: func(maxID string) (*response.InboxTimelineResponse, error) {
			return &response.InboxTimelineResponse{InboxTimeline: &response.TwitterInboxData{
				Status: types.PaginationStatusAtEnd, MinEntryID: xtID(10),
				Entries:       []types.RawTwitterEvent{xtEntry(t, xtID(96), xtThird, "900000000000000008", xtOldMs)},
				Conversations: map[string]*types.Conversation{xtThird: xtConvOf(xtThird, "1765000000050", "")},
			}}, nil
		},
		conv: func(_ context.Context, id string, _ *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			if p := pages[id]; p != nil {
				return p, nil
			}
			return nil, errXtNoNetwork
		},
	}
}

// ─── first import, reconnect, cursor ───────────────────────────────────────

func TestXLegacyFirstImport(t *testing.T) {
	leg := xtImportLeg(t)
	b, c, rec, api := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, false)
	xtWait(t, "backfill complete", func() bool { return rec.completes() > 0 })

	want := []string{
		"initial",
		"conv:" + xtOneToOne + ":50:",
		"conv:" + xtGroup + ":50:",
		"conv:" + xtSecond + ":50:",
		"trusted:" + xtID(50),
		"conv:" + xtThird + ":50:",
	}
	if got := leg.callList(); !slices.Equal(got, want) {
		t.Fatalf("calls\n got %v\nwant %v", got, want)
	}
	if got := leg.pollList(); !slices.Equal(got, []uint64{xGen}) {
		t.Fatalf("StartPolling %v, want once with gen %d", got, xGen)
	}
	leg.mu.Lock()
	stream := leg.stream
	leg.mu.Unlock()
	if stream {
		t.Fatal("a stream handler was set: the StreamClient must never start")
	}
	if api.loads != 0 {
		t.Fatalf("messages page loaded %d times with a fresh saved session", api.loads)
	}

	wantIDs := []string{"x:" + xtID(101), "x:" + xtID(102), "x:" + xtID(99), "x:" + xtID(98), "x:" + xtID(97), "x:" + xtID(96), "x:" + xtID(95)}
	if got := rec.msgIDs(); !slices.Equal(got, wantIDs) {
		t.Fatalf("messages\n got %v\nwant %v", got, wantIDs)
	}
	for _, m := range rec.msgs() {
		if !m.History {
			t.Fatalf("%s not history", m.ExternalID)
		}
		if m.ThreadID == xtHidden {
			t.Fatal("a group we are not in was fed")
		}
		wantDir := "inbound"
		if m.ExternalID == "x:"+xtID(95) {
			wantDir = "outbound"
		}
		if m.Direction != wantDir {
			t.Fatalf("%s direction %q", m.ExternalID, m.Direction)
		}
	}
	if m := rec.msgs()[0]; m.ThreadID != xtThread || m.ThreadKind != "dm" || m.OtherParty == nil || m.OtherParty.Handle != xtOther {
		t.Fatalf("1:1 message %+v", m)
	}
	if cs := rec.contacts(); len(cs) != 1 || cs[0].Handle != xtOther || cs[0].Username != "invented_other" {
		t.Fatalf("contacts %+v", cs)
	}
	if cs := rec.chatStates(); len(cs) != 1 || cs[0].ThreadID != xtGroup || cs[0].Name != "Invented Group" {
		t.Fatalf("chat states %+v", cs)
	}
	xs := rec.xStates()
	if len(xs) != 1 || len(xs[0]) != 1 || xs[0]["polling_cursor"] != "CUR-SAVED" {
		t.Fatalf("state.x %v", xs)
	}
	if n := rec.completes(); n != 1 {
		t.Fatalf("backfill complete %d times", n)
	}
	if !rec.hasStatus(StateConnected, "") {
		t.Fatal("never connected")
	}
	if !c.backfilled.Load() {
		t.Fatal("not marked backfilled")
	}
}

func TestXLegacyBackfilledReconnect(t *testing.T) {
	leg := xtImportLeg(t)
	b, _, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, true)
	// Polling starts first, then the first page's entries go out.
	xtWait(t, "first page", func() bool { return len(leg.pollList()) == 1 && len(rec.msgs()) >= 2 })
	time.Sleep(30 * time.Millisecond) // anything more would have started by now
	if got := leg.callList(); !slices.Equal(got, []string{"initial"}) {
		t.Fatalf("calls %v, want only the first inbox page", got)
	}
	if rec.completes() != 0 {
		t.Fatal("backfill complete sent again on a reconnect")
	}
	// The first page's entries still go out once (old ones as history), the hidden group's never.
	if got := rec.msgIDs(); !slices.Equal(got, []string{"x:" + xtID(101), "x:" + xtID(102)}) {
		t.Fatalf("messages %v", got)
	}
}

func TestXLegacyCursorKeptInStore(t *testing.T) {
	leg := xtImportLeg(t)
	b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{state: map[string]any{
		"x": map[string]any{"polling_cursor": "CUR-STATE", "other": "keep"}}})
	if got := c.client.GetSession().PollingCursor; got != "CUR-STATE" {
		t.Fatalf("session cursor %q, want the server's state over the saved one", got)
	}
	xtBegin(t, b, true)
	xtWait(t, "polling", func() bool { return len(leg.pollList()) == 1 })
	if xs := rec.xStates(); len(xs) != 0 {
		t.Fatalf("state.x re-sent with nothing changed: %v", xs)
	}

	// The library moved the cursor: the whole x map goes out, other keys kept.
	leg.GetSession().PollingCursor = "CUR-NEW"
	leg.mu.Lock()
	onCursor := leg.cursor
	leg.mu.Unlock()
	if onCursor == nil {
		t.Fatal("no cursor callback given to the library")
	}
	onCursor(context.Background())
	xs := rec.xStates()
	if len(xs) != 1 || xs[0]["polling_cursor"] != "CUR-NEW" || xs[0]["other"] != "keep" {
		t.Fatalf("state.x %v", xs)
	}

	data, _, err := c.ExportStore(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var f xStoreFile
	if err := json.Unmarshal(data, &f); err != nil {
		t.Fatal(err)
	}
	if f.Session == nil || f.Session.PollingCursor != "CUR-NEW" {
		t.Fatalf("exported session %+v", f.Session)
	}
}

func TestXLegacyRestrictedResumeLifts(t *testing.T) {
	leg := xtImportLeg(t)
	b, c, rec, api := xtLegacyConn(t, leg, xtLegOpts{noSession: true, loadErr: xtTwitterErrs(403, 326)})
	if api.loads != 1 {
		t.Fatalf("resume loads %d", api.loads)
	}
	api.loadErr = nil // the lock ends
	xtBegin(t, b, true)
	xtWait(t, "connected", func() bool { return rec.hasStatus(StateConnected, "") })
	st := rec.statuses()
	if st[0].State != StateRestricted || st[0].Reason != "x_locked" {
		t.Fatalf("first status %+v, want restricted x_locked", st[0])
	}
	if api.loads != 2 {
		t.Fatalf("messages page loads %d, want 2 (resume, then the retry)", api.loads)
	}
	if held := xtHeld(c); held != 0 {
		t.Fatalf("sends still held (%v) after connecting", held)
	}
	// The fresh session had no cursor: the inbox's is kept.
	xtWait(t, "cursor", func() bool {
		xs := rec.xStates()
		return len(xs) > 0 && xs[len(xs)-1]["polling_cursor"] == "CUR-INBOX"
	})
}

// ─── polling ───────────────────────────────────────────────────────────────

func TestXLegacyPollErrors(t *testing.T) {
	pe := func(err error) *types.PollingError { return &types.PollingError{Error: err, Gen: xGen} }

	t.Run("32 is terminal", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.onPoll(pe(xtTwitterErrs(401, 32)), nil)
		c.onPoll(pe(nil), nil)
		st := rec.statuses()
		if len(st) != 1 || st[0].State != StateNeedsUser || st[0].Reason != "token_invalidated" {
			t.Fatalf("statuses %+v", st)
		}
	})
	t.Run("141 keyless needs the passcode", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{keyless: true})
		c.onPoll(pe(xtTwitterErrs(403, 141)), nil)
		if !c.legacyOff.Load() || !rec.hasStatus(StateNeedsUser, "xchat_passcode_needed") {
			t.Fatalf("legacyOff %v statuses %+v", c.legacyOff.Load(), rec.statuses())
		}
	})
	t.Run("141 with keys is silent", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.onPoll(pe(xtTwitterErrs(403, 141)), nil)
		if !c.legacyOff.Load() || len(rec.statuses()) != 0 {
			t.Fatalf("legacyOff %v statuses %+v", c.legacyOff.Load(), rec.statuses())
		}
	})
	t.Run("88 waits", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.onPoll(pe(xtTwitterErrs(429, 88)), nil)
		st := rec.statuses()
		if len(st) != 1 || st[0].State != StateWaiting || st[0].Reason != "rate_limited" || st[0].Until == nil {
			t.Fatalf("statuses %+v", st)
		}
	})
	t.Run("326 restricts then lifts", func(t *testing.T) {
		_, c, rec, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		c.onPoll(pe(xtTwitterErrs(403, 326)), nil)
		// X names no end for a lock: sends are held while it lasts and nothing is saved, so a
		// later sign-in does not start restricted (bridge.go emitStatus).
		var lim *limitError
		if err := c.sg.CheckAction(); xtHeld(c) != time.Hour || !errors.As(err, &lim) || !errors.Is(err, ErrAccountRestricted) || !rec.hasStatus(StateRestricted, "x_locked") {
			t.Fatalf("held %v, an action answers %v, statuses %+v", xtHeld(c), err, rec.statuses())
		}
		c.sg.mu.Lock()
		saved := c.sg.restrictedUntil
		c.sg.mu.Unlock()
		if !saved.IsZero() {
			t.Fatalf("an end was made up for the lock: %v", saved)
		}
		c.onPoll(pe(nil), nil)
		if err := c.sg.CheckAction(); xtHeld(c) != 0 || err != nil || !rec.hasStatus(StateConnected, "") {
			t.Fatalf("after X answers again: held %v, an action answers %v, statuses %+v", xtHeld(c), err, rec.statuses())
		}
	})
	t.Run("130 resets the cursor once per failing run", func(t *testing.T) {
		leg := &xtLeg{initial: func(context.Context) (*response.InboxInitialStateResponse, error) {
			return &response.InboxInitialStateResponse{InboxInitialState: &response.TwitterInboxData{Cursor: "CUR-RESET"}}, nil
		}}
		_, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		c.onPoll(pe(xtTwitterErrs(400, 130)), nil)
		if got := leg.callList(); !slices.Equal(got, []string{"initial"}) {
			t.Fatalf("calls %v", got)
		}
		if got := leg.GetSession().PollingCursor; got != "CUR-RESET" {
			t.Fatalf("cursor %q", got)
		}
		if xs := rec.xStates(); len(xs) == 0 || xs[len(xs)-1]["polling_cursor"] != "CUR-RESET" {
			t.Fatalf("state.x %v", xs)
		}
		c.onPoll(pe(xtTwitterErrs(400, 130)), nil)
		if n := len(leg.callList()); n != 1 {
			t.Fatalf("reset again in the same failing run (%d calls)", n)
		}
		c.onPoll(pe(nil), nil)
		c.onPoll(pe(xtTwitterErrs(400, 130)), nil)
		if n := len(leg.callList()); n != 2 {
			t.Fatalf("no reset after polling recovered (%d calls)", n)
		}
	})
}

func TestXLegacyLivePoll(t *testing.T) {
	leg := xtImportLeg(t)
	b, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, true)
	xtWait(t, "first page", func() bool { return len(leg.pollList()) == 1 && len(rec.msgs()) >= 2 })
	leg.mu.Lock()
	h := leg.handler
	leg.mu.Unlock()
	if h == nil {
		t.Fatal("no event handler given to the library")
	}
	before := len(rec.msgs())
	now := strconv.FormatInt(time.Now().UnixMilli(), 10)
	parse := func(raw types.RawTwitterEvent) types.TwitterEvent {
		evt, _, err := raw.Parse()
		if err != nil {
			t.Fatal(err)
		}
		return evt
	}
	c.mu.Lock()
	c.chatOwns = func(thread string) bool { return thread == xtSecond }
	c.mu.Unlock()

	live := parse(xtEntry(t, xtID(200), xtOneToOne, xtOther, now))
	h(nil, &response.TwitterInboxData{Users: xtUsers()})
	h(live, nil)
	h(live, nil) // the same entry again: never twice
	h(parse(xtEntry(t, xtID(201), xtHidden, xtOther, now)), nil)
	h(parse(xtEntry(t, xtID(202), xtSecond, "900000000000000007", now)), nil)

	got := rec.msgs()[before:]
	if len(got) != 1 || got[0].ExternalID != "x:"+xtID(200) || got[0].History {
		t.Fatalf("live messages %+v", got)
	}
}

// ─── fetch_history ─────────────────────────────────────────────────────────

func TestXHistoryBound(t *testing.T) {
	ms := int64(1765000000000)
	snow := strconv.FormatInt((ms-methods.TwitterEpoch)<<22, 10)
	for _, tc := range []struct {
		p       historyParams
		want    string
		wantErr bool
	}{
		{historyParams{Cursor: xtID(90), BeforeID: "x:" + xtID(1)}, xtID(90), false},
		{historyParams{Cursor: "abc"}, "", true},
		{historyParams{BeforeID: "x:" + xtID(95)}, xtID(95), false},
		{historyParams{BeforeID: "x:abc"}, "", true},
		{historyParams{BeforeUnixMs: ms}, snow, false},
		{historyParams{}, "", false},
	} {
		got, err := xHistoryBound(tc.p)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Fatalf("%+v: got %q %v", tc.p, got, err)
		}
	}
	if got := methods.ParseSnowflake(snow).UnixMilli(); got != ms {
		t.Fatalf("before_ms snowflake reads back as %d", got)
	}
}

func TestXFetchHistory(t *testing.T) {
	ctx := context.Background()
	hist := func(c *xConn, p historyParams) (*HistoryResult, error) {
		p.AccountID = xtSelf
		return c.FetchHistory(ctx, p)
	}
	pageOf := func(status types.PaginationStatus, minID string, entries ...types.RawTwitterEvent) func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
		return func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			return &response.ConversationDMResponse{ConversationTimeline: &response.TwitterInboxData{
				Status: status, MinEntryID: minID, Entries: entries}}, nil
		}
	}

	t.Run("count default and cap", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusAtEnd, "")}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		for _, n := range []int{0, 500} {
			if _, err := hist(c, historyParams{ThreadID: xtThread, Count: n}); err != nil {
				t.Fatal(err)
			}
		}
		want := []string{"conv:" + xtThread + ":20:", "conv:" + xtThread + ":50:"}
		if got := leg.callList(); !slices.Equal(got, want) {
			t.Fatalf("calls %v want %v", got, want)
		}
	})
	t.Run("one older page", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusHasMore, xtID(90),
			xtEntry(t, xtID(95), xtOneToOne, xtOther, xtOldMs),
			xtEntry(t, xtID(92), xtOneToOne, xtSelf, xtOldMs),
			xtEntry(t, xtID(120), xtOneToOne, xtOther, xtOldMs))}
		_, c, rec, _ := xtLegacyConn(t, leg, xtLegOpts{})
		res, err := hist(c, historyParams{ThreadID: xtThread, Cursor: xtID(100), Count: 10})
		if err != nil {
			t.Fatal(err)
		}
		if res.Count != 2 || !res.HasMore || res.Cursor != xtID(90) {
			t.Fatalf("result %+v", res)
		}
		if got := rec.msgIDs(); !slices.Equal(got, []string{"x:" + xtID(92), "x:" + xtID(95)}) {
			t.Fatalf("messages %v", got)
		}
		for _, m := range rec.msgs() {
			if !m.History {
				t.Fatalf("%s not history", m.ExternalID)
			}
		}
		if got := leg.callList(); !slices.Equal(got, []string{"conv:" + xtThread + ":10:" + xtID(100)}) {
			t.Fatalf("calls %v", got)
		}
	})
	t.Run("a page that does not move back ends it", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusHasMore, xtID(100))}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		res, err := hist(c, historyParams{ThreadID: xtThread, Cursor: xtID(100)})
		if err != nil || res.HasMore || res.Cursor != "" {
			t.Fatalf("result %+v %v", res, err)
		}
	})
	t.Run("at end", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusAtEnd, xtID(90))}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		res, err := hist(c, historyParams{ThreadID: xtThread})
		if err != nil || res.HasMore || res.Cursor != "" {
			t.Fatalf("result %+v %v", res, err)
		}
	})
	t.Run("279 is the start", func(t *testing.T) {
		leg := &xtLeg{conv: func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			return nil, xtTwitterErrs(404, 279)
		}}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		res, err := hist(c, historyParams{ThreadID: xtThread})
		if err != nil || res.Count != 0 || res.HasMore {
			t.Fatalf("result %+v %v", res, err)
		}
	})
	t.Run("88 is provider_rate_limited", func(t *testing.T) {
		leg := &xtLeg{conv: func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			return nil, xtTwitterErrs(429, 88)
		}}
		b, _, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		_, rerr := b.FetchHistory(ctx, historyParams{AccountID: xtSelf, ThreadID: xtThread})
		if rerr == nil || rerr.Code != -32010 || xtReason(rerr) != "provider_rate_limited" {
			t.Fatalf("error %+v", rerr)
		}
	})
	t.Run("encrypted thread without keys", func(t *testing.T) {
		leg := &xtLeg{}
		b, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{keyless: true})
		c.mu.Lock()
		c.chatOwns = func(thread string) bool { return thread == xtThread }
		c.mu.Unlock()
		_, rerr := b.FetchHistory(ctx, historyParams{AccountID: xtSelf, ThreadID: xtThread})
		if rerr == nil || rerr.Code != -32012 || xtReason(rerr) != "x_encrypted_needs_passcode" {
			t.Fatalf("error %+v", rerr)
		}
		if n := len(leg.callList()); n != 0 {
			t.Fatalf("%d legacy calls for an encrypted thread", n)
		}
	})
	t.Run("encrypted thread with keys never goes legacy", func(t *testing.T) {
		leg := &xtLeg{}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		c.mu.Lock()
		c.chatOwns = func(thread string) bool { return thread == xtThread }
		c.mu.Unlock()
		if _, err := hist(c, historyParams{ThreadID: xtThread}); err == nil {
			t.Fatal("no error")
		}
		if n := len(leg.callList()); n != 0 {
			t.Fatalf("%d legacy calls for an encrypted thread", n)
		}
	})
	t.Run("not ours and not a thread", func(t *testing.T) {
		leg := &xtLeg{}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		res, err := hist(c, historyParams{ThreadID: xtStranger})
		if err != nil || res.Count != 0 || res.HasMore {
			t.Fatalf("stranger: %+v %v", res, err)
		}
		if _, err := hist(c, historyParams{ThreadID: "abc"}); err == nil {
			t.Fatal("invalid thread accepted")
		}
		if n := len(leg.callList()); n != 0 {
			t.Fatalf("%d calls", n)
		}
	})
	t.Run("returns when the context ends", func(t *testing.T) {
		release := make(chan struct{})
		leg := &xtLeg{conv: func(context.Context, string, *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			<-release // like the library's retry sleep: ignores the context
			return nil, errXtNoNetwork
		}}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		t.Cleanup(func() { close(release) })
		cctx, cancel := context.WithCancel(ctx)
		time.AfterFunc(50*time.Millisecond, cancel)
		start := time.Now()
		_, err := c.FetchHistory(cctx, historyParams{AccountID: xtSelf, ThreadID: xtThread})
		if !errors.Is(err, context.Canceled) || time.Since(start) > time.Second {
			t.Fatalf("err %v after %v", err, time.Since(start))
		}
	})
	t.Run("pages are spaced", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusAtEnd, "")}
		_, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		xPace.pageGap = 150 * time.Millisecond
		for range 2 {
			if _, err := hist(c, historyParams{ThreadID: xtThread}); err != nil {
				t.Fatal(err)
			}
		}
		leg.mu.Lock()
		gap := leg.times[1].Sub(leg.times[0])
		leg.mu.Unlock()
		if gap < 90*time.Millisecond {
			t.Fatalf("pages %v apart", gap)
		}
	})
	t.Run("hourly page cap", func(t *testing.T) {
		leg := &xtLeg{conv: pageOf(types.PaginationStatusAtEnd, "")}
		b, _, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
		xPace.historyPerHour = 2
		for i := range 3 {
			_, rerr := b.FetchHistory(ctx, historyParams{AccountID: xtSelf, ThreadID: xtThread})
			if i < 2 && rerr != nil {
				t.Fatal(rerr.Message)
			}
			if i == 2 && (rerr == nil || rerr.Code != -32010 || xtReason(rerr) != "rate_limited") {
				t.Fatalf("third page: %+v", rerr)
			}
		}
		if n := len(leg.callList()); n != 2 {
			t.Fatalf("%d calls", n)
		}
	})
}

// ─── stop ──────────────────────────────────────────────────────────────────

func TestXLegacyStop(t *testing.T) {
	leg := &xtLeg{initial: func(ctx context.Context) (*response.InboxInitialStateResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}}
	b, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{})
	xtBegin(t, b, false)
	xtWait(t, "first inbox load", func() bool { return len(leg.callList()) == 1 })
	c.Stop()
	select {
	case <-c.runDone:
	case <-time.After(time.Second):
		t.Fatal("the connect goroutine kept running after Stop")
	}
	time.Sleep(20 * time.Millisecond)
	if p := leg.pollList(); len(p) != 0 {
		t.Fatalf("polling started after Stop: %v", p)
	}
	if n := len(leg.callList()); n != 1 {
		t.Fatalf("%d inbox loads after Stop", n)
	}
	if err := c.Start(context.Background()); err == nil {
		t.Fatal("Start after Stop worked")
	}
}
