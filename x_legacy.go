package main

// X legacy (unencrypted) DMs: first inbox load, first import, polling, fetch_history
// (CONTRACT.md §2-§4, §7). The X Chat (encrypted) transport is x_chat*.go; it owns its threads
// and the legacy side never feeds them.

import (
	"context"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xLegacy is the slice of the twittermeow client the legacy transport uses (tests swap it).
// The messages page itself goes through xAPI.LoadMessagesPage, like sign-in.
type xLegacy interface {
	GetInitialInboxState(ctx context.Context, q *payload.DMRequestQuery) (*response.InboxInitialStateResponse, error)
	GetTrustedInboxTimeline(ctx context.Context, q *payload.DMRequestQuery) (*response.InboxTimelineResponse, error)
	FetchConversationContext(ctx context.Context, conversationID string, q *payload.DMRequestQuery, ci payload.ContextInfo) (*response.ConversationDMResponse, error)
	SetEventHandler(h twittermeow.EventHandler, sh twittermeow.StreamEventHandler, onCursor func(context.Context))
	StartPolling(ctx context.Context, gen uint64)
	GetSession() *twittermeow.CachedSession
	SendDirectMessage(ctx context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error)
	UploadMedia(ctx context.Context, q *payload.UploadMediaQuery, data []byte) (*response.FinalizedUploadMediaResponse, error)
	// Only from Send, for the message request the user's own reply goes into (legAccept).
	AcceptConversation(ctx context.Context, conversationID string) error
	// Only from DeleteForMe: the user's own "Delete for you" of a message in a chat without keys.
	DeleteMessageForMe(ctx context.Context, variables *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error)
	// Only from FindPerson: who the user wants to write to, by "@name", and whether they may.
	Search(ctx context.Context, params payload.SearchQuery) (*response.SearchResponse, error)
	GetDMPermissions(ctx context.Context, params payload.GetDMPermissionsQuery) (*response.GetDMPermissionsResponse, error)
}

var newXLegacy = func(c *twittermeow.Client) xLegacy { return c }

// xGen is our polling generation. StartPolling(ctx, gen) is a no-op while gen equals the
// client's pollingHalt, which starts at 0 (client.go:336-345), so it is never 0.
const xGen uint64 = 1

// xPace is the legacy transport's pacing (CONTRACT.md §7). Package var so tests run fast.
// Gaps are jittered by a third: convGap 4.5 s -> 3-6 s, pageGap 3 s -> 2-4 s.
// Polling itself is the library's: first tick 60-120 s after start, then 60-120 s apart; after
// a failure it waits 60 s, then 120 s, then 180 s (the cap), and a rate limit doubles the wait it
// is on (120 s, then 360 s) (polling.go:17-24, 65-106).
var xPace = struct {
	convGap, pageGap          time.Duration // between conversations at import / between inbox or history pages
	retry, retryMax           time.Duration // inbox load backoff
	restrictedWait            time.Duration // a restricted account is retried this far apart
	historyBudget             time.Duration // one fetch_history call, all in (the server waits 60 s)
	importCount, historyCount int           // one page at import / fetch_history default
	historyMax                int           // fetch_history count cap
	olderPages                int           // older trusted inbox pages at import, at most
	historyPerHour            int           // fetch_history pages per account per hour, at most
	rateTries                 int           // rate-limit waits in a row at import, per request
	importBreaker             int           // unclassified failures in a row that end the import
	olderRetry                time.Duration // an older inbox page that failed is tried once more after this
	seenMax                   int           // remembered event ids (dedupe)
}{
	convGap: 4500 * time.Millisecond, pageGap: 3 * time.Second,
	retry: 30 * time.Second, retryMax: 5 * time.Minute,
	restrictedWait: 30 * time.Minute, historyBudget: 45 * time.Second,
	importCount: 50, historyCount: 20, historyMax: 50,
	olderPages: 100, historyPerHour: 120, rateTries: 3, importBreaker: 3,
	olderRetry: 30 * time.Second, seenMax: 5000,
}

var (
	errXOtherAccount = errors.New("x session belongs to another account")
	errXEmptyInbox   = errors.New("x inbox answer empty")
)

// xPageErr marks a messages-page failure: there 141 means "restricted", while on a legacy
// DM call it means "this account is X Chat only".
type xPageErr struct{ err error }

func (e xPageErr) Error() string { return "x messages page: " + xErrDetail(e.err) }
func (e xPageErr) Unwrap() error { return e.err }

// xConvInfo is what the inbox told us about one conversation.
type xConvInfo struct {
	ID      string // X's own id for it, as the inbox gave it
	Name    string
	Trusted bool      // false = message request
	Member  bool      // we are in it (1:1: we are one side; group: listed, or no list given)
	Last    time.Time // the inbox's sort timestamp, or our last send (local new_chat)
	Members []string  // a group's member ids as X last listed them (inbox or X Chat); nil = never listed
	Read    string    // how far the account has read it on X: the newest last read event id said ("" = never)
}

// xSeen is a bounded set of event ids already fed (oldest dropped first).
type xSeen struct {
	mu   sync.Mutex
	set  map[string]struct{}
	fifo []string
}

// add reports whether id is new. Empty ids are never deduped.
func (s *xSeen) add(id string) bool {
	if id == "" {
		return true
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.set == nil {
		s.set = map[string]struct{}{}
	}
	if _, ok := s.set[id]; ok {
		return false
	}
	s.set[id] = struct{}{}
	s.fifo = append(s.fifo, id)
	if max := xPace.seenMax; max > 0 && len(s.fifo) > max {
		drop := len(s.fifo) - max
		for _, old := range s.fifo[:drop] {
			delete(s.set, old)
		}
		s.fifo = slices.Clone(s.fifo[drop:])
	}
	return true
}

// ─── status: one account_status from two transports ───────────────────────

const (
	xSrcLegacy = "legacy" // legacy connect and polling
	xSrcXChat  = "xchat"  // the X Chat transport
	xSrcImport = "import" // the first import's own waits (a poll's success must not hide them)
	// The encrypted chats' import has its own: one import ending must not hide the other's wait.
	xSrcChatImport = "chat_import"
)

func xStatusRank(s *AccountStatus) int {
	if s == nil {
		return 0
	}
	switch s.State {
	case StateNeedsUser:
		return 5
	case StateRestricted:
		return 4
	case StateWaiting:
		if s.Reason == "rate_limited" {
			return 3
		}
		return 2
	case StateConnected:
		return 1
	}
	return 0
}

func xSameStatus(a, b AccountStatus) bool {
	if a.State != b.State || a.Reason != b.Reason || a.Detail != b.Detail {
		return false
	}
	if (a.Until == nil) != (b.Until == nil) {
		return false
	}
	return a.Until == nil || a.Until.Equal(*b.Until)
}

func xWaiting(reason string, until time.Time) *AccountStatus {
	st := &AccountStatus{State: StateWaiting, Reason: reason}
	if !until.IsZero() {
		u := until
		st.Until = &u
	}
	return st
}

// setSource records one transport's health and emits the account's worst one when it
// changes. needs_user is final for this connector (the user must sign in again). nil drops
// the source (legacy off because the account is X Chat only). The first connected after a
// restriction lifts the outbound pause emitStatus set.
func (c *xConn) setSource(src string, st *AccountStatus) {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	if c.needsUser || c.stopping.Load() {
		return
	}
	if c.srcStatus == nil {
		c.srcStatus = map[string]AccountStatus{}
	}
	if st == nil {
		delete(c.srcStatus, src)
	} else {
		c.srcStatus[src] = *st
	}
	var worst *AccountStatus
	for _, k := range []string{xSrcLegacy, xSrcXChat, xSrcImport, xSrcChatImport} {
		if s, ok := c.srcStatus[k]; ok && xStatusRank(&s) > xStatusRank(worst) {
			worst = &s
		}
	}
	if worst == nil || (c.lastStatus != nil && xSameStatus(*c.lastStatus, *worst)) {
		return
	}
	w := *worst
	c.lastStatus = &w
	switch w.State {
	case StateNeedsUser:
		c.needsUser = true
	case StateRestricted:
		c.liftPending = true
	case StateConnected:
		if c.liftPending && c.sg != nil {
			// X answers again, in this same session: the hold a "restricted" put on sends
			// (bridge.go emitStatus) is over. X names no end, so none was ever saved.
			c.sg.Hold(0)
		}
		c.liftPending = false
	}
	c.status(w)
}

// ─── small helpers ─────────────────────────────────────────────────────────

// sleep waits d, false when the connector stopped first.
func (c *xConn) sleep(d time.Duration) bool {
	if d <= 0 {
		return !c.stopping.Load()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return !c.stopping.Load()
	case <-c.stop:
		return false
	}
}

// libCtx carries the library's logger (never below info) and ends at Stop.
func (c *xConn) libCtx() context.Context { return c.libLog.WithContext(c.ctx) }

// xEvtRef is an event's own id and its conversation id.
func xEvtRef(evt types.TwitterEvent) (id, conv string) {
	switch e := evt.(type) {
	case *types.Message:
		return e.ID, e.ConversationID
	case *types.MessageEdit:
		return e.ID, e.ConversationID
	case *types.MessageDelete:
		return e.ID, e.ConversationID
	case *types.MessageReactionCreate:
		return e.ID, e.ConversationID
	case *types.MessageReactionDelete:
		return e.ID, e.ConversationID
	case *types.ConversationCreate:
		return e.ID, e.ConversationID
	case *types.ConversationDelete:
		return e.ID, e.ConversationID
	case *types.ConversationJoin:
		return e.ID, e.ConversationID
	case *types.ParticipantsJoin:
		return e.ID, e.ConversationID
	case *types.ParticipantsLeave:
		return e.ID, e.ConversationID
	case *types.ConversationAvatarUpdate:
		return e.ID, e.ConversationID
	case *types.ConversationMetadataUpdate:
		return e.ID, e.ConversationID
	case *types.ConversationNameUpdate:
		return e.ID, e.ConversationID
	case *types.ConversationRead:
		return e.ID, e.ConversationID
	case *types.TrustConversation:
		return e.ID, e.ConversationID
	case *types.EndAVBroadcast:
		return e.ID, e.ConversationID
	}
	return "", ""
}

// emitOut sends one converted event. Message goes out as a value (b.emit marks old ones as
// history only for a Message value); ChatState too, as the contract shows it.
func (c *xConn) emitOut(o xConvOut) {
	if c.stopping.Load() {
		return
	}
	switch p := o.Payload.(type) {
	case *Message:
		c.emit(o.Type, *p)
	case *ChatState:
		c.emit(o.Type, *p)
	default:
		c.emit(o.Type, o.Payload)
	}
}

// emitGroupName sends a group's name once per change.
func (c *xConn) emitGroupName(s *ChatState) {
	if s == nil || c.stopping.Load() {
		return
	}
	c.mu.Lock()
	if c.groupNames == nil {
		c.groupNames = map[string]string{}
	}
	same := c.groupNames[s.ThreadID] == s.Name
	c.groupNames[s.ThreadID] = s.Name
	c.mu.Unlock()
	if !same {
		c.emit(EvChatState, *s)
	}
}

// chatOwned: the X Chat transport (or the store's conversation keys) says this thread is
// encrypted. The legacy side never feeds those (reference handletwit.go:845-852).
func (c *xConn) chatOwned(thread string) bool {
	if c.store != nil && c.store.isXChatConv(thread) {
		return true
	}
	c.mu.Lock()
	owns := c.chatOwns
	c.mu.Unlock()
	return owns != nil && owns(thread)
}

// chatSettled: legacy may feed anything. False while X Chat runs (or will: own keys) and run has
// not yet waited out its first catch-up, when owns() does not know X Chat's threads yet.
func (c *xConn) chatSettled() bool {
	x := c.xchat
	if x == nil || x.lib == nil || x.proc == nil || x.keyless() {
		return true // X Chat never runs on this connector
	}
	return c.chatWaited.Load() || x.caughtUp.Load()
}

// chatListed: the X Chat transport has listed its chats (its first catch-up is in), or it never
// runs here. Stricter than chatSettled, for the send route: reading may give up the wait, but a
// plain copy sent into a chat that turns out to be encrypted can't be taken back.
func (c *xConn) chatListed() bool {
	x := c.xchat
	if x == nil || x.lib == nil || x.proc == nil || x.keyless() {
		return true // X Chat never runs on this connector
	}
	return x.caughtUp.Load()
}

// feeds: a thread of ours (legacy form), one we are a member of, not an X Chat one.
func (c *xConn) feeds(thread string) bool {
	if !xValidThread(thread) || c.chatOwned(thread) {
		return false
	}
	if !xIsGroup(thread) {
		return xOtherParty(thread, c.accountID) != ""
	}
	c.mu.Lock()
	info := c.convs[thread]
	c.mu.Unlock()
	// A group X never described (no inbox entry yet) is fed rather than silently lost; one we
	// know we are not in is not.
	return info == nil || info.Member
}

// convCtx is the conversion context for one thread.
func (c *xConn) convCtx(thread string, history bool) xConvCtx {
	c.mu.Lock()
	users, info := c.users, c.convs[thread]
	c.mu.Unlock()
	cx := xConvCtx{Self: c.accountID, SelfName: c.store.getProfile().Username, Users: users, History: history}
	if info != nil {
		cx.ThreadName, cx.Pending = info.Name, !info.Trusted
	}
	return cx
}

// ─── state (sync_progress {state:{x}}) and the session snapshot ────────────

// xStateCursor is state.x.polling_cursor from login/resume params.
func xStateCursor(state map[string]any) string {
	x, _ := state["x"].(map[string]any)
	s, _ := x["polling_cursor"].(string)
	return s
}

// xStateInit copies state.x's string values (the server's last copy of our cursors).
func xStateInit(state map[string]any) map[string]string {
	out := map[string]string{}
	x, _ := state["x"].(map[string]any)
	for k, v := range x {
		if s, ok := v.(string); ok && s != "" {
			out[k] = s
		}
	}
	return out
}

// saveState keeps one small cursor and sends the whole x map: the server merges state
// shallowly, so a partial x map would drop the other keys.
func (c *xConn) saveState(key, val string) {
	c.saveStates(map[string]string{key: val})
}

// saveStates saves several keys in one send, so the server never has one without the others.
// An empty value is not saved.
func (c *xConn) saveStates(vals map[string]string) {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	if c.stopping.Load() {
		return
	}
	changed := false
	for key, val := range vals {
		if val == "" || c.xstate[key] == val {
			continue
		}
		if c.xstate == nil {
			c.xstate = map[string]string{}
		}
		c.xstate[key] = val
		changed = true
	}
	if !changed {
		return
	}
	x := map[string]any{}
	for k, v := range c.xstate {
		x[k] = v
	}
	c.emit(EvSyncProgress, map[string]any{"state": map[string]any{"x": x}})
}

func (c *xConn) stateValue(key string) string {
	c.stateMu.Lock()
	defer c.stateMu.Unlock()
	return c.xstate[key]
}

// wantCursor is the polling cursor to start from: the server's state first (sent on every
// change), else the one in the saved session.
func (c *xConn) wantCursor() string {
	if v := c.stateValue("polling_cursor"); v != "" {
		return v
	}
	if c.store != nil {
		return c.store.savedCursor()
	}
	return ""
}

// useSession: after a page load or a cached session. The fresh session's cursor is empty;
// ours carries over. Then a copy for ExportStore, which must never read the live session
// (the polling goroutine writes its cursor).
func (c *xConn) useSession() {
	if s := c.client.GetSession(); s != nil {
		if cur := c.wantCursor(); cur != "" {
			s.PollingCursor = cur
		}
	}
	c.snapshot()
	c.pageLoaded.Store(true)
}

func (c *xConn) snapshot() {
	var cp *twittermeow.CachedSession
	if s := c.client.GetSession(); s != nil && !s.InitializedAt.IsZero() {
		v := *s
		cp = &v
	}
	c.mu.Lock()
	c.sessSnap = cp
	c.mu.Unlock()
}

// onCursor runs in the polling goroutine right after the library moved the cursor.
func (c *xConn) onCursor(context.Context) {
	if s := c.leg.GetSession(); s != nil {
		c.saveState("polling_cursor", s.PollingCursor)
	}
}

// ─── start ─────────────────────────────────────────────────────────────────

func (c *xConn) Start(ctx context.Context) error {
	if c.stopping.Load() {
		return errors.New("x connector stopped")
	}
	if !c.started.CompareAndSwap(false, true) {
		return nil
	}
	c.maybeCookieUpdate()
	// Polling only (no stream handler): the library's StreamClient is never started.
	c.leg.SetEventHandler(c.onPoll, nil, c.onCursor)
	c.transportsStarted.Store(true)
	c.xchat.start() // after transportsStarted: Stop's Disconnect closes the X Chat socket only then
	c.statusMu.Lock()
	c.liftPending = true // a pause restored from state ends at the first connected
	c.statusMu.Unlock()
	if c.restrictedReason != "" {
		c.setSource(xSrcLegacy, &AccountStatus{State: StateRestricted, Reason: c.restrictedReason, Detail: c.restrictedDetail})
	}
	c.runDone = make(chan struct{})
	go c.run()
	return nil
}

func (c *xConn) run() {
	defer close(c.runDone)
	inbox := c.legacyConnect()
	if inbox == nil {
		return
	}
	// X Chat's first catch-up comes first: until it is in, X Chat's threads are not known (a
	// first connect has no conversation keys yet), and legacy would feed the same chats under its
	// own message ids, which the server cannot collapse. The reference skips every REST event of
	// a chat X Chat has seen (handletwit.go:845-852). So nothing is delivered and polling does not
	// start before it. At once when X Chat is not running (no keys); at most 20 min (x_chat.go).
	if !c.xchat.waitCaught() {
		return
	}
	c.chatWaited.Store(true)
	c.announceInbox(inbox) // contacts and group names too: an X Chat group's name is X Chat's to send
	c.startPolling()
	if c.backfilled.Load() {
		// Already imported: only what changed. The first page's newest events go out live
		// (deduped by id; old ones are marked history by b.emit), then polling carries on.
		c.deliver(inbox, "", "", false, true)
		return
	}
	c.importAll(inbox)
}

// legacyConnect loads the messages page if this connector has not, then the first inbox page,
// once per connect; retried with backoff until it works or the account needs the user.
// Polling starts only after it (and after X Chat's first catch-up: run).
func (c *xConn) legacyConnect() *response.TwitterInboxData {
	wait := xPace.retry
	if c.restrictedReason != "" && !c.sleep(xPace.restrictedWait) {
		return nil
	}
	for {
		if c.stopping.Load() {
			return nil
		}
		inbox, err := c.firstInbox()
		if err == nil {
			c.connected(inbox)
			return inbox
		}
		d, stop := c.legacyFail(err, &wait)
		if stop || !c.sleep(d) {
			return nil
		}
	}
}

func (c *xConn) firstInbox() (*response.TwitterInboxData, error) {
	ctx := c.libCtx()
	if !c.pageLoaded.Load() {
		prof, err := c.api.LoadMessagesPage(ctx)
		if err != nil {
			return nil, xPageErr{err}
		}
		if prof.ID != c.accountID {
			return nil, errXOtherAccount
		}
		if prof.ScreenName != "" { // id-only fallback profile (client.go:373-380): keep the saved one
			c.store.setProfile(xProfile{Username: prof.ScreenName, Name: prof.Name, AvatarURL: prof.AvatarURL})
		}
		c.useSession()
		c.maybeCookieUpdate()
	}
	q := payload.DMRequestQuery{}.Default()
	q.FilterLowQuality = false // like the reference's first load (chatsync.go:628-640)
	resp, err := c.leg.GetInitialInboxState(ctx, &q)
	if err != nil {
		return nil, err
	}
	if resp == nil || resp.InboxInitialState == nil {
		return nil, errXEmptyInbox
	}
	return resp.InboxInitialState, nil
}

// connected: the first inbox page is in. Cursor (only if we have none), users and
// conversations kept. Nothing from it is sent and polling starts later (run: once X Chat's
// first catch-up is in).
func (c *xConn) connected(inbox *response.TwitterInboxData) {
	if s := c.leg.GetSession(); s != nil && s.PollingCursor == "" && inbox.Cursor != "" {
		s.PollingCursor = inbox.Cursor
	}
	c.onCursor(c.ctx)
	c.keepInbox(inbox)
	c.setSource(xSrcLegacy, &AccountStatus{State: StateConnected})
	c.maybeCookieUpdate()
}

// startPolling starts the library's poller from the cursor connected kept; never after Stop.
func (c *xConn) startPolling() {
	c.runMu.Lock()
	defer c.runMu.Unlock()
	if !c.stopping.Load() {
		c.leg.StartPolling(c.ctx, xGen)
	}
}

// legacyFail reports a failed inbox load and says how long to wait (stop = give up).
func (c *xConn) legacyFail(err error, wait *time.Duration) (time.Duration, bool) {
	kind, _, until := xClassify(err, time.Now())
	var pe xPageErr
	page := errors.As(err, &pe)
	switch {
	case errors.Is(err, errXOtherAccount), kind == xErrToken:
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return 0, true
	case kind == xErrNotActive && !page:
		c.xchatOnly()
		return 0, true
	case kind == xErrRateLimited:
		c.setSource(xSrcLegacy, xWaiting("rate_limited", until))
		return time.Until(until) + jitter(5*time.Second, 1), false
	case kind == xErrLocked, kind == xErrSuspended, kind == xErrNotActive:
		c.setSource(xSrcLegacy, xRestricted(err))
		return jitter(xPace.restrictedWait, 0.1), false
	}
	c.log.Warn().Str("error", xErrDetail(err)).Msg("x inbox load failed; retrying")
	c.setSource(xSrcLegacy, xWaiting("disconnected", time.Time{}))
	d := *wait
	*wait = min(*wait*2, xPace.retryMax)
	return jitter(d, 0.2), false
}

func xRestricted(err error) *AccountStatus {
	reason := "x_restricted"
	if st, r := xStatusFor(err); st == "restricted" && r != "" {
		reason = r
	}
	return &AccountStatus{State: StateRestricted, Reason: reason, Detail: xErrDetail(err)}
}

// xchatOnly: legacy answered 141 "X Chat only". Without keys the account now needs the
// passcode (CONTRACT.md §3); with keys the X Chat transport carries everything.
func (c *xConn) xchatOnly() {
	c.legacyOff.Store(true)
	c.xchat.legacyEnded()
	if c.store == nil || !c.store.hasOwnKeys() {
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "xchat_passcode_needed"})
		return
	}
	c.setSource(xSrcLegacy, nil)
}

// mergeInbox keeps users and conversations, sends new contacts and group names.
func (c *xConn) mergeInbox(d *response.TwitterInboxData) {
	c.keepInbox(d)
	c.announceInbox(d)
}

// keepInbox keeps a page's users and conversations (what feeds, convCtx and convID read);
// it sends nothing.
func (c *xConn) keepInbox(d *response.TwitterInboxData) {
	if d == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(d.Users) > 0 {
		// Copy on write: conversion contexts hold the old map without the lock.
		nu := make(map[string]*types.User, len(c.users)+len(d.Users))
		maps.Copy(nu, c.users)
		for id, u := range d.Users {
			if u != nil {
				nu[id] = u
			}
		}
		c.users = nu
	}
	if c.convs == nil {
		c.convs = map[string]*xConvInfo{}
	}
	for key, cv := range d.Conversations {
		if cv == nil {
			continue
		}
		id := xInboxConvID(key, cv)
		thread := xThreadID(id)
		if !xValidThread(thread) {
			continue
		}
		old := c.convs[thread]
		info := &xConvInfo{ID: id, Name: cv.Name, Trusted: cv.Trusted, Member: true, Last: methods.ParseMsecTimestamp(cv.SortTimestamp)}
		if xIsGroup(thread) {
			if len(cv.Participants) > 0 {
				info.Member = slices.ContainsFunc(cv.Participants, func(p types.Participant) bool { return p.UserID == c.accountID })
				info.Members = xMemberIDs(cv.Participants, func(p types.Participant) string { return p.UserID })
			} else if old != nil {
				info.Members = old.Members // no list on this page: the last one stands
			}
		} else {
			info.Member = xOtherParty(thread, c.accountID) != ""
		}
		if old != nil && old.Last.After(info.Last) {
			info.Last = old.Last
		}
		info.Read = xNewerRead(old, xOwnRead(cv, c.accountID))
		c.convs[thread] = info
	}
}

// xMemberIDs is a member list's user ids, each once, in the order given; never nil.
func xMemberIDs[T any](list []T, id func(T) string) []string {
	ids := make([]string, 0, len(list))
	for _, m := range list {
		if v := id(m); xDigitsRe.MatchString(v) && !slices.Contains(ids, v) {
			ids = append(ids, v)
		}
	}
	return ids
}

// GroupMembers lists an X group's members for the "@" picker, from what the inbox and X Chat
// last listed (keepInbox, xChat.learn): nothing is asked of X. Each token is the member's user
// id, the one their messages come from; the username is what goes after "@". A group not
// listed yet answers no members (the server offers who wrote there); a group we left answers
// left; a 1:1 answers nil (bridge.go: none).
func (c *xConn) GroupMembers(_ context.Context, thread string) (*GroupMembers, error) {
	thread = xThreadID(thread)
	if !xIsGroup(thread) {
		return nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	info := c.convs[thread]
	if info == nil {
		return &GroupMembers{Members: []Mention{}}, nil
	}
	if !info.Member {
		return &GroupMembers{Members: []Mention{}, Left: true}, nil
	}
	members := make([]Mention, 0, len(info.Members))
	for _, id := range info.Members {
		m := Mention{Token: id, Handle: id, Self: id == c.accountID}
		if u := c.users[id]; u != nil {
			m.Name = strings.TrimSpace(u.Name)
			m.Username = strings.TrimPrefix(strings.TrimSpace(u.ScreenName), "@")
		}
		members = append(members, m)
	}
	return &GroupMembers{Members: members}, nil
}

// xInboxConvID is X's id for an inbox conversation: its own field, else the map key.
func xInboxConvID(key string, cv *types.Conversation) string {
	if cv.ConversationID != "" {
		return cv.ConversationID
	}
	return key
}

// announceInbox sends a page's new contacts and the names of its groups we are in (keepInbox
// first); an X Chat group's name is that transport's to send.
func (c *xConn) announceInbox(d *response.TwitterInboxData) {
	if d == nil {
		return
	}
	ids := slices.Sorted(maps.Keys(d.Users))
	for _, id := range ids {
		if id == c.accountID {
			continue
		}
		ci, ok := xConvContact(id, d.Users[id])
		if !ok {
			continue
		}
		c.mu.Lock()
		if c.contactsSeen == nil {
			c.contactsSeen = map[string]ContactInfo{}
		}
		same := c.contactsSeen[ci.Handle] == ci
		c.contactsSeen[ci.Handle] = ci
		c.mu.Unlock()
		if !same && !c.stopping.Load() {
			c.emit(EvContact, ci)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(d.Conversations)) {
		cv := d.Conversations[key]
		if cv == nil || cv.Name == "" {
			continue
		}
		id := xInboxConvID(key, cv)
		thread := xThreadID(id)
		if !xValidThread(thread) || !xIsGroup(thread) {
			continue
		}
		c.mu.Lock()
		info := c.convs[thread]
		c.mu.Unlock()
		if info == nil || !info.Member || c.chatOwned(thread) {
			continue
		}
		u := &types.ConversationNameUpdate{ConversationID: id, ConversationName: cv.Name}
		if s, ok := xConvGroupName(c.convCtx(thread, false), u); ok {
			c.emitGroupName(s)
		}
	}
}

// deliver feeds a page's entries, oldest first, then how far the account has read each of the
// page's conversations (after the messages it covers: the server marks only what it holds).
// only = one thread ("" = all); before = only entries older than this id ("" = all). It
// returns how many messages went out.
func (c *xConn) deliver(d *response.TwitterInboxData, only, before string, history, dedupe bool) int {
	if d == nil {
		return 0
	}
	type ent struct {
		id  string
		evt types.TwitterEvent
	}
	var list []ent
	for i := range d.Entries {
		evt := d.Entries[i].ParseWithErrorLog(&c.libLog)
		if evt == nil {
			continue
		}
		id, conv := xEvtRef(evt)
		if only != "" && xThreadID(conv) != only {
			continue
		}
		if before != "" && (id == "" || methods.CompareSnowflake(id, before) >= 0) {
			continue
		}
		list = append(list, ent{id, evt})
	}
	slices.SortStableFunc(list, func(a, b ent) int { return methods.CompareSnowflake(a.id, b.id) })
	n := 0
	for _, e := range list {
		n += c.feed(e.evt, history, dedupe)
	}
	// The page's conversations, and on a history page the ones its messages are in: what the
	// inbox keeps of them (keepInbox, which runs first; a conversation's page may not say it).
	threads := map[string]bool{}
	for key, cv := range d.Conversations {
		if cv != nil {
			threads[xThreadID(xInboxConvID(key, cv))] = true
		}
	}
	if history {
		for _, e := range list {
			_, conv := xEvtRef(e.evt)
			threads[xThreadID(conv)] = true
		}
	}
	for _, thread := range slices.Sorted(maps.Keys(threads)) {
		if r := c.ownRead(thread); r != nil && (only == "" || thread == only) {
			c.feed(r, history, false)
		}
	}
	return n
}

// ownRead: how far the account has read a conversation on X, as a read event (legacy pages carry
// no conversation_read entries for reads made before them: read on X's app, or before the
// import). Recent history without it would stay unread here (deviceItems.ts). nil = not said.
func (c *xConn) ownRead(thread string) *types.ConversationRead {
	c.mu.Lock()
	info := c.convs[thread]
	c.mu.Unlock()
	if info == nil || info.Read == "" {
		return nil
	}
	return &types.ConversationRead{ConversationID: info.ID, LastReadEventID: info.Read, SenderID: c.accountID}
}

// xOwnRead: the account's last read event id in an inbox conversation (the conversation's own, as
// the reference reads it, connector/chatsync.go:825; else the account's participant entry).
func xOwnRead(cv *types.Conversation, self string) string {
	if cv.LastReadEventID != "" {
		return cv.LastReadEventID
	}
	for _, p := range cv.Participants {
		if p.UserID == self {
			return p.LastReadEventID
		}
	}
	return ""
}

// xNewerRead: the newer of what is kept and what a page says (X never moves a read back; a page
// that says nothing keeps it).
func xNewerRead(old *xConvInfo, read string) string {
	if old != nil && old.Read != "" && (!xDigitsRe.MatchString(read) || methods.CompareSnowflake(old.Read, read) > 0) {
		return old.Read
	}
	if !xDigitsRe.MatchString(read) {
		return ""
	}
	return read
}

// feed converts and sends one library event; it returns how many messages went out.
// History pages drop chat_state (an old rename must not undo the current name, which the
// inbox sends).
func (c *xConn) feed(evt types.TwitterEvent, history, dedupe bool) int {
	if c.stopping.Load() {
		return 0
	}
	id, conv := xEvtRef(evt)
	thread := xThreadID(conv)
	switch e := evt.(type) {
	case *types.TrustConversation:
		c.mu.Lock()
		if info := c.convs[thread]; info != nil {
			n := *info // copy on write: readers hold the old one without the lock
			n.Trusted = true
			c.convs[thread] = &n
		}
		c.mu.Unlock()
		return 0
	case *types.ConversationRead:
		if e.SenderID == "" || e.SenderID == c.accountID {
			c.mu.Lock()
			if info := c.convs[thread]; info != nil {
				if read := xNewerRead(info, e.LastReadEventID); read != info.Read {
					n := *info // copy on write
					n.Read = read
					c.convs[thread] = &n
				}
			}
			c.mu.Unlock()
		}
	case *types.Message:
		if _, ok := xConvUndecryptable(e); ok && (c.store == nil || !c.store.hasOwnKeys()) {
			// An encrypted message we can't open: a keyless account now needs its passcode.
			c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "xchat_passcode_needed"})
			return 0
		}
	}
	if !c.feeds(thread) || (dedupe && !c.seen.add(id)) {
		return 0
	}
	n := 0
	for _, o := range xConvEvent(c.convCtx(thread, history), evt) {
		if o.Type == EvChatState {
			if s, ok := o.Payload.(*ChatState); ok && !history {
				c.emitGroupName(s)
			}
			continue
		}
		if o.Type == EvMessage {
			n++
		}
		c.emitOut(o)
	}
	return n
}

// ─── first import (begin_events backfilled:false) ──────────────────────────

// importAll: the first page's entries, then one page (50) per conversation, newest
// conversation first, 3-6 s apart; then older trusted inbox pages the same way (2-4 s apart,
// at most xPace.olderPages). complete once, unless the import was cut short.
func (c *xConn) importAll(inbox *response.TwitterInboxData) {
	defer c.setSource(xSrcImport, nil) // the import's own waits end with it
	c.deliver(inbox, "", "", true, true)
	imp := &xImport{done: map[string]bool{}}
	page, first, pages, last := inbox, true, 0, false
	for {
		if !c.importConvs(page, imp) {
			return
		}
		if last {
			break
		}
		status, minID := page.Status, page.MinEntryID
		if first {
			status, minID = page.InboxTimelines.Trusted.Status, page.InboxTimelines.Trusted.MinEntryID
		}
		if status != types.PaginationStatusHasMore || minID == "" || pages >= xPace.olderPages {
			break
		}
		older, ok := c.olderInbox(minID)
		if !ok {
			return
		}
		if older == nil {
			break
		}
		c.mergeInbox(older)
		c.deliver(older, "", "", true, true)
		// A page that did not move back is the last one asked for (never the same page again),
		// but its conversations still get their page.
		last = older.MinEntryID == "" || methods.CompareSnowflake(older.MinEntryID, minID) >= 0
		page, first = older, false
		pages++
	}
	// X Chat's first import (catch-up, then one page per encrypted chat) is part of the same
	// import: wait for it to end (at once when X Chat is not running, e.g. no keys). Cut short
	// there means no complete here either (waitImported false).
	if c.stopping.Load() || !c.xchat.waitImported() {
		return
	}
	if c.backfilled.CompareAndSwap(false, true) { // X Chat may have ended the import already
		c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
	}
}

// readGate: the read pacing (safeguards) and the gap; false = stopped.
func (c *xConn) readGate(gap time.Duration) bool {
	if !c.sleep(jitter(gap, 1.0/3)) {
		return false
	}
	return c.sg == nil || c.sg.WaitRead(c.stop)
}

// importGate paces every first-import request of both transports as one stream: the gap (and
// the read budget) is taken under importMu, so two importers never go out closer than the gap.
// false = stopped.
func (c *xConn) importGate(gap time.Duration) bool {
	c.importMu.Lock()
	defer c.importMu.Unlock()
	return c.readGate(gap)
}

// xImport is one first import's progress: conversations already asked for (an older page can
// repeat one) and unclassified failures in a row (the breaker).
type xImport struct {
	done  map[string]bool
	fails int
}

// importConvs asks for one page of each conversation on an inbox page, newest first.
// false = stop the import.
func (c *xConn) importConvs(page *response.TwitterInboxData, imp *xImport) bool {
	for _, cv := range slices.Backward(page.SortedConversations()) {
		if cv == nil {
			continue
		}
		thread := xThreadID(cv.ConversationID)
		if imp.done[thread] || !c.feeds(thread) {
			continue
		}
		imp.done[thread] = true
		if !c.importConv(cv.ConversationID, thread, imp) {
			return false
		}
	}
	return true
}

// xRateGiveUp: the import waited out xPace.rateTries rate limits in a row. It ends (no
// complete); the account shows rate_limited until a poll gets through.
func (c *xConn) xRateGiveUp(until time.Time) {
	c.log.Warn().Msg("x import still rate limited; it ends here, unfinished")
	c.setSource(xSrcLegacy, xWaiting("rate_limited", until))
}

// importConv fetches one conversation's newest page. false = stop the import (stopped, the
// account needs the user, restricted, rate limited past xPace.rateTries, or
// xPace.importBreaker unclassified failures in a row).
func (c *xConn) importConv(convID, thread string, imp *xImport) bool {
	for waits := 0; ; {
		if !c.importGate(xPace.convGap) {
			return false
		}
		q := payload.DMRequestQuery{}.Default()
		q.Count = xPace.importCount
		resp, err := c.leg.FetchConversationContext(c.libCtx(), convID, &q, payload.CONTEXT_FETCH_DM_CONVERSATION_HISTORY)
		if err == nil {
			imp.fails = 0
			c.setSource(xSrcImport, nil)
			if resp != nil && resp.ConversationTimeline != nil {
				c.mergeInbox(resp.ConversationTimeline)
				c.deliver(resp.ConversationTimeline, thread, "", true, true)
			}
			return true
		}
		kind, _, until := xClassify(err, time.Now())
		switch kind {
		case xErrRateLimited:
			c.setSource(xSrcImport, xWaiting("rate_limited", until))
			if waits++; waits >= xPace.rateTries {
				c.xRateGiveUp(until)
				return false
			}
			if !c.sleep(time.Until(until)) {
				return false
			}
			continue
		case xErrToken:
			c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
			return false
		case xErrLocked, xErrSuspended:
			c.setSource(xSrcLegacy, xRestricted(err))
			return false
		case xErrNotActive:
			// 141: this one conversation is X Chat only. Skipped; not a sign X is failing.
			c.log.Info().Str("error", xErrDetail(err)).Msg("x conversation skipped at import")
			return true
		}
		if errors.Is(err, twittermeow.ErrConversationDoesntExist) {
			// 279: gone. Skipped; not a sign X is failing.
			c.log.Info().Str("error", xErrDetail(err)).Msg("x conversation skipped at import")
			return true
		}
		// Anything else (network, 5xx, Cloudflare after the library's own tries): skip this
		// conversation, but a run of them means X is not answering, and walking the rest of the
		// list would only hammer it.
		if imp.fails++; imp.fails >= xPace.importBreaker {
			c.log.Warn().Str("error", xErrDetail(err)).Int("in_a_row", imp.fails).Msg("x import failing; it ends here, unfinished")
			return false
		}
		c.log.Info().Str("error", xErrDetail(err)).Msg("x conversation skipped at import")
		return true
	}
}

// xNoAnswer: the request got no whole HTTP answer (the library's ErrRequestFailed is its
// transport failing, ErrResponseReadFailed an answer cut off), or ran out of time.
func xNoAnswer(err error) bool {
	return errors.Is(err, twittermeow.ErrRequestFailed) || errors.Is(err, twittermeow.ErrResponseReadFailed) ||
		errors.Is(err, context.DeadlineExceeded)
}

// olderInbox fetches one older trusted inbox page (reference chatsync.go:713-765).
// ok=false: stop the import (no complete). (nil, true): the import ends here, complete.
func (c *xConn) olderInbox(maxID string) (*response.TwitterInboxData, bool) {
	retried := false
	for waits := 0; ; {
		if !c.importGate(xPace.pageGap) {
			return nil, false
		}
		q := payload.DMRequestQuery{}.Default()
		q.MaxID = maxID
		q.FilterLowQuality = false // like the reference (chatsync.go:726-729)
		resp, err := c.leg.GetTrustedInboxTimeline(c.libCtx(), &q)
		if err == nil {
			c.setSource(xSrcImport, nil)
			if resp == nil {
				return nil, true
			}
			return resp.InboxTimeline, true
		}
		kind, _, until := xClassify(err, time.Now())
		switch kind {
		case xErrRateLimited:
			c.setSource(xSrcImport, xWaiting("rate_limited", until))
			if waits++; waits >= xPace.rateTries {
				c.xRateGiveUp(until)
				return nil, false
			}
			if !c.sleep(time.Until(until)) {
				return nil, false
			}
			continue
		case xErrToken:
			c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
			return nil, false
		case xErrLocked, xErrSuspended:
			c.setSource(xSrcLegacy, xRestricted(err))
			return nil, false
		}
		if !retried {
			// One more try after a pause.
			retried = true
			c.log.Info().Str("error", xErrDetail(err)).Msg("x older inbox page failed; trying once more")
			if !c.sleep(jitter(xPace.olderRetry, 1.0/3)) {
				return nil, false
			}
			continue
		}
		if xNoAnswer(err) {
			// X never answered (offline, asleep, the address down): nothing says the inbox ends
			// here. Cut short, so the next start imports again.
			c.log.Warn().Str("error", xErrDetail(err)).Msg("x older inbox page got no answer twice; import cut short")
			return nil, false
		}
		// Failed twice: the import ends with what it has. The older conversations are NOT
		// reachable by fetch_history (no thread exists for them yet); each appears when it next
		// gets a message.
		c.log.Warn().Str("error", xErrDetail(err)).Msg("x older inbox page failed twice; import ends here")
		return nil, true
	}
}

// ─── polling (the library's PollingClient; never the StreamClient) ─────────

// onPoll is the library's event handler, called from its polling goroutine: first with the
// whole page (evt nil), then once per parsed entry, and with *types.PollingError on failures.
// Returning false keeps the cursor where it was (the page comes again next poll), so it is
// false only while stopping.
func (c *xConn) onPoll(evt types.TwitterEvent, inbox *response.TwitterInboxData) bool {
	if c.stopping.Load() {
		return false
	}
	if evt == nil {
		c.mergeInbox(inbox)
		c.setSource(xSrcLegacy, &AccountStatus{State: StateConnected})
		c.maybeCookieUpdate()
		return true
	}
	if pe, ok := evt.(*types.PollingError); ok {
		c.onPollError(pe)
		return true
	}
	c.feed(evt, false, true)
	return true
}

// onPollError maps a polling failure to the account status. The library keeps polling with its
// own backoff (60 s, 120 s, then 180 s; a rate limit doubles the wait it is on: 120 s, then
// 360 s) except after 32 and 141, where it stops by itself (polling.go:80-100).
func (c *xConn) onPollError(pe *types.PollingError) {
	if pe.Error == nil { // polling recovered
		c.mu.Lock()
		c.resetGen = 0
		c.mu.Unlock()
		c.setSource(xSrcLegacy, &AccountStatus{State: StateConnected})
		return
	}
	kind, _, until := xClassify(pe.Error, time.Now())
	switch {
	case kind == xErrToken:
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
	case kind == xErrNotActive:
		c.xchatOnly()
	case kind == xErrRateLimited:
		c.setSource(xSrcLegacy, xWaiting("rate_limited", until))
	case kind == xErrLocked, kind == xErrSuspended:
		c.setSource(xSrcLegacy, xRestricted(pe.Error))
	case errors.Is(pe.Error, twittermeow.ErrOverCapacity):
		// 130: the cursor may be the problem. Once per failing run, start again from the inbox's
		// current cursor (reference handletwit.go:817-819, chatsync.go:699-711).
		c.mu.Lock()
		again := c.resetGen == pe.Gen
		c.mu.Unlock()
		c.setSource(xSrcLegacy, xWaiting("disconnected", time.Time{}))
		if !again {
			c.resetCursor(pe.Gen)
		}
	default:
		c.log.Info().Str("error", xErrDetail(pe.Error)).Msg("x polling failed; the library retries")
		c.setSource(xSrcLegacy, xWaiting("disconnected", time.Time{}))
	}
}

// resetCursor runs in the polling goroutine (the only writer of the cursor once polling runs).
func (c *xConn) resetCursor(gen uint64) {
	q := payload.DMRequestQuery{}.Default()
	q.FilterLowQuality = false
	resp, err := c.leg.GetInitialInboxState(c.libCtx(), &q)
	if err != nil || resp == nil || resp.InboxInitialState == nil || resp.InboxInitialState.Cursor == "" || c.stopping.Load() {
		if err != nil {
			c.log.Info().Str("error", xErrDetail(err)).Msg("x cursor reset failed")
		}
		return
	}
	inbox := resp.InboxInitialState
	if s := c.leg.GetSession(); s != nil {
		s.PollingCursor = inbox.Cursor
	}
	c.mu.Lock()
	c.resetGen = gen
	c.mu.Unlock()
	c.onCursor(c.ctx)
	c.mergeInbox(inbox)
	c.deliver(inbox, "", "", false, true) // what the skipped stretch held, as far as this page shows it
}

// ─── fetch_history (one page per call, CONTRACT.md §7) ─────────────────────

// FetchHistory loads one older page of one conversation and sends it as history events.
// Paced: one call at a time per account, 2-4 s between pages, the read budget, at most
// xPace.historyPerHour pages an hour, xPace.historyBudget per call; it returns as soon as ctx
// ends. Encrypted (X Chat) threads go to that transport, or fail x_encrypted_needs_passcode
// without keys.
func (c *xConn) FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error) {
	thread := p.ThreadID
	if !xValidThread(thread) {
		return nil, errors.New("thread_id is not an X thread")
	}
	keyless := c.store == nil || !c.store.hasOwnKeys()
	chat := c.chatOwned(thread) || c.legacyOff.Load()
	if chat && keyless {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	if !chat && !c.chatSettled() {
		// X Chat's first catch-up is not in: this thread may be one of its chats not learned yet,
		// and legacy would feed it under its own ids. The server tries the page again next pass.
		return nil, &notSent{reason: "not_connected", err: errors.New("x chat still catching up")}
	}
	// One call at a time per account, both transports, held until this call returns; a call
	// waiting for its turn still gives up when its own budget (or ctx) ends.
	ctx, cancel := context.WithTimeout(ctx, xPace.historyBudget)
	defer cancel()
	release, err := c.historySlot(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if chat {
		return c.xchat.history(ctx, p)
	}
	if !c.feeds(thread) {
		return &HistoryResult{Count: 0, HasMore: false}, nil // not ours (we left, or not a party)
	}
	before, err := xHistoryBound(p)
	if err != nil {
		return nil, err
	}
	count := p.Count
	if count <= 0 {
		count = xPace.historyCount
	}
	count = min(count, xPace.historyMax)

	if err := c.historyGate(ctx); err != nil {
		return nil, err
	}

	q := payload.DMRequestQuery{}.Default()
	q.Count = count
	q.MaxID = before
	convID := c.convID(thread)
	resp, err := xBounded(ctx, func(ctx context.Context) (*response.ConversationDMResponse, error) {
		return c.leg.FetchConversationContext(c.libLog.WithContext(ctx), convID, &q, payload.CONTEXT_FETCH_DM_CONVERSATION_HISTORY)
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		kind, _, until := xClassify(err, time.Now())
		switch {
		case errors.Is(err, twittermeow.ErrConversationDoesntExist):
			return &HistoryResult{Count: 0, HasMore: false}, nil
		case kind == xErrRateLimited:
			c.setSource(xSrcLegacy, xWaiting("rate_limited", until))
			return nil, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
		case kind == xErrNotActive && keyless:
			return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("x answered: X Chat only")}
		}
		return nil, errors.New(xErrDetail(err))
	}
	if resp == nil || resp.ConversationTimeline == nil {
		return &HistoryResult{Count: 0, HasMore: false}, nil
	}
	d := resp.ConversationTimeline
	c.mergeInbox(d)
	n := c.deliver(d, thread, before, true, false)
	res := &HistoryResult{Count: n, Cursor: d.MinEntryID}
	res.HasMore = d.Status == types.PaginationStatusHasMore && d.MinEntryID != ""
	if res.HasMore && before != "" && methods.CompareSnowflake(d.MinEntryID, before) >= 0 {
		// The page did not move back past where we asked from: stop instead of asking again.
		res.HasMore = false
	}
	if !res.HasMore {
		res.Cursor = ""
	}
	return res, nil
}

// convID is X's id for one of our threads: as the inbox gave it when known (we sort a 1:1's
// two ids, X may not), else the thread id itself.
func (c *xConn) convID(thread string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if info := c.convs[thread]; info != nil && info.ID != "" {
		return info.ID
	}
	return thread
}

// xHistoryBound is the id the page must be older than: the cursor from the last page, else
// before_id, else before_ms as a snowflake; "" = the newest page.
func xHistoryBound(p historyParams) (string, error) {
	if p.Cursor != "" {
		if !xDigitsRe.MatchString(p.Cursor) {
			return "", errors.New("cursor is not an X entry id")
		}
		return p.Cursor, nil
	}
	if p.BeforeID != "" {
		id := xParseExternalID(p.BeforeID)
		if !xDigitsRe.MatchString(id) {
			return "", errors.New("before_id is not an X message id")
		}
		return id, nil
	}
	if p.BeforeUnixMs > methods.TwitterEpoch {
		return strconv.FormatInt((p.BeforeUnixMs-methods.TwitterEpoch)<<22, 10), nil
	}
	return "", nil
}

// historySlot takes the account's one fetch_history slot; release gives it back. It gives up
// when ctx ends (ctx's error) or the connector stops (not_connected).
func (c *xConn) historySlot(ctx context.Context) (release func(), err error) {
	c.mu.Lock()
	if c.histSlot == nil {
		c.histSlot = make(chan struct{}, 1)
	}
	slot := c.histSlot
	c.mu.Unlock()
	select {
	case slot <- struct{}{}:
		return func() { <-slot }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.stop:
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
}

// historyGate is the pacing of one history page (both transports): 2-4 s after the last page;
// the hourly page cap; the read budget. Any wait ends when ctx ends or the connector stops.
// One call at a time is historySlot, held by FetchHistory for the whole call.
func (c *xConn) historyGate(ctx context.Context) error {
	done := make(chan struct{})
	quit := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
		case <-c.stop:
		case <-done:
			return
		}
		close(quit)
	}()
	locked := make(chan struct{})
	go func() {
		c.histMu.Lock()
		close(locked)
	}()
	select {
	case <-locked:
	case <-quit:
		go func() { <-locked; c.histMu.Unlock() }() // release it once it comes
		return c.gateErr(ctx)
	}
	defer c.histMu.Unlock()

	now := time.Now()
	if now.Sub(c.histHour) >= time.Hour {
		c.histHour, c.histPages = now, 0
	}
	if c.histPages >= xPace.historyPerHour {
		return &limitError{kind: ErrRateLimited, retryAfter: time.Until(c.histHour.Add(time.Hour))}
	}
	if !c.histLast.IsZero() {
		if wait := jitter(xPace.pageGap, 1.0/3) - time.Since(c.histLast); wait > 0 {
			t := time.NewTimer(wait)
			select {
			case <-t.C:
			case <-quit:
				t.Stop()
				return c.gateErr(ctx)
			}
		}
	}
	if c.sg != nil && !c.sg.WaitRead(quit) {
		return c.gateErr(ctx)
	}
	c.histLast = time.Now()
	c.histPages++
	return nil
}

func (c *xConn) gateErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
}
