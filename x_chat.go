// X Chat (X's new DM transport: every encrypted chat, and the unencrypted chats X lists there
// too): startup catch-up, live events over the library's websocket, gap repair, fetch_history.
// Send is in x_chat_send.go, media download in x_chat_media.go.
//
// Only runs with the account's own keys (xchat "ready"). Without them the account is keyless
// (CONTRACT.md §4): x.go never starts this, encrypted chats emit nothing, and send / history /
// download on them fail x_encrypted_needs_passcode (checked here too, never trusted to the caller).
//
// Never: AddXChatPublicKey, CreateXChatDMKey, Juicebox Register / Delete, Logout, StreamClient,
// mark-read or typing. Never logs keys, cookies, message text or conversation names.
package main

import (
	"context"
	"encoding/base64"
	"errors"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/util/ptr"
	"go.mau.fi/util/variationselector"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xChatLib is the part of the library client the X Chat transport uses. A seam so tests run
// with a fake and no network.
type xChatLib interface {
	GetInitialXChatPage(ctx context.Context, v *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error)
	GetInboxPageRequest(ctx context.Context, v *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error)
	GetConversationPage(ctx context.Context, v *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error)
	RefreshConversationKeys(ctx context.Context, conv string) error
	SendEncryptedMessage(ctx context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error)
	// The two calls below are for x_chat_send.go only (x_never_test.go): the signed unencrypted
	// send into a chat X has no key for, and the accept of the message request a reply goes into.
	SendUnencryptedMessage(ctx context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error)
	AcceptMessageRequest(ctx context.Context, conv, otherUserID string) (*payload.MessageEvent, error)
	// For x_chat_send.go deleteForMe only: the user's own "Delete for you", signed, never for all.
	DeleteXChatMessage(ctx context.Context, opts twittermeow.DeleteXChatMessageOpts) error
	UploadXChatMedia(ctx context.Context, conv, msgID string, b []byte, ttl time.Duration) (*twittermeow.XChatMediaUploadResult, error)
	StartXChatWebsocket(ctx context.Context) error
	SetXChatEventHandler(h twittermeow.XChatEventHandler)
	SetXChatConnectHandler(h twittermeow.XChatConnectHandler)
	SetXChatStateHandler(h twittermeow.XChatStateHandler)
	SetXChatRuntimeGen(gen uint64)
	SetXChatGapHandler(h twittermeow.XChatGapHandler)
	SetConversationDataCallback(cb twittermeow.ConversationDataCallback)
	// GetKeyManager is nil when the client has no key store: send refuses then, since the
	// library would build an unencrypted message without one (crypto/message.go Build).
	GetKeyManager() *crypto.KeyManager
}

// xChatProc is the library's X Chat event processor (decrypt, key fetch, sequence checkpoint).
type xChatProc interface {
	SetFailedEventPersistence(failed map[string]string, persist func(context.Context, map[string]string) error) error
	RetryFailedEventPersistence(ctx context.Context) error
	ResolveInboxItemFailures(ctx context.Context, item *response.XChatInboxItem) error
	SetSequenceIDCallback(cb twittermeow.SequenceIDCallback)
	MaxHandledSequenceID() string
	MarkConversationGapUnresolved(conv string)
	MarkConversationCaughtUp(conv string)
	ConversationGapUnresolved(conv string) bool
	SequenceCheckpointBlocked() bool
	CheckpointBlockers() (failedEvents, failedConversations, unresolvedGaps int, oldestFailedSequenceID string)
	ConversationSequenceID(conv string) string
	CapHandledSequenceID(limit string)
	ProcessEncodedMessageEvents(ctx context.Context, encoded []string) error
	ProcessKeyChangeEvents(ctx context.Context, item *response.XChatInboxItem) error
	ProcessMessageAndReadEvents(ctx context.Context, item *response.XChatInboxItem, afterTS time.Time, afterSeq string) error
}

// newXChatLib gives the real client and its processor. A nil processor stays a nil interface.
var newXChatLib = func(cl *twittermeow.Client) (xChatLib, xChatProc) {
	if cl == nil {
		return nil, nil
	}
	p := cl.GetXChatProcessor()
	if p == nil {
		return cl, nil
	}
	return cl, p
}

// xChatPace: the X Chat transport's limits. Package var so tests run in milliseconds.
// The library's own pacing stays as is: token cached 5 min, keepalive 30 s, reconnect 1 s
// doubling to 300 s, conversation-data calls shared per conversation with a failure kept 30 s.
var xChatPace = struct {
	deltaPages      int           // delta (since the checkpoint) inbox pages per catch-up, at most
	snapshotPages   int           // snapshot inbox pages per catch-up, at most (20 chats each: 5,000 chats)
	pageGap         time.Duration // between inbox pages at catch-up (jittered by a third: 2-4 s, CONTRACT §7)
	callTimeout     time.Duration // one inbox / conversation page call, all retries in
	gapEvents       int           // events asked for when repairing one conversation's gap
	refreshFail     time.Duration // a failed (or keyless) key refresh is not retried for this long
	lookHold        time.Duration // a chat X's conversation data showed without a key is not asked about again for this long
	lookWait        time.Duration // how long a send waits for the library to hand over the conversation data it just fetched
	mediaMax        int64         // largest media file downloaded
	downloadTimeout time.Duration // one download, all in (the server waits 120 s)
	sendTimeout     time.Duration // one send (upload included), all in
	caughtWait      time.Duration // legacy waits this long for X Chat's first catch-up, then goes on
	importSkips     int           // chats skipped in a row (errors) that end the first import
	downGrace       time.Duration // a socket drop shorter than this is not reported
	rateWait        time.Duration // a rate limit with no reset time waits this long
	failTries       int           // catch-ups an event the processor fails on is asked for again, then given up (settleFailed)
	pageWaits       int           // asks of one older page held after a failed key refresh (no try: holdPage), at most
}{
	deltaPages: 50, snapshotPages: 250, pageGap: 3 * time.Second, callTimeout: 60 * time.Second,
	gapEvents: 50, refreshFail: 30 * time.Second, lookHold: 10 * time.Minute, lookWait: 2 * time.Second,
	mediaMax: 100 << 20, downloadTimeout: 100 * time.Second,
	sendTimeout: 120 * time.Second, caughtWait: 20 * time.Minute, importSkips: 3,
	downGrace: 20 * time.Second, rateWait: 5 * time.Minute, failTries: 3, pageWaits: 6,
}

// xChatMaxKeyVersion is what the reference asks with when it holds no key yet
// (connector/backfill.go fetchXChatPage).
const xChatMaxKeyVersion = "9223372036854775807"

// xChatNewestSeq is the bound the newest page of a chat is asked with: X refuses the ask
// without one (HTTP 422, "min_local_sequence_id must be defined"), and the reference sends
// this (connector/backfill.go xchatBackfillMaxInt).
const xChatNewestSeq = "9223372036854775807"

// xChatStateSeq is the state.x key of the last X Chat sequence id the server got.
const xChatStateSeq = "xchat_max_seq"

// xChatStatePull is the state.x key of X's message_pull_version, saved with the sequence id and
// sent back with it (reference connector/client.go:737-770 and xchat_reconnect.go:134-139). The
// library's own value (payload.XCHAT_MESSAGE_PULL_VERSION) is fixed at its release.
const xChatStatePull = "xchat_pull_version"

// xChatAllMessages is the snapshot boundary given to the processor for an inbox snapshot item
// of a chat we have sent nothing of yet. A zero boundary makes the library drop every message
// and notice of the item (it leaves them to the reference's per-room backfill:
// xchat_processor.go:1083-1092, 1616); nothing is before this one, so they all go out. Repeats
// (snapshot item, then the chat's import page) are dropped by seen ("xc:"+seq) and the
// server's external_id.
var xChatAllMessages = time.Unix(1, 0)

// xChatMark is the newest message of a chat sent to the server (the snapshot boundary).
type xChatMark struct {
	ts  time.Time
	seq string
}

// xChat is the X Chat transport of one X account.
type xChat struct {
	c    *xConn
	lib  xChatLib
	proc xChatProc

	started    atomic.Bool
	up         atomic.Bool   // the socket is connected: key changes reach us as they happen
	fullImport atomic.Bool   // backfilled was false at start: the first catch-up is a full import
	caught     chan struct{} // closed after the first catch-up (inbox pages)
	caughtUp   atomic.Bool   // set just before caught closes: events after it are live
	caughtOnce sync.Once
	imported   chan struct{} // closed after the first import (catch-up + one page per chat), even cut short
	importDone atomic.Bool   // set just before imported closes (paired with xConn.legacyOff)
	importCut  atomic.Bool   // the per-chat import stopped early: no backfill complete
	catchMu    sync.Mutex    // one catch-up at a time
	reached    atomic.Value  // string: where the last catch-up got to (onGap: newer is live)
	dropped    atomic.Int64  // unix ms the last live socket ended (0: none since the last connected line)
	legacyDone atomic.Bool   // legacy's import ended whole and gave up waiting for ours (waitImported)

	mu          sync.Mutex
	owned       map[string]bool          // our thread ids X Chat told us about
	importList  []string                 // conversations (newest first) the first import pages
	importSeen  map[string]bool          // conversations already in importList
	newest      map[string]xChatMark     // thread -> newest message sent to the server
	gapBusy     map[string]bool          // conversations whose gap is being repaired
	gapFrom     map[string]string        // conversation -> where its first failed gap repair started (until one succeeds)
	refreshFail map[string]time.Time     // conversation -> last failed or keyless key refresh
	refreshOK   map[string]time.Time     // conversation -> when X last answered a key refresh (none since one failed)
	pageTries   map[string]xChatPageAsks // "conv/before" -> asks of that older page whose keys X didn't answer
	refreshing  map[string]*xChatRefresh // conversation -> key refresh in flight
	keyed       map[string]bool          // threads X has a conversation key for, ours to open or not (never unset)
	trusted     map[string]bool          // thread -> what X Chat says: false = still a message request (true is never unset)
	looks       map[string]time.Time     // thread -> when X's conversation data (keys included) was last handed over
	lookWake    chan struct{}            // closed and replaced at each look
	rateUntil   time.Time                // no catch-up request before this
	downTimer   *time.Timer
	// thread -> the account's own newest read on X (emitPage sends it again after older messages)
	read  map[string]*types.ConversationRead
	upGen uint64 // bumps at each state change; a late down timer checks it
	// "thread/seq" -> what a reply quote names of a message X Chat handed over (replyPreview), the
	// newest xChatMsgCap of them; msgOrder is their order of arrival
	msgMeta  map[string]xChatMsgMeta
	msgOrder []string
	// thread -> reactions and edits whose message the server may not hold yet (hold), oldest
	// first, the newest xChatHeldCap of each thread
	held map[string][]xChatPageEvt

	// failed: the events the processor could not handle (seq -> conversation), as it hands them
	// over (persistFailed). failMu is a leaf: the processor calls persistFailed with its own locks
	// held, so nothing calls the processor under failMu.
	failMu sync.Mutex
	failed map[string]string
	// Kept by the catch-up (catchMu held): catch-ups each pending event was pending at (failTries),
	// the pending ones no retry can read (unread), and the chats this catch-up left an inbox item
	// unfinished in (hurt) or failed a key change of (keyBad).
	failTries map[string]int
	unread    map[string]bool
	hurt      map[string]bool
	keyBad    map[string]bool
	failSet   bool // the processor hands its failed events here (onConnect)
}

func newXChat(c *xConn) *xChat {
	var lib xChatLib
	var proc xChatProc
	if c != nil {
		lib, proc = newXChatLib(c.client)
	}
	return newXChatWith(c, lib, proc)
}

func newXChatWith(c *xConn, lib xChatLib, proc xChatProc) *xChat {
	return &xChat{c: c, lib: lib, proc: proc, caught: make(chan struct{}), imported: make(chan struct{}),
		owned: map[string]bool{}, importSeen: map[string]bool{}, newest: map[string]xChatMark{}, read: map[string]*types.ConversationRead{},
		gapBusy: map[string]bool{}, gapFrom: map[string]string{}, refreshFail: map[string]time.Time{}, refreshing: map[string]*xChatRefresh{},
		refreshOK: map[string]time.Time{}, pageTries: map[string]xChatPageAsks{},
		keyed: map[string]bool{}, trusted: map[string]bool{}, looks: map[string]time.Time{}, lookWake: make(chan struct{}),
		msgMeta: map[string]xChatMsgMeta{}, held: map[string][]xChatPageEvt{},
		failTries: map[string]int{}, unread: map[string]bool{}, hurt: map[string]bool{}, keyBad: map[string]bool{}}
}

// status sets the X Chat source of the account status, never after Stop.
func (x *xChat) status(st *AccountStatus) {
	if !x.c.stopping.Load() {
		x.c.setSource(xSrcXChat, st)
	}
}

// mark keeps the newest message of a thread sent to the server, and the account's own newest read
// (newer: a read of ours kept as the newest).
func (x *xChat) mark(thread string, evt types.TwitterEvent) (newer bool) {
	if r, ok := evt.(*types.ConversationRead); ok {
		if r.SenderID == "" || r.SenderID == x.c.accountID {
			x.mu.Lock()
			if old := x.read[thread]; old == nil || r.ID == "" || old.ID == "" || xSeqLess(old.ID, r.ID) {
				x.read[thread] = r
				newer = true
			}
			x.mu.Unlock()
		}
		return newer
	}
	m, ok := evt.(*types.Message)
	if !ok || m.SequenceID == "" {
		return false
	}
	ts := methods.ParseMsecTimestamp(m.Time)
	if ts.IsZero() {
		return false
	}
	x.mu.Lock()
	if old, ok := x.newest[thread]; !ok || ts.After(old.ts) {
		x.newest[thread] = xChatMark{ts: ts, seq: m.SequenceID}
	}
	x.mu.Unlock()
	return false
}

// xChatMsgCap bounds msgMeta: replies go to recent messages, and an older one goes as text alone.
const xChatMsgCap = 5000

// xChatMsgMeta: what X Chat's reply preview names of the replied-to message besides its sequence id.
type xChatMsgMeta struct {
	uuid   string // the message's own id (X Chat's message_id, the library's RequestID); "" if X gave none
	sender string // numeric user id
}

// remember keeps what a reply to this message needs: every X Chat message fetched, whether it
// goes to the server now or was sent before. Notices are not quoted.
func (x *xChat) remember(thread string, evt types.TwitterEvent) {
	if m, ok := evt.(*types.Message); ok && m.MessageData.Notice == nil {
		x.rememberMsg(thread, m.SequenceID, m.RequestID, m.MessageData.SenderID)
	}
}

func (x *xChat) rememberMsg(thread, seq, uuid, sender string) {
	if !xDigitsRe.MatchString(seq) || !xDigitsRe.MatchString(sender) {
		return
	}
	k := thread + "/" + seq
	x.mu.Lock()
	defer x.mu.Unlock()
	old, ok := x.msgMeta[k]
	if !ok {
		x.msgOrder = append(x.msgOrder, k)
		if len(x.msgOrder) > xChatMsgCap {
			delete(x.msgMeta, x.msgOrder[0])
			x.msgOrder = x.msgOrder[1:]
		}
	}
	if uuid == "" {
		uuid = old.uuid
	}
	x.msgMeta[k] = xChatMsgMeta{uuid: uuid, sender: sender}
}

// boundary: what the processor may drop of a snapshot item (reference xchat_reconnect.go:300-306:
// the newest message already bridged); all of it for a chat we have sent nothing of.
func (x *xChat) boundary(thread string) (time.Time, string) {
	x.mu.Lock()
	m, ok := x.newest[thread]
	x.mu.Unlock()
	if !ok {
		return xChatAllMessages, ""
	}
	return m.ts, m.seq
}

// keyless: no own keys, so nothing encrypted can be read or sent (CONTRACT.md §4).
func (x *xChat) keyless() bool {
	return x == nil || x.c == nil || x.c.store == nil || !x.c.store.hasOwnKeys()
}

// owns says whether a thread (ours) is an X Chat conversation.
func (x *xChat) owns(thread string) bool {
	if x == nil {
		return false
	}
	x.mu.Lock()
	o := x.owned[thread]
	x.mu.Unlock()
	return o || (x.c != nil && x.c.store != nil && x.c.store.isXChatConv(thread))
}

func (x *xChat) markOwned(thread string) {
	x.mu.Lock()
	x.owned[thread] = true
	x.mu.Unlock()
}

// isImported: the first import finished (catch-up, then one page per chat).
func (x *xChat) isImported() bool {
	return x.importDone.Load()
}

// waitCaught waits for X Chat's first catch-up (its inbox pages processed, every chat learned,
// so owns() knows every X Chat thread). true at once when X Chat is not running (no keys);
// false = the connector stopped. After xChatPace.caughtWait (a socket that never connects) it
// gives up with a Warn and answers true, so legacy is not held back for ever.
func (x *xChat) waitCaught() bool {
	ok, _ := x.waitCaughtFor()
	return ok
}

// waitCaughtFor: waitCaught, and whether the catch-up is in (false = not running or gave up).
func (x *xChat) waitCaughtFor() (ok, caught bool) {
	if x == nil || x.c == nil {
		return true, false
	}
	if !x.started.Load() {
		return !x.c.stopping.Load(), false
	}
	t := time.NewTimer(xChatPace.caughtWait)
	defer t.Stop()
	select {
	case <-x.caught:
		return !x.c.stopping.Load(), true
	case <-x.c.stop:
		return false, false
	case <-t.C:
		x.c.log.Warn().Msg("x chat first catch-up still not in; going on without it")
		return !x.c.stopping.Load(), false
	}
}

// waitImported waits for X Chat's first import (catch-up, then one page per chat); false =
// stopped, or the import was cut short (no backfill complete then: the next start imports
// again). X Chat not running (no keys) is nothing to wait for. Two stages: the first catch-up
// (at most caughtWait, as waitCaught), then the per-chat import, with no timer: it ends by
// itself on every path (each page is bounded, errors stop it). A catch-up still not in after
// caughtWait is false too: the import is not whole. importConvs then sends complete itself if
// it ends whole later in this run (legacyDone).
func (x *xChat) waitImported() bool {
	ok, caught := x.waitCaughtFor()
	if !ok {
		return false
	}
	if !caught {
		if x == nil || x.c == nil || !x.started.Load() {
			return true // X Chat never runs here: legacy's import is the whole import
		}
		// Each side stores its own flag before it reads the other's, so one of the two sends.
		x.legacyDone.Store(true)
		return x.isImported() && !x.importCut.Load() && !x.c.stopping.Load()
	}
	select {
	case <-x.imported:
	case <-x.c.stop:
		return false
	}
	return !x.importCut.Load() && !x.c.stopping.Load()
}

// endImport sends sync_progress backfill complete once per connector (legacy's importAll or
// this transport, whichever ends the first import).
func (x *xChat) endImport() {
	if !x.c.stopping.Load() && x.c.backfilled.CompareAndSwap(false, true) {
		x.c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
	}
}

// legacyEnded: legacy answered 141 (X Chat only), so legacy's import never ends. If X Chat's
// first import is already in (and whole), the import ends now; if not, importConvs ends it.
func (x *xChat) legacyEnded() {
	if x != nil && x.isImported() && !x.importCut.Load() {
		x.endImport()
	}
}

// ─── start ─────────────────────────────────────────────────────────────────

// start runs the websocket (and through it the catch-up). Once per connector, only with own
// keys, after xConn.Start (Stop's Disconnect closes the socket only once transports started).
func (x *xChat) start() {
	if x == nil || x.lib == nil || x.proc == nil || x.c.stopping.Load() || x.keyless() {
		return
	}
	if !x.started.CompareAndSwap(false, true) {
		return
	}
	// backfilled:false at begin_events (or a cut-short import before): this connector imports.
	x.fullImport.Store(!x.c.backfilled.Load())
	x.lib.SetXChatEventHandler(x.onEvent)
	x.lib.SetConversationDataCallback(x.onConvData)
	x.lib.SetXChatConnectHandler(x.onConnect)
	x.lib.SetXChatStateHandler(x.onState)
	x.lib.SetXChatGapHandler(x.onGap)
	x.lib.SetXChatRuntimeGen(xGen)
	go func() {
		// Restricted at resume: the same wait legacy takes before its first try (legacyConnect).
		if x.c.restrictedReason != "" && !x.c.sleep(xPace.restrictedWait) {
			return
		}
		// Blocks until the first connect finished, the account is restricted, the token is
		// refused for good, or Stop; the library keeps reconnecting by itself after that.
		err := x.lib.StartXChatWebsocket(x.c.libCtx())
		if err != nil && !x.c.stopping.Load() {
			x.c.log.Warn().Str("error", xErrDetail(err)).Msg("x chat websocket did not start")
			x.reportErr(err)
		}
	}()
}

// reportErr turns an X Chat failure into the account status (xClassify: only error 32 ends
// the session).
func (x *xChat) reportErr(err error) {
	kind, _, until := xClassify(err, time.Now())
	switch kind {
	case xErrToken:
		x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
	case xErrLocked, xErrSuspended, xErrNotActive:
		x.status(xRestricted(err))
	case xErrRateLimited:
		x.status(xWaiting("rate_limited", until))
	default:
		x.status(xWaiting("disconnected", time.Time{}))
	}
}

// onState: the socket's health. gen is ours (xGen); another one is a stale socket.
func (x *xChat) onState(gen uint64, st twittermeow.XChatSocketState, err error) {
	if gen != xGen || x.c.stopping.Load() {
		return
	}
	x.mu.Lock()
	x.upGen++
	g := x.upGen
	if x.downTimer != nil {
		x.downTimer.Stop()
		x.downTimer = nil
	}
	x.mu.Unlock()
	x.up.Store(st == twittermeow.XChatSocketConnected)
	switch st {
	case twittermeow.XChatSocketConnected:
		x.status(&AccountStatus{State: StateConnected})
	case twittermeow.XChatSocketBadCredentials:
		x.reportErr(err)
	default: // disconnected: reported only if it lasts (the library reconnects in 1 s first)
		if err != nil {
			if kind, _, _ := xClassify(err, time.Now()); kind != xErrOther {
				x.reportErr(err)
				return
			}
		}
		x.mu.Lock()
		x.downTimer = time.AfterFunc(xChatPace.downGrace, func() {
			x.mu.Lock()
			late := x.upGen != g
			x.mu.Unlock()
			if !late && !x.c.stopping.Load() {
				x.status(xWaiting("disconnected", time.Time{}))
			}
		})
		x.mu.Unlock()
	}
}

// ─── catch-up (first connect and every reconnect) ──────────────────────────

// onConnect: the reference's reconnect catch-up (connector/xchat_reconnect.go). Pages the
// inbox from the last sequence id the server got (all of it the first time), lets the
// processor decrypt and hand each event to onEvent, then releases the live events the socket
// held meanwhile. An error makes the library drop this socket and reconnect with backoff.
func (x *xChat) onConnect(ctx context.Context, drain twittermeow.XChatLiveDrain) (err error) {
	x.catchMu.Lock()
	defer x.catchMu.Unlock()
	if x.c.stopping.Load() {
		return errors.New("x connector stopped")
	}
	if !x.waitRate(ctx) {
		return errors.New("x chat catch-up stopped")
	}
	// published: the checkpoint the server has, the saved one and nothing else (the reference
	// asks from its saved value too, connector/client.go:345-360). Never the processor's own
	// mark: that runs ahead of the save while an event is held back, and asking from it would
	// skip what was held. What comes a second time is dropped by seen. The processor's mark is
	// capped back to it whatever happens (reference xchat_reconnect.go:432-437), so no later
	// save runs past events a failed catch-up never fetched ("" resets it: the whole inbox again).
	published := x.c.stateValue(xChatStateSeq)
	if x.fullImport.Load() && !x.caughtUp.Load() {
		// First import (backfilled false): from the start of the inbox (snapshot), even with a
		// checkpoint saved by an import that was cut short, or its chats never get their page.
		published = ""
	}
	x.proc.SetSequenceIDCallback(nil) // nothing is saved while the catch-up runs
	defer func() {
		x.proc.CapHandledSequenceID(published)
		x.proc.SetSequenceIDCallback(func(seq string) {
			if seq != "" && !x.c.stopping.Load() {
				x.c.saveState(xChatStateSeq, seq)
			}
		})
	}()

	if !x.failSet {
		// The processor keeps a failed event pending only with this set (reference
		// connector/client.go:788 restoreXChatFailedEvents, before the first connection): a delta
		// page then goes on past it, and the checkpoint waits for it. Held in memory: the
		// checkpoint never passes a pending event, so after a restart the catch-up asks for it again.
		x.failSet = x.proc.SetFailedEventPersistence(nil, x.persistFailed) == nil
	}
	clear(x.hurt)
	clear(x.keyBad)
	start := x.failedNow()
	pull := ""
	if published != "" {
		pull = x.c.stateValue(xChatStatePull)
	}
	asked := published
	got, err := x.catchUp(ctx, published, pull)
	if err != nil {
		if ctx.Err() == nil && !x.c.stopping.Load() {
			x.c.log.Warn().Str("error", xErrDetail(err)).Msg("x chat catch-up failed")
			x.catchUpErr(err)
		}
		return xQuiet{err} // the library logs it, and hands it to onState
	}
	if published != "" && got.snapshot {
		// X answered the whole inbox though asked for what came after the checkpoint: every
		// chat is paged again. Said, so a release can count it.
		if pull != "" {
			x.c.log.Warn().Msg("x chat catch-up got the whole inbox, not what came after the checkpoint; asked with X's pull version")
		} else {
			x.c.log.Warn().Msg("x chat catch-up got the whole inbox, not what came after the checkpoint; asked with the library's pull version")
		}
	}
	maxSeq := got.seq
	reached := published
	if xSeqLess(reached, maxSeq) {
		reached = maxSeq
	}
	x.reached.Store(reached) // before the drain: a held live event may ask for a gap repair
	x.settleFailed(start)    // before the drain too: nothing else feeds the processor meanwhile
	if err = drain(nil); err != nil {
		return err
	}
	// Saved only after the drain and only when nothing is held back (failed events,
	// unresolved gaps), like the reference (xchat_reconnect.go:515-521), the pull version with
	// the sequence id in one save.
	checkpoint := "held"
	if !x.proc.SequenceCheckpointBlocked() {
		checkpoint = "unchanged"
		save := map[string]string{xChatStatePull: got.pull}
		if xSeqLess(published, maxSeq) {
			save[xChatStateSeq] = maxSeq
			published = maxSeq
			checkpoint = "saved"
		}
		x.c.saveStates(save)
	}
	x.connected(ctx, asked, got, checkpoint)
	first := false
	x.caughtOnce.Do(func() { first = true; x.caughtUp.Store(true); close(x.caught) })
	if first {
		go x.importConvs()
	}
	x.c.maybeCookieUpdate()
	return nil
}

// importConvs is the second half of the first import (backfilled false at start): one page
// (50) of each chat the first catch-up found, newest chat first, through the account's shared
// import gate (legacy's and X Chat's import requests are one stream: one request per 3-6 s,
// CONTRACT §7), with legacy importConv's error rules. The snapshot pages only carry a chat's
// newest few events; this brings the rest of a page, as history. Then imported closes, also
// when cut short (nothing may hang on it), and complete is sent here when legacy will never
// send it (X Chat only account) and the import is whole.
func (x *xChat) importConvs() {
	defer func() {
		x.c.setSource(xSrcChatImport, nil) // its rate-limit waits end with it
		x.importDone.Store(true)
		close(x.imported)
		if (x.c.legacyOff.Load() || x.legacyDone.Load()) && !x.importCut.Load() {
			// legacyEnded covers a 141 that comes after this point.
			x.endImport()
		}
	}()
	x.mu.Lock()
	list := x.importList
	x.importList, x.importSeen = nil, nil
	x.mu.Unlock()
	if !x.fullImport.Load() {
		return // already imported (begin_events backfilled true): the catch-up was all
	}
	skips := 0
	for _, conv := range list {
		ok, skipped := x.importConv(conv)
		if !ok {
			x.importCut.Store(true)
			return
		}
		if !skipped {
			skips = 0
			continue
		}
		if skips++; skips >= xChatPace.importSkips {
			x.c.log.Warn().Int("skipped", skips).Msg("x chat import ended: chats failing in a row")
			x.importCut.Store(true)
			return
		}
	}
}

// importConv fetches one chat's newest page. ok false = stop the import (stopped, the account
// needs the user, restricted, or rate limited past xPace.rateTries); skipped = this chat
// failed otherwise.
func (x *xChat) importConv(conv string) (ok, skipped bool) {
	thread := xThreadID(conv)
	if !xValidThread(thread) || !x.member(thread) {
		return true, false
	}
	for tries := 0; ; tries++ {
		if !x.c.importGate(xPace.convGap) {
			return false, false
		}
		pg, err := x.convPage(x.c.libCtx(), conv, "", xPace.importCount)
		if err == nil {
			if tries > 0 {
				x.c.setSource(xSrcChatImport, nil)
			}
			x.emitPage(thread, pg.evs, "", "", true, true)
			return true, false
		}
		if x.c.stopping.Load() {
			return false, false
		}
		kind, _, until := xClassify(err, time.Now())
		switch kind {
		case xErrRateLimited:
			// The import's own wait (its own source: legacy's import ending must not hide it): the socket stays up.
			if until.IsZero() {
				until = time.Now().Add(xChatPace.rateWait)
			}
			if tries+1 >= xPace.rateTries {
				x.c.log.Warn().Msg("x chat import still rate limited; it ends here, unfinished")
				return false, false
			}
			x.c.setSource(xSrcChatImport, xWaiting("rate_limited", until))
			if !x.c.sleep(time.Until(until)) {
				return false, false
			}
			continue
		case xErrToken:
			x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
			return false, false
		case xErrLocked, xErrSuspended:
			x.status(xRestricted(err))
			return false, false
		}
		x.c.log.Info().Str("error", xErrDetail(err)).Msg("x chat conversation skipped at import")
		return true, true
	}
}

// emitPage sends a conversation page's events after prev and before cur ("" = no bound).
// once: each event goes out once (seen "xc:"+seq, shared with the live path); fetch_history
// sends what it is asked for again (the server's external_id drops repeats). Group renames
// inside a page are history: never sent as the current name. Reactions, edits and deletes go
// after the messages (emitChanges). The account's own reads on the page are kept with the
// inbox's (mark, newer only), and its newest goes after the page's messages whenever the page sent
// one or brought a newer read: the server keeps it for the chat (059), so a message older than it
// that comes later is read too. Anyone else's read on a page goes nowhere (the server takes only
// read_self). It gives the messages sent.
func (x *xChat) emitPage(thread string, evs []xChatPageEvt, prev, cur string, history, once bool) int {
	cx := x.convCtx(thread, history)
	n := 0
	var changes []xChatPageEvt
	newer := false
	here := map[string]bool{}
	for _, e := range evs {
		x.remember(thread, e.evt)
		if prev != "" && !xSeqLess(prev, e.seq) {
			continue
		}
		if cur != "" && !xSeqLess(e.seq, cur) {
			continue
		}
		if _, ok := e.evt.(*types.ConversationRead); ok {
			newer = x.mark(thread, e.evt) || newer
			continue
		}
		if xChatIsChange(e.evt) {
			changes = append(changes, e)
			continue
		}
		here[e.seq] = true
		if once && e.seq != "" && !x.c.seen.add("xc:"+e.seq) {
			continue
		}
		for _, o := range xConvEvent(cx, e.evt) {
			if _, ok := o.Payload.(*ChatState); ok {
				continue
			}
			if o.Type == EvMessage {
				n++
			}
			x.c.emitOut(o)
		}
		x.mark(thread, e.evt)
	}
	x.emitChanges(cx, thread, changes, here)
	x.mu.Lock()
	r := x.read[thread]
	x.mu.Unlock()
	if (n > 0 || newer) && r != nil {
		for _, o := range xConvEvent(cx, r) {
			x.c.emitOut(o)
		}
	}
	return n
}

// emitChanges sends a page's reactions, edits and deletes after its messages, oldest first: the
// server drops a reaction or an edit for a message it doesn't hold yet (chatIngest), and keeps a
// sender's last reaction. Each goes once (seen "xc:"+seq, shared with the live path), even when
// fetch_history asks for the page again: an old reaction sent again would undo a newer one. The
// changes held for a message in this page's bounds (here) go again with them, in order.
func (x *xChat) emitChanges(cx xConvCtx, thread string, page []xChatPageEvt, here map[string]bool) {
	var out []xChatPageEvt
	x.mu.Lock()
	if hs := x.held[thread]; len(hs) > 0 {
		keep := hs[:0:0]
		for _, h := range hs {
			if here[xChatChangeTarget(h.evt)] {
				out = append(out, h)
			} else {
				keep = append(keep, h)
			}
		}
		if len(keep) > 0 {
			x.held[thread] = keep
		} else {
			delete(x.held, thread)
		}
	}
	x.mu.Unlock()
	var fresh []xChatPageEvt
	for _, e := range page {
		if e.seq == "" || x.c.seen.add("xc:"+e.seq) {
			fresh = append(fresh, e)
		}
	}
	out = append(out, fresh...)
	slices.SortStableFunc(out, func(a, b xChatPageEvt) int {
		switch {
		case xSeqLess(a.seq, b.seq):
			return -1
		case xSeqLess(b.seq, a.seq):
			return 1
		}
		return 0
	})
	out = slices.CompactFunc(out, func(a, b xChatPageEvt) bool { return a.seq != "" && a.seq == b.seq })
	for _, e := range out {
		for _, o := range xConvEvent(cx, e.evt) {
			x.c.emitOut(o)
		}
	}
	for _, e := range fresh {
		x.hold(thread, e)
	}
}

// xChatHeldCap bounds a thread's held changes (hold): the oldest go first.
const xChatHeldCap = 100

// xChatIsChange: a reaction, an edit or a delete, the events that change a message sent before.
func xChatIsChange(evt types.TwitterEvent) bool {
	switch evt.(type) {
	case *types.MessageReactionCreate, *types.MessageReactionDelete, *types.MessageEdit, *types.MessageDelete:
		return true
	}
	return false
}

// xChatChangeTarget: the message a reaction or an edit names, "" for anything else (or a target
// that isn't a sequence id: xConvReaction and xConvEdit skip those). A delete is never held: the
// server keeps it whether it holds the message or not.
func xChatChangeTarget(evt types.TwitterEvent) string {
	var t string
	switch e := evt.(type) {
	case *types.MessageReactionCreate:
		t = e.MessageID
	case *types.MessageReactionDelete:
		t = e.MessageID
	case *types.MessageEdit:
		t = e.MessageData.ID
	}
	if !xDigitsRe.MatchString(t) {
		return ""
	}
	return t
}

// hold keeps a reaction or an edit just sent whose message wasn't fetched here: the server may not
// hold it yet and then drops the change (an older page, or one the import didn't reach, brings
// it). emitChanges sends it again after that message. Once one change of a message is held, the
// later ones are too, so they go again in order. A restart forgets them, and history forgets a
// thread's at its first message.
func (x *xChat) hold(thread string, e xChatPageEvt) {
	t := xChatChangeTarget(e.evt)
	if t == "" || e.seq == "" {
		return
	}
	x.mu.Lock()
	defer x.mu.Unlock()
	hs := x.held[thread]
	_, known := x.msgMeta[thread+"/"+t]
	if known && !slices.ContainsFunc(hs, func(h xChatPageEvt) bool { return xChatChangeTarget(h.evt) == t }) {
		return
	}
	if slices.ContainsFunc(hs, func(h xChatPageEvt) bool { return h.seq == e.seq }) {
		return
	}
	hs = append(hs, e)
	if len(hs) > xChatHeldCap {
		hs = hs[len(hs)-xChatHeldCap:]
	}
	x.held[thread] = hs
}

// catchUpErr reports a catch-up failure; a rate limit also holds the next one back.
func (x *xChat) catchUpErr(err error) {
	kind, _, until := xClassify(err, time.Now())
	if kind == xErrRateLimited {
		// At least rateWait (5 min), even when X names an earlier reset (sidecar-review.md part 4).
		if floor := time.Now().Add(xChatPace.rateWait); until.Before(floor) {
			until = floor
		}
		x.mu.Lock()
		x.rateUntil = until
		x.mu.Unlock()
	}
	if kind != xErrOther {
		x.reportErr(err)
	}
}

// waitRate waits out a rate limit X gave the last catch-up; false = ctx ended or stopped.
func (x *xChat) waitRate(ctx context.Context) bool {
	x.mu.Lock()
	until := x.rateUntil
	x.mu.Unlock()
	return x.wait(ctx, time.Until(until))
}

// wait sleeps d unless ctx ends or the connector stops; false then.
func (x *xChat) wait(ctx context.Context, d time.Duration) bool {
	if d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		select {
		case <-t.C:
		case <-ctx.Done():
			return false
		case <-x.c.stop:
			return false
		}
	}
	return ctx.Err() == nil && !x.c.stopping.Load()
}

// pageGate: the pause before an inbox page after the first, and the read budget.
func (x *xChat) pageGate(ctx context.Context) bool {
	if !x.wait(ctx, jitter(xChatPace.pageGap, 1.0/3)) {
		return false
	}
	if x.c.sg == nil {
		return true
	}
	quit := make(chan struct{})
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-ctx.Done():
		case <-x.c.stop:
		case <-done:
			return
		}
		close(quit)
	}()
	return x.c.sg.WaitRead(quit)
}

// catchUp pages the inbox (reference xchat_reconnect.go runXChatReconnectCatchup) from
// published ("" = a snapshot of the whole inbox, newest chat first). It saves nothing: it gives
// the sequence id the caller saves once the held live events are drained too.
//
// Bounded: a delta (events since the checkpoint) stops at xChatPace.deltaPages, and gives the
// position it reached, so the next catch-up goes on from there. A snapshot stops at
// snapshotPages (5,000 chats); the chats past it are not paged again (the next catch-up is a
// delta): they come in when they next have news, or by fetch_history.
//
// pull is the message_pull_version X gave with the checkpoint ("" = the library's own). Asked
// with the library's, every reconnect on 0.3.47 got the whole inbox though the checkpoint was
// current; the reference saves X's and sends it back (xchat_reconnect.go:109-139), so this does.
func (x *xChat) catchUp(ctx context.Context, published, pull string) (xCaught, error) {
	vars := payload.NewInitialXChatPageQueryVariables(published)
	if v, err := strconv.Atoi(pull); err == nil {
		vars.MessagePullVersion = &v
	}
	page, err := xChatCall(ctx, func(ctx context.Context) (response.XChatInboxPage, error) {
		r, err := x.lib.GetInitialXChatPage(x.c.libLog.WithContext(ctx), vars)
		if err != nil {
			return response.XChatInboxPage{}, err
		}
		if r == nil {
			return response.XChatInboxPage{}, errors.New("x chat inbox answer empty")
		}
		if len(r.Errors) > 0 {
			return response.XChatInboxPage{}, r.Errors[0]
		}
		return r.Data.GetInboxPage, nil
	})
	if err != nil {
		return xCaught{}, err
	}
	got := xCaught{snapshot: page.MessageEventsCursor == nil}
	maxSeq := ""
	seen := map[string]bool{}
	for pages := 1; ; pages++ {
		if err := x.page(ctx, &page); err != nil {
			return xCaught{}, err
		}
		got.pages = pages
		if s := ptr.Val(page.MaxUserSequenceID); xSeqLess(maxSeq, s) {
			maxSeq = s
		}
		if v := page.MessagePullVersion; v != nil {
			got.pull = strconv.Itoa(*v) // the newest page's, as the reference keeps it
		}
		next, done, err := xChatNextCursor(&page)
		if err != nil {
			return xCaught{}, err
		}
		if done {
			break
		}
		key := next.MaxLocalSequenceID + "|" + next.CursorId + "|" + next.GraphSnapshotId
		if seen[key] {
			return xCaught{}, errors.New("x chat inbox cursor did not move")
		}
		seen[key] = true
		delta := page.MessageEventsCursor != nil
		if delta && pages >= xChatPace.deltaPages {
			x.c.log.Warn().Int("pages", pages).Msg("x chat catch-up page cap reached; the rest at the next one")
			// The position reached, not the account's newest (MaxUserSequenceID): saving that
			// would skip the events past the cap for good.
			maxSeq = next.MaxLocalSequenceID
			break
		}
		if !delta && pages >= xChatPace.snapshotPages {
			x.c.log.Warn().Int("pages", pages).Msg("x chat inbox page cap reached; older chats not paged")
			break
		}
		if !x.pageGate(ctx) {
			return xCaught{}, errors.New("x chat catch-up stopped")
		}
		page, err = xChatCall(ctx, func(ctx context.Context) (response.XChatInboxPage, error) {
			r, err := x.lib.GetInboxPageRequest(x.c.libLog.WithContext(ctx), payload.NewInboxPageRequestQueryVariables(next))
			if err != nil {
				return response.XChatInboxPage{}, err
			}
			if r == nil {
				return response.XChatInboxPage{}, errors.New("x chat inbox answer empty")
			}
			if len(r.Errors) > 0 {
				return response.XChatInboxPage{}, r.Errors[0]
			}
			return r.Data.GetInboxPage, nil
		})
		if err != nil {
			return xCaught{}, err
		}
	}
	got.seq = maxSeq
	return got, nil
}

// xCaught is where a catch-up got to.
type xCaught struct {
	seq      string // the sequence id to save
	pull     string // X's message_pull_version, from the newest page that gave one ("" none)
	snapshot bool   // X answered the whole inbox (a snapshot), not the events after the checkpoint
	pages    int    // inbox pages it handled
}

// connected says how a catch-up went, in the one info line the server keeps (logScrub.ts): an X
// drop that heals inside downGrace sends no state, so on 0.3.48 a reconnect left no trace.
// catchup: first (no checkpoint asked from), delta or snapshot; checkpoint: saved, unchanged or
// held (with what holds it); down_s: since the last live socket ended. The library ends ctx
// with that socket (websocket.go runConnection: readCtx), so when it ends is noted for the next.
func (x *xChat) connected(ctx context.Context, asked string, got xCaught, checkpoint string) {
	kind := "delta"
	if asked == "" {
		kind = "first"
	} else if got.snapshot {
		kind = "snapshot"
	}
	ev := x.c.log.Info().Str("catchup", kind).Int("pages", got.pages).Str("checkpoint", checkpoint)
	if checkpoint == "held" {
		failed, chats, gaps, _ := x.proc.CheckpointBlockers()
		ev = ev.Int("failed", failed).Int("failed_chats", chats).Int("gaps", gaps)
	}
	if d := x.dropped.Swap(0); d != 0 {
		ev = ev.Int64("down_s", int64(xChatNow().Sub(time.UnixMilli(d))/time.Second))
	}
	ev.Msg("x chat connected")
	context.AfterFunc(ctx, func() { x.dropped.Store(xChatNow().UnixMilli()) })
}

// page feeds one inbox page to the processor: a delta page (events since the checkpoint) or a
// snapshot page (the newest few events of up to 20 chats).
func (x *xChat) page(ctx context.Context, page *response.XChatInboxPage) error {
	if page.ErrorCode != "" {
		return errors.New("x chat inbox error " + page.ErrorCode)
	}
	if len(page.Errors) > 0 {
		return errors.New("x chat inbox page has errors")
	}
	if page.MessageEventsCursor != nil { // delta
		if err := x.proc.RetryFailedEventPersistence(ctx); err != nil {
			return err
		}
		// An event it can't handle stays pending and the rest of the page goes on (failure
		// persistence, onConnect); settleFailed decides what becomes of it.
		err := x.proc.ProcessEncodedMessageEvents(ctx, page.EncodedMessageEvents)
		x.classify(ctx, "", page.EncodedMessageEvents)
		return err
	}
	if err := x.proc.RetryFailedEventPersistence(ctx); err != nil {
		return err
	}
	collect := x.fullImport.Load() && !x.caughtUp.Load()
	for i := range page.Items {
		item := &page.Items[i]
		if item.ConversationUnavailable {
			continue
		}
		conv := item.ConversationDetail.ConversationID
		if conv == "" {
			x.c.log.Warn().Msg("x chat inbox item without a conversation id; skipped")
			continue
		}
		if !x.learn(item) {
			continue // not a member: never fed
		}
		thread := xThreadID(conv)
		if collect {
			x.mu.Lock()
			if !x.importSeen[thread] {
				x.importSeen[thread] = true
				x.importList = append(x.importList, conv)
			}
			x.mu.Unlock()
		}
		keyErr := x.proc.ProcessKeyChangeEvents(ctx, item)
		if keyErr != nil {
			x.proc.MarkConversationGapUnresolved(conv)
			x.keyBad[conv] = true
		}
		ts, seq := x.boundary(thread)
		if err := x.proc.ProcessMessageAndReadEvents(ctx, item, ts, seq); err != nil {
			if ctx.Err() != nil || x.c.stopping.Load() {
				return err
			}
			// One event it can't handle must not fail the catch-up (it did, every time: Leo's Mac
			// log 23 Dec). What stopped the item stays pending for settleFailed, so the item's
			// failures are not resolved here (that would drop them).
			if err := x.isolate(ctx, item, ts, seq, err); err != nil {
				return err
			}
			continue
		}
		if keyErr == nil {
			if err := x.proc.ResolveInboxItemFailures(ctx, item); err != nil {
				return err
			}
			if x.proc.ConversationGapUnresolved(conv) {
				if err := x.repairGap(ctx, conv); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// persistFailed: the processor's failed events, as it saves them (failMu is a leaf: the
// processor is never called from here).
func (x *xChat) persistFailed(_ context.Context, m map[string]string) error {
	x.failMu.Lock()
	x.failed = maps.Clone(m)
	x.failMu.Unlock()
	return nil
}

// failedNow: the events the processor holds as failed, seq -> conversation.
func (x *xChat) failedNow() map[string]string {
	x.failMu.Lock()
	defer x.failMu.Unlock()
	return maps.Clone(x.failed)
}

// classify marks the pending events among encoded that no retry can read (unreadable). conv
// names an inbox item's chat for events that leave it out ("" on a delta page: they carry it).
func (x *xChat) classify(ctx context.Context, conv string, encoded []string) {
	pending := x.failedNow()
	if len(pending) == 0 {
		return
	}
	for _, e := range encoded {
		evt, err := twittermeow.DecodeMessageEvent(e)
		if err != nil {
			continue
		}
		if ptr.Val(evt.ConversationId) == "" {
			evt.ConversationId = ptr.Ptr(conv)
		}
		seq := ptr.Val(evt.SequenceId)
		if _, ok := pending[seq]; ok && !x.unread[seq] && x.unreadable(ctx, evt) {
			x.unread[seq] = true
		}
	}
}

// unreadable: a message the processor fails on for good, as its decrypt does it
// (processMessageCreateEvent): contents that don't decrypt with the key we hold for their
// version (Leo's Mac log 23 Dec: "secretbox decrypt failed"), plaintext that doesn't parse, user
// metadata without contents. A key we don't hold yet is not that: a refresh may bring it.
func (x *xChat) unreadable(ctx context.Context, evt *payload.MessageEvent) bool {
	if evt.Detail == nil {
		return false
	}
	mce := evt.Detail.MessageCreateEvent
	if mce == nil || !crypto.SupportsContentsEncryption(mce) {
		return false
	}
	kv := ptr.Val(mce.ConversationKeyVersion)
	if len(mce.Contents) == 0 {
		return kv != "" && mce.IsUserMetadata()
	}
	if kv == "" {
		_, err := crypto.ParseMessageEntryContentsBytes(mce.Contents)
		return err != nil
	}
	key, err := x.c.store.GetConversationKey(ctx, ptr.Val(evt.ConversationId), kv)
	if err != nil || key == nil || len(key.Key) == 0 {
		return false
	}
	ck, err := crypto.MessageContentsKey(key.Key, evt, mce)
	if err != nil {
		return true
	}
	if mce.IsUserMetadata() {
		_, err = crypto.DecryptUserMetadataBytes(mce.Contents, ck)
	} else {
		_, err = crypto.DecryptMessageEntryContentsBytes(mce.Contents, ck)
	}
	return err != nil
}

// isolate finishes an inbox item the processor stopped at an event (it stops at the first one
// it can't handle, and leaves the rest of the item, read events too): again without that event,
// until the rest goes through. What it left out stays pending for settleFailed. An error only
// when the catch-up is stopping.
func (x *xChat) isolate(ctx context.Context, item *response.XChatInboxItem, ts time.Time, seq string, err error) error {
	conv := item.ConversationDetail.ConversationID
	x.hurt[conv] = true
	x.c.log.Warn().Str("conversation", xThreadID(conv)).Str("error", xErrDetail(err)).
		Msg("x chat inbox item stopped at an event; going on without it")
	msgs := slices.Concat(item.LatestMessageEvents, item.EncodedMessageEvents)
	if item.LatestNotifiableMessageCreateEvent != "" {
		msgs = append(msgs, item.LatestNotifiableMessageCreateEvent)
	}
	var msgSeqs, readSeqs []string
	for _, e := range msgs {
		if evt, err := twittermeow.DecodeMessageEvent(e); err == nil && (evt.Detail == nil || evt.Detail.ConversationKeyChangeEvent == nil) {
			msgSeqs = append(msgSeqs, ptr.Val(evt.SequenceId))
		}
	}
	for _, r := range item.LatestReadEventsPerParticipant {
		if evt, err := twittermeow.DecodeMessageEvent(r.LatestMarkConversationReadEvent); err == nil {
			readSeqs = append(readSeqs, ptr.Val(evt.SequenceId))
		}
	}
	drop := map[string]bool{}
	for range len(msgSeqs) + len(readSeqs) + 1 {
		stop := x.stoppedAt(msgSeqs, readSeqs, drop)
		if stop == "" {
			break // nothing pending stopped it (an event that doesn't decode): the rest went through
		}
		drop[stop] = true
		err = x.proc.ProcessMessageAndReadEvents(ctx, xChatItemWithout(item, drop), ts, seq)
		if err == nil {
			break
		}
		if ctx.Err() != nil || x.c.stopping.Load() {
			return err
		}
	}
	x.classify(ctx, conv, msgs)
	return nil
}

// stoppedAt: the event an item stopped at, the pending message with the smallest sequence id
// not yet left out (the processor goes in that order, and clears each it handles), else the
// smallest pending read event; "" for none.
func (x *xChat) stoppedAt(msgs, reads []string, drop map[string]bool) string {
	pending := x.failedNow()
	for _, seqs := range [][]string{msgs, reads} {
		stop := ""
		for _, s := range seqs {
			if _, ok := pending[s]; ok && !drop[s] && (stop == "" || xSeqLess(s, stop)) {
				stop = s
			}
		}
		if stop != "" {
			return stop
		}
	}
	return ""
}

// xChatItemWithout: the item without the events whose sequence id is in drop (one that doesn't
// decode stays: the processor deals with it as before).
func xChatItemWithout(item *response.XChatInboxItem, drop map[string]bool) *response.XChatInboxItem {
	dropped := func(e string) bool {
		evt, err := twittermeow.DecodeMessageEvent(e)
		return err == nil && drop[ptr.Val(evt.SequenceId)]
	}
	out := *item
	out.LatestMessageEvents = slices.DeleteFunc(slices.Clone(item.LatestMessageEvents), dropped)
	out.EncodedMessageEvents = slices.DeleteFunc(slices.Clone(item.EncodedMessageEvents), dropped)
	if dropped(item.LatestNotifiableMessageCreateEvent) {
		out.LatestNotifiableMessageCreateEvent = ""
	}
	out.LatestReadEventsPerParticipant = slices.DeleteFunc(slices.Clone(item.LatestReadEventsPerParticipant), func(r response.XChatParticipantReadEvent) bool {
		return dropped(r.LatestMarkConversationReadEvent)
	})
	return &out
}

// settleFailed, after a catch-up went through: each failed event the processor still holds is
// asked for again by the next catch-ups (the checkpoint waits for it), up to xChatPace.failTries
// of them; one no retry can read is given up at once. Given up, it no longer holds the
// checkpoint (SequenceCheckpointBlocked), and nor does a chat it alone left unresolved: the
// catch-up moves past it, never failing on it again. start: what was held when the catch-up began.
func (x *xChat) settleFailed(start map[string]string) {
	pending := x.failedNow()
	keep := map[string]string{}
	gave := 0
	for seq, conv := range pending {
		x.failTries[seq]++
		if !x.unread[seq] && x.failTries[seq] < xChatPace.failTries {
			keep[seq] = conv
			continue
		}
		gave++
		x.c.log.Warn().Str("conversation", xThreadID(conv)).Str("seq", seq).Bool("unreadable", x.unread[seq]).
			Int("tries", x.failTries[seq]).Msg("x chat event given up")
	}
	for seq := range x.failTries {
		if _, ok := keep[seq]; !ok {
			delete(x.failTries, seq)
			delete(x.unread, seq)
		}
	}
	if gave > 0 {
		if err := x.proc.SetFailedEventPersistence(keep, x.persistFailed); err != nil {
			x.c.log.Warn().Str("error", xErrDetail(err)).Msg("x chat failed events not settled")
			return
		}
		x.failMu.Lock()
		x.failed = maps.Clone(keep)
		x.failMu.Unlock()
	}
	held := map[string]bool{}
	for _, conv := range keep {
		held[conv] = true
	}
	chats := maps.Clone(x.hurt)
	for _, m := range []map[string]string{start, pending} {
		for _, conv := range m {
			chats[conv] = true
		}
	}
	for conv := range chats {
		if !held[conv] && !x.keyBad[conv] && x.proc.ConversationGapUnresolved(conv) {
			x.proc.MarkConversationCaughtUp(conv)
		}
	}
}

// xChatNextCursor is the next inbox page's cursor (reference connector/client.go:690-725).
func xChatNextCursor(p *response.XChatInboxPage) (*payload.XChatCursor, bool, error) {
	if c := p.MessageEventsCursor; c != nil {
		if c.PullFinished {
			return nil, true, nil
		}
		if c.MaxLocalSequenceID == "" {
			return nil, false, errors.New("x chat delta page without a cursor")
		}
		return &payload.XChatCursor{MaxLocalSequenceID: c.MaxLocalSequenceID}, false, nil
	}
	c := p.InboxCursor
	if c.PullFinished || c.CursorID == "" {
		return nil, true, nil
	}
	if c.GraphSnapshotID == "" {
		return nil, false, errors.New("x chat inbox page without a snapshot id")
	}
	return &payload.XChatCursor{CursorId: c.CursorID, GraphSnapshotId: c.GraphSnapshotID}, false, nil
}

// xChatCall runs one library request with its own time budget (xChatPace.callTimeout), answered
// by that deadline even if the library sleeps between retries past it (xBounded).
func xChatCall[T any](ctx context.Context, f func(context.Context) (T, error)) (T, error) {
	cctx, cancel := context.WithTimeout(ctx, xChatPace.callTimeout)
	defer cancel()
	return xBounded(cctx, f)
}

// xSeqLess compares two sequence ids (digits): by length, then text; "" is the smallest.
func xSeqLess(a, b string) bool {
	if len(a) != len(b) {
		return len(a) < len(b)
	}
	return a < b
}

// ─── what X Chat tells us about a conversation ─────────────────────────────

// onConvData: the library fetched a conversation's data, keys included, and stored the keys it
// carried for us. In v0.2612.0 this is called from RefreshConversationKeys alone
// (xchat_send.go:308-330: after the key events are worked through, on a goroutine of its own);
// the token fetches (includeKeys=false) never call it. send relies on that: this look is what
// says "X has no key for this chat" (x_chat_send.go route). Check it again at a library bump.
func (x *xChat) onConvData(_ context.Context, conv string, item *response.XChatInboxItem) {
	if item == nil || x.c.stopping.Load() {
		return
	}
	if item.ConversationDetail.ConversationID == "" {
		item.ConversationDetail.ConversationID = conv
	}
	x.learn(item)
	thread := xThreadID(conv)
	if !xValidThread(thread) || xThreadID(item.ConversationDetail.ConversationID) != thread {
		return
	}
	x.mu.Lock()
	x.looks[thread] = time.Now()
	close(x.lookWake)
	x.lookWake = make(chan struct{})
	x.mu.Unlock()
}

// xChatItemFacts reads two things X says about a conversation in its inbox item or its
// conversation data. keyed: X has a conversation key for it (it lists a key change, or one of its
// events is a key change or a message sealed with a key version). trusted: false = still a
// message request, nil = the item doesn't say; it is the IsTrusted of the latest event that
// carries one (reference connector/chatsync.go xchatInboxItemTrust). An event that doesn't
// decode says nothing.
func xChatItemFacts(item *response.XChatInboxItem) (keyed bool, trusted *bool) {
	defer func() { _ = recover() }() // X's bytes: a decoder that trips says nothing more
	if item == nil {
		return false, nil
	}
	keyed = len(item.LatestConversationKeyChangeEvents) > 0
	seq := ""
	read := func(enc string) {
		evt, err := twittermeow.DecodeMessageEvent(enc)
		if err != nil || evt == nil {
			return
		}
		if d := evt.Detail; d != nil {
			if d.ConversationKeyChangeEvent != nil {
				keyed = true
			}
			if mce := d.MessageCreateEvent; mce != nil && ptr.Val(mce.ConversationKeyVersion) != "" {
				keyed = true
			}
		}
		if evt.IsTrusted == nil {
			return
		}
		s := ptr.Val(evt.SequenceId)
		if trusted != nil && seq != "" && (s == "" || xSeqLess(s, seq)) {
			return // older than the one already read
		}
		v := *evt.IsTrusted
		trusted, seq = &v, s
	}
	for _, list := range [][]string{item.LatestMessageEvents, item.EncodedMessageEvents, item.LatestConversationKeyChangeEvents} {
		for _, enc := range list {
			read(enc)
		}
	}
	if item.LatestNotifiableMessageCreateEvent != "" {
		read(item.LatestNotifiableMessageCreateEvent)
	}
	return keyed, trusted
}

// note keeps what X Chat said about a thread: keyed (never unset) and trust (true is never unset,
// as the reference's applyXChatTrustToChatInfo: a chat accepted once stays accepted).
func (x *xChat) note(thread string, keyed bool, trusted *bool) {
	if !keyed && trusted == nil {
		return
	}
	x.mu.Lock()
	if keyed {
		x.keyed[thread] = true
	}
	if trusted != nil && !x.trusted[thread] {
		x.trusted[thread] = *trusted
	}
	x.mu.Unlock()
}

// isKeyed: X has a conversation key for this thread, as far as this process or the key store knows.
func (x *xChat) isKeyed(thread string) bool {
	x.mu.Lock()
	k := x.keyed[thread]
	x.mu.Unlock()
	return k || x.c.store.hasConvKey(thread) || x.c.store.hasKeyNotForUs(thread)
}

// trust: what X Chat said about a thread's trust; said = false when it said nothing.
func (x *xChat) trust(thread string) (trusted, said bool) {
	x.mu.Lock()
	trusted, said = x.trusted[thread]
	x.mu.Unlock()
	return trusted, said
}

// learn keeps a conversation's users, membership and name; sends new contacts and the group
// name. false = we are not a member (or the id isn't one we understand): never fed.
func (x *xChat) learn(item *response.XChatInboxItem) bool {
	d := &item.ConversationDetail
	thread := xThreadID(d.ConversationID)
	if !xValidThread(thread) {
		return false
	}
	self := x.c.accountID
	users := map[string]*types.User{}
	in, out := false, false
	for _, list := range [][]response.XChatUserResult{d.ParticipantsResults, d.GroupMembersResults, d.GroupAdminsResults} {
		for _, r := range list {
			if r.Result != nil {
				if u := twittermeow.ConvertXChatUserToUser(r.Result); u != nil && u.IDStr != "" {
					users[u.IDStr] = u
				}
			}
			if xChatResultID(r) == self {
				in = true
			}
		}
	}
	removed := map[string]bool{}
	for _, r := range d.GroupRemovedUsers {
		if xChatResultID(r) == self {
			out = true
		}
		removed[xChatResultID(r)] = true
	}
	member := false
	var members []string // the group's member ids when X Chat listed them (nil: keep the last list)
	if xIsGroup(thread) {
		lists := len(d.ParticipantsResults) + len(d.GroupMembersResults) + len(d.GroupAdminsResults)
		member = (in && !out) || (lists == 0 && !out && x.c.store.hasConvKey(thread))
		if lists > 0 {
			all := slices.Concat(d.ParticipantsResults, d.GroupMembersResults, d.GroupAdminsResults)
			members = slices.DeleteFunc(xMemberIDs(all, xChatResultID), func(id string) bool { return removed[id] })
		}
	} else {
		member = xOtherParty(thread, self) != ""
	}
	x.markOwned(thread)
	keyed, said := xChatItemFacts(item)
	x.note(thread, keyed, said)
	trusted, trustSaid := x.trust(thread)

	var fresh []ContactInfo
	x.c.mu.Lock()
	if len(users) > 0 {
		merged := make(map[string]*types.User, len(x.c.users)+len(users))
		for k, v := range x.c.users {
			merged[k] = v
		}
		for k, v := range users {
			merged[k] = v
		}
		x.c.users = merged
	}
	if x.c.convs == nil {
		x.c.convs = map[string]*xConvInfo{}
	}
	name := ""
	if d.GroupMetadata != nil {
		name = d.GroupMetadata.GroupName
	}
	// Copy on write: A's convCtx reads a conversation's fields after unlocking c.mu, so the
	// struct it may hold is never changed; a changed copy replaces it. What legacy knows (its
	// id form, trust, last activity, name) stays. A chat only X Chat knows is a message request
	// when its events say so (xChatItemFacts), trusted otherwise.
	info := xConvInfo{ID: d.ConversationID, Trusted: trusted || !trustSaid}
	if old := x.c.convs[thread]; old != nil {
		info = *old
		if info.ID == "" {
			info.ID = d.ConversationID
		}
	}
	info.Member = member
	if members != nil {
		info.Members = members
	}
	x.c.convs[thread] = &info
	if x.c.contactsSeen == nil {
		x.c.contactsSeen = map[string]ContactInfo{}
	}
	for id, u := range users {
		if id == self {
			continue
		}
		ci, ok := xConvContact(id, u)
		if !ok {
			continue
		}
		if old, seen := x.c.contactsSeen[ci.Handle]; seen && old == ci {
			continue
		}
		x.c.contactsSeen[ci.Handle] = ci
		fresh = append(fresh, ci)
	}
	x.c.mu.Unlock()

	for _, ci := range fresh {
		if x.c.stopping.Load() {
			break
		}
		x.c.emit(EvContact, ci)
	}
	if member && xIsGroup(thread) && name != "" && !x.c.stopping.Load() {
		cx := x.convCtx(thread, false)
		if st, ok := xConvGroupName(cx, &types.ConversationNameUpdate{ConversationID: d.ConversationID, ConversationName: name}); ok {
			x.c.mu.Lock()
			if old := x.c.convs[thread]; old != nil && old.Name != st.Name {
				n := *old // copy on write (see above)
				n.Name = st.Name
				x.c.convs[thread] = &n
			}
			x.c.mu.Unlock()
			x.c.emitGroupName(st)
		}
	}
	return member
}

// xChatResultID is a user result's id.
func xChatResultID(r response.XChatUserResult) string {
	if r.RestID != "" {
		return r.RestID
	}
	if r.Result != nil {
		if u := twittermeow.ConvertXChatUserToUser(r.Result); u != nil {
			return u.IDStr
		}
	}
	return ""
}

// member: we are in this thread (1:1: one of its two ids; group: X Chat said so, or we hold
// one of its keys).
func (x *xChat) member(thread string) bool {
	if !xValidThread(thread) {
		return false
	}
	if !xIsGroup(thread) {
		return xOtherParty(thread, x.c.accountID) != ""
	}
	x.c.mu.Lock()
	info := x.c.convs[thread]
	x.c.mu.Unlock()
	if info != nil {
		return info.Member
	}
	return x.c.store.hasConvKey(thread)
}

// convCtx: the conversion context for an X Chat thread.
func (x *xChat) convCtx(thread string, history bool) xConvCtx {
	cx := x.c.convCtx(thread, history)
	cx.Encrypted = true
	cx.DecryptName = x.decryptName
	if trusted, said := x.trust(thread); said {
		cx.Pending = !trusted // X Chat's own word on its chat, over legacy's flag
	}
	return cx
}

// decryptName opens an encrypted group title ("<key version>:<base64>" or just base64, sealed
// with the conversation key) (reference connector/handletwit.go decryptGroupName).
func (x *xChat) decryptName(convID, enc string) (string, bool) {
	if enc == "" || !xConvEncryptedName(enc) {
		return enc, enc != ""
	}
	ctx := context.Background()
	var key *crypto.ConversationKey
	var err error
	body := enc
	if kv, rest, ok := strings.Cut(enc, ":"); ok && kv != "" {
		body = rest
		key, err = x.c.store.GetConversationKey(ctx, convID, kv)
	} else {
		key, err = x.c.store.GetLatestConversationKey(ctx, convID)
	}
	if err != nil || key == nil {
		return "", false
	}
	ct, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		if ct, err = base64.RawStdEncoding.DecodeString(body); err != nil {
			return "", false
		}
	}
	plain, err := crypto.SecretboxDecrypt(ct, key.Key)
	if err != nil {
		return "", false
	}
	return string(plain), true
}

// ─── live events ───────────────────────────────────────────────────────────

// onEvent: one decrypted event from the processor (catch-up or live). false = not handled
// (the processor keeps it for a retry and holds the checkpoint back).
func (x *xChat) onEvent(_ context.Context, evt types.TwitterEvent) bool {
	if x.c.stopping.Load() {
		return false
	}
	if kc, ok := evt.(*types.XChatKeyChange); ok {
		// The processor stored a conversation key: the chat is encrypted from here on.
		if thread := xThreadID(kc.ConversationID); xValidThread(thread) {
			x.note(thread, true, nil)
		}
		return true
	}
	id, conv := xChatEvtRef(evt)
	if conv == "" {
		return true // failures, typing, mute, pins...: nothing for the server
	}
	thread := xThreadID(conv)
	if !xValidThread(thread) {
		return true
	}
	x.markOwned(thread)
	// Before the first catch-up is in, everything is history (no notification, no current
	// group name); after it, the processor only hands over live events (the socket's, and the
	// deltas of a reconnect).
	history := !x.caughtUp.Load()
	if m, ok := evt.(*types.Message); ok {
		// A message sealed with a key version: X has a key for this chat. Its trust flag counts
		// only live: an old message of the history says what was true then (the inbox item says
		// what is true now, learn).
		_, sealed := xConvUndecryptable(m)
		trusted := m.Trusted
		if history {
			trusted = nil
		}
		x.note(thread, sealed || m.ConversationKeyVersion != "" || m.MessageData.ConversationKeyVersion != "", trusted)
	}
	if !x.member(thread) {
		return true // never fed
	}
	if m, ok := evt.(*types.Message); ok {
		if _, undecryptable := xConvUndecryptable(m); undecryptable {
			// Its key was not sealed to our key version. Live: our keys no longer match the
			// account (CONTRACT §3 xchat_passcode_needed; x_convert.go:336). An old one in the
			// history (sealed before the keys we have) says nothing about now: skipped. Not shown.
			if !history {
				x.liveUndecryptable()
			}
			return true
		}
	}
	x.remember(thread, evt)
	if id != "" && !x.c.seen.add("xc:"+id) {
		return true
	}
	cx := x.convCtx(thread, history)
	for _, o := range xConvEvent(cx, evt) {
		if x.c.stopping.Load() {
			return true
		}
		if st, ok := o.Payload.(*ChatState); ok {
			if !history {
				x.c.emitGroupName(st)
			}
			continue
		}
		x.c.emitOut(o)
	}
	x.mark(thread, evt)
	x.hold(thread, xChatPageEvt{seq: id, evt: evt})
	return true
}

// liveUndecryptable: a live message our keys could not open. The one place X Chat can raise the
// passcode card, and only when the passcode would help (x.go keysMayBeStale).
func (x *xChat) liveUndecryptable() {
	x.c.keysMayBeStale()
}

// xChatEvtRef: an event's id and conversation, X Chat-only types included.
func xChatEvtRef(evt types.TwitterEvent) (id, conv string) {
	if u, ok := evt.(*types.XChatUnsupportedMessage); ok {
		return u.SequenceID, u.ConversationID
	}
	if m, ok := evt.(*types.Message); ok && m.SequenceID != "" {
		return m.SequenceID, m.ConversationID
	}
	return xEvtRef(evt)
}

// ─── gap repair ────────────────────────────────────────────────────────────

// onGap: a live event's previous sequence id is one we never saw. prev is the event before cur
// in the user's whole stream, of any chat, so nothing lies between prev and cur: what this chat
// missed lies after have, the last of its events this process handled, and before cur. One page
// of the chat's newest events fills it.
func (x *xChat) onGap(ctx context.Context, conv, prev, cur string) error {
	if prev == "" || x.c.stopping.Load() {
		return nil
	}
	have := x.proc.ConversationSequenceID(conv)
	var err error
	if have == "" || xSeqLess(have, prev) {
		err = x.repair(ctx, conv, have, cur)
	}
	x.gapDone(conv, have, err)
	return err
}

// repairGap: a snapshot catch-up handed over conv's inbox item while a gap of it is still
// unresolved (a live repair failed, or its key was missing). The item is cut at the newest
// message already sent (boundary), so what the chat missed before that is not in it: one page of
// the chat fills it, from where the failed repair started, or the saved checkpoint if that is
// later (no save passes an unresolved gap, so everything up to it was handled). The reference
// connector does the same after an item syncs (xchat_reconnect.go 280-294, from the anchor
// xchat_gap.go getOrLoadAnchor keeps). A repair that fails again keeps the chat unresolved, and
// the checkpoint held, until the next catch-up or a live event of the chat repairs it.
func (x *xChat) repairGap(ctx context.Context, conv string) error {
	from := x.c.stateValue(xChatStateSeq)
	x.mu.Lock()
	if a := x.gapFrom[conv]; xSeqLess(from, a) {
		from = a
	}
	x.mu.Unlock()
	err := x.repair(ctx, conv, from, "")
	x.gapDone(conv, from, err)
	if err == nil {
		x.proc.MarkConversationCaughtUp(conv)
		return nil
	}
	if ctx.Err() != nil || x.c.stopping.Load() {
		return err
	}
	x.c.log.Warn().Str("error", xErrDetail(err)).Msg("x chat gap repair failed in catch-up; checkpoint held")
	return nil
}

// gapDone keeps where conv's first failed gap repair started, until a repair of it succeeds.
func (x *xChat) gapDone(conv, from string, err error) {
	x.mu.Lock()
	defer x.mu.Unlock()
	if err == nil {
		delete(x.gapFrom, conv)
	} else if _, ok := x.gapFrom[conv]; !ok {
		x.gapFrom[conv] = from
	}
}

// repair fetches one page of conv's newest events and sends what lies after have (up to cur, ""
// all of them). An error leaves the gap unresolved.
func (x *xChat) repair(ctx context.Context, conv, have, cur string) error {
	thread := xThreadID(conv)
	if !xValidThread(thread) || !x.member(thread) {
		return nil
	}
	x.mu.Lock()
	if x.gapBusy[conv] {
		x.mu.Unlock()
		// Another repair of this chat is running: this gap stays open (the processor holds the
		// checkpoint back) rather than being called caught up.
		return errors.New("x chat gap repair already running")
	}
	x.gapBusy[conv] = true
	x.mu.Unlock()
	defer func() {
		x.mu.Lock()
		delete(x.gapBusy, conv)
		x.mu.Unlock()
	}()
	pg, err := x.convPage(ctx, conv, "", xChatPace.gapEvents)
	if err != nil {
		return xQuiet{err} // the library logs it
	}
	// Newer than the last catch-up: live. Up to it: history (have is only this process's memory,
	// so the server most likely has those already, and drops what it has).
	live := have
	if r, _ := x.reached.Load().(string); xSeqLess(live, r) {
		live = r
	}
	if xSeqLess(have, live) {
		old := live
		if cur != "" && xSeqLess(cur, old) {
			old = cur
		}
		x.emitPage(thread, pg.evs, have, old, true, true)
	}
	if cur == "" || xSeqLess(live, cur) {
		x.emitPage(thread, pg.evs, live, cur, !x.caughtUp.Load(), true)
	}
	if have != "" && pg.more && (pg.minSeq == "" || xSeqLess(have, pg.minSeq)) {
		// The page did not reach back to have: events are still missing. The error keeps the
		// gap unresolved (xchat_processor.go:683-692), so the checkpoint is not saved past it
		// and the next reconnect's catch-up pages it (a delta) or repairs it again (repairGap).
		return errors.New("x chat gap longer than one page")
	}
	return nil
}

// ─── fetch_history ─────────────────────────────────────────────────────────

// history is fetch_history for an X Chat thread: one page older than the cursor (or before_id
// / before_ms), paced by the account's history gate (one at a time, 2-4 s apart, an hourly
// page cap, the read budget), ended at once by ctx.
func (x *xChat) history(ctx context.Context, p historyParams) (*HistoryResult, error) {
	if x.keyless() {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if x.lib == nil || x.c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	thread := p.ThreadID
	if !xValidThread(thread) {
		return nil, errors.New("thread_id is not an X thread")
	}
	if !x.member(thread) {
		return &HistoryResult{Count: 0, HasMore: false}, nil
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

	ctx, cancel := context.WithTimeout(ctx, xPace.historyBudget)
	defer cancel()
	if err := x.c.historyGate(ctx); err != nil {
		return nil, err
	}
	conv := xchatConvID(thread)
	pg, err := x.convPage(ctx, conv, before, count)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		kind, _, until := xClassify(err, time.Now())
		if kind == xErrRateLimited {
			// No account status: nothing on the X Chat side would clear it (no poll), and the
			// socket is fine. The caller gets retry_after.
			return nil, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
		}
		return nil, errors.New(xErrDetail(err))
	}
	x.markOwned(thread)
	// Sent again when asked again (once false): the server's external_id drops repeats.
	n := x.emitPage(thread, pg.evs, "", before, true, false)
	if x.holdPage(conv, before, pg) {
		// Messages on this page wait for keys X hasn't answered for (convPage). The cursor stays
		// on this page, so the next ask decrypts them again. A failed answer would not keep it:
		// with no cursor yet the server asks from its oldest message, which this page just moved.
		return &HistoryResult{Count: n, Cursor: before, HasMore: true}, nil
	}
	res := &HistoryResult{Count: n, Cursor: pg.minSeq}
	res.HasMore = pg.more && pg.minSeq != "" && (before == "" || xSeqLess(pg.minSeq, before))
	if !res.HasMore {
		res.Cursor = ""
		// The chat's first message is in: a held change's message isn't coming on a page.
		x.mu.Lock()
		delete(x.held, thread)
		x.mu.Unlock()
	}
	return res, nil
}

// holdPage says whether the page of conv older than before keeps the cursor on itself: its closed
// messages are unsettled (convPage), fewer than xChatPace.failTries key refreshes for it went to
// X unanswered, and fewer than xChatPace.pageWaits asks were held after a failed refresh. A held
// ask asked X nothing and is no try, but refreshes that keep failing elsewhere (the live path, a
// send) could hold every ask, so those are capped too. A settled page, or the last try or wait,
// forgets it.
func (x *xChat) holdPage(conv, before string, pg *xChatConvPage) bool {
	k := conv + "/" + before
	x.mu.Lock()
	defer x.mu.Unlock()
	if pg.unsettled {
		n := x.pageTries[k]
		if pg.waited {
			n.waits++
		} else {
			n.tries++
		}
		x.pageTries[k] = n
		if n.tries < xChatPace.failTries && n.waits < xChatPace.pageWaits {
			return true
		}
		x.c.log.Info().Int("tries", n.tries).Int("waits", n.waits).Msg("x chat page keys still not fetched; its cursor goes on past them")
	}
	delete(x.pageTries, k)
	return false
}

// xChatPageAsks: the asks of one older page whose keys X didn't answer: key refreshes that went
// to X (tries) and asks held after a failed one (waits).
type xChatPageAsks struct{ tries, waits int }

// xChatPageEvt is one converted conversation-page event and its sequence id.
type xChatPageEvt struct {
	seq string
	evt types.TwitterEvent
}

// xChatConvPage is one decrypted conversation page.
type xChatConvPage struct {
	evs    []xChatPageEvt // newest first, as X sends them
	minSeq string         // the smallest sequence id on the page (the next page's cursor)
	more   bool           // X has older events
	closed int            // messages left out: no key for their version, even after one refresh
	// unsettled: closed messages that never had X's answer to a key refresh: it failed, ran out
	// of time, or was held after a failed one (waited: X was not asked this time). X answering
	// without the key settles them.
	unsettled, waited bool
}

// convPage fetches one page of a conversation older than before ("" = newest) and decrypts it
// with the keys we hold, storing the keys the page carries (reference connector/backfill.go
// fetchXChatPage, which keeps messages alone: here reactions, edits, deletes and reads come too,
// as the live path has them, or one made while the socket was down would be lost to gap repair). A message whose key version we don't hold gets ONE key refresh for the
// whole page (none while a failed or useless one is held, xChatPace.refreshFail), then a
// second try; what still can't be opened is left out and counted, and called unsettled unless
// X answered that refresh (or the one holding it back). It never fails the page.
func (x *xChat) convPage(ctx context.Context, conv, before string, count int) (*xChatConvPage, error) {
	settings := payload.DefaultGetConversationPageQuerySettings()
	if count > 0 && count < settings.ConversationEventLimit {
		settings.ConversationEventLimit = count
	}
	minKV := xChatMaxKeyVersion
	if k, err := x.c.store.GetLatestConversationKey(ctx, conv); err == nil && k != nil && k.KeyVersion != "" {
		minKV = k.KeyVersion
	}
	if before == "" {
		before = xChatNewestSeq
	}
	vars := payload.NewGetConversationPageQueryVariables(conv, before, minKV, settings)
	page, err := xChatCall(ctx, func(ctx context.Context) (*response.XChatConversationPage, error) {
		r, err := x.lib.GetConversationPage(x.c.libLog.WithContext(ctx), vars)
		if err != nil {
			return nil, err
		}
		if r == nil {
			return nil, errors.New("x chat conversation answer empty")
		}
		if len(r.Errors) > 0 {
			return nil, r.Errors[0]
		}
		return &r.Data.GetConversationPage, nil
	})
	if err != nil {
		return nil, err
	}
	for _, enc := range page.MissingConversationKeyChangeEvents {
		evt, err := twittermeow.DecodeMessageEvent(enc)
		if err != nil || !xChatSameConv(evt, conv) || evt.Detail == nil || evt.Detail.ConversationKeyChangeEvent == nil {
			continue
		}
		x.storeKey(ctx, evt)
	}
	type slot struct {
		seq   string
		raw   *payload.MessageEvent
		evt   types.TwitterEvent
		noKey bool
	}
	var slots []slot
	out := &xChatConvPage{more: page.HasMore}
	missing := 0
	for _, enc := range page.EncodedMessageEvents {
		evt, err := twittermeow.DecodeMessageEvent(enc)
		if err != nil || !xChatSameConv(evt, conv) {
			continue
		}
		seq := ptr.Val(evt.SequenceId)
		if seq != "" && (out.minSeq == "" || xSeqLess(seq, out.minSeq)) {
			out.minSeq = seq
		}
		if evt.Detail == nil {
			continue
		}
		if evt.Detail.ConversationKeyChangeEvent != nil {
			x.storeKey(ctx, evt)
			continue
		}
		if del := evt.Detail.MessageDeleteEvent; del != nil {
			if d := xChatDeleteEvt(evt, del); d != nil {
				slots = append(slots, slot{seq: seq, raw: evt, evt: d})
			}
			continue
		}
		if rd := evt.Detail.MarkConversationReadEvent; rd != nil {
			if r := xChatReadEvt(evt, rd); r != nil {
				slots = append(slots, slot{seq: seq, raw: evt, evt: r})
			}
			continue
		}
		m, noKey := x.decodeMessage(ctx, conv, evt)
		if m == nil && !noKey {
			continue
		}
		if noKey {
			missing++
		}
		slots = append(slots, slot{seq: seq, raw: evt, evt: m, noKey: noKey})
	}
	answered, waited := false, false
	if missing > 0 && x.lib.GetKeyManager() != nil && ctx.Err() == nil {
		began, err := x.refreshKeys(ctx, conv)
		held := errors.Is(err, errXChatRefreshHeld)
		if err != nil && !held {
			x.c.log.Info().Str("error", xErrDetail(err)).Msg("x chat key refresh for a page failed")
		}
		// Held: by X's answer without a key (refreshOK kept), or by a failed refresh (dropped).
		answered = (err == nil || held) && x.refreshAnswered(conv, began)
		waited = held && !answered
		if err == nil {
			for i := range slots {
				if slots[i].noKey {
					slots[i].evt, slots[i].noKey = x.decodeMessage(ctx, conv, slots[i].raw)
				}
			}
		}
	}
	for _, sl := range slots {
		if sl.noKey {
			out.closed++
			continue
		}
		if sl.evt != nil {
			out.evs = append(out.evs, xChatPageEvt{seq: sl.seq, evt: sl.evt})
		}
	}
	if out.closed > 0 {
		out.unsettled, out.waited = !answered, waited
		// Brought nothing: not asked again for a while. Waiting on a failed one asked nothing, and
		// that hold still counts from the failure.
		if missing > 0 && out.closed == missing && !waited && x.lib.GetKeyManager() != nil {
			x.holdRefresh(conv)
		}
		x.c.log.Info().Int("closed", out.closed).Msg("x chat page messages left out: no key for their version")
	}
	return out, nil
}

// xChatReadEvt: someone read the chat up to a sequence id, as the processor converts it live
// (xchat_convert.go convertXChatMarkReadEvent, unexported): read at seen_at_millis, else when the
// event was made. nil when it names no sequence id.
func xChatReadEvt(evt *payload.MessageEvent, rd *payload.MarkConversationReadEvent) *types.ConversationRead {
	if ptr.Val(rd.SeenUntilSequenceId) == "" {
		return nil
	}
	at := ptr.Val(evt.CreatedAtMsec)
	if rd.SeenAtMillis != nil {
		at = strconv.FormatInt(*rd.SeenAtMillis, 10)
	}
	return &types.ConversationRead{ID: ptr.Val(evt.SequenceId), Time: at, ConversationID: ptr.Val(evt.ConversationId),
		LastReadEventID: ptr.Val(rd.SeenUntilSequenceId), SenderID: ptr.Val(evt.SenderId)}
}

// xChatSameConv: the event belongs to conv (an event without one is given it).
func xChatSameConv(evt *payload.MessageEvent, conv string) bool {
	if evt == nil {
		return false
	}
	c := ptr.Val(evt.ConversationId)
	if c == "" {
		evt.ConversationId = ptr.Ptr(conv)
		return true
	}
	return xThreadID(c) == xThreadID(conv)
}

// decodeMessage decrypts one message-create event (reference backfill.go convertXChatEvent).
// nil = nothing to show (metadata, empty, unsupported); noKey = we hold no key for its version
// (never guessed).
func (x *xChat) decodeMessage(ctx context.Context, conv string, evt *payload.MessageEvent) (_ types.TwitterEvent, noKey bool) {
	mce := evt.Detail.MessageCreateEvent
	if mce == nil || !crypto.SupportsContentsEncryption(mce) || len(mce.Contents) == 0 {
		return nil, false
	}
	kv := ptr.Val(mce.ConversationKeyVersion)
	var entry *payload.MessageEntryContents
	var err error
	if kv != "" {
		x.note(xThreadID(conv), true, nil)
		if mce.IsUserMetadata() {
			return nil, false
		}
		key, kerr := x.c.store.GetConversationKey(ctx, conv, kv)
		if kerr != nil || key == nil || len(key.Key) == 0 {
			return nil, true
		}
		ck, kerr := crypto.MessageContentsKey(key.Key, evt, mce)
		if kerr != nil {
			return nil, false
		}
		entry, err = crypto.DecryptMessageEntryContentsBytes(mce.Contents, ck)
	} else {
		entry, err = crypto.ParseMessageEntryContentsBytes(mce.Contents)
	}
	if err != nil || entry == nil {
		return nil, false
	}
	if n := twittermeow.ConvertXChatNoticeEntry(evt, entry, kv); n != nil {
		return n, false
	}
	if m := entry.Message; m != nil && (m.MessageText != nil || len(m.Attachments) > 0 || twittermeow.HasForwardedText(m.ForwardedMessage)) {
		return twittermeow.ConvertXChatMessageContentsToMessage(evt, m, kv), false
	}
	if c := xChatEntryChange(evt, entry, kv); c != nil {
		return c, false
	}
	return nil, false
}

// xChatEntryChange: a reaction added or removed, or an edit, as the processor converts it live
// (xchat_processor.go:1047-1057, the converters at xchat_convert.go:159-190 and 400-438, which
// are unexported). The target is the message named, else the event's uuid, else its own
// sequence id; xConvReaction and xConvEdit skip the last two. nil for anything else.
func xChatEntryChange(evt *payload.MessageEvent, entry *payload.MessageEntryContents, kv string) types.TwitterEvent {
	target := func(seq *string) string {
		for _, s := range []*string{seq, evt.MessageId, evt.SequenceId} {
			if v := ptr.Val(s); v != "" {
				return v
			}
		}
		return ""
	}
	reaction := func(seq, emoji *string) *types.MessageReaction {
		return &types.MessageReaction{
			ID:             ptr.Val(evt.SequenceId),
			Time:           ptr.Val(evt.CreatedAtMsec),
			ConversationID: ptr.Val(evt.ConversationId),
			MessageID:      target(seq),
			EmojiReaction:  variationselector.FullyQualify(ptr.Val(emoji)),
			SenderID:       ptr.Val(evt.SenderId),
		}
	}
	switch {
	case entry.ReactionAdd != nil:
		return (*types.MessageReactionCreate)(reaction(entry.ReactionAdd.MessageSequenceId, entry.ReactionAdd.Emoji))
	case entry.ReactionRemove != nil:
		return (*types.MessageReactionDelete)(reaction(entry.ReactionRemove.MessageSequenceId, entry.ReactionRemove.Emoji))
	case entry.MessageEdit != nil:
		ed := entry.MessageEdit
		md := types.MessageData{
			ID:                     target(ed.MessageSequenceId),
			Time:                   ptr.Val(evt.CreatedAtMsec),
			SenderID:               ptr.Val(evt.SenderId),
			Text:                   ptr.Val(ed.UpdatedText),
			ConversationKeyVersion: kv,
		}
		if len(ed.Entities) > 0 {
			// The exported converter turns the entities the same way (convertXChatEntities).
			md.Entities = twittermeow.ConvertXChatMessageContentsToMessage(evt,
				&payload.MessageContents{MessageText: ed.UpdatedText, Entities: ed.Entities}, kv).MessageData.Entities
		}
		return (*types.MessageEdit)(&types.Message{
			ID:                     ptr.Val(evt.SequenceId),
			Time:                   ptr.Val(evt.CreatedAtMsec),
			SequenceID:             ptr.Val(evt.SequenceId),
			RequestID:              ptr.Val(evt.MessageId),
			ConversationID:         ptr.Val(evt.ConversationId),
			Trusted:                evt.IsTrusted,
			ConversationKeyVersion: kv,
			MessageData:            md,
		})
	}
	return nil
}

// xChatDeleteEvt: messages removed for everyone, as the processor converts them live
// (xchat_processor.go:714-716, convertXChatMessageDelete at xchat_convert.go:456-472). Not
// encrypted. nil when it names none.
func xChatDeleteEvt(evt *payload.MessageEvent, del *payload.MessageDeleteEvent) types.TwitterEvent {
	if len(del.SequenceIds) == 0 {
		return nil
	}
	d := &types.MessageDelete{
		ID:             ptr.Val(evt.SequenceId),
		Time:           ptr.Val(evt.CreatedAtMsec),
		ConversationID: ptr.Val(evt.ConversationId),
	}
	for _, s := range del.SequenceIds {
		d.Messages = append(d.Messages, types.MessagesDeleted{MessageID: s, MessageCreateEventID: s})
	}
	return d
}

// storeKey keeps a conversation key a page carried, unwrapped with our own key (reference
// backfill.go storeConversationKeyFromChangeEvent). A key that isn't for us is marked so.
func (x *xChat) storeKey(ctx context.Context, evt *payload.MessageEvent) {
	ckce := evt.Detail.ConversationKeyChangeEvent
	conv, kv := ptr.Val(evt.ConversationId), ptr.Val(ckce.ConversationKeyVersion)
	if conv == "" || kv == "" {
		return
	}
	x.note(xThreadID(conv), true, nil)
	if k, err := x.c.store.GetConversationKey(ctx, conv, kv); err == nil && k != nil {
		return // already held
	}
	own, err := x.c.store.GetOwnSigningKey(ctx)
	if err != nil || own == nil || own.DecryptKeyB64 == "" {
		return
	}
	self := x.c.accountID
	var wrapped string
	for _, pk := range ckce.ConversationParticipantKeys {
		if pk != nil && ptr.Val(pk.UserId) == self {
			wrapped = ptr.Val(pk.EncryptedConversationKey)
			break
		}
	}
	if wrapped == "" {
		return
	}
	key, err := crypto.UnwrapConversationKey(wrapped, own.DecryptKeyB64)
	if errors.Is(err, crypto.ErrKeyNotForUs) {
		_ = x.c.store.PutConversationKeyNotForUs(ctx, conv, kv)
		return
	}
	if err != nil {
		return
	}
	created := methods.ParseMsecTimestamp(ptr.Val(evt.CreatedAtMsec))
	if created.IsZero() {
		created = time.Now()
	}
	_ = x.c.store.PutConversationKey(ctx, &crypto.ConversationKey{ConversationID: conv, KeyVersion: kv, Key: key, CreatedAt: created})
}
