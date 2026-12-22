package main

// LinkedIn messaging, through the browser session's cookies (li_at, JSESSIONID), the way
// linkedin.com itself talks to Voyager: GraphQL reads, the realtime event stream, and the
// messaging REST actions. The client is mautrix-linkedin's linkedingo, vendored in
// ./linkedingo (README there). docs/CHATS_PLAN.md "LinkedIn" has what each part does and
// docs/ANTI_BAN.md "LinkedIn" what is asked of LinkedIn and when.
//
// Ids: a thread is the bare conversation id ("2-..."), a message the bare message id, a
// person their member id ("ACo..."). Both full URNs are rebuilt from the account's own
// profile URN, which is how LinkedIn names them for this viewer.

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf16"

	"github.com/google/uuid"
	"go.mau.fi/util/jsontime"

	"github.com/plutioandco/convolios-meta-bridge/linkedingo"
)

const (
	liBackfillPages     = 3  // chat-list pages of 20 on the first connect
	liHistoryThreads    = 20 // newest chats that also get a page of messages (one inbox page, what LinkedIn shows first)
	liMessagesPerThread = 20
	liBatchDelay        = 3 * time.Second
	liMsgMetaCap        = 5000
	liAckedCap          = 1000
	liCatchUpReads      = 40               // chats' newest pages one catch-up reads
	liCatchUpRest       = 10 * time.Minute // before the next catch-up reads the rest, or retries
	liCatchUpTries      = 3                // failed reads of one chat before a catch-up stops waiting for it
	liClockSkew         = 2 * time.Minute  // LinkedIn's clock against ours
)

// liReader is what catch-up and backfill read (linkedingo.Client; a fake in tests).
type liReader interface {
	GetConversationsBySyncToken(ctx context.Context) (*linkedingo.CollectionResponse[linkedingo.ConversationSyncMetadata, linkedingo.Conversation], error)
	GetConversationsPage(ctx context.Context, nextCursor string) (*linkedingo.CollectionResponse[linkedingo.ConversationCursorMetadata, linkedingo.Conversation], error)
	GetMessagesBefore(ctx context.Context, conversationURN linkedingo.URN, before time.Time, count int) (*linkedingo.CollectionResponse[linkedingo.MessageMetadata, linkedingo.Message], error)
}

// liMemberRe is a LinkedIn member id as it travels: the server may lowercase it.
var liMemberRe = regexp.MustCompile(`(?i)^ACo[A-Za-z0-9_-]{20,60}$`)

// liSlugRe is a vanity name from linkedin.com/in/<slug> that the server keeps as the username.
var liSlugRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)

type liThread struct {
	group         bool
	title         string
	parts         []string // member ids other than the account's own
	lastActivity  time.Time
	pending       bool
	replyDisabled bool
	muted         *bool
	seenMsgAt     time.Time // the newest message from this chat that the store can keep
}

type liMsgMeta struct {
	thread string
	sender string // member id
	at     time.Time
	text   string
}

type linkedinConn struct {
	b         *Bridge
	client    *linkedingo.Client
	reader    liReader      // c.client
	pause     time.Duration // between background reads
	jar       *linkedingo.StringCookieJar
	accountID string
	selfID    string // member id "ACo..."
	selfURN   linkedingo.URN

	username, displayName, avatar string

	sg       *Safeguards
	linkedAt time.Time
	out      *liOutreach // connection requests (linkedin_outreach.go)

	backfilled  atomic.Bool
	backfilling atomic.Bool
	syncing     atomic.Bool
	again       atomic.Bool    // a catch-up was asked while one ran
	owed        []string       // chats whose newest page a catch-up still owes (catch-up only)
	tries       map[string]int // failed reads of those (catch-up only)
	syncedAt    time.Time      // (mu) when the last catch-up that read everything began

	mu       sync.Mutex
	threads  map[string]*liThread
	names    map[string]string
	users    map[string]string
	pics     map[string]string
	first    map[string]bool   // first-degree connections
	lower    map[string]string // lowercased member id -> real one
	msgMeta  map[string]liMsgMeta
	msgOrder []string
	myReact  map[string]string
	acked    map[string]bool
	ackOrder []string

	lastCookies map[string]string
	stopOnce    sync.Once
	stop        chan struct{}
	ctx         context.Context
	cancel      context.CancelFunc
}

func (b *Bridge) loginLinkedIn(ctx context.Context, p loginParams) (any, *rpcErr) {
	return b.openLinkedIn(ctx, p.Cookies, p.UserAgent, "", time.Now(), nil, true)
}

func (b *Bridge) resumeLinkedIn(ctx context.Context, p resumeParams) (any, *rpcErr) {
	linked := p.LinkedAt
	if linked.IsZero() {
		linked = time.Now().Add(-30 * 24 * time.Hour)
	}
	return b.openLinkedIn(ctx, p.Cookies, p.UserAgent, p.AccountID, linked, p.State, false)
}

func (b *Bridge) openLinkedIn(ctx context.Context, raw map[string]string, ua, wantID string, linkedAt time.Time, state map[string]any, login bool) (any, *rpcErr) {
	if raw["li_at"] == "" || raw["JSESSIONID"] == "" {
		return nil, invalidParams(errors.New("li_at and JSESSIONID cookies required"))
	}
	jar, err := linkedingo.NewJarFromCookieHeader(liCookieHeader(raw))
	if err != nil {
		return nil, invalidParams(err)
	}
	headers := liBrowserHeaders(ua)
	logctx := b.logger.With().Str("channel", "linkedin").Logger().WithContext(context.Background())

	// Who this session is: one read (the same /voyager/api/me the web app makes on load).
	probe := linkedingo.NewClient(logctx, linkedingo.URN{}, jar, "", "", "", linkedingo.Handlers{})
	b.setupLinkedInClient(probe, headers)
	me, err := probe.GetCurrentUserProfile(ctx)
	if err != nil {
		if liAuthFailed(err) {
			return LoginResult{Status: "token_invalidated", Channel: "linkedin"}, nil
		}
		return nil, internalError(err)
	}
	selfURN := me.MiniProfile.DashEntityURN
	if selfURN.IsEmpty() {
		selfURN = me.MiniProfile.EntityURN.AsFsdProfile()
	}
	accountID := ""
	if me.PlainID != 0 {
		accountID = strconv.FormatInt(me.PlainID, 10)
	}
	if accountID == "" || selfURN.ID() == "" || (wantID != "" && accountID != wantID) {
		return LoginResult{Status: "token_invalidated", Channel: "linkedin"}, nil
	}

	syncToken, _ := state["li_sync_token"].(string)
	// A token with no time was saved by a version before 0.3.40 (catchUpOnce).
	syncedAt := time.Time{}
	if s, _ := state["li_synced_at"].(string); s != "" {
		syncedAt, _ = time.Parse(time.RFC3339, s)
	}
	c := &linkedinConn{
		b: b, jar: jar, accountID: accountID, selfID: selfURN.ID(), selfURN: linkedingo.NewURN(selfURN.ID()).AsFsdProfile(),
		username:    liSlugOK(me.MiniProfile.PublicIdentifier),
		displayName: strings.TrimSpace(me.MiniProfile.FirstName + " " + me.MiniProfile.LastName),
		sg:          NewSafeguards("linkedin", linkedAt), linkedAt: linkedAt, pause: liBatchDelay, syncedAt: syncedAt,
		threads: map[string]*liThread{}, names: map[string]string{}, users: map[string]string{}, pics: map[string]string{},
		first: map[string]bool{}, lower: map[string]string{}, msgMeta: map[string]liMsgMeta{}, myReact: map[string]string{},
		acked: map[string]bool{}, stop: make(chan struct{}), lastCookies: liCookieMap(jar),
	}
	if vi := me.MiniProfile.Picture.VectorImage; vi != nil {
		c.avatar = vi.GetLargestArtifactURL()
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.client = linkedingo.NewClient(logctx, c.selfURN, jar, "", "", syncToken, linkedingo.Handlers{
		Heartbeat:        func(context.Context) { c.maybeCookieUpdate() },
		ClientConnection: func(context.Context, *linkedingo.ClientConnection) { c.onConnected() },
		TransientDisconnect: func(_ context.Context, err error) {
			c.status(AccountStatus{State: StateWaiting, Reason: "disconnected", Detail: errString(err)})
		},
		BadCredentials: func(_ context.Context, err error) {
			c.status(AccountStatus{State: StateNeedsUser, Reason: "token_invalidated", Detail: errString(err)})
		},
		DecoratedEvent: func(_ context.Context, e *linkedingo.DecoratedEvent) { c.handleEvent(e) },
		// No ConversationsSyncToken: catch-up saves the token once the changed chats are in.
	})
	c.reader = c.client
	b.setupLinkedInClient(c.client, headers)
	c.restoreOutreach(state)
	b.install(c)

	if !login {
		return map[string]any{"status": "resumed", "full": syncToken == "", "username": c.username,
			"display_name": c.displayName, "avatar_url": c.avatar}, nil
	}
	return LoginResult{Status: "success", Channel: "linkedin", AccountID: accountID, Username: c.username,
		DisplayName: c.displayName, AvatarURL: c.avatar, Cookies: liCookieMap(jar)}, nil
}

// setupLinkedInClient gives a client the browser's headers and the account's fixed address.
func (b *Bridge) setupLinkedInClient(cl *linkedingo.Client, h http.Header) {
	cl.SetBrowserHeaders(h)
	if b.proxy != "" {
		if u, err := url.Parse(b.proxy); err == nil {
			cl.SetProxy(u)
		}
	}
}

func liCookieHeader(raw map[string]string) string {
	keys := slices.Sorted(maps.Keys(raw))
	var sb strings.Builder
	for _, k := range keys {
		if raw[k] == "" {
			continue
		}
		if sb.Len() > 0 {
			sb.WriteString("; ")
		}
		sb.WriteString(k + "=" + raw[k])
	}
	return sb.String()
}

func liCookieMap(jar *linkedingo.StringCookieJar) map[string]string {
	out := map[string]string{}
	for _, ck := range jar.Cookies(linkedingo.CookieBaseURL) {
		out[ck.Name] = ck.Value
	}
	return out
}

var liChromeRe = regexp.MustCompile(`Chrome/(\d+)`)

// liBrowserHeaders is the header set the logged-in browser sends (SetBrowserHeaders
// replaces all of them, so every one is here).
func liBrowserHeaders(ua string) http.Header {
	if ua == "" {
		ua = linkedinUA
	}
	major := "138"
	if m := liChromeRe.FindStringSubmatch(ua); m != nil {
		major = m[1]
	}
	h := http.Header{}
	h.Set("User-Agent", ua)
	h.Set("Sec-Ch-Ua", fmt.Sprintf(`"Not)A;Brand";v="8", "Chromium";v="%s", "Google Chrome";v="%s"`, major, major))
	h.Set("Sec-Ch-Ua-Platform", `"macOS"`)
	h.Set("Sec-Ch-Ua-Mobile", "?0")
	h.Set("Sec-Ch-Prefers-Color-Scheme", "light")
	return h
}

const linkedinUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36"

func liAuthFailed(err error) bool {
	if errors.Is(err, linkedingo.ErrTokenInvalidated) {
		return true
	}
	var re *linkedingo.ResponseError
	return errors.As(err, &re) && (re.StatusCode == http.StatusUnauthorized || re.StatusCode == http.StatusForbidden)
}

func liSlugOK(s string) string {
	if liSlugRe.MatchString(s) {
		return s
	}
	return ""
}

// liSlug takes the vanity name out of a profile URL (https://www.linkedin.com/in/<slug>).
func liSlug(profileURL string) string {
	i := strings.Index(profileURL, "/in/")
	if i < 0 {
		return ""
	}
	s := profileURL[i+4:]
	if j := strings.IndexAny(s, "/?#"); j >= 0 {
		s = s[:j]
	}
	return liSlugOK(s)
}

// liBareID is the last part of a compound URN id: "(urn:li:fsd_profile:ACo..,2-abc)" -> "2-abc".
func liBareID(id string) string {
	if i := strings.LastIndexByte(id, ','); i >= 0 {
		id = id[i+1:]
	}
	return strings.TrimSuffix(strings.TrimPrefix(id, "("), ")")
}

func (c *linkedinConn) convURN(bare string) linkedingo.URN {
	return linkedingo.NewURN("urn:li:msg_conversation:(" + c.selfURN.String() + "," + bare + ")")
}

func (c *linkedinConn) msgURN(bare string) linkedingo.URN {
	return linkedingo.NewURN("urn:li:msg_message:(" + c.selfURN.String() + "," + bare + ")")
}

func (c *linkedinConn) Channel() string        { return "linkedin" }
func (c *linkedinConn) AccountID() string      { return c.accountID }
func (c *linkedinConn) SetBackfilled(d bool)   { c.backfilled.Store(d) }
func (c *linkedinConn) Guards() *Safeguards    { return c.sg }
func (c *linkedinConn) guards() *Safeguards    { return c.sg }
func (c *linkedinConn) emit(typ string, p any) { c.b.emit("linkedin", c.accountID, typ, p) }
func (c *linkedinConn) status(st AccountStatus) {
	c.b.emitStatus("linkedin", c.accountID, st)
}

func (c *linkedinConn) Start(ctx context.Context) error {
	return c.client.RealtimeConnect(c.ctx)
}

func (c *linkedinConn) Stop() {
	c.stopOnce.Do(func() {
		close(c.stop)
		c.cancel()
		c.client.RealtimeDisconnect()
	})
}

// Logout only drops our copy. The session itself is ended from LinkedIn's own settings
// (Sign in & security, Where you're signed in); calling LinkedIn's logout would also sign
// the user's browser out, since it is the same session.
func (c *linkedinConn) Logout(ctx context.Context) error {
	c.Stop()
	return nil
}

func (c *linkedinConn) SetViewing(context.Context, string, bool) error { return nil }

func (c *linkedinConn) maybeCookieUpdate() {
	cur := liCookieMap(c.jar)
	c.mu.Lock()
	same := maps.Equal(cur, c.lastCookies)
	c.lastCookies = cur
	c.mu.Unlock()
	if !same {
		c.emit(EvCookiesUpdated, map[string]any{"cookies": cur})
	}
}

// onConnected runs on every (re)connect of the realtime stream: catch up on what changed
// while away (catchUp), and on the first connect bring in the recent chats.
func (c *linkedinConn) onConnected() {
	c.status(AccountStatus{State: StateConnected})
	c.maybeCookieUpdate()
	c.out.startChecker(c.ctx, c.stop)
	if !c.backfilled.Load() {
		if c.backfilling.CompareAndSwap(false, true) {
			go func() {
				defer c.backfilling.Store(false)
				c.backfill()
				c.catchUp()
			}()
		}
		return
	}
	go c.catchUp()
}

// catchUp brings in what changed while the app was off or the stream was down. The sync-token
// read names the chats that changed, but the messages it carries are LinkedIn's previews, often
// with no sender, and the store drops a message with no sender (or an outbound one with no
// other person). So each changed chat's newest page is read too, as mautrix-linkedin's forward
// backfill does. The token is saved only once those pages are in: a stop or a failed read
// leaves it where it was, and the chats come round again.
func (c *linkedinConn) catchUp() {
	if !c.syncing.CompareAndSwap(false, true) {
		c.again.Store(true)
		return
	}
	for {
		c.again.Store(false)
		c.catchUpOnce()
		c.syncing.Store(false)
		if !c.again.Load() || !c.syncing.CompareAndSwap(false, true) {
			return
		}
	}
}

func (c *linkedinConn) catchUpOnce() {
	select {
	case <-c.stop:
		return
	default:
	}
	if !c.sg.WaitRead(c.stop) {
		return
	}
	began := time.Now()
	resp, err := c.reader.GetConversationsBySyncToken(c.ctx)
	if err != nil {
		logf("linkedin catch-up: %v", err)
		return
	}
	if resp == nil {
		return
	}
	for _, d := range resp.Metadata.DeletedURNs {
		if bare := liBareID(d.Conversation.EntityURN.ID()); bare != "" {
			c.emit(EvChatState, ChatState{ThreadID: bare, Deleted: true})
		}
	}
	c.mu.Lock()
	synced := c.syncedAt
	c.mu.Unlock()
	changed := resp.Elements
	if synced.IsZero() {
		// A token saved with no time came from a version that kept only the previews, so it
		// may be past chats whose messages never came in (18 Dec 2026: replies and new chats
		// sent from LinkedIn's site while the Mac slept). Once: the inbox's newest chats.
		if !c.wait() {
			return
		}
		page, err := c.reader.GetConversationsPage(c.ctx, "")
		if err != nil {
			logf("linkedin catch-up: %v", err)
			return
		}
		if page != nil {
			changed = append(slices.Clip(changed), page.Elements...)
		}
	}
	owed := c.owed
	for _, conv := range changed {
		bare := liBareID(conv.EntityURN.ID())
		if bare == "" {
			continue
		}
		// Before takeConversation, which stores the previews (and counts them as seen).
		need := synced.IsZero() || c.unseen(bare, conv.LastActivityAt.Time, synced.Add(-liClockSkew))
		c.takeConversation(conv, false, true)
		if need && !slices.Contains(owed, bare) {
			owed = append(owed, bare)
		}
	}
	var left []string
	for i, bare := range owed {
		if i == liCatchUpReads {
			left = append(left, owed[i:]...)
			break
		}
		if !c.wait() {
			c.owed = owed[i:]
			return
		}
		if c.readNewest(bare) {
			delete(c.tries, bare)
			continue
		}
		if c.tries == nil {
			c.tries = map[string]int{}
		}
		if c.tries[bare]++; c.tries[bare] < liCatchUpTries {
			left = append(left, bare)
		} else {
			delete(c.tries, bare)
			logf("linkedin catch-up: a chat's messages failed %d times, going on without them", liCatchUpTries)
		}
	}
	c.owed = left
	c.maybeCookieUpdate()
	if len(left) > 0 {
		time.AfterFunc(liCatchUpRest, c.catchUp)
		return
	}
	c.mu.Lock()
	c.syncedAt = began
	c.mu.Unlock()
	st := map[string]any{"li_synced_at": began.UTC().Format(time.RFC3339)}
	if tok := resp.Metadata.NewSyncToken; tok != "" {
		st["li_sync_token"] = tok
	}
	c.emit(EvSyncProgress, map[string]any{"state": st})
}

// unseen says whether a chat's last activity may be a message the store doesn't have.
func (c *linkedinConn) unseen(bare string, at, since time.Time) bool {
	if at.IsZero() {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.threads[bare]
	return at.After(since) && (t == nil || at.After(t.seenMsgAt))
}

// readNewest stores a chat's newest page, as LinkedIn's own app loads it when the chat opens.
func (c *linkedinConn) readNewest(bare string) bool {
	resp, err := c.reader.GetMessagesBefore(c.ctx, c.convURN(bare), time.Now().Add(time.Minute), liMessagesPerThread)
	if err != nil {
		logf("linkedin messages for a chat: %v", err)
		return false
	}
	if resp != nil {
		for _, m := range resp.Elements {
			c.emitMessage(bare, m, true)
		}
	}
	return true
}

func (c *linkedinConn) wait() bool {
	if !c.sg.WaitRead(c.stop) {
		return false
	}
	select {
	case <-c.stop:
		return false
	case <-time.After(jitter(c.pause, 0.3)):
		return true
	}
}

func (c *linkedinConn) backfill() {
	began := time.Now()
	read := false
	cursor := ""
	for page := 0; page < liBackfillPages; page++ {
		if !c.wait() {
			return
		}
		resp, err := c.reader.GetConversationsPage(c.ctx, cursor)
		if err != nil {
			logf("linkedin backfill: %v", err)
			break
		}
		if resp == nil {
			break
		}
		read = true
		for _, conv := range resp.Elements {
			c.takeConversation(conv, false, true)
		}
		cursor = resp.Metadata.NextCursor
		if cursor == "" || len(resp.Elements) == 0 {
			break
		}
	}
	c.backfillRecentThreads()
	// The newest chats just came in: the catch-up after this has nothing older to make up.
	c.mu.Lock()
	if read && c.syncedAt.IsZero() {
		c.syncedAt = began
	}
	c.mu.Unlock()
	c.backfilled.Store(true)
	c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
}

// backfillRecentThreads loads one page of messages for the newest chats, so they open with
// context; older pages load when the user scrolls (FetchHistory).
func (c *linkedinConn) backfillRecentThreads() {
	type th struct {
		id   string
		last time.Time
	}
	c.mu.Lock()
	list := make([]th, 0, len(c.threads))
	for id, t := range c.threads {
		list = append(list, th{id, t.lastActivity})
	}
	c.mu.Unlock()
	slices.SortFunc(list, func(a, b th) int { return b.last.Compare(a.last) })
	if len(list) > liHistoryThreads {
		list = list[:liHistoryThreads]
	}
	for _, t := range list {
		if !c.wait() {
			return
		}
		c.readNewest(t.id)
	}
}

// ─── People and chats ───────────────────────────────────────────────────────

type liPerson struct {
	id, name, user, pic string
	first               bool
}

func liParticipant(p linkedingo.MessagingParticipant) liPerson {
	out := liPerson{id: p.EntityURN.ID()}
	pt := p.ParticipantType
	var pic *linkedingo.VectorImage
	switch {
	case pt.Member != nil:
		out.name = strings.TrimSpace(pt.Member.FirstName.Text + " " + pt.Member.LastName.Text)
		out.user = liSlug(pt.Member.ProfileURL)
		out.first = pt.Member.Distance == linkedingo.MemberDistanceFirst
		pic = pt.Member.ProfilePicture
	case pt.Organization != nil:
		out.name = pt.Organization.Name.Text
		pic = pt.Organization.Logo
	case pt.Custom != nil:
		out.name = pt.Custom.Name.Text
		pic = pt.Custom.Image
	case pt.Agent != nil:
		out.name = pt.Agent.Name.Text
		pic = pt.Agent.ProfilePicture
	}
	if pic != nil {
		out.pic = pic.GetLargestArtifactURL()
	}
	return out
}

// learn records a person's name, username and picture, and names them to the owner when
// something new was learned.
func (c *linkedinConn) learn(p linkedingo.MessagingParticipant) string {
	per := liParticipant(p)
	if per.id == "" {
		return ""
	}
	c.mu.Lock()
	changed := (per.name != "" && c.names[per.id] != per.name) || (per.user != "" && c.users[per.id] != per.user) ||
		(per.pic != "" && c.pics[per.id] == "")
	if per.name != "" {
		c.names[per.id] = per.name
	}
	if per.user != "" {
		c.users[per.id] = per.user
	}
	if per.pic != "" {
		c.pics[per.id] = per.pic
	}
	if per.first {
		c.first[per.id] = true
	}
	c.lower[strings.ToLower(per.id)] = per.id
	c.mu.Unlock()
	if per.first {
		c.out.accepted(per.id)
	}
	if changed && per.id != c.selfID {
		c.emit(EvContact, ContactInfo{Handle: per.id, Name: per.name, Source: "profile", Username: per.user, AvatarURL: per.pic})
	}
	return per.id
}

func (c *linkedinConn) party(id string) Party {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Party{Handle: id, Name: c.names[id], Username: c.users[id]}
}

// takeConversation records a chat (kind, title, people, request, replies, mute) and, when
// asked, stores the messages it carries.
func (c *linkedinConn) takeConversation(conv linkedingo.Conversation, live, withMessages bool) {
	bare := liBareID(conv.EntityURN.ID())
	if bare == "" {
		return
	}
	var parts []string
	for _, p := range conv.ConversationParticipants {
		if id := c.learn(p); id != "" && id != c.selfID {
			parts = append(parts, id)
		}
	}
	replyOff := slices.ContainsFunc(conv.DisabledFeatures, func(f linkedingo.DisabledFeature) bool {
		return f.DisabledFeature == linkedingo.ConversationFeatureReply
	})
	c.mu.Lock()
	t := c.threads[bare]
	if t == nil {
		t = &liThread{}
		c.threads[bare] = t
	}
	t.group = conv.GroupChat
	if conv.Title != "" {
		t.title = conv.Title
	}
	if len(parts) > 0 {
		t.parts = parts
	}
	if at := conv.LastActivityAt.Time; at.After(t.lastActivity) {
		t.lastActivity = at
	}
	if conv.State != "" {
		t.pending = conv.State == linkedingo.ConversationStatePending
	}
	t.replyDisabled = replyOff
	var muteEv *MuteState
	if conv.NotificationStatus != "" {
		muted := conv.NotificationStatus == linkedingo.NotificationStatusMute
		if t.muted == nil || *t.muted != muted {
			end := int64(0)
			if muted {
				end = -1
			}
			muteEv = &MuteState{Muted: muted, EndMs: end, Live: live}
		}
		t.muted = &muted
	}
	c.mu.Unlock()
	if muteEv != nil {
		c.emit(EvChatState, ChatState{ThreadID: bare, Mute: muteEv})
	}
	// Read on another device: LinkedIn sends the chat back with read set.
	if live && conv.Read && !conv.LastReadAt.IsZero() {
		at := conv.LastReadAt.Time
		c.emit(EvReceipt, Receipt{ThreadID: bare, Type: "read_self", From: Party{Handle: c.selfID}, At: at, ReadUpTo: &at})
	}
	if withMessages {
		for _, m := range conv.Messages.Elements {
			c.emitMessage(bare, m, true)
		}
	}
}

func (c *linkedinConn) threadOf(m linkedingo.Message) string {
	for _, u := range []linkedingo.URN{m.ConversationURN, m.Conversation.EntityURN, m.BackendConversationURN} {
		if bare := liBareID(u.ID()); bare != "" {
			return bare
		}
	}
	return ""
}

func (c *linkedinConn) remember(id string, meta liMsgMeta) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.msgMeta[id]; !ok {
		c.msgOrder = append(c.msgOrder, id)
		if len(c.msgOrder) > liMsgMetaCap {
			delete(c.msgMeta, c.msgOrder[0])
			c.msgOrder = c.msgOrder[1:]
		}
	}
	c.msgMeta[id] = meta
}

// ─── Inbound ────────────────────────────────────────────────────────────────

func (c *linkedinConn) handleEvent(e *linkedingo.DecoratedEvent) {
	if e == nil {
		return
	}
	d := e.Payload.Data
	switch {
	case d.DecoratedConversation != nil:
		c.takeConversation(d.DecoratedConversation.Result, true, false)
	case d.DecoratedConversationDelete != nil:
		if bare := liBareID(d.DecoratedConversationDelete.Result.EntityURN.ID()); bare != "" {
			c.emit(EvChatState, ChatState{ThreadID: bare, Deleted: true})
		}
	case d.DecoratedMessage != nil:
		m := d.DecoratedMessage.Result
		thread := c.threadOf(m)
		id := liBareID(m.EntityURN.ID())
		switch m.MessageBodyRenderFormat {
		case linkedingo.MessageBodyRenderFormatRecalled:
			c.emit(EvMessageDelete, MessageDelete{ExternalID: id, ThreadID: thread, ForAll: true})
			return
		case linkedingo.MessageBodyRenderFormatEdited:
			c.emit(EvMessageEdit, MessageEdit{ExternalID: id, ThreadID: thread, BodyText: m.Body.Text, EditedAt: time.Now()})
			return
		}
		c.emitMessage(thread, m, false)
		c.ack(m)
	case d.DecoratedSeenReceipt != nil:
		r := d.DecoratedSeenReceipt.Result
		id := liBareID(r.Message.EntityURN.ID())
		c.mu.Lock()
		thread := c.msgMeta[id].thread
		c.mu.Unlock()
		if thread == "" {
			thread = c.threadOf(r.Message)
		}
		if thread == "" {
			return
		}
		seer := r.SeenByParticipant.EntityURN.ID()
		typ := "read"
		if seer == c.selfID {
			typ = "read_self"
		}
		at := r.SeenAt.Time
		if at.IsZero() {
			at = time.Now()
		}
		c.emit(EvReceipt, Receipt{ThreadID: thread, ExternalIDs: []string{id}, Type: typ, From: c.party(seer), At: at, ReadUpTo: &at})
	case d.DecoratedReactionSummary != nil:
		r := d.DecoratedReactionSummary.Result
		id := liBareID(r.Message.EntityURN.ID())
		c.mu.Lock()
		thread := c.msgMeta[id].thread
		c.mu.Unlock()
		if thread == "" {
			thread = c.threadOf(r.Message)
		}
		actor := c.learn(r.Actor)
		emoji := r.ReactionSummary.Emoji
		if !r.ReactionAdded {
			emoji = ""
		}
		fromMe := actor == c.selfID
		if fromMe {
			c.mu.Lock()
			if emoji == "" {
				delete(c.myReact, id)
			} else {
				c.myReact[id] = emoji
			}
			c.mu.Unlock()
		}
		c.emit(EvReaction, Reaction{ExternalID: id, ThreadID: thread, Sender: c.party(actor), Emoji: emoji, At: time.Now(), FromMe: fromMe})
	}
}

// ack tells LinkedIn a live message arrived, as the web app does, once per message.
func (c *linkedinConn) ack(m linkedingo.Message) {
	if m.EntityURN.IsEmpty() || m.Sender.EntityURN.ID() == c.selfID {
		return
	}
	key := m.EntityURN.String()
	c.mu.Lock()
	if c.acked[key] {
		c.mu.Unlock()
		return
	}
	c.acked[key] = true
	c.ackOrder = append(c.ackOrder, key)
	if len(c.ackOrder) > liAckedCap {
		delete(c.acked, c.ackOrder[0])
		c.ackOrder = c.ackOrder[1:]
	}
	c.mu.Unlock()
	go func() {
		ctx, cancel := context.WithTimeout(c.ctx, 20*time.Second)
		defer cancel()
		if err := c.client.AcknowledgeDelivery(ctx, linkedingo.DeliveryMechanismRealtime, m.EntityURN); err != nil {
			logf("linkedin delivery ack: %v", err)
		}
	}()
}

func (c *linkedinConn) emitMessage(thread string, m linkedingo.Message, history bool) {
	id := liBareID(m.EntityURN.ID())
	if id == "" {
		return
	}
	if thread == "" {
		thread = c.threadOf(m)
	}
	if thread == "" {
		return
	}
	if m.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatRecalled {
		return
	}
	if len(m.Conversation.ConversationParticipants) > 0 {
		c.takeConversation(m.Conversation, false, false)
	}
	sender := c.learn(m.Sender)
	out := liBuildMessage(m, sender == c.selfID)
	out.ExternalID, out.ThreadID, out.History = id, thread, history
	out.Sender = c.party(sender)
	if out.SentAt.IsZero() {
		out.SentAt = time.Now()
	}

	c.mu.Lock()
	t := c.threads[thread]
	var other string
	if t != nil {
		if t.group {
			out.ThreadKind, out.ThreadName = "group", t.title
		}
		if t.pending {
			out.PlatformStatus = "pending"
		}
		if len(t.parts) > 0 {
			other = t.parts[0]
		}
		if out.SentAt.After(t.lastActivity) {
			t.lastActivity = out.SentAt
		}
	}
	if out.Direction == "inbound" && out.ThreadKind != "group" {
		other = sender
	}
	// What the store keeps: a sender, and in a DM the other person.
	keep := sender != "" && (out.ThreadKind == "group" || other != "")
	if at := m.DeliveredAt.Time; keep && t != nil && at.After(t.seenMsgAt) {
		t.seenMsgAt = at
	}
	known := other != "" && c.first[other]
	c.mu.Unlock()
	if out.ThreadKind != "group" && other != "" {
		p := c.party(other)
		out.OtherParty = &p
		out.IsKnownContact = known
	}
	if out.ThreadKind == "group" && out.Direction == "inbound" {
		out.Mentioned = liMentionsSelf(m.Body, c.selfID)
	}
	c.remember(id, liMsgMeta{thread: thread, sender: sender, at: out.SentAt, text: out.BodyText})
	c.emit(EvMessage, out)
	if !keep && !history {
		// A live message the store can't keep yet (a chat whose people aren't known, such as
		// one just started on LinkedIn's site): catch-up learns the chat and reads its newest page.
		go c.catchUp()
	}
}

// liBuildMessage turns a LinkedIn message's body and render content into ours (no ids, no
// people: emitMessage fills those).
func liBuildMessage(m linkedingo.Message, fromMe bool) Message {
	out := Message{ThreadKind: "dm", Direction: "inbound", BodyText: m.Body.Text, SentAt: m.DeliveredAt.Time}
	if fromMe {
		out.Direction = "outbound"
	}
	if m.MessageBodyRenderFormat == linkedingo.MessageBodyRenderFormatSystem {
		out.Activity = &Activity{Kind: "notice", Text: m.Body.Text}
		out.BodyText = ""
		return out
	}
	for _, rc := range m.RenderContent {
		switch {
		case rc.VectorImage != nil:
			u := rc.VectorImage.GetLargestArtifactURL()
			a := rc.VectorImage.GetLargestArtifact()
			out.Attach = append(out.Attach, Attachment{Kind: "image", Width: a.Width, Height: a.Height, URL: u, MediaRef: "li:" + u})
		case rc.File != nil:
			f := rc.File
			kind := "document"
			if strings.HasPrefix(f.MediaType, "image/") {
				kind = "image"
			}
			out.Attach = append(out.Attach, Attachment{Kind: kind, Mime: f.MediaType, Name: f.Name, Size: int64(f.ByteSize), URL: f.URL, MediaRef: "li:" + f.URL})
		case rc.Audio != nil:
			out.Attach = append(out.Attach, Attachment{Kind: "voice", Mime: "audio/mp4", Duration: int(rc.Audio.Duration.Duration / time.Second),
				URL: rc.Audio.URL, MediaRef: "li:" + rc.Audio.URL})
		case rc.Video != nil:
			v := rc.Video
			var best linkedingo.ProgressiveDownloadMetadata
			for _, s := range v.ProgressiveStreams {
				if len(s.StreamingLocations) > 0 && s.Width*s.Height >= best.Width*best.Height {
					best = s
				}
			}
			u := ""
			if len(best.StreamingLocations) > 0 {
				u = best.StreamingLocations[0].URL
			}
			mime := best.MediaType
			if mime == "" {
				mime = "video/mp4"
			}
			out.Attach = append(out.Attach, Attachment{Kind: "video", Mime: mime, Size: int64(best.Size), Width: best.Width, Height: best.Height,
				Duration: int(v.Duration.Duration / time.Second), URL: u, MediaRef: "li:" + u})
		case rc.ExternalMedia != nil:
			e := rc.ExternalMedia
			out.Attach = append(out.Attach, Attachment{Kind: "gif", Width: e.Media.OriginalWidth, Height: e.Media.OriginalHeight,
				URL: e.Media.URL, MediaRef: "li:" + e.Media.URL, Caption: e.Title})
		case rc.ForwardedMessage != nil:
			if out.BodyText == "" {
				out.BodyText = rc.ForwardedMessage.ForwardedBody.Text
			}
		case rc.RepliedMessageContent != nil:
			o := rc.RepliedMessageContent.OriginalMessage
			out.ReplyToID = liBareID(o.EntityURN.ID())
			out.QuotedText = o.Body.Text
		case rc.CallMessageContent != nil:
			act := &Activity{Kind: "call"}
			if rc.CallMessageContent.CallStatus == linkedingo.CallStatusMissed {
				act.Outcome = "missed"
			}
			out.Activity = act
		case rc.VideoMeeting != nil:
			out.Activity = &Activity{Kind: "call", Video: true}
		case rc.AwayMessage != nil:
			if out.BodyText == "" {
				out.BodyText = rc.AwayMessage.Text.Text
			}
		case rc.UnavailableContent != nil:
			out.Unsupported = "unavailable"
			if out.BodyText == "" {
				out.BodyText = rc.UnavailableContent.UnavailableReason.Text
			}
		case rc.HostURNData != nil:
			if out.BodyText == "" && m.RenderContentFallback != "" {
				out.BodyText = m.RenderContentFallback
			}
		}
	}
	for i := range out.Attach {
		if out.Attach[i].MediaRef == "li:" {
			out.Attach[i].MediaRef = ""
		}
	}
	if out.BodyText == "" && len(out.Attach) == 0 && out.Activity == nil && m.RenderContentFallback != "" {
		out.BodyText = m.RenderContentFallback
	}
	return out
}

// liMentionsSelf: a mention in the text points at the account's own member id.
func liMentionsSelf(body linkedingo.AttributedText, self string) bool {
	for _, a := range body.Attributes {
		if e := a.AttributeKind.Entity; e != nil && e.URN.ID() == self {
			return true
		}
	}
	return false
}

// ─── Outbound ───────────────────────────────────────────────────────────────

func (c *linkedinConn) isNewChat(thread string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.threads[thread]
	return t == nil || t.lastActivity.IsZero() || time.Since(t.lastActivity) > c.sg.limits.StaleChatAfter
}

// member turns a member id that may have been lowercased on the way back into the real one.
func (c *linkedinConn) member(id string) (string, bool) {
	if !liMemberRe.MatchString(id) {
		return "", false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if real, ok := c.lower[strings.ToLower(id)]; ok {
		return real, true
	}
	if strings.HasPrefix(id, "ACo") && strings.ToLower(id) != id {
		return id, true // never lowercased: the case is still real
	}
	return "", false
}

// linkedinOriginToken: the origin token LinkedIn takes is a UUID, the same on every try of one
// send so LinkedIn keeps one copy. The worker's key is the send's client_msg_id (a UUID), and
// "<key>:<n>" for the further parts of a long text: those get a UUID made from the key, the
// same each time. No key: a fresh one.
func linkedinOriginToken(clientID string) string {
	if clientID == "" {
		return uuid.NewString()
	}
	if id, err := uuid.Parse(clientID); err == nil && len(clientID) == 36 {
		return id.String()
	}
	return uuid.NewSHA1(linkedinTokenSpace, []byte(clientID)).String()
}

// linkedinTokenSpace: the namespace of the UUIDs linkedinOriginToken makes (fixed, so they repeat).
var linkedinTokenSpace = uuid.MustParse("6f1d8c52-3b7e-4c1a-9f0e-2a5d7b8c4e19")

// linkedinMentions turns the server's spans (UTF-16 units over the exact text, ids are
// member ids) into LinkedIn's entity attributes, which count runes (Unicode code points:
// mautrix-linkedin's matrixfmt). A span that doesn't line up goes as plain text.
func linkedinMentions(text string, ranges []mentionRange, resolve func(string) (string, bool)) []linkedingo.SendMessageAttribute {
	if len(ranges) == 0 {
		return nil
	}
	units := utf16.Encode([]rune(text))
	midChar := func(i int) bool { return i > 0 && i < len(units) && units[i] >= 0xDC00 && units[i] <= 0xDFFF }
	runeAt := func(u int) int { return len(utf16.Decode(units[:u])) }
	sorted := slices.Clone(ranges)
	slices.SortStableFunc(sorted, func(a, b mentionRange) int { return cmp.Compare(a.At, b.At) })
	var out []linkedingo.SendMessageAttribute
	end := 0
	for _, r := range sorted {
		why := ""
		id := ""
		switch {
		case r.At < 0 || r.Len <= 0 || r.At > len(units) || r.Len > len(units)-r.At:
			why = "outside the text"
		case r.At < end:
			why = "overlaps another mention"
		case midChar(r.At) || midChar(r.At+r.Len):
			why = "splits a character"
		default:
			var ok bool
			if id, ok = resolve(r.ID); !ok {
				why = "not a member id"
			}
		}
		if why != "" {
			logf("linkedin mention dropped, sent as plain text: at %d len %d (%s)", r.At, r.Len, why)
			continue
		}
		start := runeAt(r.At)
		out = append(out, linkedingo.SendMessageAttribute{
			Start: start, Length: runeAt(r.At+r.Len) - start,
			AttributeKindUnion: linkedingo.AttributeKind{Entity: &linkedingo.Entity{URN: linkedingo.NewURN(id).AsFsdProfile()}},
		})
		end = r.At + r.Len
	}
	return out
}

func (c *linkedinConn) Send(ctx context.Context, p sendParams) (*SendResult, error) {
	res, err := c.send(ctx, p)
	if err != nil {
		return nil, c.sendError(err)
	}
	return res, nil
}

func (c *linkedinConn) send(ctx context.Context, p sendParams) (*SendResult, error) {
	a := p.Attachment
	if a != nil && p.Text != "" && strings.HasPrefix(bareMime(blobMime(a)), "audio/") {
		return nil, &notSent{reason: "caption_unsupported", err: errors.New("linkedin voice messages carry no text")}
	}
	if err := metaFileTooLarge(a, false); err != nil {
		return nil, err
	}
	recipient := ""
	if liMemberRe.MatchString(p.ThreadID) {
		real, ok := c.member(p.ThreadID)
		if !ok {
			return nil, &notSent{reason: "not_found", err: errors.New("unknown linkedin member")}
		}
		recipient = real
	}
	c.mu.Lock()
	t := c.threads[p.ThreadID]
	replyOff, pending := t != nil && t.replyDisabled, t != nil && t.pending
	c.mu.Unlock()
	if replyOff {
		return nil, &providerRefusal{reason: "linkedin_replies_disabled", err: errors.New("this conversation doesn't take replies")}
	}
	if err := c.sg.CheckSend(SendIntent{ThreadID: p.ThreadID, Text: p.Text, NewChat: p.newChat(c.isNewChat), Queued: p.Queued}); err != nil {
		return nil, err
	}
	body := linkedingo.SendMessageBody{Text: p.Text, Attributes: linkedinMentions(p.Text, p.Mentions, c.member)}

	var rc []linkedingo.SendRenderContent
	var sent *Attachment
	if a != nil {
		r, att, err := c.upload(ctx, a)
		if err != nil {
			return nil, err
		}
		rc, sent = append(rc, r), att
	}
	if p.ReplyToID != "" {
		c.mu.Lock()
		meta, ok := c.msgMeta[p.ReplyToID]
		c.mu.Unlock()
		if ok && meta.sender != "" {
			text := meta.text
			if text == "" {
				text = p.ReplyText
			}
			rc = append(rc, linkedingo.SendRenderContent{RepliedMessageContent: &linkedingo.SendRepliedMessage{
				OriginalSenderURN:  linkedingo.NewURN(meta.sender).WithPrefix("urn:li:msg_messagingParticipant:urn:li:fsd_profile"),
				OriginalSendAt:     jsontime.UM(meta.at),
				OriginalMessageURN: c.msgURN(p.ReplyToID),
				MessageBody:        linkedingo.AttributedText{Text: text},
			}})
		} else {
			logf("linkedin reply target not known here, sent without the quote")
		}
	}
	txid := linkedinOriginToken(p.ClientID)

	var resp *linkedingo.MessageSentResponse
	var err error
	thread := p.ThreadID
	if recipient != "" {
		conv, ferr := c.dmWith(ctx, recipient)
		if ferr != nil {
			return nil, ferr
		}
		if conv != "" {
			thread = conv
			resp, err = c.client.SendMessage(ctx, c.convURN(conv), body, rc, txid, "")
		} else {
			resp, err = c.client.NewChat(ctx, "", []linkedingo.URN{linkedingo.NewURN(recipient).AsFsdProfile()}, body, rc, txid)
		}
	} else {
		var state linkedingo.ConversationState
		if pending {
			state = linkedingo.ConversationStateAccepted // replying accepts the request, as on linkedin.com
		}
		resp, err = c.client.SendMessage(ctx, c.convURN(p.ThreadID), body, rc, txid, state)
	}
	if err != nil {
		return nil, err
	}
	out := &SendResult{ThreadID: thread, SentAt: time.Now(), Attachment: sent}
	if resp != nil {
		out.ExternalID = liBareID(resp.Data.EntityURN.ID())
		if conv := c.threadOf(resp.Data); conv != "" {
			out.ThreadID = conv
		}
		if !resp.Data.DeliveredAt.IsZero() {
			out.SentAt = resp.Data.DeliveredAt.Time
		}
	}
	if liMemberRe.MatchString(out.ThreadID) {
		return nil, errors.New("linkedin gave no conversation for the new chat") // unknown: the parent never resends
	}
	c.mu.Lock()
	if t := c.threads[out.ThreadID]; t != nil {
		t.lastActivity = out.SentAt
		t.pending = false
	} else {
		c.threads[out.ThreadID] = &liThread{lastActivity: out.SentAt, parts: liNonEmpty(recipient)}
	}
	c.mu.Unlock()
	if out.ExternalID != "" {
		c.remember(out.ExternalID, liMsgMeta{thread: out.ThreadID, sender: c.selfID, at: out.SentAt, text: p.Text})
	}
	return out, nil
}

func liNonEmpty(s string) []string {
	if s == "" {
		return nil
	}
	return []string{s}
}

// dmWith finds the existing one-to-one chat with a member ("" when there is none).
func (c *linkedinConn) dmWith(ctx context.Context, member string) (string, error) {
	convs, err := c.client.GetConversationsByRecipient(ctx, linkedingo.NewURN(member).AsFsdProfile())
	if err != nil {
		return "", err
	}
	for _, conv := range convs {
		if conv.GroupChat {
			continue
		}
		c.takeConversation(conv, false, false)
		if bare := liBareID(conv.EntityURN.ID()); bare != "" {
			return bare, nil
		}
	}
	return "", nil
}

// upload sends a file the way linkedin.com does (mautrix-linkedin handlematrix.go): images
// and documents as files, videos as a video, and voice notes (AAC in MP4 only) as audio.
func (c *linkedinConn) upload(ctx context.Context, a *MediaBlob) (linkedingo.SendRenderContent, *Attachment, error) {
	mime := bareMime(blobMime(a))
	name := a.Name
	if name == "" {
		name = "file"
	}
	size := len(a.Data)
	kind, upType := "document", linkedingo.MediaUploadTypeFileAttachment
	switch {
	case strings.HasPrefix(mime, "image/"):
		kind, upType = "image", linkedingo.MediaUploadTypePhotoAttachment
	case strings.HasPrefix(mime, "video/"):
		kind, upType = "video", linkedingo.MediaUploadTypeVideoAttachment
	case mime == "audio/mp4" || mime == "audio/x-m4a" || mime == "audio/m4a" || mime == "audio/aac":
		kind, upType = "voice", linkedingo.MediaUploadTypeVoiceMessage
	}
	urn, err := c.client.UploadMedia(ctx, upType, name, mime, size, bytes.NewReader(a.Data))
	if err != nil {
		return linkedingo.SendRenderContent{}, nil, errUpload(err)
	}
	att := &Attachment{Kind: kind, Mime: mime, Name: a.Name, Size: int64(size)}
	switch kind {
	case "video":
		return linkedingo.SendRenderContent{Video: &linkedingo.SendVideo{
			Media: urn, TrackingID: urn,
			Thumbnail: linkedingo.SendThumbnail{Artifacts: []linkedingo.SendArtifacts{{}}},
			ProgressiveStreams: []linkedingo.SendProgressiveStreams{{MediaType: mime, Size: size,
				StreamingLocations: []linkedingo.SendURL{{URL: "blob:https://www.linkedin.com/" + uuid.NewString()}}}},
		}}, att, nil
	case "voice":
		return linkedingo.SendRenderContent{Audio: &linkedingo.SendAudio{AssetURN: urn, ByteSize: size}}, att, nil
	}
	return linkedingo.SendRenderContent{File: &linkedingo.SendFile{AssetURN: urn, Name: name, MediaType: mime, ByteSize: size}}, att, nil
}

// sendError sorts a LinkedIn error the way mautrix-linkedin's wrapLinkedInError marks the
// certain ones. Timeouts and anything unclear stay raw: the parent records them unknown
// and never resends.
func (c *linkedinConn) sendError(err error) error {
	return linkedinSendError(err, c.sg)
}

func linkedinSendError(err error, sg *Safeguards) error {
	var ns *notSent
	var pr *providerRefusal
	if _, wait := RetryAfter(err); wait || errors.As(err, &ns) || errors.As(err, &pr) {
		return err
	}
	if errors.Is(err, linkedingo.ErrClientIsNil) {
		return &notSent{reason: "not_connected", err: err}
	}
	if errors.Is(err, linkedingo.ErrTokenInvalidated) {
		return &providerRefusal{reason: "linkedin_logged_out", err: err}
	}
	var re *linkedingo.ResponseError
	if errors.As(err, &re) {
		switch re.StatusCode {
		case http.StatusUnauthorized:
			return &providerRefusal{reason: "linkedin_logged_out", err: err}
		case http.StatusForbidden:
			if sg != nil {
				sg.RecordRefusal()
			}
			return &providerRefusal{reason: "linkedin_refused", err: err}
		case http.StatusNotFound:
			return &providerRefusal{reason: "linkedin_thread_not_found", err: err}
		case http.StatusTooManyRequests, 999:
			return &limitError{ErrProviderRateLimited, time.Hour}
		}
	}
	return err
}

func (c *linkedinConn) MarkRead(ctx context.Context, p markReadParams) error {
	if _, err := c.client.MarkConversationRead(ctx, c.convURN(p.ThreadID)); err != nil {
		return err
	}
	return nil
}

// MarkUnread is linkedin.com's "Mark as unread": the same call as MarkRead with the other value,
// and reading the chat (MarkRead) takes it off again.
func (c *linkedinConn) MarkUnread(ctx context.Context, p markUnreadParams) error {
	if err := c.sg.CheckAction(); err != nil {
		return err
	}
	if _, err := c.client.MarkConversationUnread(ctx, c.convURN(p.ThreadID)); err != nil {
		// Told apart as a send's answer is: a 429 waits, a chat LinkedIn doesn't know is never tried
		// again. Not counted among the refused sends that pause the account's sending.
		return linkedinSendError(err, nil)
	}
	return nil
}

// React keeps one reaction per message from the account, as linkedin.com does: the old one
// goes before the new one is added.
func (c *linkedinConn) React(ctx context.Context, p reactParams) error {
	urn := c.msgURN(p.ExternalID)
	c.mu.Lock()
	prev := c.myReact[p.ExternalID]
	c.mu.Unlock()
	if prev != "" && prev != p.Emoji {
		if err := c.client.RemoveReaction(ctx, urn, prev); err != nil {
			return err
		}
	}
	if p.Emoji != "" && p.Emoji != prev {
		if err := c.client.SendReaction(ctx, urn, p.Emoji); err != nil {
			return err
		}
	}
	c.mu.Lock()
	if p.Emoji == "" {
		delete(c.myReact, p.ExternalID)
	} else {
		c.myReact[p.ExternalID] = p.Emoji
	}
	c.mu.Unlock()
	return nil
}

// Edit sends the new text as typed, with the people tagged in it by place (as a send's,
// linkedinMentions): an edit replaces the whole body, so a tag not sent again is gone.
func (c *linkedinConn) Edit(ctx context.Context, p editParams) error {
	return c.client.EditMessage(ctx, c.msgURN(p.ExternalID), c.editBody(p))
}

func (c *linkedinConn) editBody(p editParams) linkedingo.SendMessageBody {
	return linkedingo.SendMessageBody{Text: p.Text, Attributes: linkedinMentions(p.Text, p.Mentions, c.member)}
}

func (c *linkedinConn) Unsend(ctx context.Context, p unsendParams) error {
	return c.client.RecallMessage(ctx, c.msgURN(p.ExternalID))
}

// SetMute: LinkedIn mutes a chat until unmuted (no timer). A timed mute that already ended
// is a no-op; any other mute is a mute.
func (c *linkedinConn) SetMute(ctx context.Context, p muteParams) error {
	if err := c.sg.CheckAction(); err != nil {
		return err
	}
	if p.Muted && p.EndMs > 0 && p.EndMs <= time.Now().UnixMilli() {
		return nil
	}
	status := linkedingo.NotificationStatusActive
	if p.Muted {
		status = linkedingo.NotificationStatusMute
	}
	if err := c.client.SetNotificationStatus(ctx, c.convURN(p.ThreadID), status); err != nil {
		return err
	}
	muted := p.Muted
	c.mu.Lock()
	if t := c.threads[p.ThreadID]; t != nil {
		t.muted = &muted
	}
	c.mu.Unlock()
	return nil
}

func (c *linkedinConn) FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error) {
	before := time.Time{}
	if p.BeforeUnixMs > 0 {
		before = time.UnixMilli(p.BeforeUnixMs)
	} else if p.BeforeID != "" {
		c.mu.Lock()
		before = c.msgMeta[p.BeforeID].at
		c.mu.Unlock()
	}
	if p.Cursor == "" && before.IsZero() {
		return nil, errors.New("no anchor: need the oldest message's time or a cursor")
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	count := liMessagesPerThread
	var resp *linkedingo.CollectionResponse[linkedingo.MessageMetadata, linkedingo.Message]
	var err error
	if p.Cursor != "" {
		resp, err = c.client.GetMessagesWithPrevCursor(ctx, c.convURN(p.ThreadID), p.Cursor, count)
	} else {
		resp, err = c.client.GetMessagesBefore(ctx, c.convURN(p.ThreadID), before, count)
	}
	if err != nil {
		return nil, err
	}
	if resp == nil {
		return &HistoryResult{}, nil
	}
	for _, m := range resp.Elements {
		c.emitMessage(p.ThreadID, m, true)
	}
	n := len(resp.Elements)
	return &HistoryResult{Count: n, HasMore: n > 0 && resp.Metadata.PrevCursor != "", Cursor: resp.Metadata.PrevCursor}, nil
}

// ListChats returns one page (20) of the primary inbox; the server walks it only when the
// user reaches the bottom of their chat list. Requests and spam are never asked.
func (c *linkedinConn) ListChats(ctx context.Context, cursor string) (*ChatPage, error) {
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	resp, err := c.client.GetConversationsPage(ctx, cursor)
	if err != nil {
		return nil, err
	}
	page := &ChatPage{Threads: []ChatSummary{}}
	if resp == nil {
		return page, nil
	}
	for _, conv := range resp.Elements {
		c.takeConversation(conv, false, false)
		if bare := liBareID(conv.EntityURN.ID()); bare != "" {
			page.Threads = append(page.Threads, ChatSummary{ThreadID: bare, LastMs: conv.LastActivityAt.UnixMilli(), Group: conv.GroupChat})
		}
	}
	page.Cursor = resp.Metadata.NextCursor
	page.HasMore = page.Cursor != "" && len(resp.Elements) > 0
	return page, nil
}

// FetchLatest brings in a chat's newest page; its cursor continues backwards.
func (c *linkedinConn) FetchLatest(ctx context.Context, threadID string) (*HistoryResult, error) {
	return c.FetchHistory(ctx, historyParams{AccountID: c.accountID, ThreadID: threadID, BeforeUnixMs: time.Now().Add(time.Minute).UnixMilli()})
}

func (c *linkedinConn) Avatar(ctx context.Context, handle string) (*MediaBlob, error) {
	return c.AvatarFrom(ctx, handle, "")
}

// AvatarFrom: a person's picture from the link this session's chat list gave, else from `kept` (the link the server
// kept from an earlier session, only ever LinkedIn's media host); the account's own from sign-in. One read, paced
// like the rest.
func (c *linkedinConn) AvatarFrom(ctx context.Context, handle, kept string) (*MediaBlob, error) {
	u, fromKept := c.avatarLink(handle, kept)
	if u == "" {
		return nil, nil
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	blob, err := c.download(ctx, u)
	// A kept link LinkedIn no longer serves (its signed links expire): no picture for now. The next chat list
	// that shows them brings a fresh link, and a changed one makes their photo due again.
	if fromKept && liLinkGone(err) {
		return nil, nil
	}
	return blob, err
}

// avatarLink: which link AvatarFrom reads, and whether it is the kept one.
func (c *linkedinConn) avatarLink(handle, kept string) (string, bool) {
	c.mu.Lock()
	u := c.pics[handle]
	if u == "" {
		if real, ok := c.lower[strings.ToLower(handle)]; ok {
			u = c.pics[real]
		}
	}
	if u == "" && (handle == c.accountID || strings.EqualFold(handle, c.selfID)) {
		u = c.avatar
	}
	c.mu.Unlock()
	if u == "" && liPictureLink(kept) {
		return kept, true
	}
	return u, false
}

// liLinkGone: LinkedIn refused the link itself (expired or removed), not a rate limit or a fault on its side.
func liLinkGone(err error) bool {
	var re *linkedingo.ResponseError
	return errors.As(err, &re) && re.StatusCode >= 400 && re.StatusCode < 500 && re.StatusCode != http.StatusTooManyRequests
}

// liPictureLink: a link on LinkedIn's media host, the only kind a kept picture link may be.
func liPictureLink(u string) bool {
	p, err := url.Parse(u)
	return err == nil && p.Scheme == "https" && p.Host == "media.licdn.com"
}

func (c *linkedinConn) download(ctx context.Context, u string) (*MediaBlob, error) {
	data, err := c.client.DownloadBytes(ctx, u)
	if err != nil {
		return nil, err
	}
	return &MediaBlob{Data: data, Mime: http.DetectContentType(data)}, nil
}

func (c *linkedinConn) DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error) {
	u, ok := strings.CutPrefix(ref, "li:")
	if !ok || u == "" {
		return nil, errors.New("not a linkedin media ref")
	}
	return c.download(ctx, u)
}

// GroupMembers: the people of a group chat, from what the chat list already said (no request).
func (c *linkedinConn) GroupMembers(_ context.Context, thread string) (*GroupMembers, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.threads[thread]
	if t == nil {
		return &GroupMembers{Members: []Mention{}}, nil
	}
	if !t.group {
		return nil, nil
	}
	members := []Mention{}
	seen := map[string]bool{}
	for _, id := range t.parts {
		if seen[id] || !liMemberRe.MatchString(id) {
			continue
		}
		seen[id] = true
		members = append(members, Mention{Token: id, Handle: id, Name: c.names[id], Username: c.users[id], Self: id == c.selfID})
	}
	return &GroupMembers{Members: members}, nil
}
