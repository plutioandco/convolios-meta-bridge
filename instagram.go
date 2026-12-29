package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/util/jsontime"
	"go.mau.fi/util/ptr"
)

// Instagram over instameow, the protocol Meta forced in July 2026: receive
// on the gateway websocket, everything else through web GraphQL. Instagram
// removed end-to-end encryption on 2026-05-08, so every DM arrives here.
//
// Thread ids: we key threads by thread_key (the FBID), which every message
// and delta carries. The two GraphQL ids (IGID for send/react/edit/history,
// IGThreadID for read/unsend) are cached per thread and looked up on demand.

const (
	igBackfillPages     = 10 // mailbox pages (5 threads each) on first connect (a light first sync)
	igHistoryThreads    = 10 // most recent threads that get one page of messages
	igMessagesPerThread = 20 // one page per thread on first connect
	igBatchDelay        = 2 * time.Second
)

type igThreadIDs struct {
	igid, threadID string
	isGroup        bool
	name           string
	folder         string
	lastActivity   time.Time
	others         []string // participant FBIDs other than us
	muted          *bool    // last mute sent (the list comes again with every refresh)
}

type instagramConn struct {
	b         *Bridge
	client    *instameow.Client
	jar       *cookies.Cookies
	accountID string // our own FBID (thread participants are keyed by FBID)
	username  string
	sg        *Safeguards
	linkedAt  time.Time

	// Connected from the saved connection state, without loading instagram.com (mautrix-meta's
	// cache_connection_state). A restart that reloads the page counts toward Meta's hourly limit.
	fromCache   bool
	everUp      atomic.Bool
	connSavedAt atomic.Int64

	initialMailbox *slidetypes.Mailbox
	backfilled     atomic.Bool
	backfilling    atomic.Bool

	mu          sync.Mutex
	threads     map[string]*igThreadIDs // thread_key → ids
	names       map[string]string       // fbid → name
	users       map[string]string       // fbid → username
	pics        map[string]string       // fbid → profile picture URL
	peers       map[string]string       // DM thread → the other person's fbid (from their messages or a lookup)
	peerAsked   map[string]bool         // DM threads already looked up once
	lastCookies map[string]string

	stopOnce sync.Once
	stop     chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
}

func (b *Bridge) newInstaClient(jar *cookies.Cookies, seqID int64, seqTS time.Time, handler instameow.EventHandler) *instameow.Client {
	cli := instameow.NewClient(instameow.ClientParams{
		Cookies:       jar,
		Log:           b.logger.With().Str("channel", "instagram").Logger(),
		Settings:      b.httpSettings(),
		SeqID:         seqID,
		SeqIDTS:       seqTS,
		EventHandler:  handler,
		DisableTyping: true, // typing costs 2 extra connections (mautrix)
	})
	b.pinProxy(cli.GetHTTP())
	return cli
}

func (b *Bridge) loginInstagram(ctx context.Context, p loginParams) (any, *rpcErr) {
	return b.openInstagram(ctx, p.Cookies, "", time.Now(), nil, true)
}

func (b *Bridge) resumeInstagram(ctx context.Context, p resumeParams) (any, *rpcErr) {
	linked := p.LinkedAt
	if linked.IsZero() {
		linked = time.Now().Add(-30 * 24 * time.Hour)
	}
	return b.openInstagram(ctx, p.Cookies, p.AccountID, linked, p.State, false)
}

func (b *Bridge) openInstagram(ctx context.Context, raw map[string]string, wantID string, linkedAt time.Time, state map[string]any, isLogin bool) (any, *rpcErr) {
	jar, err := buildCookieJar(mtypes.Instagram, raw)
	if err != nil {
		return nil, invalidParams(err)
	}
	c := &instagramConn{
		b: b, jar: jar, sg: NewSafeguards("instagram", linkedAt), linkedAt: linkedAt,
		threads: map[string]*igThreadIDs{}, names: map[string]string{}, users: map[string]string{}, pics: map[string]string{},
		peers: map[string]string{}, peerAsked: map[string]bool{},
		stop: make(chan struct{}), lastCookies: raw,
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())

	var seqID int64
	var seqTS time.Time
	if v, ok := state["seq_id"].(float64); ok {
		seqID = int64(v)
	}
	if v, ok := state["seq_ts"].(string); ok {
		seqTS, _ = time.Parse(time.RFC3339Nano, v)
	}
	c.client = b.newInstaClient(jar, seqID, seqTS, c.handleEvent)

	var displayName, avatar string
	full := true
	// The saved connection state and sequence id together reopen the socket without loading
	// instagram.com, as mautrix-meta does; the state is too old after 24 h and then we load it.
	if cached := cachedConn(state, linkedAt); cached != nil && c.client.HasSeqID() && wantID != "" && !isLogin && c.client.LoadState(cached) == nil {
		c.fromCache, full = true, false
		if mb, err := c.client.GetMailbox(ctx); err == nil && mb != nil {
			c.learnThreads(mb.Mailbox.ThreadsByFolder)
		}
	} else if c.client.HasSeqID() {
		// Resume from the saved sequence id: the gateway replays what we
		// missed, so no mailbox reload (and no re-backfill).
		if _, err := c.client.ReloadIndex(ctx); err != nil {
			return b.igLoginError(err)
		}
		// Thread metadata (groups, participants) without re-emitting messages.
		if mb, err := c.client.GetMailbox(ctx); err == nil && mb != nil {
			c.learnThreads(mb.Mailbox.ThreadsByFolder)
		}
	} else {
		viewer, mailbox, err := c.client.LoadIndex(ctx)
		if err != nil {
			return b.igLoginError(err)
		}
		c.initialMailbox = mailbox
		c.username = viewer.Data.Username
		displayName = viewer.Data.FullName
		avatar = viewer.Data.ProfilePicURL
	}
	fbid := c.client.GetOwnFBID()
	if fbid == 0 {
		fbid = jar.GetUserID()
	}
	c.accountID = jar.Get(cookies.IGCookieDSUserID)
	if c.accountID == "" || (wantID != "" && c.accountID != wantID) {
		return LoginResult{Status: "token_invalidated", Channel: "instagram"}, nil
	}
	_ = fbid
	b.install(c)
	if !isLogin {
		// A first sign-in (no saved sequence id) also says who the account is: since
		// one sign-in per connect, the worker's is the only one (docs/ANTI_BAN.md).
		return map[string]any{"status": "resumed", "full": full, "username": c.username, "display_name": displayName, "avatar_url": avatar}, nil
	}
	return LoginResult{
		Status: "success", Channel: "instagram", AccountID: c.accountID,
		Username: c.username, DisplayName: displayName, AvatarURL: avatar, Cookies: cookieMapOut(jar),
	}, nil
}

func (b *Bridge) igLoginError(err error) (any, *rpcErr) {
	if status, ok := classifyMetaError(err); ok {
		return LoginResult{Status: status, Channel: "instagram", Detail: err.Error()}, nil
	}
	return nil, internalError(err)
}

// cachedConn is the connection state the parent saved for this login (mx_conn, tied to linked_at).
func cachedConn(state map[string]any, linkedAt time.Time) json.RawMessage {
	s, ok := state["mx_conn"].(string)
	if !ok || s == "" {
		return nil
	}
	if f, ok := state["mx_conn_for"].(float64); !ok || int64(f) != linkedAt.UnixMilli() {
		return nil
	}
	return json.RawMessage(s)
}

// saveConnState hands the parent this session's connection state (sealed and kept by it):
// after every page load, and on connect at most every 10 minutes. "" clears it after a
// cached connect failed, so the next open loads the page and learns why.
func (c *instagramConn) saveConnState(clear, force bool) {
	if c.accountID == "" {
		return // still opening: the first save comes with "connected"
	}
	if clear {
		c.emit(EvConnState, map[string]any{"data": "", "for": c.linkedAt.UnixMilli()})
		return
	}
	if last := c.connSavedAt.Load(); !force && last != 0 && time.Since(time.Unix(last, 0)) < 10*time.Minute {
		return
	}
	st, err := c.client.DumpState()
	if err != nil || st == nil {
		return
	}
	c.connSavedAt.Store(time.Now().Unix())
	c.emit(EvConnState, map[string]any{"data": string(st), "for": c.linkedAt.UnixMilli()})
}

func (c *instagramConn) Channel() string         { return "instagram" }
func (c *instagramConn) AccountID() string       { return c.accountID }
func (c *instagramConn) SetBackfilled(done bool) { c.backfilled.Store(done) }
func (c *instagramConn) emit(typ string, p any)  { c.b.emit("instagram", c.accountID, typ, p) }
func (c *instagramConn) status(st AccountStatus) { c.b.emitStatus("instagram", c.accountID, st) }

func (c *instagramConn) ownFBID() string {
	if id := c.client.GetOwnFBID(); id != 0 {
		return strconv.FormatInt(id, 10)
	}
	return strconv.FormatInt(c.jar.GetUserID(), 10)
}

func (c *instagramConn) Start(ctx context.Context) error {
	if mb := c.initialMailbox; mb != nil {
		c.takeThreads(mb.ThreadsByFolder, true)
		for _, t := range mb.PinnedThreadsV2 {
			c.takeThread(t.AsIGDirectThread, true)
		}
		c.initialMailbox = nil
	}
	go c.client.Connect(c.ctx)
	return nil
}

func (c *instagramConn) handleEvent(ctx context.Context, raw slidetypes.ClientEvent) error {
	switch evt := raw.(type) {
	case *slidetypes.Connected:
		c.everUp.Store(true)
		c.status(AccountStatus{State: StateConnected})
		go c.saveConnState(false, false)
		if !c.backfilled.Load() && c.backfilling.CompareAndSwap(false, true) {
			go func() {
				defer c.backfilling.Store(false)
				c.backfill()
			}()
		}
	case *slidetypes.ReconnectionStateUpdate:
		c.saveConnState(false, true) // the page was just loaded: keep what it gave us (skipped while opening)
	case *slidetypes.Disconnected:
		if c.fromCache && !c.everUp.Load() {
			c.saveConnState(true, false) // the saved state didn't connect: the next open loads the page
		}
		if dgw.IsUnauthorized(evt.Error) {
			// One unauthorized socket isn't a logout: re-check with a cheap call first.
			if _, err := c.client.ReloadIndex(c.ctx); err != nil {
				st, stop := afterUnauthorized(err)
				c.status(st)
				if stop {
					return fmt.Errorf("unauthorized; stop reconnects")
				}
				return nil
			}
		}
		c.status(AccountStatus{State: StateWaiting, Reason: "disconnected", Detail: errString(evt.Error)})
	case *slidetypes.AuthError:
		st, _ := classifyMetaError(evt.Error)
		if st != "" {
			c.status(healthFromLoginStatus(st, evt.Error))
		}
	case *slidetypes.SeqIDUpdate:
		c.maybeCookieUpdate()
		c.emit(EvSyncProgress, map[string]any{"state": map[string]any{
			"seq_id": evt.SeqID, "seq_ts": evt.Timestamp.Format(time.RFC3339Nano),
		}})
	case *slidetypes.ResnapshotRequired:
		// Our saved position is too old: start over from a fresh mailbox.
		go func() {
			c.client.Disconnect()
			if _, mb, err := c.client.LoadIndex(c.ctx); err == nil && mb != nil {
				c.takeThreads(mb.ThreadsByFolder, true)
			}
			go c.client.Connect(c.ctx)
		}()
	case *slidetypes.Delta:
		c.handleDelta(evt)
	}
	return nil
}

func (c *instagramConn) backfill() {
	cursor := ""
	for page := 0; page < igBackfillPages; page++ {
		if !c.sg.WaitRead(c.stop) {
			return
		}
		select {
		case <-c.stop:
			return
		case <-time.After(jitter(igBatchDelay, 0.3)):
		}
		fbid, _ := strconv.ParseInt(c.ownFBID(), 10, 64)
		resp, err := c.client.PaginateMailbox(c.ctx, slidetypes.MakePaginateMailboxRequest(fbid, cursor, "INBOX", nil))
		if err != nil {
			logf("instagram backfill: %v", err)
			break
		}
		c.takeThreads(resp.Mailbox.ThreadsByFolder, true)
		if !resp.Mailbox.ThreadsByFolder.PageInfo.HasNextPage {
			break
		}
		cursor = resp.Mailbox.ThreadsByFolder.PageInfo.EndCursor
	}
	c.backfillRecentThreads()
	c.backfilled.Store(true)
	c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
}

// backfillRecentThreads loads one page (20) of messages for the most recent
// threads, so they open with context; older pages load when the user scrolls.
func (c *instagramConn) backfillRecentThreads() {
	type th struct {
		key, igid string
		last      time.Time
	}
	c.mu.Lock()
	var list []th
	for k, t := range c.threads {
		if t.igid != "" {
			list = append(list, th{k, t.igid, t.lastActivity})
		}
	}
	c.mu.Unlock()
	slices.SortFunc(list, func(a, b th) int { return b.last.Compare(a.last) })
	if len(list) > igHistoryThreads {
		list = list[:igHistoryThreads]
	}
	for _, t := range list {
		if !c.sg.WaitRead(c.stop) {
			return
		}
		select {
		case <-c.stop:
			return
		case <-time.After(jitter(igBatchDelay, 0.3)):
		}
		resp, err := c.client.PaginateMessages(c.ctx, &slidetypes.PaginateMessagesRequest{
			ThreadID: t.igid, FirstN: igMessagesPerThread, InitialMessagePageCount: igMessagesPerThread,
		})
		if err != nil {
			logf("instagram history for thread: %v", err)
			continue
		}
		for _, e := range resp.ThreadInfo.AsIGDirectThread.Messages.Edges {
			c.emitMessage(t.key, e.Node, true)
		}
	}
}

// learnThreads records thread ids, kinds and participants only.
func (c *instagramConn) learnThreads(e slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]]) {
	for _, n := range e.Edges {
		if t := n.Node.AsIGDirectThread; t != nil {
			saved := t.SlideMessages
			t.SlideMessages = nil
			c.takeThread(t, true)
			t.SlideMessages = saved
		}
	}
}

// afterUnauthorized is what an unauthorized socket means once the page reload failed, and
// whether to stop redialing. Only an answer the library names (signed out, a challenge,
// suspended, rate limited) stops it, as before. Any other failure (this Mac just woke
// with no network yet, a timeout, a 5xx) is not a logout: the session says it's reconnecting
// and the library keeps redialing, re-checking on the next unauthorized socket. It used to be
// taken as a logout, so a Mac waking without its network lost a working Instagram session.
func afterUnauthorized(reloadErr error) (AccountStatus, bool) {
	st, known := classifyMetaError(reloadErr)
	if !known {
		return AccountStatus{State: StateWaiting, Reason: "disconnected", Detail: errString(reloadErr)}, false
	}
	return healthFromLoginStatus(st, reloadErr), true
}

func (c *instagramConn) maybeCookieUpdate() {
	cur := cookieMapOut(c.jar)
	c.mu.Lock()
	same := maps.Equal(cur, c.lastCookies)
	c.lastCookies = cur
	c.mu.Unlock()
	if !same {
		c.emit(EvCookiesUpdated, map[string]any{"cookies": cur})
	}
}

func (c *instagramConn) takeThreads(e slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]], history bool) {
	for _, n := range e.Edges {
		c.takeThread(n.Node.AsIGDirectThread, history)
	}
}

func (c *instagramConn) takeThread(t *slidetypes.ThreadInfo, history bool) {
	if t == nil {
		return
	}
	key := igThreadKey(t)
	c.mu.Lock()
	ids := c.threads[key]
	if ids == nil {
		ids = &igThreadIDs{}
		c.threads[key] = ids
	}
	ids.igid, ids.threadID, ids.isGroup = t.ID, t.ThreadID, t.IsGroup
	// The chat list says whether each chat is muted (no end time; mautrix-meta igconnector reads the
	// same field). A snapshot: a timed mute counts as muted until a later list says otherwise.
	if t.IsMuted != nil && (ids.muted == nil || *ids.muted != *t.IsMuted) {
		ids.muted = ptr.Ptr(*t.IsMuted)
		c.emit(EvChatState, ChatState{ThreadID: key, Mute: &MuteState{Muted: *t.IsMuted, EndMs: -1}})
	}
	ids.name, ids.folder = t.ThreadTitle, t.SystemFolder
	ids.lastActivity = t.LastActivityTimestampMS.Time
	ids.others = ids.others[:0]
	self := c.ownFBIDLocked()
	var learned []ContactInfo
	for _, u := range t.Users {
		if u == nil {
			continue
		}
		id := strconv.FormatInt(u.InteropMessagingUserFBID, 10)
		if id != self && id != "0" {
			ids.others = append(ids.others, id)
			// Who they are, whenever it's new to this process: the server keeps names and
			// @usernames for everyone in the chat list, not only people who write again.
			if (u.FullName != "" && c.names[id] != u.FullName) || (u.Username != "" && c.users[id] != u.Username) {
				learned = append(learned, ContactInfo{Handle: id, Name: u.FullName, Username: u.Username, Source: "profile"})
			}
		}
		if u.FullName != "" {
			c.names[id] = u.FullName
		}
		c.users[id] = u.Username
		if u.ProfilePicURL != "" {
			c.pics[id] = u.ProfilePicURL
		}
	}
	c.mu.Unlock()
	for _, ci := range learned {
		c.emit(EvContact, ci)
	}
	if t.SlideMessages != nil {
		for _, m := range t.SlideMessages.Edges {
			c.emitMessage(key, m.Node, history)
		}
	}
	if !t.IsGroup {
		c.mu.Lock()
		self := c.ownFBIDLocked()
		c.mu.Unlock()
		for _, rr := range t.SlideReadReceipts {
			at := rr.WatermarkTimestampMS.Time
			typ := "read"
			if strconv.FormatInt(rr.ParticipantFBID, 10) == self {
				typ = "read_self"
			}
			c.emit(EvReceipt, Receipt{ThreadID: key, Type: typ, From: c.party(strconv.FormatInt(rr.ParticipantFBID, 10)), At: at, ReadUpTo: &at})
		}
	}
}

func (c *instagramConn) ownFBIDLocked() string {
	return strconv.FormatInt(c.jar.GetUserID(), 10)
}

func (c *instagramConn) party(fbid string) Party {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Party{Handle: fbid, Name: c.names[fbid], Username: c.users[fbid]}
}

// GroupMembers lists an Instagram group's members for the "@" picker, from the chat list this
// process already holds (takeThread): nothing is asked of Instagram. Each token is the member's
// FBID, as Party carries it. A chat not in the list yet answers no members; a chat that isn't a
// group answers nil (bridge.go: none).
func (c *instagramConn) GroupMembers(_ context.Context, thread string) (*GroupMembers, error) {
	own := c.ownFBID()
	c.mu.Lock()
	defer c.mu.Unlock()
	ids := c.threads[thread]
	if ids == nil {
		return &GroupMembers{Members: []Mention{}}, nil
	}
	if !ids.isGroup {
		return nil, nil
	}
	self := c.ownFBIDLocked()
	members := []Mention{}
	seen := map[string]bool{}
	for _, id := range ids.others {
		if seen[id] || !digitsOnly(id) {
			continue
		}
		seen[id] = true
		members = append(members, Mention{Token: id, Handle: id, Name: c.names[id], Username: c.users[id], Self: id == own || id == self})
	}
	return &GroupMembers{Members: members}, nil
}

func (c *instagramConn) handleDelta(d *slidetypes.Delta) {
	thread := d.ThreadIGID // thread_fbid
	switch evt := d.Data.(type) {
	case *slidetypes.NewMessageEvent:
		if evt.Message != nil {
			c.emitMessage(thread, evt.Message, false)
		}
	case *slidetypes.EditMessageEvent:
		c.emit(EvMessageEdit, MessageEdit{ExternalID: evt.MessageID, ThreadID: thread, BodyText: evt.TextBody,
			EditedAt: evt.SlideEditHistoryEntry.TimestampMS.Time})
	case *slidetypes.DeleteMessageEvent:
		c.emit(EvMessageDelete, MessageDelete{ExternalID: evt.MessageID, ThreadID: thread, ForAll: true})
	case *slidetypes.CreateReactionEvent:
		sender := strconv.FormatInt(evt.Reaction.SenderFBID, 10)
		c.emit(EvReaction, Reaction{ExternalID: evt.MessageID, ThreadID: thread, Sender: c.party(sender),
			Emoji: evt.Reaction.Reaction, At: evt.Reaction.ReactionTimestampMS.Time, FromMe: sender == c.ownFBID()})
	case *slidetypes.DeleteReactionEvent:
		sender := strconv.FormatInt(evt.Reaction.SenderFBID, 10)
		c.emit(EvReaction, Reaction{ExternalID: evt.MessageID, ThreadID: thread, Sender: c.party(sender),
			Emoji: "", At: time.Now(), FromMe: sender == c.ownFBID()})
	case *slidetypes.ReadReceiptEvent:
		at := evt.ReadReceipt.WatermarkTimestampMS.Time
		from := strconv.FormatInt(evt.ReadReceipt.ParticipantFBID, 10)
		typ := "read"
		if from == c.ownFBID() {
			typ = "read_self"
		}
		c.emit(EvReceipt, Receipt{ThreadID: thread, Type: typ, From: c.party(from), At: at, ReadUpTo: &at})
	case *slidetypes.MarkReadEvent:
		at := evt.ReadTimestampMS.Time
		c.emit(EvReceipt, Receipt{ThreadID: thread, Type: "read_self", From: c.party(c.ownFBID()), At: at, ReadUpTo: &at})
	case *slidetypes.MarkUnreadEvent:
		c.emit(EvChatState, ChatState{ThreadID: thread, Unread: ptr.Ptr(evt.MarkedAsUnread)})
	case *slidetypes.MuteThreadEvent:
		// Muted or unmuted on another device (mautrix-meta igconnector handleMuteThread): live, no time.
		c.mu.Lock()
		if ids := c.threads[thread]; ids != nil {
			ids.muted = ptr.Ptr(evt.IsMutedNow)
		}
		c.mu.Unlock()
		c.emit(EvChatState, ChatState{ThreadID: thread, Mute: &MuteState{Muted: evt.IsMutedNow, EndMs: -1, Live: true}})
	case *slidetypes.UpdateThreadNameEvent:
		c.emit(EvChatState, ChatState{ThreadID: thread, Name: evt.ThreadName})
	case *slidetypes.DeleteThreadEvent:
		// Bounded by when we heard it, so a message that arrives after the delete survives.
		now := time.Now().UTC()
		c.emit(EvChatState, ChatState{ThreadID: thread, Deleted: true, UpTo: &now})
	case *slidetypes.UpdateThreadFolderEvent:
		// Accepting/moving a request: refresh our cached folder lazily.
	}
}

func (c *instagramConn) emitMessage(thread string, m *slidetypes.Message, history bool) {
	if m == nil {
		return
	}
	if thread == "" {
		thread = m.ThreadFBID
	}
	sender := strconv.FormatInt(m.SenderFBID, 10)
	self := c.ownFBID()
	c.mu.Lock()
	ids := c.threads[thread]
	isGroup, name, folder := false, "", ""
	if ids != nil {
		isGroup, name, folder = ids.isGroup, ids.name, ids.folder
		if t := m.TimestampMS.Time; t.After(ids.lastActivity) {
			ids.lastActivity = t
		}
	}
	c.mu.Unlock()
	if m.Sender != nil && m.Sender.Name != "" {
		c.mu.Lock()
		c.names[sender] = m.Sender.Name
		if m.Sender.UserDict.Username != "" {
			c.users[sender] = m.Sender.UserDict.Username
		}
		c.mu.Unlock()
	}

	out := Message{
		ExternalID: m.MessageID, ThreadID: thread, ThreadKind: "dm", Direction: "inbound",
		Sender: c.party(sender), SentAt: m.TimestampMS.Time.UTC(),
		ReplyToID: m.RepliedToMessageID, History: history,
	}
	if m.RepliedToMessage != nil {
		out.QuotedText = m.RepliedToMessage.TextBody
	}
	if sender == self {
		out.Direction = "outbound"
	}
	switch folder {
	case "PENDING", "SPAM":
		out.PlatformStatus = "pending"
	}
	if isGroup {
		out.ThreadKind, out.ThreadName = "group", name
	} else {
		if sender != self && sender != "0" {
			c.mu.Lock()
			c.peers[thread] = sender // whoever writes to us in a DM is the other side
			c.mu.Unlock()
		}
		other := c.otherParty(thread, sender, self)
		out.OtherParty = &other
	}
	switch content := m.Content.Content.(type) {
	case *slidetypes.MessageContentText:
		out.BodyText = content.TextBody
	case *slidetypes.MessageContentAdminText:
		return // system lines ("X liked a message") aren't messages
	case *slidetypes.MessageContentImage:
		for _, a := range content.Attachments {
			out.Attach = append(out.Attach, igMedia("image", a))
		}
	case *slidetypes.MessageContentMultiMedia:
		for _, a := range content.Attachments {
			kind := "image"
			if a.DashManifest != "" {
				kind = "video"
			}
			out.Attach = append(out.Attach, igMedia(kind, a))
		}
	case *slidetypes.MessageContentVideo:
		for _, a := range content.Videos {
			out.Attach = append(out.Attach, igMedia("video", a))
		}
	case *slidetypes.MessageContentAudio:
		for _, a := range content.AudioAttachments {
			out.Attach = append(out.Attach, Attachment{Kind: "voice", Mime: "audio/mp4", Duration: a.PlayableDurationMS / 1000,
				URL: a.AttachmentCDNURL, MediaRef: "url:" + a.AttachmentCDNURL})
		}
	case *slidetypes.MessageContentAnimatedMedia:
		for _, a := range content.AnimatedMedia {
			out.Attach = append(out.Attach, Attachment{Kind: "gif", Mime: "image/webp", URL: a.AttachmentWebpURL, MediaRef: "url:" + a.AttachmentWebpURL})
		}
	case *slidetypes.MessageContentSticker:
		out.Attach = append(out.Attach, Attachment{Kind: "sticker", URL: content.PreviewURL, MediaRef: "url:" + content.PreviewURL,
			Width: content.PreviewWidth, Height: content.PreviewHeight})
	case *slidetypes.MessageContentRavenImage, *slidetypes.MessageContentRavenVideo:
		out.Unsupported = "instagram_view_once"
	case *slidetypes.MessageContentXMA:
		if a, ok := igShare(content); ok {
			out.Attach = append(out.Attach, a)
		}
		out.BodyText = content.XMATextBody
		if out.BodyText == "" && len(out.Attach) == 0 {
			out.Unsupported = "instagram_" + m.ContentType
		}
	default:
		out.BodyText = m.IGDSnippet
		if out.BodyText == "" {
			out.Unsupported = "instagram_" + m.ContentType
		}
		out.Attach = append(out.Attach, Attachment{Kind: "link"})
	}
	if out.BodyText == "" && m.TextBody != "" {
		out.BodyText = m.TextBody
	}
	c.emit(EvMessage, out)
}

func (c *instagramConn) otherParty(thread, sender, self string) Party {
	if sender != self {
		return c.party(sender)
	}
	// Own message in a DM: the other side is the thread's other participant.
	other := c.knownPeer(thread)
	if other == "" {
		// A chat we haven't seen in the mailbox (it started after we connected, or
		// only we have written): ask Instagram who's in it. Without this our own
		// messages were filed under the thread id, as if it were a person.
		c.lookupPeer(thread, self)
		other = c.knownPeer(thread)
	}
	if other != "" {
		return c.party(other)
	}
	logf("instagram: no other participant known for a DM thread; filing under the thread")
	return Party{Handle: thread}
}

func (c *instagramConn) knownPeer(thread string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t := c.threads[thread]; t != nil && len(t.others) > 0 {
		return t.others[0]
	}
	return c.peers[thread]
}

// lookupPeer asks Instagram once per thread for its participants (paced as a read).
func (c *instagramConn) lookupPeer(thread, self string) {
	c.mu.Lock()
	asked := c.peerAsked[thread]
	c.peerAsked[thread] = true
	c.mu.Unlock()
	if asked || thread == "" || !c.sg.WaitRead(c.stop) {
		return
	}
	ctx, cancel := context.WithTimeout(c.ctx, 30*time.Second)
	defer cancel()
	resp, err := c.client.GetThread(ctx, &slidetypes.GetThreadInfoRequest{ThreadFBID: thread})
	if err != nil || resp == nil || resp.ThreadInfo.AsIGDirectThread == nil {
		logf("instagram thread lookup: %v", err)
		return
	}
	t := resp.ThreadInfo.AsIGDirectThread
	t.SlideMessages = nil // participants only; messages come through the stream
	c.takeThread(t, true)
	for _, u := range t.Users {
		if u == nil {
			continue
		}
		if id := strconv.FormatInt(u.InteropMessagingUserFBID, 10); id != self && id != "0" {
			c.mu.Lock()
			c.peers[thread] = id
			c.mu.Unlock()
			return
		}
	}
}

func igMedia(kind string, a *slidetypes.Attachment) Attachment {
	url := a.AttachmentCDNURL
	if url == "" {
		url = a.PreviewCDNURL
	}
	return Attachment{Kind: kind, Width: a.PreviewWidth, Height: a.PreviewHeight, URL: url, MediaRef: "url:" + url}
}

// ─── Actions ────────────────────────────────────────────────────────────────

// ids returns (IGID, IGThreadID) for a thread, fetching them once if unknown.
func (c *instagramConn) ids(ctx context.Context, thread string) (string, string, error) {
	c.mu.Lock()
	t := c.threads[thread]
	c.mu.Unlock()
	if t != nil && t.igid != "" && t.threadID != "" {
		return t.igid, t.threadID, nil
	}
	fbid, err := strconv.ParseInt(thread, 10, 64)
	if err != nil {
		return "", "", &notSent{reason: "invalid_chat", err: fmt.Errorf("invalid thread id %q", thread)}
	}
	if !c.sg.WaitRead(c.stop) {
		return "", "", errors.New("stopped")
	}
	res, err := igFetchThreadID(ctx, c.client, fbid)
	if err != nil {
		return "", "", err
	}
	c.mu.Lock()
	if c.threads[thread] == nil {
		c.threads[thread] = &igThreadIDs{}
	}
	c.threads[thread].igid, c.threads[thread].threadID = res.ShortID, res.LongID
	c.mu.Unlock()
	return res.ShortID, res.LongID, nil
}

func (c *instagramConn) Guards() *Safeguards { return c.sg }

func (c *instagramConn) isNewChat(thread string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	t := c.threads[thread]
	return t == nil || t.lastActivity.IsZero() || time.Since(t.lastActivity) > c.sg.limits.StaleChatAfter
}

func (c *instagramConn) Send(ctx context.Context, p sendParams) (*SendResult, error) {
	res, err := c.send(ctx, p)
	if err != nil {
		return nil, metaSendError("instagram", err)
	}
	return res, nil
}

func (c *instagramConn) send(ctx context.Context, p sendParams) (*SendResult, error) {
	if p.Attachment != nil && p.Text != "" {
		// The server queues a file and its text as two sends (app.ts NO_CAPTION).
		return nil, &notSent{reason: "caption_unsupported", err: errors.New("instagram files carry no caption")}
	}
	// Before CheckSend, so a file Meta would refuse doesn't spend the send budget.
	if err := metaFileTooLarge(p.Attachment, false); err != nil {
		return nil, err
	}
	// A send that may start the chat (ToPerson) counts as a new one, whatever new_chat says.
	if err := c.sg.CheckSend(SendIntent{ThreadID: p.ThreadID, Text: p.Text, NewChat: p.ToPerson || p.newChat(c.isNewChat), Queued: p.Queued}); err != nil {
		return nil, err
	}
	igid, _, err := c.ids(ctx, p.ThreadID)
	// No chat with this person yet: the message goes to them and Instagram makes the chat, as the
	// library's own bridge starts one (igconnector handlematrix.go). Text only: a file needs a chat.
	toPerson := p.ToPerson && p.Attachment == nil && errors.Is(err, instameow.ErrThreadNotFound)
	if err != nil && !toPerson {
		var ns *notSent
		if e := metaSendError("instagram", err); e != err || errors.As(err, &ns) {
			return nil, e // known: not connected, thread not found, account check
		}
		// A lookup before the send (FetchThreadID): whatever else failed, nothing went out.
		return nil, &notSent{reason: "not_sent", err: err}
	}
	if p.Attachment != nil {
		return c.sendMedia(ctx, p, igid)
	}
	req := &slidetypes.SendTextRequest{
		OfflineThreadingID: strconv.FormatInt(time.Now().UnixNano()>>10, 10),
		Text:               slidetypes.SensitiveString{Value: p.Text},
		SendAttribution:    ptr.Ptr("igd_web_chat_tab:in_thread"),
	}
	if toPerson {
		req.RecipientIGIDs = []string{p.ThreadID}
	} else {
		req.IGThreadIGID = &igid
	}
	// Who is mentioned where (metaMentions), sent as the library's own bridge sends them
	// (mautrix-meta msgconv/igconv/from-matrix.go). None leaves both empty, as before.
	req.Mentions, req.MentionedUserIDs, _ = slidetypes.SocketMentionsToInput(metaMentions("instagram", p.Text, p.Mentions))
	if p.ReplyToID != "" {
		req.ReplyToMessageID = &p.ReplyToID
	}
	resp, err := igSendText(ctx, c.client, req)
	if err != nil {
		return nil, err
	}
	msg := resp.GetMessage()
	return &SendResult{ExternalID: msg.MessageID, ThreadID: p.ThreadID, SentAt: msg.TimestampMS.Time.UTC()}, nil
}

func (c *instagramConn) sendMedia(ctx context.Context, p sendParams, igid string) (*SendResult, error) {
	key, err := strconv.ParseInt(p.ThreadID, 10, 64)
	if err != nil {
		return nil, &notSent{reason: "invalid_chat", err: fmt.Errorf("invalid thread_id %q", p.ThreadID)}
	}
	fbid, err := mercuryUpload(ctx, c.client.GetHTTP(), key, p.Attachment)
	if errors.Is(err, mtypes.ErrPleaseReloadPage) {
		if ok, rerr := c.client.ReloadIndex(ctx); rerr == nil && ok {
			fbid, err = mercuryUpload(ctx, c.client.GetHTTP(), key, p.Attachment)
		}
	}
	if err != nil {
		return nil, err
	}
	req := &slidetypes.SendMediaRequest{AttachmentFBID: strconv.FormatInt(fbid, 10), ThreadID: igid,
		OfflineThreadingID: strconv.FormatInt(time.Now().UnixNano()>>10, 10)}
	if p.ReplyToID != "" {
		req.ReplyToMessageID = &p.ReplyToID
	}
	resp, err := c.client.SendMedia(ctx, req)
	if err != nil {
		return nil, err
	}
	msg := resp.GetMessage()
	return &SendResult{ExternalID: msg.MessageID, ThreadID: p.ThreadID, SentAt: msg.TimestampMS.Time.UTC(), Attachment: sentAttachment(p.Attachment, fbid)}, nil
}

func (c *instagramConn) MarkRead(ctx context.Context, p markReadParams) error {
	if len(p.ExternalIDs) == 0 {
		return errors.New("instagram mark read needs the last message id")
	}
	_, threadID, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return err
	}
	last := p.ExternalIDs[len(p.ExternalIDs)-1]
	if _, err := c.client.MarkRead(ctx, &slidetypes.MarkReadRequest{
		Metadata: slidetypes.MarkReadMetadata{IGThreadIGID: threadID},
		Data:     slidetypes.MarkReadData{MessageID: last, ItemID: ptr.Ptr("")},
	}); err != nil {
		return err
	}
	ts := time.Now()
	if p.UpTo != "" {
		if t, err := time.Parse(time.RFC3339, p.UpTo); err == nil {
			ts = t
		}
	}
	_, err = c.client.MarkReadValidation(ctx, &slidetypes.MarkReadRequest{
		Metadata: slidetypes.MarkReadMetadata{IGThreadIGID: threadID},
		Data:     slidetypes.MarkReadData{MessageID: last, MessageTimestampMS: jsontime.UnixMilliString{Time: ts}},
	})
	return err
}

func (c *instagramConn) React(ctx context.Context, p reactParams) error {
	igid, _, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return err
	}
	st := slidetypes.ReactionStatusCreated
	if p.Emoji == "" {
		st = slidetypes.ReactionStatusDeleted
	}
	_, err = c.client.SendReaction(ctx, &slidetypes.CreateReactionRequest{Input: slidetypes.ReactionInput{
		Emoji: p.Emoji, MessageID: p.ExternalID, ReactionStatus: st, ThreadID: igid,
	}})
	return err
}

// SetMute mutes or unmutes a chat on the user's own Instagram, as mautrix-meta's igconnector
// HandleMute does: mute_seconds -1 = forever, 0 = unmute, otherwise how long.
func (c *instagramConn) SetMute(ctx context.Context, p muteParams) error {
	if err := c.sg.CheckAction(); err != nil {
		return err
	}
	igid, _, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return err
	}
	secs := 0
	if p.Muted {
		secs = -1
		if p.EndMs > 0 {
			if secs = int(time.Until(time.UnixMilli(p.EndMs)).Seconds()); secs < 1 {
				return nil // already over: nothing to mute
			}
		}
	}
	_, err = c.client.MuteThread(ctx, &slidetypes.MuteThreadRequest{
		ThreadID: igid, MuteSeconds: secs, OfflineThreadingID: strconv.FormatInt(time.Now().UnixNano()>>10, 10),
	})
	return err
}

func (c *instagramConn) Edit(ctx context.Context, p editParams) error {
	igid, _, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return err
	}
	_, err = c.client.EditMessage(ctx, &slidetypes.EditMessageRequest{
		ThreadID: igid, Body: slidetypes.SensitiveString{Value: p.Text},
		OfflineThreadingID: strconv.FormatInt(time.Now().UnixNano()>>10, 10), TargetMessageID: p.ExternalID,
	})
	return err
}

func (c *instagramConn) Unsend(ctx context.Context, p unsendParams) error {
	_, threadID, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return err
	}
	_, err = c.client.UnsendMessage(ctx, &slidetypes.UnsendMessageRequest{
		MessageID: p.ExternalID, SendData: slidetypes.SendData{ThreadID: threadID},
	})
	return err
}

func (c *instagramConn) DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error) {
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	if len(ref) > 4 && ref[:4] == "url:" {
		return fetchURL(ctx, ref[4:])
	}
	if strings.HasPrefix(ref, "igpost:") {
		return igPostVideo(ctx, c.client, ref)
	}
	return nil, errors.New("unknown media ref")
}

func (c *instagramConn) SetViewing(ctx context.Context, threadID string, viewing bool) error {
	return nil
}

// FetchHistory pages backwards the way mautrix's igconnector does
// (fetchBackwardBackfill): the first page is anchored on the oldest message we
// have, later pages follow Instagram's cursor, and PageInfo.HasNextPage says
// whether anything older exists.
func (c *instagramConn) FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error) {
	igid, _, err := c.ids(ctx, p.ThreadID)
	if err != nil {
		return nil, err
	}
	if p.Cursor == "" && p.BeforeID == "" {
		return nil, errors.New("no anchor: need the oldest message id or a cursor")
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	req := &slidetypes.PaginateMessagesRequest{ThreadID: igid, FirstN: igMessagesPerThread, InitialMessagePageCount: igMessagesPerThread}
	if p.Cursor != "" {
		req.AfterCursor = &p.Cursor
	} else {
		req.OlderThanMessageID = &p.BeforeID
	}
	resp, err := c.client.PaginateMessages(ctx, req)
	if err != nil {
		return nil, err
	}
	msgs := resp.ThreadInfo.AsIGDirectThread.Messages
	for _, e := range msgs.Edges {
		c.emitMessage(p.ThreadID, e.Node, true)
	}
	return &HistoryResult{Count: len(msgs.Edges), HasMore: msgs.PageInfo.HasNextPage && len(msgs.Edges) > 0, Cursor: msgs.PageInfo.EndCursor}, nil
}

// ─── Chat-list catch-up ─────────────────────────────────────────────────────
// The first sync lists only the newest INBOX pages, and a chat-list page carries
// only unread messages, so a chat that was read before connecting arrived with no
// messages at all. When the user reaches the bottom of their chat list,
// sync/bridge.ts walks the rest of INBOX a page at a time with ListChats, then
// brings each missing chat's newest page in with FetchLatest. Nothing runs on its
// own. Requests and spam folders are never asked.

// ChatSummary is one chat from a chat-list page.
type ChatSummary struct {
	ThreadID string `json:"thread_id"`
	LastMs   int64  `json:"last_ms"`
	Group    bool   `json:"group,omitempty"`
}

// ChatPage is one chat-list page and where the next one starts.
type ChatPage struct {
	Threads []ChatSummary `json:"threads"`
	Cursor  string        `json:"cursor,omitempty"`
	HasMore bool          `json:"has_more"`
}

func igThreadKey(t *slidetypes.ThreadInfo) string {
	if t.ThreadKey == 0 {
		return t.ThreadFBID
	}
	return strconv.FormatInt(t.ThreadKey, 10)
}

func igChatPage(e slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]]) *ChatPage {
	page := &ChatPage{Threads: []ChatSummary{}, Cursor: e.PageInfo.EndCursor, HasMore: e.PageInfo.HasNextPage && len(e.Edges) > 0}
	for _, n := range e.Edges {
		if t := n.Node.AsIGDirectThread; t != nil && igThreadKey(t) != "" {
			var last int64
			if !t.LastActivityTimestampMS.IsZero() {
				last = t.LastActivityTimestampMS.UnixMilli()
			}
			page.Threads = append(page.Threads, ChatSummary{ThreadID: igThreadKey(t), LastMs: last, Group: t.IsGroup})
		}
	}
	return page
}

func igLatestResult(t *slidetypes.ThreadInfo) *HistoryResult {
	if t == nil || t.SlideMessages == nil {
		return &HistoryResult{}
	}
	n := len(t.SlideMessages.Edges)
	return &HistoryResult{Count: n, HasMore: t.SlideMessages.PageInfo.HasNextPage && n > 0, Cursor: t.SlideMessages.PageInfo.EndCursor}
}

// ListChats reads one INBOX page (5 chats, newest first) through the read limiter
// and learns each chat the way the first sync does (ids, names, mute, unread).
func (c *instagramConn) ListChats(ctx context.Context, cursor string) (*ChatPage, error) {
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	fbid, _ := strconv.ParseInt(c.ownFBID(), 10, 64)
	resp, err := c.client.PaginateMailbox(ctx, slidetypes.MakePaginateMailboxRequest(fbid, cursor, "INBOX", nil))
	if err != nil {
		return nil, err
	}
	if resp == nil || resp.Mailbox == nil {
		return &ChatPage{Threads: []ChatSummary{}}, nil
	}
	c.takeThreads(resp.Mailbox.ThreadsByFolder, true)
	return igChatPage(resp.Mailbox.ThreadsByFolder), nil
}

// FetchLatest brings in a chat's newest page (20) with the chat itself (kind,
// title, people), the way mautrix's igconnector starts a chat (fetchForwardBackfill).
// Its cursor continues backwards, so FetchHistory picks up where this ended.
func (c *instagramConn) FetchLatest(ctx context.Context, threadID string) (*HistoryResult, error) {
	igid, _, err := c.ids(ctx, threadID)
	if err != nil {
		return nil, err
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	resp, err := c.client.GetThread(ctx, slidetypes.MakeGetThreadInfoRequest(igid))
	if err != nil {
		return nil, err
	}
	t := resp.ThreadInfo.AsIGDirectThread
	c.takeThread(t, true)
	return igLatestResult(t), nil
}

func (c *instagramConn) Avatar(ctx context.Context, handle string) (*MediaBlob, error) {
	c.mu.Lock()
	url := c.pics[handle]
	c.mu.Unlock()
	if url == "" {
		return nil, nil
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	return fetchURL(ctx, url)
}

// Logout only drops our copy; Instagram web sessions are ended from the
// user's Instagram settings (Login activity), and we tell them so.
func (c *instagramConn) Logout(ctx context.Context) error {
	c.Stop()
	return nil
}

func (c *instagramConn) Stop() {
	c.stopOnce.Do(func() {
		close(c.stop)
		c.cancel()
		c.client.Disconnect()
	})
}

func (c *instagramConn) guards() *Safeguards { return c.sg }
