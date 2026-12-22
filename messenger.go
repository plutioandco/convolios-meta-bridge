package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/cookies"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-meta/pkg/messagix/methods"
	"go.mau.fi/mautrix-meta/pkg/messagix/socket"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	watypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Messenger over messagix (facebook.com cookies; messenger.com closed in
// April 2026) plus the encrypted-device client for default-encrypted 1:1
// chats. Encrypted chats carry no history: only messages after the device
// registers arrive (CHATS_PLAN §2).

type oldestMsg struct {
	id string
	ts int64
}

const (
	messengerHistoryThreads  = 10 // most recent threads that get one page of older messages
	messengerBackfillBatches = 10 // at most ~10 thread pages on first connect (a light first sync)
	messengerBatchDelay      = 2 * time.Second
	e2eeThreadPrefix         = "e2ee:"
)

type messengerConn struct {
	b           *Bridge
	client      *messagix.Client
	jar         *cookies.Cookies
	accountID   string
	username    string
	linkedAt    time.Time
	fromCache   bool // connected from saved state, without loading facebook.com
	connSavedAt atomic.Int64
	sg          *Safeguards

	initialTable *table.LSTable
	backfilled   atomic.Bool
	backfilling  atomic.Bool
	historyMode  atomic.Bool // true while processing backfill/initial tables
	// histWait: threads with a history fetch open. Meta answers asynchronously with
	// a message range (HasMoreBefore) or an "existing range" when nothing is older;
	// messages for these threads count as history, never as new.
	histWait map[int64]chan histRange

	mu             sync.Mutex
	knownContacts  map[int64]struct{}
	threadFolders  map[int64]string
	threadIsGroup  map[int64]bool
	threadNames    map[int64]string
	threadMutes    map[int64]int64 // last mute sent per thread (MuteExpireTimeMs; 0 = not muted)
	contactNames   map[int64]string
	contactPics    map[int64]string
	members        map[int64][]int64 // group thread → participant ids
	waThreads      map[int64]int64   // thread key → its encrypted chat's id (hybrid threads), as mautrix-meta maps them
	lastActivity   map[int64]time.Time
	oldest         map[int64]oldestMsg // per thread, for loading older messages
	lastCookieSnap map[string]string

	// Encrypted chats (e2ee_session.go keeps them up). The client and our own id are nil and empty while there is none.
	e2ee      *whatsmeow.Client
	e2eeSelf  watypes.JID
	e2eeGen   uint64       // counts clients: what an older one still says is dropped
	e2eeNews  []e2eeSignal // what the client said about itself, for keepE2EE
	e2eeWake  chan struct{}
	e2eeStore *sqlstore.Container // opened once, by keepE2EE only
	mainUpAt  atomic.Int64        // since when Messenger's own connection has been up (unix ms; 0 = down)

	stopOnce sync.Once
	stop     chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
}

func (b *Bridge) newMessagixClient(jar *cookies.Cookies) *messagix.Client {
	cli := messagix.NewClient(jar, b.logger.With().Str("channel", "messenger").Logger(), &messagix.Config{
		ClientSettings: b.httpSettings(),
	})
	b.pinProxy(cli.GetHTTP())
	return cli
}

func (b *Bridge) loginMessenger(ctx context.Context, p loginParams) (any, *rpcErr) {
	return b.openMessenger(ctx, p.Cookies, "", time.Now(), true, nil)
}

func (b *Bridge) resumeMessenger(ctx context.Context, p resumeParams) (any, *rpcErr) {
	linked := p.LinkedAt
	if linked.IsZero() {
		linked = time.Now().Add(-30 * 24 * time.Hour)
	}
	// The connection state saved from this login's last session lets a restart skip
	// reloading facebook.com (mautrix-meta's cache_connection_state).
	var cached json.RawMessage
	if s, ok := p.State["mx_conn"].(string); ok && s != "" {
		if f, ok := p.State["mx_conn_for"].(float64); ok && int64(f) == linked.UnixMilli() {
			cached = json.RawMessage(s)
		}
	}
	return b.openMessenger(ctx, p.Cookies, p.AccountID, linked, false, cached)
}

func (b *Bridge) openMessenger(ctx context.Context, raw map[string]string, wantID string, linkedAt time.Time, isLogin bool, cached json.RawMessage) (any, *rpcErr) {
	jar, err := buildCookieJar(mtypes.Facebook, raw)
	if err != nil {
		return nil, invalidParams(err)
	}
	client := b.newMessagixClient(jar)
	if cached != nil && wantID != "" && !isLogin {
		if err := client.LoadState(cached); err == nil {
			c := b.newMessengerConn(client, jar, wantID, "", linkedAt, nil, raw)
			c.fromCache = true
			b.install(c)
			return map[string]any{"status": "resumed", "full": false}, nil
		}
		client = b.newMessagixClient(jar)
	}
	user, tbl, err := client.LoadMessagesPage(ctx)
	if err != nil {
		if status, ok := classifyMetaError(err); ok {
			return LoginResult{Status: status, Channel: "messenger", Detail: err.Error()}, nil
		}
		return nil, internalError(err)
	}
	accountID := strconv.FormatInt(user.GetFBID(), 10)
	if accountID == "0" || (wantID != "" && accountID != wantID) {
		return LoginResult{Status: "token_invalidated", Channel: "messenger"}, nil
	}
	c := b.newMessengerConn(client, jar, accountID, user.GetUsername(), linkedAt, tbl, raw)
	b.install(c)
	if !isLogin {
		// A full sign-in also says who the account is (one sign-in per connect, docs/ANTI_BAN.md).
		return map[string]any{"status": "resumed", "full": true,
			"username": user.GetUsername(), "display_name": user.GetName(), "avatar_url": user.GetAvatarURL()}, nil
	}
	return LoginResult{
		Status: "success", Channel: "messenger", AccountID: accountID,
		Username: user.GetUsername(), DisplayName: user.GetName(), AvatarURL: user.GetAvatarURL(),
		Cookies: cookieMapOut(jar),
	}, nil
}

func (b *Bridge) newMessengerConn(client *messagix.Client, jar *cookies.Cookies, accountID, username string, linkedAt time.Time, tbl *table.LSTable, raw map[string]string) *messengerConn {
	c := &messengerConn{
		b: b, client: client, jar: jar, accountID: accountID, username: username, linkedAt: linkedAt,
		sg:            NewSafeguards("messenger", linkedAt),
		initialTable:  tbl,
		knownContacts: map[int64]struct{}{}, threadFolders: map[int64]string{},
		threadIsGroup: map[int64]bool{}, threadNames: map[int64]string{}, threadMutes: map[int64]int64{},
		contactNames: map[int64]string{}, contactPics: map[int64]string{}, members: map[int64][]int64{}, lastActivity: map[int64]time.Time{}, oldest: map[int64]oldestMsg{}, waThreads: map[int64]int64{},
		lastCookieSnap: raw, // cookies rotated while loading are reported on the first table
		stop:           make(chan struct{}),
		e2eeWake:       make(chan struct{}, 1),
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	return c
}

// saveConnState hands the parent this session's connection state (sealed and kept by
// it), at most every 10 minutes; "" clears it after a cached connect failed.
func (c *messengerConn) saveConnState(clear bool) {
	if clear {
		c.emit(EvConnState, map[string]any{"data": "", "for": c.linkedAt.UnixMilli()})
		return
	}
	if last := c.connSavedAt.Load(); last != 0 && time.Since(time.Unix(last, 0)) < 10*time.Minute {
		return
	}
	st, err := c.client.DumpState()
	if err != nil || st == nil {
		return
	}
	c.connSavedAt.Store(time.Now().Unix())
	c.emit(EvConnState, map[string]any{"data": string(st), "for": c.linkedAt.UnixMilli()})
}

func (c *messengerConn) Channel() string         { return "messenger" }
func (c *messengerConn) AccountID() string       { return c.accountID }
func (c *messengerConn) SetBackfilled(done bool) { c.backfilled.Store(done) }

func (c *messengerConn) emit(typ string, payload any) {
	c.b.emit("messenger", c.accountID, typ, payload)
}
func (c *messengerConn) status(st AccountStatus) { c.b.emitStatus("messenger", c.accountID, st) }

func (c *messengerConn) Start(ctx context.Context) error {
	c.client.SetEventHandler(func(evtCtx context.Context, raw any) {
		if evtCtx.Err() == nil {
			c.handleEvent(raw)
		}
	})
	if c.initialTable != nil {
		c.historyMode.Store(true)
		c.processTable(c.initialTable)
		c.historyMode.Store(false)
		c.initialTable = nil
	}
	if err := c.client.Connect(c.ctx); err != nil {
		if c.fromCache {
			c.saveConnState(true) // the next open loads the page and learns why
		}
		c.status(AccountStatus{State: StateWaiting, Reason: "connect_failed", Detail: err.Error()})
		return err
	}
	go c.keepE2EE()
	go func() {
		t := time.NewTicker(15 * time.Minute)
		defer t.Stop()
		for {
			select {
			case <-c.stop:
				return
			case <-t.C:
				c.saveConnState(false)
			}
		}
	}()
	return nil
}

func (c *messengerConn) handleEvent(raw any) {
	switch evt := raw.(type) {
	case *table.LSTable:
		c.processTable(evt)
	case *messagix.ConnectedEvent:
		c.mainUpAt.CompareAndSwap(0, time.Now().UnixMilli())
		c.status(AccountStatus{State: StateConnected})
		go c.saveConnState(false)
		if !c.backfilled.Load() && c.backfilling.CompareAndSwap(false, true) {
			go func() {
				defer c.backfilling.Store(false)
				c.backfill()
			}()
		}
	case *messagix.ReconnectedEvent:
		c.mainUpAt.CompareAndSwap(0, time.Now().UnixMilli())
		c.status(AccountStatus{State: StateConnected})
	case *messagix.TransientDisconnectEvent:
		c.mainUpAt.Store(0)
		// messagix would retry forever; after a few failures stop and let the parent
		// reopen later (once), which finds out whether the session is still valid.
		if evt.ConnectionAttempts >= 4 {
			c.status(AccountStatus{State: StateWaiting, Reason: "connection_lost", Detail: errString(evt.Err)})
			go c.client.Disconnect()
			return
		}
		c.status(AccountStatus{State: StateWaiting, Reason: "disconnected", Detail: errString(evt.Err)})
	case *messagix.PermanentErrorEvent:
		c.mainUpAt.Store(0)
		st, _ := classifyMetaError(evt.Err)
		c.status(healthFromLoginStatus(st, evt.Err))
	}
}

// backfill pages the thread list once per account (not on every reconnect),
// 2 s between pages (mautrix default), newest first, capped.
func (c *messengerConn) backfill() {
	c.historyMode.Store(true)
	defer c.historyMode.Store(false)
	for _, group := range []int64{1, 95} {
		var prevMin int64
		for batch := 0; batch < messengerBackfillBatches; batch++ {
			if !c.sg.WaitRead(c.stop) {
				return
			}
			select {
			case <-c.stop:
				return
			case <-time.After(jitter(messengerBatchDelay, 0.3)):
			}
			ks, tbl, err := c.client.FetchMoreThreads(c.ctx, group)
			if err != nil {
				logf("messenger backfill group %d: %v", group, err)
				break
			}
			if tbl == nil {
				break
			}
			c.processTable(tbl)
			if ks == nil || !ks.HasMoreBefore || ks.MinThreadKey == prevMin {
				break
			}
			prevMin = ks.MinThreadKey
		}
	}
	c.backfillRecentThreads()
	c.backfilled.Store(true)
	c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
}

// backfillRecentThreads loads one page of older messages for the most recent
// threads, so they open with context (the thread list carries only the latest).
func (c *messengerConn) backfillRecentThreads() {
	type th struct {
		key  int64
		last time.Time
		old  oldestMsg
	}
	c.mu.Lock()
	var list []th
	for k, last := range c.lastActivity {
		list = append(list, th{k, last, c.oldest[k]})
	}
	c.mu.Unlock()
	slices.SortFunc(list, func(a, b th) int { return b.last.Compare(a.last) })
	if len(list) > messengerHistoryThreads {
		list = list[:messengerHistoryThreads]
	}
	for _, t := range list {
		if !c.sg.WaitRead(c.stop) {
			return
		}
		select {
		case <-c.stop:
			return
		case <-time.After(jitter(messengerBatchDelay, 0.3)):
		}
		resp, err := c.client.ExecuteTasks(c.ctx, &socket.FetchMessagesTask{
			ThreadKey: t.key, Direction: 0, ReferenceTimestampMs: t.old.ts, ReferenceMessageId: t.old.id, SyncGroup: 1,
			Cursor: c.client.GetCursor(1), // the older messages then arrive on the socket
		})
		if err != nil {
			logf("messenger history for thread: %v", err)
			continue
		}
		if resp != nil {
			c.processTable(resp)
		}
	}
}

// threadDeletes: chats deleted on the phone, as Instagram's DeleteThreadEvent is handled
// (PRIVACY_PLAN U4/§3). Each one is bounded by `at`, the moment we heard it, so a message that
// arrives after the delete survives. messagix reports these as LSDeleteThread; nothing read that
// field until 2026-10-08, so a deleted Messenger chat stayed.
func threadDeletes(tbl *table.LSTable, at time.Time) []ChatState {
	if tbl == nil || len(tbl.LSDeleteThread) == 0 {
		return nil
	}
	out := make([]ChatState, 0, len(tbl.LSDeleteThread))
	for _, d := range tbl.LSDeleteThread {
		if d == nil || d.ThreadKey == 0 {
			continue
		}
		when := at
		out = append(out, ChatState{ThreadID: strconv.FormatInt(d.ThreadKey, 10), Deleted: true, UpTo: &when})
	}
	return out
}

func (c *messengerConn) processTable(tbl *table.LSTable) {
	c.maybeCookieUpdate()
	c.recordThreads(tbl)
	history := c.historyMode.Load()
	self := c.jar.GetUserID()

	groups, inserts := tbl.WrapMessages()
	for k, g := range groups {
		h := history || c.historyOpen(k)
		for _, m := range g.Messages {
			c.emitWrapped(m, self, h)
		}
		if g.Range != nil {
			c.historyAnswer(k, histRange{count: len(g.Messages), hasMore: g.Range.HasMoreBefore})
		}
	}
	for _, m := range inserts {
		c.emitWrapped(m, self, history || c.historyOpen(m.ThreadKey))
	}
	// Nothing older in this range: mautrix clears "has more before" unless bool2 && !bool3.
	for _, r := range tbl.LSUpdateExistingMessageRange {
		if !(r.UnknownBool2 && !r.UnknownBool3) {
			c.historyAnswer(r.ThreadKey, histRange{count: 0, hasMore: false})
		}
	}
	for _, r := range tbl.LSUpsertReaction {
		c.emit(EvReaction, Reaction{
			ExternalID: r.MessageId, ThreadID: strconv.FormatInt(r.ThreadKey, 10),
			Sender: c.party(r.ActorId), Emoji: r.Reaction, At: time.UnixMilli(r.TimestampMs), FromMe: r.ActorId == self,
		})
	}
	for _, r := range tbl.LSDeleteReaction {
		c.emit(EvReaction, Reaction{
			ExternalID: r.MessageId, ThreadID: strconv.FormatInt(r.ThreadKey, 10),
			Sender: c.party(r.ActorId), Emoji: "", At: time.Now(), FromMe: r.ActorId == self,
		})
	}
	for _, e := range tbl.LSEditMessage {
		c.emit(EvMessageEdit, MessageEdit{ExternalID: e.MessageID, BodyText: e.Text, EditedAt: time.Now()})
	}
	for _, d := range tbl.LSDeleteMessage {
		c.emit(EvMessageDelete, MessageDelete{ExternalID: d.MessageId, ThreadID: strconv.FormatInt(d.ThreadKey, 10), ForAll: true})
	}
	for _, d := range tbl.LSDeleteThenInsertMessage {
		if d.IsUnsent {
			c.emit(EvMessageDelete, MessageDelete{ExternalID: d.MessageId, ThreadID: strconv.FormatInt(d.ThreadKey, 10), ForAll: true})
		}
	}
	for _, st := range threadDeletes(tbl, time.Now().UTC()) {
		c.emit(EvChatState, st)
	}
	for _, rr := range tbl.LSUpdateReadReceipt {
		at := time.UnixMilli(rr.ReadWatermarkTimestampMs)
		typ := "read"
		if rr.ContactId == self {
			typ = "read_self"
		}
		c.emit(EvReceipt, Receipt{ThreadID: strconv.FormatInt(rr.ThreadKey, 10), Type: typ, From: c.party(rr.ContactId), At: at, ReadUpTo: &at})
	}
	for _, mr := range tbl.LSMarkThreadRead {
		at := time.UnixMilli(mr.LastReadWatermarkTimestampMs)
		c.emit(EvReceipt, Receipt{ThreadID: strconv.FormatInt(mr.ThreadKey, 10), Type: "read_self", From: c.party(self), At: at, ReadUpTo: &at})
	}
}

func (c *messengerConn) recordThreads(tbl *table.LSTable) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, ct := range tbl.LSDeleteThenInsertContact {
		if ct.Id != 0 {
			c.knownContacts[ct.Id] = struct{}{}
			if ct.Name != "" {
				c.contactNames[ct.Id] = ct.Name
			}
			if ct.ProfilePictureUrl != "" {
				c.contactPics[ct.Id] = ct.ProfilePictureUrl
			}
		}
	}
	for _, ct := range tbl.LSVerifyContactRowExists {
		if ct.ContactId != 0 {
			c.knownContacts[ct.ContactId] = struct{}{}
			if ct.Name != "" {
				c.contactNames[ct.ContactId] = ct.Name
			}
		}
	}
	for _, t := range tbl.LSDeleteThenInsertThread {
		c.threadIsGroup[t.ThreadKey] = !t.ThreadType.IsOneToOne()
		if t.ThreadName != "" {
			c.threadNames[t.ThreadKey] = t.ThreadName
		}
		// A 1:1 thread's picture is the other person's (its key is their id).
		if t.ThreadType.IsOneToOne() && t.ThreadPictureUrl != "" && c.contactPics[t.ThreadKey] == "" {
			c.contactPics[t.ThreadKey] = t.ThreadPictureUrl
		}
		if t.FolderName != "" {
			c.threadFolders[t.ThreadKey] = t.FolderName
		}
		// The chat list carries each chat's mute (mautrix-meta chatinfo.go reads the same field):
		// -1 forever, 0 not muted, otherwise when it ends (ms). A snapshot: no time of its own. Sent
		// only when it changed: the list comes again with every update to a thread.
		if prev, seen := c.threadMutes[t.ThreadKey]; !seen || prev != t.MuteExpireTimeMs {
			c.threadMutes[t.ThreadKey] = t.MuteExpireTimeMs
			c.emit(EvChatState, ChatState{ThreadID: strconv.FormatInt(t.ThreadKey, 10),
				Mute: &MuteState{Muted: t.MuteExpireTimeMs != 0, EndMs: t.MuteExpireTimeMs}})
		}
	}
	// A mute changed on another device (mautrix-meta handleUpdateMuteSetting): live, no time.
	for _, m := range tbl.LSUpdateThreadMuteSetting {
		c.threadMutes[m.ThreadKey] = m.MuteExpireTimeMS
		c.emit(EvChatState, ChatState{ThreadID: strconv.FormatInt(m.ThreadKey, 10),
			Mute: &MuteState{Muted: m.MuteExpireTimeMS != 0, EndMs: m.MuteExpireTimeMS, Live: true}})
	}
	for _, pa := range tbl.LSAddParticipantIdToGroupThread {
		if pa.ContactId != 0 && !slices.Contains(c.members[pa.ThreadKey], pa.ContactId) {
			c.members[pa.ThreadKey] = append(c.members[pa.ThreadKey], pa.ContactId)
		}
	}
	// Which encrypted chat a thread key stands for (mautrix-meta handlemeta.go keeps the same map): an
	// encrypted group's participant rows can come under its thread key (GroupMembers).
	for _, m := range tbl.LSUpdateThreadAuthorityAndMappingWithOTIDFromJID {
		if m.ThreadJID != 0 {
			c.waThreads[m.ThreadKey] = m.ThreadJID
		}
	}
	for _, m := range tbl.LSVerifyHybridThreadExists {
		if m.ThreadJID != 0 {
			c.waThreads[m.ThreadKey] = m.ThreadJID
		}
	}
	for _, t := range tbl.LSUpdateOrInsertThread {
		if t.FolderName != "" {
			c.threadFolders[t.ThreadKey] = t.FolderName
		}
	}
	for _, t := range tbl.LSVerifyThreadExists {
		if t.FolderName != "" {
			c.threadFolders[t.ThreadKey] = t.FolderName
		}
	}
}

// memberName names an unnamed group like Messenger does: its members' first
// names ("Sam, Alex, Jo +2").
func (c *messengerConn) memberName(thread, self int64) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	var names []string
	others := 0
	for _, id := range c.members[thread] {
		if id == self {
			continue
		}
		others++
		if n := c.contactNames[id]; n != "" && len(names) < 3 {
			names = append(names, strings.Fields(n)[0])
		}
	}
	if len(names) == 0 {
		return ""
	}
	out := strings.Join(names, ", ")
	if others > len(names) {
		out += fmt.Sprintf(" +%d", others-len(names))
	}
	return out
}

func (c *messengerConn) party(id int64) Party {
	c.mu.Lock()
	defer c.mu.Unlock()
	return Party{Handle: strconv.FormatInt(id, 10), Name: c.contactNames[id]}
}

// GroupMembers lists a Messenger group's members for the "@" picker, from the participant rows this
// process already holds (recordThreads): nothing is asked of Messenger. Each token is the member's
// id, as Party carries it. An encrypted group ("e2ee:<id>@g.us") takes the rows under its own id and
// under every thread key mapped to it (waThreads); whatsmeow's group data isn't read, because
// fetching it can ask Meta's servers. No rows yet answers no members; a chat that isn't a group
// answers nil (bridge.go: none).
func (c *messengerConn) GroupMembers(_ context.Context, thread string) (*GroupMembers, error) {
	self := c.jar.GetUserID()
	c.mu.Lock()
	defer c.mu.Unlock()
	var keys []int64
	if jid, encrypted := strings.CutPrefix(thread, e2eeThreadPrefix); encrypted {
		chat, err := watypes.ParseJID(jid)
		if err != nil {
			return nil, fmt.Errorf("not a chat: %q", thread)
		}
		if chat.Server != watypes.GroupServer {
			return nil, nil
		}
		id, err := strconv.ParseInt(chat.User, 10, 64)
		if err != nil {
			return &GroupMembers{Members: []Mention{}}, nil
		}
		keys = append(keys, id)
		for k, j := range c.waThreads {
			if j == id && k != id {
				keys = append(keys, k)
			}
		}
		slices.Sort(keys[1:])
	} else {
		key, err := strconv.ParseInt(thread, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("not a chat: %q", thread)
		}
		if isGroup, known := c.threadIsGroup[key]; known && !isGroup {
			return nil, nil
		}
		keys = append(keys, key)
	}
	members := []Mention{}
	seen := map[int64]bool{}
	for _, k := range keys {
		for _, id := range c.members[k] {
			if id <= 0 || seen[id] {
				continue
			}
			seen[id] = true
			token := strconv.FormatInt(id, 10)
			members = append(members, Mention{Token: token, Handle: token, Name: c.contactNames[id], Self: id == self})
		}
	}
	return &GroupMembers{Members: members}, nil
}

func (c *messengerConn) emitWrapped(m *table.WrappedMessage, self int64, history bool) {
	if m.LSInsertMessage == nil || (m.IsAdminMessage && strings.TrimSpace(m.Text) == "") {
		return
	}
	c.mu.Lock()
	isGroup, knownThread := c.threadIsGroup[m.ThreadKey]
	// A thread we haven't seen: in a 1:1 the other person's id is the thread key,
	// so someone else writing there means it's a group.
	if !knownThread && m.SenderId != self && m.SenderId != m.ThreadKey {
		isGroup = true
	}
	name := c.threadNames[m.ThreadKey]
	folder := c.threadFolders[m.ThreadKey]
	if t := time.UnixMilli(m.TimestampMs); t.After(c.lastActivity[m.ThreadKey]) {
		c.lastActivity[m.ThreadKey] = t
	}
	if o, ok := c.oldest[m.ThreadKey]; !ok || m.TimestampMs < o.ts {
		c.oldest[m.ThreadKey] = oldestMsg{id: m.MessageId, ts: m.TimestampMs}
	}
	_, known := c.knownContacts[m.ThreadKey]
	c.mu.Unlock()

	out := Message{
		ExternalID:     m.MessageId,
		ThreadID:       strconv.FormatInt(m.ThreadKey, 10),
		ThreadKind:     "dm",
		Direction:      "inbound",
		Sender:         c.party(m.SenderId),
		BodyText:       m.Text,
		SentAt:         time.UnixMilli(m.TimestampMs).UTC(),
		ReplyToID:      m.ReplySourceId,
		QuotedText:     m.ReplyMessageText,
		History:        history,
		PlatformStatus: platformStatusFromFolder(folder),
	}
	if m.SenderId == self {
		out.Direction = "outbound"
	}
	if isGroup {
		out.ThreadKind = "group"
		out.ThreadName = name
		if name == "" {
			out.ThreadName = c.memberName(m.ThreadKey, self)
		}
	} else {
		other := c.party(m.ThreadKey) // 1:1 thread key is the other person's id
		out.OtherParty = &other
		out.IsKnownContact = known
	}
	if m.IsUnsent {
		return
	}
	if m.IsAdminMessage {
		// Something that happened in the chat ("Ava named the group…", "You're now connected"):
		// Meta sends only its own words for it, so that is the line we show.
		out.BodyText = ""
		out.Activity = &Activity{Kind: "notice", Text: m.Text}
		logf("admin message: cta=%q", m.AdminMsgCtaType)
		c.emit(EvMessage, out)
		return
	}
	for _, a := range m.BlobAttachments {
		out.Attach = append(out.Attach, blobAttachment(a))
	}
	for _, a := range m.Stickers {
		out.Attach = append(out.Attach, Attachment{Kind: "sticker", Mime: a.ImageUrlMimeType, URL: a.PreviewUrl, MediaRef: "url:" + a.PreviewUrl})
	}
	for _, x := range m.XMAAttachments {
		out.Attach = append(out.Attach, messengerShare(x))
	}
	c.emit(EvMessage, out)
}

func blobAttachment(a *table.LSInsertBlobAttachment) Attachment {
	kind := "document"
	switch a.AttachmentType {
	case table.AttachmentTypeImage:
		kind = "image"
	case table.AttachmentTypeAnimatedImage:
		kind = "gif"
	case table.AttachmentTypeVideo:
		kind = "video"
	case table.AttachmentTypeAudio:
		kind = "voice"
	case table.AttachmentTypeSticker:
		kind = "sticker"
	}
	url := a.PlayableUrl
	mime := a.PlayableUrlMimeType
	if url == "" {
		url, mime = a.PreviewUrl, a.PreviewUrlMimeType
	}
	return Attachment{
		Kind: kind, Mime: mime, Name: a.Filename, Size: a.Filesize,
		Width: int(a.PreviewWidth), Height: int(a.PreviewHeight), Duration: int(a.PlayableDurationMs / 1000),
		URL: url, MediaRef: "url:" + url,
	}
}

func (c *messengerConn) maybeCookieUpdate() {
	cur := cookieMapOut(c.jar)
	c.mu.Lock()
	same := maps.Equal(cur, c.lastCookieSnap)
	c.lastCookieSnap = cur
	c.mu.Unlock()
	if !same {
		c.emit(EvCookiesUpdated, map[string]any{"cookies": cur})
	}
}

// ─── Encrypted chats ────────────────────────────────────────────────────────

// keepE2EE keeps the encrypted session up for as long as this connection lives (e2ee_session.go).
func (c *messengerConn) keepE2EE() {
	runE2EE(c.stop, c.e2eeWake, e2eeHooks{
		connect:   c.connectE2EE,
		newDevice: c.forgetE2EEDevice,
		close:     c.closeE2EE,
		forgetPage: func() {
			if c.fromCache {
				c.saveConnState(true) // the next open loads the page, which is what registering needs
			}
		},
		tell: c.tellE2EE,
		mainUpAt: func() time.Time {
			if ms := c.mainUpAt.Load(); ms != 0 {
				return time.UnixMilli(ms)
			}
			return time.Time{}
		},
		said: c.e2eeSaid,
	})
}

// tellE2EE says since when encrypted chats have been down (ms; 0 = connected). The server keeps it with the
// account (chatIngest.ts sync_progress), and the app says so while it lasts.
func (c *messengerConn) tellE2EE(downSince int64) {
	c.emit(EvSyncProgress, map[string]any{"state": map[string]any{"e2ee_down_since": downSince}})
}

// connectE2EE makes one attempt at the encrypted session. nil means the client is running and reconnects
// by itself (whatsmeow answers nil to a first connect it will retry); that it is connected is what its
// Connected event says.
func (c *messengerConn) connectE2EE() error {
	c.closeE2EE()
	if c.e2eeStore == nil {
		container, err := openSessionStore(c.ctx, filepath.Join(c.b.dataDir, "messenger-"+c.accountID+".db"))
		if err != nil {
			return fmt.Errorf("store: %w", err)
		}
		c.e2eeStore = container
	}
	devs, err := c.e2eeStore.GetAllDevices(c.ctx)
	if err != nil {
		return fmt.Errorf("devices: %w", err)
	}
	var dev *store.Device
	if len(devs) > 0 {
		dev = devs[0]
	} else {
		dev = c.e2eeStore.NewDevice()
	}
	c.client.SetDevice(dev)
	if dev.ID == nil {
		fbid, _ := strconv.ParseInt(c.accountID, 10, 64)
		if err := c.client.RegisterE2EE(c.ctx, fbid); err != nil {
			return fmt.Errorf("register: %w", err)
		}
		if err := dev.Save(c.ctx); err != nil {
			return fmt.Errorf("save: %w", err)
		}
	}
	cli, err := c.client.PrepareE2EEClient()
	if err != nil {
		return fmt.Errorf("prepare: %w", err)
	}
	c.b.pinWAProxy(cli)
	cli.SynchronousAck = true
	cli.EnableDecryptedEventBuffer = true
	c.mu.Lock()
	if err := c.ctx.Err(); err != nil {
		// Stop has been and gone: a client connected now would never be closed.
		c.mu.Unlock()
		return err
	}
	c.e2eeGen++
	gen := c.e2eeGen
	c.e2ee, c.e2eeSelf = cli, dev.ID.ToNonAD()
	c.mu.Unlock()
	cli.AddEventHandler(func(raw any) { c.handleE2EE(gen, raw) })
	if err := cli.Connect(); err != nil {
		c.closeE2EE()
		return fmt.Errorf("connect: %w", err)
	}
	if err := c.ctx.Err(); err != nil {
		c.closeE2EE() // Stop came while it was connecting, and has already closed what it saw
		return err
	}
	return nil
}

// closeE2EE puts the encrypted client away: until the next one, encrypted sends answer "not connected".
func (c *messengerConn) closeE2EE() {
	c.mu.Lock()
	cli := c.e2ee
	c.e2ee, c.e2eeSelf = nil, watypes.EmptyJID
	c.e2eeGen++
	c.mu.Unlock()
	if cli != nil {
		cli.Disconnect()
	}
}

// forgetE2EEDevice drops our encrypted device, so the next attempt registers a new one. whatsmeow has
// already dropped it after a sign-out; after a refused connect it is still in the store.
func (c *messengerConn) forgetE2EEDevice() error {
	if c.e2eeStore == nil {
		return nil
	}
	devs, err := c.e2eeStore.GetAllDevices(c.ctx)
	if err != nil {
		return err
	}
	for _, dev := range devs {
		if err := dev.Delete(c.ctx); err != nil {
			return err
		}
	}
	return nil
}

// e2eeSignal: what one encrypted client said about itself.
type e2eeSignal struct {
	gen uint64
	ev  e2eeEvent
}

// e2eeSay passes on what an encrypted client said about itself, without ever holding its event loop up.
func (c *messengerConn) e2eeSay(gen uint64, ev e2eeEvent) {
	c.mu.Lock()
	c.e2eeNews = append(c.e2eeNews, e2eeSignal{gen, ev})
	c.mu.Unlock()
	select {
	case c.e2eeWake <- struct{}{}:
	default:
	}
}

// e2eeSaid hands over what the client of now said since the last call; a client put away has no say.
func (c *messengerConn) e2eeSaid() []e2eeEvent {
	c.mu.Lock()
	defer c.mu.Unlock()
	var said []e2eeEvent
	for _, n := range c.e2eeNews {
		if n.gen == c.e2eeGen {
			said = append(said, n.ev)
		}
	}
	c.e2eeNews = nil
	return said
}

func (c *messengerConn) handleE2EE(gen uint64, raw any) {
	if ev, ok := e2eeEventOf(raw); ok {
		if d, ok := raw.(events.PermanentDisconnect); ok {
			logf("e2ee ended: %s", d.PermanentDisconnectDescription())
		}
		c.e2eeSay(gen, ev)
		return
	}
	switch evt := raw.(type) {
	case *events.FBMessage:
		c.emitE2EE(evt)
	case *events.Receipt:
		typ := string(evt.Type)
		switch evt.Type {
		case watypes.ReceiptTypeRead:
			typ = "read"
		case watypes.ReceiptTypeReadSelf:
			typ = "read_self"
		case watypes.ReceiptTypeDelivered:
			typ = "delivered"
		default:
			return
		}
		c.mu.Lock()
		self := c.e2eeSelf
		c.mu.Unlock()
		ids := make([]string, len(evt.MessageIDs))
		for i, id := range evt.MessageIDs {
			sender := evt.MessageSender
			if sender.IsEmpty() {
				sender = self
			}
			ids[i] = e2eeMessageID(sender, id)
		}
		c.emit(EvReceipt, Receipt{ThreadID: e2eeThreadPrefix + evt.Chat.String(), ExternalIDs: ids, Type: typ,
			From: Party{Handle: evt.Sender.User}, At: evt.Timestamp})
	}
}

func e2eeMessageID(sender watypes.JID, id string) string {
	return sender.ToNonAD().String() + "/" + id
}

func (c *messengerConn) emitE2EE(evt *events.FBMessage) {
	info := evt.Info
	thread := e2eeThreadPrefix + info.Chat.String()
	extID := e2eeMessageID(info.Sender, info.ID)
	sender := Party{Handle: info.Sender.User, Name: info.PushName}

	if app := evt.GetConsumerApplication(); app != nil {
		if rv := app.GetPayload().GetApplicationData().GetRevoke(); rv != nil {
			key := rv.GetKey()
			snd := info.Sender
			if p := key.GetParticipant(); p != "" {
				snd, _ = watypes.ParseJID(p)
			}
			c.emit(EvMessageDelete, MessageDelete{ExternalID: e2eeMessageID(snd, key.GetID()), ThreadID: thread, ForAll: true})
			return
		}
		content := app.GetPayload().GetContent()
		if r := content.GetReactionMessage(); r != nil {
			c.emit(EvReaction, Reaction{ExternalID: e2eeMessageID(info.Sender, r.GetKey().GetID()), ThreadID: thread,
				Sender: sender, Emoji: r.GetText(), At: info.Timestamp, FromMe: info.IsFromMe})
			return
		}
		if e := content.GetEditMessage(); e != nil {
			c.emit(EvMessageEdit, MessageEdit{ExternalID: e2eeMessageID(info.Sender, e.GetKey().GetID()), ThreadID: thread,
				BodyText: c.namedMentions(e.GetMessage().GetText(), e.GetMessage().GetMentionedJID()), EditedAt: info.Timestamp})
			return
		}
	}
	p := classifyFBE2EE(evt)
	if p.Skip {
		return
	}
	p.Text = c.namedMentions(p.Text, p.MentionedJID)
	out := Message{
		ExternalID: extID, ThreadID: thread, ThreadKind: "dm", Direction: "inbound",
		Sender: sender, SentAt: info.Timestamp.UTC(), Encrypted: true,
		BodyText: p.Text, Attach: p.Attach, Content: p.Content, Activity: p.Activity,
	}
	if p.ViewOnce {
		// View once: never stored or cached here, not even its caption (PRIVACY_PLAN U3), as on
		// WhatsApp and Instagram. The marker keeps who it's with, so it lands in the right conversation.
		out.BodyText, out.Attach, out.Content, out.Unsupported = "", nil, nil, "messenger_view_once"
	} else if p.Unknown {
		out.Unsupported = "messenger_e2ee_other"
		logf("e2ee: message type not shown yet: %s", p.Type)
	}
	if info.IsFromMe {
		out.Direction = "outbound"
	}
	if info.IsGroup {
		out.ThreadKind = "group"
	} else {
		other := Party{Handle: info.Chat.User}
		c.mu.Lock()
		if id, err := strconv.ParseInt(info.Chat.User, 10, 64); err == nil {
			other.Name = c.contactNames[id]
			_, out.IsKnownContact = c.knownContacts[id]
		}
		c.mu.Unlock()
		out.OtherParty = &other
	}
	c.emit(EvMessage, out)
}

// namedMentions: an encrypted text with each mention ("@<id>@msgr") read as the person's name from
// the contacts this process holds (nameFBMentions).
func (c *messengerConn) namedMentions(text string, jids []string) string {
	if len(jids) == 0 {
		return text
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return nameFBMentions(text, jids, func(id int64) string { return c.contactNames[id] })
}

// e2eeAttachment: an encrypted Messenger photo, video, voice note, file or sticker. Never a
// view-once photo or video: it isn't looked into (classifyConsumer answers for it).
func e2eeAttachment(content *waConsumerApplication.ConsumerApplication_Content) (Attachment, string, bool) {
	var (
		kind, caption string
		mt            whatsmeow.MediaType
		t             *waMediaTransport.WAMediaTransport
	)
	if m := content.GetImageMessage(); m != nil {
		if d, err := m.Decode(); err == nil {
			kind, mt, caption, t = "image", whatsmeow.MediaImage, m.GetCaption().GetText(), d.GetIntegral().GetTransport()
		}
	} else if m := content.GetVideoMessage(); m != nil {
		if d, err := m.Decode(); err == nil {
			kind, mt, caption, t = "video", whatsmeow.MediaVideo, m.GetCaption().GetText(), d.GetIntegral().GetTransport()
		}
	} else if m := content.GetAudioMessage(); m != nil {
		if d, err := m.Decode(); err == nil {
			kind, mt, t = "voice", whatsmeow.MediaAudio, d.GetIntegral().GetTransport()
		}
	} else if m := content.GetDocumentMessage(); m != nil {
		if d, err := m.Decode(); err == nil {
			kind, mt, t = "document", whatsmeow.MediaDocument, d.GetIntegral().GetTransport()
		}
	} else if m := content.GetStickerMessage(); m != nil {
		if d, err := m.Decode(); err == nil {
			kind, mt, t = "sticker", whatsmeow.MediaImage, d.GetIntegral().GetTransport()
		}
	}
	if t == nil {
		return Attachment{}, "", false
	}
	a, ok := fbMedia(kind, mt, t)
	return a, caption, ok
}

// ─── Actions ────────────────────────────────────────────────────────────────

func (c *messengerConn) Guards() *Safeguards { return c.sg }

func (c *messengerConn) isNewChat(threadID string) bool {
	if strings.HasPrefix(threadID, e2eeThreadPrefix) {
		return false // an encrypted chat exists only once someone messaged
	}
	key, err := strconv.ParseInt(threadID, 10, 64)
	if err != nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	last, ok := c.lastActivity[key]
	return !ok || time.Since(last) > c.sg.limits.StaleChatAfter
}

func (c *messengerConn) Send(ctx context.Context, p sendParams) (*SendResult, error) {
	res, err := c.send(ctx, p)
	switch {
	case err == nil:
		return res, nil
	case strings.HasPrefix(p.ThreadID, e2eeThreadPrefix):
		// Encrypted chats send through whatsmeow, so its errors apply.
		return nil, waSendError(c.sg, "messenger", err)
	}
	return nil, metaSendError("messenger", err)
}

func (c *messengerConn) send(ctx context.Context, p sendParams) (*SendResult, error) {
	if p.Attachment != nil && p.Text != "" {
		// The server queues a file and its text as two sends (app.ts NO_CAPTION).
		return nil, &notSent{reason: "caption_unsupported", err: errors.New("messenger files carry no caption")}
	}
	// Before CheckSend, so a file Meta would refuse doesn't spend the send budget.
	if err := metaFileTooLarge(p.Attachment, strings.HasPrefix(p.ThreadID, e2eeThreadPrefix)); err != nil {
		return nil, err
	}
	if err := c.sg.CheckSend(SendIntent{ThreadID: p.ThreadID, Text: p.Text, NewChat: p.newChat(c.isNewChat), Queued: p.Queued}); err != nil {
		return nil, err
	}
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		return c.sendE2EE(ctx, p)
	}
	threadKey, err := strconv.ParseInt(p.ThreadID, 10, 64)
	if err != nil {
		return nil, &notSent{reason: "invalid_chat", err: fmt.Errorf("invalid thread_id %q", p.ThreadID)}
	}
	otid := methods.GenerateEpochID()
	task := &socket.SendMessageTask{
		ThreadId: threadKey, Otid: otid, Source: table.MESSENGER_INBOX_IN_THREAD,
		InitiatingSource: table.FACEBOOK_INBOX, SendType: table.TEXT, SyncGroup: 1, Text: p.Text,
	}
	if p.ReplyToID != "" {
		task.ReplyMetaData = &socket.ReplyMetaData{ReplyMessageId: p.ReplyToID, ReplySourceType: 1, ReplyType: 0}
	}
	// Who is mentioned where (metaMentions), as the library's own bridge sends them (mautrix-meta
	// msgconv/from-matrix.go). None leaves it empty, as before.
	task.MentionData = metaMentions("messenger", p.Text, p.Mentions).ToData()
	var sent *Attachment
	if p.Attachment != nil {
		fbid, err := mercuryUpload(ctx, c.client.GetHTTP(), threadKey, p.Attachment)
		if err != nil {
			return nil, err
		}
		task.SendType, task.AttachmentFBIds = table.MEDIA, []int64{fbid}
		sent = sentAttachment(p.Attachment, fbid)
	}
	if err := c.client.WaitUntilCanSendMessages(ctx, 15*time.Second); err != nil {
		// Still connecting after 15s: nothing has gone out yet (messagix client.go).
		return nil, &notSent{reason: "not_connected", err: err}
	}
	resp, err := c.client.ExecuteTasks(ctx, task)
	if err != nil {
		return nil, err
	}
	otidStr := strconv.FormatInt(otid, 10)
	for _, r := range resp.LSReplaceOptimsiticMessage {
		if r.OfflineThreadingId == otidStr {
			return &SendResult{ExternalID: r.MessageId, ThreadID: p.ThreadID, SentAt: time.Now().UTC(), Attachment: sent}, nil
		}
	}
	for _, f := range resp.LSMarkOptimisticMessageFailed {
		c.sg.RecordRefusal()
		return nil, &providerRefusal{reason: "messenger_refused", err: errors.New(f.Message)}
	}
	for _, f := range resp.LSHandleFailedTask {
		c.sg.RecordRefusal()
		return nil, &providerRefusal{reason: "messenger_refused", err: errors.New(f.Message)}
	}
	return nil, errors.New("send response missing message id")
}

func (c *messengerConn) e2eeClient() (*whatsmeow.Client, watypes.JID, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.e2ee == nil {
		return nil, watypes.EmptyJID, errors.New("encrypted chats not connected yet")
	}
	return c.e2ee, c.e2eeSelf, nil
}

func (c *messengerConn) sendE2EE(ctx context.Context, p sendParams) (*SendResult, error) {
	cli, _, err := c.e2eeClient()
	if err != nil {
		return nil, &notSent{reason: "not_connected", err: err}
	}
	chat, err := watypes.ParseJID(strings.TrimPrefix(p.ThreadID, e2eeThreadPrefix))
	if err != nil {
		return nil, &notSent{reason: "invalid_chat", err: err}
	}
	// A mention goes as "@<id>@msgr" in the text plus its JID, as the library's own bridge sends it
	// (mautrix-meta textfmt/from-matrix.go, to-whatsapp.go); the other apps show the name.
	text, mentioned := e2eeMentionText(p.Text, metaMentions("messenger", p.Text, p.Mentions))
	var content waConsumerApplication.ConsumerApplication_Content_Content = &waConsumerApplication.ConsumerApplication_Content_MessageText{
		MessageText: &waCommon.MessageText{Text: proto.String(text), MentionedJID: mentioned}}
	if p.Attachment != nil {
		if content, err = e2eeMedia(ctx, cli, p.Attachment); err != nil {
			return nil, err
		}
	}
	msg := &waConsumerApplication.ConsumerApplication{Payload: &waConsumerApplication.ConsumerApplication_Payload{
		Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{Content: &waConsumerApplication.ConsumerApplication_Content{Content: content}},
	}}
	id := strconv.FormatInt(methods.GenerateEpochID(), 10)
	resp, err := cli.SendFBMessage(ctx, chat, msg, nil, whatsmeow.SendRequestExtra{ID: id})
	if err != nil {
		return nil, err
	}
	_, self, _ := c.e2eeClient()
	res := &SendResult{ExternalID: e2eeMessageID(self, id), ThreadID: p.ThreadID, SentAt: resp.Timestamp.UTC()}
	if p.Attachment != nil {
		if a, _, ok := e2eeAttachment(&waConsumerApplication.ConsumerApplication_Content{Content: content}); ok {
			if a.Name == "" {
				a.Name = p.Attachment.Name
			}
			res.Attachment = &a
		}
	}
	return res, nil
}

func (c *messengerConn) MarkRead(ctx context.Context, p markReadParams) error {
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		cli, _, err := c.e2eeClient()
		if err != nil {
			return err
		}
		chat, err := watypes.ParseJID(strings.TrimPrefix(p.ThreadID, e2eeThreadPrefix))
		if err != nil {
			return err
		}
		bySender := map[watypes.JID][]string{}
		for _, ext := range p.ExternalIDs {
			if s, id, ok := strings.Cut(ext, "/"); ok {
				sj, _ := watypes.ParseJID(s)
				bySender[sj] = append(bySender[sj], id)
			}
		}
		for sender, ids := range bySender {
			if err := cli.MarkRead(ctx, ids, time.Now(), chat, sender); err != nil {
				return err
			}
		}
		return nil
	}
	key, err := strconv.ParseInt(p.ThreadID, 10, 64)
	if err != nil {
		return err
	}
	ts := time.Now().UnixMilli()
	if p.UpTo != "" {
		if t, err := time.Parse(time.RFC3339, p.UpTo); err == nil {
			ts = t.UnixMilli()
		}
	}
	_, err = c.client.ExecuteTasks(ctx, &socket.ThreadMarkReadTask{ThreadId: key, LastReadWatermarkTs: ts, SyncGroup: 1})
	return err
}

func (c *messengerConn) React(ctx context.Context, p reactParams) error {
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		cli, self, err := c.e2eeClient()
		if err != nil {
			return err
		}
		chat, _ := watypes.ParseJID(strings.TrimPrefix(p.ThreadID, e2eeThreadPrefix))
		sender, id, _ := strings.Cut(p.ExternalID, "/")
		key := &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String(id), FromMe: proto.Bool(sender == self.String())}
		msg := &waConsumerApplication.ConsumerApplication{Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{Content: &waConsumerApplication.ConsumerApplication_Content{
				Content: &waConsumerApplication.ConsumerApplication_Content_ReactionMessage{ReactionMessage: &waConsumerApplication.ConsumerApplication_ReactionMessage{
					Key: key, Text: proto.String(p.Emoji), SenderTimestampMS: proto.Int64(time.Now().UnixMilli()),
				}},
			}},
		}}
		_, err = cli.SendFBMessage(ctx, chat, msg, nil)
		return err
	}
	key, err := strconv.ParseInt(p.ThreadID, 10, 64)
	if err != nil {
		return err
	}
	_, err = c.client.ExecuteTasks(ctx, &socket.SendReactionTask{
		ThreadKey: key, MessageID: p.ExternalID, ActorID: c.jar.GetUserID(), Reaction: p.Emoji,
		SendAttribution: table.MESSENGER_INBOX_IN_THREAD,
	})
	return err
}

func (c *messengerConn) Edit(ctx context.Context, p editParams) error {
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		return errors.New("editing encrypted Messenger messages is not supported yet")
	}
	_, err := c.client.ExecuteTasks(ctx, &socket.EditMessageTask{MessageID: p.ExternalID, Text: p.Text})
	return err
}

func (c *messengerConn) Unsend(ctx context.Context, p unsendParams) error {
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		cli, _, err := c.e2eeClient()
		if err != nil {
			return err
		}
		chat, _ := watypes.ParseJID(strings.TrimPrefix(p.ThreadID, e2eeThreadPrefix))
		_, id, _ := strings.Cut(p.ExternalID, "/")
		msg := &waConsumerApplication.ConsumerApplication{Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_ApplicationData{ApplicationData: &waConsumerApplication.ConsumerApplication_ApplicationData{
				ApplicationContent: &waConsumerApplication.ConsumerApplication_ApplicationData_Revoke{Revoke: &waConsumerApplication.ConsumerApplication_RevokeMessage{
					Key: &waCommon.MessageKey{RemoteJID: proto.String(chat.String()), ID: proto.String(id), FromMe: proto.Bool(true)},
				}},
			}},
		}}
		_, err = cli.SendFBMessage(ctx, chat, msg, nil)
		return err
	}
	_, err := c.client.ExecuteTasks(ctx, &socket.DeleteMessageTask{MessageId: p.ExternalID})
	return err
}

func (c *messengerConn) DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error) {
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	switch {
	case strings.HasPrefix(ref, "url:"):
		return fetchURL(ctx, strings.TrimPrefix(ref, "url:"))
	case strings.HasPrefix(ref, "fbe2ee:"):
		cli, _, err := c.e2eeClient()
		if err != nil {
			return nil, err
		}
		parts := strings.SplitN(strings.TrimPrefix(ref, "fbe2ee:"), ":", 2)
		if len(parts) != 2 {
			return nil, errors.New("bad media ref")
		}
		raw, err := base64.RawURLEncoding.DecodeString(parts[1])
		if err != nil {
			return nil, err
		}
		var integral waMediaTransport.WAMediaTransport_Integral
		if err := proto.Unmarshal(raw, &integral); err != nil {
			return nil, err
		}
		data, err := cli.DownloadFB(ctx, &integral, whatsmeow.MediaType(parts[0]))
		if err != nil {
			return nil, err
		}
		return &MediaBlob{Data: data, Mime: http.DetectContentType(data)}, nil
	}
	return nil, errors.New("unknown media ref")
}

// Messenger has no presence we want to send; typing stays off.
func (c *messengerConn) SetViewing(ctx context.Context, threadID string, viewing bool) error {
	return nil
}

type histRange struct {
	count   int
	hasMore bool
}

func (c *messengerConn) historyOpen(key int64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.histWait[key] != nil
}

func (c *messengerConn) historyAnswer(key int64, r histRange) {
	c.mu.Lock()
	ch := c.histWait[key]
	c.mu.Unlock()
	if ch != nil {
		select {
		case ch <- r:
		default:
		}
	}
}

// ErrEncryptedHistory: Meta doesn't give a new device the older messages of an
// end-to-end encrypted chat; they stay in Messenger.
var ErrEncryptedHistory = errors.New("encrypted Messenger chats have no history to fetch")

// FetchHistory asks for one page older than the oldest message we have, as
// mautrix's requestMoreHistory does, then waits for Meta's range to know
// whether anything older exists.
func (c *messengerConn) FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error) {
	if strings.HasPrefix(p.ThreadID, e2eeThreadPrefix) {
		return nil, ErrEncryptedHistory
	}
	key, err := strconv.ParseInt(p.ThreadID, 10, 64)
	if err != nil {
		return nil, err
	}
	if p.BeforeUnixMs == 0 || p.BeforeID == "" {
		return nil, errors.New("no anchor: need the oldest message id and time")
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	ch := make(chan histRange, 1)
	c.mu.Lock()
	if c.histWait == nil {
		c.histWait = map[int64]chan histRange{}
	}
	c.histWait[key] = ch
	c.mu.Unlock()
	defer func() {
		c.mu.Lock()
		if c.histWait[key] == ch {
			delete(c.histWait, key)
		}
		c.mu.Unlock()
	}()
	resp, err := c.client.ExecuteTasks(ctx, &socket.FetchMessagesTask{
		ThreadKey: key, Direction: 0, ReferenceTimestampMs: p.BeforeUnixMs, ReferenceMessageId: p.BeforeID, SyncGroup: 1,
		Cursor: c.client.GetCursor(1),
	})
	if err != nil {
		return nil, err
	}
	if resp != nil {
		c.processTable(resp)
	}
	select {
	case r := <-ch:
		return &HistoryResult{Count: r.count, HasMore: r.hasMore}, nil
	case <-time.After(20 * time.Second):
		// No range yet: the page may still arrive; don't claim the start.
		return &HistoryResult{Requested: true, HasMore: true}, nil
	case <-c.stop:
		return nil, errors.New("stopped")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *messengerConn) ExportStore(ctx context.Context) ([]byte, string, error) {
	name := "messenger-" + c.accountID + ".db"
	data, err := exportSQLite(ctx, filepath.Join(c.b.dataDir, name))
	return data, name, err
}

func (c *messengerConn) Avatar(ctx context.Context, handle string) (*MediaBlob, error) {
	id, err := strconv.ParseInt(strings.TrimSuffix(handle, "@msgr"), 10, 64)
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	url := c.contactPics[id]
	c.mu.Unlock()
	if url == "" {
		return nil, nil
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	return fetchURL(ctx, url)
}

// Logout drops our copy of the session. Messenger has no API to remove an
// encrypted device (whatsmeow refuses Logout for Messenger clients); the user
// removes "Convolios" under Messenger's logged-in devices, and we say so.
func (c *messengerConn) Logout(ctx context.Context) error {
	c.Stop()
	_ = os.Remove(filepath.Join(c.b.dataDir, "messenger-"+c.accountID+".db"))
	return nil
}

func (c *messengerConn) Stop() {
	c.stopOnce.Do(func() {
		close(c.stop)
		c.cancel()
		c.mu.Lock()
		cli := c.e2ee
		c.mu.Unlock()
		if cli != nil {
			cli.Disconnect()
		}
		c.client.Disconnect()
	})
}

// ─── Shared Meta helpers ────────────────────────────────────────────────────

func buildCookieJar(platform mtypes.Platform, raw map[string]string) (*cookies.Cookies, error) {
	jar := &cookies.Cookies{Platform: platform}
	typed := make(map[cookies.MetaCookieName]string, len(raw))
	for k, v := range raw {
		typed[cookies.MetaCookieName(k)] = v
	}
	jar.UpdateValues(typed)
	if missing := jar.GetMissingCookieNames(); len(missing) > 0 {
		return nil, fmt.Errorf("missing required cookies: %v", missing)
	}
	return jar, nil
}

func cookieMapOut(jar *cookies.Cookies) map[string]string {
	all := jar.GetAll()
	out := make(map[string]string, len(all))
	for k, v := range all {
		out[string(k)] = v
	}
	return out
}

// classifyMetaError maps library errors to login statuses. Suspended is its
// own status (not an expired session) so we never push a suspended account
// into repeated logins.
func classifyMetaError(err error) (string, bool) {
	switch {
	case err == nil:
		return "", false
	case errors.Is(err, httpclient.ErrChallengeRequired):
		return "challenge_required", true
	case errors.Is(err, httpclient.ErrConsentRequired):
		return "consent_required", true
	case errors.Is(err, httpclient.ErrCheckpointRequired):
		return "checkpoint_required", true
	case errors.Is(err, httpclient.ErrAccountSuspended):
		return "account_suspended", true
	case errors.Is(err, httpclient.ErrTokenInvalidated):
		return "token_invalidated", true
	case errors.Is(err, httpclient.ErrRateLimited):
		return "rate_limited", true
	}
	return "", false
}

func healthFromLoginStatus(status string, err error) AccountStatus {
	switch status {
	case "challenge_required", "consent_required", "checkpoint_required", "token_invalidated":
		return AccountStatus{State: StateNeedsUser, Reason: status, Detail: errString(err)}
	case "account_suspended":
		return AccountStatus{State: StateRestricted, Reason: status, Detail: errString(err)}
	}
	return AccountStatus{State: StateWaiting, Reason: "error", Detail: errString(err)}
}

func platformStatusFromFolder(folder string) string {
	switch folder {
	case "pending", "other", "spam":
		return "pending"
	case "hidden", "blocked", "restricted", "disabled":
		return "blocked"
	}
	return ""
}

func errString(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

var mediaHTTP = &http.Client{Timeout: 60 * time.Second}

func fetchURL(ctx context.Context, url string) (*MediaBlob, error) {
	if url == "" {
		return nil, errors.New("no media url")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := mediaHTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("media fetch: HTTP %d (link may have expired)", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 100<<20))
	if err != nil {
		return nil, err
	}
	mime := resp.Header.Get("Content-Type")
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return &MediaBlob{Data: data, Mime: mime}, nil
}

func (c *messengerConn) guards() *Safeguards { return c.sg }
