package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/util/exhttp"
	"go.mau.fi/whatsmeow"

	"github.com/rs/zerolog"
)

// Bridge is the per-process state. One sidecar serves exactly one Convolios
// account (WhatsApp, Instagram or Messenger); the Rust BridgeManager spawns
// one sidecar per on-device account. Channel-specific work lives behind the
// Connector interface (whatsapp.go, instagram.go, messenger.go); everything
// shared (RPC, events, safeguards) lives here.
type Bridge struct {
	mu        sync.Mutex
	conn      Connector
	notifier  func(method string, params any)
	logger    zerolog.Logger
	dataDir   string
	started   bool
	stop      chan struct{}
	pendingWA *waLinkState // WhatsApp link in progress (before a Connector exists)
	pendingX  *xConn       // X sign-in waiting for its X Chat passcode (not installed yet)
	xPassMu   sync.Mutex   // one X passcode check at a time, whichever sign-in began it (XPasscode)
	startedAt time.Time    // when events began; older messages are history
	// proxy: this account's own fixed address (CHATBRIDGE_PROXY), for every connection the
	// process makes. Pinned: never swapped, never bypassed (docs/ANTI_BAN.md, X1).
	proxy string
}

// Connector is one logged-in account on one provider.
type Connector interface {
	Channel() string
	AccountID() string
	// Start connects the live sockets and runs the one-time backfill.
	Start(ctx context.Context) error
	Send(ctx context.Context, p sendParams) (*SendResult, error)
	MarkRead(ctx context.Context, p markReadParams) error
	React(ctx context.Context, p reactParams) error
	Edit(ctx context.Context, p editParams) error
	Unsend(ctx context.Context, p unsendParams) error
	DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error)
	// SetViewing mirrors real foreground use: presence/typing only while the
	// user has this chat open.
	SetViewing(ctx context.Context, threadID string, viewing bool) error
	// FetchHistory loads one page of older messages for one thread (the user
	// scrolled to the top). The messages arrive as history events; the result
	// says how many came and whether the provider has more before them.
	FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error)
	// Logout removes our device/session on the provider (disconnect in UI).
	Logout(ctx context.Context) error
	Stop()
}

type SendResult struct {
	ExternalID string    `json:"external_id"`
	ThreadID   string    `json:"thread_id"`
	SentAt     time.Time `json:"sent_at"`
	// Attachment describes the file just sent, so the server can store it with the
	// message (WhatsApp never echoes our own sends).
	Attachment *Attachment `json:"attachment,omitempty"`
}

type MediaBlob struct {
	Data []byte `json:"data"`
	Mime string `json:"mime"`
	Name string `json:"name,omitempty"`
}

// ─── Param types ───────────────────────────────────────────────────────────

type loginParams struct {
	Channel string            `json:"channel"`
	Cookies map[string]string `json:"cookies"`
	// UserAgent of the webview the cookies came from, persisted with them.
	UserAgent string `json:"user_agent,omitempty"`
	// Keys (X): the account's own X Chat key pair from the server, when it has one.
	Keys *xKeys `json:"keys,omitempty"`
	// State (X): {db?: store file name} so conversation keys survive a reconnect.
	State map[string]any `json:"state,omitempty"`
}

type resumeParams struct {
	Channel   string            `json:"channel"`
	AccountID string            `json:"account_id"`
	Cookies   map[string]string `json:"cookies"`
	UserAgent string            `json:"user_agent,omitempty"`
	// Keys (X): the account's own X Chat key pair; absent = keyless.
	Keys *xKeys `json:"keys,omitempty"`
	// LinkedAt is when the account was first connected (drives the new-chat
	// quiet period and week-one budget across restarts).
	LinkedAt time.Time `json:"linked_at,omitempty"`
	// State is the connector's opaque saved state (seq ids, E2EE device id).
	State map[string]any `json:"state,omitempty"`
}

type beginEventsParams struct {
	AccountID string `json:"account_id"`
	// Backfilled is true once the one-time history pass has completed for
	// this account (persisted by the parent), so reconnects don't redo it.
	Backfilled bool `json:"backfilled"`
}

type sendParams struct {
	AccountID string `json:"account_id"`
	ThreadID  string `json:"thread_id"`
	Text      string `json:"text"`
	ReplyToID string `json:"reply_to_id,omitempty"`
	// ReplyText: the replied-to message's words; WhatsApp draws the quote on the other phone from them.
	ReplyText string `json:"reply_text,omitempty"`
	// Attachment (optional): raw bytes, base64 in JSON.
	Attachment *MediaBlob `json:"attachment,omitempty"`
	// Queued marks sends not typed by the user just now.
	Queued bool `json:"queued,omitempty"`
	// ClientID is our idempotency key; echoed back as external id where the
	// provider allows choosing one.
	ClientID string `json:"client_id,omitempty"`
	// NewChat comes from the server, which knows the thread's history (this
	// process only knows what it saw since it started). nil: decide locally.
	NewChat *bool `json:"new_chat,omitempty"`
	// ToPerson: a first message, ThreadID is the person it goes to and there may be no chat with them
	// yet. Instagram only: the message then goes to the person, which makes the chat.
	ToPerson bool `json:"to_person,omitempty"`
	// MentionLabels: what each "@token" in Text reads as, from the server. A token that can't be
	// mentioned goes out as "@" + its label instead of digits (mentions.go outgoingMentions).
	MentionLabels map[string]string `json:"mention_labels,omitempty"`
	// Mentions: who is mentioned where in Text on Instagram and Messenger, from the server (the text
	// itself stays as typed). WhatsApp doesn't read them: its mentions are "@token" in the text.
	Mentions []mentionRange `json:"mentions,omitempty"`
}

// newChat prefers the server's answer.
func (p sendParams) newChat(local func(string) bool) bool {
	if p.NewChat != nil {
		return *p.NewChat
	}
	return local(p.ThreadID)
}

type markReadParams struct {
	AccountID   string   `json:"account_id"`
	ThreadID    string   `json:"thread_id"`
	ExternalIDs []string `json:"external_ids,omitempty"`
	UpTo        string   `json:"up_to,omitempty"` // RFC3339; mark everything up to here
	lastMessage
}

// lastMessage names the chat's last message, for a change to the whole chat on WhatsApp (which
// wants it named): its id and when it was sent, both empty when the chat has none.
type lastMessage struct {
	LastExternalID string `json:"last_external_id,omitempty"`
	LastAtMs       int64  `json:"last_at_ms,omitempty"`
}

type markUnreadParams struct {
	AccountID string `json:"account_id"`
	ThreadID  string `json:"thread_id"`
	lastMessage
}

// UnreadMarker is a connector that can show a chat as unread on the user's own app: WhatsApp (as
// mautrix-whatsapp's HandleMarkedUnread does) and LinkedIn (linkedin.com's "Mark as unread").
// Not Instagram or Messenger: the library has a task for read and none for unread.
type UnreadMarker interface {
	MarkUnread(ctx context.Context, p markUnreadParams) error
}

var errUnreadUnsupported = &providerRefusal{reason: "unread_unsupported", err: errors.New("this channel can't mark a chat unread on the phone")}

type muteParams struct {
	AccountID string `json:"account_id"`
	ThreadID  string `json:"thread_id"`
	Muted     bool   `json:"muted"`
	EndMs     int64  `json:"end_ms,omitempty"` // ms; 0 with muted = forever
}

// Muter is a connector that can mute a chat on the user's own app: WhatsApp and Instagram (as
// mautrix-whatsapp and mautrix-meta's igconnector do). Not Messenger: nothing in production sends
// its MuteThreadTask (CHATS_PLAN §8).
type Muter interface {
	SetMute(ctx context.Context, p muteParams) error
}

var errMuteUnsupported = &providerRefusal{reason: "mute_unsupported", err: errors.New("this channel can't mute on the phone")}

type reactParams struct {
	AccountID  string `json:"account_id"`
	ThreadID   string `json:"thread_id"`
	ExternalID string `json:"external_id"`
	Emoji      string `json:"emoji"` // "" removes
}

type editParams struct {
	AccountID  string `json:"account_id"`
	ThreadID   string `json:"thread_id"`
	ExternalID string `json:"external_id"`
	Text       string `json:"text"`
	// MentionLabels: as on sendParams.
	MentionLabels map[string]string `json:"mention_labels,omitempty"`
	// Mentions (LinkedIn): the people tagged in the new text, by place, as on sendParams.
	Mentions []mentionRange `json:"mentions,omitempty"`
}

type unsendParams struct {
	AccountID  string `json:"account_id"`
	ThreadID   string `json:"thread_id"`
	ExternalID string `json:"external_id"`
}

// ForMeDeleter is a connector that can delete a message from the user's own copy of a chat only,
// sent or received, the other side keeping theirs: X, as X's "Delete for you" does (delete_for_me).
type ForMeDeleter interface {
	DeleteForMe(ctx context.Context, p unsendParams) error
}

var errDeleteUnsupported = &providerRefusal{reason: "delete_unsupported", err: errors.New("this channel can't delete a message for you only")}

type viewingParams struct {
	AccountID string `json:"account_id"`
	ThreadID  string `json:"thread_id"`
	Viewing   bool   `json:"viewing"`
}

type historyParams struct {
	AccountID    string `json:"account_id"`
	ThreadID     string `json:"thread_id"`
	BeforeID     string `json:"before_id,omitempty"`
	BeforeUnixMs int64  `json:"before_ms,omitempty"`
	Count        int    `json:"count,omitempty"`
	// Cursor is the provider's page cursor from the previous page (Instagram),
	// so the next page continues exactly where the last one ended.
	Cursor string `json:"cursor,omitempty"`
}

// HistoryResult: Count messages emitted; HasMore false means the provider has
// nothing older (the start of the conversation, or all it will share);
// Requested means the answer comes later (WhatsApp asks the phone).
type HistoryResult struct {
	Count     int    `json:"count"`
	HasMore   bool   `json:"has_more"`
	Cursor    string `json:"cursor,omitempty"`
	Requested bool   `json:"requested,omitempty"`
}

type mediaParams struct {
	AccountID string `json:"account_id"`
	MediaRef  string `json:"media_ref"`
}

// LoginResult is what `login` / `resume` / a finished WhatsApp link return.
// Only `success` stores a new account; every other status means "reopen the
// webview and let the user finish what the provider wants".
type LoginResult struct {
	Status      string            `json:"status"`
	Channel     string            `json:"channel,omitempty"`
	AccountID   string            `json:"account_id,omitempty"`
	Username    string            `json:"username,omitempty"`
	DisplayName string            `json:"display_name,omitempty"`
	AvatarURL   string            `json:"avatar_url,omitempty"`
	Phone       string            `json:"phone,omitempty"`
	Cookies     map[string]string `json:"cookies,omitempty"`
	State       map[string]any    `json:"state,omitempty"`
	Detail      string            `json:"detail,omitempty"`
}

func NewBridge(dataDir string) *Bridge {
	lvl := zerolog.InfoLevel
	if os.Getenv("CHATBRIDGE_DEBUG") != "" {
		lvl = zerolog.DebugLevel
	}
	logger := zerolog.New(os.Stderr).Level(lvl).With().Timestamp().Str("component", "chat-bridge").Logger()
	b := &Bridge{logger: logger, dataDir: dataDir, proxy: os.Getenv("CHATBRIDGE_PROXY")}
	if b.proxy != "" {
		// A bad address must stop the process: connecting directly instead would move the account.
		if err := useEgressProxy(b.proxy); err != nil {
			fatal("CHATBRIDGE_PROXY: %v", err)
		}
	}
	return b
}

// useEgressProxy routes the process's own HTTP (media, photos, version checks, anything on
// the default client) through the account's address.
func useEgressProxy(addr string) error {
	u, err := url.Parse(addr)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https" && u.Scheme != "socks5") {
		return fmt.Errorf("not a proxy address")
	}
	if t, ok := http.DefaultTransport.(*http.Transport); ok {
		t.Proxy = http.ProxyURL(u)
	}
	mt := http.DefaultTransport.(*http.Transport).Clone()
	mt.Proxy = http.ProxyURL(u)
	mediaHTTP.Transport = mt
	return nil
}

// httpSettings: Meta web and socket traffic, through the account's address when it has one.
func (b *Bridge) httpSettings() exhttp.ClientSettings {
	s := exhttp.SensibleClientSettings
	if b.proxy != "" {
		ps, err := s.WithProxy(b.proxy)
		if err != nil {
			fatal("CHATBRIDGE_PROXY: %v", err)
		}
		s = ps
	}
	return s
}

// pinProxy keeps a Meta client on the account's address, including across reconnects
// (the library asks for a "new" proxy then; it gets the same one).
func (b *Bridge) pinProxy(h *httpclient.HTTPClient) {
	if b.proxy == "" || h == nil {
		return
	}
	if err := h.SetProxy(b.proxy); err != nil {
		fatal("CHATBRIDGE_PROXY: %v", err)
	}
	h.GetNewProxy = func(string) (string, error) { return b.proxy, nil }
}

// pinWAProxy puts a whatsmeow client (WhatsApp, Messenger's encrypted channel) on the address.
func (b *Bridge) pinWAProxy(cli *whatsmeow.Client) {
	if b.proxy == "" || cli == nil {
		return
	}
	if err := cli.SetProxyAddress(b.proxy); err != nil {
		fatal("CHATBRIDGE_PROXY: %v", err)
	}
}

func (b *Bridge) SetNotifier(fn func(method string, params any)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.notifier = fn
}

func (b *Bridge) notify(method string, params any) {
	b.mu.Lock()
	fn := b.notifier
	b.mu.Unlock()
	if fn != nil {
		fn(method, params)
	}
}

// emit sends one normalized event for the current account.
// emit sends one normalized event for the current account. A message sent
// well before this session started is history (backfill, socket catch-up,
// offline replay): stored, but never notified or auto-read.
func (b *Bridge) emit(channel, accountID, typ string, payload any) {
	if m, ok := payload.(Message); ok && !m.History {
		b.mu.Lock()
		started := b.startedAt
		b.mu.Unlock()
		if started.IsZero() || m.SentAt.Before(started.Add(-10*time.Minute)) {
			m.History = true
			payload = m
		}
	}
	b.notify("event", map[string]any{
		"type":       typ,
		"account_id": accountID,
		"channel":    channel,
		"payload":    payload,
	})
}

func (b *Bridge) emitStatus(channel, accountID string, st AccountStatus) {
	// A security check, logout or restriction stops all outbound until the
	// user reconnects (or the restriction ends): no retries into a wall.
	if st.State == StateNeedsUser || st.State == StateRestricted {
		b.mu.Lock()
		c := b.conn
		b.mu.Unlock()
		if g, ok := c.(interface{ guards() *Safeguards }); ok {
			switch {
			case st.Until != nil:
				g.guards().Restrict(*st.Until)
			case st.State == StateNeedsUser:
				// This session is over: the parent stops it and asks the person to reconnect.
				g.guards().Hold(time.Minute)
			default:
				// Restricted, with no end named: a send is looked at again each hour.
				g.guards().Hold(time.Hour)
			}
		}
	}
	b.emit(channel, accountID, EvAccountStatus, st)
}

func (b *Bridge) install(c Connector) {
	b.mu.Lock()
	old := b.conn
	b.conn = c
	b.started = false
	b.mu.Unlock()
	if old != nil && old != c {
		old.Stop()
	}
}

func (b *Bridge) current(accountID string) (Connector, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.conn == nil || (accountID != "" && b.conn.AccountID() != accountID) {
		return nil, errors.New("account not logged in")
	}
	return b.conn, nil
}

// ─── RPC entry points ──────────────────────────────────────────────────────

func (b *Bridge) Login(ctx context.Context, p loginParams) (any, *rpcErr) {
	switch p.Channel {
	case "instagram":
		return b.loginInstagram(ctx, p)
	case "messenger":
		return b.loginMessenger(ctx, p)
	case "linkedin":
		return b.loginLinkedIn(ctx, p)
	case "x":
		return b.loginX(ctx, p)
	default:
		return nil, invalidParams(errors.New("login is for instagram, messenger, linkedin or x; WhatsApp uses wa_link"))
	}
}

func (b *Bridge) Resume(ctx context.Context, p resumeParams) (any, *rpcErr) {
	if p.AccountID == "" {
		return nil, invalidParams(errors.New("account_id required"))
	}
	var res any
	var rerr *rpcErr
	switch p.Channel {
	case "instagram":
		res, rerr = b.resumeInstagram(ctx, p)
	case "messenger":
		res, rerr = b.resumeMessenger(ctx, p)
	case "whatsapp":
		res, rerr = b.resumeWhatsApp(ctx, p)
	case "linkedin":
		res, rerr = b.resumeLinkedIn(ctx, p)
	case "x":
		res, rerr = b.resumeX(ctx, p)
	default:
		return nil, invalidParams(errors.New("unknown channel " + p.Channel))
	}
	// Pauses, locks and the phone clock survive restarts: restore what the parent kept,
	// and hand it every change (sync_progress state, saved in the account's cursor).
	if c, err := b.current(p.AccountID); rerr == nil && err == nil {
		if g, ok := c.(interface{ Guards() *Safeguards }); ok {
			sg, _ := p.State["sg"].(map[string]any)
			g.Guards().Restore(sg)
			ch, acct := p.Channel, p.AccountID
			g.Guards().SetPersist(func(m map[string]any) {
				b.emit(ch, acct, EvSyncProgress, map[string]any{"state": map[string]any{"sg": m}})
			})
		}
		if ph, ok := c.(interface{ RestorePhoneSeen(int64) }); ok {
			if f, ok := p.State["phone_last_seen"].(float64); ok {
				ph.RestorePhoneSeen(int64(f))
			}
		}
	}
	return res, rerr
}

func (b *Bridge) BeginEvents(ctx context.Context, p beginEventsParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	b.mu.Lock()
	if b.started {
		b.mu.Unlock()
		return map[string]any{"status": "already_running"}, nil
	}
	b.started = true
	b.startedAt = time.Now()
	b.mu.Unlock()
	if bf, ok := c.(interface{ SetBackfilled(bool) }); ok {
		bf.SetBackfilled(p.Backfilled)
	}
	if err := c.Start(context.Background()); err != nil {
		b.mu.Lock()
		b.started = false
		b.mu.Unlock()
		return nil, internalError(err)
	}
	return map[string]any{"status": "started"}, nil
}

func (b *Bridge) SendMessage(ctx context.Context, p sendParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		// Nothing reached the provider: a definite, retryable "not sent".
		return nil, sendError(&notSent{reason: "not_connected", err: err})
	}
	if p.ThreadID == "" || (p.Text == "" && p.Attachment == nil) {
		return nil, invalidParams(errors.New("thread_id and text or attachment required"))
	}
	res, err := c.Send(ctx, p)
	if err != nil {
		return nil, sendError(err)
	}
	return res, nil
}

// sendError turns safeguard refusals into structured RPC errors the parent
// can queue on (code -32010, data.retry_after_ms) instead of failing.
func sendError(err error) *rpcErr {
	if wait, ok := RetryAfter(err); ok {
		return &rpcErr{Code: -32010, Message: err.Error(), Data: map[string]any{
			"reason":         errors.Unwrap(err).Error(),
			"retry_after_ms": wait.Milliseconds(),
		}}
	}
	var pe *providerRefusal
	if errors.As(err, &pe) {
		return &rpcErr{Code: -32011, Message: err.Error(), Data: map[string]any{
			"reason": pe.reason, "retryable": false,
		}}
	}
	var ns *notSent
	if errors.As(err, &ns) {
		return &rpcErr{Code: -32012, Message: err.Error(), Data: map[string]any{
			"reason": ns.reason, "retryable": true,
		}}
	}
	// Anything else may have reached the provider: the parent records it unknown.
	return internalError(err)
}

// providerRefusal is a send the provider refused for policy reasons
// (WhatsApp 463/475, Meta "can't message this person"). Never retried.
type providerRefusal struct {
	reason string
	err    error
}

func (e *providerRefusal) Error() string { return e.reason + ": " + e.err.Error() }
func (e *providerRefusal) Unwrap() error { return e.err }

// notSent is a send that provably never left this process (offline socket, failed upload,
// a pre-send lookup that failed). Safe to retry by hand; reason is a code the app explains.
type notSent struct {
	reason string
	err    error
}

func (e *notSent) Error() string { return e.reason + ": " + e.err.Error() }
func (e *notSent) Unwrap() error { return e.err }

func (b *Bridge) call(accountID string, fn func(Connector) error) (any, *rpcErr) {
	c, err := b.current(accountID)
	if err != nil {
		return nil, internalError(err)
	}
	if err := fn(c); err != nil {
		return nil, sendError(err)
	}
	return map[string]any{"ok": true}, nil
}

// ExitIP reports the address this process's traffic actually leaves from (through the
// account's proxy when it has one), so the parent can log it and see any change.
func (b *Bridge) ExitIP(ctx context.Context) map[string]any {
	ctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://www.cloudflare.com/cdn-cgi/trace", nil)
	if err != nil {
		return map[string]any{"ip": ""}
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return map[string]any{"ip": "", "error": err.Error()}
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	for _, line := range strings.Split(string(body), "\n") {
		if ip, ok := strings.CutPrefix(line, "ip="); ok {
			return map[string]any{"ip": strings.TrimSpace(ip)}
		}
	}
	return map[string]any{"ip": ""}
}

// Receipts, reactions, edits and unsends go through the account's safeguards too
// (every provider call is limited, not just sends). A limit answers -32010 with
// a retry time, and the parent keeps the intent for later.
func (b *Bridge) guarded(accountID string, check func(*Safeguards) error, fn func(Connector) error) (any, *rpcErr) {
	if c, err := b.current(accountID); err == nil {
		if g, ok := c.(interface{ Guards() *Safeguards }); ok {
			if err := check(g.Guards()); err != nil {
				return nil, sendError(err)
			}
		}
	}
	return b.call(accountID, fn)
}

func readCheck(s *Safeguards) error {
	if ok, wait := s.CheckRead(); !ok {
		return &limitError{ErrRateLimited, wait}
	}
	return nil
}

func actionCheck(s *Safeguards) error { return s.CheckAction() }

func (b *Bridge) MarkRead(ctx context.Context, p markReadParams) (any, *rpcErr) {
	return b.guarded(p.AccountID, readCheck, func(c Connector) error { return c.MarkRead(ctx, p) })
}

func (b *Bridge) React(ctx context.Context, p reactParams) (any, *rpcErr) {
	return b.guarded(p.AccountID, actionCheck, func(c Connector) error { return c.React(ctx, p) })
}

// SetMute counts as an action (same pauses and budget as reactions and edits), and the connector
// takes it from the budget itself, once it knows the write can go out. A WhatsApp mute waiting for
// the account's settings is asked again on every pass (bridge.ts applyMutes): counted here, each
// ask used an action up, and a long wait held the account's reactions and edits back.
func (b *Bridge) SetMute(ctx context.Context, p muteParams) (any, *rpcErr) {
	return b.call(p.AccountID, func(c Connector) error {
		m, ok := c.(Muter)
		if !ok {
			return errMuteUnsupported
		}
		return m.SetMute(ctx, p)
	})
}

// MarkUnread counts as an action too, in the connector as a mute does.
func (b *Bridge) MarkUnread(ctx context.Context, p markUnreadParams) (any, *rpcErr) {
	return b.call(p.AccountID, func(c Connector) error {
		m, ok := c.(UnreadMarker)
		if !ok {
			return errUnreadUnsupported
		}
		return m.MarkUnread(ctx, p)
	})
}

func (b *Bridge) Edit(ctx context.Context, p editParams) (any, *rpcErr) {
	return b.guarded(p.AccountID, actionCheck, func(c Connector) error { return c.Edit(ctx, p) })
}

func (b *Bridge) Unsend(ctx context.Context, p unsendParams) (any, *rpcErr) {
	return b.guarded(p.AccountID, actionCheck, func(c Connector) error { return c.Unsend(ctx, p) })
}

// DeleteForMe counts as an action too, taken by the connector once the call can go out (as a mute).
func (b *Bridge) DeleteForMe(ctx context.Context, p unsendParams) (any, *rpcErr) {
	return b.call(p.AccountID, func(c Connector) error {
		d, ok := c.(ForMeDeleter)
		if !ok {
			return errDeleteUnsupported
		}
		return d.DeleteForMe(ctx, p)
	})
}

func (b *Bridge) SetViewing(ctx context.Context, p viewingParams) (any, *rpcErr) {
	return b.call(p.AccountID, func(c Connector) error { return c.SetViewing(ctx, p.ThreadID, p.Viewing) })
}

func (b *Bridge) FetchHistory(ctx context.Context, p historyParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	res, err := c.FetchHistory(ctx, p)
	if err != nil {
		return nil, sendError(err)
	}
	return res, nil
}

func (b *Bridge) DownloadMedia(ctx context.Context, p mediaParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	blob, err := c.DownloadMedia(ctx, p.MediaRef)
	if err != nil {
		return nil, internalError(err)
	}
	return blob, nil
}

type avatarParams struct {
	AccountID string `json:"account_id"`
	Handle    string `json:"handle"`
	URL       string `json:"url,omitempty"` // a picture link kept from an earlier session (LinkedIn)
}

type groupInfoParams struct {
	AccountID string `json:"account_id"`
	ThreadID  string `json:"thread_id"`
}

// GroupInfo returns a group's name from the provider, or left:true when the
// account is no longer in it; {none:true} where the channel can't say.
func (b *Bridge) GroupInfo(ctx context.Context, p groupInfoParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	g, ok := c.(interface {
		GroupInfo(context.Context, string) (string, bool, error)
	})
	if !ok {
		return map[string]any{"none": true}, nil
	}
	name, left, err := g.GroupInfo(ctx, p.ThreadID)
	if err != nil {
		return nil, internalError(err)
	}
	return map[string]any{"name": name, "left": left}, nil
}

type resolveHandlesParams struct {
	AccountID string   `json:"account_id"`
	Tokens    []string `json:"tokens"`
}

// ResolveHandles says who "@tokens" in stored text are (WhatsApp: LID or phone digits), from local
// data only. Unknown tokens are left out; channels without such tokens answer an empty list.
func (b *Bridge) ResolveHandles(ctx context.Context, p resolveHandlesParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	r, ok := c.(interface {
		ResolveHandles(context.Context, []string) []Mention
	})
	if !ok {
		return Handles{Handles: []Mention{}}, nil
	}
	return Handles{Handles: r.ResolveHandles(ctx, p.Tokens)}, nil
}

// GroupMembers lists a group's members as Mentions, for the "@" picker (WhatsApp, Instagram and
// Messenger groups): {members, left}, left:true when the account is no longer in the group.
// {none:true} where the channel has no such list, or the chat isn't a group (a nil answer).
func (b *Bridge) GroupMembers(ctx context.Context, p groupInfoParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	g, ok := c.(interface {
		GroupMembers(context.Context, string) (*GroupMembers, error)
	})
	if !ok {
		return map[string]any{"none": true}, nil
	}
	res, err := g.GroupMembers(ctx, p.ThreadID)
	if err != nil {
		return nil, internalError(err)
	}
	if res == nil {
		return map[string]any{"none": true}, nil
	}
	return res, nil
}

type listChatsParams struct {
	AccountID string `json:"account_id"`
	Cursor    string `json:"cursor,omitempty"`
}

// ListChats returns one page of the chat list (Instagram INBOX), or {none:true}
// where the channel can't page it across restarts (Messenger's list is in-process).
func (b *Bridge) ListChats(ctx context.Context, p listChatsParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	l, ok := c.(interface {
		ListChats(context.Context, string) (*ChatPage, error)
	})
	if !ok {
		return map[string]any{"none": true}, nil
	}
	page, err := l.ListChats(ctx, p.Cursor)
	if err != nil {
		return nil, sendError(err)
	}
	return page, nil
}

// FetchLatest brings in a chat's newest page with its details, or {none:true}.
func (b *Bridge) FetchLatest(ctx context.Context, p historyParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	l, ok := c.(interface {
		FetchLatest(context.Context, string) (*HistoryResult, error)
	})
	if !ok {
		return map[string]any{"none": true}, nil
	}
	res, err := l.FetchLatest(ctx, p.ThreadID)
	if err != nil {
		return nil, sendError(err)
	}
	return res, nil
}

// Avatar returns a person's profile picture from the provider, or {none:true}.
func (b *Bridge) Avatar(ctx context.Context, p avatarParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	var blob *MediaBlob
	if a, ok := c.(interface {
		AvatarFrom(context.Context, string, string) (*MediaBlob, error)
	}); ok {
		blob, err = a.AvatarFrom(ctx, p.Handle, p.URL)
	} else if a, ok := c.(interface {
		Avatar(context.Context, string) (*MediaBlob, error)
	}); ok {
		blob, err = a.Avatar(ctx, p.Handle)
	} else {
		return map[string]any{"none": true}, nil
	}
	if err != nil {
		return nil, internalError(err)
	}
	if blob == nil {
		return map[string]any{"none": true}, nil
	}
	return blob, nil
}

// ExportStore returns a consistent copy of the account's session store (WhatsApp
// keys, the encrypted Messenger device) for the server to seal; {none:true} when
// the channel keeps no store (Instagram: cookies only).
func (b *Bridge) ExportStore(ctx context.Context, accountID string) (any, *rpcErr) {
	c, err := b.current(accountID)
	if err != nil {
		return nil, internalError(err)
	}
	e, ok := c.(interface {
		ExportStore(context.Context) ([]byte, string, error)
	})
	if !ok {
		return map[string]any{"none": true}, nil
	}
	data, name, err := e.ExportStore(ctx)
	if err != nil {
		return nil, internalError(err)
	}
	if data == nil {
		return map[string]any{"none": true}, nil
	}
	return map[string]any{"name": name, "data": data}, nil
}

func (b *Bridge) Logout(ctx context.Context, accountID string) (any, *rpcErr) {
	c, err := b.current(accountID)
	if err != nil {
		return nil, internalError(err)
	}
	lerr := c.Logout(ctx)
	b.install(nil)
	if lerr != nil {
		return nil, internalError(lerr)
	}
	return map[string]any{"ok": true}, nil
}

func (b *Bridge) Shutdown() {
	b.mu.Lock()
	c := b.conn
	b.conn = nil
	link := b.pendingWA
	b.pendingWA = nil
	px := b.pendingX
	b.pendingX = nil
	b.mu.Unlock()
	// An X Chat passcode check in flight is let finish: cut off between its second and third
	// phase it burns a guess even when the pin was right.
	for _, x := range []*xConn{px, asXConn(c)} {
		if x != nil {
			x.stopping.Store(true)
			x.waitIdle(xShutdownWait)
			x.Stop()
		}
	}
	if c != nil {
		c.Stop()
	}
	if link != nil {
		link.cancel()
	}
}

func asXConn(c Connector) *xConn {
	x, _ := c.(*xConn)
	return x
}
