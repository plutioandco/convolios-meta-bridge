package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"github.com/skip2/go-qrcode"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waCompanionReg"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waHistorySync"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"go.mau.fi/whatsmeow/socket"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	watypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
	_ "modernc.org/sqlite" // pure Go: cross-compiles for the Linux servers
)

// WhatsApp personal accounts as a linked device (whatsmeow). Runs on the
// user's Mac, named "Convolios" in their Linked devices list. Behaves like a
// backgrounded WhatsApp Web tab: presence unavailable, receipts only for real
// reads, history ~3 months (older on demand from the phone).

func init() {
	// Package globals: set once, before any pairing. Only the name and
	// platform change; every other DeviceProps / payload field stays at the
	// library default (tulir: changing them too much gets 401 at pairing).
	store.DeviceProps.Os = proto.String("Convolios")
	store.DeviceProps.PlatformType = waCompanionReg.DeviceProps_DESKTOP.Enum()
	store.DeviceProps.RequireFullSync = proto.Bool(false)
}

var waVersionOnce sync.Once

// refreshWAVersion fetches the live WhatsApp Web version once per process, so
// a desktop build that's a few weeks old doesn't get "client outdated" (405).
func refreshWAVersion(ctx context.Context) {
	waVersionOnce.Do(func() {
		c, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if v, err := whatsmeow.GetLatestVersion(c, http.DefaultClient); err == nil && v != nil {
			store.SetWAVersion(*v)
		} else if err != nil {
			logf("whatsapp: latest version lookup failed (using bundled): %v", err)
		}
	})
}

// ─── Linking ────────────────────────────────────────────────────────────────

type waLinkParams struct {
	Mode  string `json:"mode"`  // qr | phone
	Phone string `json:"phone"` // digits, international format, for mode=phone
	// Proxy (optional): socks5:// or http:// for this account's connection.
	Proxy string `json:"proxy,omitempty"`
	// Server: the session is handed to another process. Don't connect as the
	// paired device here (the phone's history would be delivered, and acked,
	// to this short-lived process); announce "linked" once the pairing is stored.
	Server bool `json:"server,omitempty"`
}

type waLinkState struct {
	cli       *whatsmeow.Client
	container *sqlstore.Container
	dbFile    string
	cancel    context.CancelFunc
	done      atomic.Bool
}

func waStorePath(dataDir, file string) string { return filepath.Join(dataDir, file) }

// waLogger sends whatsmeow's own warnings to our stderr log (debug with
// CHATBRIDGE_DEBUG=1), so connection problems are diagnosable in the field.
func (b *Bridge) waLogger(module string) waLog.Logger {
	lvl := zerolog.WarnLevel
	if os.Getenv("CHATBRIDGE_DEBUG") != "" {
		lvl = zerolog.DebugLevel
	}
	return waLog.Zerolog(b.logger.Level(lvl).With().Str("wa", module).Logger())
}

func openWAStore(ctx context.Context, path string) (*sqlstore.Container, error) {
	return openSessionStore(ctx, path)
}

// errAppStateResyncing: WhatsApp settings aren't verified yet; a mute or a chat's read mark waits.
var errAppStateResyncing = errors.New("app_state_resyncing")

// isIntegrityError: app state that failed verification (whatsmeow dispatches AppStateSyncError for
// these, which starts the next recovery step); anything else (network, timeout) is not.
func isIntegrityError(err error) bool {
	return errors.Is(err, appstate.ErrMismatchingLTHash) || errors.Is(err, appstate.ErrMismatchingContentMAC) ||
		errors.Is(err, appstate.ErrMismatchingIndexMAC) || errors.Is(err, appstate.ErrMismatchingPatchMAC)
}

// storeDBs keeps each session store's database, for the reads whatsmeow has no method for
// (every chat's mute at once).
var storeDBs sync.Map // *sqlstore.Container → *sql.DB

// storeDB: this account's session store database (openSessionStore), or nil when it has none.
func (c *waConn) storeDB() *sql.DB {
	if db, ok := storeDBs.Load(c.container); ok {
		return db.(*sql.DB)
	}
	return nil
}

// openSessionStore opens a whatsmeow SQLite store on a single connection.
// Several connections writing at once give "database is locked", which makes
// decrypting fail (and lost the first sync right after linking).
func openSessionStore(ctx context.Context, path string) (*sqlstore.Container, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=foreign_keys(1)&_pragma=journal_mode(WAL)&_pragma=busy_timeout(10000)&_txlock=immediate")
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	container := sqlstore.NewWithDB(db, "sqlite3", waLog.Noop)
	if err := container.Upgrade(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	storeDBs.Store(container, db)
	_ = os.Chmod(path, 0o600)
	return container, nil
}

// exportSQLite returns a consistent copy of a live SQLite store (VACUUM INTO),
// for the server to seal and keep while no machine holds the account.
func exportSQLite(ctx context.Context, path string) ([]byte, error) {
	db, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(10000)")
	if err != nil {
		return nil, err
	}
	defer db.Close()
	tmp := path + ".export"
	_ = os.Remove(tmp)
	if _, err := db.ExecContext(ctx, "VACUUM INTO ?", tmp); err != nil {
		return nil, err
	}
	defer os.Remove(tmp)
	return os.ReadFile(tmp)
}

// WALink starts linking a new WhatsApp account. Codes arrive as `link_code`
// events: {kind:"qr", code, expires_in_s} rotating, or {kind:"pair_code",
// code}; then {kind:"linked", account_id, phone, push_name, state} on success,
// or {kind:"expired"|"error"|"passkey_required"}.
func (b *Bridge) WALink(ctx context.Context, p waLinkParams) (any, *rpcErr) {
	b.mu.Lock()
	if b.pendingWA != nil && !b.pendingWA.done.Load() {
		b.mu.Unlock()
		return nil, internalError(errors.New("a WhatsApp link is already in progress"))
	}
	b.mu.Unlock()
	refreshWAVersion(ctx)

	var rnd [6]byte
	_, _ = rand.Read(rnd[:])
	dbFile := "whatsapp-" + hex.EncodeToString(rnd[:]) + ".db"
	container, err := openWAStore(ctx, waStorePath(b.dataDir, dbFile))
	if err != nil {
		return nil, internalError(err)
	}
	dev := container.NewDevice()
	cli := whatsmeow.NewClient(dev, b.waLogger("link"))
	b.pinWAProxy(cli)
	cli.EnableAutoReconnect = false
	cli.DisableLoginAutoReconnect = p.Server
	if p.Proxy != "" {
		if err := cli.SetProxyAddress(p.Proxy); err != nil {
			return nil, invalidParams(err)
		}
	}
	linkCtx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	st := &waLinkState{cli: cli, container: container, dbFile: dbFile, cancel: cancel}
	b.mu.Lock()
	b.pendingWA = st
	b.mu.Unlock()

	emit := func(payload map[string]any) { b.emit("whatsapp", "", EvLinkCode, payload) }

	cli.AddEventHandler(func(raw any) {
		switch evt := raw.(type) {
		case *events.PairSuccess:
			logf("whatsapp: paired (platform %s)", evt.Platform)
		case *events.ManualLoginReconnect:
			// Server mode: pairing is stored; hand over without connecting.
			if !p.Server || cli.Store.ID == nil || st.done.Swap(true) {
				return
			}
			go func() {
				st.cancel()
				account := cli.Store.ID.ToNonAD()
				b.install(newWAConn(b, cli, container, dbFile, time.Now()))
				b.mu.Lock()
				b.pendingWA = nil
				b.mu.Unlock()
				emit(map[string]any{
					"kind": "linked", "account_id": account.User, "phone": "+" + account.User,
					"push_name": cli.Store.PushName, "state": map[string]any{"db": dbFile},
				})
			}()
		case *events.PairError:
			emit(map[string]any{"kind": "error", "detail": evt.Error.Error()})
		case *events.PairPasskeyRequest:
			emit(map[string]any{"kind": "passkey_required",
				"detail": "This WhatsApp account needs a passkey to link. Open web.whatsapp.com in your browser to finish, or link another way."})
		case *events.Connected:
			if cli.Store.ID == nil || st.done.Swap(true) {
				return
			}
			// Never touch the client's handlers from inside a handler: whatsmeow
			// holds its handler lock while dispatching, so AddEventHandler here
			// deadlocks every later event (the phone's history never arrives).
			go func() {
				st.cancel()
				account := cli.Store.ID.ToNonAD()
				c := newWAConn(b, cli, container, dbFile, time.Now())
				b.install(c)
				b.mu.Lock()
				b.pendingWA = nil
				b.mu.Unlock()
				// Announce only once the account can take begin_events.
				emit(map[string]any{
					"kind": "linked", "account_id": account.User, "phone": "+" + account.User,
					"push_name": cli.Store.PushName, "lid": cli.Store.LID.User,
					"state": map[string]any{"db": dbFile},
				})
			}()
		}
	})

	switch p.Mode {
	case "phone":
		if err := cli.Connect(); err != nil {
			cancel()
			return nil, internalError(err)
		}
		code, err := cli.PairPhone(linkCtx, p.Phone, true, whatsmeow.PairClientChrome, "Chrome (macOS)")
		if err != nil {
			cancel()
			if errors.Is(err, whatsmeow.ErrIQRateOverLimit) {
				return nil, internalError(errors.New("WhatsApp is rate-limiting link attempts; try again later"))
			}
			return nil, internalError(err)
		}
		emit(map[string]any{"kind": "pair_code", "code": code})
	default:
		qrChan, err := cli.GetQRChannel(linkCtx)
		if err != nil {
			cancel()
			return nil, internalError(err)
		}
		if err := cli.Connect(); err != nil {
			cancel()
			return nil, internalError(err)
		}
		go func() {
			for item := range qrChan {
				switch item.Event {
				case "code":
					png, _ := qrcode.Encode(item.Code, qrcode.Medium, 512)
					emit(map[string]any{"kind": "qr", "code": item.Code, "expires_in_s": int(item.Timeout.Seconds()),
						"qr_png": "data:image/png;base64," + base64.StdEncoding.EncodeToString(png)})
				case "success":
				case "timeout":
					// This round of codes is used up: free the slot so "New code" can start another.
					st.done.Store(true)
					st.cancel()
					cli.Disconnect()
					b.mu.Lock()
					if b.pendingWA == st {
						b.pendingWA = nil
					}
					b.mu.Unlock()
					emit(map[string]any{"kind": "expired"})
				default:
					if item.Error != nil {
						emit(map[string]any{"kind": "error", "detail": item.Error.Error()})
					}
				}
			}
		}()
	}
	go func() {
		<-linkCtx.Done()
		if !st.done.Load() {
			cli.Disconnect()
		}
	}()
	return map[string]any{"status": "linking", "mode": p.Mode}, nil
}

func (b *Bridge) WACancelLink() (any, *rpcErr) {
	b.mu.Lock()
	st := b.pendingWA
	b.pendingWA = nil
	b.mu.Unlock()
	if st != nil && !st.done.Load() {
		st.cancel()
		st.cli.Disconnect()
	}
	return map[string]any{"ok": true}, nil
}

func (b *Bridge) resumeWhatsApp(ctx context.Context, p resumeParams) (any, *rpcErr) {
	dbFile, _ := p.State["db"].(string)
	if dbFile == "" || strings.ContainsAny(dbFile, "/\\") {
		return nil, invalidParams(errors.New("state.db required"))
	}
	refreshWAVersion(ctx)
	container, err := openWAStore(ctx, waStorePath(b.dataDir, dbFile))
	if err != nil {
		return nil, internalError(err)
	}
	devs, err := container.GetAllDevices(ctx)
	if err != nil || len(devs) == 0 || devs[0].ID == nil {
		return LoginResult{Status: "logged_out", Channel: "whatsapp"}, nil
	}
	if devs[0].ID.User != p.AccountID {
		return LoginResult{Status: "token_invalidated", Channel: "whatsapp"}, nil
	}
	linked := p.LinkedAt
	if linked.IsZero() {
		linked = time.Now().Add(-30 * 24 * time.Hour)
	}
	cli := whatsmeow.NewClient(devs[0], b.waLogger("client"))
	b.pinWAProxy(cli)
	resync, _ := p.State["resync_contacts"].(bool)
	if proxy, _ := p.State["proxy"].(string); proxy != "" {
		if err := cli.SetProxyAddress(proxy); err != nil {
			return nil, invalidParams(err)
		}
	}
	c := newWAConn(b, cli, container, dbFile, linked)
	c.resync = resync
	b.install(c)
	// The account's own name, as its contacts see it. It's often not known yet when the
	// link completes (it arrives with the first app-state sync), so every start says it.
	return map[string]any{"status": "resumed", "display_name": devs[0].PushName}, nil
}

// ─── Connector ──────────────────────────────────────────────────────────────

type waConn struct {
	b         *Bridge
	cli       *whatsmeow.Client
	container *sqlstore.Container
	dbFile    string
	accountID string
	sg        *Safeguards

	connected     atomic.Bool
	offlineReplay atomic.Bool // between OfflineSyncPreview and OfflineSyncCompleted
	phoneLastSeen atomic.Int64
	phoneSaved    atomic.Int64
	lastHistory   atomic.Int64 // unix seconds of the last history chunk (or the start)
	backfilled    atomic.Bool

	mu           sync.Mutex
	lastActivity map[string]time.Time // thread → last message time
	connectedAt  time.Time            // when the connection came up (zero while down): see callLogDirection
	viewing      string
	groupNames   map[string]string // group thread → subject
	groupAsked   map[string]bool   // group info already requested once
	// group → its member list being read now (members.go shareMemberRead)
	memberReads map[string]*memberRead
	unread      unreadMarks // the chats marked unread from here (unread.go)
	// App-state recovery, as mautrix-whatsapp does it: after a sync error, one full sync of that
	// collection; if that fails too, one recovery request to the phone per 48 h (kept in the store).
	appStateMu        sync.Mutex
	appStateFullSyncs map[appstate.WAPatchName]time.Time
	resync            bool        // once after a move: re-read contacts and group names
	namesSent         atomic.Bool // stored names re-sent once this process (emitStoredNames)

	stopOnce sync.Once
	stop     chan struct{}
}

func newWAConn(b *Bridge, cli *whatsmeow.Client, container *sqlstore.Container, dbFile string, linkedAt time.Time) *waConn {
	c := &waConn{
		b: b, cli: cli, container: container, dbFile: dbFile,
		accountID: cli.Store.ID.User, sg: NewSafeguards("whatsapp", linkedAt),
		lastActivity: map[string]time.Time{}, stop: make(chan struct{}),
		groupNames: map[string]string{}, groupAsked: map[string]bool{}, memberReads: map[string]*memberRead{},
		appStateFullSyncs: map[appstate.WAPatchName]time.Time{},
	}
	c.phoneLastSeen.Store(time.Now().Unix())
	// Client flags from mautrix-whatsapp (CHATS_PLAN §3.2.20).
	cli.EnableAutoReconnect = true
	cli.InitialAutoReconnect = true
	cli.EnableDecryptedEventBuffer = true
	cli.AutomaticMessageRerequestFromPhone = true
	cli.UseRetryMessageStore = true
	cli.EmitAppStateEventsOnFullSync = true
	cli.SetForceActiveDeliveryReceipts(false)
	var backoff Backoff
	cli.AutoReconnectHook = func(err error) bool {
		// Replace whatsmeow's linear, uncapped delay with jittered exponential.
		select {
		case <-c.stop:
			return false
		case <-time.After(backoff.Next()):
		}
		return true
	}
	cli.AddEventHandler(func(raw any) {
		if _, ok := raw.(*events.Connected); ok {
			backoff.Reset()
		}
		c.handle(raw)
	})
	return c
}

func (c *waConn) Channel() string         { return "whatsapp" }
func (c *waConn) AccountID() string       { return c.accountID }
func (c *waConn) emit(typ string, p any)  { c.b.emit("whatsapp", c.accountID, typ, p) }
func (c *waConn) status(st AccountStatus) { c.b.emitStatus("whatsapp", c.accountID, st) }

func (c *waConn) Start(ctx context.Context) error {
	go c.phoneWatchdog()
	c.lastHistory.Store(time.Now().Unix())
	go c.backfillWatch()
	if c.cli.IsConnected() {
		c.onConnected()
		return nil
	}
	return c.cli.Connect()
}

func (c *waConn) onConnected() {
	c.connected.Store(true)
	c.mu.Lock()
	c.connectedAt = time.Now()
	c.mu.Unlock()
	if c.resync {
		c.resync = false
		go c.resyncNames()
	} else if c.namesSent.CompareAndSwap(false, true) {
		// Once per start, after the session has settled: any name that reached the
		// session but not the server (see emitStoredNames).
		go func() {
			select {
			case <-c.stop:
				return
			case <-time.After(2 * time.Minute):
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			c.emitStoredNames(ctx)
			c.emitStoredMutes(ctx)
		}()
	}
	// Never appear online: a permanently "available" companion shows the
	// user as always online and silences their phone's notifications.
	if c.cli.Store.PushName != "" {
		_ = c.cli.SendPresence(context.Background(), watypes.PresenceUnavailable)
	}
	c.status(AccountStatus{State: StateConnected})
	// Our own tokens: a mention of the user arrives as "@<our LID>", which nothing else names.
	if own := c.ownHandles(); len(own) > 0 {
		c.emit(EvHandles, Handles{Handles: own})
	}
}

func (c *waConn) handle(raw any) {
	switch evt := raw.(type) {
	case *events.Connected:
		c.onConnected()
	case *events.PushNameSetting:
		_ = c.cli.SendPresence(context.Background(), watypes.PresenceUnavailable)
	case *events.Disconnected:
		c.connected.Store(false)
		c.mu.Lock()
		c.connectedAt = time.Time{}
		c.mu.Unlock()
		c.status(AccountStatus{State: StateWaiting, Reason: "disconnected"})
	case *events.KeepAliveTimeout:
		// Calls can ring unseen while the connection is stalled: callLogDirection mustn't assume it saw them.
		c.mu.Lock()
		c.connectedAt = time.Time{}
		c.mu.Unlock()
		c.status(AccountStatus{State: StateWaiting, Reason: "keepalive_timeout"})
	case *events.KeepAliveRestored:
		c.mu.Lock()
		c.connectedAt = time.Now()
		c.mu.Unlock()
		// The timeout said "waiting"; say it's back, or the parent keeps thinking it's down.
		c.status(AccountStatus{State: StateConnected})
	case *events.OfflineSyncPreview:
		c.offlineReplay.Store(true)
	case *events.OfflineSyncCompleted:
		c.offlineReplay.Store(false)
		c.emit(EvSyncProgress, map[string]any{"offline_sync": "complete", "count": evt.Count})
	case *events.Message:
		c.emitMessage(evt, c.offlineReplay.Load())
	case *events.UndecryptableMessage:
		if evt.IsUnavailable && evt.UnavailableType == events.UnavailableTypeViewOnce {
			c.emit(EvMessage, Message{
				ExternalID: c.extID(evt.Info.Sender, evt.Info.ID), ThreadID: c.threadID(evt.Info.MessageSource),
				ThreadKind: kindOf(evt.Info.MessageSource), Direction: direction(evt.Info.IsFromMe),
				Sender: c.party(evt.Info.Sender, evt.Info.SenderAlt, evt.Info.PushName), SentAt: evt.Info.Timestamp.UTC(),
				Unsupported: "whatsapp_view_once",
			})
		}
	case *events.AppStateSyncError:
		go c.recoverAppState(evt)
	case *events.AppStateSyncComplete:
		c.appStateRecovered(evt)
	case *events.HistorySync:
		c.handleHistory(evt)
	case *events.Receipt:
		c.handleReceipt(evt)
	case *events.Archive:
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID), Archived: ptrBool(evt.Action.GetArchived())})
	case *events.Pin:
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID), Pinned: ptrBool(evt.Action.GetPinned())})
	case *events.Mute:
		// Raw, with the time it was decided: a forever mute is -1, which a date would turn into 1969.
		at := evt.Timestamp
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID),
			Mute: &MuteState{Muted: evt.Action.GetMuted(), EndMs: evt.Action.GetMuteEndTimestamp(), At: &at}})
	case *events.MarkChatAsRead:
		if evt.Action.GetRead() {
			at := evt.Timestamp
			// Read on the phone: a mark made here before that is off, with nothing left to take off.
			c.forgetUnread(context.Background(), c.chatThread(evt.JID), at)
			c.emit(EvReceipt, Receipt{ThreadID: c.chatThread(evt.JID), Type: "read_self", At: at, ReadUpTo: &at})
		} else {
			c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID), Unread: ptrBool(true)})
		}
	case *events.DeleteChat:
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID), Deleted: true, UpTo: upTo(evt.Action.GetMessageRange().GetLastMessageTimestamp(), evt.Timestamp)})
	case *events.ClearChat:
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(evt.JID), Cleared: true, UpTo: upTo(evt.Action.GetMessageRange().GetLastMessageTimestamp(), evt.Timestamp)})
	case *events.DeleteForMe:
		// Deleted on the phone for this user only: erased here too (PRIVACY_PLAN U4).
		sender := evt.SenderJID
		if evt.IsFromMe && c.cli.Store.ID != nil {
			sender = *c.cli.Store.ID
		} else if sender.IsEmpty() {
			sender = evt.ChatJID
		}
		c.emit(EvMessageDelete, MessageDelete{ExternalID: c.extID(sender, evt.MessageID), ThreadID: c.chatThread(evt.ChatJID)})
	case *events.GroupInfo:
		if evt.Name != nil {
			c.setGroupName(evt.JID.ToNonAD().String(), evt.Name.Name)
		}
	case *events.JoinedGroup:
		c.setGroupName(evt.JID.ToNonAD().String(), evt.GroupInfo.Name)
	case *events.Contact:
		// Address-book names (app state): the names people have in the user's phone.
		name := evt.Action.GetFullName()
		if name == "" {
			name = evt.Action.GetFirstName()
		}
		if name != "" {
			p := c.party(evt.JID, watypes.EmptyJID, "")
			c.emit(EvContact, ContactInfo{Handle: p.Handle, AltHandle: p.AltHandle, Name: name, Source: "address_book"})
		}
	case *events.PushName:
		if evt.NewPushName != "" {
			p := c.party(evt.JID, watypes.EmptyJID, "")
			c.emit(EvContact, ContactInfo{Handle: p.Handle, AltHandle: p.AltHandle, Name: evt.NewPushName, Source: "push_name"})
		}
	case *events.NotifyAccountReachoutTimelock:
		if evt.IsActive {
			until := evt.TimeEnforcementEnds.Time
			c.sg.LockNewChats(until)
			c.status(AccountStatus{State: StateConnected, Reason: "reachout_timelock", NewChatsBlockedUntil: &until})
		} else {
			c.sg.LockNewChats(time.Time{})
			c.status(AccountStatus{State: StateConnected})
		}
	case *events.TemporaryBan:
		until := time.Now().Add(evt.Expire)
		c.sg.Restrict(until)
		c.status(AccountStatus{State: StateRestricted, Reason: "temporary_ban", Detail: evt.String(), Until: &until})
	case *events.LoggedOut:
		c.status(AccountStatus{State: StateNeedsUser, Reason: "logged_out", Detail: evt.Reason.String()})
	case *events.StreamReplaced:
		// Another process connected with our keys: a double-run bug on our side.
		c.status(AccountStatus{State: StateWaiting, Reason: "stream_replaced"})
	case *events.ClientOutdated:
		c.status(AccountStatus{State: StateWaiting, Reason: "client_outdated", Detail: "Update Convolios to reconnect WhatsApp."})
	case *events.ConnectFailure:
		c.status(AccountStatus{State: StateWaiting, Reason: "connect_failure", Detail: evt.Reason.String()})
	case *events.CallOffer:
		c.emitCallOffer(evt.BasicCallMeta, false)
	case *events.CallOfferNotice:
		// How WhatsApp rings for some calls (group calls among them): the same "Incoming call" line.
		c.emitCallOffer(evt.BasicCallMeta, evt.Media == "video")
	}
}

// resyncNames re-reads the address book (names people have in the user's phone)
// and every group's subject, once after the account moved here, since that
// history was delivered to the previous device. What WhatsApp Web does at login.
func (c *waConn) resyncNames() {
	if !c.sg.WaitRead(c.stop) {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if err := c.cli.FetchAppState(ctx, appstate.WAPatchCriticalUnblockLow, true, false); err != nil {
		logf("whatsapp contacts resync: %v", err)
	}
	// Every name the session already holds, including push names from history
	// syncs another owner received.
	c.emitStoredNames(ctx)
	if !c.sg.WaitRead(c.stop) {
		return
	}
	if groups, err := c.cli.GetJoinedGroups(ctx); err == nil {
		names := make(map[watypes.JID]string, len(groups))
		for _, g := range groups {
			names[g.JID] = g.Name
		}
		for _, g := range groups {
			name := g.Name
			if g.IsDefaultSubGroup {
				// WhatsApp gives a community's announcement group the community's own
				// name (or none); it lists it as "Announcements" under the community.
				base := names[g.LinkedParentJID]
				if base == "" {
					base = name
				}
				if base != "" {
					name = base + " · Announcements"
				}
			}
			c.setGroupName(g.JID.ToNonAD().String(), name)
		}
	} else {
		logf("whatsapp groups resync: %v", err)
	}
	c.emit(EvSyncProgress, map[string]any{"contacts": "resynced"})
}

// numberOnly: a contact saved under their own number (often wrapped in invisible direction
// marks) has no name there; their push name is the better one.
func numberOnly(s string) bool {
	digits := 0
	for _, r := range s {
		switch {
		case r >= '0' && r <= '9':
			digits++
		case r == '+' || r == ' ' || r == '(' || r == ')' || r == '-' || r == '.' ||
			r == '\u200e' || r == '\u200f' || (r >= '\u202a' && r <= '\u202e') || (r >= '\u2066' && r <= '\u2069'):
		default:
			return false
		}
	}
	return digits > 0
}

// emitStoredNames sends every name the session holds (address book, push and business
// names) to the server: a local read, nothing sent to WhatsApp. At link, app state and
// push names race the history import, and the server can only name people it already
// has, so a name that arrived first was lost. Sending them again once the import is done
// and on each start means every order ends with the right names (server: migration 061).
func (c *waConn) emitStoredNames(ctx context.Context) {
	all, err := c.cli.Store.Contacts.GetAllContacts(ctx)
	if err != nil {
		logf("whatsapp stored contacts: %v", err)
		return
	}
	n := 0
	for j, ci := range all {
		if j.Server == watypes.GroupServer {
			continue
		}
		name, src := ci.FullName, "address_book"
		if name == "" || numberOnly(name) {
			name = ci.FirstName
		}
		if name == "" || numberOnly(name) {
			name, src = ci.PushName, "push_name"
		}
		if name == "" {
			name, src = ci.BusinessName, "push_name"
		}
		if name != "" && !numberOnly(name) {
			p := c.party(j, watypes.EmptyJID, "")
			c.emit(EvContact, ContactInfo{Handle: p.Handle, AltHandle: p.AltHandle, Name: name, Source: src})
			n++
		}
	}
	logf("whatsapp stored names sent: %d", n)
}

// origSender resolves who sent the message a reaction/revoke/edit points at.
// fromMe is relative to the event's sender (whatsmeow getOrigSenderFromKey).
func origSender(info watypes.MessageInfo, key *waCommon.MessageKey) watypes.JID {
	if key.GetFromMe() {
		return info.Sender
	}
	if info.Chat.Server == watypes.DefaultUserServer || info.Chat.Server == watypes.HiddenUserServer {
		if j, err := watypes.ParseJID(key.GetRemoteJID()); err == nil {
			return j
		}
		return info.Chat
	}
	if j, err := watypes.ParseJID(key.GetParticipant()); err == nil {
		return j
	}
	return info.Sender
}

// normJID gives one stable form per person for message ids (#18): our own id,
// or a contact's LID when known (WhatsApp addresses the same person both ways).
func (c *waConn) normJID(j watypes.JID) watypes.JID {
	j = j.ToNonAD()
	if own := c.cli.Store.ID; own != nil && (j.User == own.User || j.User == c.cli.Store.LID.User) {
		return own.ToNonAD()
	}
	if j.Server == watypes.DefaultUserServer {
		if lid, err := c.cli.Store.LIDs.GetLIDForPN(context.Background(), j); err == nil && !lid.IsEmpty() {
			return lid.ToNonAD()
		}
	}
	return j
}

func (c *waConn) extID(sender watypes.JID, id string) string {
	return c.normJID(sender).String() + "/" + id
}

// threadID keys DMs by LID (WhatsApp's own direction since July 2026), with
// the phone number kept as the party's alt handle.
func (c *waConn) threadID(src watypes.MessageSource) string {
	chat := src.Chat
	if !src.IsGroup && chat.Server == watypes.DefaultUserServer {
		alt := src.RecipientAlt
		if !src.IsFromMe {
			alt = src.SenderAlt
		}
		if alt.Server == watypes.HiddenUserServer {
			chat = alt
		} else if lid, err := c.cli.Store.LIDs.GetLIDForPN(context.Background(), chat); err == nil && !lid.IsEmpty() {
			chat = lid
		}
	}
	return chat.ToNonAD().String()
}

func (c *waConn) chatThread(jid watypes.JID) string {
	if jid.Server == watypes.DefaultUserServer {
		if lid, err := c.cli.Store.LIDs.GetLIDForPN(context.Background(), jid); err == nil && !lid.IsEmpty() {
			return lid.ToNonAD().String()
		}
	}
	return jid.ToNonAD().String()
}

func (c *waConn) party(jid, alt watypes.JID, pushName string) Party {
	ctx := context.Background()
	jid = jid.ToNonAD()
	p := Party{Handle: jid.String(), Name: pushName}
	if jid == watypes.PSAJID {
		// WhatsApp's own account (0@s.whatsapp.net): its notices and announcements.
		p.Name = "WhatsApp"
		return p
	}
	if jid.Server == watypes.DefaultUserServer {
		if lid, err := c.cli.Store.LIDs.GetLIDForPN(ctx, jid); err == nil && !lid.IsEmpty() {
			p.Handle, p.AltHandle = lid.String(), jid.String()
		} else {
			p.AltHandle = jid.String()
		}
	} else if jid.Server == watypes.HiddenUserServer {
		if !alt.IsEmpty() && alt.Server == watypes.DefaultUserServer {
			p.AltHandle = alt.ToNonAD().String()
		} else if pn, err := c.cli.Store.LIDs.GetPNForLID(ctx, jid); err == nil && !pn.IsEmpty() {
			p.AltHandle = pn.String()
		}
	}
	// Address-book name beats push name.
	for _, look := range []string{p.AltHandle, p.Handle} {
		if look == "" {
			continue
		}
		j, _ := watypes.ParseJID(look)
		if ci, err := c.cli.Store.Contacts.GetContact(ctx, j); err == nil && ci.Found {
			switch {
			case ci.FullName != "" && !numberOnly(ci.FullName):
				p.Name = ci.FullName
			case ci.FirstName != "" && !numberOnly(ci.FirstName):
				p.Name = ci.FirstName
			case p.Name == "" && ci.PushName != "":
				p.Name = ci.PushName
			case p.Name == "" && ci.BusinessName != "":
				p.Name = ci.BusinessName
			}
			break
		}
	}
	return p
}

// setGroupName records a group's subject and tells the owner (renames the group
// in the inbox unless the user renamed it).
func (c *waConn) setGroupName(thread, name string) {
	if name == "" {
		return
	}
	c.mu.Lock()
	same := c.groupNames[thread] == name
	c.groupNames[thread] = name
	c.mu.Unlock()
	if !same {
		c.emit(EvChatState, ChatState{ThreadID: thread, Name: name})
	}
}

// groupName returns the known subject, asking WhatsApp once (paced) when unknown.
func (c *waConn) groupName(chat watypes.JID) string {
	thread := chat.ToNonAD().String()
	c.mu.Lock()
	name, asked := c.groupNames[thread], c.groupAsked[thread]
	if name == "" && !asked {
		c.groupAsked[thread] = true
	}
	c.mu.Unlock()
	if name == "" && !asked {
		go func() {
			if !c.sg.WaitRead(c.stop) {
				return
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if name, _, err := c.lookupGroupName(ctx, chat); err == nil {
				c.setGroupName(thread, name)
			}
		}()
	}
	return name
}

// lookupGroupName asks WhatsApp for a group's name; the caller paces it. An
// announcement group is "<Community> · Announcements". left: we're not in it any more
// (or it's gone), so WhatsApp won't tell us.
func (c *waConn) lookupGroupName(ctx context.Context, chat watypes.JID) (name string, left bool, err error) {
	info, err := c.cli.GetGroupInfo(ctx, chat)
	if errors.Is(err, whatsmeow.ErrNotInGroup) || errors.Is(err, whatsmeow.ErrGroupNotFound) {
		return "", true, nil
	}
	if err != nil || info == nil {
		return "", false, err
	}
	name = info.Name
	if info.IsDefaultSubGroup {
		if name == "" && !info.LinkedParentJID.IsEmpty() && c.sg.WaitRead(c.stop) {
			if parent, err := c.cli.GetGroupInfo(ctx, info.LinkedParentJID); err == nil && parent != nil {
				name = parent.Name
			}
		}
		if name != "" {
			name += " · Announcements"
		}
	}
	return name, false, nil
}

// GroupInfo names a group the server still has unnamed (paced as a read).
func (c *waConn) GroupInfo(ctx context.Context, thread string) (string, bool, error) {
	chat, err := watypes.ParseJID(thread)
	if err != nil || chat.Server != watypes.GroupServer {
		return "", false, fmt.Errorf("not a group: %q", thread)
	}
	if !c.sg.WaitRead(c.stop) {
		return "", false, errors.New("stopped")
	}
	name, left, err := c.lookupGroupName(ctx, chat)
	if err == nil && name != "" {
		c.mu.Lock()
		c.groupNames[chat.ToNonAD().String()] = name
		c.mu.Unlock()
	}
	return name, left, err
}

func kindOf(src watypes.MessageSource) string {
	if src.IsGroup {
		return "group"
	}
	return "dm"
}

func direction(fromMe bool) string {
	if fromMe {
		return "outbound"
	}
	return "inbound"
}

func (c *waConn) emitMessage(evt *events.Message, history bool) {
	c.emitMessageExp(evt, history, nil, nil)
}

// histExpiry: what a history page says about one message's timer (PRIVACY_PLAN U2). The chat's
// current timer only counts for messages sent after it was switched on.
type histExpiry struct {
	at        *time.Time // the page's own expiry for this message, when it has one
	kept      bool       // someone tapped "Keep": it no longer disappears
	chatTimer uint32
	settingAt time.Time // when the chat's timer was set
}

func historyExpiry(wm *waWeb.WebMessageInfo, conv *waHistorySync.Conversation) *histExpiry {
	h := &histExpiry{kept: wm.GetKeepInChat().GetKeepType() == waE2E.KeepType_KEEP_FOR_ALL}
	if ts := wm.GetEphemeralExpirationTimestamp(); ts > 0 {
		t := time.Unix(int64(ts), 0).UTC()
		h.at = &t
	} else if d, st := wm.GetEphemeralDuration(), wm.GetEphemeralStartTimestamp(); d > 0 && st > 0 {
		t := time.Unix(int64(st), 0).UTC().Add(time.Duration(d) * time.Second)
		h.at = &t
	}
	if ts := conv.GetEphemeralSettingTimestamp(); ts > 0 && conv.GetEphemeralExpiration() > 0 {
		h.chatTimer, h.settingAt = conv.GetEphemeralExpiration(), time.Unix(ts, 0).UTC()
	}
	return h
}

// emitMessageExp: hist is set for history pages; a message's own expiration wins.
// emitMessageExp: one WhatsApp message (live or history) as a Message event. stub: a history entry
// that is only a type (a missed call, a group change), already turned into activity.
func (c *waConn) emitMessageExp(evt *events.Message, history bool, hist *histExpiry, stub *Activity) {
	info := evt.Info
	if info.Chat == watypes.StatusBroadcastJID || info.Chat.Server == watypes.BroadcastServer || info.Chat.Server == watypes.NewsletterServer {
		return // statuses, broadcast lists, channels: not conversations
	}
	if info.IsFromMe && info.Sender.Device == 0 {
		c.sawPhone()
	}
	thread := c.threadID(info.MessageSource)
	c.mu.Lock()
	if info.Timestamp.After(c.lastActivity[thread]) {
		c.lastActivity[thread] = info.Timestamp
	}
	c.mu.Unlock()

	m := evt.Message
	// An "associated child": an album's photo or video (shown as itself), or the HD copy or motion
	// of one already shown (nothing new; what mautrix-whatsapp does).
	if ac := m.GetAssociatedChildMessage(); ac != nil && ac.GetMessage() != nil {
		if waHiddenChild(m) {
			return
		}
		m = ac.GetMessage()
	}
	if pm := m.GetProtocolMessage(); pm != nil && pm.GetType() != waE2E.ProtocolMessage_EPHEMERAL_SETTING {
		switch pm.GetType() {
		case waE2E.ProtocolMessage_REVOKE:
			key := pm.GetKey()
			c.emit(EvMessageDelete, MessageDelete{ExternalID: c.extID(origSender(info, key), key.GetID()), ThreadID: thread, ForAll: true})
		case waE2E.ProtocolMessage_MESSAGE_EDIT:
			edited := pm.GetEditedMessage()
			if child := edited.GetAssociatedChildMessage().GetMessage(); child != nil {
				edited = child
			}
			c.emitEdit(c.extID(info.Sender, pm.GetKey().GetID()), thread, edited, info.Timestamp)
		}
		return
	}
	if k := m.GetKeepInChatMessage(); k != nil {
		key := k.GetKey()
		c.emit(EvMessageKept, MessageKept{ExternalID: c.extID(origSender(info, key), key.GetID()), ThreadID: thread,
			Keep: k.GetKeepType() == waE2E.KeepType_KEEP_FOR_ALL})
		return
	}
	if r := m.GetReactionMessage(); r != nil {
		key := r.GetKey()
		c.emit(EvReaction, Reaction{ExternalID: c.extID(origSender(info, key), key.GetID()), ThreadID: thread,
			Sender: c.party(info.Sender, info.SenderAlt, info.PushName), Emoji: r.GetText(), At: info.Timestamp, FromMe: info.IsFromMe})
		return
	}
	if evt.IsEdit {
		c.emitEdit(c.extID(info.Sender, info.ID), thread, m, info.Timestamp)
		return
	}
	p := parsed{Activity: stub}
	if stub == nil {
		p = classifyWA(m)
	}
	if p.Skip {
		return
	}

	out := Message{
		ExternalID: c.extID(info.Sender, info.ID), ThreadID: thread, ThreadKind: kindOf(info.MessageSource),
		Direction: direction(info.IsFromMe), Sender: c.party(info.Sender, info.SenderAlt, info.PushName),
		BodyText: p.Text, SentAt: info.Timestamp.UTC(), History: history, Content: p.Content, Activity: p.Activity,
	}
	out.ExpiresAt = messageExpiry(info.Timestamp, anyContextInfo(m).GetExpiration(), evt.IsEphemeral, hist)
	if info.IsGroup {
		out.ThreadName = c.groupName(info.Chat)
	} else {
		otherJID, otherAlt := info.Chat, info.SenderAlt
		if info.IsFromMe {
			otherAlt = info.RecipientAlt
		}
		other := c.party(otherJID, otherAlt, "")
		if !info.IsFromMe && other.Name == "" {
			other.Name = info.PushName
		}
		out.OtherParty = &other
		for _, look := range []watypes.JID{info.Chat.ToNonAD(), otherAlt.ToNonAD()} {
			if look.IsEmpty() {
				continue
			}
			if ci, err := c.cli.Store.Contacts.GetContact(context.Background(), look); err == nil && ci.Found && (ci.FullName != "" || ci.FirstName != "") {
				out.IsKnownContact = true
				break
			}
		}
	}
	if evt.IsViewOnce {
		// View once: never stored or cached here, not even its caption (PRIVACY_PLAN U3). The marker
		// keeps who it's with, so it lands in the right conversation.
		out.BodyText, out.Unsupported = "", "whatsapp_view_once"
		c.emit(EvMessage, out)
		return
	}
	if ctxInfo := anyContextInfo(m); ctxInfo != nil && ctxInfo.GetStanzaID() != "" {
		qs, _ := watypes.ParseJID(ctxInfo.GetParticipant())
		out.ReplyToID = c.extID(qs, ctxInfo.GetStanzaID())
		out.QuotedText = classifyWA(ctxInfo.GetQuotedMessage()).Text
	}
	if len(p.Attach) > 0 {
		out.Attach = p.Attach
		if out.BodyText == "" {
			out.BodyText = p.Attach[0].Caption
		}
	}
	if p.Unknown {
		out.Unsupported = "whatsapp_other"
		logf("whatsapp: message type not shown (%s)", p.Type)
	}
	// The phone's log of a call. The server joins it to the "Incoming call" line this device stored
	// when the call rang; the direction here only counts when there was none.
	if x := m.GetCallLogMesssage(); x != nil && p.Activity != nil {
		p.Activity.Log = true
		if out.ThreadKind == "dm" && out.OtherParty != nil && c.callLogDirection(x, info.Timestamp, history) == "inbound" {
			out.Direction, out.Sender = "inbound", *out.OtherParty
		}
	}
	ci := anyContextInfo(m)
	out.Mentions = c.mentions(ci, out.BodyText)
	// Groups only: a quoted reply in a one-to-one chat is an ordinary message there, and must not
	// notify past the person's own inbox setting.
	if out.Direction == "inbound" && out.ThreadKind == "group" {
		users, _ := mentionedIn(ci, out.BodyText)
		o := c.own()
		out.Mentioned = mentionsMe(users, ci, o.pn.User, o.lid.User)
	}
	c.emit(EvMessage, out)
}

// emitEdit: an edited message's new text, or a poll's or event's new state.
func (c *waConn) emitEdit(ext, thread string, edited *waE2E.Message, at time.Time) {
	p := classifyWA(edited)
	text := p.Text
	if text == "" && len(p.Attach) > 0 {
		text = p.Attach[0].Caption
	}
	if text == "" && p.Content == nil {
		return
	}
	c.emit(EvMessageEdit, MessageEdit{ExternalID: ext, ThreadID: thread, BodyText: text, Content: p.Content, EditedAt: at,
		Mentions: c.mentions(anyContextInfo(edited), text)})
}

// emitCallOffer: a call ringing on this account, stored as an "Incoming call" line the phone's log
// of it later joins (chatIngest). Only while it's recent: an offer replayed hours later isn't news.
func (c *waConn) emitCallOffer(meta watypes.BasicCallMeta, video bool) {
	if time.Since(meta.Timestamp) >= 15*time.Minute {
		return
	}
	from, kind := meta.From, "dm"
	if !meta.GroupJID.IsEmpty() {
		from, kind = meta.GroupJID, "group"
	}
	caller := meta.CallCreator
	if caller.IsEmpty() {
		caller = meta.From
	}
	c.emit(EvMessage, Message{
		ExternalID: "call:" + meta.CallID, ThreadID: c.chatThread(from), ThreadKind: kind, Direction: "inbound",
		Sender: c.party(caller, meta.CallCreatorAlt, ""), SentAt: meta.Timestamp.UTC(),
		Activity: &Activity{Kind: "call", Outcome: "incoming", Video: video},
	})
}

// callLogDirection: a call log has no direction, and it comes from the phone (IsFromMe) either way.
// Every call to you rings on this device too (an offer, stored as "Incoming call"), so a log with no
// offer, while this device was connected for the whole call, is a call made from the phone. Otherwise
// (history, a reconnect during the call) the outcome tells: missed, silenced and answered elsewhere
// are calls to you; the rest are taken as yours.
func (c *waConn) callLogDirection(x *waE2E.CallLogMessage, at time.Time, history bool) string {
	start := at.Add(-time.Duration(x.GetDurationSecs())*time.Second - 2*time.Minute)
	c.mu.Lock()
	since := c.connectedAt
	c.mu.Unlock()
	if !history && !since.IsZero() && since.Before(start) {
		return "outbound"
	}
	switch x.GetCallOutcome() {
	case waE2E.CallLogMessage_MISSED, waE2E.CallLogMessage_SILENCED_BY_DND, waE2E.CallLogMessage_SILENCED_UNKNOWN_CALLER,
		waE2E.CallLogMessage_ACCEPTED_ELSEWHERE:
		return "inbound"
	}
	return "outbound"
}

func textOf(m *waE2E.Message) string {
	if m == nil {
		return ""
	}
	switch {
	case m.GetConversation() != "":
		return m.GetConversation()
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetText()
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetCaption()
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetCaption()
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetCaption()
	}
	return businessText(m)
}

func hasMedia(m *waE2E.Message) bool {
	_, ok := waAttachment(m)
	return ok
}

func contextInfo(m *waE2E.Message) *waE2E.ContextInfo {
	switch {
	case m.GetExtendedTextMessage() != nil:
		return m.GetExtendedTextMessage().GetContextInfo()
	case m.GetImageMessage() != nil:
		return m.GetImageMessage().GetContextInfo()
	case m.GetVideoMessage() != nil:
		return m.GetVideoMessage().GetContextInfo()
	case m.GetAudioMessage() != nil:
		return m.GetAudioMessage().GetContextInfo()
	case m.GetDocumentMessage() != nil:
		return m.GetDocumentMessage().GetContextInfo()
	case m.GetStickerMessage() != nil:
		return m.GetStickerMessage().GetContextInfo()
	}
	return businessContext(m)
}

// unknownTimer: a disappearing message whose timer we can't read is treated as the shortest
// WhatsApp timer, so it's never kept longer than its sender wanted.
const unknownTimer = 24 * 60 * 60

// messageExpiry: when a disappearing message disappears, or nil when it doesn't. Order: kept
// (never), the history page's own expiry, the message's own timer, the chat's timer if the
// message came after it was set, and for a live disappearing message with no readable timer the
// shortest one.
func messageExpiry(sent time.Time, own uint32, ephemeral bool, h *histExpiry) *time.Time {
	at := func(secs uint32) *time.Time { t := sent.UTC().Add(time.Duration(secs) * time.Second); return &t }
	if h != nil && h.kept {
		return nil
	}
	if h != nil && h.at != nil {
		return h.at
	}
	if own > 0 {
		return at(own)
	}
	if h != nil && h.chatTimer > 0 && !sent.Before(h.settingAt) {
		return at(h.chatTimer)
	}
	if ephemeral {
		// Disappearing, but its timer can't be read (live, or a history page from before the
		// chat's current setting): the shortest timer, never longer than its sender wanted.
		return at(unknownTimer)
	}
	return nil
}

// upTo: the moment a clear or delete of a whole chat applies up to.
func upTo(lastMessageTs int64, at time.Time) *time.Time {
	t := at.UTC()
	if lastMessageTs > 0 {
		t = time.Unix(lastMessageTs, 0).UTC()
	}
	return &t
}

// mediaOnly keeps what download_media needs (CDN path, keys, hashes, size, type) and drops
// what a media message also carries: its thumbnail and context, which holds the quoted text
// and thumbnail of the message it replies to (PRIVACY_PLAN A10). Erasing that other message
// must leave no copy of it here.
func mediaOnly(msg proto.Message) proto.Message {
	c := proto.Clone(msg)
	switch x := c.(type) {
	case *waE2E.ImageMessage:
		x.JPEGThumbnail, x.ContextInfo, x.Caption = nil, nil, nil
	case *waE2E.VideoMessage:
		x.JPEGThumbnail, x.ContextInfo, x.Caption = nil, nil, nil
	case *waE2E.AudioMessage:
		x.ContextInfo, x.Waveform = nil, nil
	case *waE2E.DocumentMessage:
		x.JPEGThumbnail, x.ContextInfo, x.Caption = nil, nil, nil
	case *waE2E.StickerMessage:
		x.PngThumbnail, x.ContextInfo = nil, nil
	}
	return c
}

// waAttachment describes media; MediaRef carries the encrypted-media keys so
// download_media can fetch and decrypt it later.
func waAttachment(m *waE2E.Message) (Attachment, bool) {
	enc := func(kind string, msg proto.Message) string {
		raw, _ := proto.Marshal(mediaOnly(msg))
		return "wa:" + kind + ":" + base64.RawURLEncoding.EncodeToString(raw)
	}
	switch {
	case m.GetImageMessage() != nil:
		x := m.GetImageMessage()
		return Attachment{Kind: "image", Mime: x.GetMimetype(), Size: int64(x.GetFileLength()), Width: int(x.GetWidth()),
			Height: int(x.GetHeight()), Caption: x.GetCaption(), MediaRef: enc("image", x)}, true
	case m.GetVideoMessage() != nil:
		x := m.GetVideoMessage()
		kind := "video"
		if x.GetGifPlayback() {
			kind = "gif"
		}
		return Attachment{Kind: kind, Mime: x.GetMimetype(), Size: int64(x.GetFileLength()), Width: int(x.GetWidth()),
			Height: int(x.GetHeight()), Duration: int(x.GetSeconds()), Caption: x.GetCaption(), MediaRef: enc("video", x)}, true
	case m.GetPtvMessage() != nil:
		x := m.GetPtvMessage()
		return Attachment{Kind: "video", Mime: x.GetMimetype(), Size: int64(x.GetFileLength()), Duration: int(x.GetSeconds()), MediaRef: enc("video", x)}, true
	case m.GetAudioMessage() != nil:
		x := m.GetAudioMessage()
		kind := "audio"
		if x.GetPTT() {
			kind = "voice"
		}
		return Attachment{Kind: kind, Mime: x.GetMimetype(), Size: int64(x.GetFileLength()), Duration: int(x.GetSeconds()), MediaRef: enc("audio", x)}, true
	case m.GetDocumentMessage() != nil:
		x := m.GetDocumentMessage()
		return Attachment{Kind: "document", Mime: x.GetMimetype(), Name: x.GetFileName(), Size: int64(x.GetFileLength()),
			Caption: x.GetCaption(), MediaRef: enc("document", x)}, true
	case m.GetStickerMessage() != nil:
		x := m.GetStickerMessage()
		return Attachment{Kind: "sticker", Mime: x.GetMimetype(), Width: int(x.GetWidth()), Height: int(x.GetHeight()), MediaRef: enc("sticker", x)}, true
	}
	return Attachment{}, false
}

// WhatsApp never says the history is finished. It's done when the phone reports
// 100% on its recent (or full) sync, or when no chunk has come for 15 minutes
// while connected (the phone sent everything before this session).
const historyIdle = 15 * time.Minute

func (c *waConn) markBackfilled() {
	if c.backfilled.CompareAndSwap(false, true) {
		c.emit(EvSyncProgress, map[string]any{"backfill": "complete"})
		// The import has created everyone: now every stored name has someone to name.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			c.emitStoredNames(ctx)
			c.emitStoredMutes(ctx)
		}()
	}
}

func (c *waConn) backfillWatch() {
	t := time.NewTicker(time.Minute)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
		}
		if !c.backfilled.Load() && c.connected.Load() && time.Since(time.Unix(c.lastHistory.Load(), 0)) > historyIdle {
			c.markBackfilled()
			return
		}
	}
}

func (c *waConn) handleHistory(evt *events.HistorySync) {
	d := evt.Data
	switch d.GetSyncType() {
	case waHistorySync.HistorySync_INITIAL_BOOTSTRAP, waHistorySync.HistorySync_RECENT, waHistorySync.HistorySync_FULL, waHistorySync.HistorySync_ON_DEMAND,
		waHistorySync.HistorySync_PUSH_NAME:
	default:
		return // statuses, non-blocking data
	}
	c.lastHistory.Store(time.Now().Unix())
	if st := d.GetSyncType(); (st == waHistorySync.HistorySync_RECENT || st == waHistorySync.HistorySync_FULL) && d.GetProgress() >= 100 {
		defer c.markBackfilled() // after this chunk's messages
	}
	c.sawPhone()
	n := 0
	for _, conv := range d.GetConversations() {
		chat, err := watypes.ParseJID(conv.GetID())
		if err != nil || chat.Server == watypes.BroadcastServer || chat.Server == watypes.NewsletterServer {
			continue
		}
		if chat.Server == watypes.GroupServer && conv.GetName() != "" {
			c.setGroupName(chat.ToNonAD().String(), conv.GetName())
		}
		for _, hm := range conv.GetMessages() {
			web := hm.GetMessage()
			var stub *Activity
			if web.GetMessage() == nil && web.GetMessageStubType() != 0 {
				// A system entry (a missed call, a group change): activity, or nothing (encryption notices…).
				if stub = stubActivity(web.GetMessageStubType(), c.stubNames(web.GetMessageStubParameters())); stub == nil {
					continue
				}
			}
			msg, err := c.cli.ParseWebMessage(chat, web)
			if err != nil {
				continue
			}
			c.emitMessageExp(msg, true, historyExpiry(web, conv), stub)
			n++
		}
		if conv.GetArchived() {
			c.emit(EvChatState, ChatState{ThreadID: c.chatThread(chat), Archived: ptrBool(true)})
		}
		if conv.GetUnreadCount() == 0 {
			if ts := conv.GetConversationTimestamp(); ts > 0 {
				at := time.Unix(int64(ts), 0)
				c.emit(EvReceipt, Receipt{ThreadID: c.chatThread(chat), Type: "read_self", At: at, ReadUpTo: &at})
			}
		}
	}
	for _, pn := range d.GetPushnames() {
		if j, err := watypes.ParseJID(pn.GetID()); err == nil && pn.GetPushname() != "" {
			p := c.party(j, watypes.EmptyJID, "")
			c.emit(EvContact, ContactInfo{Handle: p.Handle, AltHandle: p.AltHandle, Name: pn.GetPushname(), Source: "push_name"})
		}
	}
	c.emit(EvSyncProgress, map[string]any{"history": d.GetSyncType().String(), "messages": n, "progress": d.GetProgress()})
}

func (c *waConn) handleReceipt(evt *events.Receipt) {
	typ := ""
	switch evt.Type {
	case watypes.ReceiptTypeDelivered:
		typ = "delivered"
	case watypes.ReceiptTypeRead:
		typ = "read"
	case watypes.ReceiptTypeReadSelf:
		typ = "read_self"
	case watypes.ReceiptTypePlayed:
		typ = "played"
	default:
		return
	}
	if evt.IsFromMe && evt.Sender.Device == 0 {
		c.sawPhone()
	}
	sender := evt.MessageSender
	if sender.IsEmpty() {
		sender = c.cli.Store.ID.ToNonAD()
		if typ == "read_self" && !evt.IsGroup {
			sender = evt.Chat
		}
	}
	ids := make([]string, len(evt.MessageIDs))
	for i, id := range evt.MessageIDs {
		ids[i] = c.extID(sender, id)
	}
	c.emit(EvReceipt, Receipt{ThreadID: c.threadID(evt.MessageSource), ExternalIDs: ids, Type: typ,
		From: c.party(evt.Sender, watypes.EmptyJID, ""), At: evt.Timestamp})
}

// phoneWatchdog warns when the phone hasn't been seen for 12 days: WhatsApp
// logs linked devices out after 14 days without the phone.
func (c *waConn) phoneWatchdog() {
	t := time.NewTicker(6 * time.Hour)
	defer t.Stop()
	warned := false
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
		}
		idle := time.Since(time.Unix(c.phoneLastSeen.Load(), 0))
		if idle > 12*24*time.Hour && !warned {
			warned = true
			c.status(AccountStatus{State: StateConnected, Reason: "phone_offline",
				Detail: "Open WhatsApp on your phone: linked devices are logged out after 14 days without it."})
		} else if idle < 24*time.Hour {
			warned = false
		}
	}
}

// ─── Actions ────────────────────────────────────────────────────────────────

func (c *waConn) parseThread(thread string) (watypes.JID, error) {
	j, err := watypes.ParseJID(thread)
	if err != nil {
		return j, fmt.Errorf("invalid thread id %q", thread)
	}
	return j, nil
}

func parseExtID(ext string) (watypes.JID, string, error) {
	s, id, ok := strings.Cut(ext, "/")
	if !ok {
		return watypes.EmptyJID, "", fmt.Errorf("invalid message id %q", ext)
	}
	j, err := watypes.ParseJID(s)
	return j, id, err
}

func (c *waConn) Guards() *Safeguards { return c.sg }

// sawPhone notes the phone was active; the parent keeps it (at most every 6 h) so a
// restart doesn't reset the 14-day linked-device clock.
func (c *waConn) sawPhone() {
	now := time.Now().Unix()
	c.phoneLastSeen.Store(now)
	if last := c.phoneSaved.Load(); now-last >= 6*3600 {
		c.phoneSaved.Store(now)
		c.b.emit("whatsapp", c.accountID, EvSyncProgress, map[string]any{"state": map[string]any{"phone_last_seen": now * 1000}})
	}
}

// RestorePhoneSeen loads the last sighting a previous process saved.
func (c *waConn) RestorePhoneSeen(ms int64) {
	if ms > 0 {
		c.phoneLastSeen.Store(ms / 1000)
		c.phoneSaved.Store(ms / 1000)
	}
}

func (c *waConn) isNewChat(thread string) bool {
	c.mu.Lock()
	last, ok := c.lastActivity[thread]
	c.mu.Unlock()
	return !ok || time.Since(last) > c.sg.limits.StaleChatAfter
}

// replyContext: a reply's link to the message it answers (our "sender/id" key for it) and that
// message's words, which WhatsApp draws as the quote on the other phone. nil for a plain message.
func replyContext(p sendParams) *waE2E.ContextInfo {
	if p.ReplyToID == "" {
		return nil
	}
	s, id, err := parseExtID(p.ReplyToID)
	if err != nil {
		return nil
	}
	return &waE2E.ContextInfo{StanzaID: proto.String(id), Participant: proto.String(s.String()),
		QuotedMessage: &waE2E.Message{Conversation: proto.String(p.ReplyText)}}
}

func (c *waConn) Send(ctx context.Context, p sendParams) (*SendResult, error) {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return nil, &notSent{reason: "invalid_chat", err: err}
	}
	isNew := p.newChat(c.isNewChat)
	if err := c.sg.CheckSend(SendIntent{ThreadID: p.ThreadID, Text: p.Text, NewChat: isNew, Queued: p.Queued}); err != nil {
		return nil, err
	}
	msg := &waE2E.Message{}
	ctxInfo := replyContext(p)
	// The text as it goes out: a group's mentions in the form the group uses, "@label" for one that
	// can't be mentioned. The server keeps the text it queued.
	text, jids := c.sendMentions(ctx, chat, p.Text, p.MentionLabels)
	p.Text = text
	if len(jids) > 0 {
		if ctxInfo == nil {
			ctxInfo = &waE2E.ContextInfo{}
		}
		ctxInfo.MentionedJID = jids
	}
	if p.Attachment != nil {
		if err := c.buildMedia(ctx, msg, p, ctxInfo); err != nil {
			return nil, err
		}
	} else if ctxInfo != nil {
		msg.ExtendedTextMessage = &waE2E.ExtendedTextMessage{Text: proto.String(p.Text), ContextInfo: ctxInfo}
	} else {
		msg.Conversation = proto.String(p.Text)
	}
	// CheckPermissions: an announcement-only group refuses us before anything is sent,
	// instead of the server dropping it after (whatsmeow send.go, groupMetaCache.CanSend).
	resp, err := c.cli.SendMessage(ctx, chat, msg, whatsmeow.SendRequestExtra{CheckPermissions: true})
	if err != nil {
		return nil, waSendError(c.sg, "whatsapp", err)
	}
	c.mu.Lock()
	c.lastActivity[p.ThreadID] = resp.Timestamp
	c.mu.Unlock()
	res := &SendResult{ExternalID: c.extID(c.cli.Store.ID.ToNonAD(), resp.ID), ThreadID: p.ThreadID, SentAt: resp.Timestamp.UTC()}
	if a, ok := waAttachment(msg); ok && p.Attachment != nil {
		if a.Name == "" {
			a.Name = p.Attachment.Name
		}
		res.Attachment = &a
	}
	return res, nil
}

// waSendError sorts a whatsmeow SendMessage error into: refused (the server answered no),
// notSent (failed before the message node left: whatsmeow does every lookup, IQ and upload
// first), a provider wait, or raw. Raw means it may have gone out (ack timeout, disconnect
// mid-send, context cancel), so the parent records it unknown and never resends it. Also
// used for encrypted Messenger chats, which send through the same client (channel names it).
func waSendError(sg *Safeguards, channel string, err error) error {
	// Already classified (our own guards, a failed upload): keep that answer.
	var ns *notSent
	var pr *providerRefusal
	if _, wait := RetryAfter(err); wait || errors.As(err, &ns) || errors.As(err, &pr) {
		return err
	}
	es := err.Error()
	if errors.Is(err, whatsmeow.ErrServerReturnedError) {
		// The ack's error attribute: "server returned error 463" (send.go, sendfb.go).
		code := strings.TrimSpace(es[strings.LastIndex(es, " ")+1:])
		switch {
		case channel == "whatsapp" && code == "463":
			sg.RecordRefusal()
			sg.HoldNewChats(24 * time.Hour)
			return &providerRefusal{reason: "whatsapp_reachout_timelock", err: err}
		case channel == "whatsapp" && code == "475":
			// The cap on new people, and the ack doesn't say when it ends. Without the lock the next
			// queued first messages are each refused too, and the third refusal pauses replies as well.
			sg.RecordRefusal()
			sg.HoldNewChats(24 * time.Hour)
			return &providerRefusal{reason: "whatsapp_new_contact_cap", err: err}
		}
		// 479 is "invalid stanza" (client.go); 403/405/406/500 on a message ack have no
		// public meaning. Each is a definite no: keep the number for the log and the app.
		return &providerRefusal{reason: channel + "_refused_" + code, err: err}
	}
	// Order matters: ErrNotInGroup and ErrGroupNotFound wrap the 403/404 IQ errors.
	switch {
	case errors.Is(err, whatsmeow.ErrNoPermissionInGroup):
		return &providerRefusal{reason: channel + "_admins_only", err: err}
	case errors.Is(err, whatsmeow.ErrNotInGroup):
		return &providerRefusal{reason: channel + "_not_in_group", err: err}
	case errors.Is(err, whatsmeow.ErrGroupNotFound):
		return &providerRefusal{reason: channel + "_group_not_found", err: err}
	case errors.Is(err, whatsmeow.ErrRecipientNotOnWhatsApp):
		return &providerRefusal{reason: "whatsapp_not_on_whatsapp", err: err}
	case errors.Is(err, whatsmeow.ErrIQRateOverLimit):
		// WhatsApp gives no retry time with a 429; five minutes is our own pause.
		return &limitError{ErrProviderRateLimited, 5 * time.Minute}
	case errors.Is(err, whatsmeow.ErrIQForbidden), errors.Is(err, whatsmeow.ErrIQNotAuthorized):
		return &providerRefusal{reason: channel + "_no_permission", err: err}
	case errors.Is(err, whatsmeow.ErrClientIsNil), errors.Is(err, whatsmeow.ErrNotLoggedIn):
		return &notSent{reason: "not_connected", err: err}
	case errors.Is(err, whatsmeow.ErrRecipientADJID), errors.Is(err, whatsmeow.ErrUnknownServer):
		return &notSent{reason: "invalid_chat", err: err}
	}
	var iq *whatsmeow.IQError
	if errors.As(err, &iq) || errors.Is(err, whatsmeow.ErrIQTimedOut) {
		// Every IQ in a send (devices, prekeys, group info) runs before the message node;
		// a message's own retry passes no timeout, so ErrIQTimedOut can't come from it.
		return &notSent{reason: "not_sent", err: err}
	}
	for _, pre := range []string{"failed to get group members: ", "failed to get broadcast list members: ",
		"failed to get LID for PN ", "failed to get user info for "} {
		if strings.HasPrefix(es, pre) {
			return &notSent{reason: "not_sent", err: err}
		}
	}
	if strings.HasPrefix(es, "failed to send message node: ") {
		// Only these fail before a byte is written (client.go sendNodeAndGetData,
		// socket/framesocket.go SendFrame). Other write errors may have sent it.
		switch {
		case errors.Is(err, whatsmeow.ErrNotConnected), errors.Is(err, socket.ErrSocketClosed):
			return &notSent{reason: "not_connected", err: err}
		case errors.Is(err, socket.ErrFrameTooLarge):
			return &notSent{reason: "not_sent", err: err}
		}
	}
	return err
}

// waMediaTypes are the types WhatsApp shows inline, per mautrix-whatsapp's capabilities
// (pkg/connector/capabilities.go). Anything else goes as a document, which takes any type,
// rather than as an image or video the other phone can't open.
var waMediaTypes = map[string]whatsmeow.MediaType{
	"image/jpeg": whatsmeow.MediaImage, "image/png": whatsmeow.MediaImage, "image/webp": whatsmeow.MediaImage,
	"video/mp4": whatsmeow.MediaVideo, "video/3gpp": whatsmeow.MediaVideo,
	"audio/mpeg": whatsmeow.MediaAudio, "audio/mp4": whatsmeow.MediaAudio, "audio/ogg": whatsmeow.MediaAudio,
	"audio/aac": whatsmeow.MediaAudio, "audio/amr": whatsmeow.MediaAudio,
}

// bareMime drops parameters and case: "Audio/OGG; codecs=opus" is "audio/ogg".
func bareMime(m string) string {
	if i := strings.IndexByte(m, ';'); i >= 0 {
		m = m[:i]
	}
	return strings.ToLower(strings.TrimSpace(m))
}

func (c *waConn) buildMedia(ctx context.Context, msg *waE2E.Message, p sendParams, ctxInfo *waE2E.ContextInfo) error {
	a := p.Attachment
	mime := a.Mime
	if mime == "" {
		mime = http.DetectContentType(a.Data)
	}
	mt, ok := waMediaTypes[bareMime(mime)]
	if !ok {
		mt = whatsmeow.MediaDocument
	}
	if mt == whatsmeow.MediaAudio && p.Text != "" {
		// AudioMessage has no caption: the text would vanish. The server sends it after the file.
		return &notSent{reason: "caption_unsupported", err: errors.New("whatsapp audio carries no caption")}
	}
	up, err := c.cli.Upload(ctx, a.Data, mt)
	if err != nil {
		return errUpload(err)
	}
	switch mt {
	case whatsmeow.MediaImage:
		msg.ImageMessage = &waE2E.ImageMessage{Caption: proto.String(p.Text), Mimetype: proto.String(mime), URL: &up.URL, DirectPath: &up.DirectPath,
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength, ContextInfo: ctxInfo}
	case whatsmeow.MediaVideo:
		msg.VideoMessage = &waE2E.VideoMessage{Caption: proto.String(p.Text), Mimetype: proto.String(mime), URL: &up.URL, DirectPath: &up.DirectPath,
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength, ContextInfo: ctxInfo}
	case whatsmeow.MediaAudio:
		// An Ogg Opus file goes as a voice note, labelled exactly as WhatsApp's own apps
		// label theirs (the server passes bare types like "audio/ogg"). Other Ogg audio
		// (Vorbis) stays an audio file.
		ptt := bareMime(mime) == "audio/ogg" && bytes.Contains(a.Data[:min(len(a.Data), 64)], []byte("OpusHead"))
		if ptt {
			mime = "audio/ogg; codecs=opus"
		}
		msg.AudioMessage = &waE2E.AudioMessage{Mimetype: proto.String(mime), URL: &up.URL, DirectPath: &up.DirectPath,
			MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256, FileLength: &up.FileLength,
			PTT: proto.Bool(ptt), ContextInfo: ctxInfo}
	default:
		msg.DocumentMessage = &waE2E.DocumentMessage{Caption: proto.String(p.Text), Mimetype: proto.String(mime), FileName: proto.String(a.Name),
			URL: &up.URL, DirectPath: &up.DirectPath, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256, FileSHA256: up.FileSHA256,
			FileLength: &up.FileLength, ContextInfo: ctxInfo}
	}
	return nil
}

// MarkRead sends read receipts only because the user actually opened the
// chat in Convolios (the parent calls this from the UI, never from sync).
func (c *waConn) MarkRead(ctx context.Context, p markReadParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	bySender := map[watypes.JID][]string{}
	for _, ext := range p.ExternalIDs {
		s, id, err := parseExtID(ext)
		if err != nil {
			continue
		}
		if s.User == c.cli.Store.ID.User {
			continue // our own messages
		}
		if chat.Server != watypes.GroupServer {
			s = watypes.EmptyJID
		}
		bySender[s] = append(bySender[s], id)
	}
	for sender, ids := range bySender {
		if err := c.cli.MarkRead(ctx, ids, time.Now(), chat, sender); err != nil {
			return err
		}
	}
	c.clearUnread(ctx, chat, p.lastMessage)
	return nil
}

// SetMute mutes or unmutes a chat on the user's own WhatsApp, as mautrix-whatsapp's HandleMute
// does (CHATS_PLAN §8): no end with muted = forever. A refusal from WhatsApp is never retried.
func (c *waConn) SetMute(ctx context.Context, p muteParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	// Never write into app state we know is out of step with WhatsApp: a change encoded against a
	// wrong checksum spreads the mismatch to the phone. Wait until the collection syncs again.
	// Sync to WhatsApp's latest first and only write on top of a verified state: a failure here starts
	// the resync (recoverAppState) and the mute waits for it.
	// Both are "not yet" (retried on a later pass), never a refusal: a resync or a network blip
	// mustn't drop the user's decision (review #1).
	if !c.appStateHealthy(ctx, appstate.WAPatchRegularHigh) {
		return &limitError{errAppStateResyncing, time.Minute}
	}
	if err := c.cli.FetchAppState(ctx, appstate.WAPatchRegularHigh, false, false); err != nil {
		logf("whatsapp settings not synced before a mute: %v", err)
		return &limitError{errAppStateResyncing, time.Minute}
	}
	// Counted only now that the write goes out: a wait for the settings uses none of the budget up.
	if c.sg != nil {
		if err := c.sg.CheckAction(); err != nil {
			return err
		}
	}
	var end *int64
	if p.Muted && p.EndMs > 0 {
		end = &p.EndMs
	}
	if err := c.cli.SendAppState(ctx, appstate.BuildMuteAbs(chat, p.Muted, end)); err != nil {
		if errors.Is(err, whatsmeow.ErrAppStateUpdate) {
			return &providerRefusal{reason: "app_state_refused", err: err}
		}
		return err
	}
	return nil
}

// recoverAppState copies mautrix-whatsapp's handleWAAppStateSyncError: an app-state collection that
// failed to sync (e.g. "mismatching LTHash") gets one full sync; if the full sync fails too, one
// recovery request to the user's phone, at most every 48 h. Without it the collection stays stuck,
// and mutes (regular_high) made on the phone stop arriving.
func (c *waConn) recoverAppState(evt *events.AppStateSyncError) {
	c.appStateMu.Lock()
	defer c.appStateMu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	if last := c.recoveryAttempted(ctx, evt.Name); !last.IsZero() && time.Since(last) < 48*time.Hour {
		c.appStateLog("whatsapp app state %s failed (%v); recovery already asked for %s ago", evt.Name, evt.Error, time.Since(last).Round(time.Minute))
		return
	}
	if !evt.FullSync {
		if _, tried := c.appStateFullSyncs[evt.Name]; tried {
			c.appStateLog("whatsapp app state %s failed (%v); full sync already tried", evt.Name, evt.Error)
			return
		}
		c.appStateFullSyncs[evt.Name] = time.Now()
		c.appStateLog("whatsapp app state %s failed (%v); trying a full sync", evt.Name, evt.Error)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
			defer cancel()
			if err := c.cli.FetchAppState(ctx, evt.Name, true, false); err != nil {
				c.appStateLog("whatsapp app state %s full sync failed: %v", evt.Name, err)
				// Not a verification failure (network, timeout, missing key): no recovery step follows,
				// so allow a later error to try the full sync again instead of waiting forever (review #2).
				if !isIntegrityError(err) {
					c.appStateMu.Lock()
					delete(c.appStateFullSyncs, evt.Name)
					c.appStateMu.Unlock()
				}
			} else {
				c.appStateLog("whatsapp app state %s full sync succeeded", evt.Name)
			}
		}()
		return
	}
	c.markRecovery(ctx, evt.Name, time.Now())
	c.appStateLog("whatsapp app state %s full sync failed (%v); asking the phone to recover it", evt.Name, evt.Error)
	if _, err := c.cli.SendPeerMessage(ctx, whatsmeow.BuildAppStateRecoveryRequest(evt.Name)); err != nil {
		c.appStateLog("whatsapp app state %s recovery request failed: %v", evt.Name, err)
	}
}

// appStateHealthy: no full sync or recovery pending for the collection.
func (c *waConn) appStateHealthy(ctx context.Context, name appstate.WAPatchName) bool {
	c.appStateMu.Lock()
	defer c.appStateMu.Unlock()
	if _, pending := c.appStateFullSyncs[name]; pending {
		return false
	}
	// A recovery asked for more than 48 h ago that never answered no longer blocks: the next write
	// syncs first, and a failure starts the steps again (review #2).
	last := c.recoveryAttempted(ctx, name)
	return last.IsZero() || time.Since(last) > 48*time.Hour
}

// appStateRecovered clears the marks once a collection syncs again (mautrix-whatsapp does the same).
func (c *waConn) appStateRecovered(evt *events.AppStateSyncComplete) {
	c.appStateMu.Lock()
	defer c.appStateMu.Unlock()
	delete(c.appStateFullSyncs, evt.Name)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if !c.recoveryAttempted(ctx, evt.Name).IsZero() {
		c.markRecovery(ctx, evt.Name, time.Time{})
		c.appStateLog("whatsapp app state %s recovered (from recovery: %v)", evt.Name, evt.Recovery)
	}
}

// appStateLog writes a warning-level line: the server keeps only the bridge's warnings and errors,
// and a resync is something ops must be able to see.
func (c *waConn) appStateLog(format string, args ...any) {
	c.b.logger.Warn().Str("wa", "appstate").Msgf(format, args...)
}

// The last recovery request per collection lives in the session store, so a restart doesn't ask again.
func (c *waConn) recoveryAttempted(ctx context.Context, name appstate.WAPatchName) time.Time {
	db := c.storeDB()
	if db == nil {
		return time.Time{}
	}
	var at int64
	err := db.QueryRowContext(ctx, `SELECT at FROM convolios_appstate_recovery WHERE name = ?`, string(name)).Scan(&at)
	if err != nil || at == 0 {
		return time.Time{}
	}
	return time.Unix(at, 0)
}

func (c *waConn) markRecovery(ctx context.Context, name appstate.WAPatchName, at time.Time) {
	sdb := c.storeDB()
	if sdb == nil {
		return
	}
	if _, err := sdb.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS convolios_appstate_recovery (name TEXT PRIMARY KEY, at INTEGER NOT NULL)`); err != nil {
		logf("whatsapp app state recovery mark: %v", err)
		return
	}
	var v int64
	if !at.IsZero() {
		v = at.Unix()
	}
	if _, err := sdb.ExecContext(ctx, `INSERT INTO convolios_appstate_recovery (name, at) VALUES (?, ?) ON CONFLICT (name) DO UPDATE SET at = excluded.at`, string(name), v); err != nil {
		logf("whatsapp app state recovery mark: %v", err)
	}
}

// emitStoredMutes sends every chat's mute the session store holds (whatsmeow writes it for each
// app-state change, including the full copy at linking): a local read, nothing asked of WhatsApp.
// The time is unknown, so the server ranks it below any decision it knows the time of.
func (c *waConn) emitStoredMutes(ctx context.Context) {
	db := c.storeDB()
	if db == nil {
		return
	}
	mutes, err := storedMutes(ctx, db, c.cli.Store.ID.String())
	if err != nil {
		logf("whatsapp stored mutes: %v", err)
		return
	}
	for _, m := range mutes {
		// The store keeps seconds (0 = not muted, -1 = forever); events speak ms.
		end := m.until
		if m.until > 0 {
			end = m.until * 1000
		}
		c.emit(EvChatState, ChatState{ThreadID: c.chatThread(m.chat), Mute: &MuteState{Muted: m.until != 0, EndMs: end}})
	}
	logf("whatsapp stored mutes: %d chats", len(mutes))
}

type storedMute struct {
	chat  watypes.JID
	until int64
}

// storedMutes reads every chat's mute and gives the store's connection back before it returns.
// The session store has one connection (openSessionStore). Naming a chat's thread looks its id up
// in the same store, so a lookup made while these rows were still open waited on its own read,
// holding the id cache's lock: every message, send and lookup of that account stood still until
// the read's deadline (two minutes), and all but the first mute were lost.
func storedMutes(ctx context.Context, db *sql.DB, ourJID string) ([]storedMute, error) {
	rows, err := db.QueryContext(ctx, `SELECT chat_jid, muted_until FROM whatsmeow_chat_settings WHERE our_jid = ?`, ourJID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []storedMute
	for rows.Next() {
		var chat string
		var until int64
		if rows.Scan(&chat, &until) != nil {
			continue
		}
		j, err := watypes.ParseJID(chat)
		if err != nil {
			continue
		}
		out = append(out, storedMute{chat: j, until: until})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

func (c *waConn) React(ctx context.Context, p reactParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	sender, id, err := parseExtID(p.ExternalID)
	if err != nil {
		return err
	}
	_, err = c.cli.SendMessage(ctx, chat, c.cli.BuildReaction(chat, sender, id, p.Emoji))
	return err
}

func (c *waConn) Edit(ctx context.Context, p editParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	_, id, err := parseExtID(p.ExternalID)
	if err != nil {
		return err
	}
	// The edit replaces the whole message, mentions included: without them every phone in the group
	// shows the raw "@number" from then on. The text goes out as a send's does (sendMentions).
	text, jids := c.sendMentions(ctx, chat, p.Text, p.MentionLabels)
	content := &waE2E.Message{Conversation: proto.String(text)}
	if len(jids) > 0 {
		content = &waE2E.Message{ExtendedTextMessage: &waE2E.ExtendedTextMessage{Text: proto.String(text),
			ContextInfo: &waE2E.ContextInfo{MentionedJID: jids}}}
	}
	_, err = c.cli.SendMessage(ctx, chat, c.cli.BuildEdit(chat, id, content))
	return err
}

func (c *waConn) Unsend(ctx context.Context, p unsendParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	sender, id, err := parseExtID(p.ExternalID)
	if err != nil {
		return err
	}
	if sender.User == c.cli.Store.ID.User {
		sender = watypes.EmptyJID
	}
	_, err = c.cli.SendMessage(ctx, chat, c.cli.BuildRevoke(chat, sender, id))
	return err
}

func (c *waConn) DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error) {
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	parts := strings.SplitN(strings.TrimPrefix(ref, "wa:"), ":", 2)
	if len(parts) != 2 {
		return nil, errors.New("bad media ref")
	}
	raw, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, err
	}
	var dl whatsmeow.DownloadableMessage
	var mime, name string
	switch parts[0] {
	case "image":
		x := &waE2E.ImageMessage{}
		err, dl, mime = proto.Unmarshal(raw, x), x, x.GetMimetype()
	case "video":
		x := &waE2E.VideoMessage{}
		err, dl, mime = proto.Unmarshal(raw, x), x, x.GetMimetype()
	case "audio":
		x := &waE2E.AudioMessage{}
		err, dl, mime = proto.Unmarshal(raw, x), x, x.GetMimetype()
	case "document":
		x := &waE2E.DocumentMessage{}
		err, dl, mime, name = proto.Unmarshal(raw, x), x, x.GetMimetype(), x.GetFileName()
	case "sticker":
		x := &waE2E.StickerMessage{}
		err, dl, mime = proto.Unmarshal(raw, x), x, x.GetMimetype()
	default:
		return nil, errors.New("unknown media kind")
	}
	if err != nil {
		return nil, err
	}
	data, err := c.cli.Download(ctx, dl)
	if err != nil {
		if errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith404) || errors.Is(err, whatsmeow.ErrMediaDownloadFailedWith410) {
			return nil, errors.New("media_expired: open this message on your phone to reload it")
		}
		return nil, err
	}
	// proto getters above read from the unmarshalled message
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return &MediaBlob{Data: data, Mime: mime, Name: name}, nil
}

func (c *waConn) SetViewing(ctx context.Context, threadID string, viewing bool) error {
	c.mu.Lock()
	c.viewing = ""
	if viewing {
		c.viewing = threadID
	}
	c.mu.Unlock()
	if viewing {
		return c.cli.SendPresence(ctx, watypes.PresenceAvailable)
	}
	return c.cli.SendPresence(ctx, watypes.PresenceUnavailable)
}

// FetchHistory asks the phone for 50 older messages (user scrolled up); the
// answer arrives as an ON_DEMAND history sync. Needs the phone online.
func (c *waConn) FetchHistory(ctx context.Context, p historyParams) (*HistoryResult, error) {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return nil, err
	}
	sender, id, err := parseExtID(p.BeforeID)
	if err != nil {
		return nil, err
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	info := &watypes.MessageInfo{
		MessageSource: watypes.MessageSource{Chat: chat, Sender: sender, IsFromMe: sender.User == c.cli.Store.ID.User, IsGroup: chat.Server == watypes.GroupServer},
		ID:            id,
		Timestamp:     time.UnixMilli(p.BeforeUnixMs),
	}
	count := p.Count
	if count <= 0 || count > 50 {
		count = 50
	}
	if _, err = c.cli.SendPeerMessage(ctx, c.cli.BuildHistorySyncRequest(info, count)); err != nil {
		return nil, err
	}
	return &HistoryResult{Requested: true, HasMore: true}, nil
}

// Logout unlinks the "Convolios" device from the user's WhatsApp.
func (c *waConn) Logout(ctx context.Context) error {
	if !c.cli.IsConnected() {
		if err := c.cli.Connect(); err == nil {
			for i := 0; i < 40 && !c.cli.IsLoggedIn(); i++ {
				time.Sleep(500 * time.Millisecond)
			}
		}
	}
	err := c.cli.Logout(ctx)
	c.Stop()
	// Nothing of this account stays on the Mac.
	base := waStorePath(c.b.dataDir, c.dbFile)
	for _, f := range []string{base, base + "-wal", base + "-shm"} {
		_ = os.Remove(f)
	}
	return err
}

func (c *waConn) Stop() {
	c.stopOnce.Do(func() {
		close(c.stop)
		c.cli.Disconnect()
	})
}

func ptrBool(v bool) *bool { return &v }

func (c *waConn) ExportStore(ctx context.Context) ([]byte, string, error) {
	data, err := exportSQLite(ctx, waStorePath(c.b.dataDir, c.dbFile))
	return data, c.dbFile, err
}

// Avatar fetches a person's profile picture (full size); nil when they have none
// or hide it. Paced as a background read.
func (c *waConn) Avatar(ctx context.Context, handle string) (*MediaBlob, error) {
	var j watypes.JID
	if strings.HasPrefix(handle, "+") {
		j = watypes.NewJID(strings.TrimPrefix(handle, "+"), watypes.DefaultUserServer)
	} else if pj, err := watypes.ParseJID(handle); err == nil && pj.User != "" {
		j = pj
	} else {
		return nil, fmt.Errorf("not a person: %q", handle)
	}
	if !c.sg.WaitRead(c.stop) {
		return nil, errors.New("stopped")
	}
	info, err := c.cli.GetProfilePictureInfo(ctx, j, &whatsmeow.GetProfilePictureParams{})
	if errors.Is(err, whatsmeow.ErrProfilePictureNotSet) || errors.Is(err, whatsmeow.ErrProfilePictureUnauthorized) {
		return nil, nil // no photo, or hidden from us: an answer, not a failure
	}
	if err != nil || info == nil || info.URL == "" {
		return nil, err
	}
	return fetchURL(ctx, info.URL)
}

func (c *waConn) guards() *Safeguards { return c.sg }

// stubNames: a history entry's parameters as people read them: a member's name (or number), or the
// text itself (a group's new name).
func (c *waConn) stubNames(params []string) []string {
	out := make([]string, 0, len(params))
	for _, p := range params {
		j, err := watypes.ParseJID(p)
		if err != nil || j.User == "" || j.Server == "" {
			out = append(out, p)
			continue
		}
		if who := c.party(j, watypes.EmptyJID, ""); who.Name != "" {
			out = append(out, who.Name)
		} else {
			out = append(out, "+"+j.User)
		}
	}
	return out
}
