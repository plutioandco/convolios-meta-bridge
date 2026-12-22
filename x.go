package main

// X (Twitter) DMs: sign-in, the X Chat passcode step, resume (CONTRACT.md §2).
//
// The passcode is the one place in this project where a mistake costs the user something they
// can't get back: every wrong guess burns one of a small, never-refilled budget, and the last one
// destroys their old encrypted messages. So:
//   - exactly ONE juicebox Recover per x_passcode call (no loop, no retry, also none inside the
//     library: xOneSend refuses to send a guess-carrying request to the same realm twice);
//   - the pin is checked for shape before anything touches the network;
//   - it is never logged, stored, or put in an event or error; its byte copy is zeroed after use;
//   - the check runs on a context the RPC can't cancel and Shutdown waits for it, because a check
//     cut off between its second and third phase burns a guess even when the pin was right.
//
// We never create, replace or delete keys: no Register, Delete, AddXChatPublicKey, Logout, and no
// bootstrap path (the reference connector registers new keys when none exist; we don't).

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo"
	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo/requests"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/cookies"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// ─── seams (tests swap these; production uses the library) ─────────────────

// xAPI is the slice of the twittermeow client sign-in uses.
type xAPI interface {
	LoadMessagesPage(ctx context.Context) (twittermeow.CurrentUserProfile, error)
	GetPublicKeys(ctx context.Context, userIDs []string) (*response.GetPublicKeysResponse, error)
}

var newXAPI = func(c *twittermeow.Client) xAPI { return c }

// xJuicebox is the key service. Check is phase 1 only (no guess spent); Recover is the guess.
type xJuicebox interface {
	Check(ctx context.Context, cfgJSON string, tokens map[string]string) error
	Recover(ctx context.Context, cfgJSON string, tokens map[string]string, pin []byte) ([]byte, error)
}

var newXJuicebox = func(c *xConn) xJuicebox {
	return &xJuiceboxReal{rt: c.client.HTTP.Transport, log: c.jbLog}
}

var (
	errXJuiceboxConfig = errors.New("x chat key service settings unusable")
	errXJuiceboxResend = errors.New("x chat key request not sent twice")
	errXKeysUnusable   = errors.New("x chat keys recovered but unusable")
)

// Time limits. The server waits 90 s for login and for x_passcode (server/src/api/bridge.ts:387),
// then ends the sign-in and stops this process (SIGTERM, 3 s, SIGKILL: core/bridgeProcess.ts:166-167).
// A kill between the counted phase and the answer phase of a guess is exactly the burnt guess
// xOneSend exists to avoid, so this process must always answer first.
const (
	xServerWait     = 90 * time.Second // the server's wait, for the ordering test only
	xPasscodeTotal  = 75 * time.Second // one deadline for a whole x_passcode call, from entry
	xBeforeGuessMax = 15 * time.Second // GetPublicKeys + Check (no guess) within that
	// Recover starts only with at least this much left: its three phases (juiceboxgo/client.go:356-388)
	// each wait up to xRecoverReqTimeout, so less than three of those could cut a guess off after
	// the realm counted it.
	xRecoverFloor      = 60 * time.Second
	xLoginTotal        = 75 * time.Second // the whole login call
	xCheckTimeout      = 15 * time.Second // one Check call (never above xBeforeGuessMax)
	xCheckReqTimeout   = 10 * time.Second // per HTTP request, Check's client
	xRecoverReqTimeout = 20 * time.Second // per HTTP request, Recover's client
	// xShutdownWait lets a guess that is nearly done finish before stopping. The parent kills
	// 3 s after SIGTERM, so in practice this only covers a check in its last moments.
	xShutdownWait = xPasscodeTotal
)

// xPassTimes are the x_passcode limits as used (tests shorten them; production = the consts).
var xPassTimes = struct{ total, beforeGuess, floor time.Duration }{xPasscodeTotal, xBeforeGuessMax, xRecoverFloor}

// xLoginLimit is xLoginTotal as used, by login and by resume (tests shorten it).
var xLoginLimit = xLoginTotal

// xBounded answers by ctx's end even if f runs over it. twittermeow sleeps up to 15 s between
// retries without watching the context (http.go:129-142), so a context alone can overrun. Only
// for calls that spend no guess: f's late result is dropped. Never used for Recover.
func xBounded[T any](ctx context.Context, f func(context.Context) (T, error)) (T, error) {
	type res struct {
		v   T
		err error
	}
	ch := make(chan res, 1)
	go func() {
		v, err := f(ctx)
		ch <- res{v, err}
	}()
	select {
	case r := <-ch:
		return r.v, r.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}

// xJuiceboxReal talks to the realms over the twittermeow transport (so the proxy and the
// browser TLS apply, like the reference), with its own http.Client: redirects are not followed.
type xJuiceboxReal struct {
	rt  http.RoundTripper
	log zerolog.Logger
}

func (j *xJuiceboxReal) client(rt http.RoundTripper, perRequest time.Duration, cfgJSON string, tokens map[string]string) (*juiceboxgo.Client, error) {
	cfg, err := juiceboxgo.ConfigurationFromJSON(cfgJSON)
	if err != nil {
		return nil, errXJuiceboxConfig
	}
	typed := make(map[string]juiceboxgo.AuthToken, len(tokens))
	for k, v := range tokens {
		typed[strings.ToLower(k)] = juiceboxgo.AuthToken(v)
	}
	hc := &http.Client{
		Transport:     rt,
		Timeout:       perRequest,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	cl, err := juiceboxgo.NewClient(cfg, typed, hc, j.log)
	if err != nil {
		return nil, errXJuiceboxConfig
	}
	return cl, nil
}

func (j *xJuiceboxReal) Check(ctx context.Context, cfgJSON string, tokens map[string]string) error {
	ctx, cancel := context.WithTimeout(ctx, xCheckTimeout)
	defer cancel()
	cl, err := j.client(j.rt, xCheckReqTimeout, cfgJSON, tokens)
	if err != nil {
		return err
	}
	defer cl.Close()
	return cl.CheckRegistration(ctx)
}

func (j *xJuiceboxReal) Recover(ctx context.Context, cfgJSON string, tokens map[string]string, pin []byte) ([]byte, error) {
	// ctx carries the x_passcode deadline; every realm request honours it (NewRequestWithContext,
	// juiceboxgo/realm/client.go:114, :349) and the retry sleeps are 5-25 ms (:186, :200, :215).
	cl, err := j.client(&xOneSend{next: j.rt, used: map[string]bool{}}, xRecoverReqTimeout, cfgJSON, tokens)
	if err != nil {
		return nil, err
	}
	defer cl.Close()
	// userInfo "" as the reference (connector/login.go:1397, keybackup.go:248).
	sec, err := cl.Recover(ctx, juiceboxgo.Pin(pin), juiceboxgo.UserInfo([]byte("")))
	return []byte(sec), err
}

// xOneSend stops the juicebox library from sending a guess twice. The hardware-realm client
// retries a failed request up to five times (juiceboxgo/realm/client.go:159-237); if the first
// one reached the realm before the connection broke, the retry would be a second guess. So once a
// guess-carrying request to a realm fails in any way, every later request to that realm in the
// same Recover is refused before it leaves (the library sees ErrTransient and gives up).
//
// What is NOT counted as a failure: a handshake-only request (carries no guess) and a
// MissingSession answer (the realm says it processed nothing; the library re-handshakes).
// Cost, accepted, and sharper than "a right pin may come back unreachable": if the break comes
// after phase 2 was counted (the realm took the guess, the answer was lost), the phase-3 resend is
// refused too, so that guess STAYS COUNTED even though the pin was right. The next right pin
// clears the count again, except when that lost guess was the last try: then the secret is gone.
// It never sends a second guess on its own.
type xOneSend struct {
	next http.RoundTripper
	mu   sync.Mutex
	used map[string]bool
}

const xRealmMaxBody = 4 << 20

func (o *xOneSend) RoundTrip(req *http.Request) (*http.Response, error) {
	key := req.URL.Scheme + "://" + req.URL.Host + req.URL.Path
	o.mu.Lock()
	blocked := o.used[key]
	o.mu.Unlock()
	if blocked {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, errXJuiceboxResend
	}
	var body []byte
	if req.Body != nil {
		b, err := io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err // never left: nothing to mark
		}
		body = b
	}
	out := req.Clone(req.Context())
	out.Body = io.NopCloser(bytes.NewReader(body))
	out.ContentLength = int64(len(body))
	out.GetBody = nil // the transport must not replay it either

	// Hardware realms wrap every request in a ClientRequest with a kind; a software realm's
	// body is a bare SecretsRequest, which has no "kind" (decodes to "" or fails).
	var probe struct {
		Kind string `cbor:"kind"`
	}
	kind := ""
	if requests.Unmarshal(body, &probe) == nil {
		kind = probe.Kind
	}
	hardware := kind != ""

	resp, err := o.next.RoundTrip(out)
	if err != nil {
		o.fail(key, kind)
		return nil, err
	}
	rb, rerr := io.ReadAll(io.LimitReader(resp.Body, xRealmMaxBody+1))
	resp.Body.Close()
	if rerr != nil || len(rb) > xRealmMaxBody {
		o.fail(key, kind)
		if rerr == nil {
			rerr = errors.New("realm answer too large")
		}
		return nil, rerr
	}
	resp.Body = io.NopCloser(bytes.NewReader(rb))
	resp.ContentLength = int64(len(rb))
	failed := resp.StatusCode != http.StatusOK
	if !failed && hardware {
		var cr requests.ClientResponse
		if requests.Unmarshal(rb, &cr) != nil || (cr.Ok == nil && !cr.MissingSession) {
			failed = true
		}
	}
	if failed {
		o.fail(key, kind)
	}
	return resp, nil
}

func (o *xOneSend) fail(key, kind string) {
	if kind == string(requests.ClientRequestKindHandshakeOnly) {
		return
	}
	o.mu.Lock()
	o.used[key] = true
	o.mu.Unlock()
}

// ─── key selection (reference: connector/login.go:1209-1255) ───────────────

func xResolveTokens(tm response.KeyStoreTokenMap) (string, map[string]string) {
	cfg := strings.TrimSpace(tm.KeyStoreTokenMapJSON)
	tokens := make(map[string]string, len(tm.TokenMap))
	for _, e := range tm.TokenMap {
		realm := strings.ToLower(strings.TrimSpace(e.Key))
		tok := strings.TrimSpace(e.Value.Token)
		if realm != "" && tok != "" {
			tokens[realm] = tok
		}
	}
	return cfg, tokens
}

// xKeyCandidates is the account's published keys, newest first. The entry for self is used
// (the reference takes [0] blindly); with one entry and no id match, that entry.
func xKeyCandidates(data *response.GetPublicKeysResponse, self string) []response.PublicKeyWithTokenMap {
	if data == nil || len(data.Data.UserResultsByRestIDs) == 0 {
		return nil
	}
	res := data.Data.UserResultsByRestIDs
	idx := -1
	for i := range res {
		if res[i].RestID == self {
			idx = i
			break
		}
	}
	if idx < 0 {
		if len(res) != 1 {
			return nil
		}
		idx = 0
	}
	c := slices.Clone(res[idx].Result.GetPublicKeys.PublicKeysWithTokenMap)
	slices.SortStableFunc(c, func(a, b response.PublicKeyWithTokenMap) int {
		return methods.CompareSnowflake(b.PublicKeyWithMetadata.Version, a.PublicKeyWithMetadata.Version)
	})
	return c
}

// xSelectKey finds the newest key registered with the key service. has=false: nothing set up.
// ErrNotRegistered with has=true: keys published but none registered.
func xSelectKey(ctx context.Context, jb xJuicebox, cands []response.PublicKeyWithTokenMap) (response.PublicKeyWithTokenMap, bool, error) {
	has := false
	for _, k := range cands {
		cfg, tokens := xResolveTokens(k.TokenMap)
		if cfg == "" || len(tokens) == 0 {
			continue
		}
		has = true
		err := jb.Check(ctx, cfg, tokens)
		switch {
		case err == nil:
			return k, true, nil
		case errors.Is(err, juiceboxgo.ErrNotRegistered):
			continue
		default:
			return response.PublicKeyWithTokenMap{}, true, err
		}
	}
	if has {
		return response.PublicKeyWithTokenMap{}, true, juiceboxgo.ErrNotRegistered
	}
	return response.PublicKeyWithTokenMap{}, false, nil
}

// xKeysMatch says whether our pair is the one X publishes as the newest key.
func xKeysMatch(own *crypto.SigningKeyPair, cand response.PublicKeyWithTokenMap) bool {
	if own == nil || own.DecryptKey == nil || own.SigningKey == nil {
		return false
	}
	md := cand.PublicKeyWithMetadata
	if md.Version == "" || md.Version != own.KeyVersion {
		return false
	}
	pub, err := crypto.ParsePublicKeySPKI(md.PublicKey.PublicKey)
	if err != nil || !pub.Equal(&own.DecryptKey.PublicKey) {
		return false
	}
	if s := md.PublicKey.SigningPublicKey; s != "" {
		sp, err := crypto.ParsePublicKeySPKI(s)
		if err != nil || !sp.Equal(&own.SigningKey.PublicKey) {
			return false
		}
	}
	return true
}

// xParseRecovered turns the recovered secret into keys (reference keybackup.go:160-201): JSON
// {signing_key, secret_key}, else raw bytes split in two. Unlike the reference, both halves are
// required and must parse (a 32-byte secret has no signing key: we can't send with it).
// The version always comes from the published key (login.go:1418).
func xParseRecovered(secret []byte, version string) (*xKeys, error) {
	k := &xKeys{SigningKeyVersion: version}
	if len(secret) > 0 && secret[0] == '{' {
		var d struct {
			SigningKey string `json:"signing_key"`
			SecretKey  string `json:"secret_key"`
		}
		if json.Unmarshal(secret, &d) != nil {
			return nil, errXKeysUnusable
		}
		k.SecretKey, k.SigningKey = d.SecretKey, d.SigningKey
	} else {
		var priv, pub []byte
		switch {
		case len(secret) >= 64 && len(secret)%2 == 0:
			priv, pub = secret[:len(secret)/2], secret[len(secret)/2:]
		case len(secret) > 32:
			priv, pub = secret[:32], secret[32:]
		default:
			return nil, errXKeysUnusable
		}
		k.SecretKey = base64.StdEncoding.EncodeToString(priv)
		k.SigningKey = base64.StdEncoding.EncodeToString(pub)
	}
	if k.SecretKey == "" || k.SigningKey == "" || version == "" {
		return nil, errXKeysUnusable
	}
	if _, err := crypto.ParsePrivateKeyScalar(k.SecretKey); err != nil {
		return nil, errXKeysUnusable
	}
	if _, err := crypto.ParsePrivateKeyScalar(k.SigningKey); err != nil {
		return nil, errXKeysUnusable
	}
	return k, nil
}

// ─── the connector ─────────────────────────────────────────────────────────

type xConn struct {
	b         *Bridge
	client    *twittermeow.Client
	api       xAPI
	jb        xJuicebox
	store     *xStore
	accountID string
	sg        *Safeguards
	linkedAt  time.Time

	log    zerolog.Logger // ours: never cookies, keys, pin or text
	libLog zerolog.Logger // the library's, never below info (debug prints message text)
	jbLog  zerolog.Logger // juicebox's, never below info (trace prints pin-derived keys)

	// restricted: set when resume found the account locked/suspended; reported at Start.
	restrictedReason string
	restrictedDetail string

	backfilled        atomic.Bool
	transportsStarted atomic.Bool
	stopping          atomic.Bool

	// Legacy transport (x_legacy.go).
	leg        xLegacy
	runMu      sync.Mutex    // Stop vs StartPolling: polling never starts after Stop
	started    atomic.Bool   // Start ran
	runDone    chan struct{} // closed when Start's goroutine (connect, import) has returned
	pageLoaded atomic.Bool   // this connector loaded the messages page (or took a cached session)
	legacyOff  atomic.Bool   // legacy answered 141: this account is X Chat only
	chatWaited atomic.Bool   // run waited out X Chat's first catch-up (in, or given up on): legacy may feed
	seen       xSeen         // event ids already fed

	// statusMu: the account_status both transports report through setSource.
	statusMu    sync.Mutex
	srcStatus   map[string]AccountStatus
	lastStatus  *AccountStatus
	needsUser   bool // final until a new sign-in
	liftPending bool // a restriction (ours or restored) ends at the next connected

	// stateMu: state.x as the server last got it (sync_progress {state:{x}}).
	stateMu sync.Mutex
	xstate  map[string]string

	// importMu: both transports' first-import requests go out as one paced stream (importGate).
	importMu sync.Mutex

	// histSlot: one fetch_history at a time per account, held for the whole call (historySlot).
	// histMu guards the pacing below (historyGate).
	histSlot  chan struct{}
	histMu    sync.Mutex
	histLast  time.Time
	histHour  time.Time // start of the current hour window
	histPages int       // pages fetched in it

	mu           sync.Mutex
	lastCookies  map[string]string
	users        map[string]*types.User // copy on write
	convs        map[string]*xConvInfo  // by our thread id
	groupNames   map[string]string
	contactsSeen map[string]ContactInfo
	sessSnap     *twittermeow.CachedSession // copy for ExportStore (the live one is the poller's)
	resetGen     uint64                     // polling generation whose cursor was reset (error 130)
	chatOwns     func(thread string) bool   // the X Chat transport's threads (tests may replace it)
	xchat        *xChat                     // the X Chat transport (x_chat.go); set in newXConn, never nil after it

	keyChk xKeyChk // the last ownKeysCurrent answer

	stopOnce sync.Once
	stop     chan struct{}
	ctx      context.Context
	cancel   context.CancelFunc
}

var _ Connector = (*xConn)(nil)

func (b *Bridge) xLogLevel() zerolog.Level {
	lvl := b.logger.GetLevel()
	if lvl < zerolog.InfoLevel {
		lvl = zerolog.InfoLevel
	}
	return lvl
}

// xNoBodies keeps X's answers out of the log. The library logs a refused or failed request's
// whole response body at error level (twittermeow/http.go, "Request failed" and "Request
// failed, retrying"). What X puts in a body is X's to choose, so those two lines are dropped
// and one of ours without the body takes their place.
//
// "Redirect attempted" is not a failure at all. The library turns redirects off only where it
// wants the redirect and follows it by hand (the script X's page names at every sign-in,
// client.go fetchCloudflareJSD; the migration form, session_loader.go), and logs each hop at
// error level with the address. Ours says it at info level, without the address.
type xNoBodies struct{ log zerolog.Logger }

func (h xNoBodies) Run(e *zerolog.Event, level zerolog.Level, msg string) {
	switch msg {
	case "Request failed", "Request failed, retrying":
		e.Discard()
		h.log.WithLevel(level).Msg(msg + " (answer body not logged)")
	case "Redirect attempted":
		e.Discard()
		h.log.Info().Msg(xRedirectLine)
	}
}

// xRedirectLine is what the log says for a redirect the library asked for.
const xRedirectLine = "Redirect followed by hand, as the library does at sign-in (address not logged)"

func (b *Bridge) newXConn(jar map[string]string, ua string) (*xConn, *rpcErr) {
	c := &xConn{b: b, stop: make(chan struct{})}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.log = b.logger.With().Str("channel", "x").Logger()
	lvl := b.xLogLevel()
	lib := b.logger.With().Str("channel", "x").Str("component", "twittermeow").Logger().Level(lvl)
	c.libLog = lib.Hook(xNoBodies{log: lib})
	c.jbLog = b.logger.With().Str("channel", "x").Str("component", "juicebox").Logger().Level(lvl)
	c.client = twittermeow.NewClient(cookies.NewCookies(maps.Clone(jar)), nil, c.libLog)
	if !c.client.SetBrowserHeaders(xBrowserHeaders(ua)) {
		c.cancel()
		return nil, invalidParams(errors.New("user_agent unusable"))
	}
	if b.proxy != "" {
		if err := c.client.SetProxy(b.proxy); err != nil {
			c.cancel()
			// SetProxy's errors never echo the address (no credentials leak).
			return nil, internalError(fmt.Errorf("CHATBRIDGE_PROXY: %w", err))
		}
	}
	c.api = newXAPI(c.client)
	c.leg = newXLegacy(c.client)
	c.jb = newXJuicebox(c)
	c.xchat = newXChat(c)
	c.chatOwns = c.xchat.owns
	return c, nil
}

// xJar is the client's cookie jar as the server keeps it (empty values dropped).
func xJar(cl *twittermeow.Client) map[string]string {
	out := map[string]string{}
	for k, v := range cl.GetCookies() {
		if v != "" {
			out[k] = v
		}
	}
	return out
}

func (c *xConn) Channel() string                                { return "x" }
func (c *xConn) AccountID() string                              { return c.accountID }
func (c *xConn) SetBackfilled(d bool)                           { c.backfilled.Store(d) }
func (c *xConn) Guards() *Safeguards                            { return c.sg }
func (c *xConn) guards() *Safeguards                            { return c.sg }
func (c *xConn) emit(typ string, p any)                         { c.b.emit("x", c.accountID, typ, p) }
func (c *xConn) status(st AccountStatus)                        { c.b.emitStatus("x", c.accountID, st) }
func (c *xConn) SetViewing(context.Context, string, bool) error { return nil }

// MarkRead is a no-op success in v1 (CONTRACT.md §2 "Not in v1").
func (c *xConn) MarkRead(context.Context, markReadParams) error { return nil }

func (c *xConn) React(context.Context, reactParams) error {
	return &providerRefusal{reason: "x_unsupported", err: errors.New("reactions are not in v1 for x")}
}
func (c *xConn) Edit(context.Context, editParams) error {
	return &providerRefusal{reason: "x_unsupported", err: errors.New("edits are not in v1 for x")}
}
func (c *xConn) Unsend(context.Context, unsendParams) error {
	return &providerRefusal{reason: "x_unsupported", err: errors.New("unsend is not in v1 for x")}
}

// Logout only drops our copy: X's logout would also end the user's browser session.
func (c *xConn) Logout(context.Context) error {
	c.Stop()
	return nil
}

func (c *xConn) Stop() {
	c.stopOnce.Do(func() {
		c.runMu.Lock() // a StartPolling in progress finishes first, so Disconnect stops it
		c.stopping.Store(true)
		c.runMu.Unlock()
		close(c.stop)
		c.cancel()
		if c.transportsStarted.Load() {
			c.client.Disconnect()
		}
	})
}

// waitIdle waits until no passcode check is running (or d passes).
func (c *xConn) waitIdle(d time.Duration) bool {
	deadline := time.Now().Add(d)
	for {
		if c.b.xPassMu.TryLock() {
			c.b.xPassMu.Unlock()
			return true
		}
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func (c *xConn) maybeCookieUpdate() {
	if c.stopping.Load() {
		return // a stopped connector must not overwrite a newer sign-in's cookies on the server
	}
	cur := xJar(c.client)
	c.mu.Lock()
	same := maps.Equal(cur, c.lastCookies)
	c.lastCookies = cur
	c.mu.Unlock()
	if !same {
		c.emit(EvCookiesUpdated, map[string]any{"cookies": cur})
	}
}

// ─── are our keys still the account's? ─────────────────────────────────────

// xKeyCheck paces ownKeysCurrent. Package var so tests run fast.
var xKeyCheck = struct {
	keep    time.Duration // an answer is kept this long
	retry   time.Duration // no answer: not asked again before this
	timeout time.Duration // one check
}{6 * time.Hour, 15 * time.Minute, 15 * time.Second}

// xKeyChk is the last ownKeysCurrent answer.
type xKeyChk struct {
	mu      sync.Mutex
	at      time.Time
	known   bool
	current bool
	busy    atomic.Bool // a keysMayBeStale check is running
}

// ownKeysCurrent asks X whether the X Chat keys we hold are still the account's newest published
// ones: the test sign-in makes (loginX), so "not current" is exactly when signing in again asks
// for the passcode. One GetPublicKeys, bounded. An answer is kept xKeyCheck.keep and no answer
// xKeyCheck.retry, so a run of messages we can't open asks X once.
// known=false: no answer (no keys held, X failed, or X listed no key at all).
func (c *xConn) ownKeysCurrent(ctx context.Context) (current, known bool) {
	k := &c.keyChk
	k.mu.Lock()
	defer k.mu.Unlock()
	hold := xKeyCheck.retry
	if k.known {
		hold = xKeyCheck.keep
	}
	if !k.at.IsZero() && time.Since(k.at) < hold {
		return k.current, k.known
	}
	if c.stopping.Load() || c.store == nil || c.api == nil {
		return false, false
	}
	own, _ := c.store.GetOwnSigningKey(ctx)
	if own == nil {
		return false, false
	}
	k.at, k.known, k.current = time.Now(), false, false
	ctx, cancel := context.WithTimeout(ctx, xKeyCheck.timeout)
	defer cancel()
	pk, err := xBounded(ctx, func(ctx context.Context) (*response.GetPublicKeysResponse, error) {
		return c.api.GetPublicKeys(c.libLog.WithContext(ctx), []string{c.accountID})
	})
	if err != nil {
		c.log.Info().Str("error", xErrDetail(err)).Msg("x chat key check got no answer")
		return false, false
	}
	cands := xKeyCandidates(pk, c.accountID)
	if len(cands) == 0 {
		// No key listed at all is not "a newer key": it says nothing we can act on.
		return false, false
	}
	k.known, k.current = true, xKeysMatch(own, cands[0])
	return k.current, true
}

// keysMayBeStale: a live X Chat message our keys could not open. The passcode card goes up only
// when the passcode would help: we hold no keys, or X says ours are no longer the account's
// newest. A message that was just never sealed to our keys is skipped quietly, or the card would
// come back after every passcode. One check at a time, off the caller's goroutine.
func (c *xConn) keysMayBeStale() {
	if c.stopping.Load() {
		return
	}
	needs := &AccountStatus{State: StateNeedsUser, Reason: "xchat_passcode_needed"}
	if c.store == nil || !c.store.hasOwnKeys() {
		c.setSource(xSrcXChat, needs)
		return
	}
	if !c.keyChk.busy.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer c.keyChk.busy.Store(false)
		current, known := c.ownKeysCurrent(c.ctx)
		if c.stopping.Load() {
			return
		}
		if known && !current {
			c.log.Warn().Msg("x chat message could not be opened: our keys are no longer the account's newest")
			c.setSource(xSrcXChat, needs)
			return
		}
		c.log.Info().Bool("checked", known).Msg("x chat message not sealed to our keys; skipped")
	}()
}

// ExportStore: conversation keys, the cached session, the profile. Nil = nothing to keep.
// The session is the copy taken when it was set up, never the live one (the poller writes its
// cursor); the cursor is the newest one the poller reported.
func (c *xConn) ExportStore(context.Context) ([]byte, string, error) {
	c.mu.Lock()
	var sess *twittermeow.CachedSession
	if c.sessSnap != nil {
		v := *c.sessSnap
		sess = &v
	}
	c.mu.Unlock()
	if sess != nil {
		if cur := c.stateValue("polling_cursor"); cur != "" {
			sess.PollingCursor = cur
		}
	}
	data, err := c.store.export(sess, time.Now())
	return data, xStoreName(c.accountID), err
}

// ─── login ─────────────────────────────────────────────────────────────────

type xLoginResult struct {
	Status      string            `json:"status"`
	Channel     string            `json:"channel,omitempty"`
	AccountID   string            `json:"account_id,omitempty"`
	Username    string            `json:"username,omitempty"`
	DisplayName string            `json:"display_name,omitempty"`
	AvatarURL   string            `json:"avatar_url,omitempty"`
	Cookies     map[string]string `json:"cookies,omitempty"`
	Xchat       string            `json:"xchat,omitempty"`
	Keys        *xKeys            `json:"keys,omitempty"`
	GuessesLeft *int              `json:"guesses_left,omitempty"`
	Detail      string            `json:"detail,omitempty"`
}

// xStatusFor maps a sign-in error to a result status ("" = not one the contract names).
func xStatusFor(err error) (status, detail string) {
	kind, _, _ := xClassify(err, time.Now())
	switch kind {
	case xErrToken:
		return "token_invalidated", ""
	case xErrLocked:
		return "restricted", "x_locked"
	case xErrSuspended:
		return "restricted", "x_suspended"
	case xErrNotActive:
		return "restricted", "x_restricted"
	case xErrRateLimited:
		return "rate_limited", ""
	}
	return "", ""
}

func xUnreachable(detail string) *rpcErr {
	d := map[string]any{"reason": "xchat_unreachable"}
	if detail != "" {
		d["detail"] = detail
	}
	return &rpcErr{Code: -32000, Message: "the X Chat key service didn't answer", Data: d}
}

// xJuiceboxDetail is a short safe code for a key-service error.
func xJuiceboxDetail(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, juiceboxgo.ErrRateLimitExceeded):
		return "rate_limited"
	case errors.Is(err, juiceboxgo.ErrInvalidAuth):
		return "auth_rejected"
	case errors.Is(err, juiceboxgo.ErrUpgradeRequired):
		return "upgrade_required"
	case errors.Is(err, juiceboxgo.ErrTransient):
		return "transient"
	case errors.Is(err, errXJuiceboxConfig):
		return "config"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	}
	return "failed"
}

func (c *xConn) result(status string) *xLoginResult {
	p := c.store.getProfile()
	return &xLoginResult{
		Status: status, Channel: "x", AccountID: c.accountID,
		Username: p.Username, DisplayName: p.Name, AvatarURL: p.AvatarURL,
		Cookies: xJar(c.client),
	}
}

func (b *Bridge) loginX(ctx context.Context, p loginParams) (any, *rpcErr) {
	jar, err := xCookieJar(p.Cookies)
	if err != nil {
		return nil, invalidParams(err)
	}
	c, rerr := b.newXConn(jar, p.UserAgent)
	if rerr != nil {
		return nil, rerr
	}
	fail := func(r any, e *rpcErr) (any, *rpcErr) { c.Stop(); return r, e }
	// Its own deadline: the server waits 90 s for login (no guess at stake here).
	ctx, cancel := context.WithTimeout(ctx, xLoginLimit)
	defer cancel()

	// One page load (CONTRACT.md §7), which also says who the cookies belong to.
	prof, err := xBounded(ctx, func(ctx context.Context) (twittermeow.CurrentUserProfile, error) {
		return c.api.LoadMessagesPage(c.libLog.WithContext(ctx))
	})
	if err != nil {
		if st, detail := xStatusFor(err); st != "" {
			c.log.Info().Str("error", xErrDetail(err)).Msg("x sign-in refused: " + st)
			return fail(&xLoginResult{Status: st, Channel: "x", Detail: detail}, nil)
		}
		c.log.Warn().Str("error", xErrDetail(err)).Msg("x messages page failed")
		return fail(nil, internalError(errors.New(xErrDetail(err))))
	}
	if !xDigitsRe.MatchString(prof.ID) {
		return fail(nil, internalError(errors.New(xErrDetail(errXNoAccount))))
	}
	c.accountID = prof.ID
	db, _ := p.State["db"].(string)
	store, why := loadXStore(b.dataDir, db, prof.ID)
	if why != "" {
		c.log.Info().Str("why", why).Msg("x store starts empty")
	}
	c.store = store
	// The fresh session replaces the saved one; only the polling cursor carries over (state.x
	// first, the saved session's otherwise).
	c.xstate = xStateInit(p.State)
	c.useSession()
	c.client.SetCurrentUserID(prof.ID)
	c.client.SetKeyStore(store)
	if prof.ScreenName != "" { // id-only fallback profile (client.go:373-380): keep the saved one
		store.setProfile(xProfile{Username: prof.ScreenName, Name: prof.Name, AvatarURL: prof.AvatarURL})
	}
	if err := store.setOwnKeys(p.Keys); err != nil {
		c.log.Warn().Msg("x keys passed in don't parse; treating the account as keyless")
		_ = store.setOwnKeys(nil)
	}
	c.mu.Lock()
	c.lastCookies = xJar(c.client)
	c.mu.Unlock()

	pk, err := xBounded(ctx, func(ctx context.Context) (*response.GetPublicKeysResponse, error) {
		return c.api.GetPublicKeys(c.libLog.WithContext(ctx), []string{prof.ID})
	})
	if err != nil {
		if st, detail := xStatusFor(err); st != "" {
			return fail(&xLoginResult{Status: st, Channel: "x", Detail: detail}, nil)
		}
		c.log.Warn().Str("error", xErrDetail(err)).Msg("x public keys failed")
		return fail(nil, xUnreachable(xErrDetail(err)))
	}
	cands := xKeyCandidates(pk, prof.ID)
	own, _ := store.GetOwnSigningKey(ctx)
	if own != nil && len(cands) > 0 && xKeysMatch(own, cands[0]) {
		r := c.result("success")
		r.Xchat, r.Keys = "ready", store.ownKeys()
		b.finishX(c)
		return r, nil
	}
	_ = store.setOwnKeys(nil) // keys that don't match the account are never used

	has, err := xBounded(ctx, func(ctx context.Context) (bool, error) {
		_, has, err := xSelectKey(ctx, c.jb, cands)
		return has, err
	})
	switch {
	case err == nil && !has, errors.Is(err, juiceboxgo.ErrNotRegistered):
		r := c.result("success")
		r.Xchat = "not_set_up"
		b.finishX(c)
		return r, nil
	case xNoGuessesLeft(err):
		r := c.result("success")
		r.Xchat = "locked"
		b.finishX(c)
		return r, nil
	case err != nil:
		c.log.Warn().Str("error", xJuiceboxDetail(err)).Msg("x chat key check failed")
		return fail(nil, xUnreachable(xJuiceboxDetail(err)))
	}
	// Set up, and we hold no matching keys: wait for x_passcode. Nothing else runs.
	b.setPendingX(c)
	return c.result("pin_required"), nil
}

// xPublicKeysErr marks a GetPublicKeys failure apart from a key-service one.
type xPublicKeysErr struct{ err error }

func (e xPublicKeysErr) Error() string { return "x public keys: " + xErrDetail(e.err) }
func (e xPublicKeysErr) Unwrap() error { return e.err }

func xNoGuessesLeft(err error) bool {
	var re *juiceboxgo.RecoverError
	return errors.As(err, &re) && re.GuessesRemaining != nil && *re.GuessesRemaining == 0
}

// finishX installs a signed-in connector (and drops any login still waiting).
func (b *Bridge) finishX(c *xConn) {
	b.setPendingX(nil)
	if c.sg == nil {
		c.linkedAt = time.Now()
		c.sg = NewSafeguards("x", c.linkedAt)
	}
	b.install(c)
}

// setPendingX swaps the login waiting for a passcode; the one it replaces is stopped.
func (b *Bridge) setPendingX(c *xConn) {
	b.mu.Lock()
	old := b.pendingX
	b.pendingX = c
	b.mu.Unlock()
	if old != nil && old != c {
		old.Stop()
	}
}

// ─── x_passcode ────────────────────────────────────────────────────────────

type xPasscodeParams struct {
	AccountID string  `json:"account_id"`
	Pin       *string `json:"pin,omitempty"`
	Skip      bool    `json:"skip,omitempty"`
}

var xPinRe = regexp.MustCompile(`^[0-9]{4}$`)

func (b *Bridge) XPasscode(ctx context.Context, p xPasscodeParams) (any, *rpcErr) {
	b.mu.Lock()
	c := b.pendingX
	b.mu.Unlock()
	if c == nil || p.AccountID == "" || c.accountID != p.AccountID {
		return nil, invalidParams(errors.New("no x sign-in is waiting for a passcode"))
	}
	if (p.Pin != nil) == p.Skip {
		return nil, invalidParams(errors.New("send pin or skip"))
	}
	// Shape first: a malformed string sent on would still burn a guess.
	if p.Pin != nil && !xPinRe.MatchString(*p.Pin) {
		return nil, invalidParams(errors.New("pin must be 4 digits"))
	}
	// One check at a time for the whole helper, held for the whole check. Not per sign-in: a
	// check outlives the call that began it, and a new sign-in may take the waiting one's place
	// meanwhile. Its passcode must not go out while the first guess is still on its way.
	if !b.xPassMu.TryLock() {
		return nil, &rpcErr{Code: -32000, Message: "a passcode check is already running", Data: map[string]any{"reason": "busy"}}
	}
	defer b.xPassMu.Unlock()
	if c.stopping.Load() {
		return nil, invalidParams(errors.New("the x sign-in is no longer waiting"))
	}

	if p.Skip {
		r := c.result("skipped")
		r.Xchat = "skipped"
		return b.passcodeDone(c, r), nil
	}

	pin := []byte(*p.Pin)
	defer clear(pin)
	// One deadline for the whole call, so this answers before the server gives up (see
	// xPasscodeTotal). Detached: neither the RPC's context nor a shutdown cuts a guess off half way.
	deadline := time.Now().Add(xPassTimes.total)
	rctx, cancel := context.WithDeadline(context.WithoutCancel(ctx), deadline)
	defer cancel()

	// Before the guess: at most xPassTimes.beforeGuess. Nothing spent if it runs out.
	type picked struct {
		key response.PublicKeyWithTokenMap
		has bool
	}
	pctx, pcancel := context.WithTimeout(rctx, xPassTimes.beforeGuess)
	sel, err := xBounded(pctx, func(ctx context.Context) (picked, error) {
		pk, err := c.api.GetPublicKeys(c.libLog.WithContext(ctx), []string{c.accountID})
		if err != nil {
			return picked{}, xPublicKeysErr{err}
		}
		key, has, err := xSelectKey(ctx, c.jb, xKeyCandidates(pk, c.accountID))
		return picked{key, has}, err
	})
	timedOut := pctx.Err() != nil
	pcancel()
	var pkErr xPublicKeysErr
	switch {
	case timedOut && err != nil:
		c.log.Warn().Msg("x chat key check ran out of time before the passcode check")
		return nil, xUnreachable("timeout")
	case errors.As(err, &pkErr):
		c.log.Warn().Str("error", xErrDetail(pkErr.err)).Msg("x public keys failed before the passcode check")
		return nil, xUnreachable(xErrDetail(pkErr.err))
	}
	key, has := sel.key, sel.has
	switch {
	case err == nil && !has, errors.Is(err, juiceboxgo.ErrNotRegistered):
		r := c.result("not_set_up")
		r.Xchat = "not_set_up"
		return b.passcodeDone(c, r), nil
	case xNoGuessesLeft(err):
		r := c.result("locked")
		r.Xchat = "locked"
		return b.passcodeDone(c, r), nil
	case err != nil:
		c.log.Warn().Str("error", xJuiceboxDetail(err)).Msg("x chat key check failed before the passcode check")
		return nil, xUnreachable(xJuiceboxDetail(err))
	}
	cfg, tokens := xResolveTokens(key.TokenMap)

	// A guess that can't finish before the deadline is never started.
	if time.Until(deadline) < xPassTimes.floor {
		c.log.Warn().Msg("x chat passcode check not started: too little time left")
		return nil, xUnreachable("timeout")
	}
	// The guess. Exactly once, ending by the deadline at the latest.
	secret, err := c.jb.Recover(rctx, cfg, tokens, pin)
	defer clear(secret)
	if err != nil {
		var re *juiceboxgo.RecoverError
		switch {
		case errors.As(err, &re) && re.GuessesRemaining != nil && *re.GuessesRemaining == 0:
			c.log.Info().Msg("x chat passcode: no guesses left")
			r := c.result("locked")
			r.Xchat = "locked"
			return b.passcodeDone(c, r), nil
		case errors.As(err, &re):
			r := &xLoginResult{Status: "wrong_pin", Channel: "x", AccountID: c.accountID}
			if re.GuessesRemaining != nil {
				n := int(*re.GuessesRemaining)
				r.GuessesLeft = &n
			}
			c.log.Info().Msg("x chat passcode: wrong")
			return r, nil
		case errors.Is(err, juiceboxgo.ErrNotRegistered):
			r := c.result("not_set_up")
			r.Xchat = "not_set_up"
			return b.passcodeDone(c, r), nil
		}
		c.log.Warn().Str("error", xJuiceboxDetail(err)).Msg("x chat passcode check didn't finish")
		return nil, xUnreachable(xJuiceboxDetail(err))
	}
	keys, err := xParseRecovered(secret, key.PublicKeyWithMetadata.Version)
	if err == nil {
		err = c.store.setOwnKeys(keys)
	}
	if err != nil {
		c.log.Error().Msg("x chat keys recovered but unusable")
		return nil, &rpcErr{Code: -32000, Message: "the recovered X Chat keys are unusable", Data: map[string]any{"reason": "xchat_keys_unusable"}}
	}
	if own, _ := c.store.GetOwnSigningKey(rctx); !xKeysMatch(own, key) {
		c.log.Warn().Msg("x chat keys recovered but don't match the published key")
	}
	r := c.result("success")
	r.Xchat, r.Keys = "ready", keys
	return b.passcodeDone(c, r), nil
}

// passcodeDone finishes a waiting login: installed if it is still the one waiting, else
// (replaced or shut down meanwhile) stopped, and the answer still goes back.
func (b *Bridge) passcodeDone(c *xConn, r *xLoginResult) *xLoginResult {
	b.mu.Lock()
	still := b.pendingX == c
	if still {
		b.pendingX = nil
	}
	b.mu.Unlock()
	if still && !c.stopping.Load() {
		b.finishX(c)
	} else {
		c.Stop()
	}
	return r
}

// ─── resume ────────────────────────────────────────────────────────────────

func (b *Bridge) resumeX(ctx context.Context, p resumeParams) (any, *rpcErr) {
	if !xDigitsRe.MatchString(p.AccountID) {
		return nil, invalidParams(errors.New("account_id must be the numeric X user id"))
	}
	jar, err := xCookieJar(p.Cookies)
	if err != nil {
		return nil, invalidParams(err)
	}
	if tw := xTwidAccount(jar); tw != "" && tw != p.AccountID {
		// The cookies belong to someone else: no request at all.
		return map[string]any{"status": "token_invalidated"}, nil
	}
	c, rerr := b.newXConn(jar, p.UserAgent)
	if rerr != nil {
		return nil, rerr
	}
	c.accountID = p.AccountID
	db, _ := p.State["db"].(string)
	store, why := loadXStore(b.dataDir, db, p.AccountID)
	if why != "" {
		c.log.Info().Str("why", why).Msg("x store starts empty")
	}
	c.store = store
	c.xstate = xStateInit(p.State)
	c.client.SetKeyStore(store)
	c.client.SetCurrentUserID(p.AccountID)
	c.mu.Lock()
	c.lastCookies = maps.Clone(jar)
	c.mu.Unlock()

	full := false
	if sess := store.usableSession(time.Now()); sess != nil {
		c.client.SetSession(sess)
		c.useSession()
	} else {
		// Bounded like login: the server waits 90 s for resume (server/src/sync/bridge.ts:428-435),
		// so the answer comes inside that even when X never answers.
		rctx, cancel := context.WithTimeout(ctx, xLoginLimit)
		defer cancel()
		prof, err := xBounded(rctx, func(ctx context.Context) (twittermeow.CurrentUserProfile, error) {
			return c.api.LoadMessagesPage(c.libLog.WithContext(ctx))
		})
		switch {
		case err == nil:
			if prof.ID != p.AccountID {
				c.Stop()
				return map[string]any{"status": "token_invalidated"}, nil
			}
			c.useSession()
			if prof.ScreenName != "" { // id-only fallback profile (client.go:373-380): keep the saved one
				store.setProfile(xProfile{Username: prof.ScreenName, Name: prof.Name, AvatarURL: prof.AvatarURL})
			}
			full = true
		case errors.Is(err, twittermeow.ErrCloudflareChallenge) && store.staleSession() != nil:
			// The reference connects on the expired session rather than failing (connector/client.go:268-275).
			c.log.Warn().Msg("x messages page answered a Cloudflare challenge; using the saved session")
			c.client.SetSession(store.staleSession())
			c.useSession()
		default:
			st, detail := xStatusFor(err)
			switch st {
			case "token_invalidated", "rate_limited":
				c.Stop()
				return map[string]any{"status": st}, nil
			case "restricted":
				c.restrictedReason, c.restrictedDetail = detail, xErrDetail(err)
				full = true
			default:
				c.Stop()
				c.log.Warn().Str("error", xErrDetail(err)).Msg("x messages page failed at resume")
				return nil, internalError(errors.New(xErrDetail(err)))
			}
		}
	}
	if err := store.setOwnKeys(p.Keys); err != nil {
		c.log.Warn().Msg("x keys passed in don't parse; keyless")
		_ = store.setOwnKeys(nil)
	}
	c.linkedAt = p.LinkedAt
	if c.linkedAt.IsZero() {
		c.linkedAt = time.Now().Add(-30 * 24 * time.Hour)
	}
	c.sg = NewSafeguards("x", c.linkedAt)
	b.install(c)
	prof := store.getProfile()
	return map[string]any{
		"status": "resumed", "full": full,
		"username": prof.Username, "display_name": prof.Name, "avatar_url": prof.AvatarURL,
	}, nil
}

// ─── runtime (Start, polling, fetch_history: x_legacy.go; send and download_media:
// x_legacy_send.go). The X Chat side lives in x_chat*.go. ──

func (c *xConn) chatSend(ctx context.Context, p sendParams) (*SendResult, error) {
	return c.xchat.send(ctx, p)
}

func (c *xConn) chatDownload(ctx context.Context, ref xMediaRef) (*MediaBlob, error) {
	return c.xchat.download(ctx, ref)
}
