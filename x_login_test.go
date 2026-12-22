package main

// Sign-in, passcode and resume, against fake seams (no network, invented ids and keys).

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo"
	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo/requests"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
)

type xtAPI struct {
	prof    twittermeow.CurrentUserProfile
	loadErr error
	pk      *response.GetPublicKeysResponse
	pkErr   error
	loads   int
	pks     int
}

func (f *xtAPI) LoadMessagesPage(context.Context) (twittermeow.CurrentUserProfile, error) {
	f.loads++
	return f.prof, f.loadErr
}

func (f *xtAPI) GetPublicKeys(_ context.Context, ids []string) (*response.GetPublicKeysResponse, error) {
	f.pks++
	return f.pk, f.pkErr
}

type xtJB struct {
	checkErr error
	recErr   error
	secret   []byte
	checks   int
	recovers int
	pins     [][]byte      // the slices handed in (to see they are zeroed after)
	hang     bool          // Check blocks until its context ends (a key service that never answers)
	slow     time.Duration // Check answers after this long
	// The first Recover says it began on recIn, then waits for recHold (a guess on its way to X).
	recIn, recHold chan struct{}
}

func (f *xtJB) Check(ctx context.Context, _ string, _ map[string]string) error {
	f.checks++
	if f.hang {
		<-ctx.Done()
		return ctx.Err()
	}
	if f.slow > 0 {
		select {
		case <-time.After(f.slow):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return f.checkErr
}

func (f *xtJB) Recover(_ context.Context, _ string, _ map[string]string, pin []byte) ([]byte, error) {
	f.recovers++
	f.pins = append(f.pins, pin)
	if f.recHold != nil && f.recovers == 1 {
		f.recIn <- struct{}{}
		<-f.recHold
	}
	if f.recErr != nil {
		return nil, f.recErr
	}
	return append([]byte(nil), f.secret...), nil
}

func xtSeams(t *testing.T, api *xtAPI, jb *xtJB) {
	oa, oj, ol := newXAPI, newXJuicebox, newXLegacy
	oc, oct, olt := newXChatLib, xChatTransport, xLegTransport
	newXAPI = func(*twittermeow.Client) xAPI { return api }
	newXJuicebox = func(*xConn) xJuicebox { return jb }
	// Legacy transport: refuses everything, so a test that starts a connector never reaches X.
	newXLegacy = func(cl *twittermeow.Client) xLegacy { return &xtLeg{cl: cl} }
	// X Chat: not running (its own tests use newXChatWith with a fake); media fetches refused.
	newXChatLib = func(*twittermeow.Client) (xChatLib, xChatProc) { return nil, nil }
	xChatTransport = func(*xConn) http.RoundTripper { return xtNoNet{} }
	xLegTransport = func(*xConn) http.RoundTripper { return xtNoNet{} }
	t.Cleanup(func() {
		newXAPI, newXJuicebox, newXLegacy = oa, oj, ol
		newXChatLib, xChatTransport, xLegTransport = oc, oct, olt
	})
}

// xtNoNet refuses every request: no test reaches X.
type xtNoNet struct{}

func (xtNoNet) RoundTrip(*http.Request) (*http.Response, error) { return nil, errXtNoNetwork }

func xtCookies() map[string]string {
	return map[string]string{"auth_token": "invented-a", "ct0": "invented-c", "twid": "u=" + xtSelf}
}

// xtPublished is the published key entry for xtKeys() (or a different version).
func xtPublished(t *testing.T, version string, tokens bool) map[string]any {
	t.Helper()
	k := xtKeys()
	pair, err := crypto.LoadSigningKeyPair(xtSelf, k.SigningKeyVersion, k.SigningKey, k.SecretKey)
	if err != nil {
		t.Fatal(err)
	}
	pub, _ := crypto.EncodePublicKeySPKI(&pair.DecryptKey.PublicKey)
	spub, _ := crypto.EncodePublicKeySPKI(&pair.SigningKey.PublicKey)
	e := map[string]any{"public_key_with_metadata": map[string]any{
		"public_key": map[string]any{"public_key": pub, "signing_public_key": spub}, "version": version}}
	if tokens {
		e["token_map"] = map[string]any{"key_store_token_map_json": "{}",
			"token_map": []any{map[string]any{"key": "AABB", "value": map[string]any{"token": "invented-token"}}}}
	}
	return e
}

func xtPK(t *testing.T, self string, entries ...map[string]any) *response.GetPublicKeysResponse {
	t.Helper()
	raw, _ := json.Marshal(map[string]any{"data": map[string]any{"user_results_by_rest_ids": []any{
		map[string]any{"rest_id": self, "result": map[string]any{"get_public_keys": map[string]any{"public_keys_with_token_map": entries}}}}}})
	var r response.GetPublicKeysResponse
	if err := json.Unmarshal(raw, &r); err != nil {
		t.Fatal(err)
	}
	return &r
}

func xtRawSecret(t *testing.T) []byte {
	k := xtKeys()
	a, _ := base64.StdEncoding.DecodeString(k.SecretKey)
	b, _ := base64.StdEncoding.DecodeString(k.SigningKey)
	return append(a, b...)
}

func xtProf() twittermeow.CurrentUserProfile {
	return twittermeow.CurrentUserProfile{ID: xtSelf, ScreenName: "invented", Name: "Invented Person", AvatarURL: "https://pbs.twimg.com/x.jpg"}
}

// xtPending signs in to the pin_required state.
func xtPending(t *testing.T) (*Bridge, *xtAPI, *xtJB) {
	t.Helper()
	api := &xtAPI{prof: xtProf()}
	api.pk = xtPK(t, xtSelf, xtPublished(t, xtKeys().SigningKeyVersion, true))
	jb := &xtJB{}
	xtSeams(t, api, jb)
	b := NewBridge(t.TempDir())
	res, rerr := b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies()})
	if rerr != nil {
		t.Fatalf("login: %v", rerr.Message)
	}
	if r := res.(*xLoginResult); r.Status != "pin_required" || r.AccountID != xtSelf || r.Cookies["ct0"] != "invented-c" {
		t.Fatalf("login result %+v", r)
	}
	if b.pendingX == nil {
		t.Fatal("no login waiting")
	}
	if _, err := b.current(xtSelf); err == nil {
		t.Fatal("a waiting login must not be installed")
	}
	api.loads, api.pks, jb.checks = 0, 0, 0
	return b, api, jb
}

func xtPin(s string) *string { return &s }

func xtReason(e *rpcErr) string {
	if e == nil {
		return ""
	}
	if m, ok := e.Data.(map[string]any); ok {
		s, _ := m["reason"].(string)
		return s
	}
	return ""
}

// ─── x_passcode ────────────────────────────────────────────────────────────

func TestXPasscodeShapeNeverReachesNetwork(t *testing.T) {
	b, api, jb := xtPending(t)
	bad := []xPasscodeParams{
		{AccountID: xtSelf, Pin: xtPin("12345")},
		{AccountID: xtSelf, Pin: xtPin("123")},
		{AccountID: xtSelf, Pin: xtPin("12a4")},
		{AccountID: xtSelf, Pin: xtPin("")},
		{AccountID: xtSelf, Pin: xtPin(" 1234")},
		{AccountID: xtSelf, Pin: xtPin("١٢٣٤")},
		{AccountID: xtSelf, Pin: xtPin("1234\n")},
		{AccountID: xtSelf, Pin: xtPin("1234"), Skip: true},
		{AccountID: xtSelf},
		{AccountID: xtOther, Pin: xtPin("1234")},
		{Pin: xtPin("1234")},
	}
	for _, p := range bad {
		if _, rerr := b.XPasscode(context.Background(), p); rerr == nil || rerr.Code != -32602 {
			t.Errorf("%+v: want -32602, got %+v", p, rerr)
		}
	}
	if api.loads+api.pks+jb.checks+jb.recovers != 0 {
		t.Fatalf("a bad request reached the network: %+v %+v", api, jb)
	}
	// Nothing waiting at all.
	b2 := NewBridge(t.TempDir())
	if _, rerr := b2.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")}); rerr == nil || rerr.Code != -32602 {
		t.Fatal("no waiting login must be -32602")
	}
	// A numeric pin never decodes (call[T] uses json.Unmarshal): -32602 before any seam.
	var p xPasscodeParams
	if json.Unmarshal([]byte(`{"account_id":"1","pin":1234}`), &p) == nil {
		t.Fatal("a numeric pin should not decode")
	}
}

func TestXPasscodeWrongPinOneRecoverPerCall(t *testing.T) {
	b, _, jb := xtPending(t)
	jb.recErr = juiceboxgo.ErrInvalidPin(3)
	for i := 1; i <= 2; i++ {
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		r := res.(*xLoginResult)
		if r.Status != "wrong_pin" || r.GuessesLeft == nil || *r.GuessesLeft != 3 || r.Keys != nil {
			t.Fatalf("got %+v", r)
		}
		if jb.recovers != i {
			t.Fatalf("call %d made %d Recover calls in total", i, jb.recovers)
		}
		if b.pendingX == nil {
			t.Fatal("a wrong pin keeps the login waiting")
		}
	}
	for _, pin := range jb.pins {
		if !bytes.Equal(pin, make([]byte, 4)) {
			t.Fatal("the pin bytes were not zeroed after the check")
		}
	}
	// No count from the library (never happens today): still wrong_pin, no guesses_left.
	jb.recErr = &juiceboxgo.RecoverError{Reason: errors.New("invented")}
	res, _ := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
	if r := res.(*xLoginResult); r.Status != "wrong_pin" || r.GuessesLeft != nil {
		t.Fatalf("nil count: %+v", r)
	}
}

func TestXPasscodeBusy(t *testing.T) {
	b, api, jb := xtPending(t)
	b.xPassMu.Lock()
	_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
	b.xPassMu.Unlock()
	if xtReason(rerr) != "busy" || rerr.Code != -32000 || jb.recovers+api.pks != 0 {
		t.Fatalf("busy: %+v", rerr)
	}
}

// A new sign-in can take a waiting one's place while its passcode check is on its way to X. The
// new one's passcode waits its turn: two checks at once are two tries spent.
func TestXPasscodeOneCheckAcrossSignIns(t *testing.T) {
	b, _, jb := xtPending(t)
	jb.recErr = juiceboxgo.ErrInvalidPin(3)
	jb.recIn, jb.recHold = make(chan struct{}), make(chan struct{})
	first := make(chan *rpcErr, 1)
	go func() {
		_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		first <- rerr
	}()
	select {
	case <-jb.recIn:
	case <-time.After(5 * time.Second):
		t.Fatal("the first check never reached the key service")
	}
	old := b.pendingX
	if _, rerr := b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies()}); rerr != nil {
		t.Fatalf("second sign-in: %v", rerr.Message)
	}
	if b.pendingX == nil || b.pendingX == old {
		t.Fatal("the second sign-in did not take the first one's place")
	}
	_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("0000")})
	n := jb.recovers
	close(jb.recHold)
	select {
	case <-first:
	case <-time.After(5 * time.Second):
		t.Fatal("the first check never ended")
	}
	if xtReason(rerr) != "busy" || n != 1 {
		t.Fatalf("a second check went out while the first was on its way: %+v, %d checks", rerr, n)
	}
}

// The three limits keep their order, so nobody widens one later (the server waits 90 s).
func TestXTimeLimitsOrdered(t *testing.T) {
	if xBeforeGuessMax+xRecoverFloor > xPasscodeTotal || xPasscodeTotal >= xServerWait {
		t.Fatalf("x_passcode limits out of order: before %v + floor %v <= total %v < %v", xBeforeGuessMax, xRecoverFloor, xPasscodeTotal, xServerWait)
	}
	if xLoginTotal >= xServerWait || xCheckTimeout > xBeforeGuessMax || xShutdownWait > xPasscodeTotal {
		t.Fatalf("login %v, check %v, shutdown wait %v", xLoginTotal, xCheckTimeout, xShutdownWait)
	}
	// Recover's three phases each wait up to xRecoverReqTimeout: all three fit in the floor, so a
	// guess that starts is never cut off by our own deadline.
	if 3*xRecoverReqTimeout > xRecoverFloor || xCheckReqTimeout > xCheckTimeout {
		t.Fatalf("per-request timeouts: 3 x %v > floor %v, or check request %v > check %v", xRecoverReqTimeout, xRecoverFloor, xCheckReqTimeout, xCheckTimeout)
	}
	if xPassTimes.total != xPasscodeTotal || xPassTimes.beforeGuess != xBeforeGuessMax || xPassTimes.floor != xRecoverFloor {
		t.Fatalf("xPassTimes isn't the production limits: %+v", xPassTimes)
	}
}

func xtShorten(t *testing.T, total, before, floor time.Duration) {
	old := xPassTimes
	xPassTimes.total, xPassTimes.beforeGuess, xPassTimes.floor = total, before, floor
	t.Cleanup(func() { xPassTimes = old })
}

func TestXPasscodeAnswersInTime(t *testing.T) {
	t.Run("hanging check: unreachable, no guess", func(t *testing.T) {
		b, _, jb := xtPending(t)
		xtShorten(t, 400*time.Millisecond, 100*time.Millisecond, 150*time.Millisecond)
		jb.hang = true
		start := time.Now()
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		took := time.Since(start)
		if res != nil || xtReason(rerr) != "xchat_unreachable" || jb.recovers != 0 {
			t.Fatalf("res %+v err %+v recovers %d", res, rerr, jb.recovers)
		}
		if d, _ := rerr.Data.(map[string]any)["detail"].(string); d != "timeout" {
			t.Fatalf("detail %q", d)
		}
		if took > 350*time.Millisecond {
			t.Fatalf("answered after %v, budget before the guess was 100ms", took)
		}
		if b.pendingX == nil {
			t.Fatal("the sign-in must keep waiting for another try")
		}
	})
	t.Run("check never returns at all: still answers", func(t *testing.T) {
		b, api, jb := xtPending(t)
		xtShorten(t, 400*time.Millisecond, 100*time.Millisecond, 150*time.Millisecond)
		block := make(chan struct{})
		defer close(block)
		entered := make(chan struct{}, 1)
		b.pendingX.jb = xtBlockJB{jb, block, entered} // ignores its context
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		select { // the key fetch ran before the check (same goroutine): this orders the read of api.pks
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("the key check was never reached")
		}
		if res != nil || xtReason(rerr) != "xchat_unreachable" || jb.recovers != 0 || api.pks == 0 {
			t.Fatalf("res %+v err %+v recovers %d", res, rerr, jb.recovers)
		}
	})
	t.Run("too little left for a guess: Recover never called", func(t *testing.T) {
		b, _, jb := xtPending(t)
		xtShorten(t, 400*time.Millisecond, 350*time.Millisecond, 250*time.Millisecond)
		jb.secret = xtRawSecret(t)
		jb.slow = 200 * time.Millisecond // done at ~200ms: ~200ms left, under the 250ms floor
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if res != nil || xtReason(rerr) != "xchat_unreachable" || jb.recovers != 0 {
			t.Fatalf("res %+v err %+v recovers %d", res, rerr, jb.recovers)
		}
	})
	t.Run("enough left: the one guess runs", func(t *testing.T) {
		b, _, jb := xtPending(t)
		xtShorten(t, 400*time.Millisecond, 350*time.Millisecond, 250*time.Millisecond)
		jb.secret = xtRawSecret(t)
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		r, _ := res.(*xLoginResult)
		if rerr != nil || r == nil || r.Status != "success" || jb.recovers != 1 {
			t.Fatalf("res %+v err %+v recovers %d", res, rerr, jb.recovers)
		}
	})
}

// xtBlockJB's Check ignores its context and blocks until the test ends.
type xtBlockJB struct {
	*xtJB
	block   chan struct{}
	entered chan struct{} // gets one value when Check is first reached
}

func (f xtBlockJB) Check(context.Context, string, map[string]string) error {
	select {
	case f.entered <- struct{}{}:
	default:
	}
	<-f.block
	return nil
}

func TestXPasscodeOutcomes(t *testing.T) {
	t.Run("locked", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.recErr = juiceboxgo.ErrInvalidPin(0)
		res, _ := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("0000")})
		if r := res.(*xLoginResult); r.Status != "locked" || r.Xchat != "locked" || r.Keys != nil {
			t.Fatalf("%+v", r)
		}
		if b.pendingX != nil || jb.recovers != 1 {
			t.Fatal("locked finishes the login after one Recover")
		}
		if _, err := b.current(xtSelf); err != nil {
			t.Fatal("locked connects keyless")
		}
	})
	t.Run("not_set_up", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.recErr = juiceboxgo.ErrNotRegistered
		res, _ := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if r := res.(*xLoginResult); r.Status != "not_set_up" || b.pendingX != nil {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("unreachable keeps waiting", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.recErr = juiceboxgo.ErrTransient
		_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if rerr == nil || rerr.Code != -32000 || xtReason(rerr) != "xchat_unreachable" || jb.recovers != 1 || b.pendingX == nil {
			t.Fatalf("%+v", rerr)
		}
		if strings.Contains(rerr.Message, "1234") {
			t.Fatal("pin in an error")
		}
	})
	t.Run("keys service down before the guess", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.checkErr = juiceboxgo.ErrTransient
		_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if xtReason(rerr) != "xchat_unreachable" || jb.recovers != 0 || b.pendingX == nil {
			t.Fatalf("%+v", rerr)
		}
	})
	t.Run("unusable secret", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.secret = make([]byte, 32)
		_, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if xtReason(rerr) != "xchat_keys_unusable" || b.pendingX == nil {
			t.Fatalf("%+v", rerr)
		}
	})
	t.Run("skip", func(t *testing.T) {
		b, _, jb := xtPending(t)
		res, _ := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Skip: true})
		if r := res.(*xLoginResult); r.Status != "skipped" || jb.recovers != 0 || b.pendingX != nil {
			t.Fatalf("%+v", r)
		}
	})
	t.Run("success", func(t *testing.T) {
		b, _, jb := xtPending(t)
		jb.secret = xtRawSecret(t)
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		r := res.(*xLoginResult)
		if r.Status != "success" || r.Xchat != "ready" || r.Keys == nil || *r.Keys != *xtKeys() || r.Username != "invented" {
			t.Fatalf("%+v", r)
		}
		if jb.recovers != 1 || b.pendingX != nil {
			t.Fatal("one Recover, login finished")
		}
		// Nothing worth keeping yet (no conversation keys, no page-loaded session): {none:true}.
		out, rerr := b.ExportStore(context.Background(), xtSelf)
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		if m := out.(map[string]any); m["none"] != true {
			t.Fatalf("export: %v", m)
		}
		// A second passcode after the login finished: nothing is waiting.
		if _, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin("1234")}); rerr == nil || rerr.Code != -32602 {
			t.Fatal("passcode after finish must be -32602")
		}
	})
}

// ─── login ─────────────────────────────────────────────────────────────────

func TestXLoginStates(t *testing.T) {
	ver := xtKeys().SigningKeyVersion
	cases := []struct {
		name     string
		loadErr  error
		entries  []map[string]any
		keys     *xKeys
		checkErr error
		status   string
		xchat    string
		detail   string
		code     int
		checks   int
	}{
		{name: "ready", entries: []map[string]any{xtPublished(t, ver, true)}, keys: xtKeys(), status: "success", xchat: "ready"},
		{name: "keys for an older version", entries: []map[string]any{xtPublished(t, "1900000000000000000", true)}, keys: xtKeys(), status: "pin_required", checks: 1},
		{name: "pin", entries: []map[string]any{xtPublished(t, ver, true)}, status: "pin_required", checks: 1},
		{name: "not set up", status: "success", xchat: "not_set_up"},
		{name: "no tokens", entries: []map[string]any{xtPublished(t, ver, false)}, status: "success", xchat: "not_set_up"},
		{name: "not registered", entries: []map[string]any{xtPublished(t, ver, true)}, checkErr: juiceboxgo.ErrNotRegistered, status: "success", xchat: "not_set_up", checks: 1},
		{name: "locked", entries: []map[string]any{xtPublished(t, ver, true)}, checkErr: juiceboxgo.ErrInvalidPin(0), status: "success", xchat: "locked", checks: 1},
		{name: "key service down", entries: []map[string]any{xtPublished(t, ver, true)}, checkErr: juiceboxgo.ErrTransient, code: -32000, checks: 1},
		{name: "token", loadErr: xtTwitterErrs(401, 32), status: "token_invalidated"},
		{name: "bare 401 is not token", loadErr: xtTwitterErrs(401), code: -32000},
		{name: "locked account", loadErr: xtTwitterErrs(403, 326), status: "restricted", detail: "x_locked"},
		{name: "suspended", loadErr: xtTwitterErrs(403, 63), status: "restricted", detail: "x_suspended"},
		{name: "rate", loadErr: xtTwitterErrs(429), status: "rate_limited"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			api := &xtAPI{prof: xtProf(), loadErr: tc.loadErr, pk: xtPK(t, xtSelf, tc.entries...)}
			jb := &xtJB{checkErr: tc.checkErr}
			xtSeams(t, api, jb)
			b := NewBridge(t.TempDir())
			res, rerr := b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies(), Keys: tc.keys})
			if tc.code != 0 {
				if rerr == nil || rerr.Code != tc.code {
					t.Fatalf("want rpc error %d, got %+v %+v", tc.code, res, rerr)
				}
				return
			}
			if rerr != nil {
				t.Fatal(rerr.Message)
			}
			r := res.(*xLoginResult)
			if r.Status != tc.status || r.Xchat != tc.xchat || r.Detail != tc.detail {
				t.Fatalf("got %+v", r)
			}
			if api.loads != 1 || jb.checks != tc.checks || jb.recovers != 0 {
				t.Fatalf("requests: loads %d checks %d recovers %d", api.loads, jb.checks, jb.recovers)
			}
			if tc.xchat == "ready" && (r.Keys == nil || *r.Keys != *tc.keys) {
				t.Fatal("ready echoes the keys")
			}
			if tc.status == "success" {
				if _, err := b.current(xtSelf); err != nil {
					t.Fatal("success installs the connector")
				}
			}
		})
	}
}

// ─── resume ────────────────────────────────────────────────────────────────

func xtWriteStore(t *testing.T, dir string, sess *twittermeow.CachedSession) string {
	t.Helper()
	raw, _ := json.Marshal(xStoreFile{V: xStoreFormat, Account: xtSelf, Session: sess,
		Profile: &xProfile{Username: "saved", Name: "Saved Name"}})
	name := xStoreName(xtSelf)
	if err := os.WriteFile(filepath.Join(dir, name), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return name
}

func TestXResume(t *testing.T) {
	now := time.Now()
	resume := func(t *testing.T, api *xtAPI, cookies map[string]string, sess *twittermeow.CachedSession) (*Bridge, map[string]any) {
		t.Helper()
		xtSeams(t, api, &xtJB{})
		b := NewBridge(t.TempDir())
		state := map[string]any{}
		if sess != nil {
			state["db"] = xtWriteStore(t, b.dataDir, sess)
		}
		res, rerr := b.Resume(context.Background(), resumeParams{Channel: "x", AccountID: xtSelf, Cookies: cookies, State: state, Keys: xtKeys()})
		if rerr != nil {
			t.Fatal(rerr.Message)
		}
		return b, res.(map[string]any)
	}
	fresh := &twittermeow.CachedSession{InitializedAt: now.Add(-time.Hour), LastSaved: now.Add(-time.Hour), CacheVersion: twittermeow.CurrentCacheVersion}
	old := &twittermeow.CachedSession{InitializedAt: now.Add(-72 * time.Hour), LastSaved: now.Add(-30 * time.Hour), CacheVersion: twittermeow.CurrentCacheVersion}

	t.Run("cached session: no request", func(t *testing.T) {
		api := &xtAPI{prof: xtProf()}
		b, r := resume(t, api, xtCookies(), fresh)
		if r["status"] != "resumed" || r["full"] != false || r["username"] != "saved" || api.loads != 0 {
			t.Fatalf("%v loads %d", r, api.loads)
		}
		c, err := b.current(xtSelf)
		if err != nil || !c.(*xConn).store.hasOwnKeys() {
			t.Fatal("resume installs with keys")
		}
	})
	t.Run("page load", func(t *testing.T) {
		api := &xtAPI{prof: xtProf()}
		_, r := resume(t, api, xtCookies(), old)
		if r["status"] != "resumed" || r["full"] != true || r["username"] != "invented" || api.loads != 1 {
			t.Fatalf("%v", r)
		}
	})
	t.Run("someone else's session", func(t *testing.T) {
		p := xtProf()
		p.ID = xtOther
		api := &xtAPI{prof: p}
		b, r := resume(t, api, map[string]string{"auth_token": "a", "ct0": "c"}, nil)
		if r["status"] != "token_invalidated" {
			t.Fatalf("%v", r)
		}
		if _, err := b.current(xtSelf); err == nil {
			t.Fatal("not installed")
		}
	})
	t.Run("twid names another account: no request", func(t *testing.T) {
		api := &xtAPI{prof: xtProf()}
		ck := xtCookies()
		ck["twid"] = "u=" + xtOther
		_, r := resume(t, api, ck, fresh)
		if r["status"] != "token_invalidated" || api.loads != 0 {
			t.Fatalf("%v", r)
		}
	})
	t.Run("cloudflare: the expired session", func(t *testing.T) {
		api := &xtAPI{loadErr: twittermeow.ErrCloudflareChallenge}
		_, r := resume(t, api, xtCookies(), old)
		if r["status"] != "resumed" || r["full"] != false || api.loads != 1 {
			t.Fatalf("%v", r)
		}
	})
	t.Run("token", func(t *testing.T) {
		_, r := resume(t, &xtAPI{loadErr: xtTwitterErrs(401, 32)}, xtCookies(), nil)
		if r["status"] != "token_invalidated" {
			t.Fatalf("%v", r)
		}
	})
	t.Run("rate", func(t *testing.T) {
		_, r := resume(t, &xtAPI{loadErr: xtTwitterErrs(429, 88)}, xtCookies(), nil)
		if r["status"] != "rate_limited" {
			t.Fatalf("%v", r)
		}
	})
	t.Run("restricted resumes", func(t *testing.T) {
		b, r := resume(t, &xtAPI{loadErr: xtTwitterErrs(403, 326)}, xtCookies(), nil)
		if r["status"] != "resumed" {
			t.Fatalf("%v", r)
		}
		c, _ := b.current(xtSelf)
		if c.(*xConn).restrictedReason != "x_locked" {
			t.Fatal("restriction kept for Start")
		}
	})
}

// ─── pure helpers ──────────────────────────────────────────────────────────

func TestXParseRecovered(t *testing.T) {
	k := xtKeys()
	if got, err := xParseRecovered(xtRawSecret(t), k.SigningKeyVersion); err != nil || *got != *k {
		t.Fatalf("raw 64: %+v %v", got, err)
	}
	js, _ := json.Marshal(map[string]string{"secret_key": k.SecretKey, "signing_key": k.SigningKey, "signing_key_version": "ignored"})
	if got, err := xParseRecovered(js, k.SigningKeyVersion); err != nil || *got != *k {
		t.Fatalf("json: %+v %v", got, err)
	}
	if _, err := xParseRecovered(xtRawSecret(t)[:32], k.SigningKeyVersion); err == nil {
		t.Fatal("a 32-byte secret has no signing key")
	}
	if _, err := xParseRecovered(xtRawSecret(t), ""); err == nil {
		t.Fatal("no version")
	}
	if _, err := xParseRecovered([]byte("{bad"), k.SigningKeyVersion); err == nil {
		t.Fatal("bad json")
	}
}

func TestXKeyCandidatesNewestFirst(t *testing.T) {
	pk := xtPK(t, xtSelf, xtPublished(t, "1800000000000000000", true), xtPublished(t, "999", true), xtPublished(t, "1900000000000000000", true))
	c := xKeyCandidates(pk, xtSelf)
	if len(c) != 3 || c[0].PublicKeyWithMetadata.Version != "1900000000000000000" || c[2].PublicKeyWithMetadata.Version != "999" {
		t.Fatalf("order: %+v", c)
	}
	if xKeyCandidates(nil, xtSelf) != nil {
		t.Fatal("nil")
	}
}

// ─── xOneSend ──────────────────────────────────────────────────────────────

type xtRT struct {
	status int
	body   []byte
	err    error
	sent   int
	reqs   []*http.Request
}

func (f *xtRT) RoundTrip(r *http.Request) (*http.Response, error) {
	f.sent++
	f.reqs = append(f.reqs, r)
	if f.err != nil {
		return nil, f.err
	}
	return &http.Response{StatusCode: f.status, Body: io.NopCloser(bytes.NewReader(f.body)), Request: r}, nil
}

func xtCBOR(t *testing.T, v any) []byte {
	b, err := requests.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestXOneSend(t *testing.T) {
	secrets := xtCBOR(t, map[string]any{"kind": string(requests.ClientRequestKindSecretsRequest)})
	handshake := xtCBOR(t, map[string]any{"kind": string(requests.ClientRequestKindHandshakeOnly)})
	software := xtCBOR(t, "Recover1")
	ok := xtCBOR(t, map[string]any{"Ok": map[string]any{}})
	send := func(o *xOneSend, body []byte) error {
		req, _ := http.NewRequest(http.MethodPost, "https://realm.invalid/req", bytes.NewReader(body))
		resp, err := o.RoundTrip(req)
		if resp != nil {
			resp.Body.Close()
		}
		return err
	}
	cases := []struct {
		name    string
		body    []byte
		rt      xtRT
		blocked bool
	}{
		{"secrets request lost in transit", secrets, xtRT{err: errors.New("reset")}, true},
		{"secrets request unavailable", secrets, xtRT{status: 200, body: xtCBOR(t, "Unavailable")}, true},
		{"secrets request http 500", secrets, xtRT{status: 500}, true},
		{"secrets request garbled answer", secrets, xtRT{status: 200, body: []byte{0xff}}, true},
		{"missing session is not a failure", secrets, xtRT{status: 200, body: xtCBOR(t, "MissingSession")}, false},
		{"handshake failure is not a guess", handshake, xtRT{err: errors.New("reset")}, false},
		{"success", secrets, xtRT{status: 200, body: ok}, false},
		{"software realm non-200", software, xtRT{status: 503}, true},
		{"software realm ok", software, xtRT{status: 200, body: []byte{1}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rt := tc.rt
			o := &xOneSend{next: &rt, used: map[string]bool{}}
			_ = send(o, tc.body)
			if rt.reqs[0].GetBody != nil {
				t.Fatal("GetBody must be nil so nothing replays the body")
			}
			rt.err, rt.status, rt.body = nil, 200, ok
			err := send(o, tc.body)
			if tc.blocked != errors.Is(err, errXJuiceboxResend) {
				t.Fatalf("second send err=%v, want blocked=%v", err, tc.blocked)
			}
			want := 2
			if tc.blocked {
				want = 1
			}
			if rt.sent != want {
				t.Fatalf("sent %d, want %d", rt.sent, want)
			}
		})
	}
}
