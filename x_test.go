package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
)

// Invented fixtures only: none of these ids, cookies or keys belong to anyone.
const (
	xtSelf  = "1500000000000000001"
	xtOther = "900000000000000002"
	xtGroup = "1700000000000000003"
)

func xtScalar(seed byte) string {
	b := make([]byte, 32)
	for i := range b {
		b[i] = seed + byte(i)
	}
	return base64.StdEncoding.EncodeToString(b)
}

func xtKeys() *xKeys {
	return &xKeys{SecretKey: xtScalar(1), SigningKey: xtScalar(40), SigningKeyVersion: "1800000000000000000"}
}

// ─── ids ───────────────────────────────────────────────────────────────────

func TestXThreadID(t *testing.T) {
	cases := map[string]string{
		xtSelf + ":" + xtOther: xtOther + "-" + xtSelf, // X Chat, wrong order
		xtOther + ":" + xtSelf: xtOther + "-" + xtSelf, // X Chat, canonical order
		xtSelf + "-" + xtOther: xtOther + "-" + xtSelf, // legacy written the wrong way round
		xtOther + "-" + xtSelf: xtOther + "-" + xtSelf, // legacy as X sends it
		"g" + xtGroup:          xtGroup,                // X Chat group
		xtGroup:                xtGroup,                // legacy group
		"9-10":                 "9-10",                 // numeric, not string, order
		"10:9":                 "9-10",
		"abc":                  "abc",
		"g12x":                 "g12x",
		"1-2-3":                "1-2-3",
	}
	for in, want := range cases {
		if got := xThreadID(in); got != want {
			t.Errorf("xThreadID(%q) = %q, want %q", in, got, want)
		}
	}
	for _, ok := range []string{"9-10", xtGroup, xtOther + "-" + xtSelf} {
		if !xValidThread(ok) {
			t.Errorf("%q should be valid", ok)
		}
	}
	for _, bad := range []string{"", "10-9", "g123", "1:2", "a-b", "1-2-3", strings.Repeat("1", 21)} {
		if xValidThread(bad) {
			t.Errorf("%q should be invalid", bad)
		}
	}
}

func TestXChatConvIDRoundTrip(t *testing.T) {
	dm := xDMThread(xtSelf, xtOther)
	if dm != xtOther+"-"+xtSelf {
		t.Fatalf("dm thread %q", dm)
	}
	if got := xchatConvID(dm); got != xtOther+":"+xtSelf {
		t.Errorf("xchatConvID(dm) = %q", got)
	}
	if got := xchatConvID(xtGroup); got != "g"+xtGroup {
		t.Errorf("xchatConvID(group) = %q", got)
	}
	for _, th := range []string{dm, xtGroup} {
		if back := xThreadID(xchatConvID(th)); back != th {
			t.Errorf("round trip %q -> %q", th, back)
		}
	}
	if xOtherParty(dm, xtSelf) != xtOther || xOtherParty(dm, xtOther) != xtSelf || xOtherParty(xtGroup, xtSelf) != "" || xOtherParty(dm, "5") != "" {
		t.Error("xOtherParty")
	}
	if !xIsGroup(xtGroup) || xIsGroup(dm) {
		t.Error("xIsGroup")
	}
}

func TestXExternalID(t *testing.T) {
	if xExternalID("123") != "x:123" || xExternalID("") != "" {
		t.Error("xExternalID")
	}
	if xParseExternalID("x:123") != "123" || xParseExternalID("123") != "123" {
		t.Error("xParseExternalID")
	}
	if got := xParseExternalID(xExternalID("1866000000000000001")); got != "1866000000000000001" {
		t.Errorf("round trip %q", got)
	}
}

// ─── fingerprint and cookies ───────────────────────────────────────────────

func TestXBrowserHeaders(t *testing.T) {
	h := xBrowserHeaders("")
	if h.UserAgent != xDefaultUA || !strings.Contains(h.UserAgent, "Macintosh") || strings.Contains(h.UserAgent, "Linux") {
		t.Errorf("default UA %q", h.UserAgent)
	}
	if !strings.Contains(h.SecCHUserAgent, `v="138"`) || h.SecCHPlatform != `"macOS"` || h.SecCHMobile != "?0" {
		t.Errorf("default hints %+v", h)
	}
	h = xBrowserHeaders("Mozilla/5.0 (Macintosh) Chrome/141.0.0.0 Safari/537.36")
	if !strings.Contains(h.SecCHUserAgent, `v="141"`) {
		t.Errorf("hints follow the UA: %q", h.SecCHUserAgent)
	}
	// The library accepts what we build.
	c := twittermeow.NewClient(nil, nil, zerolog.Nop())
	if !c.SetBrowserHeaders(xBrowserHeaders("")) {
		t.Error("library refused the default fingerprint")
	}
}

func TestXCookieJar(t *testing.T) {
	raw := map[string]string{
		"auth_token": " a1b2 ", "ct0": "c3d4", "twid": "u%3D" + xtSelf, "kdt": "k", "guest_id": "v1%3A1",
		"personalization_id": `v1_x`, "guest_id_ads": "g", "guest_id_marketing": "m", "lang": "en",
		"empty": "", "evil": "a;b", "ctl": "a\nb",
	}
	jar, err := xCookieJar(raw)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"auth_token", "ct0", "twid", "kdt", "guest_id", "guest_id_ads", "guest_id_marketing", "lang"} {
		if jar[k] == "" {
			t.Errorf("%s missing from the jar", k)
		}
	}
	if jar["auth_token"] != "a1b2" {
		t.Errorf("auth_token not trimmed: %q", jar["auth_token"])
	}
	for _, k := range []string{"empty", "evil", "ctl"} {
		if _, ok := jar[k]; ok {
			t.Errorf("%s should be dropped", k)
		}
	}
	if xTwidAccount(jar) != xtSelf {
		t.Errorf("twid account %q", xTwidAccount(jar))
	}
	if xTwidAccount(map[string]string{"twid": `"u=` + xtSelf + `"`}) != xtSelf || xTwidAccount(map[string]string{"twid": "u=abc"}) != "" {
		t.Error("twid forms")
	}
	quoted, err := xCookieJar(map[string]string{"auth_token": "a", "ct0": "c", "twid": `"u=` + xtSelf + `"`, "q": `"`})
	if err != nil || quoted["twid"] != "u="+xtSelf {
		t.Errorf("quoted twid kept as %q (%v)", quoted["twid"], err)
	}
	if _, ok := quoted["q"]; ok {
		t.Error("a lone quote should be dropped")
	}
	if _, err := xCookieJar(map[string]string{"auth_token": "a"}); err == nil {
		t.Error("ct0 is required")
	}
	if _, err := xCookieJar(map[string]string{"ct0": "c"}); err == nil {
		t.Error("auth_token is required")
	}
}

// ─── errors ────────────────────────────────────────────────────────────────

func xtTwitterErrs(status int, codes ...int) error {
	te := &twittermeow.TwitterErrors{StatusCode: status}
	for _, c := range codes {
		te.Errors = append(te.Errors, twittermeow.TwitterError{Code: c, Message: "invented"})
	}
	// The library wraps it like this (http.go:260-262).
	return fmt.Errorf("failed to send request: HTTP %d: %w", status, te)
}

func TestXClassify(t *testing.T) {
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	reset := now.Add(7 * time.Minute)
	cases := []struct {
		name string
		err  error
		kind xErrKind
		code int
	}{
		{"32", xtTwitterErrs(401, 32), xErrToken, 32},
		{"32 and 141", xtTwitterErrs(401, 141, 32), xErrToken, 141},
		// Only code 32 is a dead token. A code-less 401/403 is routine (the X Chat websocket dial
		// says it to ask for a fresh token, websocket.go:397-400): back off, never sign out.
		{"401 no code", xtTwitterErrs(401), xErrOther, 401},
		{"401 no body", errors.New("failed to send main page request: HTTP 401 (no response body)"), xErrOther, 401},
		{"ws dial 401", fmt.Errorf("dial failed with HTTP 401: %w", io.ErrUnexpectedEOF), xErrOther, 401},
		{"403 no body", errors.New("HTTP 403 (no response body)"), xErrOther, 403},
		{"63", xtTwitterErrs(403, 63), xErrSuspended, 63},
		{"88", xtTwitterErrs(429, 88), xErrRateLimited, 88},
		{"429 bare", errors.New("HTTP 429 (no response body)"), xErrRateLimited, 429},
		{"cloudflare 1015", fmt.Errorf("HTTP 429: %w", twittermeow.ErrCloudflareRateLimited), xErrRateLimited, 429},
		{"141", xtTwitterErrs(403, 141), xErrNotActive, 141},
		{"326", xtTwitterErrs(403, 326), xErrLocked, 326},
		{"account access", fmt.Errorf("failed to send main page request: %w", twittermeow.ErrAccountAccessRequired), xErrLocked, 326},
		{"353", xtTwitterErrs(403, 353), xErrOther, 353},
		{"challenge", twittermeow.ErrCloudflareChallenge, xErrOther, 0},
		{"500", errors.New("HTTP 500 (12 bytes of data)"), xErrOther, 500},
	}
	for _, c := range cases {
		kind, code, until := xClassify(c.err, now)
		if kind != c.kind || code != c.code {
			t.Errorf("%s: kind %d code %d, want %d %d", c.name, kind, code, c.kind, c.code)
		}
		if kind == xErrRateLimited && !until.Equal(now.Add(xRateLimitDefault)) {
			t.Errorf("%s: until %v", c.name, until)
		}
	}
	kind, _, until := xClassify(fmt.Errorf("x: %w", twittermeow.RateLimitError{Reset: reset}), now)
	if kind != xErrRateLimited || !until.Equal(reset) {
		t.Errorf("RateLimitError reset not honoured: %d %v", kind, until)
	}
	if k, _, _ := xClassify(nil, now); k != xErrOther {
		t.Error("nil")
	}
}

func TestXErrDetailNeverQuotesX(t *testing.T) {
	body := errors.New(`HTTP 403: {"secret":"leaked body"}`)
	if d := xErrDetail(body); d != "x_http_403" {
		t.Errorf("detail %q", d)
	}
	if d := xErrDetail(xtTwitterErrs(403, 326)); d != "x_error_326" {
		t.Errorf("detail %q", d)
	}
	if d := xErrDetail(errors.New("connection reset with ct0=abc")); d != "x_failed" {
		t.Errorf("detail %q", d)
	}
}

// ─── store ─────────────────────────────────────────────────────────────────

func TestXStoreKeyStoreSemantics(t *testing.T) {
	ctx := context.Background()
	s := newXStore(xtSelf)
	conv := xtSelf + ":" + xtOther // the library's form
	if _, err := s.GetConversationKey(ctx, conv, "1"); !errors.Is(err, crypto.ErrKeyNotFound) {
		t.Fatalf("empty store: %v", err)
	}
	if _, err := s.GetLatestConversationKey(ctx, conv); !errors.Is(err, crypto.ErrKeyNotFound) {
		t.Fatalf("empty latest: %v", err)
	}
	key := []byte{1, 2, 3}
	_ = s.PutConversationKey(ctx, &crypto.ConversationKey{ConversationID: conv, KeyVersion: "9", Key: key})
	_ = s.PutConversationKey(ctx, &crypto.ConversationKey{ConversationID: conv, KeyVersion: "10", Key: []byte{4}})
	key[0] = 99 // the store keeps its own copy
	got, err := s.GetConversationKey(ctx, xtOther+":"+xtSelf, "9")
	if err != nil || got.Key[0] != 1 || got.ConversationID != xtOther+":"+xtSelf {
		t.Fatalf("either id order finds the key: %+v %v", got, err)
	}
	if !s.hasConvKey(xDMThread(xtSelf, xtOther)) {
		t.Error("legacy id finds the conversation's keys")
	}
	latest, _ := s.GetLatestConversationKey(ctx, conv)
	if latest.KeyVersion != "10" {
		t.Errorf("latest by snowflake order, got %q", latest.KeyVersion)
	}
	// Not for us: only while our key version is the one it was recorded against.
	_ = s.PutConversationKeyNotForUs(ctx, conv, "11")
	if _, err := s.GetConversationKey(ctx, conv, "11"); !errors.Is(err, crypto.ErrKeyNotForUs) {
		t.Errorf("not-for-us: %v", err)
	}
	if err := s.setOwnKeys(xtKeys()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.GetConversationKey(ctx, conv, "11"); !errors.Is(err, crypto.ErrKeyNotFound) {
		t.Errorf("not-for-us re-checked after a key change: %v", err)
	}
	_ = s.DeleteConversationKey(ctx, conv, "10")
	if latest, _ := s.GetLatestConversationKey(ctx, conv); latest.KeyVersion != "9" {
		t.Error("delete")
	}
	if _, err := s.GetConversationToken(ctx, conv); !errors.Is(err, crypto.ErrKeyNotFound) {
		t.Error("no token yet")
	}
	_ = s.PutConversationToken(ctx, "g"+xtGroup, "tok")
	if tok, _ := s.GetConversationToken(ctx, xtGroup); tok != "tok" {
		t.Error("token by either group id")
	}
	own, err := s.GetOwnSigningKey(ctx)
	if err != nil || own.KeyVersion != xtKeys().SigningKeyVersion || own.DecryptKey == nil || own.SigningKey == nil {
		t.Fatalf("own key: %v", err)
	}
	if err := s.PutOwnSigningKey(ctx, own); err == nil {
		t.Error("own keys must never be replaced")
	}
	if _, err := s.GetPublicKey(ctx, xtOther, "1"); !errors.Is(err, crypto.ErrKeyNotFound) {
		t.Error("public keys are never cached")
	}
}

func TestXStoreOwnKeysRules(t *testing.T) {
	s := newXStore(xtSelf)
	if err := s.setOwnKeys(&xKeys{SecretKey: xtScalar(1)}); err == nil || s.hasOwnKeys() {
		t.Error("incomplete keys are refused")
	}
	if err := s.setOwnKeys(&xKeys{SecretKey: "not base64!", SigningKey: xtScalar(2), SigningKeyVersion: "1"}); err == nil || s.hasOwnKeys() {
		t.Error("garbage keys are refused")
	} else if strings.Contains(err.Error(), "not base64") {
		t.Error("the error must not echo the key")
	}
	if err := s.setOwnKeys(xtKeys()); err != nil || !s.hasOwnKeys() {
		t.Fatal("good keys", err)
	}
	if k := s.ownKeys(); *k != *xtKeys() {
		t.Error("ownKeys echoes what came in")
	}
	_ = s.setOwnKeys(nil)
	if s.hasOwnKeys() {
		t.Error("nil clears")
	}
}

func TestXStoreExportImport(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	s := newXStore(xtSelf)
	if data, err := s.export(nil, now); data != nil || err != nil {
		t.Fatal("an empty store exports nothing")
	}
	k := xtKeys()
	_ = s.setOwnKeys(k)
	_ = s.PutConversationKey(ctx, &crypto.ConversationKey{ConversationID: "g" + xtGroup, KeyVersion: "5", Key: []byte("conv-key-bytes")})
	_ = s.PutConversationKeyNotForUs(ctx, xtSelf+":"+xtOther, "6")
	s.setProfile(xProfile{Username: "someone", Name: "Some One"})
	sess := &twittermeow.CachedSession{InitializedAt: now.Add(-time.Hour), CacheVersion: twittermeow.CurrentCacheVersion,
		PollingCursor: "cursor-1", ClientUUID: "uuid-1"}
	data, err := s.export(sess, now)
	if err != nil || data == nil {
		t.Fatal(err)
	}
	if !sess.LastSaved.IsZero() {
		t.Error("export must not touch the live session")
	}
	text := string(data)
	for _, secret := range []string{k.SecretKey, k.SigningKey, "auth_token", "ct0", "pin", "passcode", "secret_key", "signing_key"} {
		if strings.Contains(text, secret) {
			t.Errorf("store contains %q", secret)
		}
	}
	dir := t.TempDir()
	name := xStoreName(xtSelf)
	if name != "x-"+xtSelf+".json" {
		t.Fatalf("name %q", name)
	}
	if err := os.WriteFile(filepath.Join(dir, name), data, 0o600); err != nil {
		t.Fatal(err)
	}
	back, why := loadXStore(dir, name, xtSelf)
	if why != "" {
		t.Fatal(why)
	}
	if back.hasOwnKeys() {
		t.Error("own keys came back from the file")
	}
	got, err := back.GetConversationKey(ctx, xtGroup, "5")
	if err != nil || string(got.Key) != "conv-key-bytes" {
		t.Errorf("conversation key lost: %v", err)
	}
	if back.getProfile().Username != "someone" {
		t.Error("profile lost")
	}
	if back.savedCursor() != "cursor-1" {
		t.Error("cursor lost")
	}
	us := back.usableSession(now.Add(time.Hour))
	if us == nil || us.ClientUUID != "uuid-1" {
		t.Fatal("fresh session should be usable")
	}
	// The library's limits: 24 h since the save, 48 h since the first load, same cache version.
	if back.usableSession(now.Add(25*time.Hour)) != nil {
		t.Error("over 24 h since save")
	}
	sess.InitializedAt = now.Add(-47 * time.Hour)
	data, _ = s.export(sess, now)
	old := newXStore(xtSelf)
	_ = old.importJSON(data)
	if old.usableSession(now.Add(2*time.Hour)) != nil {
		t.Error("over 48 h since init")
	}
	sess.InitializedAt, sess.CacheVersion = now, 0
	data, _ = s.export(sess, now)
	old = newXStore(xtSelf)
	_ = old.importJSON(data)
	if old.usableSession(now) != nil {
		t.Error("cache version")
	}
}

func TestXLoadStoreFallbacks(t *testing.T) {
	dir := t.TempDir()
	if s, why := loadXStore(dir, "x-1.json", xtSelf); s == nil || why == "" {
		t.Error("missing file starts empty")
	}
	_ = os.WriteFile(filepath.Join(dir, "bad.json"), []byte("{nope"), 0o600)
	if s, why := loadXStore(dir, "bad.json", xtSelf); s == nil || why == "" || s.hasConvKey(xtGroup) {
		t.Error("garbled file starts empty")
	}
	other := newXStore("42")
	_ = other.PutConversationKey(context.Background(), &crypto.ConversationKey{ConversationID: xtGroup, KeyVersion: "1", Key: []byte{1}})
	data, _ := other.export(nil, time.Now())
	_ = os.WriteFile(filepath.Join(dir, "other.json"), data, 0o600)
	if s, why := loadXStore(dir, "other.json", xtSelf); why == "" || s.hasConvKey(xtGroup) {
		t.Error("another account's file is ignored")
	}
	for _, bad := range []string{"../x.json", "a/b.json", `a\b.json`, ".."} {
		if _, why := loadXStore(dir, bad, xtSelf); why == "" {
			t.Errorf("%q must be refused", bad)
		}
	}
	if s, why := loadXStore(dir, "", xtSelf); s == nil || why != "" {
		t.Error("no name is simply empty")
	}
}
