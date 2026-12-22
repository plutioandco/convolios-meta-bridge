package main

// What never reaches the helper's log, with everything switched on: the passcode, the cookies, the
// keys. Every x_passcode outcome, and what goes back for the ones that are not a success.

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// xtLog keeps what a bridge logs.
type xtLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *xtLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *xtLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// xtHolds says whether v (decoded JSON) has s in any text or name, or n as any number.
func xtHolds(v any, s string, n float64) bool {
	switch x := v.(type) {
	case string:
		return strings.Contains(x, s)
	case float64:
		return x == n
	case []any:
		for _, e := range x {
			if xtHolds(e, s, n) {
				return true
			}
		}
	case map[string]any:
		for k, e := range x {
			if strings.Contains(k, s) || xtHolds(e, s, n) {
				return true
			}
		}
	}
	return false
}

func TestXLogNeverCarriesSecrets(t *testing.T) {
	const pin = "7391"
	log := &xtLog{}
	// A sign-in on a bridge whose log is kept, at its most talkative.
	signIn := func(keys *xKeys) (*Bridge, *xtJB, *xLoginResult) {
		t.Helper()
		api := &xtAPI{prof: xtProf()}
		api.pk = xtPK(t, xtSelf, xtPublished(t, xtKeys().SigningKeyVersion, true))
		jb := &xtJB{}
		xtSeams(t, api, jb)
		b := NewBridge(t.TempDir())
		b.logger = zerolog.New(log).Level(zerolog.TraceLevel)
		res, rerr := b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies(), Keys: keys})
		if rerr != nil {
			t.Fatalf("login: %v", rerr.Message)
		}
		return b, jb, res.(*xLoginResult)
	}
	ask := func(what string, b *Bridge, p string) (*xLoginResult, *rpcErr) {
		t.Helper()
		res, rerr := b.XPasscode(context.Background(), xPasscodeParams{AccountID: xtSelf, Pin: xtPin(p)})
		r, _ := res.(*xLoginResult)
		if r != nil && r.Keys != nil {
			return r, rerr // the keys are the answer; they are checked against the log below
		}
		raw, _ := json.Marshal(map[string]any{"result": res, "error": rerr})
		var v any
		_ = json.Unmarshal(raw, &v)
		if xtHolds(v, pin, 7391) {
			t.Fatalf("%s: the answer repeats the passcode: %s", what, raw)
		}
		return r, rerr
	}

	// Wrong, the key service failing, the wrong shape, keys that don't load: the sign-in keeps waiting.
	b, jb, r := signIn(nil)
	if r.Status != "pin_required" {
		t.Fatalf("login result %+v", r)
	}
	jb.recErr = juiceboxgo.ErrInvalidPin(3)
	if r, rerr := ask("wrong", b, pin); rerr != nil || r.Status != "wrong_pin" {
		t.Fatalf("wrong: %+v %+v", r, rerr)
	}
	jb.recErr = juiceboxgo.ErrTransient
	if _, rerr := ask("no answer", b, pin); xtReason(rerr) != "xchat_unreachable" {
		t.Fatalf("no answer: %+v", rerr)
	}
	if _, rerr := ask("wrong shape", b, pin+"5"); rerr == nil || rerr.Code != -32602 {
		t.Fatalf("wrong shape: %+v", rerr)
	}
	jb.recErr, jb.secret = nil, make([]byte, 32)
	if _, rerr := ask("unusable", b, pin); xtReason(rerr) != "xchat_keys_unusable" {
		t.Fatalf("unusable: %+v", rerr)
	}
	// Right.
	jb.secret = xtRawSecret(t)
	if r, rerr := ask("right", b, pin); rerr != nil || r.Status != "success" || r.Keys == nil {
		t.Fatalf("right: %+v %+v", r, rerr)
	}
	// No guesses left, on a sign-in of its own.
	b, jb, _ = signIn(nil)
	jb.recErr = juiceboxgo.ErrInvalidPin(0)
	if r, rerr := ask("locked", b, pin); rerr != nil || r.Status != "locked" {
		t.Fatalf("locked: %+v %+v", r, rerr)
	}
	// A sign-in that brings its keys.
	if _, _, r := signIn(xtKeys()); r.Status != "success" || r.Xchat != "ready" {
		t.Fatalf("login with keys: %+v", r)
	}

	out := log.String()
	// The log kept is the connector's own, or nothing below proves anything.
	for _, line := range []string{"x chat passcode: wrong", "x chat passcode: no guesses left",
		"x chat passcode check didn't finish", "x chat keys recovered but unusable"} {
		if !strings.Contains(out, line) {
			t.Fatalf("no %q in the log kept:\n%s", line, out)
		}
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		var v any
		if err := json.Unmarshal([]byte(line), &v); err != nil {
			t.Fatalf("log line %q: %v", line, err)
		}
		if xtHolds(v, pin, 7391) {
			t.Fatalf("the passcode is in the log: %s", line)
		}
	}
	k, raw := xtKeys(), xtRawSecret(t)
	for what, secret := range map[string]string{
		"the auth_token cookie":     xtCookies()["auth_token"],
		"the ct0 cookie":            xtCookies()["ct0"],
		"the secret key":            strings.TrimRight(k.SecretKey, "="),
		"the signing key":           strings.TrimRight(k.SigningKey, "="),
		"the recovered secret":      base64.StdEncoding.EncodeToString(raw)[:40],
		"the recovered secret, hex": hex.EncodeToString(raw)[:40],
	} {
		if len(secret) < 8 {
			t.Fatalf("%s: nothing to look for", what)
		}
		if strings.Contains(out, secret) {
			t.Fatalf("%s is in the log", what)
		}
	}
}

// xtBodyRT answers every request with one status and body.
type xtBodyRT struct {
	status int
	body   string
}

func (f xtBodyRT) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: f.status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(f.body)), Request: r}, nil
}

// The library logs a refused or failed request's whole answer at error level (twittermeow/http.go,
// "Request failed" and "Request failed, retrying"). What X puts in an answer is X's to choose, so
// none of it reaches our log. Through the library's own request path, so a library update that
// renames those lines fails here.
func TestXAnswerBodiesStayOutOfTheLog(t *testing.T) {
	const marker = "invented-answer-body-7f3a"
	for name, status := range map[string]int{"refused": 403, "failed and tried again": 503} {
		t.Run(name, func(t *testing.T) {
			xtSeams(t, &xtAPI{}, &xtJB{})
			log := &xtLog{}
			b := NewBridge(t.TempDir())
			b.logger = zerolog.New(log).Level(zerolog.TraceLevel)
			c, rerr := b.newXConn(xtCookies(), "")
			if rerr != nil {
				t.Fatal(rerr.Message)
			}
			t.Cleanup(c.Stop)
			c.client.HTTP.Transport = xtBodyRT{status, `{"detail":"` + marker + `"}`}
			ctx, cancel := context.WithCancel(c.libLog.WithContext(context.Background()))
			// The failed one sleeps 3 s before its next try (the library's own pause): not waited
			// for. Cancelled, it ends at that try without another line.
			go func() {
				_, _, _ = c.client.MakeRequest(ctx, "https://x.invalid/invented", http.MethodGet, http.Header{}, nil, types.ContentTypeNone)
			}()
			deadline := time.Now().Add(5 * time.Second)
			for !strings.Contains(log.String(), "answer body not logged") {
				if time.Now().After(deadline) {
					cancel()
					t.Fatalf("the library's line never came, so nothing was tested. log: %s", log.String())
				}
				time.Sleep(5 * time.Millisecond)
			}
			cancel()
			if got := log.String(); strings.Contains(got, marker) || strings.Contains(got, "response_body") {
				t.Fatalf("X's answer is in the log: %s", got)
			}
		})
	}
}

// xtRedirectRT answers every request with a redirect.
type xtRedirectRT struct{ to string }

func (f xtRedirectRT) RoundTrip(r *http.Request) (*http.Response, error) {
	return &http.Response{StatusCode: http.StatusFound, Header: http.Header{"Location": {f.to}}, Body: io.NopCloser(strings.NewReader("")), Request: r}, nil
}

// At every sign-in the library loads a script X's page names with redirects turned off, follows
// the redirect by hand, and logs each hop as an error with the address ("Redirect attempted",
// twittermeow/http.go). Seen at both real sign-ins on 19 Dec 2026. It is a step going right: our
// log has no error for it and no address, and the caller still gets the redirect to follow.
// Through the library's own request path, so a library update that renames the line fails here.
func TestXExpectedRedirectIsNotAnError(t *testing.T) {
	const marker = "invented-redirect-target-51c9"
	xtSeams(t, &xtAPI{}, &xtJB{})
	log := &xtLog{}
	b := NewBridge(t.TempDir())
	b.logger = zerolog.New(log).Level(zerolog.TraceLevel)
	c, rerr := b.newXConn(xtCookies(), "")
	if rerr != nil {
		t.Fatal(rerr.Message)
	}
	t.Cleanup(c.Stop)
	c.client.HTTP.Transport = xtRedirectRT{"/" + marker}
	// What the library's own disableRedirects sets (client.go); it is not exported.
	c.client.HTTP.CheckRedirect = func(*http.Request, []*http.Request) error { return twittermeow.ErrRedirectAttempted }
	resp, _, err := c.client.MakeRequest(c.libLog.WithContext(context.Background()), "https://x.invalid/invented", http.MethodGet, http.Header{}, nil, types.ContentTypeNone)
	if !errors.Is(err, twittermeow.ErrRedirectAttempted) || resp == nil || resp.Header.Get("Location") != "/"+marker {
		t.Fatalf("the caller no longer gets the redirect to follow: %v", err)
	}
	got := log.String()
	if !strings.Contains(got, xRedirectLine) {
		t.Fatalf("the library's line never came, so nothing was tested. log: %s", got)
	}
	if strings.Contains(got, `"level":"error"`) || strings.Contains(got, "Redirect attempted") {
		t.Fatalf("the expected redirect is still logged as an error: %s", got)
	}
	if strings.Contains(got, marker) {
		t.Fatalf("the redirect's address is in the log: %s", got)
	}
}
