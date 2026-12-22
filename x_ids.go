package main

// X: the pure pieces every transport shares. Ids (CONTRACT.md §1), the browser fingerprint,
// the cookie jar, and how an X error maps to a status. No network here.
//
// Id rules, because they are what keeps old history free of duplicates:
//   - thread ids are always the legacy REST form: 1:1 = "<low>-<high>" (numeric order), group =
//     bare digits. X Chat names the same chats "low:high" (or "high:low") and "g<digits>"
//     (connector/ids.go:61-87; research/D-id-equality.md), so both are mapped on the way in.
//   - every id that points at a message is "x:" + the X id (legacy snowflake or X Chat sequence id).

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xDefaultUA is the login window's user agent (src-tauri commands.rs LOGIN_WEBVIEW_USER_AGENT).
// The server doesn't send one today, and the library's own default is Linux Chrome 141
// (headers.go:12-19), which would not match the browser the cookies came from.
const xDefaultUA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/138.0.0.0 Safari/537.36"

var xDigitsRe = regexp.MustCompile(`^\d{1,20}$`)

// xBrowserHeaders is the fingerprint handed to the library: the given UA (or the login
// window's) with matching Chrome client hints, like liBrowserHeaders.
func xBrowserHeaders(ua string) twittermeow.BrowserHeaders {
	ua = strings.TrimSpace(ua)
	if ua == "" {
		ua = xDefaultUA
	}
	major := "138"
	if m := liChromeRe.FindStringSubmatch(ua); m != nil {
		major = m[1]
	}
	return twittermeow.BrowserHeaders{
		UserAgent:      ua,
		SecCHUserAgent: fmt.Sprintf(`"Not)A;Brand";v="8", "Chromium";v="%s", "Google Chrome";v="%s"`, major, major),
		SecCHPlatform:  `"macOS"`,
		SecCHMobile:    "?0",
	}
}

// xCookieJar cleans the cookies the login window hands over. Every cookie goes in the jar (the
// page load and X's API want twid, kdt, guest_id ... as a browser would send them); only
// auth_token and ct0 are required. A value that couldn't be a cookie (";", control characters)
// is dropped rather than sent. One pair of surrounding double quotes is removed first (X sets
// twid as `"u=123"`): Go's cookie parser does the same (net/http parseCookieValue), so the jar
// matches what the library keeps after a response, and GetCurrentUserID (client.go:394-400),
// which doesn't strip quotes, reads the right id.
func xCookieJar(raw map[string]string) (map[string]string, error) {
	jar := make(map[string]string, len(raw))
	for k, v := range raw {
		k, v = strings.TrimSpace(k), strings.TrimSpace(v)
		if len(v) >= 2 && v[0] == '"' && v[len(v)-1] == '"' {
			v = v[1 : len(v)-1]
		}
		if k == "" || v == "" || !xCookieSafe(k) || !xCookieSafe(v) || strings.ContainsAny(k, "= ") {
			continue
		}
		jar[k] = v
	}
	if jar["auth_token"] == "" || jar["ct0"] == "" {
		return nil, errors.New("x needs the auth_token and ct0 cookies")
	}
	return jar, nil
}

func xCookieSafe(s string) bool {
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == ';' || r == ',' || r == '"' || r == '\\' {
			return false
		}
	}
	return true
}

// xTwidAccount is the account id the twid cookie names ("u=123" / "u%3D123"), "" if none.
func xTwidAccount(jar map[string]string) string {
	v := strings.Trim(jar["twid"], `"`)
	v = strings.TrimPrefix(strings.TrimPrefix(v, "u%3D"), "u=")
	if !xDigitsRe.MatchString(v) {
		return ""
	}
	return v
}

// xThreadID turns any form X uses for a conversation into ours: "a:b" or "a-b" -> "<low>-<high>",
// "g123" -> "123", digits stay. Anything else comes back unchanged (and fails xValidThread).
func xThreadID(conv string) string {
	conv = strings.TrimSpace(conv)
	if len(conv) > 1 && conv[0] == 'g' && xDigitsRe.MatchString(conv[1:]) {
		return conv[1:]
	}
	if xDigitsRe.MatchString(conv) {
		return conv
	}
	sep := strings.IndexAny(conv, ":-")
	if sep <= 0 {
		return conv
	}
	a, b := conv[:sep], conv[sep+1:]
	if !xDigitsRe.MatchString(a) || !xDigitsRe.MatchString(b) {
		return conv
	}
	if methods.CompareSnowflake(a, b) > 0 {
		a, b = b, a
	}
	return a + "-" + b
}

// xValidThread says whether id is one of our thread ids (legacy form, already normalised).
func xValidThread(id string) bool {
	if xDigitsRe.MatchString(id) {
		return true
	}
	a, b, ok := strings.Cut(id, "-")
	return ok && xDigitsRe.MatchString(a) && xDigitsRe.MatchString(b) && methods.CompareSnowflake(a, b) <= 0
}

// xIsGroup says whether a thread id (ours) is a group.
func xIsGroup(thread string) bool { return xDigitsRe.MatchString(thread) }

// xchatConvID is the X Chat id for one of our thread ids: "low-high" -> "low:high",
// digits -> "g<digits>". X Chat's canonical 1:1 form is min:max (research/D-id-equality.md);
// the library also matches either order (connector/ids.go ParseConversationID).
func xchatConvID(thread string) string {
	if xDigitsRe.MatchString(thread) {
		return "g" + thread
	}
	return strings.Replace(thread, "-", ":", 1)
}

// xOtherParty is the other user of a 1:1 thread, "" for groups or a thread we aren't in.
func xOtherParty(thread, self string) string {
	a, b, ok := strings.Cut(thread, "-")
	if !ok {
		return ""
	}
	switch self {
	case a:
		return b
	case b:
		return a
	}
	return ""
}

// xDMThread is the 1:1 thread between two users.
func xDMThread(a, b string) string { return xThreadID(a + "-" + b) }

func xExternalID(id string) string {
	if id == "" {
		return ""
	}
	return "x:" + id
}

// xParseExternalID strips the "x:" prefix; a bare id is accepted as it is.
func xParseExternalID(s string) string { return strings.TrimPrefix(strings.TrimSpace(s), "x:") }

// ─── errors ────────────────────────────────────────────────────────────────

type xErrKind int

const (
	xErrOther       xErrKind = iota
	xErrToken                // 32 only: the cookies are dead (a code-less 401/403 is xErrOther)
	xErrSuspended            // 63
	xErrLocked               // 326, redirected to /account/access
	xErrNotActive            // 141: on the session it's a restriction; on a legacy DM call it means "X Chat only"
	xErrRateLimited          // 88, HTTP 429, Cloudflare 1015, the library's own pre-send check
)

var xHTTPStatusRe = regexp.MustCompile(`HTTP (\d{3})\b`)

// xHTTPStatus is the HTTP status an error carries: TwitterErrors.StatusCode when set, else the
// "HTTP nnn" the library writes into its error strings (http.go:260-276), 0 if neither.
func xHTTPStatus(err error) int {
	var te *twittermeow.TwitterErrors
	if errors.As(err, &te) && te != nil && te.StatusCode != 0 {
		return te.StatusCode
	}
	if err == nil {
		return 0
	}
	var q xQuiet
	if errors.As(err, &q) {
		err = q.err // its own text is xErrDetail's; the status is in the real one's
	}
	if m := xHTTPStatusRe.FindStringSubmatch(err.Error()); m != nil {
		n, _ := strconv.Atoi(m[1])
		return n
	}
	return 0
}

// xCode is the first X error code an error carries, 0 if none. X Chat's GraphQL answers carry
// the same numbers (response.XChatGraphQLError matches the library's coded errors by them).
func xCode(err error) int {
	var te twittermeow.TwitterError
	if errors.As(err, &te) {
		return te.Code
	}
	var ge response.XChatGraphQLError
	if errors.As(err, &ge) {
		return ge.Code
	}
	return 0
}

const xRateLimitDefault = 5 * time.Minute

// xClassify maps an X error to what the user sees. until is when a rate limit lifts (the
// library's RateLimitError reset when it has one, else five minutes on). code is the X error
// code (or the HTTP status when X gave none), for a short detail string.
//
// Only X's code 32 means the cookies are dead. A bare HTTP 401 or 403 with no X code is NOT:
// the X Chat websocket dial answers "dial failed with HTTP 401/403" as a routine cue to fetch
// a new token (twittermeow/websocket.go:397-400), and the reference treats only code 32 as
// permanent (polling.go:92, websocket.go:156, connector/client.go:277; IsAuthError,
// errors.go:125-132, is code-based only). So a code-less 401/403 is xErrOther: back off and
// retry, the status stays "waiting", never token_invalidated. xErrDetail still says x_http_401.
//
// Order matters: a 401 that carries 32 and 141 is still a dead token; 326 wins over 63 the way
// the reference login maps it (connector/login.go:420-441). 353 (csrf mismatch) and a Cloudflare
// challenge are left as xErrOther: the contract has no status for them, so they are -32000 at
// login and "waiting disconnected" at runtime.
func xClassify(err error, now time.Time) (kind xErrKind, code int, until time.Time) {
	if err == nil {
		return xErrOther, 0, time.Time{}
	}
	status := xHTTPStatus(err)
	code = xCode(err)
	if code == 0 {
		code = status
	}
	switch {
	case errors.Is(err, twittermeow.ErrCouldNotAuthenticate):
		return xErrToken, code, time.Time{}
	case errors.Is(err, twittermeow.ErrAccountTemporarilyLocked) || errors.Is(err, twittermeow.ErrAccountAccessRequired):
		if code == 0 {
			code = 326
		}
		return xErrLocked, code, time.Time{}
	case errors.Is(err, twittermeow.ErrUserSuspended):
		return xErrSuspended, code, time.Time{}
	case errors.Is(err, twittermeow.ErrRatelimitExceeded) || status == 429:
		until = now.Add(xRateLimitDefault)
		var rl twittermeow.RateLimitError
		if errors.As(err, &rl) && rl.Reset.After(now) {
			until = rl.Reset
		}
		if code == 0 {
			code = 88
		}
		return xErrRateLimited, code, until
	case errors.Is(err, twittermeow.ErrNotActive):
		return xErrNotActive, code, time.Time{}
	}
	return xErrOther, code, time.Time{}
}

// xErrDetail is a short, safe description of an X error for logs and status details: never the
// raw error text, which can quote X's response body (http.go:271-273).
func xErrDetail(err error) string {
	if err == nil {
		return ""
	}
	if c := xCode(err); c != 0 {
		return "x_error_" + strconv.Itoa(c)
	}
	if s := xHTTPStatus(err); s != 0 {
		return "x_http_" + strconv.Itoa(s)
	}
	switch {
	case errors.Is(err, twittermeow.ErrCloudflareChallenge):
		return "x_cloudflare_challenge"
	case errors.Is(err, twittermeow.ErrAccountAccessRequired):
		return "x_account_access"
	case errors.Is(err, twittermeow.ErrXChatMediaSizeUnsupported):
		return "x_media_size"
	case errors.Is(err, errXNoAccount):
		return "x_no_account"
	}
	var sf twittermeow.XChatSendFailure
	if errors.As(err, &sf) {
		return "x_send_failure_" + strconv.Itoa(int(sf.Type))
	}
	return "x_failed"
}

// xQuiet is an X error on its way back into the library, which logs what our handlers return to
// it (xchat_processor.go:688 the gap repair, websocket.go:206-248 the catch-up). Its text is
// xErrDetail's, so X's words stay out of those lines (real X, 19 Dec 2026: a 422 answer was
// printed whole). errors.Is and errors.As still reach the real error, ours and the library's.
type xQuiet struct{ err error }

func (e xQuiet) Error() string { return xErrDetail(e.err) }
func (e xQuiet) Unwrap() error { return e.err }

var errXNoAccount = errors.New("x didn't say which account these cookies belong to")
