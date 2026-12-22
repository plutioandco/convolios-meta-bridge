package main

// X: media_ref strings (CONTRACT.md §2 download_media). A message's attachment carries one, the
// server stores it sealed, and download_media hands it back; xMediaParseRef turns it into what
// the download code switches on. Pure: no network, no logging. Three shapes:
//
//   - X Chat (encrypted): {"v":1,"t":"xchat","conv":"<a>:<b>|g<n>","hash":"…","kv":"…",
//     "key":{"sender":"…","msg":"…","att":"…"},"url":"https://…","mime":"…","name":"…"}
//     -> client.DownloadXChatMedia(ctx, conv, hash, kv, key, into) (media.go:464-494).
//   - legacy: {"v":1,"t":"legacy","url":"https://…","mime":"…","name":"…"} -> GET with the session.
//   - bare: "https://<X media host>/…", what the old paid API route stored (server sync/x.ts:251).
//
// Every value is checked on the way in and on the way out: DownloadXChatMedia builds its URL by
// concatenating conv and hash (media.go:484), so neither may carry "/" or "..", and a URL may only
// point at X's own media hosts. Errors are fixed strings and never quote the ref.

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
)

type xMediaKind int

const (
	xMediaXChat   xMediaKind = iota + 1 // encrypted X Chat attachment: DownloadXChatMedia
	xMediaLegacy                        // legacy attachment: GET URL with the session
	xMediaBareURL                       // a bare https URL the old paid API route stored
)

// xMediaRef is a parsed media_ref.
type xMediaRef struct {
	Kind           xMediaKind
	URL            string                    // legacy / bare: the media; X Chat: optional unencrypted fallback
	ConversationID string                    // X Chat form ("a:b" / "g123"), as the message named it
	MediaHashKey   string                    // X Chat only
	KeyVersion     string                    // X Chat only; "" = the conversation's latest key
	KeyInfo        *crypto.AttachmentKeyInfo // X Chat only; nil = media sealed with the conversation key itself
	Mime, Name     string                    // what we told the server (hints for the download answer)
}

const (
	xMediaRefMax  = 4096 // a ref longer than this is refused unread
	xMediaURLMax  = 2048
	xMediaNameMax = 255
	xMediaMimeMax = 100
	xMediaKeyMax  = 128
)

// xMediaHosts are X's own media hosts, exact (lower case). Nothing else is ever fetched.
var xMediaHosts = map[string]bool{
	"ton.twitter.com": true,
	"ton.x.com":       true,
	"pbs.twimg.com":   true,
	"video.twimg.com": true,
}

var (
	xMediaConvRe = regexp.MustCompile(`^(?:\d{1,20}:\d{1,20}|g\d{1,20})$`)
	xMediaHashRe = regexp.MustCompile(`^[A-Za-z0-9_.=+-]{1,512}$`)
	xMediaKVRe   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`)
	xMediaMimeRe = regexp.MustCompile(`^[a-z0-9][a-z0-9.+-]*/[a-z0-9][a-z0-9.+-]*$`)
)

var (
	errXMediaEmpty   = errors.New("x media_ref is empty")
	errXMediaTooLong = errors.New("x media_ref is too long")
	errXMediaShape   = errors.New("x media_ref has an unknown shape")
	errXMediaJSON    = errors.New("x media_ref is not valid json")
	errXMediaVersion = errors.New("x media_ref has an unknown version")
	errXMediaField   = errors.New("x media_ref has a field that doesn't belong")
	errXMediaURL     = errors.New("x media_ref url is not an https url on an x media host")
	errXMediaConv    = errors.New("x media_ref conversation id is not an x chat id")
	errXMediaHash    = errors.New("x media_ref media hash key is not valid")
	errXMediaKV      = errors.New("x media_ref key version is not valid")
	errXMediaKey     = errors.New("x media_ref attachment key info is not valid")
	errXMediaMime    = errors.New("x media_ref mime is not valid")
	errXMediaName    = errors.New("x media_ref name is not valid")
)

// xMediaWire is the JSON form; field order is the output order.
type xMediaWire struct {
	V    int            `json:"v"`
	T    string         `json:"t"`
	Conv string         `json:"conv,omitempty"`
	Hash string         `json:"hash,omitempty"`
	KV   string         `json:"kv,omitempty"`
	Key  *xMediaWireKey `json:"key,omitempty"`
	URL  string         `json:"url,omitempty"`
	Mime string         `json:"mime,omitempty"`
	Name string         `json:"name,omitempty"`
}

type xMediaWireKey struct {
	Sender string `json:"sender,omitempty"`
	Msg    string `json:"msg,omitempty"`
	Att    string `json:"att"`
}

// The keys each object may hold, exact case (encoding/json alone matches keys case-insensitively).
var (
	xMediaTopKeys = map[string]bool{"v": true, "t": true, "conv": true, "hash": true, "kv": true, "key": true, "url": true, "mime": true, "name": true}
	xMediaKeyKeys = map[string]bool{"sender": true, "msg": true, "att": true}
)

// xMediaBuildRef writes a media_ref. It refuses anything xMediaParseRef would refuse, so a ref we
// emit always parses back to the same value.
func xMediaBuildRef(r xMediaRef) (string, error) {
	if err := xMediaCheck(r); err != nil {
		return "", err
	}
	if r.Kind == xMediaBareURL {
		return r.URL, nil
	}
	w := xMediaWire{V: 1, URL: r.URL, Mime: r.Mime, Name: r.Name}
	if r.Kind == xMediaXChat {
		w.T, w.Conv, w.Hash, w.KV = "xchat", r.ConversationID, r.MediaHashKey, r.KeyVersion
		if r.KeyInfo != nil {
			w.Key = &xMediaWireKey{Sender: r.KeyInfo.SenderID, Msg: r.KeyInfo.MessageID, Att: r.KeyInfo.AttachmentID}
		}
	} else {
		w.T = "legacy"
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(w); err != nil {
		return "", errXMediaJSON
	}
	out := strings.TrimSuffix(buf.String(), "\n")
	if len(out) > xMediaRefMax {
		return "", errXMediaTooLong
	}
	return out, nil
}

// xMediaParseRef reads a media_ref strictly: one of the three shapes, every field checked,
// nothing unknown, nothing after the JSON value.
func xMediaParseRef(ref string) (xMediaRef, error) {
	switch {
	case ref == "":
		return xMediaRef{}, errXMediaEmpty
	case len(ref) > xMediaRefMax:
		return xMediaRef{}, errXMediaTooLong
	case ref[0] == '{':
		return xMediaParseJSON(ref)
	case strings.HasPrefix(ref, "https://"):
		r := xMediaRef{Kind: xMediaBareURL, URL: ref}
		if err := xMediaCheck(r); err != nil {
			return xMediaRef{}, err
		}
		return r, nil
	}
	return xMediaRef{}, errXMediaShape
}

func xMediaParseJSON(ref string) (xMediaRef, error) {
	if !utf8.ValidString(ref) {
		return xMediaRef{}, errXMediaJSON
	}
	// The shape first: encoding/json alone would let "URL", a key given twice or a null through.
	top, err := xMediaStrictKeys(ref)
	if err != nil {
		return xMediaRef{}, err
	}
	dec := json.NewDecoder(strings.NewReader(ref))
	dec.DisallowUnknownFields()
	var w xMediaWire
	if err := dec.Decode(&w); err != nil {
		return xMediaRef{}, errXMediaJSON
	}
	if w.V != 1 {
		return xMediaRef{}, errXMediaVersion
	}
	// A legacy ref has no X Chat fields at all, not even empty ones.
	if w.T == "legacy" && (top["conv"] || top["hash"] || top["kv"] || top["key"]) {
		return xMediaRef{}, errXMediaField
	}
	r := xMediaRef{URL: w.URL, ConversationID: w.Conv, MediaHashKey: w.Hash, KeyVersion: w.KV, Mime: w.Mime, Name: w.Name}
	switch w.T {
	case "xchat":
		r.Kind = xMediaXChat
	case "legacy":
		r.Kind = xMediaLegacy
	default:
		return xMediaRef{}, errXMediaShape
	}
	if w.Key != nil {
		if r.Kind != xMediaXChat {
			return xMediaRef{}, errXMediaField
		}
		r.KeyInfo = &crypto.AttachmentKeyInfo{SenderID: w.Key.Sender, MessageID: w.Key.Msg, AttachmentID: w.Key.Att}
	}
	if err := xMediaCheck(r); err != nil {
		return xMediaRef{}, err
	}
	return r, nil
}

// xMediaStrictKeys walks the JSON once and refuses what encoding/json lets through: a key in
// another case, a key given twice (the last would win), a null, anything nested other than
// "key", and data after the value. It returns the top-level keys that are there.
func xMediaStrictKeys(ref string) (map[string]bool, error) {
	dec := json.NewDecoder(strings.NewReader(ref))
	if t, err := dec.Token(); err != nil || t != json.Delim('{') {
		return nil, errXMediaJSON
	}
	top := map[string]bool{}
	for dec.More() {
		k, err := xMediaKeyToken(dec, xMediaTopKeys, top)
		if err != nil {
			return nil, err
		}
		if k != "key" {
			if err := xMediaScalarToken(dec); err != nil {
				return nil, err
			}
			continue
		}
		if t, err := dec.Token(); err != nil {
			return nil, errXMediaJSON
		} else if t != json.Delim('{') {
			return nil, errXMediaKey
		}
		nested := map[string]bool{}
		for dec.More() {
			if _, err := xMediaKeyToken(dec, xMediaKeyKeys, nested); err != nil {
				return nil, err
			}
			if err := xMediaScalarToken(dec); err != nil {
				return nil, err
			}
		}
		if _, err := dec.Token(); err != nil { // the nested "}"
			return nil, errXMediaJSON
		}
	}
	if _, err := dec.Token(); err != nil { // the closing "}"
		return nil, errXMediaJSON
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errXMediaJSON
	}
	return top, nil
}

// xMediaKeyToken reads one object key: a known name, exact case, not seen before.
func xMediaKeyToken(dec *json.Decoder, allowed, seen map[string]bool) (string, error) {
	t, err := dec.Token()
	if err != nil {
		return "", errXMediaJSON
	}
	k, ok := t.(string)
	if !ok {
		return "", errXMediaJSON
	}
	if !allowed[k] || seen[k] {
		return "", errXMediaField
	}
	seen[k] = true
	return k, nil
}

// xMediaScalarToken reads one value, which must be a string or a number.
func xMediaScalarToken(dec *json.Decoder) error {
	t, err := dec.Token()
	if err != nil {
		return errXMediaJSON
	}
	switch t.(type) {
	case string, float64:
		return nil
	}
	return errXMediaField
}

// xMediaCheck validates a ref value for its kind.
func xMediaCheck(r xMediaRef) error {
	if err := xMediaCheckHints(r.Mime, r.Name); err != nil {
		return err
	}
	switch r.Kind {
	case xMediaXChat:
		if !xMediaConvRe.MatchString(r.ConversationID) {
			return errXMediaConv
		}
		if !xMediaValidHash(r.MediaHashKey) {
			return errXMediaHash
		}
		if r.KeyVersion != "" && !xMediaKVRe.MatchString(r.KeyVersion) {
			return errXMediaKV
		}
		if r.KeyInfo != nil && !xMediaValidKeyInfo(r.KeyInfo) {
			return errXMediaKey
		}
		if r.URL != "" && !xMediaAllowedURL(r.URL) {
			return errXMediaURL
		}
		return nil
	case xMediaLegacy, xMediaBareURL:
		if r.ConversationID != "" || r.MediaHashKey != "" || r.KeyVersion != "" || r.KeyInfo != nil {
			return errXMediaField
		}
		if r.Kind == xMediaBareURL && (r.Mime != "" || r.Name != "") {
			return errXMediaField
		}
		if !xMediaAllowedURL(r.URL) {
			return errXMediaURL
		}
		return nil
	}
	return errXMediaShape
}

func xMediaCheckHints(mime, name string) error {
	if mime != "" && (len(mime) > xMediaMimeMax || !xMediaMimeRe.MatchString(mime)) {
		return errXMediaMime
	}
	if name != "" && (len(name) > xMediaNameMax || !utf8.ValidString(name) || xMediaHasControl(name)) {
		return errXMediaName
	}
	return nil
}

// xMediaValidHash: the hash ends DownloadXChatMedia's URL path, so it is one plain path segment.
func xMediaValidHash(h string) bool {
	return xMediaHashRe.MatchString(h) && !strings.Contains(h, "..") && h[0] != '.'
}

// xMediaValidKeyInfo: what the library can make a key from: a numeric sender that fits an int64
// and a message id (crypto/messagekeys.go:34-44). Less than that could never be opened.
func xMediaValidKeyInfo(k *crypto.AttachmentKeyInfo) bool {
	if !xDigitsRe.MatchString(k.SenderID) {
		return false
	}
	if _, err := strconv.ParseInt(k.SenderID, 10, 64); err != nil {
		return false
	}
	if k.MessageID == "" || len(k.MessageID) > xMediaKeyMax || !xMediaPrintable(k.MessageID) {
		return false
	}
	// AttachmentKeyInfo.Key refuses an empty attachment id (crypto/messagekeys.go:86-88).
	return k.AttachmentID != "" && len(k.AttachmentID) <= xMediaKeyMax && xMediaPrintable(k.AttachmentID)
}

// xMediaPrintable: visible ASCII only (0x21-0x7e).
func xMediaPrintable(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x21 || s[i] > 0x7e {
			return false
		}
	}
	return true
}

func xMediaHasControl(s string) bool {
	for _, r := range s {
		if xMediaControlRune(r) {
			return true
		}
	}
	return false
}

func xMediaControlRune(r rune) bool {
	return r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) || r == '\u2028' || r == '\u2029'
}

// xMediaAllowedURL: https, one of X's media hosts exactly, no port, no userinfo, no fragment,
// visible ASCII only, a path.
func xMediaAllowedURL(s string) bool {
	if s == "" || len(s) > xMediaURLMax || !strings.HasPrefix(s, "https://") || !xMediaPrintable(s) ||
		strings.ContainsAny(s, "#\\") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u.Scheme != "https" || u.Opaque != "" || u.User != nil || u.Fragment != "" ||
		strings.Contains(u.Host, ":") || u.Path == "" || u.Path == "/" {
		return false
	}
	return xMediaHosts[strings.ToLower(u.Host)]
}

// xMediaNormalizeURL turns a media URL X handed us into one we may store: "//host/…" and
// "http://" become https (like connector/msgconv.go normalizeMediaURL), then the host check.
// "" when it isn't one of X's media hosts.
func xMediaNormalizeURL(s string) string {
	s = strings.TrimSpace(s)
	switch {
	case strings.HasPrefix(s, "//"):
		s = "https:" + s
	case strings.HasPrefix(strings.ToLower(s), "http://"):
		s = "https://" + s[len("http://"):]
	case strings.HasPrefix(strings.ToLower(s), "https://"):
		s = "https://" + s[len("https://"):]
	}
	if !xMediaAllowedURL(s) {
		return ""
	}
	return s
}

// xMediaPickURL is the first candidate that normalises to an allowed URL, "" if none.
func xMediaPickURL(candidates ...string) string {
	for _, c := range candidates {
		if u := xMediaNormalizeURL(c); u != "" {
			return u
		}
	}
	return ""
}

// xMediaCleanName makes a file name X gave us fit a ref: control characters dropped, cut to
// xMediaNameMax bytes on a character boundary. "" stays "".
func xMediaCleanName(name string) string {
	name = strings.ToValidUTF8(name, "")
	var b strings.Builder
	for _, r := range name {
		if xMediaControlRune(r) {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > xMediaNameMax {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}
