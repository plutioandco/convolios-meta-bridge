package main

// The encrypted download (x_chat_media.go) through download_media's own entry: what opens, where
// the session's cookie goes, and what is refused before X is asked at all. The transport is a
// fake: nothing here reaches the network.

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
)

const (
	xdHash   = "hashINVENTED_1"
	xdCookie = "auth_token=INVENTED; ct0=CSRF-INVENTED"
	xdCSRF   = "CSRF-INVENTED"
)

// xdFix is a connector with keys, one conversation key (version 1) for xtThread's chat, and a
// fake transport.
type xdFix struct {
	c    *xConn
	rt   *xtDL
	tr   http.RoundTripper // what downloads go through (rt unless a test swaps it)
	conv string
	key  []byte
}

func xdConn(t *testing.T, keyless bool) *xdFix {
	t.Helper()
	c, _, _, _, _ := xcConn(t, keyless)
	f := &xdFix{c: c, rt: &xtDL{}, conv: xchatConvID(xtThread)}
	f.tr = f.rt
	oldT, oldA := xChatTransport, xChatDLAuth
	xChatTransport = func(*xConn) http.RoundTripper { return f.tr }
	xChatDLAuth = func(*xConn) (http.Header, string, string) {
		return http.Header{"User-Agent": {"UA-INVENTED"}}, xdCookie, xdCSRF
	}
	t.Cleanup(func() { xChatTransport, xChatDLAuth = oldT, oldA })
	f.key = f.putKey(t, f.conv, "1", 1)
	return f
}

// putKey stores an invented 32-byte key for conv and returns it.
func (f *xdFix) putKey(t *testing.T, conv, version string, seed byte) []byte {
	t.Helper()
	k := bytes.Repeat([]byte{seed}, 32)
	if err := f.c.store.PutConversationKey(context.Background(), &crypto.ConversationKey{
		ConversationID: conv, KeyVersion: version, Key: k, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	return k
}

func xdSeal(t *testing.T, data, key []byte) []byte {
	t.Helper()
	out, err := crypto.SecretstreamEncrypt(data, key)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func xdRef(t *testing.T, r xMediaRef) string {
	t.Helper()
	r.Kind = xMediaXChat
	if r.MediaHashKey == "" {
		r.MediaHashKey = xdHash
	}
	ref, err := xMediaBuildRef(r)
	if err != nil {
		t.Fatal(err)
	}
	return ref
}

func (f *xdFix) asked() []*http.Request {
	f.rt.mu.Lock()
	defer f.rt.mu.Unlock()
	return append([]*http.Request(nil), f.rt.reqs...)
}

// xdQuiet: an error text never names where the file is (no URL, no hash, no conversation).
func xdQuiet(t *testing.T, f *xdFix, err error) {
	t.Helper()
	if err == nil {
		return
	}
	for _, s := range []string{"://", "ton.", "twimg", xdHash, f.conv, "INVENTED", "evil"} {
		if strings.Contains(err.Error(), s) {
			t.Fatalf("the error names %q: %v", s, err)
		}
	}
}

// xdHang never answers: it ends when the request's own time is up.
type xdHang struct{ asked chan struct{} }

func (h xdHang) RoundTrip(r *http.Request) (*http.Response, error) {
	h.asked <- struct{}{}
	<-r.Context().Done()
	return nil, r.Context().Err()
}

func TestXChatDownloadOpens(t *testing.T) {
	t.Run("with the conversation key", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, f.key)) }
		blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1", Mime: "image/png", Name: "a.png"}))
		if err != nil || !bytes.Equal(blob.Data, xtPNG) || blob.Mime != "image/png" || blob.Name != "a.png" {
			t.Fatalf("blob %+v, err %v", blob, err)
		}
		reqs := f.asked()
		if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].URL.String() != "https://ton.x.com/i/ton/data/xchat_media/"+f.conv+"/"+xdHash {
			t.Fatalf("asked %d, first %v", len(reqs), reqs[0].URL)
		}
		h := reqs[0].Header
		if h.Get("Cookie") != xdCookie || h.Get("X-Csrf-Token") != xdCSRF || h.Get("Authorization") != twittermeow.BearerToken || h.Get("User-Agent") != "UA-INVENTED" {
			t.Fatalf("X's own host did not get the session: %v", h)
		}
	})
	t.Run("with the attachment's own key", func(t *testing.T) {
		f := xdConn(t, false)
		info := &crypto.AttachmentKeyInfo{SenderID: xtOther, MessageID: "1800000000000000100", AttachmentID: "att-1"}
		own, err := info.Key(f.key)
		if err != nil || bytes.Equal(own, f.key) {
			t.Fatalf("attachment key: %v", err)
		}
		body := xdSeal(t, xtPNG, own)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, body) }
		blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1", KeyInfo: info}))
		if err != nil || !bytes.Equal(blob.Data, xtPNG) || blob.Mime != "image/png" {
			t.Fatalf("blob %+v, err %v", blob, err)
		}
		// The same file sealed with the conversation key itself does not open with this ref.
		body = xdSeal(t, xtPNG, f.key)
		if _, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1", KeyInfo: info})); err == nil {
			t.Fatal("a file sealed with another key opened")
		}
	})
	t.Run("the newest key when the ref names none", func(t *testing.T) {
		f := xdConn(t, false)
		newest := f.putKey(t, f.conv, "2", 7)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, newest)) }
		blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv}))
		if err != nil || !bytes.Equal(blob.Data, xtPNG) {
			t.Fatalf("blob %+v, err %v", blob, err)
		}
	})
	t.Run("a group we hold a key of", func(t *testing.T) {
		f := xdConn(t, false)
		k := f.putKey(t, "g"+xtGroup, "1", 9)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, k)) }
		blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: "g" + xtGroup, KeyVersion: "1"}))
		if err != nil || !bytes.Equal(blob.Data, xtPNG) || len(f.asked()) != 1 {
			t.Fatalf("blob %+v, err %v, asked %d", blob, err, len(f.asked()))
		}
	})
}

// The session's cookie, csrf token and authorization go to X's own two hosts and nowhere else,
// a redirect included.
func TestXChatDownloadCookieStaysOnX(t *testing.T) {
	for _, tc := range []struct {
		name, to string
		session  bool
	}{
		{"to the picture host", "https://pbs.twimg.com/media/invented.jpg", false},
		{"to the video host", "https://video.twimg.com/invented.mp4", false},
		{"to X's other own host", "https://ton.twitter.com/i/ton/data/invented", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := xdConn(t, false)
			body := xdSeal(t, xtPNG, f.key)
			f.rt.h = func(r *http.Request) *http.Response {
				if r.URL.Hostname() == "ton.x.com" {
					return xtResp(302, nil, "Location", tc.to)
				}
				return xtResp(200, body)
			}
			blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"}))
			if err != nil || !bytes.Equal(blob.Data, xtPNG) {
				t.Fatalf("blob %+v, err %v", blob, err)
			}
			reqs := f.asked()
			if len(reqs) != 2 || reqs[1].URL.String() != tc.to {
				t.Fatalf("asked %d", len(reqs))
			}
			h := reqs[1].Header
			got := h.Get("Cookie") != "" || h.Get("X-Csrf-Token") != "" || h.Get("Authorization") != "" || h.Get("X-Twitter-Auth-Type") != ""
			whole := h.Get("Cookie") == xdCookie && h.Get("X-Csrf-Token") == xdCSRF && h.Get("Authorization") == twittermeow.BearerToken
			if tc.session && !whole {
				t.Fatalf("X's own host lost the session after a redirect: %v", h)
			}
			if !tc.session && got {
				t.Fatalf("the session went to %s: %v", reqs[1].URL.Hostname(), h)
			}
			if h.Get("User-Agent") != "UA-INVENTED" {
				t.Fatalf("the redirect lost the browser's headers: %v", h)
			}
		})
	}
}

// A redirect is followed only to X's four media hosts, over https, on the default port.
func TestXChatDownloadRedirectRefused(t *testing.T) {
	for name, to := range map[string]string{
		"off X":              "https://evil.example/invented",
		"a look-alike host":  "https://ton.x.com.evil.example/invented",
		"plain http":         "http://pbs.twimg.com/invented",
		"another port":       "https://pbs.twimg.com:8443/invented",
		"a name in the link": "https://evil@pbs.twimg.com/invented",
		"not a web link":     "ftp://pbs.twimg.com/invented",
	} {
		t.Run(name, func(t *testing.T) {
			f := xdConn(t, false)
			f.rt.h = func(*http.Request) *http.Response { return xtResp(302, nil, "Location", to) }
			_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"}))
			if !errors.Is(err, errXChatDLHost) || len(f.asked()) != 1 {
				t.Fatalf("err %v, asked %d", err, len(f.asked()))
			}
			xdQuiet(t, f, err)
		})
	}
	t.Run("round and round", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response {
			return xtResp(302, nil, "Location", "https://ton.x.com/i/ton/data/invented")
		}
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"}))
		if !errors.Is(err, errXChatDLRedirect) || len(f.asked()) != 4 {
			t.Fatalf("err %v, asked %d (the first and 3 redirects at most)", err, len(f.asked()))
		}
		xdQuiet(t, f, err)
	})
}

// What X answers wrong ends as one fixed error, and none of them says where the file is.
func TestXChatDownloadFails(t *testing.T) {
	ref := func(t *testing.T, f *xdFix) string {
		return xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"})
	}
	t.Run("not found", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(404, []byte("https://ton.x.com/INVENTED not here")) }
		_, err := f.c.DownloadMedia(context.Background(), ref(t, f))
		if err == nil || !strings.Contains(err.Error(), "HTTP 404") || len(f.asked()) != 1 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
		xdQuiet(t, f, err)
	})
	t.Run("the network fails", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.err = errors.New("dial https://ton.x.com/INVENTED: refused")
		_, err := f.c.DownloadMedia(context.Background(), ref(t, f))
		if err == nil || len(f.asked()) != 1 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
		xdQuiet(t, f, err)
	})
	t.Run("a body that does not open", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, bytes.Repeat([]byte{3}, 32))) }
		blob, err := f.c.DownloadMedia(context.Background(), ref(t, f))
		if err == nil || blob != nil {
			t.Fatalf("blob %+v, err %v", blob, err)
		}
		xdQuiet(t, f, err)
	})
	t.Run("a body that is not sealed at all", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xtPNG) }
		if blob, err := f.c.DownloadMedia(context.Background(), ref(t, f)); err == nil || blob != nil {
			t.Fatalf("blob %+v, err %v", blob, err)
		}
	})
	t.Run("no key of that version", func(t *testing.T) {
		f := xdConn(t, false)
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "5"}))
		var ns *notSent
		if !errors.As(err, &ns) || ns.reason != "x_encrypted_needs_passcode" || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
	})
	t.Run("X never answers", func(t *testing.T) {
		f := xdConn(t, false)
		hang := xdHang{asked: make(chan struct{}, 4)}
		f.tr = hang
		xChatPace.downloadTimeout = 80 * time.Millisecond
		start := time.Now()
		_, err := f.c.DownloadMedia(context.Background(), ref(t, f))
		if d := time.Since(start); err == nil || d < 60*time.Millisecond || d > 3*time.Second {
			t.Fatalf("err %v after %v", err, d)
		}
		if len(hang.asked) != 1 {
			t.Fatalf("asked %d times", len(hang.asked))
		}
		xdQuiet(t, f, err)
	})
}

// A file larger than the cap is refused, whether X says its size first or not.
func TestXChatDownloadTooBig(t *testing.T) {
	for _, declared := range []bool{true, false} {
		name := "X says the size"
		if !declared {
			name = "X says no size"
		}
		t.Run(name, func(t *testing.T) {
			f := xdConn(t, false)
			body := xdSeal(t, xtPNG, f.key)
			xChatPace.mediaMax = int64(len(body)) - 1
			f.rt.h = func(*http.Request) *http.Response {
				r := xtResp(200, body)
				if !declared {
					r.ContentLength = -1
				}
				return r
			}
			_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"}))
			if !errors.Is(err, errXChatDLTooBig) {
				t.Fatalf("err %v", err)
			}
			// Exactly at the cap it opens.
			xChatPace.mediaMax = int64(len(body))
			if blob, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"})); err != nil || !bytes.Equal(blob.Data, xtPNG) {
				t.Fatalf("at the cap: blob %+v, err %v", blob, err)
			}
		})
	}
}

// Refused before X is asked: no keys of our own, a chat that is not ours, a group we left, a
// connector that is stopping.
func TestXChatDownloadRefusedUnasked(t *testing.T) {
	t.Run("no keys of our own", func(t *testing.T) {
		f := xdConn(t, true) // holds the chat's key all the same
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, f.key)) }
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"}))
		var ns *notSent
		if !errors.As(err, &ns) || ns.reason != "x_encrypted_needs_passcode" || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
	})
	t.Run("a chat between two other people", func(t *testing.T) {
		f := xdConn(t, false)
		conv := xtOther + ":1800000000000000004"
		k := f.putKey(t, conv, "1", 5)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, k)) }
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: conv, KeyVersion: "1"}))
		if err == nil || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
	})
	t.Run("a group we left", func(t *testing.T) {
		f := xdConn(t, false)
		k := f.putKey(t, "g"+xtGroup, "1", 9)
		f.c.mu.Lock()
		f.c.convs[xtGroup] = &xConvInfo{ID: xtGroup, Member: false}
		f.c.mu.Unlock()
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, k)) }
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: "g" + xtGroup, KeyVersion: "1"}))
		if err == nil || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
	})
	t.Run("a group we know nothing of", func(t *testing.T) {
		f := xdConn(t, false)
		_, err := f.c.DownloadMedia(context.Background(), xdRef(t, xMediaRef{ConversationID: "g" + xtGroup, KeyVersion: "1"}))
		if err == nil || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
	})
	t.Run("stopping", func(t *testing.T) {
		f := xdConn(t, false)
		f.rt.h = func(*http.Request) *http.Response { return xtResp(200, xdSeal(t, xtPNG, f.key)) }
		f.c.stopping.Store(true)
		ref := xdRef(t, xMediaRef{ConversationID: f.conv, KeyVersion: "1"})
		_, err := f.c.DownloadMedia(context.Background(), ref)
		var ns *notSent
		if !errors.As(err, &ns) || ns.reason != "not_connected" || len(f.asked()) != 0 {
			t.Fatalf("err %v, asked %d", err, len(f.asked()))
		}
		// The encrypted download's own check as well, not only the entry's before it.
		r, perr := xMediaParseRef(ref)
		if perr != nil {
			t.Fatal(perr)
		}
		_, err = f.c.xchat.download(context.Background(), r)
		var ns2 *notSent
		if !errors.As(err, &ns2) || ns2.reason != "not_connected" || len(f.asked()) != 0 {
			t.Fatalf("the download itself: err %v, asked %d", err, len(f.asked()))
		}
	})
}

// The hash is one path segment of the link we ask: dots that would walk the path are refused
// when the ref is read, before anything else.
func TestXChatDownloadHashIsOneSegment(t *testing.T) {
	f := xdConn(t, false)
	for _, hash := range []string{".", "..", ".hidden", "a..b", "a/b", "a%2Fb", "a?b", "a#b", ""} {
		if xMediaValidHash(hash) {
			t.Fatalf("hash %q passed", hash)
		}
		ref := `{"v":1,"t":"xchat","conv":"` + f.conv + `","hash":"` + hash + `","kv":"1"}`
		if _, err := f.c.DownloadMedia(context.Background(), ref); err == nil || len(f.asked()) != 0 {
			t.Fatalf("hash %q: err %v, asked %d", hash, err, len(f.asked()))
		}
	}
	for _, hash := range []string{"abcDEF_123-x.y=", "a.b", "A+b="} {
		if !xMediaValidHash(hash) {
			t.Fatalf("hash %q refused", hash)
		}
	}
}
