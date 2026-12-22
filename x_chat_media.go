// X Chat media download: fetch one encrypted attachment and open it with the conversation key.
//
// Not the library's DownloadXChatMedia: that one logs the URL and media hash at info, follows
// any redirect with the session cookie, and reads an unbounded body. Here: one GET to
// https://ton.x.com/i/ton/data/xchat_media/<conversation>/<hash> (the library's URL, headers
// as the library's), a redirect followed only to X's four media hosts (at most 3), the session
// cookie and csrf only ever sent to ton.x.com / ton.twitter.com, the body capped at
// xChatPace.mediaMax, nothing about the file logged.
package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
)

const xChatMediaBase = "https://ton.x.com/i/ton/data/xchat_media/"

// xChatCookieHosts get the session cookie and csrf header. The other two media hosts
// (pbs.twimg.com, video.twimg.com) get neither.
var xChatCookieHosts = map[string]bool{"ton.x.com": true, "ton.twitter.com": true}

// xChatTransport is the round tripper downloads go through: the library client's (browser TLS
// and the account's proxy). A var so tests use a fake and never the network.
var xChatTransport = func(c *xConn) http.RoundTripper {
	if c == nil || c.client == nil || c.client.HTTP == nil {
		return nil
	}
	return c.client.HTTP.Transport
}

// xChatDLAuth is what a download to X's own host carries: the library's base headers (user
// agent, client hints), the cookie string and the csrf token (the ct0 cookie). A var for tests.
var xChatDLAuth = func(c *xConn) (base http.Header, cookie, csrf string) {
	if c == nil || c.client == nil {
		return http.Header{}, "", ""
	}
	return c.client.GetBaseHeaders(), c.client.GetCookieString(), c.client.GetCookies()["ct0"]
}

var (
	errXChatDLHost     = errors.New("x chat media: not an X media host")
	errXChatDLRedirect = errors.New("x chat media: too many redirects")
	errXChatDLTooBig   = errors.New("x chat media: file too large")
)

// download fetches and decrypts one X Chat attachment. ref is already parsed (xMediaParseRef).
func (x *xChat) download(ctx context.Context, ref xMediaRef) (*MediaBlob, error) {
	if x.keyless() {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted media and no X Chat keys")}
	}
	if x.c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	if ref.Kind != xMediaXChat {
		return nil, errors.New("x chat media: not an X Chat media ref")
	}
	if err := xMediaCheck(ref); err != nil {
		return nil, err
	}
	if strings.Trim(ref.MediaHashKey, ".") == "" {
		return nil, errXMediaHash // "." or ".." would walk the URL path
	}
	if !x.member(xThreadID(ref.ConversationID)) {
		return nil, errors.New("x chat media: not a conversation of this account")
	}

	var key *crypto.ConversationKey
	var err error
	if ref.KeyVersion != "" {
		key, err = x.c.store.GetConversationKey(ctx, ref.ConversationID, ref.KeyVersion)
	} else {
		key, err = x.c.store.GetLatestConversationKey(ctx, ref.ConversationID)
	}
	if err != nil || key == nil || len(key.Key) == 0 {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no key for this media")}
	}
	mediaKey, err := ref.KeyInfo.Key(key.Key) // nil KeyInfo: sealed with the conversation key itself
	if err != nil || len(mediaKey) == 0 {
		return nil, errors.New("x chat media: attachment key does not open")
	}

	ctx, cancel := context.WithTimeout(ctx, xChatPace.downloadTimeout)
	defer cancel()
	enc, err := x.fetch(ctx, xChatMediaBase+ref.ConversationID+"/"+ref.MediaHashKey)
	if err != nil {
		return nil, err
	}
	var out bytes.Buffer
	if _, err := crypto.SecretstreamDecrypt(bytes.NewReader(enc), mediaKey, &out); err != nil {
		return nil, errors.New("x chat media: does not decrypt")
	}
	data := out.Bytes()
	mime := ref.Mime
	if mime == "" {
		mime = http.DetectContentType(data)
	}
	return &MediaBlob{Data: data, Mime: mime, Name: ref.Name}, nil
}

// fetch GETs one URL on X's media hosts and gives the (still encrypted) body, at most
// xChatPace.mediaMax bytes.
func (x *xChat) fetch(ctx context.Context, u string) ([]byte, error) {
	if !xMediaAllowedURL(u) {
		return nil, errXChatDLHost
	}
	rt := xChatTransport(x.c)
	if rt == nil {
		return nil, &notSent{reason: "not_connected", err: errors.New("x client not ready")}
	}
	base, cookie, csrf := xChatDLAuth(x.c)
	setHeaders := func(req *http.Request) {
		h := base.Clone()
		if h == nil {
			h = http.Header{}
		}
		h.Set("accept", "*/*")
		h.Set("origin", "https://x.com")
		h.Set("referer", "https://x.com/")
		if xChatCookieHosts[strings.ToLower(req.URL.Hostname())] {
			h.Set("authorization", twittermeow.BearerToken)
			if csrf != "" {
				h.Set("x-csrf-token", csrf)
				h.Set("x-twitter-auth-type", "OAuth2Session")
			}
			if cookie != "" {
				h.Set("cookie", cookie)
			}
		}
		req.Header = h
	}
	hc := &http.Client{
		Transport: rt,
		Timeout:   xChatPace.downloadTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > 3 {
				return errXChatDLRedirect
			}
			if req.URL.Scheme != "https" || !xMediaHosts[strings.ToLower(req.URL.Hostname())] || req.URL.Port() != "" || req.URL.User != nil {
				return errXChatDLHost
			}
			setHeaders(req) // rebuilt for the new host: no cookie unless it is ton.x.com / ton.twitter.com
			return nil
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, errors.New("x chat media: bad url")
	}
	setHeaders(req)
	resp, err := hc.Do(req)
	if err != nil {
		switch {
		case errors.Is(err, errXChatDLHost):
			return nil, errXChatDLHost
		case errors.Is(err, errXChatDLRedirect):
			return nil, errXChatDLRedirect
		case ctx.Err() != nil:
			return nil, errors.New("x chat media: timed out")
		}
		return nil, errors.New("x chat media: request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("x chat media: HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength > xChatPace.mediaMax {
		return nil, errXChatDLTooBig
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, xChatPace.mediaMax+1))
	if err != nil {
		return nil, errors.New("x chat media: read failed")
	}
	if int64(len(body)) > xChatPace.mediaMax {
		return nil, errXChatDLTooBig
	}
	return body, nil
}
