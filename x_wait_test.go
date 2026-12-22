package main

// The sign-in and the reconnect answer inside their limit when X never answers. The server waits
// 90 s for either (CONTRACT.md, the wait chain), so an answer that comes later is one nobody hears.

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
)

// xtStuckAPI never answers what it is told to hold and doesn't watch the context either, as the
// library's sleeps between its retries don't.
type xtStuckAPI struct {
	prof               twittermeow.CurrentUserProfile
	pk                 *response.GetPublicKeysResponse
	holdPage, holdKeys bool
	free               chan struct{}
	loads, pks         atomic.Int32
}

func (f *xtStuckAPI) LoadMessagesPage(context.Context) (twittermeow.CurrentUserProfile, error) {
	f.loads.Add(1)
	if f.holdPage {
		<-f.free
	}
	return f.prof, nil
}

func (f *xtStuckAPI) GetPublicKeys(context.Context, []string) (*response.GetPublicKeysResponse, error) {
	f.pks.Add(1)
	if f.holdKeys {
		<-f.free
	}
	return f.pk, nil
}

// xtStuck gives a bridge whose X is api, with the sign-in limit cut to limit.
func xtStuck(t *testing.T, api *xtStuckAPI, limit time.Duration) *Bridge {
	t.Helper()
	xtSeams(t, &xtAPI{}, &xtJB{})
	newXAPI = func(*twittermeow.Client) xAPI { return api } // xtSeams puts the real one back
	old := xLoginLimit
	xLoginLimit = limit
	api.free = make(chan struct{})
	t.Cleanup(func() {
		close(api.free)
		xLoginLimit = old
	})
	return NewBridge(t.TempDir())
}

type xtAnswer struct {
	res  any
	rerr *rpcErr
	took time.Duration
}

// xtWithin runs f and fails the test if it has not answered after d.
func xtWithin(t *testing.T, d time.Duration, what string, f func() (any, *rpcErr)) xtAnswer {
	t.Helper()
	ch := make(chan xtAnswer, 1)
	start := time.Now()
	go func() {
		res, rerr := f()
		ch <- xtAnswer{res, rerr, time.Since(start)}
	}()
	select {
	case a := <-ch:
		return a
	case <-time.After(d):
		t.Fatalf("%s had not answered after %v: nothing limits it", what, d)
		return xtAnswer{}
	}
}

func TestXSignInAnswersInsideItsLimit(t *testing.T) {
	if xLoginLimit != xLoginTotal {
		t.Fatalf("the limit in use is %v, not xLoginTotal", xLoginLimit)
	}
	const limit, patience = 150 * time.Millisecond, 5 * time.Second
	gone := func(t *testing.T, b *Bridge) {
		t.Helper()
		if _, err := b.current(xtSelf); err == nil || b.pendingX != nil {
			t.Fatal("a sign-in that ran out of time must leave nothing connected or waiting")
		}
	}

	t.Run("login: the messages page never answers", func(t *testing.T) {
		api := &xtStuckAPI{prof: xtProf(), holdPage: true}
		b := xtStuck(t, api, limit)
		a := xtWithin(t, patience, "login", func() (any, *rpcErr) {
			return b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies()})
		})
		if a.rerr == nil || a.rerr.Code != -32000 || a.res != nil || a.took < limit {
			t.Fatalf("%+v", a)
		}
		if api.loads.Load() != 1 || api.pks.Load() != 0 {
			t.Fatalf("%d page loads, %d key lists: one page load, never a second try", api.loads.Load(), api.pks.Load())
		}
		gone(t, b)
	})
	t.Run("login: the key list never answers", func(t *testing.T) {
		api := &xtStuckAPI{prof: xtProf(), holdKeys: true}
		b := xtStuck(t, api, limit)
		a := xtWithin(t, patience, "login", func() (any, *rpcErr) {
			return b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies()})
		})
		if xtReason(a.rerr) != "xchat_unreachable" || a.res != nil || a.took < limit {
			t.Fatalf("%+v", a)
		}
		if api.loads.Load() != 1 || api.pks.Load() != 1 {
			t.Fatalf("%d page loads, %d key lists", api.loads.Load(), api.pks.Load())
		}
		gone(t, b)
	})
	t.Run("resume: the messages page never answers", func(t *testing.T) {
		api := &xtStuckAPI{prof: xtProf(), holdPage: true}
		b := xtStuck(t, api, limit)
		a := xtWithin(t, patience, "resume", func() (any, *rpcErr) {
			return b.Resume(context.Background(), resumeParams{Channel: "x", AccountID: xtSelf, Cookies: xtCookies(), Keys: xtKeys()})
		})
		if a.rerr == nil || a.rerr.Code != -32000 || a.res != nil || a.took < limit {
			t.Fatalf("%+v", a)
		}
		if api.loads.Load() != 1 {
			t.Fatalf("%d page loads: one, never a second try", api.loads.Load())
		}
		gone(t, b)
	})
}

// Each call the server waits on has a limit of the helper's own that ends first, with room for the
// answer to travel (server/src: api/bridge.ts X_BRIDGE_WAIT_MS, sync/bridge.ts send_message,
// download_media, fetch_history). A helper limit at or past the server's wait is an answer nobody hears.
func TestXLimitsEndBeforeTheServersWaits(t *testing.T) {
	const room = 10 * time.Second
	for what, c := range map[string]struct{ ours, servers time.Duration }{
		"sign-in and reconnect":    {xLoginLimit, 90 * time.Second},
		"passcode":                 {xPassTimes.total, 90 * time.Second},
		"send":                     {xSendPace.total, 120 * time.Second},
		"download":                 {xSendPace.downloadTimeout, 120 * time.Second},
		"download, encrypted chat": {xChatPace.downloadTimeout, 120 * time.Second},
		"older messages":           {xPace.historyBudget, 60 * time.Second},
	} {
		if c.ours <= 0 || c.ours > c.servers-room {
			t.Errorf("%s: the helper's limit is %v, the server waits %v", what, c.ours, c.servers)
		}
	}
}
