package main

// ownKeysCurrent: the check behind the "passcode needed again" card (fake seams, no network).

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// xtReady signs in with keys X publishes as the newest: the connector is installed, X Chat ready.
func xtReady(t *testing.T) (*xConn, *xtAPI) {
	t.Helper()
	c, api, _ := xtReadyRec(t)
	return c, api
}

// xtReadyRec is xtReady with what the bridge emits kept.
func xtReadyRec(t *testing.T) (*xConn, *xtAPI, *xtRec) {
	t.Helper()
	api := &xtAPI{prof: xtProf()}
	api.pk = xtPK(t, xtSelf, xtPublished(t, xtKeys().SigningKeyVersion, true))
	xtSeams(t, api, &xtJB{})
	b := NewBridge(t.TempDir())
	rec := &xtRec{}
	b.SetNotifier(rec.notify)
	res, rerr := b.Login(context.Background(), loginParams{Channel: "x", Cookies: xtCookies(), Keys: xtKeys()})
	if rerr != nil {
		t.Fatalf("login: %v", rerr.Message)
	}
	if r := res.(*xLoginResult); r.Status != "success" || r.Xchat != "ready" {
		t.Fatalf("login result %+v", r)
	}
	conn, err := b.current(xtSelf)
	if err != nil {
		t.Fatal(err)
	}
	c := conn.(*xConn)
	t.Cleanup(c.Stop)
	api.pks = 0
	return c, api, rec
}

func xtKeyPace(t *testing.T, keep, retry time.Duration) {
	old := xKeyCheck
	xKeyCheck.keep, xKeyCheck.retry = keep, retry
	t.Cleanup(func() { xKeyCheck = old })
}

func TestXOwnKeysCurrent(t *testing.T) {
	ctx := context.Background()
	t.Run("current: one request, the answer is kept", func(t *testing.T) {
		c, api := xtReady(t)
		for i := range 3 {
			if cur, known := c.ownKeysCurrent(ctx); !cur || !known {
				t.Fatalf("call %d: current %v known %v", i, cur, known)
			}
		}
		if api.pks != 1 {
			t.Fatalf("GetPublicKeys asked %d times, want 1", api.pks)
		}
	})
	t.Run("a newer key is published: not current, one request", func(t *testing.T) {
		c, api := xtReady(t)
		api.pk = xtPK(t, xtSelf, xtPublished(t, "1900000000000000000", true), xtPublished(t, xtKeys().SigningKeyVersion, true))
		for i := range 3 {
			if cur, known := c.ownKeysCurrent(ctx); cur || !known {
				t.Fatalf("call %d: current %v known %v", i, cur, known)
			}
		}
		if api.pks != 1 {
			t.Fatalf("GetPublicKeys asked %d times, want 1", api.pks)
		}
	})
	t.Run("an answer runs out after keep", func(t *testing.T) {
		xtKeyPace(t, 30*time.Millisecond, time.Hour)
		c, api := xtReady(t)
		c.ownKeysCurrent(ctx)
		time.Sleep(60 * time.Millisecond)
		if cur, known := c.ownKeysCurrent(ctx); !cur || !known || api.pks != 2 {
			t.Fatalf("current %v known %v after %d requests, want a second one", cur, known, api.pks)
		}
	})
	t.Run("X fails: unknown, not asked again before retry, then asked again", func(t *testing.T) {
		xtKeyPace(t, time.Hour, 80*time.Millisecond)
		c, api := xtReady(t)
		api.pkErr = errors.New("invented failure")
		for range 3 {
			if cur, known := c.ownKeysCurrent(ctx); cur || known {
				t.Fatalf("a failed check must be unknown: current %v known %v", cur, known)
			}
		}
		if api.pks != 1 {
			t.Fatalf("GetPublicKeys asked %d times inside retry, want 1", api.pks)
		}
		time.Sleep(120 * time.Millisecond)
		api.pkErr = nil
		if cur, known := c.ownKeysCurrent(ctx); !cur || !known || api.pks != 2 {
			t.Fatalf("after retry: current %v known %v requests %d", cur, known, api.pks)
		}
	})
	t.Run("X lists no key: unknown, never a reason for the card", func(t *testing.T) {
		c, api := xtReady(t)
		api.pk = xtPK(t, xtSelf)
		if cur, known := c.ownKeysCurrent(ctx); cur || known {
			t.Fatalf("current %v known %v", cur, known)
		}
		if c.ownKeysCurrent(ctx); api.pks != 1 {
			t.Fatalf("GetPublicKeys asked %d times, want 1", api.pks)
		}
	})
	t.Run("no keys held: no request", func(t *testing.T) {
		c, api := xtReady(t)
		if err := c.store.setOwnKeys(nil); err != nil {
			t.Fatal(err)
		}
		if cur, known := c.ownKeysCurrent(ctx); cur || known || api.pks != 0 {
			t.Fatalf("current %v known %v requests %d", cur, known, api.pks)
		}
	})
	t.Run("stopped: no request", func(t *testing.T) {
		c, api := xtReady(t)
		c.Stop()
		if cur, known := c.ownKeysCurrent(ctx); cur || known || api.pks != 0 {
			t.Fatalf("current %v known %v requests %d", cur, known, api.pks)
		}
	})
}

// xtKeyIdle waits for the running keysMayBeStale check to end.
func xtKeyIdle(t *testing.T, c *xConn) {
	t.Helper()
	for end := time.Now().Add(5 * time.Second); c.keyChk.busy.Load(); {
		if time.Now().After(end) {
			t.Fatal("the key check never ended")
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// A live message our keys can't open: the passcode card only when the passcode would help.
func TestXKeysMayBeStale(t *testing.T) {
	const card = "xchat_passcode_needed"
	t.Run("our keys are current: no card, X asked once for a run of messages", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		for range 5 {
			c.keysMayBeStale()
			xtKeyIdle(t, c)
		}
		if rec.hasStatus(StateNeedsUser, card) || api.pks != 1 {
			t.Fatalf("statuses %+v, %d key requests", rec.statuses(), api.pks)
		}
	})
	t.Run("a newer key is published: the card, once", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		api.pk = xtPK(t, xtSelf, xtPublished(t, "1900000000000000000", true), xtPublished(t, xtKeys().SigningKeyVersion, true))
		for range 3 {
			c.keysMayBeStale()
			xtKeyIdle(t, c)
		}
		n := 0
		for _, s := range rec.statuses() {
			if s.State == StateNeedsUser && s.Reason == card {
				n++
			}
		}
		if n != 1 || api.pks != 1 {
			t.Fatalf("%d cards, %d key requests: %+v", n, api.pks, rec.statuses())
		}
	})
	t.Run("X doesn't answer: no card", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		api.pkErr = errors.New("invented failure")
		c.keysMayBeStale()
		xtKeyIdle(t, c)
		if rec.hasStatus(StateNeedsUser, card) || api.pks != 1 {
			t.Fatalf("statuses %+v, %d key requests", rec.statuses(), api.pks)
		}
	})
	t.Run("no keys held: the card, and X is not asked", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		if err := c.store.setOwnKeys(nil); err != nil {
			t.Fatal(err)
		}
		c.keysMayBeStale()
		xtKeyIdle(t, c)
		if !rec.hasStatus(StateNeedsUser, card) || api.pks != 0 {
			t.Fatalf("statuses %+v, %d key requests", rec.statuses(), api.pks)
		}
	})
	t.Run("many at once: one request", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		var wg sync.WaitGroup
		for range 20 {
			wg.Add(1)
			go func() { defer wg.Done(); c.keysMayBeStale() }()
		}
		wg.Wait()
		xtKeyIdle(t, c)
		if rec.hasStatus(StateNeedsUser, card) || api.pks != 1 {
			t.Fatalf("statuses %+v, %d key requests", rec.statuses(), api.pks)
		}
	})
	t.Run("stopped: nothing", func(t *testing.T) {
		c, api, rec := xtReadyRec(t)
		before := len(rec.statuses())
		c.Stop()
		c.keysMayBeStale()
		xtKeyIdle(t, c)
		if len(rec.statuses()) != before || api.pks != 0 {
			t.Fatalf("statuses %+v, %d key requests", rec.statuses(), api.pks)
		}
	})
}
