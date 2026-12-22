package main

// A send into an encrypted chat passes the same send limits as a plain one (docs/ANTI_BAN.md, X,
// T5): the limits sit in front of both routes, not inside the plain one.

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
)

func TestXEncryptedSendsPassTheSendLimits(t *testing.T) {
	for name, route := range map[string]func(c *xConn, fx *xChat){
		"a chat X Chat owns":              func(_ *xConn, fx *xChat) { fx.markOwned(xtThread) },
		"the plain inbox is switched off": func(c *xConn, _ *xChat) { c.legacyOff.Store(true) },
	} {
		t.Run(name, func(t *testing.T) {
			leg := &xtLeg{}
			_, c, _ := xtSendConn(t, leg, xtLegOpts{})
			fx := xtiFake(c, nil, nil, true)
			route(c, fx)
			// Sending is paused, as after three refusals.
			c.sg.mu.Lock()
			c.sg.outboundPausedUntil = time.Now().Add(time.Hour)
			c.sg.mu.Unlock()
			_, err := c.Send(context.Background(), sendParams{ThreadID: xtOneToOne, Text: "invented"})
			var le *limitError
			if !errors.As(err, &le) || !errors.Is(err, ErrOutboundPaused) {
				t.Fatalf("a paused account's send reached the encrypted route: %v", err)
			}
			if calls := leg.callList(); len(calls) != 0 {
				t.Fatalf("X was asked: %v", calls)
			}
		})
	}
}

// A plain copy can't be taken back. While X Chat has not said which chats are its own, a send
// into a chat we take for plain waits (docs/ANTI_BAN.md, X, T11); the server sends it again.
func TestXPlainSendWaitsForTheEncryptedList(t *testing.T) {
	conn := func(o xtLegOpts) (*Bridge, *xConn, *[]*payload.SendDirectMessagePayload) {
		var mu sync.Mutex
		got := &[]*payload.SendDirectMessagePayload{}
		leg := &xtLeg{}
		leg.send = xtEcho(t, 200, got, &mu)
		b, c, _ := xtSendConn(t, leg, o)
		return b, c, got
	}

	b, c, got := conn(xtLegOpts{})
	fx := xtiFake(c, xtiNoLib{}, xtiNoProc{}, true) // X Chat runs here; its first catch-up is not in
	held := func(when string) {
		t.Helper()
		_, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hello"))
		code, reason := xtRPC(t, rerr)
		if code != -32010 || reason != "x_chats_not_listed" {
			t.Fatalf("%s: code %d reason %q, want a wait", when, code, reason)
		}
		if ms, _ := rerr.Data.(map[string]any)["retry_after_ms"].(int64); ms != xSendPace.listWait.Milliseconds() || ms <= 0 {
			t.Fatalf("%s: retry after %d ms", when, ms)
		}
		if len(*got) != 0 {
			t.Fatalf("%s: a plain copy went out", when)
		}
		if n := xtSpent(c); n != 0 {
			t.Fatalf("%s: the wait spent %d of the send limit", when, n)
		}
	}
	held("before the list")
	// Reading may give up the wait (run does, after caughtWait). A send's route may not.
	c.chatWaited.Store(true)
	if !c.chatSettled() {
		t.Fatal("reading still waits")
	}
	held("after reading gave up the wait")

	xtiCaught(fx)
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hello")); rerr != nil {
		t.Fatalf("after the list: %v", rerr.Message)
	}
	if len(*got) != 1 {
		t.Fatalf("%d sends after the list, want 1", len(*got))
	}

	// No keys (the passcode was skipped): X Chat never runs, so there is no list to wait for.
	b, c, got = conn(xtLegOpts{keyless: true})
	xtiFake(c, xtiNoLib{}, xtiNoProc{}, true)
	if _, rerr := b.SendMessage(context.Background(), xtSendP(xtThread, "hello")); rerr != nil || len(*got) != 1 {
		t.Fatalf("without keys: %v, %d sends", rerr, len(*got))
	}
}
