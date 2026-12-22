package main

import (
	"errors"
	"testing"
	"time"
)

func TestNewChatQuietPeriodAndBudget(t *testing.T) {
	sg := NewSafeguards("whatsapp", time.Now())
	if err := sg.CheckSend(SendIntent{ThreadID: "a", Text: "hi", NewChat: true}); !errors.Is(err, ErrNewChatQuiet) {
		t.Fatalf("new chat right after linking: got %v, want quiet period", err)
	}
	if err := sg.CheckSend(SendIntent{ThreadID: "a", Text: "hi"}); err != nil {
		t.Fatalf("reply right after linking should pass: %v", err)
	}
	sg = NewSafeguards("whatsapp", time.Now().Add(-48*time.Hour))
	for i := 0; i < 5; i++ {
		sg.sends = newBucket(100, time.Millisecond)
		if err := sg.CheckSend(SendIntent{ThreadID: string(rune('a' + i)), Text: "hello", NewChat: true}); err != nil {
			t.Fatalf("new chat %d in week one: %v", i, err)
		}
	}
	if err := sg.CheckSend(SendIntent{ThreadID: "z", Text: "hello", NewChat: true}); !errors.Is(err, ErrNewChatBudget) {
		t.Fatalf("6th new chat in week one: got %v, want budget", err)
	}
}

func TestIdenticalTextGuard(t *testing.T) {
	sg := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	sg.sends = newBucket(100, time.Millisecond)
	text := "Big news: our spring sale starts today, 40% off everything!"
	for i := 0; i < 3; i++ {
		if err := sg.CheckSend(SendIntent{ThreadID: string(rune('a' + i)), Text: text}); err != nil {
			t.Fatalf("send %d: %v", i, err)
		}
	}
	if err := sg.CheckSend(SendIntent{ThreadID: "d", Text: text}); !errors.Is(err, ErrIdenticalText) {
		t.Fatalf("4th identical text: got %v", err)
	}
	if err := sg.CheckSend(SendIntent{ThreadID: "a", Text: text}); err != nil {
		t.Fatalf("same text again in the same chat should pass: %v", err)
	}
}

func TestHardCapPausesOutbound(t *testing.T) {
	sg := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	sg.sends = newBucket(1000, time.Millisecond)
	var err error
	for i := 0; i < 31; i++ {
		err = sg.CheckSend(SendIntent{ThreadID: "a", Text: "x"})
	}
	if !errors.Is(err, ErrOutboundPaused) {
		t.Fatalf("31 sends in a minute: got %v, want paused", err)
	}
	if _, ok := RetryAfter(err); !ok {
		t.Fatal("paused error should carry a retry time")
	}
}

func TestRefusalsPause(t *testing.T) {
	sg := NewSafeguards("instagram", time.Now().Add(-30*24*time.Hour))
	for i := 0; i < 3; i++ {
		sg.RecordRefusal()
	}
	if err := sg.CheckSend(SendIntent{ThreadID: "a", Text: "x"}); !errors.Is(err, ErrOutboundPaused) {
		t.Fatalf("after 3 refusals: got %v", err)
	}
}

func TestBackoffCapped(t *testing.T) {
	var b Backoff
	var last time.Duration
	for i := 0; i < 20; i++ {
		last = b.Next()
	}
	if last > 6*time.Minute || last < 4*time.Minute {
		t.Fatalf("backoff should cap near 5m, got %s", last)
	}
}

// asParentReturns is saved state as the parent hands it back: through JSON numbers.
func asParentReturns(m map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range m {
		switch x := v.(type) {
		case int64:
			out[k] = float64(x)
		case []int64:
			a := make([]any, len(x))
			for i, e := range x {
				a[i] = float64(e)
			}
			out[k] = a
		}
	}
	return out
}

// Pauses and locks survive a restart: the saved state, restored into a new process, still holds.
func TestSafeguardStateSurvivesRestart(t *testing.T) {
	saved := make(chan map[string]any, 10)
	sg := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	sg.SetPersist(func(m map[string]any) { saved <- m })
	for i := 0; i < sg.limits.RefusalPause; i++ {
		sg.RecordRefusal()
	}
	sg.LockNewChats(time.Now().Add(6 * time.Hour))
	var last map[string]any
	for len(saved) > 0 || last == nil {
		select {
		case m := <-saved:
			if m["paused_until"].(int64) > 0 && m["new_chats_locked_until"].(int64) > 0 {
				last = m
			}
		case <-time.After(2 * time.Second):
			t.Fatal("state never persisted")
		}
	}
	fresh := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	fresh.Restore(asParentReturns(last))
	if err := fresh.CheckSend(SendIntent{ThreadID: "a", Text: "hi"}); !errors.Is(err, ErrOutboundPaused) {
		t.Fatalf("after restart: got %v, want outbound paused", err)
	}
	if !fresh.newChatsLockedUntil.After(time.Now().Add(5 * time.Hour)) {
		t.Fatalf("new-chat lock lost on restart: %v", fresh.newChatsLockedUntil)
	}
	if len(fresh.refusals.events) != sg.limits.RefusalPause {
		t.Fatalf("refusals lost on restart: %d", len(fresh.refusals.events))
	}
}

// A sign-out, a security check, or a restriction with no end named stops sends for this session
// only. Until 2026-12-19 each was saved as a restriction a year long, and an account the person
// had signed in to again held every send and reaction for that year.
func TestStatusWithNoEndHoldsThisSessionOnly(t *testing.T) {
	linked := time.Now().Add(-30 * 24 * time.Hour)
	for _, tc := range []struct {
		st   AccountStatus
		wait time.Duration
	}{
		{AccountStatus{State: StateNeedsUser, Reason: "logged_out"}, time.Minute},
		{AccountStatus{State: StateRestricted, Reason: "account_suspended"}, time.Hour},
	} {
		saved := make(chan map[string]any, 10)
		sg := NewSafeguards("whatsapp", linked)
		sg.SetPersist(func(m map[string]any) { saved <- m })
		(&Bridge{conn: &waConn{sg: sg}}).emitStatus("whatsapp", "acct", tc.st)
		// What the parent keeps, and hands to the session the next sign-in opens.
		var kept map[string]any
		select {
		case m := <-saved:
			kept = asParentReturns(m)
		case <-time.After(200 * time.Millisecond):
		}
		fresh := NewSafeguards("whatsapp", linked)
		fresh.Restore(kept)
		if err := fresh.CheckSend(SendIntent{ThreadID: "a", Text: "hi"}); err != nil {
			t.Errorf("%s: the first send after signing in again: %v, want it to go", tc.st.Reason, err)
		}
		for what, err := range map[string]error{"send": sg.CheckSend(SendIntent{ThreadID: "a", Text: "hi"}), "reaction": sg.CheckAction()} {
			if wait, _ := RetryAfter(err); !errors.Is(err, ErrAccountRestricted) || wait != tc.wait {
				t.Errorf("%s: a %s in the session it ended: %v, want held, looked at again in %s", tc.st.Reason, what, err, tc.wait)
			}
		}
	}
}

// The year an older build saved no longer restricts the account. An end the provider named
// (WhatsApp's temporary ban) still survives a restart.
func TestSavedRestrictionEnd(t *testing.T) {
	linked := time.Now().Add(-30 * 24 * time.Hour)
	sg := NewSafeguards("whatsapp", linked)
	sg.Restore(map[string]any{"restricted_until": float64(time.Now().Add(300 * 24 * time.Hour).UnixMilli())})
	if err := sg.CheckSend(SendIntent{ThreadID: "a", Text: "hi"}); err != nil {
		t.Errorf("with the year an older build saved: %v, want the send to go", err)
	}

	saved := make(chan map[string]any, 10)
	sg = NewSafeguards("whatsapp", linked)
	sg.SetPersist(func(m map[string]any) { saved <- m })
	until := time.Now().Add(6 * time.Hour)
	(&Bridge{conn: &waConn{sg: sg}}).emitStatus("whatsapp", "acct", AccountStatus{State: StateRestricted, Reason: "temporary_ban", Until: &until})
	var kept map[string]any
	select {
	case m := <-saved:
		kept = asParentReturns(m)
	case <-time.After(2 * time.Second):
		t.Fatal("a ban with an end was never saved")
	}
	fresh := NewSafeguards("whatsapp", linked)
	fresh.Restore(kept)
	err := fresh.CheckSend(SendIntent{ThreadID: "a", Text: "hi"})
	if wait, _ := RetryAfter(err); !errors.Is(err, ErrAccountRestricted) || wait < 5*time.Hour || wait > 6*time.Hour {
		t.Errorf("after a restart inside a 6-hour ban: %v, want restricted until it ends", err)
	}
}

// Reactions and edits have their own budget: Instagram stops at 10 an hour.
func TestActionBudget(t *testing.T) {
	sg := NewSafeguards("instagram", time.Now().Add(-30*24*time.Hour))
	for i := 0; i < 10; i++ {
		sg.sends = newBucket(100, time.Millisecond)
		if err := sg.CheckAction(); err != nil {
			t.Fatalf("action %d: %v", i, err)
		}
	}
	err := sg.CheckAction()
	if !errors.Is(err, ErrRateLimited) {
		t.Fatalf("11th action in an hour: got %v, want rate limited", err)
	}
	if wait, ok := RetryAfter(err); !ok || wait < 50*time.Minute {
		t.Fatalf("retry after %v, want about an hour", wait)
	}
}
