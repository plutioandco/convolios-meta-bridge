package main

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/appstate"
)

// A WhatsApp mute waiting for the account's settings is asked again on every pass (bridge.ts
// applyMutes), and uses none of the action budget up while it waits. Before, each ask was counted,
// and a long wait held the account's reactions, edits and unsends back.
func TestMuteWaitUsesNoBudget(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, _, _ := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	c.sg = NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	b := &Bridge{conn: c}
	// The settings are being synced again, then WhatsApp can't be reached (this session isn't connected).
	for _, syncing := range []map[appstate.WAPatchName]time.Time{{appstate.WAPatchRegularHigh: time.Now()}, nil} {
		c.appStateFullSyncs = syncing
		for i := 0; i < 3; i++ {
			if _, e := b.SetMute(ctx, muteParams{ThreadID: "111222333@lid", Muted: true}); e == nil || e.Code != -32010 {
				t.Fatalf("a mute waiting for the settings: %+v, want a wait (-32010)", e)
			}
		}
	}
	if n := len(c.sg.actionsHour.events); n != 0 {
		t.Fatalf("%d actions counted while the mute waited, want none", n)
	}
}

// LinkedIn's and Instagram's mutes are counted before anything goes out, and held back when the
// budget is full. A channel with no mute answers a refusal and counts nothing.
func TestMuteCountsAsAnAction(t *testing.T) {
	ctx := context.Background()
	old := time.Now().Add(-30 * 24 * time.Hour)
	li, ig := NewSafeguards("linkedin", old), NewSafeguards("instagram", old)
	for _, tc := range []struct {
		channel string
		sg      *Safeguards
		conn    Connector
		thread  string
	}{
		{"linkedin", li, &linkedinConn{sg: li}, "2-abc"},
		// A chat id Instagram's can't be: the mute ends there, after it was counted.
		{"instagram", ig, &instagramConn{sg: ig}, "not-a-chat"},
	} {
		b := &Bridge{conn: tc.conn}
		if _, e := b.SetMute(ctx, muteParams{ThreadID: tc.thread, Muted: true}); e == nil || e.Code == -32010 || len(tc.sg.actionsHour.events) != 1 {
			t.Fatalf("%s: an admitted mute: %+v, %d actions counted, want 1", tc.channel, e, len(tc.sg.actionsHour.events))
		}
		for len(tc.sg.actionsHour.events) < tc.sg.actionsHour.limit {
			tc.sg.actionsHour.add(time.Now())
		}
		if _, e := b.SetMute(ctx, muteParams{ThreadID: tc.thread, Muted: true}); e == nil || e.Code != -32010 {
			t.Fatalf("%s: over the hour's budget: %+v, want a wait (-32010)", tc.channel, e)
		}
	}
	if _, e := (&Bridge{conn: noUnreadConn{}}).SetMute(ctx, muteParams{ThreadID: "1", Muted: true}); e == nil || e.Code != -32011 {
		t.Fatalf("a channel with no mute: %+v, want a refusal (-32011)", e)
	}
}
