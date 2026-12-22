package main

import (
	"sync"
	"testing"

	"go.mau.fi/whatsmeow/types/events"
)

// A missed keepalive says "waiting"; when keepalives answer again the session must say
// "connected", or the server keeps holding its sends and reopens a working session
// (server/src/sync/bridge.ts waitingSince).
func TestKeepAliveRestoredSaysConnected(t *testing.T) {
	b := NewBridge(t.TempDir())
	var mu sync.Mutex
	var states []string
	b.SetNotifier(func(method string, params any) {
		p, _ := params.(map[string]any)
		if p["type"] != EvAccountStatus {
			return
		}
		mu.Lock()
		states = append(states, string(p["payload"].(AccountStatus).State))
		mu.Unlock()
	})
	c := &waConn{b: b, accountID: "971500000000"}
	c.handle(&events.KeepAliveTimeout{ErrorCount: 1})
	c.handle(&events.KeepAliveRestored{})
	mu.Lock()
	defer mu.Unlock()
	if len(states) != 2 || states[0] != string(StateWaiting) || states[1] != string(StateConnected) {
		t.Fatalf("statuses = %v, want [waiting connected]", states)
	}
}
