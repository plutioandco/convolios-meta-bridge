package main

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow/types/events"
)

// What whatsmeow says about the encrypted session, and what each is to us. Replaced, outdated and banned
// are never tried again; a device Meta no longer knows gets a new one; the rest is tried again.
func TestE2EEEventOf(t *testing.T) {
	for _, tc := range []struct {
		raw  any
		want e2eeEvent
	}{
		{&events.Connected{}, e2eeUp},
		{&events.Disconnected{}, e2eeDropped},
		{&events.LoggedOut{Reason: events.ConnectFailureLoggedOut}, e2eeDeviceGone},
		{&events.LoggedOut{OnConnect: true, Reason: events.ConnectFailureMainDeviceGone}, e2eeDeviceGone},
		{&events.ConnectFailure{Reason: events.ConnectFailureNotFound}, e2eeDeviceGone},
		{&events.ConnectFailure{Reason: events.ConnectFailureClientUnknown}, e2eeDeviceGone},
		{&events.ConnectFailure{Reason: events.ConnectFailureGeneric}, e2eeFailed},
		{&events.ConnectFailure{Reason: 499}, e2eeFailed},
		{&events.CATRefreshError{Error: errors.New("no route to host")}, e2eeFailed},
		{&events.CATRefreshError{Error: fmt.Errorf("refresh: %w", mtypes.ErrPleaseReloadPage)}, e2eeStale},
		{&events.StreamReplaced{}, e2eeOver},
		{&events.ClientOutdated{}, e2eeOver},
		{&events.TemporaryBan{}, e2eeOver},
	} {
		if got, ok := e2eeEventOf(tc.raw); !ok || got != tc.want {
			t.Errorf("%T %+v = %d, %v; want %d", tc.raw, tc.raw, got, ok, tc.want)
		}
	}
	for _, raw := range []any{&events.FBMessage{}, &events.Receipt{}, &events.KeepAliveTimeout{}, &events.StreamError{}} {
		if got, ok := e2eeEventOf(raw); ok {
			t.Errorf("%T says nothing about the session, got %d", raw, got)
		}
	}
	if got := e2eeErrorEvent(fmt.Errorf("register: %w", messagix.ErrICDCUnauthorized)); got != e2eeStale {
		t.Errorf("a refused registration = %d, want stale page state", got)
	}
	if got := e2eeErrorEvent(errors.New("connect: dial tcp: i/o timeout")); got != e2eeFailed {
		t.Errorf("a network failure = %d, want another try", got)
	}
}

func TestE2EEBackoff(t *testing.T) {
	for n := 1; n <= 40; n++ {
		full := min(time.Duration(1<<min(n, 12))*time.Second, time.Hour)
		for range 50 {
			if got := e2eeBackoff(n); got < full/2 || got >= full {
				t.Fatalf("attempt %d waits %s, want between %s and %s", n, got, full/2, full)
			}
		}
	}
}

func within(d, lo, hi time.Duration) bool { return d >= lo && d < hi }

// The whole policy, one event at a time.
func TestE2EEPolicy(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 9, 0, 0, 0, time.UTC)
	at := func(d time.Duration) time.Time { return t0.Add(d) }

	t.Run("a failed attempt is tried again, each wait longer", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		first := s.on(e2eeFailed, at(time.Second), t0)
		second := s.on(e2eeFailed, at(3*time.Second), t0)
		if !within(first.retryIn, time.Second, 2*time.Second) || !within(second.retryIn, 2*time.Second, 4*time.Second) {
			t.Fatalf("waits %s then %s, want 1-2 s then 2-4 s", first.retryIn, second.retryIn)
		}
		if first.tell || second.tell || first.newDevice || first.forgetPage {
			t.Fatalf("a failed attempt only waits: %+v %+v", first, second)
		}
	})

	t.Run("down for two minutes with Messenger up is said once, and connecting takes it back", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		if do := s.on(e2eeCheck, at(time.Minute), t0); do.tell || do.checkIn != time.Minute {
			t.Fatalf("after one minute: %+v, want another look in a minute", do)
		}
		do := s.on(e2eeCheck, at(2*time.Minute), t0)
		if !do.tell || do.downSince != t0.UnixMilli() {
			t.Fatalf("after two minutes: %+v, want down since %d", do, t0.UnixMilli())
		}
		if again := s.on(e2eeCheck, at(3*time.Minute), t0); again != (e2eeDo{}) {
			t.Fatalf("said twice: %+v", again)
		}
		if up := s.on(e2eeUp, at(4*time.Minute), t0); !up.tell || up.downSince != 0 {
			t.Fatalf("connected: %+v, want the server told 0", up)
		}
	})

	t.Run("the first connect of a process clears what an earlier one left, later ones say nothing", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		if up := s.on(e2eeUp, at(time.Second), t0); !up.tell || up.downSince != 0 {
			t.Fatalf("first connect: %+v, want the server told 0", up)
		}
		drop := s.on(e2eeDropped, at(time.Minute), t0)
		if drop.retryIn != 0 || drop.checkIn != e2eeReportAfter {
			t.Fatalf("a dropped socket is whatsmeow's to reconnect: %+v", drop)
		}
		if up := s.on(e2eeUp, at(time.Minute+5*time.Second), t0); up != (e2eeDo{}) {
			t.Fatalf("a short drop is never mentioned: %+v", up)
		}
	})

	t.Run("while Messenger itself is down nothing is said, and the wait starts when it is back", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		if do := s.on(e2eeCheck, at(2*time.Minute), time.Time{}); do.tell || do.checkIn != e2eeRecheck {
			t.Fatalf("Messenger down: %+v, want another look in %s", do, e2eeRecheck)
		}
		back := at(10 * time.Minute)
		if do := s.on(e2eeCheck, back.Add(30*time.Second), back); do.tell || do.checkIn != 90*time.Second {
			t.Fatalf("Messenger back 30 s ago: %+v, want another look in 90 s", do)
		}
		do := s.on(e2eeCheck, back.Add(2*time.Minute), back)
		if !do.tell || do.downSince != t0.UnixMilli() {
			t.Fatalf("Messenger back two minutes: %+v, want down since the real start %d", do, t0.UnixMilli())
		}
	})

	t.Run("a device Meta dropped is replaced once per settled connection", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		first := s.on(e2eeDeviceGone, at(time.Second), t0)
		if !first.newDevice || first.retryIn <= 0 {
			t.Fatalf("first: %+v, want one try with a new device", first)
		}
		if second := s.on(e2eeDeviceGone, at(5*time.Second), t0); second.newDevice || second.retryIn != 0 {
			t.Fatalf("second: %+v, want no second new device", second)
		}
		// Connected, but not for long: the budget stays spent.
		s.on(e2eeUp, at(10*time.Second), t0)
		if soon := s.on(e2eeDeviceGone, at(time.Minute), t0); soon.newDevice || soon.retryIn != 0 {
			t.Fatalf("a minute after connecting: %+v, want no new device", soon)
		}
		// Connected for five minutes: it counts as a new start.
		s.on(e2eeUp, at(2*time.Minute), t0)
		later := s.on(e2eeDeviceGone, at(2*time.Minute+e2eeSettledAfter), t0)
		if !later.newDevice || !within(later.retryIn, time.Second, 2*time.Second) {
			t.Fatalf("after a settled connection: %+v, want a new device and the first wait", later)
		}
	})

	t.Run("failures are forgotten only after a settled connection", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		for i := range 5 {
			s.on(e2eeFailed, at(time.Duration(i)*time.Minute), t0)
		}
		s.on(e2eeUp, at(10*time.Minute), t0)
		if do := s.on(e2eeFailed, at(11*time.Minute), t0); !within(do.retryIn, 32*time.Second, 64*time.Second) {
			t.Fatalf("up for a minute then failed: waits %s, want the sixth wait (32-64 s)", do.retryIn)
		}
		s.on(e2eeUp, at(20*time.Minute), t0)
		if do := s.on(e2eeFailed, at(20*time.Minute+e2eeSettledAfter), t0); !within(do.retryIn, time.Second, 2*time.Second) {
			t.Fatalf("up for five minutes then failed: waits %s, want the first wait (1-2 s)", do.retryIn)
		}
	})

	t.Run("stale page state and a replaced session are never tried again", func(t *testing.T) {
		s := e2eeState{downAt: t0}
		if do := s.on(e2eeStale, at(time.Second), t0); !do.forgetPage || do.retryIn != 0 || do.newDevice {
			t.Fatalf("stale: %+v, want the saved page state dropped and no retry", do)
		}
		s = e2eeState{downAt: t0}
		s.on(e2eeUp, at(time.Second), t0)
		do := s.on(e2eeOver, at(time.Minute), t0)
		if do.retryIn != 0 || do.newDevice || do.forgetPage || do.checkIn != e2eeReportAfter {
			t.Fatalf("replaced: %+v, want only a look in two minutes", do)
		}
		if said := s.on(e2eeCheck, at(3*time.Minute), t0); !said.tell || said.downSince != at(time.Minute).UnixMilli() {
			t.Fatalf("replaced and still down: %+v, want it said", said)
		}
	})
}

// The loop itself, on a clock the test owns: the first attempt at once, retries on their waits, an ended
// client put away, one new device, and a session that stays down said after two minutes.
func TestE2EEKeptUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var mu sync.Mutex
		var did []string
		var queue []e2eeEvent
		fails := 2
		note := func(s string) {
			mu.Lock()
			did = append(did, s)
			mu.Unlock()
		}
		seen := func() string {
			mu.Lock()
			defer mu.Unlock()
			s := strings.Join(did, ", ")
			did = nil
			return s
		}
		stop, wake := make(chan struct{}), make(chan struct{}, 1)
		say := func(ev e2eeEvent) {
			mu.Lock()
			queue = append(queue, ev)
			mu.Unlock()
			wake <- struct{}{}
			synctest.Wait()
		}
		mainUp := time.Now()
		go runE2EE(stop, wake, e2eeHooks{
			connect: func() error {
				note("connect")
				mu.Lock()
				defer mu.Unlock()
				if fails > 0 {
					fails--
					return errors.New("connect: no route to host")
				}
				return nil
			},
			newDevice:  func() error { note("new device"); return nil },
			close:      func() { note("close") },
			forgetPage: func() { note("forget page") },
			tell: func(ms int64) {
				if ms == 0 {
					note("tell connected")
				} else {
					note(fmt.Sprintf("tell down since %s", time.UnixMilli(ms).Sub(mainUp)))
				}
			},
			mainUpAt: func() time.Time { return mainUp },
			said: func() []e2eeEvent {
				mu.Lock()
				defer mu.Unlock()
				q := queue
				queue = nil
				return q
			},
		})
		defer close(stop)

		time.Sleep(10 * time.Second) // attempts at 0 s, after 1-2 s and after 2-4 s more: the third one stands
		if got := seen(); got != "connect, connect, connect" {
			t.Fatalf("first ten seconds: %q, want three attempts", got)
		}
		say(e2eeUp)
		if got := seen(); got != "tell connected" {
			t.Fatalf("connected: %q", got)
		}

		time.Sleep(6 * time.Minute) // settled
		gone := time.Since(mainUp)
		say(e2eeDeviceGone)
		if got := seen(); got != "close" {
			t.Fatalf("device gone: %q, want the client put away first", got)
		}
		time.Sleep(3 * time.Second)
		if got := seen(); got != "new device, connect" {
			t.Fatalf("after the wait: %q, want one attempt with a new device", got)
		}

		// Meta drops the new one too: no third device, and after two minutes down the user is told.
		say(e2eeDeviceGone)
		if got := seen(); got != "close" {
			t.Fatalf("second device gone: %q", got)
		}
		time.Sleep(e2eeReportAfter)
		if got, want := seen(), fmt.Sprintf("tell down since %s", gone); got != want {
			t.Fatalf("two minutes down: %q, want %q", got, want)
		}
		time.Sleep(3 * time.Hour)
		if got := seen(); got != "" {
			t.Fatalf("nothing more is tried in this connection, got %q", got)
		}
	})
}

// A client's own word reaches the loop; an older client's, or one already put away, does not.
func TestMessengerE2EESignals(t *testing.T) {
	b := NewBridge(t.TempDir())
	var mu sync.Mutex
	var states []any
	b.SetNotifier(func(method string, params any) {
		p, _ := params.(map[string]any)
		if p["type"] != EvSyncProgress {
			return
		}
		mu.Lock()
		states = append(states, p["payload"].(map[string]any)["state"].(map[string]any)["e2ee_down_since"])
		mu.Unlock()
	})
	c := &messengerConn{b: b, accountID: "100000000000001", e2eeWake: make(chan struct{}, 1), e2eeGen: 3}

	c.handleE2EE(3, &events.Connected{})
	c.handleE2EE(2, &events.LoggedOut{}) // the client before this one
	c.handleE2EE(3, &events.Disconnected{})
	if got := c.e2eeSaid(); !slices.Equal(got, []e2eeEvent{e2eeUp, e2eeDropped}) {
		t.Fatalf("said = %v, want connected then dropped, from the current client only", got)
	}
	select {
	case <-c.e2eeWake:
	default:
		t.Fatal("the loop was not woken")
	}

	c.handleE2EE(3, &events.StreamReplaced{})
	c.closeE2EE()
	if got := c.e2eeSaid(); len(got) != 0 {
		t.Fatalf("a client put away still had a say: %v", got)
	}
	if _, _, err := c.e2eeClient(); err == nil {
		t.Fatal("no client: encrypted sends must answer not connected")
	}

	// The words the server keeps (server/src/core/chatIngest.ts reads state.e2ee_down_since).
	c.tellE2EE(1797580800000)
	c.tellE2EE(0)
	mu.Lock()
	defer mu.Unlock()
	if len(states) != 2 || states[0] != int64(1797580800000) || states[1] != int64(0) {
		t.Fatalf("told the server %v, want [1797580800000 0]", states)
	}
}

// Messenger's own connection: up since its (re)connect, down from the first lost socket.
func TestMessengerMainUpAt(t *testing.T) {
	b := NewBridge(t.TempDir())
	b.SetNotifier(func(string, any) {})
	c := &messengerConn{b: b, accountID: "100000000000001"}
	c.handleEvent(&messagix.ReconnectedEvent{})
	first := c.mainUpAt.Load()
	if first == 0 {
		t.Fatal("reconnected: want up")
	}
	c.handleEvent(&messagix.ReconnectedEvent{})
	if c.mainUpAt.Load() != first {
		t.Fatal("a second reconnect notice must keep since when it has been up")
	}
	c.handleEvent(&messagix.TransientDisconnectEvent{ConnectionAttempts: 1})
	if c.mainUpAt.Load() != 0 {
		t.Fatal("a lost socket: want down")
	}
}
