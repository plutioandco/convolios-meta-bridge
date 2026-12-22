package main

import (
	"errors"
	"math/rand/v2"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow/types/events"
)

// Messenger's encrypted chats run on a session of their own (a whatsmeow client over Meta's endpoint),
// beside the plain one. It used to be opened once per connection with every failure only logged, so
// encrypted chats could stay dead while the account showed Active. This keeps that session up: a failed
// one is tried again, and one that stays down is said so (the server keeps it for the app to show).
// The rules follow mautrix-meta's (pkg/connector/client.go tryConnectE2EE, handlewhatsapp.go), except
// that it never signs in to Meta again by itself: that stays the server's call (docs/ANTI_BAN.md).

// e2eeEvent: what happened to the encrypted session.
type e2eeEvent int

const (
	e2eeUp         e2eeEvent = iota // connected
	e2eeDropped                     // the socket dropped: whatsmeow reconnects it by itself
	e2eeFailed                      // an attempt failed, or the session ended in a way a new attempt can fix
	e2eeDeviceGone                  // Meta no longer accepts our device: one try with a new one
	e2eeStale                       // the saved page state is too old to register or refresh with
	e2eeOver                        // replaced, outdated or banned: nothing to try in this connection
	e2eeCheck                       // look whether it has been down long enough to say so
)

const (
	// Down this long while Messenger itself is connected: the user is told. Shorter outages heal unseen.
	e2eeReportAfter = 2 * time.Minute
	// Messenger itself is down: that is the account's own status, so look again later.
	e2eeRecheck = 30 * time.Second
	// Connected this long: the failures before it no longer count.
	e2eeSettledAfter = 5 * time.Minute
	e2eeMaxBackoff   = time.Hour
)

// e2eeBackoff: 2 s doubling to an hour, each wait drawn between half and all of it.
func e2eeBackoff(attempts int) time.Duration {
	d := min(time.Duration(1<<min(attempts, 12))*time.Second, e2eeMaxBackoff)
	return d/2 + rand.N(d/2)
}

// e2eeEventOf reads what a whatsmeow event says about the session itself; false for the rest (messages, receipts).
func e2eeEventOf(raw any) (e2eeEvent, bool) {
	switch evt := raw.(type) {
	case *events.Connected:
		return e2eeUp, true
	case *events.Disconnected:
		return e2eeDropped, true
	case *events.CATRefreshError:
		if errors.Is(evt.Error, mtypes.ErrPleaseReloadPage) {
			return e2eeStale, true
		}
		return e2eeFailed, true
	case *events.LoggedOut:
		return e2eeDeviceGone, true
	case *events.ConnectFailure:
		if evt.Reason == events.ConnectFailureNotFound || evt.Reason == events.ConnectFailureClientUnknown {
			return e2eeDeviceGone, true
		}
		return e2eeFailed, true
	case events.PermanentDisconnect:
		// Replaced by another session, outdated, or banned for now: trying again is what not to do.
		return e2eeOver, true
	}
	return 0, false
}

// e2eeErrorEvent reads why an attempt failed. Meta refusing to register the device (401) means the page
// state we connected from is too old; anything else is worth another try.
func e2eeErrorEvent(err error) e2eeEvent {
	if errors.Is(err, messagix.ErrICDCUnauthorized) {
		return e2eeStale
	}
	return e2eeFailed
}

// e2eeState: where the encrypted session stands. on() is the whole policy, and touches nothing else.
type e2eeState struct {
	up        bool
	upAt      time.Time // when it connected
	downAt    time.Time // since when it has been down (the start counts)
	attempts  int       // failures since it was last settled
	newDevice bool      // a new device was registered since it was last settled
	seenUp    bool      // connected at least once in this process
	told      bool      // the server was told it is down
}

// e2eeDo: what to do about an event.
type e2eeDo struct {
	retryIn    time.Duration // > 0: connect again after this long
	newDevice  bool          // forget our device first, so that connect registers a new one
	forgetPage bool          // drop the saved page state: the next open loads the page again
	checkIn    time.Duration // > 0: look again after this long
	tell       bool          // tell the server downSince (ms; 0 = connected)
	downSince  int64
}

// on takes one event. mainUpAt is since when Messenger's own connection has been up; zero while it is down.
func (s *e2eeState) on(ev e2eeEvent, now, mainUpAt time.Time) (do e2eeDo) {
	switch ev {
	case e2eeUp:
		// Said once per process whatever happened before: an earlier process may have left "down" behind.
		do.tell = !s.seenUp || s.told
		s.up, s.upAt, s.seenUp, s.told = true, now, true, false
		return do
	case e2eeCheck:
		if s.up || s.told {
			return do
		}
		if mainUpAt.IsZero() {
			do.checkIn = e2eeRecheck
			return do
		}
		// Both for the whole wait: a network blip takes the two sessions down together, and they come back seconds apart.
		since := s.downAt
		if mainUpAt.After(since) {
			since = mainUpAt
		}
		if wait := e2eeReportAfter - now.Sub(since); wait > 0 {
			do.checkIn = wait
			return do
		}
		s.told = true
		do.tell, do.downSince = true, s.downAt.UnixMilli()
		return do
	}
	if s.up {
		if now.Sub(s.upAt) >= e2eeSettledAfter {
			s.attempts, s.newDevice = 0, false
		}
		s.up, s.downAt = false, now
		do.checkIn = e2eeReportAfter
	}
	switch ev {
	case e2eeFailed:
		s.attempts++
		do.retryIn = e2eeBackoff(s.attempts)
	case e2eeDeviceGone:
		// Every new device is one more in the user's list of Messenger devices: one per settled connection.
		if !s.newDevice {
			s.newDevice = true
			s.attempts++
			do.retryIn, do.newDevice = e2eeBackoff(s.attempts), true
		}
	case e2eeStale:
		do.forgetPage = true
	}
	return do
}

// e2eeHooks: what keeping the session up does to the world, so a test can stand in for Meta.
type e2eeHooks struct {
	connect    func() error          // one attempt; nil = the client runs, and e2eeUp says when it is connected
	newDevice  func() error          // forget our device, so the next attempt registers a new one
	close      func()                // put the ended client away
	forgetPage func()                // drop the saved page state
	tell       func(downSince int64) // tell the server (0 = connected)
	mainUpAt   func() time.Time      // since when Messenger's own connection has been up; zero while down
	said       func() []e2eeEvent    // what the client said about itself since the last call
}

// runE2EE keeps the encrypted session up until stop closes: the first attempt at once, then whatever on() decides.
func runE2EE(stop <-chan struct{}, wake <-chan struct{}, h e2eeHooks) {
	s := e2eeState{downAt: time.Now()}
	retry, check := time.NewTimer(0), time.NewTimer(e2eeReportAfter)
	defer retry.Stop()
	defer check.Stop()
	fresh := false // the next attempt starts by forgetting our device
	act := func(ev e2eeEvent) {
		do := s.on(ev, time.Now(), h.mainUpAt())
		if do.forgetPage {
			h.forgetPage()
		}
		if do.tell {
			h.tell(do.downSince)
		}
		if do.newDevice {
			fresh = true
		}
		if do.retryIn > 0 {
			retry.Reset(do.retryIn)
		}
		if do.checkIn > 0 {
			check.Reset(do.checkIn)
		}
	}
	for {
		select {
		case <-stop:
			return
		case <-retry.C:
			if fresh {
				if err := h.newDevice(); err != nil {
					logf("e2ee new device: %v", err)
					act(e2eeFailed)
					continue
				}
				fresh = false
			}
			if err := h.connect(); err != nil {
				logf("e2ee: %v", err)
				act(e2eeErrorEvent(err))
			}
		case <-wake:
			for _, ev := range h.said() {
				// An ended client is put away at once, so encrypted sends answer "not connected" meanwhile;
				// whatever else it said after ending is no longer news.
				ended := ev != e2eeUp && ev != e2eeDropped
				if ended {
					h.close()
				}
				act(ev)
				if ended {
					break
				}
			}
		case <-check.C:
			act(e2eeCheck)
		}
	}
}
