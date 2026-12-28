package main

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"time"
)

// Safeguards keep one account's traffic looking like what it is: one person
// reading and answering their own messages (CHATS_PLAN §3). Every provider
// call that costs something goes through here. Limits are per account and
// live in this process (one sidecar per account).

var (
	ErrRateLimited       = errors.New("rate_limited")
	ErrNewChatBudget     = errors.New("new_chat_budget")
	ErrNewChatQuiet      = errors.New("new_chat_quiet_period")
	ErrNewChatsLocked    = errors.New("new_chats_locked")
	ErrIdenticalText     = errors.New("identical_text")
	ErrOutboundPaused    = errors.New("outbound_paused")
	ErrAccountRestricted = errors.New("account_restricted")

	// The provider itself said slow down (WhatsApp IQ 429): queue, don't fail.
	ErrProviderRateLimited = errors.New("provider_rate_limited")
)

// limitError carries a retry time so callers can queue instead of fail.
type limitError struct {
	kind       error
	retryAfter time.Duration
}

func (e *limitError) Error() string {
	return fmt.Sprintf("%v (retry in %s)", e.kind, e.retryAfter.Round(time.Second))
}
func (e *limitError) Unwrap() error { return e.kind }

// RetryAfter reports how long to wait before retrying a limited call.
func RetryAfter(err error) (time.Duration, bool) {
	var le *limitError
	if errors.As(err, &le) {
		return le.retryAfter, true
	}
	return 0, false
}

// bucket is a token bucket: `burst` tokens, refilled one per `every`.
type bucket struct {
	burst  float64
	every  time.Duration
	tokens float64
	last   time.Time
}

func newBucket(burst int, every time.Duration) *bucket {
	return &bucket{burst: float64(burst), every: every, tokens: float64(burst), last: time.Now()}
}

func (b *bucket) take(now time.Time) (bool, time.Duration) {
	b.tokens += float64(now.Sub(b.last)) / float64(b.every)
	if b.tokens > b.burst {
		b.tokens = b.burst
	}
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, time.Duration((1 - b.tokens) * float64(b.every))
}

// window counts events in a rolling window.
type window struct {
	size   time.Duration
	limit  int
	events []time.Time
}

func (w *window) prune(now time.Time) {
	cut := now.Add(-w.size)
	i := 0
	for i < len(w.events) && w.events[i].Before(cut) {
		i++
	}
	w.events = w.events[i:]
}

func (w *window) allow(now time.Time) (bool, time.Duration) {
	w.prune(now)
	if len(w.events) < w.limit {
		return true, 0
	}
	return false, w.events[0].Add(w.size).Sub(now)
}

func (w *window) add(now time.Time) { w.events = append(w.events, now) }

type ChannelLimits struct {
	// Sends: token bucket catching loops and bugs; human replies fit easily.
	SendBurst         int
	SendEvery         time.Duration
	SendPerMinuteHard int
	// Automated/queued sends (not typed by the user just now) are spaced out.
	QueuedSpacing time.Duration
	// New conversations: separate small budget.
	NewChatsWeekOne int
	NewChatsAfter   int
	NewChatQuiet    time.Duration // after (re)link, no new chats
	// Silence after which a message to an existing chat counts as new.
	StaleChatAfter time.Duration
	// Background reads (avatars, profiles, history pages, media re-requests).
	ReadBurst int
	ReadEvery time.Duration
	// Refusals per day before the outbound queue pauses.
	RefusalPause int
	// Visible writes that aren't messages (reactions, edits, unsends): Unipile caps
	// Instagram "actions" (likes, comments…) at 10/hour and 100/day.
	ActionsPerHour int
	ActionsPerDay  int
}

var limitsByChannel = map[string]ChannelLimits{
	"whatsapp": {
		SendBurst: 5, SendEvery: 3 * time.Second, SendPerMinuteHard: 30,
		QueuedSpacing:   15 * time.Second, // Unipile: ≥10–20 s between messages
		NewChatsWeekOne: 5, NewChatsAfter: 20,
		NewChatQuiet:   24 * time.Hour, // Unipile: wait up to 24 h after (re)connect
		StaleChatAfter: 28 * 24 * time.Hour,
		ReadBurst:      10, ReadEvery: 2 * time.Second,
		RefusalPause:   3,
		ActionsPerHour: 30, ActionsPerDay: 200,
	},
	"instagram": {
		SendBurst: 5, SendEvery: 3 * time.Second, SendPerMinuteHard: 20,
		QueuedSpacing:   20 * time.Second,
		NewChatsWeekOne: 5, NewChatsAfter: 10, // Unipile: ≤10 outbound actions/hour
		NewChatQuiet:   24 * time.Hour,
		StaleChatAfter: 28 * 24 * time.Hour,
		ReadBurst:      5, ReadEvery: 2 * time.Second, // mautrix batch_delay 2 s
		RefusalPause:   3,
		ActionsPerHour: 10, ActionsPerDay: 100, // Unipile: ≤10 actions/hour, ≤100/day
	},
	"messenger": {
		SendBurst: 5, SendEvery: 3 * time.Second, SendPerMinuteHard: 20,
		QueuedSpacing:   20 * time.Second,
		NewChatsWeekOne: 5, NewChatsAfter: 15, // Unipile Facebook: start at 15/day
		NewChatQuiet:   24 * time.Hour,
		StaleChatAfter: 28 * 24 * time.Hour,
		ReadBurst:      5, ReadEvery: 2 * time.Second,
		RefusalPause:   3,
		ActionsPerHour: 20, ActionsPerDay: 100,
	},
	// LinkedIn watches session behaviour more closely than Meta and caps new conversations
	// with non-connections hard (docs/ANTI_BAN.md "LinkedIn"): slower bursts, 5 new chats a
	// day in the first week, 10 after (Unipile LinkedIn guidance), fewer actions.
	"linkedin": {
		SendBurst: 3, SendEvery: 5 * time.Second, SendPerMinuteHard: 10,
		QueuedSpacing:   30 * time.Second,
		NewChatsWeekOne: 5, NewChatsAfter: 10,
		NewChatQuiet:   24 * time.Hour,
		StaleChatAfter: 28 * 24 * time.Hour,
		ReadBurst:      3, ReadEvery: 3 * time.Second,
		RefusalPause:   3,
		ActionsPerHour: 10, ActionsPerDay: 80,
	},
	// X (CONTRACT.md §7): cookie sessions, automation-sensitive like LinkedIn, so the same
	// slow numbers. Reads 3 then one per 3 s also gate the first import and fetch_history
	// pages on top of their own 2-6 s gaps. Actions are X's delete for you only (reactions,
	// edits and unsends are refused in v1).
	"x": {
		SendBurst: 3, SendEvery: 5 * time.Second, SendPerMinuteHard: 10,
		QueuedSpacing:   30 * time.Second,
		NewChatsWeekOne: 5, NewChatsAfter: 10,
		NewChatQuiet:   24 * time.Hour,
		StaleChatAfter: 28 * 24 * time.Hour,
		ReadBurst:      3, ReadEvery: 3 * time.Second,
		RefusalPause:   3,
		ActionsPerHour: 10, ActionsPerDay: 80,
	},
}

type Safeguards struct {
	mu       sync.Mutex
	limits   ChannelLimits
	linkedAt time.Time // when this account was (re)linked; drives quiet period and week-one budget

	sends      *bucket
	sendsMin   *window
	newChats   *window
	reads      *bucket
	lastQueued time.Time

	identical map[[32]byte]map[string]time.Time // text hash → thread → last sent
	refusals  *window

	actionsHour *window
	actionsDay  *window

	outboundPausedUntil time.Time
	newChatsLockedUntil time.Time // WhatsApp reach-out time-lock
	restrictedUntil     time.Time // temp ban: the end the provider named
	// heldRetry: signed out, a security check, or a restriction with no end named. It holds for
	// the life of this session and is never saved: the next sign-in is a new session, and the
	// provider says so again if it still stands. How long a refused send waits before it is
	// looked at again. (Until 2026-12-19 this was an end made up a year ahead and saved like a
	// real one, so an account stayed restricted for a year after the person signed in again.)
	heldRetry time.Duration

	// persist hands the parent this state whenever it changes, so a restart keeps
	// pauses and locks (in memory alone, every deploy reset them).
	persist func(map[string]any)
}

func (s *Safeguards) SetPersist(f func(map[string]any)) {
	s.mu.Lock()
	s.persist = f
	s.mu.Unlock()
}

// changed reports the state; call with s.mu held.
func (s *Safeguards) changed() {
	if s.persist == nil {
		return
	}
	ms := func(t time.Time) int64 {
		if t.IsZero() {
			return 0
		}
		return t.UnixMilli()
	}
	evs := func(w *window) []int64 {
		out := make([]int64, len(w.events))
		for i, e := range w.events {
			out[i] = e.UnixMilli()
		}
		return out
	}
	st := map[string]any{
		"paused_until": ms(s.outboundPausedUntil), "new_chats_locked_until": ms(s.newChatsLockedUntil),
		"restricted_end": ms(s.restrictedUntil), "refusals": evs(s.refusals), "new_chats": evs(s.newChats),
	}
	go s.persist(st)
}

// Restore loads the state a previous process saved (JSON numbers arrive as float64).
func (s *Safeguards) Restore(m map[string]any) {
	if m == nil {
		return
	}
	at := func(k string) time.Time {
		if f, ok := m[k].(float64); ok && f > 0 {
			return time.UnixMilli(int64(f))
		}
		return time.Time{}
	}
	evs := func(k string) []time.Time {
		var out []time.Time
		if a, ok := m[k].([]any); ok {
			for _, v := range a {
				if f, ok := v.(float64); ok {
					out = append(out, time.UnixMilli(int64(f)))
				}
			}
		}
		return out
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	// "restricted_until", as saved until 2026-12-19, is not read: it also held the made-up year
	// (heldRetry above). A ban still running is named again by the provider at the next connect.
	for _, f := range []struct {
		dst *time.Time
		key string
	}{{&s.outboundPausedUntil, "paused_until"}, {&s.newChatsLockedUntil, "new_chats_locked_until"}, {&s.restrictedUntil, "restricted_end"}} {
		if t := at(f.key); t.After(*f.dst) {
			*f.dst = t
		}
	}
	s.refusals.events = append(evs("refusals"), s.refusals.events...)
	s.refusals.prune(now)
	s.newChats.events = append(evs("new_chats"), s.newChats.events...)
	s.newChats.prune(now)
}

func NewSafeguards(channel string, linkedAt time.Time) *Safeguards {
	l, ok := limitsByChannel[channel]
	if !ok {
		l = limitsByChannel["messenger"]
	}
	return &Safeguards{
		limits:      l,
		linkedAt:    linkedAt,
		sends:       newBucket(l.SendBurst, l.SendEvery),
		sendsMin:    &window{size: time.Minute, limit: l.SendPerMinuteHard},
		newChats:    &window{size: 24 * time.Hour, limit: l.NewChatsWeekOne},
		actionsHour: &window{size: time.Hour, limit: l.ActionsPerHour},
		actionsDay:  &window{size: 24 * time.Hour, limit: l.ActionsPerDay},
		reads:       newBucket(l.ReadBurst, l.ReadEvery),
		identical:   map[[32]byte]map[string]time.Time{},
		refusals:    &window{size: 24 * time.Hour, limit: l.RefusalPause},
	}
}

type SendIntent struct {
	ThreadID string
	Text     string
	// NewChat: first message to this person, or to a chat silent longer than
	// StaleChatAfter. The connector decides using its own store.
	NewChat bool
	// Queued: not typed by the user in this moment (scheduled, retried, bulk).
	Queued bool
}

// CheckSend admits or refuses one outbound message. On success the send is
// counted; callers must call RecordRefusal if the provider then refuses it.
func (s *Safeguards) CheckSend(in SendIntent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()

	if now.Before(s.restrictedUntil) {
		return &limitError{ErrAccountRestricted, s.restrictedUntil.Sub(now)}
	}
	if s.heldRetry > 0 {
		return &limitError{ErrAccountRestricted, s.heldRetry}
	}
	if now.Before(s.outboundPausedUntil) {
		return &limitError{ErrOutboundPaused, s.outboundPausedUntil.Sub(now)}
	}
	if in.NewChat {
		if now.Before(s.newChatsLockedUntil) {
			return &limitError{ErrNewChatsLocked, s.newChatsLockedUntil.Sub(now)}
		}
		if quietEnd := s.linkedAt.Add(s.limits.NewChatQuiet); now.Before(quietEnd) {
			return &limitError{ErrNewChatQuiet, quietEnd.Sub(now)}
		}
		s.newChats.limit = s.limits.NewChatsAfter
		if now.Sub(s.linkedAt) < 7*24*time.Hour {
			s.newChats.limit = s.limits.NewChatsWeekOne
		}
		if ok, wait := s.newChats.allow(now); !ok {
			return &limitError{ErrNewChatBudget, wait}
		}
	}
	if err := s.checkIdentical(now, in); err != nil {
		return err
	}
	if in.Queued {
		if next := s.lastQueued.Add(jitter(s.limits.QueuedSpacing, 0.3)); now.Before(next) {
			return &limitError{ErrRateLimited, next.Sub(now)}
		}
	}
	if ok, wait := s.sendsMin.allow(now); !ok {
		// A human can't type 30 messages a minute: this is a loop. Pause.
		s.outboundPausedUntil = now.Add(10 * time.Minute)
		logf("safeguards: hard send cap hit, outbound paused 10m")
		return &limitError{ErrOutboundPaused, wait}
	}
	if ok, wait := s.sends.take(now); !ok {
		return &limitError{ErrRateLimited, wait}
	}

	s.sendsMin.add(now)
	if in.NewChat {
		s.newChats.add(now)
		s.changed()
	}
	if in.Queued {
		s.lastQueued = now
	}
	s.recordIdentical(now, in)
	return nil
}

// checkIdentical refuses the same text to more than 3 different chats within
// an hour (WhatsApp temp-ban code 104). Short texts ("ok", "thanks") are exempt.
func (s *Safeguards) checkIdentical(now time.Time, in SendIntent) error {
	norm := strings.ToLower(strings.Join(strings.Fields(in.Text), " "))
	if len(norm) < 20 {
		return nil
	}
	h := sha256.Sum256([]byte(norm))
	threads := s.identical[h]
	n := 0
	for t, at := range threads {
		if now.Sub(at) > time.Hour {
			delete(threads, t)
			continue
		}
		if t != in.ThreadID {
			n++
		}
	}
	if n >= 3 {
		return &limitError{ErrIdenticalText, time.Hour}
	}
	return nil
}

func (s *Safeguards) recordIdentical(now time.Time, in SendIntent) {
	norm := strings.ToLower(strings.Join(strings.Fields(in.Text), " "))
	if len(norm) < 20 {
		return
	}
	h := sha256.Sum256([]byte(norm))
	if s.identical[h] == nil {
		s.identical[h] = map[string]time.Time{}
	}
	s.identical[h][in.ThreadID] = now
}

// RecordRefusal counts a send the provider refused (invalid, restricted,
// 463/475). Past the daily threshold the outbound queue pauses for a day.
func (s *Safeguards) RecordRefusal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	s.refusals.add(now)
	s.refusals.prune(now)
	if len(s.refusals.events) >= s.limits.RefusalPause {
		s.outboundPausedUntil = now.Add(24 * time.Hour)
		logf("safeguards: %d refusals today, outbound paused 24h", len(s.refusals.events))
	}
	s.changed()
}

// CheckRead admits one background read (avatar, profile, history page,
// media re-request). Returns how long to wait when over budget.
// CheckAction admits one reaction, edit, unsend or delete for you: the same pauses and spacing as
// sends, plus its own hourly and daily budget.
func (s *Safeguards) CheckAction() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	if now.Before(s.restrictedUntil) {
		return &limitError{ErrAccountRestricted, s.restrictedUntil.Sub(now)}
	}
	if s.heldRetry > 0 {
		return &limitError{ErrAccountRestricted, s.heldRetry}
	}
	if now.Before(s.outboundPausedUntil) {
		return &limitError{ErrOutboundPaused, s.outboundPausedUntil.Sub(now)}
	}
	for _, w := range []*window{s.actionsHour, s.actionsDay} {
		w.prune(now)
		if len(w.events) >= w.limit {
			return &limitError{ErrRateLimited, w.events[0].Add(w.size).Sub(now)}
		}
	}
	if ok, wait := s.sends.take(now); !ok {
		return &limitError{ErrRateLimited, wait}
	}
	s.actionsHour.add(now)
	s.actionsDay.add(now)
	return nil
}

func (s *Safeguards) CheckRead() (bool, time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reads.take(time.Now())
}

// WaitRead blocks until a background read is admitted or stop closes.
func (s *Safeguards) WaitRead(stop <-chan struct{}) bool {
	for {
		ok, wait := s.CheckRead()
		if ok {
			return true
		}
		select {
		case <-stop:
			return false
		case <-time.After(jitter(wait, 0.2)):
		}
	}
}

func (s *Safeguards) LockNewChats(until time.Time) {
	s.mu.Lock()
	s.newChatsLockedUntil = until
	s.changed()
	s.mu.Unlock()
}

// HoldNewChats locks new chats for d, for a refusal that gave no end. A later end the provider
// already gave (LockNewChats) stays.
func (s *Safeguards) HoldNewChats(d time.Duration) {
	s.mu.Lock()
	if until := time.Now().Add(d); until.After(s.newChatsLockedUntil) {
		s.newChatsLockedUntil = until
		s.changed()
	}
	s.mu.Unlock()
}

func (s *Safeguards) Restrict(until time.Time) {
	s.mu.Lock()
	s.restrictedUntil = until
	s.changed()
	s.mu.Unlock()
}

// Hold stops sends and actions for the rest of this session (see heldRetry).
func (s *Safeguards) Hold(retry time.Duration) {
	s.mu.Lock()
	s.heldRetry = retry
	s.mu.Unlock()
}

func (s *Safeguards) Relinked(at time.Time) {
	s.mu.Lock()
	s.linkedAt = at
	s.mu.Unlock()
}

// jitter spreads d by ±frac so nothing runs on a fixed schedule.
func jitter(d time.Duration, frac float64) time.Duration {
	if d <= 0 {
		return 0
	}
	f := 1 + frac*(2*rand.Float64()-1)
	return time.Duration(float64(d) * f)
}

// Backoff is exponential 2 s → 5 min with ±20 % jitter (CHATS_PLAN §3.1.12).
type Backoff struct {
	attempt int
}

func (b *Backoff) Next() time.Duration {
	d := 2 * time.Second << min(b.attempt, 8)
	if d > 5*time.Minute {
		d = 5 * time.Minute
	}
	b.attempt++
	return jitter(d, 0.2)
}

func (b *Backoff) Reset() { b.attempt = 0 }
