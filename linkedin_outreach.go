package main

// LinkedIn outreach: connection requests to people who arrive as profile links, noticing
// when they accept, and the limits that keep an account looking like one person working
// by hand (docs/ANTI_BAN.md, LinkedIn). The first message after an accept is an ordinary
// send_message to the member id (a new chat, under the new-chat budget).
//
// Everything here is per account and persists through sync_progress state "li_outreach",
// so a restart keeps the day's count, the month's notes, a pause and who is pending.

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/plutioandco/convolios-meta-bridge/linkedingo"
)

const (
	liInviteCapWeekOne = 5  // a day, the first week after the first invite
	liInviteCapAfter   = 10 // a day after that
	liNoteCapMonth     = 5  // free accounts get 5 personalised notes a month
	liNoteMax          = 200
	liIdenticalNotes   = 3 // the same note more than this many times a day reads as a bot
	liInviteGap        = 40 * time.Minute
	liDayStartHour     = 8
	liDayEndHour       = 22
	liCantResendWait   = 21 * 24 * time.Hour // LinkedIn's wait after a withdrawn or ignored invite
	liOutreachPause    = 7 * 24 * time.Hour  // after LinkedIn says slow down
	liCheckEvery       = 45 * time.Minute
	liPendingStale     = 30 * 24 * time.Hour
	liPeopleCap        = 1000
	liDoneCap          = 200
)

// Backoff between acceptance checks of one pending invite: soon at first, then rarely.
var liCheckBackoff = []time.Duration{6 * time.Hour, 12 * time.Hour, 24 * time.Hour, 48 * time.Hour, 72 * time.Hour}

// ErrCantResendYet: LinkedIn won't take a new invite to this person until the wait ends.
var ErrCantResendYet = errors.New("linkedin_cant_resend_yet")

// Invite states, per person.
const (
	liInvPending  = "pending"
	liInvAccepted = "accepted"
	liInvStale    = "stale" // pending past liPendingStale: no more checks
	liInvWaiting  = "cant_resend"
)

// Outreach status, for the whole account's invites (messaging has its own safeguards).
const (
	liOutOK         = "ok"
	liOutRestricted = "restricted" // LinkedIn said slow down; clears itself at restricted_until
	liOutNeedsUser  = "needs_user" // logged out; clears on the next good connect
)

type liOutreachAPI interface {
	ResolveProfile(ctx context.Context, identity string) (*linkedingo.ProfileRef, error)
	NetworkDistance(ctx context.Context, identity string) (string, error)
	SendInvitation(ctx context.Context, member linkedingo.URN, note string) error
}

type liInvitee struct {
	PublicID        string `json:"public_id,omitempty"`
	Name            string `json:"name,omitempty"`
	State           string `json:"state"`
	Note            bool   `json:"note,omitempty"`
	ClientID        string `json:"client_id,omitempty"`
	InvitedAt       int64  `json:"invited_at,omitempty"`
	AcceptedAt      int64  `json:"accepted_at,omitempty"`
	CantResendUntil int64  `json:"cant_resend_until,omitempty"`
	NextCheck       int64  `json:"next_check,omitempty"`
	Checks          int    `json:"checks,omitempty"`
}

type liOutreachState struct {
	Day              string                `json:"day,omitempty"` // local YYYY-MM-DD
	InvitesToday     int                   `json:"invites_today"`
	FirstInviteAt    int64                 `json:"first_invite_at,omitempty"`
	NextInviteAt     int64                 `json:"next_invite_at,omitempty"`
	Month            string                `json:"month,omitempty"` // local YYYY-MM
	NotesMonth       int                   `json:"notes_month"`
	NoteHashes       map[string]int        `json:"note_hashes,omitempty"` // today's notes by hash
	RestrictedUntil  int64                 `json:"restricted_until,omitempty"`
	RestrictedReason string                `json:"restricted_reason,omitempty"`
	NeedsUser        bool                  `json:"needs_user,omitempty"`
	People           map[string]*liInvitee `json:"people,omitempty"` // member id ->
	Done             map[string]any        `json:"done,omitempty"`   // client_id -> the answer it got
	DoneOrder        []string              `json:"done_order,omitempty"`
}

type liOutreach struct {
	api     liOutreachAPI
	sg      *Safeguards
	now     func() time.Time
	persist func(liOutreachState)
	// known turns a member id (maybe lowercased by the server) into the real one, and says
	// whether they are already a connection.
	known func(id string) (string, bool)

	send     sync.Mutex // one invite at a time
	mu       sync.Mutex
	st       liOutreachState
	checking atomic.Bool
}

type liInviteParams struct {
	AccountID string `json:"account_id"`
	Profile   string `json:"profile"` // https://www.linkedin.com/in/<slug>, the slug, or a member id "ACo..."
	Note      string `json:"note,omitempty"`
	ClientID  string `json:"client_id"`
}

func newLiOutreach(api liOutreachAPI, sg *Safeguards, persist func(liOutreachState), known func(string) (string, bool)) *liOutreach {
	o := &liOutreach{api: api, sg: sg, now: time.Now, persist: persist, known: known}
	o.st.People = map[string]*liInvitee{}
	o.st.Done = map[string]any{}
	o.st.NoteHashes = map[string]int{}
	return o
}

// restoreOutreach wires the account's outreach and loads what a previous process saved.
// A connect only gets here with a working session, so a saved "needs user" is over.
func (c *linkedinConn) restoreOutreach(state map[string]any) {
	c.out = newLiOutreach(c.client, c.sg, func(st liOutreachState) {
		c.emit(EvSyncProgress, map[string]any{"state": map[string]any{"li_outreach": st}})
	}, c.knownMember)
	c.out.load(state["li_outreach"])
}

func (c *linkedinConn) knownMember(id string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	real, ok := c.lower[strings.ToLower(id)]
	if !ok {
		return id, false
	}
	return real, c.first[real]
}

func (o *liOutreach) load(raw any) {
	if raw == nil {
		return
	}
	b, err := json.Marshal(raw)
	if err != nil {
		return
	}
	var st liOutreachState
	if json.Unmarshal(b, &st) != nil {
		return
	}
	if st.People == nil {
		st.People = map[string]*liInvitee{}
	}
	if st.Done == nil {
		st.Done = map[string]any{}
	}
	if st.NoteHashes == nil {
		st.NoteHashes = map[string]int{}
	}
	st.NeedsUser = false
	o.mu.Lock()
	o.st = st
	o.mu.Unlock()
}

// saveLocked hands the state to the parent; call with o.mu held.
func (o *liOutreach) saveLocked() {
	if o.persist == nil {
		return
	}
	b, _ := json.Marshal(o.st)
	var cp liOutreachState
	_ = json.Unmarshal(b, &cp)
	go o.persist(cp)
}

func liMs(t time.Time) int64 { return t.UnixMilli() }

// rollLocked starts a new day or month on the counters; call with o.mu held.
func (o *liOutreach) rollLocked(now time.Time) {
	if d := now.Format("2006-01-02"); o.st.Day != d {
		o.st.Day, o.st.InvitesToday, o.st.NoteHashes = d, 0, map[string]int{}
	}
	if m := now.Format("2006-01"); o.st.Month != m {
		o.st.Month, o.st.NotesMonth = m, 0
	}
}

func (o *liOutreach) capLocked(now time.Time) int {
	if o.st.FirstInviteAt == 0 || now.Sub(time.UnixMilli(o.st.FirstInviteAt)) < 7*24*time.Hour {
		return liInviteCapWeekOne
	}
	return liInviteCapAfter
}

func (o *liOutreach) statusLocked(now time.Time) string {
	switch {
	case o.st.NeedsUser:
		return liOutNeedsUser
	case now.Before(time.UnixMilli(o.st.RestrictedUntil)):
		return liOutRestricted
	}
	return liOutOK
}

// nextDayStart is the next 8:00 local, give or take a few minutes.
func nextDayStart(now time.Time) time.Time {
	start := time.Date(now.Year(), now.Month(), now.Day(), liDayStartHour, 0, 0, 0, now.Location())
	if !now.Before(start) {
		start = start.AddDate(0, 0, 1)
	}
	return start.Add(jitter(20*time.Minute, 1) + 5*time.Minute)
}

func inWorkingHours(now time.Time) bool {
	return now.Hour() >= liDayStartHour && now.Hour() < liDayEndHour
}

// liProfileIdentity reads who a profile reference names: a member id, or a vanity name
// from a profile link or given bare.
func liProfileIdentity(s string) (string, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", false
	}
	if rest, ok := strings.CutPrefix(s, "urn:li:fsd_profile:"); ok {
		s = rest
	}
	if liMemberRe.MatchString(s) {
		return s, true
	}
	if strings.Contains(s, "linkedin.com/") || strings.HasPrefix(s, "/in/") {
		i := strings.Index(s, "/in/")
		if i < 0 {
			return "", false
		}
		s = s[i+4:]
		if j := strings.IndexAny(s, "/?#"); j >= 0 {
			s = s[:j]
		}
		if u, err := url.PathUnescape(s); err == nil {
			s = u
		}
	}
	if s == "" || len(s) > 100 || strings.ContainsAny(s, "/?#: \t\n") {
		return "", false
	}
	return s, true
}

func noteHash(note string) string {
	h := sha256.Sum256([]byte(strings.ToLower(strings.Join(strings.Fields(note), " "))))
	return fmt.Sprintf("%x", h[:8])
}

// Invite sends one connection request. Every limit answers before anything leaves:
// working hours, the day's cap, the spacing between invites, the month's notes, the same
// note over and over, and LinkedIn's own "slow down" or "can't resend yet".
func (o *liOutreach) Invite(ctx context.Context, p liInviteParams) (map[string]any, error) {
	o.send.Lock()
	defer o.send.Unlock()

	note := strings.TrimSpace(p.Note)
	if len([]rune(note)) > liNoteMax {
		return nil, &notSent{reason: "linkedin_note_too_long", err: fmt.Errorf("note is %d characters, the limit is %d", len([]rune(note)), liNoteMax)}
	}
	identity, ok := liProfileIdentity(p.Profile)
	if !ok {
		return nil, &notSent{reason: "not_found", err: errors.New("not a LinkedIn profile link, vanity name or member id")}
	}

	o.mu.Lock()
	if prev, ok := o.st.Done[p.ClientID]; ok && p.ClientID != "" {
		o.mu.Unlock()
		if m, ok := prev.(map[string]any); ok {
			out := map[string]any{"duplicate": true}
			for k, v := range m {
				out[k] = v
			}
			return out, nil
		}
		return map[string]any{"duplicate": true}, nil
	}
	if err := o.admitLocked(o.now(), note); err != nil {
		o.mu.Unlock()
		return nil, err
	}
	o.mu.Unlock()

	// Who is it. A member id needs no request; a vanity name is one profile read.
	ref := &linkedingo.ProfileRef{ID: identity}
	if liMemberRe.MatchString(identity) {
		real, _ := o.known(identity)
		if strings.ToLower(real) == real {
			return nil, &notSent{reason: "not_found", err: errors.New("member id arrived lowercased and isn't one this account has seen; send the profile link")}
		}
		ref.ID = real
	} else {
		if id := o.byPublicID(identity); id != "" {
			ref.ID, ref.PublicID = id, identity
		} else {
			if o.sg != nil {
				if ok, wait := o.sg.CheckRead(); !ok {
					return nil, &limitError{ErrRateLimited, wait}
				}
			}
			r, err := o.api.ResolveProfile(ctx, identity)
			if err != nil {
				return nil, o.sortError(err)
			}
			ref = r
		}
	}
	if !liMemberRe.MatchString(ref.ID) {
		return nil, &notSent{reason: "not_found", err: errors.New("profile has no member id")}
	}

	now := o.now()
	o.mu.Lock()
	if per := o.st.People[ref.ID]; per != nil {
		switch {
		case per.State == liInvPending:
			o.mu.Unlock()
			return nil, &providerRefusal{reason: "linkedin_already_invited", err: errors.New("an invite to this person is still pending")}
		case per.State == liInvAccepted:
			o.mu.Unlock()
			return nil, &providerRefusal{reason: "linkedin_already_connected", err: errors.New("already a connection")}
		case now.Before(time.UnixMilli(per.CantResendUntil)):
			wait := time.UnixMilli(per.CantResendUntil).Sub(now)
			o.mu.Unlock()
			return nil, &limitError{ErrCantResendYet, wait}
		}
	}
	if _, first := o.known(ref.ID); first {
		o.mu.Unlock()
		return nil, &providerRefusal{reason: "linkedin_already_connected", err: errors.New("already a connection")}
	}
	// Check again: the profile read took time.
	if err := o.admitLocked(now, note); err != nil {
		o.mu.Unlock()
		return nil, err
	}
	o.mu.Unlock()
	if o.sg != nil {
		if err := o.sg.CheckAction(); err != nil {
			return nil, err
		}
	}

	// Count it before it goes, so a crash mid-request can never let one more through.
	o.mu.Lock()
	o.rollLocked(now)
	o.st.InvitesToday++
	if o.st.FirstInviteAt == 0 {
		o.st.FirstInviteAt = liMs(now)
	}
	o.st.NextInviteAt = liMs(now.Add(jitter(liInviteGap, 0.5)))
	if note != "" {
		o.st.NotesMonth++
		o.st.NoteHashes[noteHash(note)]++
	}
	o.saveLocked()
	o.mu.Unlock()

	err := o.api.SendInvitation(ctx, linkedingo.NewURN(ref.ID).AsFsdProfile(), note)
	now = o.now()
	o.mu.Lock()
	defer o.mu.Unlock()
	if err != nil {
		var re *linkedingo.ResponseError
		if errors.As(err, &re) && note != "" && re.StatusCode < 500 {
			o.st.NotesMonth-- // LinkedIn counts only notes it took
		}
		if errors.As(err, &re) && re.Code == "CANT_RESEND_YET" {
			o.personLocked(ref).State = liInvWaiting
			o.st.People[ref.ID].CantResendUntil = liMs(now.Add(liCantResendWait))
			o.saveLocked()
			return nil, &limitError{ErrCantResendYet, liCantResendWait}
		}
		sorted := o.sortErrorLocked(err, now)
		if !errors.As(err, &re) && !errors.Is(err, linkedingo.ErrTokenInvalidated) && !errors.Is(err, linkedingo.ErrClientIsNil) {
			// Unclear whether it went: treat it as pending so it is never sent twice.
			o.pendingLocked(ref, note != "", p.ClientID, now)
		}
		o.saveLocked()
		return nil, sorted
	}
	o.pendingLocked(ref, note != "", p.ClientID, now)
	res := map[string]any{
		"ok": true, "member_id": ref.ID, "public_id": ref.PublicID, "state": liInvPending,
		"invites_today": o.st.InvitesToday, "invite_cap": o.capLocked(now),
	}
	if p.ClientID != "" {
		o.st.Done[p.ClientID] = res
		o.st.DoneOrder = append(o.st.DoneOrder, p.ClientID)
		for len(o.st.DoneOrder) > liDoneCap {
			delete(o.st.Done, o.st.DoneOrder[0])
			o.st.DoneOrder = o.st.DoneOrder[1:]
		}
	}
	o.saveLocked()
	return res, nil
}

// admitLocked runs every limit that needs no request; call with o.mu held.
func (o *liOutreach) admitLocked(now time.Time, note string) error {
	o.rollLocked(now)
	switch o.statusLocked(now) {
	case liOutNeedsUser:
		return &notSent{reason: "linkedin_logged_out", err: errors.New("LinkedIn needs signing in again")}
	case liOutRestricted:
		return &limitError{ErrAccountRestricted, time.UnixMilli(o.st.RestrictedUntil).Sub(now)}
	}
	if !inWorkingHours(now) {
		return &limitError{ErrRateLimited, nextDayStart(now).Sub(now)}
	}
	if o.st.InvitesToday >= o.capLocked(now) {
		return &limitError{ErrNewChatBudget, nextDayStart(now).Sub(now)}
	}
	if next := time.UnixMilli(o.st.NextInviteAt); now.Before(next) {
		return &limitError{ErrRateLimited, next.Sub(now)}
	}
	if note != "" {
		if o.st.NotesMonth >= liNoteCapMonth {
			return &notSent{reason: "linkedin_note_budget", err: fmt.Errorf("%d notes used this month; send without a note", o.st.NotesMonth)}
		}
		if o.st.NoteHashes[noteHash(note)] >= liIdenticalNotes {
			return &limitError{ErrIdenticalText, nextDayStart(now).Sub(now)}
		}
	}
	return nil
}

func (o *liOutreach) byPublicID(public string) string {
	o.mu.Lock()
	defer o.mu.Unlock()
	for id, per := range o.st.People {
		if strings.EqualFold(per.PublicID, public) {
			return id
		}
	}
	return ""
}

func (o *liOutreach) personLocked(ref *linkedingo.ProfileRef) *liInvitee {
	per := o.st.People[ref.ID]
	if per == nil {
		per = &liInvitee{}
		o.st.People[ref.ID] = per
	}
	if ref.PublicID != "" {
		per.PublicID = ref.PublicID
	}
	if n := strings.TrimSpace(ref.FirstName + " " + ref.LastName); n != "" {
		per.Name = n
	}
	return per
}

func (o *liOutreach) pendingLocked(ref *linkedingo.ProfileRef, note bool, clientID string, now time.Time) {
	per := o.personLocked(ref)
	per.State, per.Note, per.ClientID = liInvPending, note, clientID
	per.InvitedAt, per.AcceptedAt, per.Checks = liMs(now), 0, 0
	per.NextCheck = liMs(now.Add(jitter(liCheckBackoff[0], 0.4)))
	o.pruneLocked(now)
}

// pruneLocked keeps the people list bounded: old accepted and stale ones go first.
func (o *liOutreach) pruneLocked(now time.Time) {
	if len(o.st.People) <= liPeopleCap {
		return
	}
	ids := make([]string, 0, len(o.st.People))
	for id, per := range o.st.People {
		if per.State != liInvPending {
			ids = append(ids, id)
		}
	}
	slices.SortFunc(ids, func(a, b string) int {
		return int(o.st.People[a].InvitedAt - o.st.People[b].InvitedAt)
	})
	for _, id := range ids {
		if len(o.st.People) <= liPeopleCap {
			break
		}
		if now.Before(time.UnixMilli(o.st.People[id].CantResendUntil)) {
			continue
		}
		delete(o.st.People, id)
	}
}

func (o *liOutreach) sortError(err error) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	out := o.sortErrorLocked(err, o.now())
	o.saveLocked()
	return out
}

// sortErrorLocked turns a LinkedIn answer into a code; "slow down" pauses invites (not
// messaging) for a week, a lost session waits for the user. Call with o.mu held.
func (o *liOutreach) sortErrorLocked(err error, now time.Time) error {
	if errors.Is(err, linkedingo.ErrClientIsNil) {
		return &notSent{reason: "not_connected", err: err}
	}
	if errors.Is(err, linkedingo.ErrTokenInvalidated) {
		o.st.NeedsUser = true
		return &providerRefusal{reason: "linkedin_logged_out", err: err}
	}
	var re *linkedingo.ResponseError
	if !errors.As(err, &re) {
		return err
	}
	code := strings.ToUpper(re.Code)
	switch {
	case re.StatusCode == http.StatusUnauthorized:
		o.st.NeedsUser = true
		return &providerRefusal{reason: "linkedin_logged_out", err: err}
	case re.StatusCode == http.StatusTooManyRequests || re.StatusCode == 999 ||
		strings.Contains(code, "LIMIT") || strings.Contains(code, "QUOTA") || strings.Contains(code, "THROTTLE"):
		o.st.RestrictedUntil = liMs(now.Add(liOutreachPause))
		o.st.RestrictedReason = fmt.Sprintf("%d %s", re.StatusCode, re.Code)
		return &limitError{ErrAccountRestricted, liOutreachPause}
	case re.StatusCode == http.StatusNotFound || code == "PROFILE_NOT_FOUND":
		return &providerRefusal{reason: "not_found", err: err}
	case re.StatusCode >= 400 && re.StatusCode < 500:
		if o.sg != nil {
			o.sg.RecordRefusal()
		}
		return &providerRefusal{reason: "linkedin_refused", err: err}
	}
	return err
}

// accepted marks a pending invite accepted: the person now shows as a connection (a
// message from them, or the check below). Costs no request.
func (o *liOutreach) accepted(id string) {
	if o == nil {
		return
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	per := o.st.People[id]
	if per == nil || (per.State != liInvPending && per.State != liInvStale) {
		return
	}
	per.State, per.AcceptedAt, per.NextCheck = liInvAccepted, liMs(o.now()), 0
	logf("linkedin outreach: invite accepted")
	o.saveLocked()
}

// due is the pending invite most overdue for a check, if any.
func (o *liOutreach) due(now time.Time) (string, string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	best, bestAt, public := "", int64(0), ""
	for id, per := range o.st.People {
		if per.State != liInvPending {
			continue
		}
		if now.Sub(time.UnixMilli(per.InvitedAt)) > liPendingStale {
			per.State, per.NextCheck = liInvStale, 0
			o.saveLocked()
			continue
		}
		if per.NextCheck > liMs(now) {
			continue
		}
		if best == "" || per.NextCheck < bestAt {
			best, bestAt, public = id, per.NextCheck, per.PublicID
		}
	}
	return best, public
}

// checkOne asks about at most one pending invite: one profile read, like opening the
// person's page. Returns whether a request was made.
func (o *liOutreach) checkOne(ctx context.Context) bool {
	now := o.now()
	o.mu.Lock()
	status := o.statusLocked(now)
	o.mu.Unlock()
	if status != liOutOK || !inWorkingHours(now) {
		return false
	}
	id, public := o.due(now)
	if id == "" {
		return false
	}
	if o.sg != nil {
		if ok, _ := o.sg.CheckRead(); !ok {
			return false
		}
	}
	who := public
	if who == "" {
		who = id
	}
	dist, err := o.api.NetworkDistance(ctx, who)
	now = o.now()
	o.mu.Lock()
	defer o.mu.Unlock()
	per := o.st.People[id]
	if per == nil || per.State != liInvPending {
		return true
	}
	if err != nil {
		_ = o.sortErrorLocked(err, now)
		per.NextCheck = liMs(now.Add(jitter(liCheckBackoff[0], 0.4)))
		o.saveLocked()
		return true
	}
	if dist == "DISTANCE_1" {
		per.State, per.AcceptedAt, per.NextCheck = liInvAccepted, liMs(now), 0
		logf("linkedin outreach: invite accepted (check)")
	} else {
		per.Checks++
		step := liCheckBackoff[min(per.Checks, len(liCheckBackoff)-1)]
		per.NextCheck = liMs(now.Add(jitter(step, 0.4)))
	}
	o.saveLocked()
	return true
}

// startChecker runs the acceptance checks until the connection stops: it wakes at an
// irregular interval and looks at one invite at most, inside working hours only.
func (o *liOutreach) startChecker(ctx context.Context, stop <-chan struct{}) {
	if o == nil || !o.checking.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer o.checking.Store(false)
		for {
			select {
			case <-stop:
				return
			case <-time.After(jitter(liCheckEvery, 0.5)):
			}
			o.checkOne(ctx)
		}
	}()
}

// State reports the day's and month's use against the caps, the pause, and each person.
func (o *liOutreach) State() map[string]any {
	now := o.now()
	o.mu.Lock()
	defer o.mu.Unlock()
	o.rollLocked(now)
	counts := map[string]int{}
	people := map[string]any{}
	for id, per := range o.st.People {
		counts[per.State]++
		people[id] = *per
	}
	out := map[string]any{
		"status":        o.statusLocked(now),
		"invites_today": o.st.InvitesToday, "invite_cap": o.capLocked(now),
		"notes_month": o.st.NotesMonth, "note_cap": liNoteCapMonth,
		"counts": counts, "people": people,
	}
	if o.st.NextInviteAt > liMs(now) {
		out["next_invite_at"] = o.st.NextInviteAt
	}
	if o.st.RestrictedUntil > liMs(now) {
		out["restricted_until"], out["restricted_reason"] = o.st.RestrictedUntil, o.st.RestrictedReason
	}
	return out
}

// ─── RPC ──────────────────────────────────────────────────────────────────────

func (b *Bridge) linkedinConn(accountID string) (*linkedinConn, error) {
	c, err := b.current(accountID)
	if err != nil {
		return nil, err
	}
	lc, ok := c.(*linkedinConn)
	if !ok || lc.out == nil {
		return nil, errors.New("not a LinkedIn account")
	}
	return lc, nil
}

// LinkedInInvite: li_invite {account_id, profile, note?, client_id}. Errors are the send
// codes (-32010 with retry_after_ms, -32011 refused, -32012 not sent).
func (b *Bridge) LinkedInInvite(ctx context.Context, p liInviteParams) (any, *rpcErr) {
	c, err := b.linkedinConn(p.AccountID)
	if err != nil {
		return nil, sendError(&notSent{reason: "not_connected", err: err})
	}
	if p.Profile == "" || p.ClientID == "" {
		return nil, invalidParams(errors.New("profile and client_id required"))
	}
	res, err := c.out.Invite(ctx, p)
	if err != nil {
		return nil, sendError(err)
	}
	return res, nil
}

// LinkedInOutreachState: li_outreach_state {account_id}.
func (b *Bridge) LinkedInOutreachState(_ context.Context, p beginEventsParams) (any, *rpcErr) {
	c, err := b.linkedinConn(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	return c.out.State(), nil
}
