package main

// find_person: who an "@name" is, asked before a first message to someone Convolios has never seen
// (server findPerson.ts), or whether a phone number has WhatsApp. One lookup the user asked for, for one
// person: Instagram, X, LinkedIn and WhatsApp.
// It never waits: with the account's read budget spent it answers held, with the time to ask again.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/whatsmeow"
	watypes "go.mau.fi/whatsmeow/types"

	"github.com/plutioandco/convolios-meta-bridge/linkedingo"
)

type findPersonParams struct {
	AccountID string `json:"account_id"`
	By        string `json:"by"` // "username", or "phone" (WhatsApp, "+44…")
	Value     string `json:"value"`
}

// FoundPerson is find_person's answer. None with Closed: there is such a person, and the channel says
// this account can't start a chat with them; Handle is still set, for a chat that is already there.
type FoundPerson struct {
	Handle   string `json:"handle,omitempty"` // the id messages from them carry, and send_message takes
	Name     string `json:"name,omitempty"`
	Username string `json:"username,omitempty"`
	None     bool   `json:"none,omitempty"`
	Closed   bool   `json:"closed,omitempty"`
}

// findPersonTime: the whole lookup, under the 30 s the server waits for it (bridge.ts FIND_TIMEOUT_MS).
const findPersonTime = 25 * time.Second

type personFinder interface {
	// FindPerson answers nil when nobody has exactly that name.
	FindPerson(ctx context.Context, username string) (*FoundPerson, error)
}

type numberFinder interface {
	// FindNumber answers nil when the channel says that number has no account.
	FindNumber(ctx context.Context, phone string) (*FoundPerson, error)
}

// FindPerson looks one person up by their exact name on the channel, or by their phone number. -32601
// where the channel has no such lookup (Messenger); everything that can fail answers as a send does
// (sendError).
func (b *Bridge) FindPerson(ctx context.Context, p findPersonParams) (any, *rpcErr) {
	c, err := b.current(p.AccountID)
	if err != nil {
		return nil, internalError(err)
	}
	var find func(context.Context, string) (*FoundPerson, error)
	value := strings.TrimSpace(p.Value)
	switch f := c.(type) {
	case personFinder:
		if p.By == "username" {
			find, value = f.FindPerson, strings.TrimPrefix(value, "@")
		}
	case numberFinder:
		if p.By == "phone" {
			find = f.FindNumber
		}
	}
	if find == nil {
		return nil, &rpcErr{Code: -32601, Message: "this channel can't look people up that way"}
	}
	if value == "" {
		return &FoundPerson{None: true}, nil
	}
	ctx, cancel := context.WithTimeout(ctx, findPersonTime)
	defer cancel()
	res, err := find(ctx, value)
	if err != nil {
		return nil, sendError(err)
	}
	if res == nil {
		return &FoundPerson{None: true}, nil
	}
	return res, nil
}

// ─── WhatsApp ───────────────────────────────────────────────────────────────

// waOnWhatsApp asks WhatsApp which numbers have an account, as its own "New chat" does (tests swap it).
var waOnWhatsApp = func(ctx context.Context, cli *whatsmeow.Client, phones []string) ([]watypes.IsOnWhatsAppResponse, error) {
	return cli.IsOnWhatsApp(ctx, phones)
}

// waNumberWait: how long a lookup WhatsApp answered "too many requests" waits.
const waNumberWait = 15 * time.Minute

var waNumberRe = regexp.MustCompile(`^\+[1-9]\d{6,14}$`)

// FindNumber asks about the one number somebody typed or opened, never a list: numbers checked in bulk
// are what WhatsApp bans for. The handle is the number WhatsApp knows them by, which for a few
// countries differs from the one typed by a digit, and is the one their messages arrive with.
func (c *waConn) FindNumber(ctx context.Context, phone string) (*FoundPerson, error) {
	if !waNumberRe.MatchString(phone) {
		return nil, fmt.Errorf("not an international number (%d characters)", len(phone))
	}
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	res, err := xBounded(ctx, func(ctx context.Context) ([]watypes.IsOnWhatsAppResponse, error) {
		return waOnWhatsApp(ctx, c.cli, []string{phone})
	})
	if errors.Is(err, whatsmeow.ErrIQRateOverLimit) {
		return nil, &limitError{ErrProviderRateLimited, waNumberWait}
	}
	// An answer can come with an error about keeping it: the answer still stands.
	if len(res) == 0 {
		if err == nil {
			err = errors.New("whatsapp answered nothing about the number")
		}
		return nil, err
	}
	if !res[0].IsIn {
		return nil, nil
	}
	found := &FoundPerson{Handle: phone}
	for _, j := range []watypes.JID{res[0].PhoneNumber, res[0].JID} {
		if j.Server == watypes.DefaultUserServer && waNumberRe.MatchString("+"+j.User) {
			found.Handle = "+" + j.User
			break
		}
	}
	return found, nil
}

// ─── Instagram ──────────────────────────────────────────────────────────────

// The Instagram calls behind a first message (tests swap these).
var (
	igSearchUsers = func(ctx context.Context, c *instameow.Client, q string) (*slidetypes.SearchResponse, error) {
		return c.SearchUsers(ctx, q)
	}
	igFetchThreadID = func(ctx context.Context, c *instameow.Client, fbid int64) (*instameow.ThreadIGIDs, error) {
		return c.FetchThreadID(ctx, fbid)
	}
	igSendText = func(ctx context.Context, c *instameow.Client, req *slidetypes.SendTextRequest) (*slidetypes.SendTextResponse, error) {
		return c.SendMessage(ctx, req)
	}
)

// igSearchWait: how long a search Instagram answered "too many requests" waits.
const igSearchWait = 5 * time.Minute

// FindPerson is the search box of instagram.com's "New message", as the library's own bridge asks it
// (igconnector ResolveIdentifier). The handle is the id their messages come from and, for a chat
// between two people, the chat's own id.
func (c *instagramConn) FindPerson(ctx context.Context, username string) (*FoundPerson, error) {
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	// Bounded: told to reload its page, the library does so without watching the context.
	resp, err := xBounded(ctx, func(ctx context.Context) (*slidetypes.SearchResponse, error) {
		return igSearchUsers(ctx, c.client, username)
	})
	if errors.Is(err, httpclient.ErrRateLimited) {
		return nil, &limitError{ErrProviderRateLimited, igSearchWait}
	}
	if err != nil {
		return nil, metaSendError("instagram", err)
	}
	if resp == nil {
		return nil, errors.New("instagram search answered nothing")
	}
	for _, r := range resp.Data.Results {
		if r == nil || r.InteropMessagingUserFBID == 0 || !strings.EqualFold(r.Username, username) {
			continue
		}
		id := strconv.FormatInt(r.InteropMessagingUserFBID, 10)
		c.mu.Lock()
		if c.names == nil {
			c.names = map[string]string{}
		}
		if c.users == nil {
			c.users = map[string]string{}
		}
		if r.FullName != "" {
			c.names[id] = r.FullName
		}
		c.users[id] = r.Username
		c.mu.Unlock()
		return &FoundPerson{Handle: id, Name: r.FullName, Username: r.Username}, nil
	}
	return nil, nil
}

// ─── X ──────────────────────────────────────────────────────────────────────

// FindPerson is the people search of x.com's "New message", then the question that page asks before
// it lets you pick someone: may this account message them. Someone the account already has a chat
// with, or the account itself, isn't asked about.
func (c *xConn) FindPerson(ctx context.Context, username string) (*FoundPerson, error) {
	if c.stopping.Load() || c.userNeeded() || !c.pageLoaded.Load() || c.leg == nil {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector not connected")}
	}
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	ctx, cancel := c.sendCtx(ctx)
	defer cancel()
	lctx := c.libLog.WithContext(ctx)
	res, err := xBounded(lctx, func(ctx context.Context) (*response.SearchResponse, error) {
		return c.leg.Search(ctx, payload.SearchQuery{Query: username, ResultType: payload.SEARCH_RESULT_TYPE_USERS})
	})
	if err != nil {
		return nil, c.lookupError(err)
	}
	var found *FoundPerson
	if res != nil {
		for i := range res.Users {
			u := &res.Users[i]
			if xDigitsRe.MatchString(u.IDStr) && strings.EqualFold(u.ScreenName, username) {
				found = &FoundPerson{Handle: u.IDStr, Name: u.Name, Username: u.ScreenName}
				break
			}
		}
	}
	if found == nil || found.Handle == c.accountID {
		return found, nil
	}
	thread := xDMThread(c.accountID, found.Handle)
	c.mu.Lock()
	known := c.convs[thread] != nil
	c.mu.Unlock()
	if known || c.chatOwned(thread) {
		return found, nil
	}
	if !c.sleep(jitter(xPace.pageGap, 1.0/3)) {
		return nil, c.gateErr(ctx)
	}
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	perms, err := xBounded(lctx, func(ctx context.Context) (*response.GetDMPermissionsResponse, error) {
		return c.leg.GetDMPermissions(ctx, payload.GetDMPermissionsQuery{RecipientIDs: found.Handle, DMUsers: true})
	})
	if err != nil {
		return nil, c.lookupError(err)
	}
	if perms == nil {
		return nil, errors.New("x answered nothing about messaging this person")
	}
	may := perms.Permissions.GetPermissionsForUser(found.Handle)
	if may == nil {
		return nil, errors.New("x answered nothing about messaging this person")
	}
	if !may.CanDM || may.ErrorCode > 0 {
		found.None, found.Closed = true, true
	}
	return found, nil
}

// lookupError: X's answer to a lookup, never its raw text. A lookup sends nothing, so a rate limit is
// a plain wait. The account's status isn't touched: a dead or locked sign-in is the poller's to say
// (onPollError), and one failed lookup must not sign the account out.
func (c *xConn) lookupError(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	kind, _, until := xClassify(err, time.Now())
	switch kind {
	case xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case xErrToken:
		return &notSent{reason: "not_connected", err: errors.New("x lookup: " + xErrDetail(err))}
	}
	return errors.New("x lookup: " + xErrDetail(err))
}

// ─── LinkedIn ───────────────────────────────────────────────────────────────

// liConnection is what NetworkDistance answers for a first-degree connection.
const liConnection = "DISTANCE_1"

// FindPerson reads the profile behind linkedin.com/in/<name>, as opening it does, then whether they
// are a connection: LinkedIn takes a first message only to those (anyone else gets an invite, or
// InMail, which Convolios doesn't send), and a refused one would count towards a sending pause.
// The read is for that one address, not a search: whoever it answers is who the page opens.
func (c *linkedinConn) FindPerson(ctx context.Context, username string) (*FoundPerson, error) {
	if c.out == nil || c.out.api == nil {
		return nil, &notSent{reason: "not_connected", err: errors.New("linkedin connector not connected")}
	}
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	ref, err := c.out.api.ResolveProfile(ctx, username)
	if err != nil {
		var re *linkedingo.ResponseError
		if errors.As(err, &re) && re.StatusCode == http.StatusNotFound {
			return nil, nil
		}
		return nil, linkedinSendError(err, nil) // a refused lookup is no refused message: not counted
	}
	if ref == nil || !liMemberRe.MatchString(ref.ID) {
		return nil, nil
	}
	name := strings.TrimSpace(ref.FirstName + " " + ref.LastName)
	found := &FoundPerson{Handle: ref.ID, Name: name, Username: ref.PublicID}
	if found.Username == "" {
		found.Username = username
	}
	// send_message gets the id back from the server, maybe lowercased: member() needs the real one.
	c.mu.Lock()
	c.lower[strings.ToLower(ref.ID)] = ref.ID
	if name != "" {
		c.names[ref.ID] = name
	}
	c.users[ref.ID] = found.Username
	first := c.first[ref.ID]
	c.mu.Unlock()
	if first || ref.ID == c.selfID {
		return found, nil
	}
	if ok, wait := c.sg.CheckRead(); !ok {
		return nil, &limitError{ErrRateLimited, wait}
	}
	far, err := c.out.api.NetworkDistance(ctx, found.Username)
	if err != nil {
		err = linkedinSendError(err, nil)
		if _, wait := RetryAfter(err); wait {
			return nil, err
		}
		logf("linkedin find_person: connected or not is unknown, left to the send")
		return found, nil
	}
	if far != liConnection {
		found.None, found.Closed = true, true
		return found, nil
	}
	c.mu.Lock()
	c.first[ref.ID] = true
	c.mu.Unlock()
	return found, nil
}
