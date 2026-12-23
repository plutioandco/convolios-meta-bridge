package main

import (
	"fmt"
	"testing"

	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
)

// An unauthorized Instagram socket is re-checked with a page reload (instagram.go Disconnected).
// Only a reload the library answers as signed out, a challenge or suspended asks to sign in
// again; a reload that fails because this Mac has no network yet keeps the session redialing.
func TestInstagramUnauthorizedSignsOutOnlyOnARealAnswer(t *testing.T) {
	inbox := func(err error) error { return fmt.Errorf("failed to load inbox: %w", err) }
	for _, tc := range []struct {
		name   string
		err    error
		state  string
		reason string
		stop   bool
	}{
		{"no network yet (Mac just woke)", inbox(fmt.Errorf("%w: dial tcp: lookup www.instagram.com: no such host", httpclient.ErrRequestFailed)), StateWaiting, "disconnected", false},
		{"retries used up", inbox(fmt.Errorf("%w: context deadline exceeded", httpclient.ErrMaxRetriesReached)), StateWaiting, "disconnected", false},
		{"server error", inbox(fmt.Errorf("%w 502", httpclient.ErrUnexpectedError)), StateWaiting, "disconnected", false},
		{"session cookie deleted", inbox(fmt.Errorf("%w: sessionid cookie was deleted", httpclient.ErrTokenInvalidated)), StateNeedsUser, "token_invalidated", true},
		{"sent to the login page", inbox(fmt.Errorf("%w to https://www.instagram.com/login.php", httpclient.ErrTokenInvalidatedRedirect)), StateNeedsUser, "token_invalidated", true},
		{"challenge", inbox(httpclient.RedirectedError{Type: httpclient.ErrChallengeRequired, URL: "https://www.instagram.com/challenge/"}), StateNeedsUser, "challenge_required", true},
		{"suspended", inbox(httpclient.RedirectedError{Type: httpclient.ErrAccountSuspended, URL: "https://www.instagram.com/accounts/suspended/"}), StateRestricted, "account_suspended", true},
		{"rate limited (unchanged: stops, the parent reopens later)", inbox(httpclient.ErrRateLimited), StateWaiting, "error", true},
	} {
		st, stop := afterUnauthorized(tc.err)
		if st.State != tc.state || st.Reason != tc.reason || stop != tc.stop {
			t.Errorf("%s: got %s/%s stop=%v, want %s/%s stop=%v", tc.name, st.State, st.Reason, stop, tc.state, tc.reason, tc.stop)
		}
		if st.Detail == "" {
			t.Errorf("%s: no detail recorded", tc.name)
		}
	}
}
