package main

import (
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
)

// A Messenger history fetch waits for Meta's range to learn whether anything
// older exists (FetchHistory). These feed processTable the tables Meta sends.
func newTestMessenger(t *testing.T) *messengerConn {
	t.Helper()
	jar, err := buildCookieJar(mtypes.Facebook, map[string]string{"c_user": "100", "xs": "x", "datr": "d"})
	if err != nil {
		t.Fatal(err)
	}
	b := NewBridge(t.TempDir())
	return b.newMessengerConn(nil, jar, "100", "", time.Now().Add(-30*24*time.Hour), nil, nil)
}

func wait(c *messengerConn, key int64) chan histRange {
	ch := make(chan histRange, 1)
	c.mu.Lock()
	if c.histWait == nil {
		c.histWait = map[int64]chan histRange{}
	}
	c.histWait[key] = ch
	c.mu.Unlock()
	return ch
}

func got(t *testing.T, ch chan histRange) (histRange, bool) {
	t.Helper()
	select {
	case r := <-ch:
		return r, true
	case <-time.After(200 * time.Millisecond):
		return histRange{}, false
	}
}

func TestMessengerHistoryRangeSaysMoreBefore(t *testing.T) {
	c := newTestMessenger(t)
	ch := wait(c, 5)
	if !c.historyOpen(5) || c.historyOpen(6) {
		t.Fatal("historyOpen should be true only for the thread being fetched")
	}
	c.processTable(&table.LSTable{LSInsertNewMessageRange: []*table.LSInsertNewMessageRange{{ThreadKey: 5, HasMoreBefore: true}}})
	r, ok := got(t, ch)
	if !ok || !r.hasMore || r.count != 0 {
		t.Fatalf("range with more before: got %+v ok=%v", r, ok)
	}
	c.processTable(&table.LSTable{LSInsertNewMessageRange: []*table.LSInsertNewMessageRange{{ThreadKey: 6, HasMoreBefore: false}}})
	if _, ok := got(t, ch); ok {
		t.Fatal("another thread's range must not answer this fetch")
	}
}

func TestMessengerHistoryEndOfChat(t *testing.T) {
	c := newTestMessenger(t)
	ch := wait(c, 7)
	c.processTable(&table.LSTable{LSInsertNewMessageRange: []*table.LSInsertNewMessageRange{{ThreadKey: 7, HasMoreBefore: false}}})
	if r, ok := got(t, ch); !ok || r.hasMore {
		t.Fatalf("range without more before should end the history: %+v ok=%v", r, ok)
	}
	// "Existing range": bool2 && !bool3 clears "has more after" (not an answer); otherwise nothing is older.
	ch = wait(c, 8)
	c.processTable(&table.LSTable{LSUpdateExistingMessageRange: []*table.LSUpdateExistingMessageRange{{ThreadKey: 8, UnknownBool2: true, UnknownBool3: false}}})
	if _, ok := got(t, ch); ok {
		t.Fatal("clearing has-more-after must not answer a backwards fetch")
	}
	c.processTable(&table.LSTable{LSUpdateExistingMessageRange: []*table.LSUpdateExistingMessageRange{{ThreadKey: 8}}})
	if r, ok := got(t, ch); !ok || r.hasMore || r.count != 0 {
		t.Fatalf("existing range with nothing older: %+v ok=%v", r, ok)
	}
}
