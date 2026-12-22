package main

import (
	"context"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/util/jsontime"
)

// The chat-list catch-up (sync/bridge.ts background): a chat-list page names
// every chat on it, read or not, so the scheduler can bring in the ones the
// store has no messages for; a chat's newest page continues backwards.

func igThread(key int64, last time.Time, group bool) slidetypes.Node[slidetypes.WrappedThreadInfo] {
	return slidetypes.Node[slidetypes.WrappedThreadInfo]{Node: slidetypes.WrappedThreadInfo{
		AsIGDirectThread: &slidetypes.ThreadInfo{ThreadKey: key, IsGroup: group, LastActivityTimestampMS: jsontime.UnixMilliString{Time: last}},
	}}
}

func TestChatPageListsReadChatsToo(t *testing.T) {
	last := time.UnixMilli(1_760_000_000_000)
	page := igChatPage(slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]]{
		Edges: []slidetypes.Node[slidetypes.WrappedThreadInfo]{
			igThread(111, last, false), // read: no SlideMessages at all
			igThread(222, time.Time{}, true),
			{Node: slidetypes.WrappedThreadInfo{}}, // not a DM thread
		},
		PageInfo: slidetypes.PageInfo{EndCursor: "next", HasNextPage: true},
	})
	if len(page.Threads) != 2 || page.Threads[0].ThreadID != "111" || page.Threads[0].LastMs != last.UnixMilli() || page.Threads[0].Group {
		t.Fatalf("first chat: %+v", page.Threads)
	}
	if page.Threads[1].ThreadID != "222" || page.Threads[1].LastMs != 0 || !page.Threads[1].Group {
		t.Fatalf("second chat (no activity time, group): %+v", page.Threads[1])
	}
	if page.Cursor != "next" || !page.HasMore {
		t.Fatalf("paging: %+v", page)
	}
}

func TestChatPageEmptyEndsTheList(t *testing.T) {
	page := igChatPage(slidetypes.Edged[slidetypes.Node[slidetypes.WrappedThreadInfo]]{PageInfo: slidetypes.PageInfo{HasNextPage: true}})
	if page.HasMore || page.Threads == nil || len(page.Threads) != 0 {
		t.Fatalf("an empty page must end the list (and encode threads as []): %+v", page)
	}
}

func TestLatestPageContinuesBackwards(t *testing.T) {
	msgs := &slidetypes.SlideMessages{
		Edges:    make([]slidetypes.Node[*slidetypes.Message], 20),
		PageInfo: slidetypes.PageInfo{EndCursor: "older", HasNextPage: true},
	}
	r := igLatestResult(&slidetypes.ThreadInfo{SlideMessages: msgs})
	if r.Count != 20 || !r.HasMore || r.Cursor != "older" {
		t.Fatalf("latest page: %+v", r)
	}
	if r := igLatestResult(nil); r.Count != 0 || r.HasMore {
		t.Fatalf("no thread: %+v", r)
	}
	if r := igLatestResult(&slidetypes.ThreadInfo{SlideMessages: &slidetypes.SlideMessages{PageInfo: slidetypes.PageInfo{HasNextPage: true}}}); r.HasMore {
		t.Fatalf("an empty page has nothing older: %+v", r)
	}
}

// Messenger's chat list can't resume across restarts: the scheduler is told so.
func TestMessengerHasNoChatCatchUp(t *testing.T) {
	c := newTestMessenger(t)
	c.b.conn = c
	for name, call := range map[string]func() (any, *rpcErr){
		"list_chats":   func() (any, *rpcErr) { return c.b.ListChats(context.Background(), listChatsParams{}) },
		"fetch_latest": func() (any, *rpcErr) { return c.b.FetchLatest(context.Background(), historyParams{ThreadID: "5"}) },
	} {
		res, err := call()
		m, ok := res.(map[string]any)
		if err != nil || !ok || m["none"] != true {
			t.Fatalf("%s on Messenger: got %v, %v", name, res, err)
		}
	}
}
