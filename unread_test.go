package main

import (
	"context"
	"encoding/json"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waSyncAction"
	watypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// The setting names the chat's last message the way a message key does: whose it is, the group
// member for a group, and nothing when there is no message to name.
func TestChatReadPatchNamesTheLastMessage(t *testing.T) {
	ctx := context.Background()
	c, _, _ := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	dm, group := lidJID("111222333"), watypes.NewJID("120363000000000001", watypes.GroupServer)
	const atMs = int64(1766000000123)

	action := func(p appstate.PatchInfo, chat watypes.JID) *waSyncAction.MarkChatAsReadAction {
		t.Helper()
		if p.Type != appstate.WAPatchRegularLow || len(p.Mutations) != 1 {
			t.Fatalf("patch = %s with %d changes", p.Type, len(p.Mutations))
		}
		m := p.Mutations[0]
		if len(m.Index) != 2 || m.Index[0] != appstate.IndexMarkChatAsRead || m.Index[1] != chat.String() {
			t.Fatalf("index = %v, want the chat %s", m.Index, chat)
		}
		return m.Value.GetMarkChatAsReadAction()
	}

	cases := []struct {
		name        string
		chat        watypes.JID
		ext         string
		fromMe      bool
		participant string
	}{
		{"theirs in a chat", dm, "111222333@lid/3EB0AAAA", false, ""},
		{"ours by number", dm, "971500000001@s.whatsapp.net/3EB0BBBB", true, ""},
		{"ours by LID", dm, "45550100000001@lid/3EB0CCCC", true, ""},
		{"a member's in a group", group, "555666777@lid/3EB0DDDD", false, "555666777@lid"},
		{"ours in a group", group, "971500000001@s.whatsapp.net/3EB0EEEE", true, "971500000001@s.whatsapp.net"},
	}
	for _, tc := range cases {
		a := action(c.chatReadPatch(tc.chat, false, lastMessage{LastExternalID: tc.ext, LastAtMs: atMs}), tc.chat)
		if a.GetRead() {
			t.Errorf("%s: says read, want unread", tc.name)
		}
		r := a.GetMessageRange()
		if r.GetLastMessageTimestamp() != atMs/1000 || len(r.GetMessages()) != 1 || r.GetMessages()[0].GetTimestamp() != atMs/1000 {
			t.Fatalf("%s: range = %v", tc.name, r)
		}
		k := r.GetMessages()[0].GetKey()
		_, id, _ := parseExtID(tc.ext)
		if k.GetRemoteJID() != tc.chat.String() || k.GetID() != id || k.GetFromMe() != tc.fromMe || k.GetParticipant() != tc.participant {
			t.Errorf("%s: key = %v", tc.name, k)
		}
		if (k.Participant != nil) != (tc.participant != "") {
			t.Errorf("%s: participant set = %v", tc.name, k.Participant != nil)
		}
	}

	if a := action(c.chatReadPatch(dm, true, lastMessage{LastExternalID: "111222333@lid/3EB0AAAA", LastAtMs: atMs}), dm); !a.GetRead() {
		t.Error("taking the mark off says unread")
	}

	// Nothing that can be named: the time alone (now), as for an empty chat.
	for _, last := range []lastMessage{{}, {LastExternalID: "111222333@lid/3EB0AAAA"}, {LastExternalID: "3EB0AAAA", LastAtMs: atMs},
		{LastExternalID: "111222333@lid/", LastAtMs: atMs}, {LastExternalID: "/3EB0AAAA", LastAtMs: atMs}, {LastExternalID: "call:77", LastAtMs: atMs}} {
		r := action(c.chatReadPatch(dm, false, last), dm).GetMessageRange()
		if len(r.GetMessages()) != 0 {
			t.Errorf("%+v: names a message: %v", last, r.GetMessages())
		}
		if got := time.Unix(r.GetLastMessageTimestamp(), 0); time.Since(got) > time.Minute || time.Until(got) > time.Minute {
			t.Errorf("%+v: time = %s, want now", last, got)
		}
	}
}

// The chats marked from here are kept in the session store, and a mark goes when the chat was read
// after it was made.
func TestUnreadMarksAreKept(t *testing.T) {
	ctx := context.Background()
	c, container, db := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	const thread = "111222333@lid"
	rows := func() (n int) {
		t.Helper()
		if err := db.QueryRowContext(ctx, `SELECT count(*) FROM convolios_unread_marks`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	restarted := func() *waConn { return &waConn{cli: c.cli, container: container} }

	if at := c.unreadMarkedAt(ctx, thread); !at.IsZero() {
		t.Fatalf("a chat never marked reads as marked at %s", at)
	}
	first := time.Now().Add(-time.Hour)
	c.rememberUnread(ctx, thread, first)
	c.rememberUnread(ctx, "999@lid", first)
	if at := c.unreadMarkedAt(ctx, thread); !at.Equal(first) {
		t.Fatalf("marked at %s, want %s", at, first)
	}
	if at := restarted().unreadMarkedAt(ctx, thread); at.UnixMilli() != first.UnixMilli() {
		t.Fatalf("after a restart: marked at %s, want %s", at, first)
	}

	// Read before the mark was made: the mark stays.
	c.forgetUnread(ctx, thread, first.Add(-time.Second))
	if c.unreadMarkedAt(ctx, thread).IsZero() || rows() != 2 {
		t.Fatal("a read older than the mark took it off")
	}
	// Marked again meanwhile: a read that only covers the first mark leaves the new one.
	second := first.Add(10 * time.Minute)
	c.rememberUnread(ctx, thread, second)
	c.forgetUnread(ctx, thread, first)
	if at := c.unreadMarkedAt(ctx, thread); !at.Equal(second) || rows() != 2 {
		t.Fatalf("marked at %s with %d rows, want the second mark kept", at, rows())
	}
	c.forgetUnread(ctx, thread, second)
	if at := c.unreadMarkedAt(ctx, thread); !at.IsZero() || rows() != 1 {
		t.Fatalf("after its read: marked at %s with %d rows", at, rows())
	}
	r := restarted()
	if !r.unreadMarkedAt(ctx, thread).IsZero() || r.unreadMarkedAt(ctx, "999@lid").IsZero() {
		t.Fatal("after a restart: the dropped mark is back, or the other chat's is gone")
	}

	// A session with no store still remembers until it ends.
	bare := &waConn{}
	bare.rememberUnread(ctx, thread, first)
	if bare.unreadMarkedAt(ctx, thread).IsZero() {
		t.Fatal("no store: the mark isn't remembered")
	}
	bare.forgetUnread(ctx, thread, first)
	if !bare.unreadMarkedAt(ctx, thread).IsZero() {
		t.Fatal("no store: the mark isn't dropped")
	}
}

// A chat read on the phone after our mark has nothing left to take off; an older read, and our own
// mark coming back, leave it. What the phone said still reaches the app either way.
func TestPhoneReadDropsOurUnreadMark(t *testing.T) {
	ctx := context.Background()
	c, _, _ := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	told := 0
	c.b = &Bridge{}
	c.b.SetNotifier(func(string, any) { told++ })
	chat := lidJID("111222333")
	thread := c.chatThread(chat)
	marked := time.Now().Add(-time.Minute)
	c.rememberUnread(ctx, thread, marked)
	phone := func(read bool, at time.Time) {
		c.handle(&events.MarkChatAsRead{JID: chat, Timestamp: at, Action: &waSyncAction.MarkChatAsReadAction{Read: proto.Bool(read)}})
	}

	phone(true, marked.Add(-time.Hour))
	if c.unreadMarkedAt(ctx, thread).IsZero() {
		t.Fatal("a read from before the mark dropped it")
	}
	phone(false, marked.Add(time.Second))
	if c.unreadMarkedAt(ctx, thread).IsZero() {
		t.Fatal("our own mark coming back dropped it")
	}
	phone(true, marked.Add(30*time.Second))
	if !c.unreadMarkedAt(ctx, thread).IsZero() {
		t.Fatal("a read on the phone after the mark left it remembered")
	}
	if told != 3 {
		t.Fatalf("the app was told %d times, want 3", told)
	}
}

// A mark waits for the account's settings without using the action budget up, and counts as one
// action once it goes out. Taking our own mark off isn't held back by a full budget, only by an
// account that is paused or restricted.
func TestChatReadWaitsAndCounts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, _, _ := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	c.sg = NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	const thread = "111222333@lid"
	counted := func() int { return len(c.sg.actionsHour.events) }
	waits := func(what string, err error) {
		t.Helper()
		if e := sendError(err); !errors.Is(err, errAppStateResyncing) || e.Code != -32010 {
			t.Fatalf("%s: %v, want a wait for the settings (-32010)", what, err)
		}
		if counted() != 0 {
			t.Fatalf("%s: %d actions counted, want none", what, counted())
		}
		if !c.unreadMarkedAt(ctx, thread).IsZero() {
			t.Fatalf("%s: remembered as marked", what)
		}
	}

	// The settings are being synced again.
	c.appStateFullSyncs = map[appstate.WAPatchName]time.Time{appstate.WAPatchRegularLow: time.Now()}
	waits("settings out of step", c.MarkUnread(ctx, markUnreadParams{ThreadID: thread}))
	// WhatsApp can't be reached (this session isn't connected).
	c.appStateFullSyncs = nil
	waits("offline", c.MarkUnread(ctx, markUnreadParams{ThreadID: thread}))

	// Reading the chat: a mark that can't be taken off yet never fails the read, and stays remembered.
	marked := time.Now()
	c.rememberUnread(ctx, thread, marked)
	if err := c.MarkRead(ctx, markReadParams{ThreadID: thread}); err != nil {
		t.Fatalf("the read failed with its mark: %v", err)
	}
	if !c.unreadMarkedAt(ctx, thread).Equal(marked) || counted() != 0 {
		t.Fatalf("after a read that couldn't take the mark off: marked at %s, %d actions", c.unreadMarkedAt(ctx, thread), counted())
	}

	// Going out: one action each.
	if err := c.admitChatRead(false); err != nil || counted() != 1 {
		t.Fatalf("a mark with room in the budget: %v, %d counted", err, counted())
	}
	// The hour's budget is full: a new mark waits, taking one off still goes.
	for len(c.sg.actionsHour.events) < c.sg.actionsHour.limit {
		c.sg.actionsHour.add(time.Now())
	}
	if err := c.admitChatRead(false); !errors.Is(err, ErrRateLimited) {
		t.Fatalf("a mark over the hour's budget: %v, want a wait", err)
	}
	if err := c.admitChatRead(true); err != nil {
		t.Fatalf("taking a mark off over the hour's budget: %v", err)
	}
	// A restricted account writes nothing.
	c.sg.Restrict(time.Now().Add(time.Hour))
	for _, read := range []bool{false, true} {
		if err := c.admitChatRead(read); !errors.Is(err, ErrAccountRestricted) {
			t.Fatalf("restricted account, read=%v: %v", read, err)
		}
	}
}

// Which answers leave a mark remembered: sent, and any answer that may have come after WhatsApp
// took it. Never one that didn't go out or was refused.
func TestMaybeMarked(t *testing.T) {
	cases := []struct {
		err  error
		want bool
	}{
		{nil, true},
		{errors.New("failed to fetch app state after sending update: websocket not connected"), true},
		{context.DeadlineExceeded, true},
		{&limitError{errAppStateResyncing, time.Minute}, false},
		{&limitError{ErrRateLimited, time.Second}, false},
		{&providerRefusal{reason: "app_state_refused", err: whatsmeow.ErrAppStateUpdate}, false},
	}
	for _, tc := range cases {
		if got := maybeMarked(tc.err); got != tc.want {
			t.Errorf("%v: remembered = %v, want %v", tc.err, got, tc.want)
		}
	}
}

type unreadRecorder struct {
	Connector
	got []markUnreadParams
}

func (*unreadRecorder) AccountID() string { return "acct" }
func (r *unreadRecorder) MarkUnread(_ context.Context, p markUnreadParams) error {
	r.got = append(r.got, p)
	return nil
}

type noUnreadConn struct{ Connector }

func (noUnreadConn) AccountID() string { return "acct" }

// mark_unread reaches the connector with the chat and its last message; a channel with no way to
// do it answers a refusal (-32011), which nobody tries again.
func TestMarkUnreadRPC(t *testing.T) {
	ctx := context.Background()
	rec := &unreadRecorder{}
	s := NewServer(&Bridge{conn: rec})
	raw := json.RawMessage(`{"account_id":"acct","thread_id":"111222333@lid","last_external_id":"111222333@lid/3EB0AAAA","last_at_ms":1766000000123}`)
	if _, e := s.dispatch(ctx, "mark_unread", raw); e != nil {
		t.Fatalf("mark_unread: %+v", e)
	}
	want := markUnreadParams{AccountID: "acct", ThreadID: "111222333@lid", lastMessage: lastMessage{LastExternalID: "111222333@lid/3EB0AAAA", LastAtMs: 1766000000123}}
	if len(rec.got) != 1 || rec.got[0] != want {
		t.Fatalf("the connector got %+v", rec.got)
	}
	// mark_read carries the same two fields (WhatsApp takes our mark off with them).
	var read markReadParams
	if err := json.Unmarshal(raw, &read); err != nil || read.lastMessage != want.lastMessage {
		t.Fatalf("mark_read params = %+v (%v)", read, err)
	}

	_, e := NewServer(&Bridge{conn: noUnreadConn{}}).dispatch(ctx, "mark_unread", raw)
	if e == nil || e.Code != -32011 {
		t.Fatalf("a channel with no way to mark unread answered %+v", e)
	}
	if data, _ := e.Data.(map[string]any); data["reason"] != "unread_unsupported" {
		t.Fatalf("its reason = %v", data["reason"])
	}
}

// LinkedIn's mark is one of the account's actions: counted once when it goes out, and held back
// before it reaches LinkedIn when the budget is full.
func TestLinkedInMarkUnreadCounts(t *testing.T) {
	ctx := context.Background()
	sg := NewSafeguards("linkedin", time.Now().Add(-30*24*time.Hour))
	b := &Bridge{conn: &linkedinConn{sg: sg}}
	// No client in this test: an admitted mark gets as far as the call and comes back "not sent".
	if _, e := b.MarkUnread(ctx, markUnreadParams{ThreadID: "2-abc"}); e == nil || e.Code != -32012 || len(sg.actionsHour.events) != 1 {
		t.Fatalf("an admitted mark: %+v, %d actions counted, want not sent (-32012) and 1", e, len(sg.actionsHour.events))
	}
	for len(sg.actionsHour.events) < sg.actionsHour.limit {
		sg.actionsHour.add(time.Now())
	}
	if _, e := b.MarkUnread(ctx, markUnreadParams{ThreadID: "2-abc"}); e == nil || e.Code != -32010 {
		t.Fatalf("over the hour's budget: %+v, want a wait (-32010)", e)
	}
}
