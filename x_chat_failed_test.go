package main

// X Chat events the processor fails on (x_chat.go page, isolate, settleFailed): one message that
// can't be decrypted must not fail every catch-up (Leo's Mac log, 23 Dec: 56 catch-ups in a row
// failed on "secretbox decrypt failed" and X stopped importing). The library's own processor
// decrypts here, on invented keys. Every id, key and message here is invented; nothing reaches
// any X host.

import (
	"context"
	"slices"
	"strconv"
	"testing"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
)

// xcRealProc puts the library's own processor (on c's key store) under a fresh X Chat
// transport, handing what it opens and the gaps it finds to that transport, as start does.
func xcRealProc(c *xConn, lib *xcLib) (*xChat, *twittermeow.XChatEventProcessor) {
	p := twittermeow.NewClient(nil, c.store, zerolog.Nop()).GetXChatProcessor()
	fx := xtiFake(c, lib, p, false)
	p.SetEventHandler(fx.onEvent)
	p.SetGapHandler(fx.onGap)
	return fx, p
}

// xcSealedEvt is a message of conv from xtOther sealed with xcKey's key (version 1). bad: its
// contents don't open with that key (secretbox decrypt fails, as in Leo's Mac log).
func xcSealedEvt(t *testing.T, seq, conv string, bad bool) string {
	t.Helper()
	return xcEncEvt(t, xcSealedAt(t, seq, "", conv, xtSentMs, bad))
}

// xcSealedAt is xcSealedEvt's event, sent at ms, after prev ("" none) as X chains a chat's events.
func xcSealedAt(t *testing.T, seq, prev, conv, ms string, bad bool) *payload.MessageEvent {
	t.Helper()
	k := make([]byte, 32)
	for i := range k {
		k[i] = byte(i + 1)
	}
	contents, err := crypto.EncryptMessageEntryContentsRaw(&payload.MessageEntryContents{
		Message: &payload.MessageContents{MessageText: ptr.Ptr("invented " + seq)}}, k)
	if err != nil {
		t.Fatal(err)
	}
	if bad {
		for i := range contents {
			contents[i] ^= 0x5a
		}
	}
	evt := &payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(xtOther), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(ms),
		Detail: &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{
			Contents: contents, ConversationKeyVersion: ptr.Ptr("1")}}}
	if prev != "" {
		evt.PreviousSequenceId = ptr.Ptr(prev)
	}
	return evt
}

// A catch-up page with one message that can't be decrypted between two good ones: the catch-up
// goes through, both good ones are imported, the bad one is given up at once (no retry can read
// it), and the checkpoint moves past it. The next catch-up goes through too.
func TestXChatUndecryptableEvent(t *testing.T) {
	for _, kind := range []string{"snapshot", "delta"} {
		t.Run(kind, func(t *testing.T) {
			c, rec, _, lib, _ := xcConn(t, false)
			conv := xchatConvID(xtThread)
			xcKey(t, c, conv)
			fx, p := xcRealProc(c, lib)
			events := []string{xcSealedEvt(t, "14", conv, false), xcSealedEvt(t, "12", conv, true), xcSealedEvt(t, "10", conv, false)}
			page := response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("14")}
			if kind == "delta" {
				page.EncodedMessageEvents = events
				page.MessageEventsCursor = &response.XChatMessageEventsCursor{PullFinished: true}
			} else {
				item := response.XChatInboxItem{EncodedMessageEvents: events}
				item.ConversationDetail.ConversationID = conv
				page.Items = []response.XChatInboxItem{item}
				page.InboxCursor = response.XChatInboxCursor{PullFinished: true}
			}
			lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
				return xcInit(page), nil
			}
			for round := 1; round <= 2; round++ {
				if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
					t.Fatalf("catch-up %d failed: %v", round, err)
				}
				got := rec.msgIDs()
				slices.Sort(got)
				if !slices.Equal(got, xcExt("10", "14")) {
					t.Fatalf("after catch-up %d: imported %v, want %v", round, got, xcExt("10", "14"))
				}
				if p.SequenceCheckpointBlocked() {
					failed, convs, gaps, oldest := p.CheckpointBlockers()
					t.Fatalf("after catch-up %d: checkpoint held (failed %d in %d chats, gaps %d, oldest %q)", round, failed, convs, gaps, oldest)
				}
				if got := c.stateValue(xChatStateSeq); got != "14" {
					t.Fatalf("after catch-up %d: checkpoint %q, want 14", round, got)
				}
				if n := len(fx.failedNow()); n != 0 {
					t.Fatalf("after catch-up %d: %d failed events still saved", round, n)
				}
			}
		})
	}
}

// An event that fails for a reason a retry may cure (here the fake processor fails it, its
// contents read fine) holds the checkpoint and is asked for again by the next catch-ups, up to
// xChatPace.failTries of them; then it is given up, its chat is caught up and the checkpoint
// moves past it.
func TestXChatFailedEventGivenUp(t *testing.T) {
	c, _, fx, lib, proc := xcConn(t, false)
	xChatPace.failTries = 3
	conv := xchatConvID(xtThread)
	proc.failing = map[string]string{"20": conv}
	proc.unresolved = map[string]bool{conv: true}
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("30"),
			EncodedMessageEvents: []string{xcPageEvt(t, "20", conv)},
			MessageEventsCursor:  &response.XChatMessageEventsCursor{PullFinished: true}}), nil
	}
	for round := 1; round <= xChatPace.failTries; round++ {
		if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
			t.Fatalf("catch-up %d failed: %v", round, err)
		}
		proc.mu.Lock()
		failed, caught := len(proc.failed), slices.Clone(proc.caughtUp)
		proc.mu.Unlock()
		saved := c.stateValue(xChatStateSeq)
		if round < xChatPace.failTries {
			if failed != 1 || len(caught) != 0 || saved != "" {
				t.Fatalf("catch-up %d: failed %d, caught up %v, checkpoint %q (want it held)", round, failed, caught, saved)
			}
			continue
		}
		if failed != 0 || !slices.Equal(caught, []string{conv}) || saved != "30" {
			t.Fatalf("catch-up %d: failed %d, caught up %v, checkpoint %q (want it given up)", round, failed, caught, saved)
		}
	}
	if n := len(fx.failedNow()); n != 0 {
		t.Fatalf("%d failed events still saved", n)
	}
}

// A live gap repair that fails (the chat's page can't be fetched right after a reconnect) leaves
// its chat unresolved, which holds the checkpoint. The next reconnect's catch-up must repair the
// chat and let the checkpoint move on. A delta catch-up pages the missed event itself. A snapshot
// item is cut at the newest message already sent (boundary), so the missed event, older than
// that, has to come from the chat's page: on 0.3.48 nothing repaired it there, and the
// checkpoint stopped moving, silently, until that chat got another message.
func TestXChatLiveGapRepairFailed(t *testing.T) {
	sent, err := strconv.ParseInt(xtSentMs, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	at := func(s int64) string { return strconv.FormatInt(sent+s*1000, 10) }
	for _, kind := range []string{"delta", "snapshot"} {
		t.Run(kind, func(t *testing.T) {
			ctx := context.Background()
			c, rec, _, lib, _ := xcConn(t, false)
			conv := xchatConvID(xtThread)
			xcKey(t, c, conv)
			fx, p := xcRealProc(c, lib)
			e10 := xcSealedAt(t, "10", "", conv, at(0), false)
			e20 := xcSealedAt(t, "20", "10", conv, at(1), false)
			e30 := xcSealedAt(t, "30", "20", conv, at(2), false)
			page := response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("10"), EncodedMessageEvents: []string{xcEncEvt(t, e10)},
				MessageEventsCursor: &response.XChatMessageEventsCursor{PullFinished: true}}
			lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
				return xcInit(page), nil
			}
			if err := fx.onConnect(ctx, xcNoDrain); err != nil {
				t.Fatalf("first catch-up failed: %v", err)
			}
			if got := c.stateValue(xChatStateSeq); got != "10" {
				t.Fatalf("after the first catch-up: checkpoint %q, want 10", got)
			}

			// The socket comes back; 20 was sent while it was down, and 30 comes live. Its gap
			// repair can't fetch the chat's page (lib.conv is nil: no network).
			p.MarkReconnected()
			if err := p.ProcessMessage(ctx, &payload.Message{MessageEvent: e30}); err != nil {
				t.Fatal(err)
			}
			if !p.ConversationGapUnresolved(conv) || c.stateValue(xChatStateSeq) != "10" {
				t.Fatalf("after the failed repair: unresolved %v, checkpoint %q (want it held at 10)",
					p.ConversationGapUnresolved(conv), c.stateValue(xChatStateSeq))
			}

			// The next reconnect: X answers what came after the checkpoint (delta) or the whole
			// inbox (snapshot); the chat's page can be fetched now.
			lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
				return xcPage(t, conv, false, "30", "20", "10"), nil
			}
			fetched := lib.count("conv:")
			page = response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("30")}
			if kind == "delta" {
				page.EncodedMessageEvents = []string{xcEncEvt(t, e20), xcEncEvt(t, e30)}
				page.MessageEventsCursor = &response.XChatMessageEventsCursor{PullFinished: true}
			} else {
				item := response.XChatInboxItem{EncodedMessageEvents: []string{xcEncEvt(t, e30), xcEncEvt(t, e20)}}
				item.ConversationDetail.ConversationID = conv
				page.Items = []response.XChatInboxItem{item}
				page.InboxCursor = response.XChatInboxCursor{PullFinished: true}
			}
			p.MarkReconnected()
			if err := fx.onConnect(ctx, xcNoDrain); err != nil {
				t.Fatalf("second catch-up failed: %v", err)
			}
			got := rec.msgIDs()
			slices.Sort(got)
			got = slices.Compact(got)
			if !slices.Equal(got, xcExt("10", "20", "30")) {
				t.Fatalf("imported %v, want %v", got, xcExt("10", "20", "30"))
			}
			if p.ConversationGapUnresolved(conv) || p.SequenceCheckpointBlocked() {
				failed, convs, gaps, oldest := p.CheckpointBlockers()
				t.Fatalf("after the second catch-up: unresolved %v, checkpoint held (failed %d in %d chats, gaps %d, oldest %q)",
					p.ConversationGapUnresolved(conv), failed, convs, gaps, oldest)
			}
			if got := c.stateValue(xChatStateSeq); got != "30" {
				t.Fatalf("after the second catch-up: checkpoint %q, want 30", got)
			}
			// A delta page carries the missed event: no page fetch. A snapshot fetches the chat once.
			want := map[string]int{"delta": 0, "snapshot": 1}[kind]
			if n := lib.count("conv:") - fetched; n != want {
				t.Fatalf("second catch-up fetched the chat's page %d times, want %d", n, want)
			}
		})
	}
}
