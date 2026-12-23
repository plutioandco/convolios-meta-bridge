package main

// X Chat events the processor fails on (x_chat.go page, isolate, settleFailed): one message that
// can't be decrypted must not fail every catch-up (Leo's Mac log, 23 Dec: 56 catch-ups in a row
// failed on "secretbox decrypt failed" and X stopped importing). The library's own processor
// decrypts here, on invented keys. Every id, key and message here is invented; nothing reaches
// any X host.

import (
	"context"
	"encoding/base64"
	"slices"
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
	b, err := payload.Encode(&payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(xtOther), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(xtSentMs),
		Detail: &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{
			Contents: contents, ConversationKeyVersion: ptr.Ptr("1")}}})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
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
