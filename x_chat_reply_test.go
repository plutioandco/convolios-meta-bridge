package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"testing"

	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// xcSendAll makes every encrypted send succeed, X naming them seqs in turn, and keeps what each
// was asked to send.
func xcSendAll(t *testing.T, lib *xcLib, seqs ...string) *xcSent {
	t.Helper()
	ans := make([]*response.SendMessageMutationResponse, len(seqs))
	for i, s := range seqs {
		ans[i] = xcSendAnswer(t, s)
	}
	s := &xcSent{}
	lib.send = func(_ context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.opts = append(s.opts, o)
		return ans[min(len(s.opts), len(ans))-1], nil
	}
	return s
}

// xcReplyP is a reply to replyTo, with the words the server sends of it.
func xcReplyP(text, replyTo, replyText string) sendParams {
	p := xtSendP(xtThread, text)
	p.ReplyToID, p.ReplyText = replyTo, replyText
	return p
}

// xcPreview is a reply preview in words a failure message can show.
func xcPreview(pv *payload.ReplyingToPreview) string {
	if pv == nil {
		return "no quote"
	}
	return fmt.Sprintf("id=%s seq=%s sender=%d name=%q text=%q", ptr.Val(pv.ReplyingToMessageId),
		ptr.Val(pv.ReplyingToMessageSequenceId), ptr.Val(pv.SenderId), ptr.Val(pv.SenderDisplayName), ptr.Val(pv.MessageText))
}

// xcName is the name the test connection knows id by, "" for none.
func xcName(c *xConn, id string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if u := c.users[id]; u != nil {
		return u.Name
	}
	return ""
}

func xcWant(seq, uuid, sender, name, text string) string {
	n, _ := strconv.ParseInt(sender, 10, 64)
	return fmt.Sprintf("id=%s seq=%s sender=%d name=%q text=%q", uuid, seq, n, name, text)
}

// A reply into an encrypted chat carries the quote as X's own apps send it: the replied-to
// message's uuid, sequence id and sender (from the message X Chat handed over), the sender's name
// and the server's words of it. A reply to our own send names our message. A message this helper
// never saw goes as text alone, and still goes. Every send is the one request, nothing looked up.
func TestXChatSendReplyQuote(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcKey(t, c, conv)
	sent := xcSendAll(t, lib, "700", "701", "702")
	c.mu.Lock()
	c.users = map[string]*types.User{xtOther: {IDStr: xtOther, Name: "Bo Test", ScreenName: "bo_test"}}
	c.mu.Unlock()
	xtiCaught(fx)
	in := xcMsg("650", conv, xtOther)
	in.RequestID = "1f0c3c2e-0000-4000-8000-000000000650"
	fx.onEvent(context.Background(), in)

	if _, err := c.Send(context.Background(), xcReplyP("yes", "x:650", " see you at 6 ")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Send(context.Background(), xcReplyP("and me", "x:700", "yes")); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Send(context.Background(), xcReplyP("old", "x:555", "never seen")); err != nil {
		t.Fatal(err)
	}
	o := sent.all()
	for _, s := range o {
		t.Logf("sent %q, quote: %s", s.Text, xcPreview(s.ReplyTo))
	}
	if len(o) != 3 {
		t.Fatalf("%d sends", len(o))
	}
	if got, want := xcPreview(o[0].ReplyTo), xcWant("650", in.RequestID, xtOther, "Bo Test", "see you at 6"); got != want {
		t.Fatalf("reply to Bo:\n got %s\nwant %s", got, want)
	}
	if got, want := xcPreview(o[1].ReplyTo), xcWant("700", o[0].MessageID, xtSelf, "", "yes"); got != want {
		t.Fatalf("reply to our own send:\n got %s\nwant %s", got, want)
	}
	if o[2].ReplyTo != nil || o[2].Text != "old" {
		t.Fatalf("a message never seen: %s, text %q", xcPreview(o[2].ReplyTo), o[2].Text)
	}
	if got := lib.list(); !slices.Equal(got, []string{"send:" + conv, "send:" + conv, "send:" + conv}) {
		t.Fatalf("requests %v", got)
	}
}

// The unencrypted send takes the same quote.
func TestXChatSendPlainReplyQuote(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcLooks(fx, lib, xcNoKey)
	sent := xcPlainOK(t, lib, "710")
	fx.markOwned(xtThread)
	xtiCaught(fx)
	in := xcMsg("660", conv, xtOther)
	in.RequestID = "1f0c3c2e-0000-4000-8000-000000000660"
	fx.onEvent(context.Background(), in)
	if _, err := c.Send(context.Background(), xcReplyP("ok", "x:660", "")); err != nil {
		t.Fatal(err)
	}
	o := sent.all()
	if len(o) != 1 {
		t.Fatalf("%d sends", len(o))
	}
	if got, want := xcPreview(o[0].ReplyTo), xcWant("660", in.RequestID, xtOther, xcName(c, xtOther), ""); got != want || o[0].ReplyTo.MessageText != nil {
		t.Fatalf("plain reply:\n got %s\nwant %s", got, want)
	}
}

// What a reply needs is kept for every message a page fetched, the ones already sent to the
// server too (a page after a restart repeats them), never for a notice; X giving no uuid falls
// back to the sequence id (the reference's fallback), and a later look never forgets a uuid.
func TestXChatRememberPages(t *testing.T) {
	c, _, fx, _, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	old := xcMsg("600", conv, xtOther)
	old.RequestID = "uuid-600"
	newer := xcMsg("620", conv, xtSelf)
	note := xcMsg("610", conv, xtOther)
	note.MessageData.Notice = &types.MessageNotice{Type: types.MessageNoticeUndecryptable, KeyVersion: "1"}
	fx.emitPage(xtThread, []xChatPageEvt{{"620", newer}, {"610", note}, {"600", old}}, "615", "", true, false)

	if got, want := xcPreview(fx.replyPreview(xtThread, "600", "")), xcWant("600", "uuid-600", xtOther, xcName(c, xtOther), ""); got != want {
		t.Fatalf("a message before the page's start:\n got %s\nwant %s", got, want)
	}
	if got, want := xcPreview(fx.replyPreview(xtThread, "620", "")), xcWant("620", "620", xtSelf, xcName(c, xtSelf), ""); got != want {
		t.Fatalf("no uuid from X:\n got %s\nwant %s", got, want)
	}
	if pv := fx.replyPreview(xtThread, "610", ""); pv != nil {
		t.Fatalf("a notice is quoted: %s", xcPreview(pv))
	}
	if pv := fx.replyPreview(xtHidden, "600", ""); pv != nil {
		t.Fatalf("another chat's message is quoted: %s", xcPreview(pv))
	}
	again := xcMsg("600", conv, xtOther)
	fx.remember(xtThread, again)
	if got := ptr.Val(fx.replyPreview(xtThread, "600", "").ReplyingToMessageId); got != "uuid-600" {
		t.Fatalf("the uuid was forgotten: %s", got)
	}
}

// The newest xChatMsgCap messages are kept, the oldest go first; safe from many goroutines.
func TestXChatRememberBounded(t *testing.T) {
	_, _, fx, _, _ := xcConn(t, false)
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := g; i < xChatMsgCap+100; i += 4 {
				fx.rememberMsg(xtThread, strconv.Itoa(1000+i), "", xtOther)
			}
		}()
	}
	wg.Wait()
	fx.mu.Lock()
	n, order := len(fx.msgMeta), len(fx.msgOrder)
	fx.mu.Unlock()
	if n != xChatMsgCap || order != xChatMsgCap {
		t.Fatalf("kept %d (order %d), want %d", n, order, xChatMsgCap)
	}
	fx.rememberMsg(xtThread, "1", "", xtOther)
	fx.rememberMsg(xtThread, "x", "", xtOther)
	fx.rememberMsg(xtThread, "2", "", "")
	if fx.replyPreview(xtThread, "1", "") == nil || fx.replyPreview(xtThread, "2", "") != nil {
		t.Fatal("a newest message is not kept, or one without a sender is")
	}
}
