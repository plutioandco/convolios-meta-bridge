package main

// X Chat transport tests (x_chat.go, x_chat_send.go): pure unit tests on a fake library and a
// fake processor. Every id, key and message here is invented; nothing reaches any X host.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// ─── fakes ─────────────────────────────────────────────────────────────────

var errXcNoNetwork = errors.New("xc: no network")

// xcLib is a fake X Chat library: each request is recorded ("initial:", "inbox:", "conv:",
// "refresh:", "send:", "plain:", "accept:", "upload:") and answered by its func, or refused when
// that is nil.
type xcLib struct {
	mu    sync.Mutex
	calls []string
	times []time.Time
	from  []string // each conversation page ask's min_local_sequence_id
	km    *crypto.KeyManager

	initial func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error)
	inbox   func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error)
	conv    func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error)
	refresh func(ctx context.Context, conv string) error
	send    func(context.Context, twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error)
	plain   func(context.Context, twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error)
	accept  func(ctx context.Context, conv, other string) (*payload.MessageEvent, error)
	del     func(context.Context, twittermeow.DeleteXChatMessageOpts) error
}

var _ xChatLib = (*xcLib)(nil)

func (l *xcLib) note(s string) {
	l.mu.Lock()
	l.calls = append(l.calls, s)
	l.times = append(l.times, time.Now())
	l.mu.Unlock()
}

// count is the number of requests starting with prefix.
func (l *xcLib) count(prefix string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.calls {
		if strings.HasPrefix(s, prefix) {
			n++
		}
	}
	return n
}

// list is every request so far, in order.
func (l *xcLib) list() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.calls)
}

// timesOf is when each request starting with prefix went out.
func (l *xcLib) timesOf(prefix string) []time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []time.Time
	for i, s := range l.calls {
		if strings.HasPrefix(s, prefix) {
			out = append(out, l.times[i])
		}
	}
	return out
}

func (l *xcLib) GetInitialXChatPage(ctx context.Context, v *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
	l.note("initial:" + v.MaxLocalSequenceId)
	if l.initial == nil {
		return nil, errXcNoNetwork
	}
	return l.initial(ctx, v)
}

func (l *xcLib) GetInboxPageRequest(ctx context.Context, v *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
	s := "inbox:"
	if c := v.ContinueCursor; c != nil {
		s += c.MaxLocalSequenceID + "|" + c.CursorId + "|" + c.GraphSnapshotId
	}
	l.note(s)
	if l.inbox == nil {
		return nil, errXcNoNetwork
	}
	return l.inbox(ctx, v)
}

func (l *xcLib) GetConversationPage(ctx context.Context, v *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
	l.note("conv:" + v.ConversationID)
	l.mu.Lock()
	l.from = append(l.from, v.MinLocalSequenceID)
	l.mu.Unlock()
	if v.MinLocalSequenceID == "" {
		// real X, 19 Dec 2026: HTTP 422 GRAPHQL_VALIDATION_FAILED, variable min_local_sequence_id "must be defined"
		return nil, errors.New("xc: 422 min_local_sequence_id must be defined")
	}
	if l.conv == nil {
		return nil, errXcNoNetwork
	}
	return l.conv(ctx, v)
}

func (l *xcLib) RefreshConversationKeys(ctx context.Context, conv string) error {
	l.note("refresh:" + conv)
	if l.refresh == nil {
		return errXcNoNetwork
	}
	return l.refresh(ctx, conv)
}

func (l *xcLib) SendEncryptedMessage(ctx context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
	l.note("send:" + o.ConversationID)
	if l.send == nil {
		return nil, errXcNoNetwork
	}
	return l.send(ctx, o)
}

func (l *xcLib) SendUnencryptedMessage(ctx context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
	l.note("plain:" + o.ConversationID)
	if l.plain == nil {
		return nil, errXcNoNetwork
	}
	return l.plain(ctx, o)
}

func (l *xcLib) AcceptMessageRequest(ctx context.Context, conv, other string) (*payload.MessageEvent, error) {
	l.note("accept:" + conv + "|" + other)
	if l.accept == nil {
		return nil, errXcNoNetwork
	}
	return l.accept(ctx, conv, other)
}

func (l *xcLib) DeleteXChatMessage(ctx context.Context, o twittermeow.DeleteXChatMessageOpts) error {
	l.note("delete:" + o.ConversationID + "|" + strings.Join(o.SequenceIDs, ","))
	if l.del == nil {
		return errXcNoNetwork
	}
	return l.del(ctx, o)
}

func (l *xcLib) UploadXChatMedia(_ context.Context, conv, _ string, _ []byte, _ time.Duration) (*twittermeow.XChatMediaUploadResult, error) {
	l.note("upload:" + conv)
	return nil, errXcNoNetwork
}

func (l *xcLib) StartXChatWebsocket(ctx context.Context) error {
	<-ctx.Done()
	return ctx.Err()
}

func (l *xcLib) SetXChatEventHandler(twittermeow.XChatEventHandler)               {}
func (l *xcLib) SetXChatConnectHandler(twittermeow.XChatConnectHandler)           {}
func (l *xcLib) SetXChatStateHandler(twittermeow.XChatStateHandler)               {}
func (l *xcLib) SetXChatRuntimeGen(uint64)                                        {}
func (l *xcLib) SetXChatGapHandler(twittermeow.XChatGapHandler)                   {}
func (l *xcLib) SetConversationDataCallback(twittermeow.ConversationDataCallback) {}
func (l *xcLib) GetKeyManager() *crypto.KeyManager                                { return l.km }

// xcProc is a fake event processor: it decrypts nothing and keeps the checkpoint callback.
type xcProc struct {
	mu         sync.Mutex
	cb         twittermeow.SequenceIDCallback
	blocked    bool
	caps       []string
	maxHandled string            // MaxHandledSequenceID's answer
	convSeq    map[string]string // ConversationSequenceID's answer, per conversation
	persist    func(context.Context, map[string]string) error
	failing    map[string]string // the events each delta page fails on (seq -> conversation)
	failed     map[string]string // the failed events it holds
	unresolved map[string]bool   // conversations with an unresolved gap
	caughtUp   []string          // MarkConversationCaughtUp's conversations
}

var _ xChatProc = (*xcProc)(nil)

func (p *xcProc) RetryFailedEventPersistence(context.Context) error { return nil }
func (p *xcProc) ResolveInboxItemFailures(context.Context, *response.XChatInboxItem) error {
	return nil
}
func (p *xcProc) SetSequenceIDCallback(cb twittermeow.SequenceIDCallback) {
	p.mu.Lock()
	p.cb = cb
	p.mu.Unlock()
}
func (p *xcProc) MaxHandledSequenceID() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.maxHandled
}
func (p *xcProc) MarkConversationGapUnresolved(string) {}
func (p *xcProc) SequenceCheckpointBlocked() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.blocked || len(p.failed) > 0 || len(p.unresolved) > 0
}
func (p *xcProc) CheckpointBlockers() (int, int, int, string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	chats, oldest := map[string]bool{}, ""
	for seq, conv := range p.failed {
		chats[conv] = true
		if oldest == "" || xSeqLess(seq, oldest) {
			oldest = seq
		}
	}
	return len(p.failed), len(chats), len(p.unresolved), oldest
}
func (p *xcProc) SetFailedEventPersistence(failed map[string]string, persist func(context.Context, map[string]string) error) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.failed, p.persist = maps.Clone(failed), persist
	return nil
}
func (p *xcProc) MarkConversationCaughtUp(conv string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.caughtUp = append(p.caughtUp, conv)
	delete(p.unresolved, conv)
}
func (p *xcProc) ConversationGapUnresolved(conv string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.unresolved[conv]
}
func (p *xcProc) ConversationSequenceID(conv string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.convSeq[conv]
}
func (p *xcProc) CapHandledSequenceID(limit string) {
	p.mu.Lock()
	p.caps = append(p.caps, limit)
	p.mu.Unlock()
}
func (p *xcProc) ProcessEncodedMessageEvents(ctx context.Context, _ []string) error {
	p.mu.Lock()
	if len(p.failing) == 0 {
		p.mu.Unlock()
		return nil
	}
	next := maps.Clone(p.failed)
	if next == nil {
		next = map[string]string{}
	}
	maps.Copy(next, p.failing)
	p.failed = next
	persist := p.persist
	p.mu.Unlock()
	if persist != nil {
		return persist(ctx, maps.Clone(next))
	}
	return nil
}
func (p *xcProc) ProcessKeyChangeEvents(context.Context, *response.XChatInboxItem) error {
	return nil
}
func (p *xcProc) ProcessMessageAndReadEvents(context.Context, *response.XChatInboxItem, time.Time, string) error {
	return nil
}

// cbNil: no checkpoint saver is set.
func (p *xcProc) cbNil() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.cb == nil
}

// ─── setup and fixtures ────────────────────────────────────────────────────

// xcConn is a resumed X account (keys held unless keyless) with the fake X Chat transport on it,
// its inbox known, and X Chat's pauses short.
func xcConn(t *testing.T, keyless bool) (*xConn, *xtRec, *xChat, *xcLib, *xcProc) {
	t.Helper()
	oldPace, oldNow := xChatPace, xChatNow
	t.Cleanup(func() { xChatPace, xChatNow = oldPace, oldNow })
	xChatPace.pageGap = 2 * time.Millisecond
	xChatPace.callTimeout = 2 * time.Second
	xChatPace.sendTimeout = 2 * time.Second
	xChatPace.downGrace = 30 * time.Millisecond
	xChatPace.rateWait = 50 * time.Millisecond
	xChatPace.caughtWait = 2 * time.Second
	xChatPace.lookWait = 150 * time.Millisecond
	_, c, rec := xtSendConn(t, &xtLeg{}, xtLegOpts{keyless: keyless})
	lib := &xcLib{km: crypto.NewKeyManager(c.store)}
	proc := &xcProc{}
	fx := xtiFake(c, lib, proc, false)
	return c, rec, fx, lib, proc
}

// xcKey holds an invented key (version 1) for conv.
func xcKey(t *testing.T, c *xConn, conv string) {
	t.Helper()
	k := make([]byte, 32)
	for i := range k {
		k[i] = byte(i + 1)
	}
	if err := c.store.PutConversationKey(context.Background(), &crypto.ConversationKey{
		ConversationID: conv, KeyVersion: "1", Key: k, CreatedAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
}

// xcSendAnswer is X's answer to a send: the message event it created (seq "" = without one).
func xcSendAnswer(t *testing.T, seq string) *response.SendMessageMutationResponse {
	t.Helper()
	evt := &payload.MessageEvent{
		CreatedAtMsec: ptr.Ptr(xtSentMs),
		Detail:        &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{}},
	}
	if seq != "" {
		evt.SequenceId = ptr.Ptr(seq)
	}
	b, err := payload.Encode(evt)
	if err != nil {
		t.Fatal(err)
	}
	r := &response.SendMessageMutationResponse{}
	r.Data.XChatSendCreateMessageEvent.EncodedMessageEvent = base64.StdEncoding.EncodeToString(b)
	return r
}

// xcSendOK makes every send succeed with X's answer for seq.
func xcSendOK(t *testing.T, lib *xcLib, seq string) {
	t.Helper()
	ans := xcSendAnswer(t, seq)
	lib.send = func(context.Context, twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
		return ans, nil
	}
}

// xcMsg is a decrypted X Chat message as the processor hands it over.
func xcMsg(seq, conv, sender string) *types.Message {
	return &types.Message{ID: seq, Time: xtSentMs, SequenceID: seq, ConversationID: conv,
		MessageData: types.MessageData{ID: seq, Time: xtSentMs, SenderID: sender, Text: "invented"}}
}

// xcUndec is a message the processor could not open (its key version is not ours).
func xcUndec(seq, conv string) *types.Message {
	m := xcMsg(seq, conv, xtOther)
	m.MessageData.Text = ""
	m.MessageData.Notice = &types.MessageNotice{Type: types.MessageNoticeUndecryptable, KeyVersion: "1"}
	return m
}

func xcInit(p response.XChatInboxPage) *response.GetInitialXChatPageQueryResponse {
	r := &response.GetInitialXChatPageQueryResponse{}
	r.Data.GetInboxPage = p
	return r
}

func xcInbox(p response.XChatInboxPage) *response.GetInboxPageRequestQueryResponse {
	r := &response.GetInboxPageRequestQueryResponse{}
	r.Data.GetInboxPage = p
	return r
}

// xcPageEvt is one message of conv from xtOther as a conversation page carries it (base64
// thrift, contents unencrypted: no key version).
func xcPageEvt(t *testing.T, seq, conv string) string {
	t.Helper()
	contents, err := payload.Encode(&payload.MessageEntryHolder{Contents: &payload.MessageEntryContents{
		Message: &payload.MessageContents{MessageText: ptr.Ptr("invented")}}})
	if err != nil {
		t.Fatal(err)
	}
	b, err := payload.Encode(&payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(xtOther), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(xtSentMs),
		Detail: &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{Contents: contents}}})
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// xcPage is a conversation page of conv holding seqs (newest first, as X sends them).
func xcPage(t *testing.T, conv string, more bool, seqs ...string) *response.GetConversationPageQueryResponse {
	t.Helper()
	r := &response.GetConversationPageQueryResponse{}
	r.Data.GetConversationPage.HasMore = more
	for _, s := range seqs {
		r.Data.GetConversationPage.EncodedMessageEvents = append(r.Data.GetConversationPage.EncodedMessageEvents, xcPageEvt(t, s, conv))
	}
	return r
}

// xcExt is the external ids of seqs, sorted.
func xcExt(seqs ...string) []string {
	out := make([]string, 0, len(seqs))
	for _, s := range seqs {
		out = append(out, xExternalID(s))
	}
	slices.Sort(out)
	return out
}

func xcNoDrain(func(*payload.Message) error) error { return nil }

func xcReason(err error) string {
	var ns *notSent
	if errors.As(err, &ns) {
		return "not_sent:" + ns.reason
	}
	var pr *providerRefusal
	if errors.As(err, &pr) {
		return "refused:" + pr.reason
	}
	if err == nil {
		return ""
	}
	return "error"
}

// ─── send ──────────────────────────────────────────────────────────────────

// A send to an X Chat chat passes the safeguards first: paused outbound sends nothing.
func TestXChatSendGuard(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcKey(t, c, xchatConvID(xtThread))
	xcSendOK(t, lib, "700")
	fx.markOwned(xtThread)
	c.sg.mu.Lock()
	c.sg.outboundPausedUntil = time.Now().Add(time.Hour)
	c.sg.mu.Unlock()
	_, err := c.Send(context.Background(), xtSendP(xtThread, "hi"))
	var le *limitError
	if !errors.As(err, &le) || lib.count("send:") != 0 {
		t.Fatalf("paused: err %v (%s), %d sends", err, xcReason(err), lib.count("send:"))
	}
	c.sg.mu.Lock()
	c.sg.outboundPausedUntil = time.Time{}
	c.sg.mu.Unlock()
	res, err := c.Send(context.Background(), xtSendP(xtThread, "hi"))
	if err != nil || res == nil || res.ExternalID != xExternalID("700") || lib.count("send:") != 1 {
		t.Fatalf("unpaused: %+v %v, %d sends", res, err, lib.count("send:"))
	}
}

// No own keys: nothing encrypted can go out, and X is not asked.
func TestXChatSendKeyless(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, true)
	xcKey(t, c, xchatConvID(xtThread))
	xcSendOK(t, lib, "700")
	res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if xcReason(err) != "not_sent:x_encrypted_needs_passcode" || res != nil || lib.count("") != 0 {
		t.Fatalf("%+v %v, calls %v", res, err, lib.calls)
	}
}

// Without a key manager the library would build plaintext: never sent.
func TestXChatSendNoKeyManager(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcKey(t, c, xchatConvID(xtThread))
	xcSendOK(t, lib, "700")
	lib.km = nil
	res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if xcReason(err) != "not_sent:x_encrypted_needs_passcode" || res != nil || lib.count("") != 0 {
		t.Fatalf("%+v %v, calls %v", res, err, lib.calls)
	}
}

// One send is one request, named by the sequence id X gave it.
func TestXChatSendOnce(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcKey(t, c, xchatConvID(xtThread))
	xcSendOK(t, lib, "700")
	res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if err != nil || res == nil || res.ExternalID != xExternalID("700") || res.ThreadID != xtThread {
		t.Fatalf("%+v %v", res, err)
	}
	if lib.count("send:") != 1 || lib.count("refresh:") != 0 {
		t.Fatalf("calls %v", lib.calls)
	}
	if !fx.owns(xtThread) {
		t.Fatal("the thread is not known as X Chat after a send")
	}
}

// X answered without a sequence id: an error (it may have gone out), never a success.
func TestXChatSendNoSeq(t *testing.T) {
	for name, ans := range map[string]func(t *testing.T) *response.SendMessageMutationResponse{
		"empty answer":           func(*testing.T) *response.SendMessageMutationResponse { return &response.SendMessageMutationResponse{} },
		"event without a seq id": func(t *testing.T) *response.SendMessageMutationResponse { return xcSendAnswer(t, "") },
	} {
		t.Run(name, func(t *testing.T) {
			c, _, fx, lib, _ := xcConn(t, false)
			xcKey(t, c, xchatConvID(xtThread))
			a := ans(t)
			lib.send = func(context.Context, twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
				return a, nil
			}
			res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
			if err == nil || res != nil || xcReason(err) != "error" {
				t.Fatalf("%+v %v (%s)", res, err, xcReason(err))
			}
		})
	}
}

// The socket's echo of our own send is not sent to the server again.
func TestXChatSendEcho(t *testing.T) {
	c, rec, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcKey(t, c, conv)
	xcSendOK(t, lib, "701")
	if _, err := fx.send(context.Background(), xtSendP(xtThread, "hi")); err != nil {
		t.Fatal(err)
	}
	xtiCaught(fx)
	fx.onEvent(context.Background(), xcMsg("701", conv, xtSelf))
	if n := len(rec.msgs()); n != 0 {
		t.Fatalf("our own send's echo was sent: %+v", rec.msgs())
	}
	fx.onEvent(context.Background(), xcMsg("702", conv, xtOther))
	if n := len(rec.msgs()); n != 1 {
		t.Fatalf("control: a new message gave %d messages", n)
	}
}

// A group we are not in: refused before any request.
func TestXChatSendNotMember(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xcSendOK(t, lib, "700")
	res, err := fx.send(context.Background(), xtSendP(xtHidden, "hi"))
	if xcReason(err) != "refused:x_cannot_message" || res != nil || lib.count("") != 0 {
		t.Fatalf("%+v %v (%s), calls %v", res, err, xcReason(err), lib.calls)
	}
}

// A send that times out may have gone out: a plain error, never "not sent".
func TestXChatSendTimeout(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcKey(t, c, xchatConvID(xtThread))
	xChatPace.sendTimeout = 50 * time.Millisecond
	lib.send = func(ctx context.Context, _ twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	res, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if err == nil || res != nil || xcReason(err) != "error" {
		t.Fatalf("%+v %v (%s)", res, err, xcReason(err))
	}
}

// X refusing a recipient is a provider refusal, and the safeguards count it.
func TestXChatSendRefusalCounted(t *testing.T) {
	c, _, fx, lib, _ := xcConn(t, false)
	xcKey(t, c, xchatConvID(xtThread))
	lib.send = func(context.Context, twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error) {
		return nil, twittermeow.XChatSendFailure{Type: payload.FailureTypeRecipientNotMessageable}
	}
	before := xtRefusals(c)
	_, err := fx.send(context.Background(), xtSendP(xtThread, "hi"))
	if xcReason(err) != "refused:x_cannot_message" {
		t.Fatalf("%v (%s)", err, xcReason(err))
	}
	if got := xtRefusals(c); got != before+1 {
		t.Fatalf("refusals %d -> %d", before, got)
	}
}

// ─── live events ───────────────────────────────────────────────────────────

// A message our keys can't open: live, the passcode card (here: no keys held); in the first
// catch-up's history, nothing. Never shown either way.
func TestXChatLiveUndecryptable(t *testing.T) {
	const card = "xchat_passcode_needed"
	_, rec, fx, _, _ := xcConn(t, true)
	conv := xchatConvID(xtThread)
	if rec.hasStatus(StateNeedsUser, card) {
		t.Fatalf("card before any message: %+v", rec.statuses())
	}
	if !fx.onEvent(context.Background(), xcUndec("800", conv)) {
		t.Fatal("history message not handled")
	}
	if rec.hasStatus(StateNeedsUser, card) || len(rec.msgs()) != 0 {
		t.Fatalf("history: statuses %+v, messages %+v", rec.statuses(), rec.msgs())
	}
	xtiCaught(fx)
	if !fx.onEvent(context.Background(), xcUndec("801", conv)) {
		t.Fatal("live message not handled")
	}
	if !rec.hasStatus(StateNeedsUser, card) || len(rec.msgs()) != 0 {
		t.Fatalf("live: statuses %+v, messages %+v", rec.statuses(), rec.msgs())
	}
}

// A group we are not in is never fed; one we are in is.
func TestXChatNotMemberNotFed(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	xtiCaught(fx)
	fx.onEvent(context.Background(), xcMsg("810", xchatConvID(xtHidden), xtOther))
	if n := len(rec.msgs()); n != 0 {
		t.Fatalf("not a member, still sent: %+v", rec.msgs())
	}
	fx.onEvent(context.Background(), xcMsg("811", xchatConvID(xtGroup), xtOther))
	if n := len(rec.msgs()); n != 1 {
		t.Fatalf("control: a member group's message gave %d messages", n)
	}
}

// The same event twice (catch-up and socket) goes out once.
func TestXChatEchoOnce(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	xtiCaught(fx)
	conv := xchatConvID(xtThread)
	fx.onEvent(context.Background(), xcMsg("820", conv, xtOther))
	fx.onEvent(context.Background(), xcMsg("820", conv, xtOther))
	if n := len(rec.msgs()); n != 1 {
		t.Fatalf("%d messages: %+v", n, rec.msgs())
	}
}

// ─── gap repair ────────────────────────────────────────────────────────────

// xcGapCase is one onGap call on xtThread's conversation: the processor's last event of the
// chat (have), where the last catch-up got to (reached), the page X answers, the events
// already sent (seen). The first catch-up is in.
type xcGapCase struct {
	have, reached, prev, cur string
	page                     []string // newest first
	more                     bool
	seen                     []string
}

// run gives the external ids sent as history and as live (sorted), the page requests, and
// onGap's answer.
func (g xcGapCase) run(t *testing.T) (hist, live []string, asked int, err error) {
	t.Helper()
	c, rec, fx, lib, proc := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xtiCaught(fx)
	// The session started before the invented events (xtSentMs), so the bridge keeps a live
	// message live (it makes older ones history, bridge.go emit).
	c.b.mu.Lock()
	c.b.startedAt = time.UnixMilli(1766000000000)
	c.b.mu.Unlock()
	proc.convSeq = map[string]string{conv: g.have}
	if g.reached != "" {
		fx.reached.Store(g.reached)
	}
	for _, s := range g.seen {
		c.seen.add("xc:" + s)
	}
	page := xcPage(t, conv, g.more, g.page...)
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		return page, nil
	}
	err = fx.onGap(context.Background(), conv, g.prev, g.cur)
	hist, live = []string{}, []string{}
	for _, m := range rec.msgs() {
		if m.History {
			hist = append(hist, m.ExternalID)
		} else {
			live = append(live, m.ExternalID)
		}
	}
	slices.Sort(hist)
	slices.Sort(live)
	return hist, live, lib.count("conv:"), err
}

// What the chat missed lies after have (the chat's own last event), not after prev (the last
// event of the whole stream): 6, 7 and 8 all go out, once each.
func TestXChatGapFromHave(t *testing.T) {
	hist, live, asked, err := xcGapCase{have: "5", prev: "8", cur: "9", page: []string{"8", "7", "6"}}.run(t)
	if err != nil || asked != 1 || len(hist) != 0 || !slices.Equal(live, xcExt("6", "7", "8")) {
		t.Fatalf("err %v, %d pages, history %v, live %v", err, asked, hist, live)
	}
}

// The chat already has prev: nothing is missing, X is not asked.
func TestXChatGapHaveNoRequest(t *testing.T) {
	hist, live, asked, err := xcGapCase{have: "8", prev: "8", cur: "9", page: []string{"8", "7", "6"}}.run(t)
	if err != nil || asked != 0 || len(hist)+len(live) != 0 {
		t.Fatalf("err %v, %d pages, history %v, live %v", err, asked, hist, live)
	}
}

// A page with more that does not reach back to have: an error, so the gap stays unresolved.
func TestXChatGapLonger(t *testing.T) {
	for _, more := range []bool{true, false} {
		t.Run("more="+strconv.FormatBool(more), func(t *testing.T) {
			_, _, asked, err := xcGapCase{have: "5", prev: "8", cur: "9", page: []string{"8", "7"}, more: more}.run(t)
			if asked != 1 || (err != nil) != more {
				t.Fatalf("err %v, %d pages", err, asked)
			}
		})
	}
}

// have unknown (new process): up to the last catch-up is history, newer is live, and the event
// at the catch-up's position (already sent) is not sent again.
func TestXChatGapReached(t *testing.T) {
	hist, live, asked, err := xcGapCase{reached: "6", prev: "8", cur: "9", page: []string{"7", "6", "4"}}.run(t)
	if err != nil || asked != 1 || !slices.Equal(hist, xcExt("4")) || !slices.Equal(live, xcExt("7")) {
		t.Fatalf("err %v, %d pages, history %v, live %v", err, asked, hist, live)
	}
}

// An event already sent (seen) is not sent again by the repair.
func TestXChatGapSeen(t *testing.T) {
	hist, live, _, err := xcGapCase{have: "5", prev: "8", cur: "9", page: []string{"8", "7", "6"}, seen: []string{"7"}}.run(t)
	if err != nil || len(hist) != 0 || !slices.Equal(live, xcExt("6", "8")) {
		t.Fatalf("err %v, history %v, live %v", err, hist, live)
	}
}

// ─── catch-up ──────────────────────────────────────────────────────────────

// The checkpoint is saved after a catch-up only when the processor holds nothing back.
func TestXChatCheckpoint(t *testing.T) {
	for _, blocked := range []bool{true, false} {
		t.Run("blocked="+strconv.FormatBool(blocked), func(t *testing.T) {
			c, _, fx, lib, proc := xcConn(t, false)
			proc.blocked = blocked
			lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
				return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("500"),
					InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
			}
			if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
				t.Fatal(err)
			}
			want := "500"
			if blocked {
				want = ""
			}
			if got := c.stateValue(xChatStateSeq); got != want {
				t.Fatalf("saved %q, want %q", got, want)
			}
			if proc.cbNil() {
				t.Fatal("no checkpoint saver after the catch-up")
			}
		})
	}
}

// Nothing is saved while a catch-up runs: the saver is off before the first request.
func TestXChatNoSaveDuringCatchup(t *testing.T) {
	_, _, fx, lib, proc := xcConn(t, false)
	proc.SetSequenceIDCallback(func(string) {})
	var off atomic.Bool
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		off.Store(proc.cbNil())
		return xcInit(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
	}
	if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
		t.Fatal(err)
	}
	if !off.Load() {
		t.Fatal("the checkpoint saver was on during the catch-up")
	}
}

// A catch-up asks from the saved checkpoint, never from the processor's own mark (that runs
// ahead of the save while an event is held back), and caps the mark back to it.
func TestXChatCatchUpFromSaved(t *testing.T) {
	c, _, fx, lib, proc := xcConn(t, false)
	c.saveState(xChatStateSeq, "100")
	proc.maxHandled = "150"
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
	}
	if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
		t.Fatal(err)
	}
	lib.mu.Lock()
	calls := slices.Clone(lib.calls)
	lib.mu.Unlock()
	if !slices.Equal(calls, []string{"initial:100"}) {
		t.Fatalf("calls %v", calls)
	}
	proc.mu.Lock()
	caps := slices.Clone(proc.caps)
	proc.mu.Unlock()
	if !slices.Equal(caps, []string{"100"}) {
		t.Fatalf("processor capped at %v", caps)
	}
}

// A catch-up sends back the message_pull_version X gave with the checkpoint, not the library's
// own, and saves X's with the sequence id in one save, only when nothing is held back. The fake
// X answers the whole inbox (a snapshot) to any other pull version and only what came after the
// checkpoint (a delta) to its own: 0.3.47 asked every reconnect from a current checkpoint with
// the library's and got all 737 chats each time.
func TestXChatPullVersion(t *testing.T) {
	const xPull = 1766400000
	lib0 := strconv.Itoa(payload.XCHAT_MESSAGE_PULL_VERSION)
	conn := func(t *testing.T, blocked bool) (*xConn, *xtRec, *xChat, *xcLib, *xtLog, func() []string) {
		c, rec, fx, lib, proc := xcConn(t, false)
		proc.blocked = blocked
		log := &xtLog{}
		c.log = zerolog.New(log)
		xtiCaught(fx) // a reconnect: the first import is long done (backfilled)
		c.saveState(xChatStateSeq, "100")
		var mu sync.Mutex
		var sent []string
		lib.initial = func(_ context.Context, v *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
			mu.Lock()
			sent = append(sent, strconv.Itoa(ptr.Val(v.MessagePullVersion)))
			mu.Unlock()
			if ptr.Val(v.MessagePullVersion) == xPull {
				return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("300"), MessagePullVersion: ptr.Ptr(xPull),
					MessageEventsCursor: &response.XChatMessageEventsCursor{MaxLocalSequenceID: "300", PullFinished: true}}), nil
			}
			return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("200"), MessagePullVersion: ptr.Ptr(xPull),
				InboxCursor: response.XChatInboxCursor{CursorID: "c0", GraphSnapshotID: "g"}}), nil
		}
		lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
			return xcInbox(response.XChatInboxPage{MessagePullVersion: ptr.Ptr(xPull),
				InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
		}
		return c, rec, fx, lib, log, func() []string { mu.Lock(); defer mu.Unlock(); return slices.Clone(sent) }
	}

	t.Run("saved and sent back", func(t *testing.T) {
		c, rec, fx, lib, log, sent := conn(t, false)
		states := len(rec.xStates())
		if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
			t.Fatal(err)
		}
		snapshot := lib.count("inbox:")
		xs := rec.xStates()[states:]
		if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
			t.Fatal(err)
		}
		if got := lib.count("inbox:") - snapshot; got != 0 {
			t.Errorf("the second catch-up read the whole inbox again (%d snapshot pages)", got)
		}
		if got := sent(); !slices.Equal(got, []string{lib0, strconv.Itoa(xPull)}) {
			t.Errorf("pull versions sent %v, want [%s %d]", got, lib0, xPull)
		}
		if seq, pull := c.stateValue(xChatStateSeq), c.stateValue(xChatStatePull); seq != "300" || pull != strconv.Itoa(xPull) {
			t.Errorf("saved seq %q pull %q, want 300 and %d", seq, pull, xPull)
		}
		if len(xs) != 1 || xs[0][xChatStateSeq] != "200" || xs[0][xChatStatePull] != strconv.Itoa(xPull) {
			t.Errorf("the first catch-up saved %v, want one save with seq 200 and pull %d", xs, xPull)
		}
		if l := log.String(); strings.Count(l, "got the whole inbox") != 1 || !strings.Contains(l, "asked with the library's pull version") {
			t.Errorf("log %s", l)
		}
	})

	t.Run("not saved while held back", func(t *testing.T) {
		c, _, fx, _, _, sent := conn(t, true)
		for range 2 {
			if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
				t.Fatal(err)
			}
		}
		if seq, pull := c.stateValue(xChatStateSeq), c.stateValue(xChatStatePull); seq != "100" || pull != "" {
			t.Errorf("saved seq %q pull %q while held back, want 100 and nothing", seq, pull)
		}
		if got := sent(); !slices.Equal(got, []string{lib0, lib0}) {
			t.Errorf("pull versions sent %v, want the library's both times", got)
		}
	})
}

// Every catch-up says how it went in one line the server keeps (logScrub's info list): on 0.3.48
// an X reconnect left no line at all, so a Mac's log couldn't tell a reconnect from none, how
// long X was gone, or what held the checkpoint. down_s: since the last live socket ended.
func TestXChatConnectedLine(t *testing.T) {
	lines := func(log *xtLog) []map[string]any {
		var out []map[string]any
		for _, l := range strings.Split(log.String(), "\n") {
			var m map[string]any
			if json.Unmarshal([]byte(l), &m) == nil && m["message"] == "x chat connected" {
				delete(m, "message")
				delete(m, "level")
				out = append(out, m)
			}
		}
		return out
	}
	conn := func(t *testing.T) (*xConn, *xChat, *xcLib, *xcProc, *xtLog) {
		c, _, fx, lib, proc := xcConn(t, false)
		log := &xtLog{}
		c.log = zerolog.New(log)
		xtiCaught(fx) // the first import is long done (backfilled)
		return c, fx, lib, proc, log
	}

	t.Run("first, reconnect, nothing new", func(t *testing.T) {
		_, fx, lib, _, log := conn(t)
		var mu sync.Mutex
		now := time.UnixMilli(1766000000000)
		var reads atomic.Int32
		xChatNow = func() time.Time { reads.Add(1); mu.Lock(); defer mu.Unlock(); return now }
		later := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }
		lib.initial = func(_ context.Context, v *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
			if v.MaxLocalSequenceId == "" { // no checkpoint: the whole inbox, two pages
				return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("100"),
					InboxCursor: response.XChatInboxCursor{CursorID: "c0", GraphSnapshotID: "g"}}), nil
			}
			return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("200"),
				MessageEventsCursor: &response.XChatMessageEventsCursor{MaxLocalSequenceID: "200", PullFinished: true}}), nil
		}
		lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
			return xcInbox(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
		}
		// drop ends a live socket (the library cancels its context) d after now, and waits until
		// it was noted; then the next socket comes up after.
		drop := func(cancel context.CancelFunc, d, after time.Duration) {
			later(d)
			n := reads.Load()
			cancel()
			for end := time.Now().Add(2 * time.Second); reads.Load() == n && time.Now().Before(end); {
				time.Sleep(time.Millisecond)
			}
			later(after)
		}
		ctx1, cancel1 := context.WithCancel(context.Background())
		defer cancel1()
		if err := fx.onConnect(ctx1, xcNoDrain); err != nil {
			t.Fatal(err)
		}
		drop(cancel1, 5*time.Minute, 90*time.Second)
		ctx2, cancel2 := context.WithCancel(context.Background())
		defer cancel2()
		if err := fx.onConnect(ctx2, xcNoDrain); err != nil {
			t.Fatal(err)
		}
		drop(cancel2, time.Hour, 2500*time.Millisecond)
		if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
			t.Fatal(err)
		}
		want := []map[string]any{
			{"catchup": "first", "pages": 2.0, "checkpoint": "saved"},
			{"catchup": "delta", "pages": 1.0, "checkpoint": "saved", "down_s": 90.0},
			{"catchup": "delta", "pages": 1.0, "checkpoint": "unchanged", "down_s": 2.0},
		}
		if got := lines(log); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("lines %v, want %v", got, want)
		}
	})

	t.Run("held", func(t *testing.T) {
		c, fx, lib, proc, log := conn(t)
		conv := xchatConvID(xtThread)
		c.saveState(xChatStateSeq, "10")
		proc.failing = map[string]string{"20": conv}
		proc.unresolved = map[string]bool{conv: true}
		lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
			return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("30"),
				EncodedMessageEvents: []string{xcPageEvt(t, "20", conv)},
				MessageEventsCursor:  &response.XChatMessageEventsCursor{PullFinished: true}}), nil
		}
		if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
			t.Fatal(err)
		}
		want := []map[string]any{{"catchup": "delta", "pages": 1.0, "checkpoint": "held", "failed": 1.0, "failed_chats": 1.0, "gaps": 1.0}}
		if got := lines(log); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("lines %v, want %v", got, want)
		}
	})
}

// A catch-up tells the gap repair where it got to, and before it lets the held live events go:
// a repair asked for by one of them sends what lies up to that position as history and only
// what is newer as live.
func TestXChatCatchUpTellsGapRepair(t *testing.T) {
	c, rec, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xtiCaught(fx) // a reconnect: the first catch-up is in
	c.b.mu.Lock()
	c.b.startedAt = time.UnixMilli(1766000000000) // before the invented events: live stays live
	c.b.mu.Unlock()
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("6"),
			InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
	}
	page := xcPage(t, conv, false, "7", "6", "4")
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		return page, nil
	}
	held := func(func(*payload.Message) error) error { return fx.onGap(context.Background(), conv, "8", "9") }
	if err := fx.onConnect(context.Background(), held); err != nil {
		t.Fatal(err)
	}
	hist, live := []string{}, []string{}
	for _, m := range rec.msgs() {
		if m.History {
			hist = append(hist, m.ExternalID)
		} else {
			live = append(live, m.ExternalID)
		}
	}
	if !slices.Equal(hist, xcExt("4")) || !slices.Equal(live, xcExt("7")) {
		t.Fatalf("history %v, live %v", hist, live)
	}
}

// A delta catch-up stops at deltaPages and gives the position it reached, not the account's
// newest sequence id.
func TestXChatDeltaCap(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xChatPace.deltaPages = 2
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{MaxUserSequenceID: ptr.Ptr("999"),
			MessageEventsCursor: &response.XChatMessageEventsCursor{MaxLocalSequenceID: "100"}}), nil
	}
	lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
		k := lib.count("inbox:")
		if k > 5 {
			return nil, errors.New("xc: paged past the cap")
		}
		return xcInbox(response.XChatInboxPage{
			MessageEventsCursor: &response.XChatMessageEventsCursor{MaxLocalSequenceID: strconv.Itoa(200 + 100*k)}}), nil
	}
	got, err := fx.catchUp(context.Background(), "155", "")
	if err != nil || got.seq != "300" || lib.count("inbox:") != 1 {
		t.Fatalf("seq %q err %v, calls %v", got.seq, err, lib.calls)
	}
}

// A snapshot catch-up stops at snapshotPages.
func TestXChatSnapshotCap(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xChatPace.snapshotPages = 2
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{CursorID: "c0", GraphSnapshotID: "g"}}), nil
	}
	lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
		k := lib.count("inbox:")
		if k > 5 {
			return nil, errors.New("xc: paged past the cap")
		}
		return xcInbox(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{CursorID: "c" + strconv.Itoa(k), GraphSnapshotID: "g"}}), nil
	}
	if _, err := fx.catchUp(context.Background(), "", ""); err != nil || lib.count("inbox:") != 1 {
		t.Fatalf("err %v, calls %v", err, lib.calls)
	}
}

// An inbox cursor that does not move ends the catch-up with an error.
func TestXChatCursorStuck(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	same := response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{CursorID: "c1", GraphSnapshotID: "g"}}
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(same), nil
	}
	lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
		if lib.count("inbox:") > 5 {
			return nil, errors.New("xc: paged a stuck cursor")
		}
		return xcInbox(same), nil
	}
	_, err := fx.catchUp(context.Background(), "", "")
	if err == nil || lib.count("inbox:") != 1 {
		t.Fatalf("err %v, calls %v", err, lib.calls)
	}
}

// Inbox pages after the first wait pageGap.
func TestXChatPageGap(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xChatPace.pageGap = 150 * time.Millisecond
	lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
		return xcInit(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{CursorID: "c0", GraphSnapshotID: "g"}}), nil
	}
	lib.inbox = func(context.Context, *payload.GetInboxPageRequestQueryVariables) (*response.GetInboxPageRequestQueryResponse, error) {
		return xcInbox(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
	}
	if _, err := fx.catchUp(context.Background(), "", ""); err != nil {
		t.Fatal(err)
	}
	ini, inb := lib.timesOf("initial:"), lib.timesOf("inbox:")
	if len(ini) != 1 || len(inb) != 1 {
		t.Fatalf("calls %v", lib.calls)
	}
	if gap := inb[0].Sub(ini[0]); gap < 90*time.Millisecond {
		t.Fatalf("second page %v after the first", gap)
	}
}

// ─── first import ──────────────────────────────────────────────────────────

// Each chat's import page goes through the shared import gate.
func TestXChatImportGated(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xPace.convGap = 150 * time.Millisecond
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		return &response.GetConversationPageQueryResponse{}, nil
	}
	fx.fullImport.Store(true)
	fx.mu.Lock()
	fx.importList = []string{xchatConvID(xtThread), xchatConvID(xtSecond)}
	fx.mu.Unlock()
	fx.importConvs()
	ts := lib.timesOf("conv:")
	if len(ts) != 2 {
		t.Fatalf("calls %v", lib.calls)
	}
	if gap := ts[1].Sub(ts[0]); gap < 90*time.Millisecond {
		t.Fatalf("second chat %v after the first", gap)
	}
	if fx.importCut.Load() || !fx.importDone.Load() {
		t.Fatalf("cut %v done %v", fx.importCut.Load(), fx.importDone.Load())
	}
}

// Rate limited rateTries times in a row: the import ends there, cut short.
func TestXChatImportRateEnds(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, false)
	xPace.rateTries = 2
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		if lib.count("conv:") <= 4 {
			return nil, xtiRateLimited(time.Millisecond)
		}
		return &response.GetConversationPageQueryResponse{}, nil
	}
	fx.fullImport.Store(true)
	fx.mu.Lock()
	fx.importList = []string{xchatConvID(xtThread)}
	fx.mu.Unlock()
	fx.importConvs()
	if lib.count("conv:") != 2 || !fx.importCut.Load() {
		t.Fatalf("calls %v, cut %v", lib.calls, fx.importCut.Load())
	}
}

// Legacy's import ends while X Chat's first catch-up is still not in after caughtWait: no
// complete (X Chat's chats are not in). When the catch-up and the per-chat import then end
// whole, X Chat sends complete itself, once; cut short, nobody does.
func TestXChatWaitImportedLate(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run("cut="+strconv.FormatBool(cut), func(t *testing.T) {
			c, rec, fx, lib, _ := xcConn(t, false)
			xChatPace.caughtWait = 20 * time.Millisecond
			xPace.rateTries = 1
			conv := xchatConvID(xtThread)
			fx.started.Store(true)
			fx.fullImport.Store(true)
			if fx.waitImported() {
				t.Fatal("waitImported true with the first catch-up never in")
			}
			if n := rec.completes(); n != 0 || c.backfilled.Load() {
				t.Fatalf("%d completes, backfilled %v, with the catch-up never in", n, c.backfilled.Load())
			}
			lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
				return xcInit(response.XChatInboxPage{InboxCursor: response.XChatInboxCursor{PullFinished: true}}), nil
			}
			page := xcPage(t, conv, false, "900")
			lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
				if cut {
					return nil, xtiRateLimited(time.Hour)
				}
				return page, nil
			}
			fx.mu.Lock()
			fx.importList = []string{conv}
			fx.mu.Unlock()
			if err := fx.onConnect(context.Background(), xcNoDrain); err != nil {
				t.Fatal(err)
			}
			xtWait(t, "the import ended", fx.importDone.Load)
			if lib.count("conv:") != 1 || fx.importCut.Load() != cut {
				t.Fatalf("calls %v, cut %v", lib.calls, fx.importCut.Load())
			}
			want := 1
			if cut {
				want = 0
			}
			if n := rec.completes(); n != want {
				t.Fatalf("%d completes, want %d", n, want)
			}
			if got := fx.waitImported(); got != !cut {
				t.Fatalf("waitImported %v after the import (cut %v)", got, cut)
			}
		})
	}
}

// X Chat not running (never started): nothing to wait for, true at once.
func TestXChatWaitImportedNotStarted(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	xChatPace.caughtWait = time.Hour
	start := time.Now()
	if !fx.waitImported() {
		t.Fatal("waitImported false with X Chat not started")
	}
	if d := time.Since(start); d > time.Second || rec.completes() != 0 {
		t.Fatalf("answered after %v, %d completes", d, rec.completes())
	}
}

// The encrypted import's rate-limit wait is its own status source: legacy's import ending
// (xSrcImport dropped) does not hide it; it clears when the encrypted import goes on or ends.
func TestXChatChatImportOwnSource(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run("cut="+strconv.FormatBool(cut), func(t *testing.T) {
			c, rec, fx, lib, _ := xcConn(t, false)
			xPace.rateTries = 3
			if cut {
				xPace.rateTries = 2
			}
			conv := xchatConvID(xtThread)
			c.setSource(xSrcLegacy, &AccountStatus{State: StateConnected})
			page := xcPage(t, conv, false, "900")
			release := make(chan struct{})
			defer func() {
				select {
				case <-release:
				default:
					close(release) // a failed check: the import goroutine must not hang
				}
			}()
			lib.conv = func(ctx context.Context, _ *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
				if lib.count("conv:") == 1 {
					return nil, xtiRateLimited(time.Millisecond)
				}
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
				if cut {
					return nil, xtiRateLimited(time.Hour)
				}
				return page, nil
			}
			fx.fullImport.Store(true)
			fx.mu.Lock()
			fx.importList = []string{conv}
			fx.mu.Unlock()
			go fx.importConvs()
			xtWait(t, "the second page asked", func() bool { return lib.count("conv:") == 2 })
			if st := xtiLastStatus(t, rec); st.State != StateWaiting || st.Reason != "rate_limited" {
				t.Fatalf("while the import waits: %+v", st)
			}
			c.setSource(xSrcImport, nil) // legacy's import ends
			if st := xtiLastStatus(t, rec); st.State != StateWaiting || st.Reason != "rate_limited" {
				t.Fatalf("legacy's import ending hid the encrypted import's wait: %+v", st)
			}
			close(release)
			xtWait(t, "the import ended", fx.importDone.Load)
			if st := xtiLastStatus(t, rec); st.State != StateConnected || fx.importCut.Load() != cut {
				t.Fatalf("after the import: %+v, cut %v", st, fx.importCut.Load())
			}
		})
	}
}

// ─── the rest ──────────────────────────────────────────────────────────────

// A catch-up rate limit holds the next one back at least rateWait, even with an earlier reset.
func TestXChatRateFloor(t *testing.T) {
	_, _, fx, _, _ := xcConn(t, false)
	xChatPace.rateWait = time.Hour
	fx.catchUpErr(xtiRateLimited(time.Millisecond))
	fx.mu.Lock()
	until := fx.rateUntil
	fx.mu.Unlock()
	if until.Before(time.Now().Add(30 * time.Minute)) {
		t.Fatalf("held until %v", until)
	}
}

// A socket drop is reported only if it lasts downGrace.
func TestXChatDropGrace(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	xChatPace.downGrace = 150 * time.Millisecond
	fx.onState(xGen, twittermeow.XChatSocketDisconnected, nil)
	time.Sleep(10 * time.Millisecond)
	fx.onState(xGen, twittermeow.XChatSocketConnected, nil)
	time.Sleep(300 * time.Millisecond)
	if rec.hasStatus(StateWaiting, "disconnected") {
		t.Fatalf("a short drop was reported: %+v", rec.statuses())
	}
	fx.onState(xGen, twittermeow.XChatSocketDisconnected, nil)
	xtWait(t, "the lasting drop reported", func() bool { return rec.hasStatus(StateWaiting, "disconnected") })
}

// fetch_history without own keys: not sent, X not asked.
func TestXChatHistoryKeyless(t *testing.T) {
	_, _, fx, lib, _ := xcConn(t, true)
	res, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread})
	if xcReason(err) != "not_sent:x_encrypted_needs_passcode" || res != nil || lib.count("") != 0 {
		t.Fatalf("%+v %v (%s), calls %v", res, err, xcReason(err), lib.calls)
	}
}

// X refuses a conversation page asked without a lower bound, so the newest page is asked from
// the highest sequence id there is (gap repair, and history without a cursor), and an older
// page from its cursor.
func TestXChatNewestPageBound(t *testing.T) {
	c, _, fx, lib, proc := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcKey(t, c, conv)
	xtiCaught(fx)
	proc.convSeq = map[string]string{conv: "5"}
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		return xcPage(t, conv, false, "8", "7", "6"), nil
	}
	if err := fx.onGap(context.Background(), conv, "8", "9"); err != nil {
		t.Fatalf("gap repair: %v", err)
	}
	if _, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread}); err != nil {
		t.Fatalf("history, newest: %v", err)
	}
	if _, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread, Cursor: "6"}); err != nil {
		t.Fatalf("history, older: %v", err)
	}
	lib.mu.Lock()
	from := slices.Clone(lib.from)
	lib.mu.Unlock()
	if !slices.Equal(from, []string{"9223372036854775807", "9223372036854775807", "6"}) {
		t.Fatalf("pages asked from %v", from)
	}
}

// An older page (fetch_history) with a message whose key we don't hold gets one key refresh. If X
// never answers it, the cursor stays on the page (also when the server had none yet and asked
// from its oldest message, which the page then moved), and the next ask decrypts it again, until
// xChatPace.failTries refreshes went to X; an ask held after a failed one asks X nothing and is
// no try. The old code moved the cursor past it at once, and it was never asked for again. X
// answering without the key moves the cursor on at once, and so does the next page held back by
// that answer.
func TestXChatHistoryKeysNotFetched(t *testing.T) {
	setup := func(t *testing.T, hold time.Duration) (*xConn, *xtRec, *xChat, *xcLib) {
		c, rec, fx, lib, _ := xcConn(t, false)
		xChatPace.refreshFail = hold
		conv := xchatConvID(xtThread)
		// 12 and 10 open; 11 is sealed with xcKey's key, which nothing holds yet. Older: 9 sealed, 8 open.
		newer := []string{xcPageEvt(t, "12", conv), xcSealedEvt(t, "11", conv, false), xcPageEvt(t, "10", conv)}
		older := []string{xcSealedEvt(t, "9", conv, false), xcPageEvt(t, "8", conv)}
		lib.conv = func(_ context.Context, v *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
			r := &response.GetConversationPageQueryResponse{}
			r.Data.GetConversationPage.HasMore = true
			r.Data.GetConversationPage.EncodedMessageEvents = newer
			if v.MinLocalSequenceID == "10" {
				r.Data.GetConversationPage.EncodedMessageEvents = older
			}
			return r, nil
		}
		return c, rec, fx, lib
	}
	ask := func(fx *xChat, cursor string) (*HistoryResult, error) {
		return fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread, Cursor: cursor})
	}
	has := func(rec *xtRec, seq string) bool { return slices.Contains(rec.msgIDs(), xExternalID(seq)) }

	t.Run("X never answers", func(t *testing.T) {
		_, rec, fx, lib := setup(t, time.Minute)
		// The server's first older page has no cursor: it asks from its oldest message, 13.
		res, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread, BeforeID: xExternalID("13")})
		if err != nil || res == nil || res.Cursor != "13" || !res.HasMore || res.Count != 2 {
			t.Fatalf("first page: %+v %v, want 12 and 10 sent and the cursor kept on 13", res, err)
		}
		// The refresh failed (errXcNoNetwork). Asks held after it don't go to X and are no try.
		for i := range xChatPace.failTries {
			if res, err := ask(fx, "13"); err != nil || res == nil || res.Cursor != "13" || !res.HasMore {
				t.Fatalf("held ask %d: %+v %v, want the cursor kept on 13", i+1, res, err)
			}
		}
		if !has(rec, "12") || !has(rec, "10") || has(rec, "11") || lib.count("refresh:") != 1 {
			t.Fatalf("sent %v, refreshes %d, want 12 and 10 and one refresh", rec.msgIDs(), lib.count("refresh:"))
		}
		// Each refresh that goes to X and fails is a try; after the last the cursor goes on.
		xChatPace.refreshFail = 0
		for try := 2; try < xChatPace.failTries; try++ {
			if res, err := ask(fx, "13"); err != nil || res == nil || res.Cursor != "13" || lib.count("refresh:") != try {
				t.Fatalf("try %d: %+v %v, refreshes %d", try, res, err, lib.count("refresh:"))
			}
		}
		res, err = ask(fx, "13")
		if err != nil || res == nil || res.Cursor != "10" || !res.HasMore || has(rec, "11") || lib.count("refresh:") != xChatPace.failTries {
			t.Fatalf("try %d goes on: %+v %v, sent %v, refreshes %d", xChatPace.failTries, res, err, rec.msgIDs(), lib.count("refresh:"))
		}
	})

	t.Run("every ask held after a failed refresh", func(t *testing.T) {
		_, rec, fx, lib := setup(t, time.Minute)
		if res, err := ask(fx, "13"); err != nil || res == nil || res.Cursor != "13" {
			t.Fatalf("the failed refresh: %+v %v, want the cursor kept on 13", res, err)
		}
		// Refreshes failing elsewhere (the live path, a send) could hold every ask, and none is a
		// try: after xChatPace.pageWaits of them the cursor goes on all the same.
		for i := 1; i < xChatPace.pageWaits; i++ {
			if res, err := ask(fx, "13"); err != nil || res == nil || res.Cursor != "13" {
				t.Fatalf("held ask %d: %+v %v, want the cursor kept on 13", i, res, err)
			}
		}
		res, err := ask(fx, "13")
		if err != nil || res == nil || res.Cursor != "10" || !res.HasMore || has(rec, "11") || lib.count("refresh:") != 1 {
			t.Fatalf("held ask %d goes on: %+v %v, sent %v, refreshes %d", xChatPace.pageWaits, res, err, rec.msgIDs(), lib.count("refresh:"))
		}
	})

	t.Run("the refresh after the hold brings the key", func(t *testing.T) {
		c, rec, fx, lib := setup(t, 50*time.Millisecond)
		if res, err := ask(fx, "13"); err != nil || res == nil || res.Cursor != "13" {
			t.Fatalf("the failed refresh: %+v %v, want the cursor kept on 13", res, err)
		}
		keyErr := make(chan error, 1)
		lib.refresh = func(ctx context.Context, conv string) error {
			k := make([]byte, 32)
			for i := range k {
				k[i] = byte(i + 1)
			}
			keyErr <- c.store.PutConversationKey(ctx, &crypto.ConversationKey{ConversationID: conv, KeyVersion: "1", Key: k, CreatedAt: time.Now()})
			return nil
		}
		time.Sleep(80 * time.Millisecond)
		res, err := ask(fx, "13")
		if err != nil || res == nil || res.Cursor != "10" || !has(rec, "11") || lib.count("refresh:") != 2 {
			t.Fatalf("asked again: %+v %v, sent %v, refreshes %d", res, err, rec.msgIDs(), lib.count("refresh:"))
		}
		if err := <-keyErr; err != nil {
			t.Fatal(err)
		}
	})

	t.Run("X answers without the key", func(t *testing.T) {
		_, rec, fx, lib := setup(t, time.Minute)
		lib.refresh = func(context.Context, string) error { return nil }
		res, err := ask(fx, "13")
		if err != nil || res == nil || res.Cursor != "10" || has(rec, "11") || lib.count("refresh:") != 1 {
			t.Fatalf("first page: %+v %v, sent %v, refreshes %d", res, err, rec.msgIDs(), lib.count("refresh:"))
		}
		res, err = ask(fx, "10")
		if err != nil || res == nil || res.Cursor != "8" || !has(rec, "8") || has(rec, "9") || lib.count("refresh:") != 1 {
			t.Fatalf("the next page, held back by that answer: %+v %v, sent %v, refreshes %d", res, err, rec.msgIDs(), lib.count("refresh:"))
		}
	})
}

// What onGap and onConnect hand back goes into the library's own log lines
// (xchat_processor.go:688, websocket.go:206-248): a code or a status, never X's words (real X,
// 19 Dec 2026: a 422 answer was printed whole). It is still the error the library and onState
// classify.
func TestXChatHandsTheLibraryNoAnswerText(t *testing.T) {
	const marker = "MARKER-x-answer-text"
	for _, tc := range []struct {
		name string
		err  error
		text string
		kind xErrKind
		http int
	}{
		{"a short answer that is not X's usual error shape", errors.New("HTTP 422: " + marker), "x_http_422", xErrOther, 422},
		{"X's own error with its words", fmt.Errorf("HTTP 403: %w", &twittermeow.TwitterErrors{StatusCode: 403,
			Errors: []twittermeow.TwitterError{{Code: 326, Message: marker}}}), "x_error_326", xErrLocked, 403},
		{"rate limited", xtiRateLimited(time.Hour), "", xErrRateLimited, 0},
	} {
		check := func(t *testing.T, err error) {
			t.Helper()
			if err == nil {
				t.Fatal("no error handed back")
			}
			// As the library wraps and prints it (websocket.go:206).
			lib := fmt.Errorf("socket handoff catch-up failed: %w", err)
			if strings.Contains(lib.Error(), marker) || (tc.text != "" && err.Error() != tc.text) {
				t.Fatalf("handed back %q", lib.Error())
			}
			kind, _, until := xClassify(lib, time.Now())
			if kind != tc.kind || (tc.http != 0 && xHTTPStatus(lib) != tc.http) {
				t.Fatalf("kind %v, http %d, want %v, %d", kind, xHTTPStatus(lib), tc.kind, tc.http)
			}
			if kind == xErrRateLimited && time.Until(until) < 30*time.Minute {
				t.Fatalf("rate limit until %v: the library's reset was lost", until)
			}
			if !errors.Is(lib, tc.err) {
				t.Fatal("the real error is no longer reachable")
			}
		}
		t.Run(tc.name+", gap repair", func(t *testing.T) {
			c, _, fx, lib, proc := xcConn(t, false)
			conv := xchatConvID(xtThread)
			xcKey(t, c, conv)
			xtiCaught(fx)
			proc.convSeq = map[string]string{conv: "5"}
			lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
				return nil, tc.err
			}
			check(t, fx.onGap(context.Background(), conv, "8", "9"))
		})
		t.Run(tc.name+", catch-up", func(t *testing.T) {
			_, _, fx, lib, _ := xcConn(t, false)
			lib.initial = func(context.Context, *payload.GetInitialXChatPageQueryVariables) (*response.GetInitialXChatPageQueryResponse, error) {
				return nil, tc.err
			}
			check(t, fx.onConnect(context.Background(), xcNoDrain))
		})
	}
}

// A download gives up before the server's own 120 s wait on it.
func TestXChatDownloadTimeoutDefault(t *testing.T) {
	if d := xChatPace.downloadTimeout; d <= 0 || d > 110*time.Second {
		t.Fatalf("downloadTimeout %v", d)
	}
}

// The account's own newest read (here the inbox's, before the import's pages) goes again after a
// page's messages, so what it covers is read here. Someone else's read is not the account's; a
// page with nothing new sends none.
func TestXChatReadAfterPage(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	read := func(id, upTo, sender string) *types.ConversationRead {
		return &types.ConversationRead{ID: id, Time: xtSentMs, ConversationID: conv, LastReadEventID: upTo, SenderID: sender}
	}
	fx.onEvent(context.Background(), read("810", "805", xtSelf))
	fx.onEvent(context.Background(), read("811", "806", xtOther))
	if o := rec.readOrder(); !slices.Equal(o, []string{"r " + xtThread + " x:805 read_self", "r " + xtThread + " x:806 read"}) {
		t.Fatalf("the inbox's reads: %v", o)
	}
	page := []xChatPageEvt{{"804", xcMsg("804", conv, xtOther)}, {"805", xcMsg("805", conv, xtOther)}}
	if n := fx.emitPage(xtThread, page, "", "", true, true); n != 2 {
		t.Fatalf("%d messages", n)
	}
	want := []string{"m x:804", "m x:805", "r " + xtThread + " x:805 read_self"}
	if o := rec.readOrder(); !slices.Equal(o[2:], want) {
		t.Fatalf("after the page: %v", o)
	}
	if r := rec.receipts()[2]; r.ReadUpTo == nil || !r.ReadUpTo.Equal(time.UnixMilli(1766000000000)) || r.From.Handle != xtSelf {
		t.Fatalf("read %+v", r)
	}
	if n := fx.emitPage(xtThread, page, "", "", true, true); n != 0 || len(rec.receipts()) != 3 {
		t.Fatalf("a page with nothing new: %d messages, receipts %v", n, rec.readOrder())
	}
	// A newer read of ours replaces it; an older one (a late event) does not.
	fx.onEvent(context.Background(), read("812", "807", xtSelf))
	fx.onEvent(context.Background(), read("809", "803", ""))
	fx.emitPage(xtThread, []xChatPageEvt{{"802", xcMsg("802", conv, xtOther)}}, "", "", true, true)
	if o := rec.readOrder(); o[len(o)-1] != "r "+xtThread+" x:807 read_self" || o[len(o)-2] != "m x:802" {
		t.Fatalf("after a newer read: %v", o)
	}
}

// X Chat pages carry reads (MarkConversationReadEvent), as the live path has them: the account's
// own read on a page is kept with the inbox's (newer only) and goes after the page's messages, so
// the server keeps it for the chat and the messages it covers are read, also ones that come in
// later. A group's read works as a DM's. Someone else's read on a page goes nowhere (the server
// takes only read_self). The old code dropped every read on a page: the group's page below sent
// its 5 messages and no read, so 11..15, caught up after the read on X, stayed unread.
func TestXChatPageReads(t *testing.T) {
	c, rec, fx, lib, _ := xcConn(t, false)
	xtiCaught(fx)
	group, dm := xchatConvID(xtGroup), xchatConvID(xtThread)
	xcKey(t, c, group)
	xcKey(t, c, dm)
	const seen1, seen0, seen2 = 1766000300000, 1766000100000, 1766000500000
	read := func(seq, conv, sender, upTo string, seenMs int64) string {
		return xcEncEvt(t, &payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
			SenderId: ptr.Ptr(sender), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(xtSentMs),
			Detail: &payload.MessageEventDetail{MarkConversationReadEvent: &payload.MarkConversationReadEvent{
				SeenUntilSequenceId: ptr.Ptr(upTo), SeenAtMillis: ptr.Ptr(seenMs)}}})
	}
	var page []string
	lib.conv = func(context.Context, *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		r := &response.GetConversationPageQueryResponse{}
		r.Data.GetConversationPage.HasMore = true
		r.Data.GetConversationPage.EncodedMessageEvents = page
		return r, nil
	}
	ask := func(thread, cursor string, want int) {
		t.Helper()
		res, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: thread, Cursor: cursor})
		if err != nil || res == nil || res.Count != want {
			t.Fatalf("history of %s from %q: %+v %v, want %d messages", thread, cursor, res, err, want)
		}
	}
	last := func(n int) []string {
		o := rec.readOrder()
		return o[max(len(o)-n, 0):]
	}

	// The group, newest first: Leo read it up to 20 on X (event 21), Bo up to 15 (event 17); the
	// page brings 15..11, older than Leo's read.
	page = []string{read("21", group, xtSelf, "20", seen1), read("17", group, xtOther, "15", seen1),
		xcPageEvt(t, "15", group), xcPageEvt(t, "14", group), xcPageEvt(t, "13", group), xcPageEvt(t, "12", group), xcPageEvt(t, "11", group)}
	ask(xtGroup, "", 5)
	want := []string{"m x:15", "m x:14", "m x:13", "m x:12", "m x:11", "r " + xtGroup + " x:20 read_self"}
	if o := rec.readOrder(); !slices.Equal(o, want) {
		t.Fatalf("the group's page sent %q, want %q", o, want)
	}
	if rs := rec.receipts(); len(rs) != 1 || rs[0].ReadUpTo == nil || !rs[0].ReadUpTo.Equal(time.UnixMilli(seen1)) || rs[0].From.Handle != xtSelf {
		t.Fatalf("the group read: %+v", rs)
	}
	// An older page with an older read of Leo's: the kept one (up to 20) goes again, not it.
	page = []string{read("10", group, xtSelf, "9", seen0), xcPageEvt(t, "8", group)}
	ask(xtGroup, "11", 1)
	if o := last(2); !slices.Equal(o, []string{"m x:8", "r " + xtGroup + " x:20 read_self"}) {
		t.Fatalf("an older read on an older page: %q", o)
	}

	// The DM, the same: a page of Leo's read alone (nothing kept before) sends it; Bo's read alone
	// sends nothing; a page with messages and only Bo's read sends Leo's kept read after them.
	page = []string{read("41", dm, xtSelf, "39", seen2)}
	ask(xtThread, "", 0)
	if o := last(1); !slices.Equal(o, []string{"r " + xtThread + " x:39 read_self"}) {
		t.Fatalf("the DM's read alone: %q", o)
	}
	n := len(rec.readOrder())
	page = []string{read("42", dm, xtOther, "41", seen2)}
	ask(xtThread, "", 0)
	if o := rec.readOrder(); len(o) != n {
		t.Fatalf("Bo's read sent %q", o[n:])
	}
	page = []string{read("38", dm, xtOther, "37", seen0), xcPageEvt(t, "37", dm), xcPageEvt(t, "36", dm)}
	ask(xtThread, "39", 2)
	if o := last(3); !slices.Equal(o, []string{"m x:37", "m x:36", "r " + xtThread + " x:39 read_self"}) {
		t.Fatalf("the DM's older page: %q", o)
	}
	for _, r := range rec.receipts() {
		if r.Type != "read_self" {
			t.Fatalf("someone else's read went out: %+v", r)
		}
	}
}

// xcEntryEvt is one event of conv from sender as a conversation page carries it (base64 thrift,
// contents unencrypted): a message, a reaction or an edit, by entry.
func xcEntryEvt(t *testing.T, seq, conv, sender string, entry *payload.MessageEntryContents) string {
	t.Helper()
	contents, err := payload.Encode(&payload.MessageEntryHolder{Contents: entry})
	if err != nil {
		t.Fatal(err)
	}
	return xcEncEvt(t, &payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(sender), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(xtSentMs),
		Detail: &payload.MessageEventDetail{MessageCreateEvent: &payload.MessageCreateEvent{Contents: contents}}})
}

// xcDeleteEvt is sender removing seqs of conv for everyone, as a conversation page carries it.
func xcDeleteEvt(t *testing.T, seq, conv, sender string, seqs ...string) string {
	t.Helper()
	return xcEncEvt(t, &payload.MessageEvent{SequenceId: ptr.Ptr(seq), MessageId: ptr.Ptr("m" + seq),
		SenderId: ptr.Ptr(sender), ConversationId: ptr.Ptr(conv), CreatedAtMsec: ptr.Ptr(xtSentMs),
		Detail: &payload.MessageEventDetail{MessageDeleteEvent: &payload.MessageDeleteEvent{SequenceIds: seqs}}})
}

func xcEncEvt(t *testing.T, evt *payload.MessageEvent) string {
	t.Helper()
	b, err := payload.Encode(evt)
	if err != nil {
		t.Fatal(err)
	}
	return base64.StdEncoding.EncodeToString(b)
}

// xcChangeOrder is what went out for messages, reactions, edits and deletes, in order: "m x:1",
// "react x:1 👍" ("react x:1 -" removed), "edit x:1 words", "del x:1".
func xcChangeOrder(rec *xtRec) []string {
	var out []string
	for _, e := range rec.all() {
		switch p := e.payload.(type) {
		case Message:
			out = append(out, "m "+p.ExternalID)
		case *Reaction:
			emoji := p.Emoji
			if emoji == "" {
				emoji = "-"
			}
			out = append(out, "react "+p.ExternalID+" "+emoji)
		case *MessageEdit:
			out = append(out, "edit "+p.ExternalID+" "+p.BodyText)
		case *MessageDelete:
			out = append(out, "del "+p.ExternalID)
		}
	}
	return out
}

// An older X Chat page (fetch_history) carries the reactions, edits and deletes made in it, as the
// live path does: one made while the socket was down reaches the server only this way. The old
// code sent the page's messages alone. They go after the page's messages, oldest first, each once
// (a page asked again sends its messages again, not its reactions: an old one would undo a newer
// one). A reaction to a message the server doesn't hold yet (it is on an older page, or older than
// what the import reached) goes again after that message comes.
func TestXChatPageChanges(t *testing.T) {
	c, rec, fx, lib, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xcKey(t, c, conv)
	xtiCaught(fx)
	react := func(seq, sender, target, emoji string) string {
		return xcEntryEvt(t, seq, conv, sender, &payload.MessageEntryContents{
			ReactionAdd: &payload.MessageReactionAdd{MessageSequenceId: ptr.Ptr(target), Emoji: ptr.Ptr(emoji)}})
	}
	unreact := func(seq, sender, target string) string {
		return xcEntryEvt(t, seq, conv, sender, &payload.MessageEntryContents{
			ReactionRemove: &payload.MessageReactionRemove{MessageSequenceId: ptr.Ptr(target), Emoji: ptr.Ptr("👍")}})
	}
	edit := func(seq, target, text string) string {
		return xcEntryEvt(t, seq, conv, xtOther, &payload.MessageEntryContents{
			MessageEdit: &payload.MessageEdit{MessageSequenceId: ptr.Ptr(target), UpdatedText: ptr.Ptr(text)}})
	}
	// Newest first, as X sends them. 106 reacts to 90, on the older page.
	newer := []string{
		react("106", xtOther, "90", "❤️"), xcDeleteEvt(t, "105", conv, xtSelf, "101"), unreact("104", xtSelf, "100"),
		edit("103", "101", "invented, edited"), react("102", xtSelf, "100", "👍"),
		xcPageEvt(t, "101", conv), xcPageEvt(t, "100", conv),
	}
	older := []string{xcPageEvt(t, "90", conv), xcPageEvt(t, "80", conv)}
	lib.conv = func(_ context.Context, v *payload.GetConversationPageQueryVariables) (*response.GetConversationPageQueryResponse, error) {
		r := &response.GetConversationPageQueryResponse{}
		r.Data.GetConversationPage.HasMore = true
		r.Data.GetConversationPage.EncodedMessageEvents = newer
		if v.MinLocalSequenceID == "100" {
			r.Data.GetConversationPage.HasMore = false
			r.Data.GetConversationPage.EncodedMessageEvents = older
		}
		return r, nil
	}
	ask := func(cursor string) *HistoryResult {
		t.Helper()
		res, err := fx.history(context.Background(), historyParams{AccountID: xtSelf, ThreadID: xtThread, Cursor: cursor})
		if err != nil || res == nil {
			t.Fatalf("history from %q: %+v %v", cursor, res, err)
		}
		return res
	}
	if res := ask(""); res.Count != 2 || res.Cursor != "100" || !res.HasMore {
		t.Fatalf("newer page: %+v", res)
	}
	want := []string{"m x:101", "m x:100", "react x:100 👍", "edit x:101 invented, edited", "react x:100 -", "del x:101", "react x:90 ❤️"}
	if o := xcChangeOrder(rec); !slices.Equal(o, want) {
		t.Fatalf("newer page sent %q, want %q", o, want)
	}
	// Asked again: its messages again (the server drops repeats), its changes not.
	ask("")
	want = append(want, "m x:101", "m x:100")
	if o := xcChangeOrder(rec); !slices.Equal(o, want) {
		t.Fatalf("asked again, sent %q, want %q", o, want)
	}
	// A reaction made live to 80, a message this process never fetched.
	r80 := &types.MessageReactionCreate{ID: "107", Time: xtSentMs, ConversationID: conv, MessageID: "80",
		EmojiReaction: "🔥", SenderID: xtOther}
	if !fx.onEvent(context.Background(), r80) {
		t.Fatal("live reaction not handled")
	}
	want = append(want, "react x:80 🔥")
	// The older page: its messages (newest first, as X sends them), then the reactions held for
	// them, oldest first.
	if res := ask("100"); res.Count != 2 || res.HasMore || res.Cursor != "" {
		t.Fatalf("older page: %+v", res)
	}
	want = append(want, "m x:90", "m x:80", "react x:90 ❤️", "react x:80 🔥")
	if o := xcChangeOrder(rec); !slices.Equal(o, want) {
		t.Fatalf("older page sent %q, want %q", o, want)
	}
	// Sent again once: the hold is empty, and the chat's first message is in.
	ask("100")
	want = append(want, "m x:90", "m x:80")
	if o := xcChangeOrder(rec); !slices.Equal(o, want) {
		t.Fatalf("older page asked again, sent %q, want %q", o, want)
	}
	fx.mu.Lock()
	held := len(fx.held)
	fx.mu.Unlock()
	if held != 0 {
		t.Fatalf("%d threads still hold changes", held)
	}
}

// A reaction to a message on the same page is not held: it went after that message. The hold of a
// thread keeps its newest xChatHeldCap, and once a change of a message is held the later ones are
// too, so they go again in order (an add then a removal stays removed).
func TestXChatHeldChanges(t *testing.T) {
	_, rec, fx, _, _ := xcConn(t, false)
	conv := xchatConvID(xtThread)
	xtiCaught(fx)
	rc := func(seq, target, emoji string) xChatPageEvt {
		r := &types.MessageReaction{ID: seq, Time: xtSentMs, ConversationID: conv, MessageID: target, EmojiReaction: emoji, SenderID: xtOther}
		if emoji == "" {
			return xChatPageEvt{seq, (*types.MessageReactionDelete)(r)}
		}
		return xChatPageEvt{seq, (*types.MessageReactionCreate)(r)}
	}
	fx.emitPage(xtThread, []xChatPageEvt{rc("502", "501", "👍"), {"501", xcMsg("501", conv, xtOther)}}, "", "", true, true)
	// 400 is unknown: its add is held; 401 is fetched just after, so the removal's hold follows the add's.
	fx.emitPage(xtThread, []xChatPageEvt{rc("503", "400", "👍")}, "", "", true, true)
	fx.remember(xtThread, xcMsg("400", conv, xtOther))
	fx.emitPage(xtThread, []xChatPageEvt{rc("504", "400", "")}, "", "", true, true)
	fx.mu.Lock()
	var held []string
	for _, h := range fx.held[xtThread] {
		held = append(held, h.seq)
	}
	fx.mu.Unlock()
	if !slices.Equal(held, []string{"503", "504"}) {
		t.Fatalf("held %v, want 503 and 504", held)
	}
	fx.emitPage(xtThread, []xChatPageEvt{{"400", xcMsg("400", conv, xtOther)}}, "", "", true, true)
	want := []string{"m x:501", "react x:501 👍", "react x:400 👍", "react x:400 -", "m x:400", "react x:400 👍", "react x:400 -"}
	if o := xcChangeOrder(rec); !slices.Equal(o, want) {
		t.Fatalf("sent %q, want %q", o, want)
	}
	for i := range xChatHeldCap + 5 {
		fx.emitPage(xtThread, []xChatPageEvt{rc(strconv.Itoa(1000+i), "300", "👍")}, "", "", true, true)
	}
	fx.mu.Lock()
	hs := slices.Clone(fx.held[xtThread])
	fx.mu.Unlock()
	if len(hs) != xChatHeldCap || hs[0].seq != "1005" || hs[len(hs)-1].seq != "1104" {
		t.Fatalf("held %d, want the newest %d (1005 to 1104)", len(hs), xChatHeldCap)
	}
}
