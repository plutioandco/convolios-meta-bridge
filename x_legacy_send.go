package main

// X legacy (unencrypted) send, upload and media download (CONTRACT.md §5, §6).
//
// One send makes these X requests, in order, and nothing else (no typing, no mark_read, no
// inbox refresh):
//   - into a chat that is still a message request: one POST accept, then a short pause. X takes
//     no reply before the accept (the send answers 349, real X 19 Dec 2026), and x.com shows
//     Accept where the message box would be. The user's reply is the accept; nothing else
//     accepts a request;
//   - with an attachment: upload INIT, one APPEND per 6 MiB, FINALIZE, then STATUS while X
//     processes it (videos and gifs), at most xSendPace.uploadStatusMax of those;
//   - one POST dm/new2.json.
//
// A thread the X Chat transport owns, or every thread once legacy answered 141 ("X Chat only"),
// goes to that transport, which decides between encrypted and unencrypted from X's own state of
// the chat (x_chat_send.go route). Without X Chat keys of our own it fails
// x_encrypted_needs_passcode.
//
// delete_for_me (DeleteForMe): one POST DMMessageDeleteMutation for a chat without keys, X's
// "Delete for you" of one message, sent or received; a chat with keys goes to X Chat's signed
// delete for self (x_chat_send.go deleteForMe). Never a delete for everyone.
//
// download_media (legacy and bare refs, and an X Chat ref of an unencrypted file): one GET, at most xSendPace.redirectMax redirects, X's
// four media hosts only, the session cookie only to ton.x.com / ton.twitter.com, the body capped,
// nothing about the file logged.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"strings"
	"sync/atomic"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xSendPace: send and download limits. Package var so tests shorten them.
var xSendPace = struct {
	textMax                    int           // UTF-16 units, the server's TEXT_MAX.x
	imageMax, gifMax, videoMax int64         // bytes, the server's SEND_LIMITS.x
	total                      time.Duration // one send, upload included (the server waits 120 s)
	uploadBudget               time.Duration // the whole upload
	uploadStatusMax            int32         // connections the upload may open beyond its INIT/APPEND/FINALIZE retries
	uploadStatusGap            time.Duration // the least time between two asks once the file itself is up
	listWait                   time.Duration // a send held because X Chat has not listed its chats: try again after this
	sendBudget, sendGrace      time.Duration // the POST; then how long a late answer is still waited for
	sendConnMax                int32         // connections the POST may try (the library retries only unsent ones)
	acceptGap                  time.Duration // between accepting a message request and the reply into it (jittered by a third)
	deleteBudget               time.Duration // one delete_for_me, either transport (inside the server's 60 s call)
	downloadMax                int64         // bytes, one download_media answer
	downloadTimeout            time.Duration
	redirectMax                int
}{
	textMax:  10000,
	imageMax: 5 << 20, gifMax: 15 << 20, videoMax: 50 << 20,
	total:        110 * time.Second,
	uploadBudget: 75 * time.Second, uploadStatusMax: 20, uploadStatusGap: time.Second,
	listWait:   30 * time.Second,
	sendBudget: 25 * time.Second, sendGrace: 5 * time.Second, sendConnMax: 3,
	acceptGap: 1500 * time.Millisecond, deleteBudget: 30 * time.Second,
	downloadMax: 100 << 20, downloadTimeout: 100 * time.Second, redirectMax: 3,
}

// errXChatsNotListed: a send held until the X Chat transport has listed its chats (-32010).
var errXChatsNotListed = errors.New("x_chats_not_listed")

// xSendTrace counts the connections one library call asked for and got. A POST that asked and
// never got one never reached X (the library's own errRequestNotSent rule, http.go:236-242).
// Past max asks it cancels the call: the library's retry loop has no other bound but its count.
// gap: past free asks, an ask that comes sooner than gap after the one before waits out the
// rest. The library's upload status loop sleeps as long as X says between its asks
// (media.go:135-149), and X saying 0, or nothing on a failed state, is no sleep at all.
type xSendTrace struct {
	gets, gots atomic.Int32
	free       int32
	gap        time.Duration
	last       atomic.Int64 // when the ask before was let go (unix nanoseconds)
}

func (t *xSendTrace) with(ctx context.Context, max int32, stop func()) context.Context {
	done := ctx.Done()
	return httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{
		GetConn: func(string) {
			n := t.gets.Add(1)
			if n > max {
				stop()
				return
			}
			if t.gap > 0 && n > t.free {
				if wait := t.gap - time.Since(time.Unix(0, t.last.Load())); wait > 0 {
					tm := time.NewTimer(wait)
					select {
					case <-tm.C:
					case <-done:
						tm.Stop()
					}
				}
			}
			t.last.Store(time.Now().UnixNano())
		},
		GotConn: func(httptrace.GotConnInfo) { t.gots.Add(1) },
	})
}

func (t *xSendTrace) unsent() bool { return t.gets.Load() > 0 && t.gots.Load() == 0 }

// errXSendAbandoned: the POST was still running past its budget and grace. It may yet reach X,
// so the send is unknown, never not_sent.
var errXSendAbandoned = errors.New("x send still running at its deadline")

// xSendRun runs f and answers by ctx's end plus grace. The library sleeps between retries
// without watching ctx (http.go:129-142); a result that comes within grace still counts.
func xSendRun[T any](ctx context.Context, grace time.Duration, f func(context.Context) (T, error)) (T, error) {
	type res struct {
		v   T
		err error
	}
	ch := make(chan res, 1)
	go func() {
		v, err := f(ctx)
		ch <- res{v, err}
	}()
	select {
	case r := <-ch:
		return r.v, r.err
	case <-ctx.Done():
	}
	t := time.NewTimer(grace)
	defer t.Stop()
	select {
	case r := <-ch:
		return r.v, r.err
	case <-t.C:
		var zero T
		return zero, errXSendAbandoned
	}
}

// sendCtx bounds one send: xSendPace.total, and it ends at Stop.
func (c *xConn) sendCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(ctx, xSendPace.total)
	if c.ctx == nil {
		return ctx, cancel
	}
	stop := context.AfterFunc(c.ctx, cancel)
	return ctx, func() { stop(); cancel() }
}

// xLegMedia checks an attachment for a legacy DM: what X's web client uploads there (images,
// gifs, videos; reference handlematrix.go:546-580) within the server's SEND_LIMITS.x.
func xLegMedia(a *MediaBlob) (mime string, cat payload.MediaCategory, kind string, err error) {
	mime = strings.ToLower(strings.TrimSpace(a.Mime))
	if mime == "" {
		mime = http.DetectContentType(a.Data)
	}
	if i := strings.IndexByte(mime, ';'); i >= 0 {
		mime = strings.TrimSpace(mime[:i])
	}
	switch mime {
	case "image/jpg", "image/pjpeg":
		mime = "image/jpeg"
	}
	var max int64
	switch mime {
	case "image/jpeg", "image/png", "image/webp":
		cat, kind, max = payload.MEDIA_CATEGORY_DM_IMAGE, "image", xSendPace.imageMax
	case "image/gif":
		cat, kind, max = payload.MEDIA_CATEGORY_DM_GIF, "gif", xSendPace.gifMax
	case "video/mp4", "video/quicktime", "video/webm":
		cat, kind, max = payload.MEDIA_CATEGORY_DM_VIDEO, "video", xSendPace.videoMax
	default:
		return "", "", "", &providerRefusal{reason: "x_media_rejected", err: errors.New("x DMs take images, gifs and videos only")}
	}
	if int64(len(a.Data)) > max {
		return "", "", "", &providerRefusal{reason: "x_media_rejected", err: errors.New("attachment over X's size limit")}
	}
	return mime, cat, kind, nil
}

// xUTF16Len counts text the way X and the server's TEXT_MAX do (UTF-16 code units).
func xUTF16Len(s string) int {
	n := 0
	for _, r := range s {
		n++
		if r >= 0x10000 {
			n++
		}
	}
	return n
}

// xLegRequestID is the send's request_id: a v4-shaped uuid. From client_id it is the same on
// every retry of the same message (whether X dedupes on it is not known); random without one.
func xLegRequestID(account, thread, clientID string) string {
	var b [16]byte
	if clientID == "" {
		_, _ = rand.Read(b[:])
	} else {
		sum := sha256.Sum256([]byte("x-request\x00" + account + "\x00" + thread + "\x00" + clientID))
		copy(b[:], sum[:16])
	}
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

// localNewChat: no message this process knows of in StaleChatAfter (the server's new_chat
// wins; it always sends one).
func (c *xConn) localNewChat(thread string) bool {
	c.mu.Lock()
	info := c.convs[thread]
	c.mu.Unlock()
	if info == nil || info.Last.IsZero() {
		return true
	}
	return time.Since(info.Last) > c.sg.limits.StaleChatAfter
}

func (c *xConn) userNeeded() bool {
	c.statusMu.Lock()
	defer c.statusMu.Unlock()
	return c.needsUser
}

// sendXChat hands one send to the X Chat transport. check = run the safeguards first (false
// when this send already passed them on the legacy side).
func (c *xConn) sendXChat(ctx context.Context, p sendParams, check bool) (*SendResult, error) {
	if c.store == nil || !c.store.hasOwnKeys() {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if c.userNeeded() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x account needs a new sign-in")}
	}
	if check {
		if err := c.sg.CheckSend(SendIntent{ThreadID: p.ThreadID, Text: p.Text, NewChat: p.newChat(c.localNewChat), Queued: p.Queued}); err != nil {
			return nil, err
		}
	}
	ctx, cancel := c.sendCtx(ctx)
	defer cancel()
	return c.chatSend(ctx, p)
}

// Send is send_message (CONTRACT.md §5).
func (c *xConn) Send(ctx context.Context, p sendParams) (*SendResult, error) {
	if c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	thread := xThreadID(p.ThreadID)
	if !xValidThread(thread) || (!xIsGroup(thread) && xOtherParty(thread, c.accountID) == "") {
		return nil, &notSent{reason: "invalid_chat", err: errors.New("thread_id is not an X thread of this account")}
	}
	hasMedia := p.Attachment != nil && len(p.Attachment.Data) > 0
	if strings.TrimSpace(p.Text) == "" && !hasMedia {
		return nil, &notSent{reason: "not_sent", err: errors.New("nothing to send")}
	}
	if xUTF16Len(p.Text) > xSendPace.textMax {
		return nil, &providerRefusal{reason: "x_too_long", err: errors.New("text over X's limit")}
	}
	p.ThreadID = thread
	if c.chatOwned(thread) || c.legacyOff.Load() {
		return c.sendXChat(ctx, p, true)
	}

	if c.userNeeded() || !c.pageLoaded.Load() || c.leg == nil {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector not connected")}
	}
	c.mu.Lock()
	info := c.convs[thread]
	c.mu.Unlock()
	if info != nil && !info.Member {
		return nil, &providerRefusal{reason: "x_cannot_message", err: errors.New("not a member of this group")}
	}
	var mime, kind string
	var cat payload.MediaCategory
	if hasMedia {
		var err error
		if mime, cat, kind, err = xLegMedia(p.Attachment); err != nil {
			return nil, err
		}
	}
	if !c.chatListed() {
		// Which chats are encrypted is not known yet, and this one may be: no plain copy on a
		// guess. A wait, not a failure: the server sends again after it. After the checks above
		// (what can't be sent fails now) and before the send limits (a wait spends none of them).
		return nil, &limitError{kind: errXChatsNotListed, retryAfter: xSendPace.listWait}
	}
	if err := c.sg.CheckSend(SendIntent{ThreadID: thread, Text: p.Text, NewChat: p.newChat(c.localNewChat), Queued: p.Queued}); err != nil {
		return nil, err
	}

	ctx, cancel := c.sendCtx(ctx)
	defer cancel()
	lctx := c.libLog.WithContext(ctx)
	if info != nil && !info.Trusted {
		if ok, res, err := c.legAccept(ctx, lctx, p); !ok {
			return res, err
		}
	}
	pl := &payload.SendDirectMessagePayload{
		ConversationID: c.convID(thread),
		RequestID:      xLegRequestID(c.accountID, thread, p.ClientID),
		Text:           p.Text,
		CardsPlatform:  "Web-12",
		IncludeCards:   1,
	}
	if r := xParseExternalID(p.ReplyToID); xDigitsRe.MatchString(r) {
		pl.ReplyToDMID = r
	}
	if hasMedia {
		up, err := c.legUpload(lctx, mime, cat, p.Attachment.Data)
		if err != nil {
			return nil, err
		}
		pl.MediaID = up.MediaIDString
	}

	var tr xSendTrace
	sctx, scancel := context.WithTimeout(lctx, xSendPace.sendBudget)
	defer scancel()
	sctx = tr.with(sctx, xSendPace.sendConnMax, scancel)
	resp, err := xSendRun(sctx, xSendPace.sendGrace, func(ctx context.Context) (*response.TwitterInboxData, error) {
		return c.leg.SendDirectMessage(ctx, pl)
	})
	if err != nil {
		return c.legSendFailed(ctx, p, err, &tr)
	}
	var sent *Attachment
	if hasMedia {
		sent = &Attachment{Kind: kind, Mime: mime, Name: xMediaCleanName(p.Attachment.Name), Size: int64(len(p.Attachment.Data))}
	}
	return c.legSent(thread, pl, resp, sent)
}

// legAccept accepts the message request this reply goes into: one POST, after the safeguards
// let the send through and before anything of the message leaves. ok = accepted (or X says it
// already was), go on and send; otherwise res and err are the send's answer and nothing of the
// message went. Accepting twice is harmless (X answers 279 to the second), so a send the server
// tries again after a wait may accept again.
func (c *xConn) legAccept(ctx, lctx context.Context, p sendParams) (bool, *SendResult, error) {
	thread := p.ThreadID
	var tr xSendTrace
	actx, acancel := context.WithTimeout(lctx, xSendPace.sendBudget)
	defer acancel()
	actx = tr.with(actx, xSendPace.sendConnMax, acancel)
	conv := c.convID(thread)
	_, err := xSendRun(actx, xSendPace.sendGrace, func(ctx context.Context) (struct{}, error) {
		return struct{}{}, c.leg.AcceptConversation(ctx, conv)
	})
	// 279: accepted already, somewhere else (reference handlematrix.go:1311-1314). On a group it
	// can also mean X has no such conversation for us; the send that follows gets that answer
	// itself (279 there is x_cannot_message), so nothing is decided on a guess here.
	if err != nil && xCode(err) != 279 {
		res, err := c.legAcceptFailed(ctx, p, err)
		return false, res, err
	}
	c.mu.Lock()
	if info := c.convs[thread]; info != nil && !info.Trusted {
		n := *info // copy on write: readers hold the old one without the lock
		n.Trusted = true
		c.convs[thread] = &n
	}
	c.mu.Unlock()
	c.log.Info().Bool("already", err != nil).Msg("x message request accepted by the user's reply")
	t := time.NewTimer(jitter(xSendPace.acceptGap, 1.0/3))
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return false, nil, &notSent{reason: "not_sent", err: errors.New("x send stopped after the accept")}
	}
	return true, nil, nil
}

// legAcceptFailed maps a failed accept. The message itself never left, so nothing here is
// "unconfirmed": what may pass by itself is not_sent, what X refused is a refusal.
func (c *xConn) legAcceptFailed(ctx context.Context, p sendParams, err error) (*SendResult, error) {
	kind, _, until := xClassify(err, time.Now())
	code, status := xCode(err), xHTTPStatus(err)
	detail := errors.New("x accept: " + xErrDetail(err))
	switch {
	case kind == xErrRateLimited:
		return nil, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case kind == xErrToken:
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return nil, &notSent{reason: "not_connected", err: detail}
	case kind == xErrLocked, kind == xErrSuspended, code == 64:
		c.setSource(xSrcLegacy, xRestricted(err))
		c.sg.RecordRefusal()
		return nil, &providerRefusal{reason: "x_restricted", err: detail}
	case kind == xErrNotActive:
		// 141: this account is X Chat only (as on a send). The message goes encrypted, or fails
		// x_encrypted_needs_passcode. It already passed the safeguards.
		c.xchatOnly()
		return c.sendXChat(ctx, p, false)
	case code == 0 && status == 0, code == 130, code == 131, status >= 500, status >= 300 && status < 400:
		// No answer, or X busy. Whether the accept landed is not known; the message did not go.
		return nil, &notSent{reason: "not_sent", err: detail}
	}
	// X said no to the accept: the chat can't be replied to from here.
	c.sg.RecordRefusal()
	return nil, &providerRefusal{reason: "x_cannot_message", err: detail}
}

// DeleteForMe is delete_for_me (CONTRACT.md §2): the message leaves the user's own copy of the
// chat, sent or received, as X's "Delete for you" does. The other side keeps theirs; nothing here
// deletes for everyone. A chat with keys goes through X Chat (the delete is signed), every other
// one through legacy, plain X Chat chats too, as mautrix-twitter routes it (handlematrix.go
// HandleMatrixMessageRemove). One action from the budget, taken once the call can go out.
func (c *xConn) DeleteForMe(ctx context.Context, p unsendParams) error {
	if c.stopping.Load() {
		return &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	thread := xThreadID(p.ThreadID)
	if !xValidThread(thread) || (!xIsGroup(thread) && xOtherParty(thread, c.accountID) == "") {
		return &notSent{reason: "invalid_chat", err: errors.New("thread_id is not an X thread of this account")}
	}
	id := xParseExternalID(p.ExternalID)
	if !xDigitsRe.MatchString(id) {
		return &notSent{reason: "invalid_message", err: errors.New("external_id is not an X message id")}
	}
	if (c.store != nil && c.xchat.isKeyed(thread)) || c.legacyOff.Load() {
		return c.deleteXChat(ctx, thread, id, true)
	}
	if c.userNeeded() || !c.pageLoaded.Load() || c.leg == nil {
		return &notSent{reason: "not_connected", err: errors.New("x connector not connected")}
	}
	if !c.chatListed() {
		// Whether this chat has keys is not known yet (as on a send). A wait, spending nothing.
		return &limitError{kind: errXChatsNotListed, retryAfter: xSendPace.listWait}
	}
	if err := c.sg.CheckAction(); err != nil {
		return err
	}
	ctx, cancel := c.sendCtx(ctx)
	defer cancel()
	ctx, cancelDel := context.WithTimeout(ctx, xSendPace.deleteBudget)
	defer cancelDel()
	resp, err := xBounded(c.libLog.WithContext(ctx), func(ctx context.Context) (*response.DMMessageDeleteMutationResponse, error) {
		return c.leg.DeleteMessageForMe(ctx, &payload.DMMessageDeleteMutationVariables{MessageID: id})
	})
	if err == nil && (resp == nil || resp.Data.DmMessageHideDelete == "") {
		// The library reads only data: an answer of errors alone is a delete that did not happen.
		err = errors.New("x answered the delete with no result")
	}
	if err != nil {
		return c.legDeleteFailed(ctx, thread, id, err)
	}
	return nil
}

// deleteXChat hands one delete to the X Chat transport. check = take the action from the budget
// (false when the legacy side already took it).
func (c *xConn) deleteXChat(ctx context.Context, thread, id string, check bool) error {
	if c.store == nil || !c.store.hasOwnKeys() {
		return &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if c.userNeeded() {
		return &notSent{reason: "not_connected", err: errors.New("x account needs a new sign-in")}
	}
	return c.xchat.deleteForMe(ctx, thread, id, check)
}

// legDeleteFailed maps a failed legacy delete as legAcceptFailed maps an accept. The message stays
// on X either way; the parent asks again later, and after its last try shows the message again.
func (c *xConn) legDeleteFailed(ctx context.Context, thread, id string, err error) error {
	kind, _, until := xClassify(err, time.Now())
	code, status := xCode(err), xHTTPStatus(err)
	detail := errors.New("x delete: " + xErrDetail(err))
	switch {
	case kind == xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case kind == xErrToken:
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return &notSent{reason: "not_connected", err: detail}
	case kind == xErrLocked, kind == xErrSuspended, code == 64:
		c.setSource(xSrcLegacy, xRestricted(err))
		c.sg.RecordRefusal()
		return &providerRefusal{reason: "x_restricted", err: detail}
	case kind == xErrNotActive:
		// 141: this account is X Chat only now (as on a send). The action is already taken.
		c.xchatOnly()
		return c.deleteXChat(ctx, thread, id, false)
	case status >= 400 && status < 500 && status != 408:
		// X said no to this delete (a message it doesn't know, or not ours to hide). Not counted as a
		// refusal: it is about one message, and the parent's retries would pause every send for a day.
		return &providerRefusal{reason: "x_refused", err: detail}
	}
	// No answer, X busy, or an answer without a result: whether it landed is not known.
	return detail
}

// legUpload uploads one attachment and gives X's answer: a media id (digits) that X finished
// processing. Also the upload of an unencrypted X Chat message (x_chat_send.go uploadPlain).
func (c *xConn) legUpload(ctx context.Context, mime string, cat payload.MediaCategory, data []byte) (*response.FinalizedUploadMediaResponse, error) {
	uctx, ucancel := context.WithTimeout(ctx, xSendPace.uploadBudget)
	defer ucancel()
	chunks := int32((len(data) + 6<<20 - 1) / (6 << 20))
	// INIT, the chunks and FINALIZE go as they come; what follows (status asks, retries) is spaced.
	tr := xSendTrace{free: chunks + 2, gap: xSendPace.uploadStatusGap}
	uctx = tr.with(uctx, (chunks+2)*int32(twittermeow.MaxHTTPRetries+1)+xSendPace.uploadStatusMax, ucancel)
	res, err := xBounded(uctx, func(ctx context.Context) (*response.FinalizedUploadMediaResponse, error) {
		return c.leg.UploadMedia(ctx, &payload.UploadMediaQuery{MediaType: mime, MediaCategory: cat}, data)
	})
	if err != nil {
		kind, code, until := xClassify(err, time.Now())
		status := xHTTPStatus(err)
		detail := errors.New("x upload: " + xErrDetail(err))
		switch {
		case kind == xErrRateLimited:
			return nil, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
		case kind == xErrToken:
			c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
			return nil, &notSent{reason: "not_connected", err: detail}
		case kind == xErrLocked, kind == xErrSuspended:
			c.setSource(xSrcLegacy, xRestricted(err))
			return nil, &providerRefusal{reason: "x_restricted", err: detail}
		case uctx.Err() != nil, kind == xErrNotActive, code == 131, status >= 500:
			return nil, &notSent{reason: "upload_failed", err: detail}
		case code == 323, code == 324, code == 325,
			xCode(err) == 0 && (status == 400 || status == 413 || status == 415 || status == 422):
			return nil, &providerRefusal{reason: "x_media_rejected", err: detail}
		}
		return nil, &notSent{reason: "upload_failed", err: detail}
	}
	if res == nil || !xDigitsRe.MatchString(res.MediaIDString) {
		return nil, &notSent{reason: "upload_failed", err: errors.New("x upload: no media id")}
	}
	if st := res.ProcessingInfo.State; st != "" && st != response.ProcessingStateSucceeded {
		return nil, &providerRefusal{reason: "x_media_rejected", err: errors.New("x upload: processing did not succeed")}
	}
	return res, nil
}

// legSendFailed maps a failed POST dm/new2.json. ctx is the send's (for a reroute to X Chat).
func (c *xConn) legSendFailed(ctx context.Context, p sendParams, err error, tr *xSendTrace) (*SendResult, error) {
	kind, _, until := xClassify(err, time.Now())
	code, status := xCode(err), xHTTPStatus(err)
	detail := errors.New("x send: " + xErrDetail(err))
	unconfirmed := errors.New("x send unconfirmed: " + xErrDetail(err))
	refused := func(reason string, count bool) (*SendResult, error) {
		if count {
			c.sg.RecordRefusal()
		}
		return nil, &providerRefusal{reason: reason, err: detail}
	}
	switch {
	case kind == xErrRateLimited:
		return nil, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case kind == xErrToken:
		c.setSource(xSrcLegacy, &AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return nil, &notSent{reason: "not_connected", err: detail}
	case kind == xErrLocked, kind == xErrSuspended, code == 64:
		c.setSource(xSrcLegacy, xRestricted(err))
		return refused("x_restricted", true)
	case kind == xErrNotActive:
		// 141 on a legacy DM call: this account is X Chat only. The message did not go; it goes
		// encrypted now, or fails x_encrypted_needs_passcode. It already passed the safeguards.
		c.xchatOnly()
		return c.sendXChat(ctx, p, false)
	}
	if code == 0 && status == 0 {
		if errors.Is(err, errXSendAbandoned) {
			return nil, unconfirmed
		}
		if errors.Is(err, twittermeow.ErrRequestCreateFailed) || tr.unsent() {
			return nil, &notSent{reason: "not_sent", err: errors.New("x send never left this device")}
		}
		return nil, unconfirmed
	}
	switch {
	case code == 34, code == 50, code == 108, code == 150, code == 279, code == 349:
		return refused("x_cannot_message", true)
	case code == 354:
		return refused("x_too_long", false)
	case code == 323, code == 324, code == 325:
		return refused("x_media_rejected", false)
	case code == 185:
		return refused("x_rate_limited", true)
	case code == 130, code == 131, status >= 500, status >= 300 && status < 400:
		return nil, unconfirmed
	case code != 0, status >= 400 && status < 500:
		return refused("x_refused", true)
	}
	return nil, unconfirmed
}

// legSent reads X's answer to a send: our message id, its time and the attachment as X stored
// it. The polling echo of the same message is dropped (seen).
func (c *xConn) legSent(thread string, pl *payload.SendDirectMessagePayload, resp *response.TwitterInboxData, sent *Attachment) (*SendResult, error) {
	now := time.Now()
	c.mergeInbox(resp)
	var mine, newest *types.Message
	if resp != nil {
		for i := range resp.Entries {
			m, ok := resp.Entries[i].ParseWithErrorLog(&c.libLog).(*types.Message)
			if !ok || m == nil || xThreadID(m.ConversationID) != thread || !xDigitsRe.MatchString(m.ID) {
				continue
			}
			if mine == nil && m.RequestID != "" && m.RequestID == pl.RequestID {
				mine = m
			}
			if m.MessageData.SenderID == c.accountID && (newest == nil || methods.CompareSnowflake(m.ID, newest.ID) > 0) {
				newest = m
			}
		}
	}
	if mine == nil {
		mine = newest
	}

	c.mu.Lock()
	if c.convs == nil {
		c.convs = map[string]*xConvInfo{}
	}
	if old := c.convs[thread]; old != nil {
		n := *old
		n.Last = now
		c.convs[thread] = &n
	} else {
		c.convs[thread] = &xConvInfo{ID: pl.ConversationID, Member: true, Trusted: true, Last: now}
	}
	c.mu.Unlock()

	if mine == nil {
		return nil, errors.New("x send answer had no message id")
	}
	c.seen.add(mine.ID)
	res := &SendResult{ExternalID: xExternalID(mine.ID), ThreadID: thread, SentAt: now}
	for _, o := range xConvEvent(c.convCtx(thread, false), mine) {
		msg, ok := o.Payload.(*Message)
		if o.Type != EvMessage || !ok || msg == nil {
			continue
		}
		if !msg.SentAt.IsZero() {
			res.SentAt = msg.SentAt
		}
		if len(msg.Attach) > 0 {
			a := msg.Attach[0]
			res.Attachment = &a
		}
		break
	}
	if sent != nil {
		if res.Attachment == nil {
			res.Attachment = sent
		} else {
			if res.Attachment.Mime == "" {
				res.Attachment.Mime = sent.Mime
			}
			if res.Attachment.Name == "" {
				res.Attachment.Name = sent.Name
			}
			if res.Attachment.Size == 0 {
				res.Attachment.Size = sent.Size
			}
		}
	}
	return res, nil
}

// ─── download_media ────────────────────────────────────────────────────────

// DownloadMedia is download_media (CONTRACT.md §6). The ref's own errors are fixed strings.
func (c *xConn) DownloadMedia(ctx context.Context, ref string) (*MediaBlob, error) {
	if c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x connector stopped")}
	}
	r, err := xMediaParseRef(ref)
	if err != nil {
		return nil, err
	}
	if r.Kind == xMediaXChat && r.KeyVersion == "" && r.URL != "" {
		// A file of an unencrypted message that came through X Chat: no key sealed it (no key
		// version) and X gave its own link. It is fetched the legacy way, with no key and no
		// second try. A file sealed with a key always carries its key version and never comes here.
		return c.legDownload(ctx, xMediaRef{Kind: xMediaLegacy, URL: r.URL, Mime: r.Mime, Name: r.Name})
	}
	if r.Kind == xMediaXChat {
		return c.chatDownload(ctx, r)
	}
	return c.legDownload(ctx, r)
}

// xLegCookieHosts get the session cookie. pbs.twimg.com and video.twimg.com get no cookie.
var xLegCookieHosts = map[string]bool{"ton.x.com": true, "ton.twitter.com": true}

// xLegTransport is the round tripper legacy downloads go through: the library client's
// (browser TLS and the account's proxy). A var so tests use a fake and never the network.
var xLegTransport = func(c *xConn) http.RoundTripper {
	if c == nil || c.client == nil || c.client.HTTP == nil {
		return nil
	}
	return c.client.HTTP.Transport
}

// xLegDLAuth is what a download carries: the library's base headers and the cookie string
// (reference: a legacy attachment is a GET with the session cookie). A var for tests.
var xLegDLAuth = func(c *xConn) (base http.Header, cookie string) {
	if c == nil || c.client == nil {
		return http.Header{}, ""
	}
	return c.client.GetBaseHeaders(), c.client.GetCookieString()
}

var (
	errXLegDLHost     = errors.New("x media: not an X media host")
	errXLegDLRedirect = errors.New("x media: too many redirects")
	errXLegDLTooBig   = errors.New("x media: file too large")
)

// legDownload GETs a legacy or bare-URL attachment.
func (c *xConn) legDownload(ctx context.Context, r xMediaRef) (*MediaBlob, error) {
	if !xMediaAllowedURL(r.URL) {
		return nil, errXLegDLHost
	}
	rt := xLegTransport(c)
	if rt == nil {
		return nil, &notSent{reason: "not_connected", err: errors.New("x client not ready")}
	}
	base, cookie := xLegDLAuth(c)
	setHeaders := func(req *http.Request) {
		h := http.Header{}
		if xLegCookieHosts[strings.ToLower(req.URL.Hostname())] {
			if base != nil {
				h = base.Clone()
			}
			if cookie != "" {
				h.Set("cookie", cookie)
			}
		} else if base != nil && base.Get("User-Agent") != "" {
			h.Set("User-Agent", base.Get("User-Agent"))
		}
		h.Set("accept", "*/*")
		req.Header = h
	}
	ctx, cancel := context.WithTimeout(ctx, xSendPace.downloadTimeout)
	defer cancel()
	hc := &http.Client{
		Transport: rt,
		Timeout:   xSendPace.downloadTimeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) > xSendPace.redirectMax {
				return errXLegDLRedirect
			}
			if req.URL.Scheme != "https" || !xMediaHosts[strings.ToLower(req.URL.Hostname())] || req.URL.Port() != "" || req.URL.User != nil {
				return errXLegDLHost
			}
			setHeaders(req) // rebuilt for the new host: no cookie unless it is ton.x.com / ton.twitter.com
			return nil
		},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.URL, nil)
	if err != nil {
		return nil, errors.New("x media: bad url")
	}
	setHeaders(req)
	resp, err := hc.Do(req)
	if err != nil {
		switch {
		case errors.Is(err, errXLegDLHost):
			return nil, errXLegDLHost
		case errors.Is(err, errXLegDLRedirect):
			return nil, errXLegDLRedirect
		case ctx.Err() != nil:
			return nil, errors.New("x media: timed out")
		}
		return nil, errors.New("x media: request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, fmt.Errorf("x media: HTTP %d", resp.StatusCode)
	}
	if resp.ContentLength > xSendPace.downloadMax {
		return nil, errXLegDLTooBig
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, xSendPace.downloadMax+1))
	if err != nil {
		return nil, errors.New("x media: read failed")
	}
	if int64(len(data)) > xSendPace.downloadMax {
		return nil, errXLegDLTooBig
	}
	mime := r.Mime
	if mime == "" {
		ct := strings.ToLower(strings.TrimSpace(resp.Header.Get("Content-Type")))
		if i := strings.IndexByte(ct, ';'); i >= 0 {
			ct = strings.TrimSpace(ct[:i])
		}
		if xMediaMimeRe.MatchString(ct) && ct != "application/octet-stream" {
			mime = ct
		} else {
			mime = http.DetectContentType(data)
		}
	}
	return &MediaBlob{Data: data, Mime: mime, Name: r.Name}, nil
}
