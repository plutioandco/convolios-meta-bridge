// X Chat send: text plus at most one attachment, into a conversation X Chat carries.
//
// How a message goes is X's own state of the chat, never a guess (route):
//   - we hold a conversation key: encrypted with it (SendEncryptedMessage);
//   - X has a key for the chat and we hold none we can open: x_encrypted_needs_passcode. A chat
//     X has a key for is NEVER sent unencrypted;
//   - X's conversation data, keys included, shows no key at all: the chat is not encrypted on X
//     (x.com's own box says "Unencrypted message" there; real X 19 Dec 2026, a chat between two
//     accounts that both hold keys). It goes as X Chat's signed unencrypted message
//     (SendUnencryptedMessage), as the reference sends into such a chat
//     (connector/handlematrix.go selectMessageSendMode);
//   - X did not give the chat's data: not sent.
//
// The library builds plaintext on its own only when it has no key manager at all
// (crypto/message.go Build: conversationKey == nil && km == nil), so send refuses before the
// library when the key manager is missing. CreateXChatDMKey (a new conversation key) is never
// called: nothing here turns an unencrypted chat into an encrypted one.
//
// A reply into a DM that is still a message request accepts it first (AcceptMessageRequest):
// the user's reply is the accept, as on the legacy side (x_legacy_send.go) and on x.com, where
// Accept stands in place of the message box. Nothing else accepts a request. A group that is
// still a request is not accepted here: the send goes as it is and X answers.
//
// Requests per send, in order: [one conversation-data call when no key is held and X's data of
// the chat was not seen within xChatPace.lookHold; a failure, or an answer that leaves a keyed
// chat without a key, kept 30 s] -> [into a message request: the library's conversation-data
// call when it holds no conversation token, one accept POST, a short pause] -> [upload: INIT,
// APPEND per 512 KB (encrypted) or 6 MiB (unencrypted), FINALIZE, and STATUS while X processes
// an unencrypted video or gif] -> [the library's conversation-data call when it holds no
// conversation token] -> one send POST -> [encrypted, on "not the latest key": the library's
// one key refresh and one resend, inside SendEncryptedMessage].
//
// delete_for_me into a chat with keys (deleteForMe): one DeleteMessageMutation POST, signed with
// the user's own key, for self only. The other side keeps the message.
package main

import (
	"bytes"
	"context"
	"errors"
	"image"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"go.mau.fi/util/ptr"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

// xChatNow is the clock send uses for a sent_at X did not give, and connected for down_s. A var
// for tests.
var xChatNow = time.Now

// send sends one message into an X Chat conversation. The caller (xConn.Send) has already
// admitted it through the safeguards (CheckSend); a provider refusal is counted here.
func (x *xChat) send(ctx context.Context, p sendParams) (*SendResult, error) {
	if x.keyless() {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if x.lib == nil || x.c.stopping.Load() {
		return nil, &notSent{reason: "not_connected", err: errors.New("x chat is not running")}
	}
	thread := xThreadID(p.ThreadID)
	if !xValidThread(thread) || (!xIsGroup(thread) && xOtherParty(thread, x.c.accountID) == "") {
		return nil, &notSent{reason: "invalid_chat", err: errors.New("not a conversation of this account")}
	}
	if xIsGroup(thread) && !x.member(thread) {
		return nil, &providerRefusal{reason: "x_cannot_message", err: errors.New("not a member of this group")}
	}
	hasMedia := p.Attachment != nil && len(p.Attachment.Data) > 0
	if strings.TrimSpace(p.Text) == "" && !hasMedia {
		return nil, &notSent{reason: "not_sent", err: errors.New("nothing to send")}
	}

	ctx, cancel := context.WithTimeout(ctx, xChatPace.sendTimeout)
	defer cancel()
	lctx := x.c.libLog.WithContext(ctx)
	conv := xchatConvID(thread)

	// Before any request: without a key manager the library would build plaintext on its own.
	if x.lib.GetKeyManager() == nil {
		return nil, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no key manager")}
	}
	plain, err := x.route(lctx, thread, conv)
	if err != nil {
		return nil, err
	}
	var mime, kind string
	var cat payload.MediaCategory
	if plain && hasMedia {
		// An unencrypted chat takes what a legacy DM takes (images, gifs, videos). Checked
		// before the accept: a file X won't take accepts nothing.
		if mime, cat, kind, err = xLegMedia(p.Attachment); err != nil {
			return nil, err
		}
	}
	if !xIsGroup(thread) && x.pending(thread) {
		if err := x.accept(ctx, lctx, thread, conv); err != nil {
			return nil, err
		}
	}

	msgID := uuid.NewString()
	opts := twittermeow.SendEncryptedMessageOpts{ConversationID: conv, MessageID: msgID, Text: p.Text}
	var sent *Attachment
	if hasMedia {
		var att *payload.MessageAttachment
		if plain {
			att, sent, err = x.uploadPlain(lctx, mime, cat, kind, p.Attachment)
		} else {
			att, sent, err = x.upload(lctx, conv, msgID, p.Attachment)
		}
		if err != nil {
			return nil, err
		}
		opts.Attachments = []*payload.MessageAttachment{att}
	}
	if seq := xParseExternalID(p.ReplyToID); xDigitsRe.MatchString(seq) {
		if opts.ReplyTo = x.replyPreview(thread, seq, p.ReplyText); opts.ReplyTo == nil {
			x.c.log.Info().Msg("x chat reply target not seen here, sent without the quote")
		}
	}

	var resp *response.SendMessageMutationResponse
	if plain {
		// The last look before the one unencrypted POST: a key that showed up since route (the
		// other side just turned encryption on) stops it.
		if x.isKeyed(thread) {
			return nil, &notSent{reason: "not_sent", err: errors.New("the chat became encrypted during the send")}
		}
		resp, err = xBounded(lctx, func(c context.Context) (*response.SendMessageMutationResponse, error) {
			return x.lib.SendUnencryptedMessage(c, opts)
		})
	} else {
		resp, err = xBounded(lctx, func(c context.Context) (*response.SendMessageMutationResponse, error) {
			return x.lib.SendEncryptedMessage(c, opts)
		})
	}
	if err != nil {
		return nil, x.sendErr(ctx, err)
	}
	seq, at := "", time.Time{}
	if resp != nil && resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent != "" {
		if evt, derr := twittermeow.DecodeSendMessageMutationMessageEvent(resp.Data.XChatSendCreateMessageEvent.EncodedMessageEvent); derr == nil && evt != nil {
			seq = ptr.Val(evt.SequenceId)
			if ms := ptr.Val(evt.CreatedAtMsec); ms != "" {
				at = methods.ParseMsecTimestamp(ms)
			}
		}
	}
	if seq == "" {
		// It went out (X answered without an error) but we can't name it: the parent records
		// it unknown and the live echo brings it in.
		return nil, errors.New("x chat send answer had no message id")
	}
	if at.IsZero() || at.Unix() <= 0 {
		at = xChatNow()
	}
	x.markOwned(thread)
	x.c.seen.add("xc:" + seq) // the socket's echo of our own send is not fed again
	x.rememberMsg(thread, seq, msgID, x.c.accountID)
	return &SendResult{ExternalID: xExternalID(seq), ThreadID: thread, SentAt: at, Attachment: sent}, nil
}

// replyPreview: X Chat's reply quote of message seq of thread, named as X's own apps name it (its
// uuid, sequence id and sender, with the sender's name when known; reference
// connector/handlematrix.go buildReplyingToPreview) and the words the server sent. nil: a message
// this helper has not seen (a reply_to_id carries the sequence id only); looking it up would be
// one more request to X, so the text goes alone, as on LinkedIn.
func (x *xChat) replyPreview(thread, seq, text string) *payload.ReplyingToPreview {
	x.mu.Lock()
	m, ok := x.msgMeta[thread+"/"+seq]
	x.mu.Unlock()
	if !ok {
		return nil
	}
	sender, err := strconv.ParseInt(m.sender, 10, 64)
	if err != nil {
		return nil
	}
	id := m.uuid
	if id == "" {
		id = seq // the reference's own fallback
	}
	pv := &payload.ReplyingToPreview{ReplyingToMessageId: ptr.Ptr(id), ReplyingToMessageSequenceId: ptr.Ptr(seq), SenderId: &sender}
	x.c.mu.Lock()
	if u := x.c.users[m.sender]; u != nil && u.Name != "" {
		pv.SenderDisplayName = ptr.Ptr(u.Name)
	}
	x.c.mu.Unlock()
	if t := strings.TrimSpace(text); t != "" {
		pv.MessageText = ptr.Ptr(t)
	}
	return pv
}

// route says how a send into conv goes: plain = false with the conversation key we hold, plain
// = true as X Chat's unencrypted message, because X's own data of the chat shows no key. An
// error means neither: nothing is sent.
//
// "No key on X" is only ever read from the chat's conversation data with its keys (onConvData),
// seen within xChatPace.lookHold while the socket is up (a key made since then reaches us as a
// live key change, and the chat counts as keyed from there on, isKeyed). No such look: one key
// refresh, which asks X for exactly that data. A chat X has a key for that we can't open, and
// a chat whose data X did not give, never go out unencrypted.
func (x *xChat) route(ctx context.Context, thread, conv string) (plain bool, err error) {
	if x.holdsKey(ctx, conv) {
		return false, nil
	}
	if !x.isKeyed(thread) && x.up.Load() && x.lookSince(thread, time.Now().Add(-xChatPace.lookHold)) {
		return true, nil
	}
	began, rerr := x.refreshKeys(ctx, conv)
	held := errors.Is(rerr, errXChatRefreshHeld)
	if rerr != nil && !held {
		x.c.log.Warn().Str("error", xErrDetail(rerr)).Msg("x chat key refresh before a send failed")
		if kind, _, until := xClassify(rerr, time.Now()); kind == xErrRateLimited {
			return false, &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
		}
	}
	if x.holdsKey(ctx, conv) {
		return false, nil
	}
	// The library hands the data it fetched over on a goroutine of its own: wait for it.
	looked := rerr == nil && x.awaitLook(ctx, thread, began)
	if x.isKeyed(thread) {
		if rerr == nil {
			x.holdRefresh(conv) // X answered but gave no key we can open: not asked again for a while
		}
		return false, &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no conversation key we can open")}
	}
	if looked {
		return true, nil
	}
	return false, &notSent{reason: "not_sent", err: errors.New("x did not give this chat's data")}
}

// holdsKey: a key of conv is held.
func (x *xChat) holdsKey(ctx context.Context, conv string) bool {
	k, err := x.c.store.GetLatestConversationKey(ctx, conv)
	return err == nil && k != nil && len(k.Key) > 0
}

// lookSince: X's conversation data of thread was handed over (onConvData) at or after t.
func (x *xChat) lookSince(thread string, t time.Time) bool {
	x.mu.Lock()
	at, ok := x.looks[thread]
	x.mu.Unlock()
	return ok && !at.Before(t)
}

// awaitLook waits, xChatPace.lookWait at most, for the conversation data of a refresh that
// began at since.
func (x *xChat) awaitLook(ctx context.Context, thread string, since time.Time) bool {
	t := time.NewTimer(xChatPace.lookWait)
	defer t.Stop()
	for {
		x.mu.Lock()
		at, ok := x.looks[thread]
		wake := x.lookWake
		x.mu.Unlock()
		if ok && !at.Before(since) {
			return true
		}
		select {
		case <-wake:
		case <-t.C:
			return false
		case <-ctx.Done():
			return false
		}
	}
}

// pending: this DM is still a message request. X Chat's own word when it gave one (an inbox
// item's events, a live message); else what legacy's inbox says of the same chat.
func (x *xChat) pending(thread string) bool {
	if trusted, said := x.trust(thread); said {
		return !trusted
	}
	x.c.mu.Lock()
	info := x.c.convs[thread]
	x.c.mu.Unlock()
	return info != nil && !info.Trusted
}

// accept accepts the message request this reply goes into: one POST (the library's
// AcceptMessageRequest, which first fetches the conversation token when it holds none), after
// the safeguards let the send through and before anything of the message is uploaded or sent,
// then a short pause. A failed accept sends nothing.
func (x *xChat) accept(ctx, lctx context.Context, thread, conv string) error {
	other := xOtherParty(thread, x.c.accountID)
	evt, err := xBounded(lctx, func(c context.Context) (*payload.MessageEvent, error) {
		return x.lib.AcceptMessageRequest(c, conv, other)
	})
	if err == nil && evt != nil && evt.Detail != nil && evt.Detail.MessageFailureEvent != nil {
		// X answered the accept with a failure event (reference HandleMatrixAcceptMessageRequest).
		err = twittermeow.XChatSendFailure{Type: payload.FailureType(ptr.Val(evt.Detail.MessageFailureEvent.FailureType))}
	}
	if err != nil {
		return x.acceptErr(ctx, err)
	}
	x.note(thread, false, ptr.Ptr(true))
	x.c.mu.Lock()
	if info := x.c.convs[thread]; info != nil && !info.Trusted {
		n := *info // copy on write: readers hold the old pointer
		n.Trusted = true
		x.c.convs[thread] = &n
	}
	x.c.mu.Unlock()
	x.c.log.Info().Msg("x message request accepted by the user's reply")
	t := time.NewTimer(jitter(xSendPace.acceptGap, 1.0/3))
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
		return &notSent{reason: "not_sent", err: errors.New("x send stopped after the accept")}
	}
	return nil
}

// xChatAcceptFailed is how the library words the error code of X's user_add_trust result
// (twittermeow/messaging.go AcceptMessageRequest, v0.2612.0). Check it at a library bump: a
// changed wording makes that answer a plain not_sent, nothing worse.
const xChatAcceptFailed = "accept message request failed: "

var xChatAcceptCodeRe = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]{0,47}$`)

// acceptErr maps a failed accept, as the legacy side maps its own (legAcceptFailed). Nothing of
// the message left, so it is never "unconfirmed": X's no is a refusal (counted), no answer or X
// busy is not sent.
func (x *xChat) acceptErr(ctx context.Context, err error) error {
	var sf twittermeow.XChatSendFailure
	if errors.As(err, &sf) {
		return x.sendErr(ctx, err) // always a refusal there
	}
	if ctx.Err() != nil {
		return &notSent{reason: "not_sent", err: errors.New("x chat accept timed out")}
	}
	detail := xErrDetail(err)
	var ge response.XChatGraphQLError
	said := errors.As(err, &ge) // X's answer named an error
	if name, ok := strings.CutPrefix(err.Error(), xChatAcceptFailed); ok {
		said = true
		if xChatAcceptCodeRe.MatchString(name) {
			detail = "x_accept_" + name // X's own code name; anything else of its answer stays out
		}
	}
	derr := errors.New("x chat accept: " + detail)
	kind, _, until := xClassify(err, time.Now())
	code, status := xCode(err), xHTTPStatus(err)
	switch {
	case kind == xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case kind == xErrToken:
		x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return &notSent{reason: "not_connected", err: errors.New("x session ended")}
	case kind == xErrLocked, kind == xErrSuspended, kind == xErrNotActive, code == 64:
		x.status(xRestricted(err))
		if x.c.sg != nil {
			x.c.sg.RecordRefusal()
		}
		return &providerRefusal{reason: "x_restricted", err: derr}
	case code == 130, code == 131, status >= 500, status >= 300 && status < 400:
		return &notSent{reason: "not_sent", err: derr} // X busy
	case !said && code == 0 && status == 0:
		// No answer. Whether the accept landed is not known; the message did not go.
		return &notSent{reason: "not_sent", err: derr}
	}
	// X said no to the accept: the chat can't be replied to from here.
	if x.c.sg != nil {
		x.c.sg.RecordRefusal()
	}
	return &providerRefusal{reason: "x_cannot_message", err: derr}
}

// errXChatRefreshHeld: no key refresh now, one failed (or brought nothing) within refreshFail.
var errXChatRefreshHeld = errors.New("x chat key refresh held after a failed one")

// xChatRefresh is one key refresh in flight: when its call began, and done, closed at its end.
type xChatRefresh struct {
	began time.Time
	done  chan struct{}
}

// refreshKeys asks X for a conversation's keys (the library's RefreshConversationKeys: one
// conversation-data call, the keys it carries stored through the key manager, the data handed
// to onConvData). One refresh in flight per conversation: a second caller waits for it (bounded
// by its ctx) and makes no call of its own. None within xChatPace.refreshFail of one that failed
// or brought no key. began is when the refresh this caller got started.
func (x *xChat) refreshKeys(ctx context.Context, conv string) (began time.Time, err error) {
	x.mu.Lock()
	if last, held := x.refreshFail[conv]; held && time.Since(last) < xChatPace.refreshFail {
		x.mu.Unlock()
		return time.Time{}, errXChatRefreshHeld
	}
	if r, busy := x.refreshing[conv]; busy {
		x.mu.Unlock()
		select {
		case <-r.done:
			return r.began, nil // the caller looks at the store again
		case <-ctx.Done():
			return r.began, ctx.Err()
		}
	}
	r := &xChatRefresh{began: time.Now(), done: make(chan struct{})}
	x.refreshing[conv] = r
	x.mu.Unlock()
	_, err = xChatCall(ctx, func(c context.Context) (struct{}, error) {
		return struct{}{}, x.lib.RefreshConversationKeys(c, conv)
	})
	x.mu.Lock()
	delete(x.refreshing, conv)
	if err != nil {
		x.refreshFail[conv] = time.Now()
		delete(x.refreshOK, conv)
	} else {
		delete(x.refreshFail, conv)
		x.refreshOK[conv] = time.Now()
	}
	x.mu.Unlock()
	close(r.done)
	return r.began, err
}

// refreshAnswered: X answered the last key refresh of conv, and it ended at or after since (a
// waiter's refresh can have failed though the waiter got no error).
func (x *xChat) refreshAnswered(conv string, since time.Time) bool {
	x.mu.Lock()
	defer x.mu.Unlock()
	at, ok := x.refreshOK[conv]
	return ok && !at.Before(since)
}

// holdRefresh: no key refresh of conv for xChatPace.refreshFail.
func (x *xChat) holdRefresh(conv string) {
	x.mu.Lock()
	x.refreshFail[conv] = time.Now()
	x.mu.Unlock()
}

// uploadPlain uploads one attachment for an unencrypted chat the way a legacy DM's goes up
// (legUpload: X's media upload, nothing encrypted) and names it in the message by the media key
// X gave, as the reference does (connector/handlematrix.go, the branch without a key).
func (x *xChat) uploadPlain(ctx context.Context, mime string, cat payload.MediaCategory, kind string, a *MediaBlob) (*payload.MessageAttachment, *Attachment, error) {
	if x.c.leg == nil {
		return nil, nil, &notSent{reason: "upload_failed", err: errors.New("x upload is not running")}
	}
	res, err := x.c.legUpload(ctx, mime, cat, a.Data)
	if err != nil {
		return nil, nil, err
	}
	if res.MediaKey == "" {
		return nil, nil, &notSent{reason: "upload_failed", err: errors.New("x upload: no media key")}
	}
	name := xMediaCleanName(a.Name)
	out := &Attachment{Kind: kind, Mime: mime, Name: name, Size: int64(len(a.Data))}
	if name == "" {
		name = "file"
	}
	size := out.Size
	if res.Size > 0 {
		size = int64(res.Size) // what X holds after its own processing
	}
	mt := payload.MediaTypeImage // a gif too, as the reference sends it
	if kind == "video" {
		mt = payload.MediaTypeVideo
	}
	media := &payload.MediaAttachment{
		MediaHashKey:  ptr.Ptr(res.MediaKey),
		Type:          ptr.Ptr(int32(mt)),
		FilesizeBytes: ptr.Ptr(size),
		Filename:      ptr.Ptr(name),
		AttachmentId:  ptr.Ptr(res.MediaIDString),
	}
	w, h := res.Image.W, res.Image.H
	if kind != "video" {
		if cfg, _, derr := image.DecodeConfig(bytes.NewReader(a.Data)); derr == nil && cfg.Width > 0 && cfg.Height > 0 {
			w, h = cfg.Width, cfg.Height
		}
	}
	if w > 0 && h > 0 {
		media.Dimensions = &payload.MediaDimensions{Width: ptr.Ptr(int64(w)), Height: ptr.Ptr(int64(h))}
		out.Width, out.Height = w, h
	}
	return &payload.MessageAttachment{Media: media}, out, nil
}

// upload encrypts and uploads one file with the conversation key (the library's
// UploadXChatMedia), and gives the attachment for the message and the one for the result.
func (x *xChat) upload(ctx context.Context, conv, msgID string, a *MediaBlob) (*payload.MessageAttachment, *Attachment, error) {
	mime := blobMime(a)
	name := xMediaCleanName(a.Name)
	mt, kind := xChatMediaType(mime)
	if name == "" {
		name = "file"
	}
	res, err := xBounded(ctx, func(c context.Context) (*twittermeow.XChatMediaUploadResult, error) {
		return x.lib.UploadXChatMedia(c, conv, msgID, a.Data, 0)
	})
	if err != nil {
		return nil, nil, x.uploadErr(ctx, err)
	}
	if res == nil || res.MediaHashKey == "" {
		return nil, nil, &notSent{reason: "upload_failed", err: errors.New("x chat upload gave no media key")}
	}
	size := int64(len(a.Data))
	media := &payload.MediaAttachment{
		MediaHashKey:  ptr.Ptr(res.MediaHashKey),
		Type:          ptr.Ptr(int32(mt)),
		FilesizeBytes: ptr.Ptr(size),
		Filename:      ptr.Ptr(name),
	}
	out := &Attachment{Kind: kind, Mime: mime, Name: name, Size: size}
	if mt == payload.MediaTypeImage || mt == payload.MediaTypeGif {
		if cfg, _, derr := image.DecodeConfig(bytes.NewReader(a.Data)); derr == nil && cfg.Width > 0 && cfg.Height > 0 {
			media.Dimensions = &payload.MediaDimensions{Width: ptr.Ptr(int64(cfg.Width)), Height: ptr.Ptr(int64(cfg.Height))}
			out.Width, out.Height = cfg.Width, cfg.Height
		}
	}
	if ref, rerr := xMediaBuildRef(xMediaRef{Kind: xMediaXChat, ConversationID: conv, MediaHashKey: res.MediaHashKey,
		KeyVersion: res.KeyVersion, Mime: mime, Name: name}); rerr == nil {
		out.MediaRef = ref
	}
	return &payload.MessageAttachment{Media: media}, out, nil
}

// xChatMediaType: the X Chat media type of a file and our attachment kind. Audio goes as a
// file: the reference sends audio as a voice note only when Matrix marks it as one
// (connector/handlematrix.go), and send_message has no such mark.
func xChatMediaType(mime string) (payload.MediaType, string) {
	m := strings.ToLower(mime)
	switch {
	case m == "image/gif":
		return payload.MediaTypeGif, "gif"
	case strings.HasPrefix(m, "image/"):
		return payload.MediaTypeImage, "image"
	case strings.HasPrefix(m, "video/"):
		return payload.MediaTypeVideo, "video"
	}
	return payload.MediaTypeFile, "document"
}

// uploadErr: nothing was sent yet, so every upload failure is notSent or a refusal.
func (x *xChat) uploadErr(ctx context.Context, err error) error {
	if errors.Is(err, twittermeow.ErrXChatMediaSizeUnsupported) {
		return &providerRefusal{reason: "x_media_rejected", err: errors.New("x refused this file's size")}
	}
	if errors.Is(err, crypto.ErrKeyNotFound) {
		return &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no conversation key we can open")}
	}
	if ctx.Err() != nil {
		return &notSent{reason: "upload_failed", err: errors.New("x chat upload timed out")}
	}
	switch kind, _, until := xClassify(err, time.Now()); kind {
	case xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case xErrToken:
		x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return &notSent{reason: "not_connected", err: errors.New("x session ended")}
	case xErrLocked, xErrSuspended, xErrNotActive:
		x.status(xRestricted(err))
		return &providerRefusal{reason: "x_restricted", err: errors.New(xErrDetail(err))}
	}
	return &notSent{reason: "upload_failed", err: errors.New(xErrDetail(err))}
}

// deleteForMe deletes one message from the user's own copy of an X Chat conversation, signed with
// the user's key as X's app signs it. Never for everyone: DeleteForAll stays false (x_never_test.go
// holds the call to its line). check = take the action from the budget here.
func (x *xChat) deleteForMe(ctx context.Context, thread, id string, check bool) error {
	if x.keyless() {
		return &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("encrypted conversation and no X Chat keys")}
	}
	if x.lib == nil || x.c.stopping.Load() {
		return &notSent{reason: "not_connected", err: errors.New("x chat is not running")}
	}
	// The library signs with the user's own key, which it reads through the key manager.
	if x.lib.GetKeyManager() == nil {
		return &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no key manager")}
	}
	if check && x.c.sg != nil {
		if err := x.c.sg.CheckAction(); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, xSendPace.deleteBudget)
	defer cancel()
	conv := xchatConvID(thread)
	_, err := xBounded(x.c.libLog.WithContext(ctx), func(c context.Context) (struct{}, error) {
		return struct{}{}, x.lib.DeleteXChatMessage(c, twittermeow.DeleteXChatMessageOpts{ConversationID: conv, SequenceIDs: []string{id}, DeleteForAll: false})
	})
	if err == nil {
		return nil
	}
	if ctx.Err() != nil {
		return errors.New("x chat delete timed out")
	}
	switch kind, _, until := xClassify(err, time.Now()); kind {
	case xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case xErrToken:
		x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return &notSent{reason: "not_connected", err: errors.New("x session ended")}
	case xErrLocked, xErrSuspended, xErrNotActive:
		x.status(xRestricted(err))
		if x.c.sg != nil {
			x.c.sg.RecordRefusal()
		}
		return &providerRefusal{reason: "x_restricted", err: errors.New(xErrDetail(err))}
	}
	if s := xHTTPStatus(err); s >= 400 && s < 500 && s != 408 {
		// Not counted as a refusal, as on legacy (legDeleteFailed).
		return &providerRefusal{reason: "x_refused", err: errors.New("x chat delete: " + xErrDetail(err))}
	}
	// No answer, X busy, or X's own error in the answer: the parent asks again later.
	return errors.New("x chat delete: " + xErrDetail(err))
}

// sendErr maps a failed send. A failure X answered with (a refusal, a rate limit, a dead
// session) is known not sent; a timeout or a broken answer may have gone out (plain error:
// the parent records it unknown).
func (x *xChat) sendErr(ctx context.Context, err error) error {
	if errors.Is(err, crypto.ErrKeyNotFound) {
		// Raised while building, before anything left (crypto/message.go Build).
		return &notSent{reason: "x_encrypted_needs_passcode", err: errors.New("no conversation key we can open")}
	}
	var sf twittermeow.XChatSendFailure
	if errors.As(err, &sf) {
		reason := "x_refused"
		count := true
		switch sf.Type {
		case payload.FailureTypeContentsTooLarge:
			reason, count = "x_too_long", false
		case payload.FailureTypeTooManyMessages, payload.FailureTypeRateLimitUpsell:
			reason = "x_rate_limited"
		case payload.FailureTypeRecipientNotMessageable, payload.FailureTypeRecipientHasNotTrustedConversation,
			payload.FailureTypeSenderNotGroupMember:
			reason = "x_cannot_message"
		case payload.FailureTypeNonLatestCkeyVersion, payload.FailureTypeRecipientKeyHasChanged:
			// The library already refreshed and resent once; a second stale answer means the
			// key we hold is not the one X wants: the user's passcode brings the new one.
			reason, count = "x_encrypted_needs_passcode", false
		}
		if count && x.c.sg != nil {
			x.c.sg.RecordRefusal()
		}
		return &providerRefusal{reason: reason, err: errors.New(xErrDetail(err))}
	}
	if ctx.Err() != nil {
		return errors.New("x chat send timed out")
	}
	switch kind, _, until := xClassify(err, time.Now()); kind {
	case xErrRateLimited:
		return &limitError{kind: ErrProviderRateLimited, retryAfter: max(time.Until(until), time.Second)}
	case xErrToken:
		x.status(&AccountStatus{State: StateNeedsUser, Reason: "token_invalidated"})
		return &notSent{reason: "not_connected", err: errors.New("x session ended")}
	case xErrLocked, xErrSuspended, xErrNotActive:
		x.status(xRestricted(err))
		if x.c.sg != nil {
			x.c.sg.RecordRefusal()
		}
		return &providerRefusal{reason: "x_restricted", err: errors.New(xErrDetail(err))}
	}
	return errors.New(xErrDetail(err))
}
