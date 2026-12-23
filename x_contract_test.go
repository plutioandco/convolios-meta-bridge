package main

// Wire samples for the server team: every X request, answer and event as it crosses the
// pipe, produced by the real code paths (dispatch, Bridge, xConn, X Chat's onEvent) and
// wrapped the way rpc.go writes them. X_CONTRACT_WRITE=1 writes
// testdata/x_contract_samples.json; otherwise the samples must match that file exactly.
// Every id, name, link, cookie and key here is invented.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/juiceboxgo"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/payload"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

const xkFile = "testdata/x_contract_samples.json"

// xkRec records notifications as rpc.go writes them. Safeguard saves (sync_progress with
// state.sg) come from a goroutine, so they are kept apart from the ordered stream.
type xkRec struct {
	mu    sync.Mutex
	notes []rpcNotification
	sg    []rpcNotification
}

func (r *xkRec) note(method string, params any) {
	n := rpcNotification{JSONRPC: "2.0", Method: method, Params: params}
	r.mu.Lock()
	defer r.mu.Unlock()
	if xkIsSG(params) {
		r.sg = append(r.sg, n)
		return
	}
	r.notes = append(r.notes, n)
}

func (r *xkRec) reset() {
	r.mu.Lock()
	r.notes = nil
	r.mu.Unlock()
}

func (r *xkRec) snapshot() []rpcNotification {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]rpcNotification{}, r.notes...)
}

func (r *xkRec) sgs() []rpcNotification {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]rpcNotification{}, r.sg...)
}

// find: the first recorded notification whose JSON holds s.
func (r *xkRec) find(s string) (rpcNotification, bool) {
	for _, n := range r.snapshot() {
		if raw, _ := json.Marshal(n); bytes.Contains(raw, []byte(s)) {
			return n, true
		}
	}
	return rpcNotification{}, false
}

func xkIsSG(params any) bool {
	m, _ := params.(map[string]any)
	if fmt.Sprint(m["type"]) != EvSyncProgress {
		return false
	}
	p, _ := m["payload"].(map[string]any)
	st, _ := p["state"].(map[string]any)
	_, ok := st["sg"]
	return ok
}

// xkListen records b's notifications from now on; live pins the session start so live
// events are not history and the samples do not depend on the clock.
func xkListen(b *Bridge, live bool) *xkRec {
	rec := &xkRec{}
	b.SetNotifier(rec.note)
	if live {
		b.mu.Lock()
		b.startedAt = time.UnixMilli(1766000000000)
		b.mu.Unlock()
	}
	return rec
}

// xkParams: params as the server would send them (empty fields left out).
func xkParams(t *testing.T, p any) json.RawMessage {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	for k, v := range m {
		switch x := v.(type) {
		case nil:
			delete(m, k)
		case string:
			if x == "" || x == "0001-01-01T00:00:00Z" {
				delete(m, k)
			}
		case float64:
			if x == 0 {
				delete(m, k)
			}
		case map[string]any:
			if len(x) == 0 {
				delete(m, k)
			}
		case []any:
			if len(x) == 0 {
				delete(m, k)
			}
		}
	}
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// xkRPC sends one request through the server's dispatch and returns it with the answer
// and the events it raised, as they cross the pipe.
func xkRPC(t *testing.T, b *Bridge, rec *xkRec, method string, params any) map[string]any {
	t.Helper()
	raw := xkParams(t, params)
	if rec != nil {
		rec.reset()
	}
	res, rerr := NewServer(b).dispatch(context.Background(), method, raw)
	resp := rpcResponse{JSONRPC: "2.0", ID: 1}
	if rerr != nil {
		resp.Error = rerr
	} else {
		resp.Result = res
	}
	one := uint64(1)
	out := map[string]any{"request": rpcRequest{JSONRPC: "2.0", ID: &one, Method: method, Params: raw}, "response": resp}
	if rec != nil {
		out["events"] = rec.snapshot()
	}
	return out
}

// xkWant checks a sample came out of the path it is named after: "" any, "ok" no error,
// "error N" that code, else the result's status (and xchat) starts with want.
func xkWant(t *testing.T, name string, out map[string]any, want string) {
	t.Helper()
	resp := out["response"].(rpcResponse)
	got := "ok"
	if resp.Error != nil {
		got = fmt.Sprintf("error %d %s", resp.Error.Code, resp.Error.Message)
	} else if want != "ok" {
		raw, _ := json.Marshal(resp.Result)
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		got = fmt.Sprint(m["status"])
		if x, ok := m["xchat"]; ok {
			got += " " + fmt.Sprint(x)
		}
	}
	if want != "" && !strings.HasPrefix(got, want) {
		t.Errorf("%s: want %q, got %q", name, want, got)
	}
}

var (
	xkRetryIn = regexp.MustCompile(`\(retry in [^)]*\)`)
	xkUUID    = regexp.MustCompile(`[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}`)
	xkStamp   = regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T`)
)

// xkNorm: the JSON value with clock-dependent and random parts replaced by fixed markers,
// and every timestamp in UTC (the library parses X's times as local time).
func xkNorm(t *testing.T, v any) any {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var out any
	if err := dec.Decode(&out); err != nil {
		t.Fatal(err)
	}
	return xkWalk(out, false)
}

func xkWalk(v any, inSG bool) any {
	switch x := v.(type) {
	case map[string]any:
		for k, e := range x {
			switch k {
			case "until", "new_chats_blocked_until":
				if e != nil {
					x[k] = "<time>"
				}
				continue
			case "retry_after_ms":
				x[k] = "<ms>"
				continue
			case "secret_key", "signing_key":
				if s, _ := e.(string); s != "" {
					x[k] = "<invented-key>"
				}
				continue
			}
			x[k] = xkWalk(e, inSG || k == "sg")
		}
		return x
	case []any:
		for i := range x {
			x[i] = xkWalk(x[i], inSG)
		}
		return x
	case json.Number:
		if inSG && x.String() != "0" {
			return "<ms>"
		}
		return x
	case string:
		s := xkRetryIn.ReplaceAllString(x, "(retry in <d>)")
		s = xkUUID.ReplaceAllString(s, "<uuid>")
		if xkStamp.MatchString(s) {
			if tm, err := time.Parse(time.RFC3339Nano, s); err == nil {
				s = tm.UTC().Format(time.RFC3339Nano)
			}
		}
		return s
	}
	return v
}

func xkJSON(v any, indent bool) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if indent {
		enc.SetIndent("", "  ")
	}
	_ = enc.Encode(v)
	return buf.Bytes()
}

func xkMsg(id, conv, sender, ms, text string) *types.Message {
	return &types.Message{ID: id, Time: ms, ConversationID: conv,
		MessageData: types.MessageData{ID: id, Time: ms, SenderID: sender, Text: text}}
}

// xkXChatMsg: a message as X Chat gives it (ID = SequenceID).
func xkXChatMsg(id, conv, sender, text string) *types.Message {
	m := xkMsg(id, conv, sender, xtSentMs, text)
	m.SequenceID = id
	m.RequestID = "0b7c4a62-5f0e-4d4e-9a57-1f2d3c4b5a69"
	return m
}

func xkEntry(t *testing.T, m *types.Message) types.RawTwitterEvent {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"message": m})
	if err != nil {
		t.Fatal(err)
	}
	return types.RawTwitterEvent(raw)
}

func xkStopOnCleanup(t *testing.T, b *Bridge) {
	t.Cleanup(func() {
		if c, err := b.current(xtSelf); err == nil {
			if xc, ok := c.(*xConn); ok {
				xc.Stop()
			}
		}
	})
}

func TestXContractSamples(t *testing.T) {
	samples := map[string]any{}
	add := func(t *testing.T, name string, v any) {
		t.Helper()
		if _, dup := samples[name]; dup {
			t.Fatalf("sample %q twice", name)
		}
		samples[name] = xkNorm(t, v)
	}
	events := func(rec *xkRec) map[string]any { return map[string]any{"events": rec.snapshot()} }
	ver := xtKeys().SigningKeyVersion

	// ─── login ──────────────────────────────────────────────────────────────
	logins := []struct {
		name     string
		entries  bool
		checkErr error
		loadErr  error
		keys     *xKeys
		want     string
	}{
		{name: "login.success.xchat_ready", entries: true, keys: xtKeys(), want: "success ready"},
		{name: "login.success.xchat_not_set_up", want: "success not_set_up"},
		{name: "login.success.xchat_locked", entries: true, checkErr: juiceboxgo.ErrInvalidPin(0), want: "success locked"},
		{name: "login.pin_required", entries: true, want: "pin_required"},
		{name: "login.token_invalidated", loadErr: xtTwitterErrs(401, 32), want: "token_invalidated"},
		{name: "login.restricted.x_locked", loadErr: xtTwitterErrs(403, 326), want: "restricted"},
		{name: "login.restricted.x_suspended", loadErr: xtTwitterErrs(403, 63), want: "restricted"},
		{name: "login.rate_limited", loadErr: xtTwitterErrs(429, 88), want: "rate_limited"},
		{name: "login.error.key_service_down", entries: true, checkErr: juiceboxgo.ErrTransient, want: "error -32000"},
	}
	for _, tc := range logins {
		t.Run(tc.name, func(t *testing.T) {
			var entries []map[string]any
			if tc.entries {
				entries = append(entries, xtPublished(t, ver, true))
			}
			xtSeams(t, &xtAPI{prof: xtProf(), loadErr: tc.loadErr, pk: xtPK(t, xtSelf, entries...)}, &xtJB{checkErr: tc.checkErr})
			b := NewBridge(t.TempDir())
			xkStopOnCleanup(t, b)
			rec := xkListen(b, false)
			out := xkRPC(t, b, rec, "login", loginParams{Channel: "x", Cookies: xtCookies(), Keys: tc.keys})
			xkWant(t, tc.name, out, tc.want)
			add(t, tc.name, out)
		})
	}

	// ─── x_passcode ─────────────────────────────────────────────────────────
	passcodes := []struct {
		name  string
		setup func(t *testing.T, jb *xtJB)
		p     xPasscodeParams
		busy  bool
		want  string
	}{
		{name: "x_passcode.success", setup: func(t *testing.T, jb *xtJB) { jb.secret = xtRawSecret(t) }, p: xPasscodeParams{Pin: xtPin("2468")}, want: "success"},
		{name: "x_passcode.wrong_pin", setup: func(_ *testing.T, jb *xtJB) { jb.recErr = juiceboxgo.ErrInvalidPin(3) }, p: xPasscodeParams{Pin: xtPin("1357")}, want: "wrong_pin"},
		{name: "x_passcode.wrong_pin.no_count", setup: func(_ *testing.T, jb *xtJB) {
			jb.recErr = &juiceboxgo.RecoverError{Reason: errors.New("invented")}
		}, p: xPasscodeParams{Pin: xtPin("1357")}, want: "wrong_pin"},
		{name: "x_passcode.locked", setup: func(_ *testing.T, jb *xtJB) { jb.recErr = juiceboxgo.ErrInvalidPin(0) }, p: xPasscodeParams{Pin: xtPin("1357")}, want: "ok"},
		{name: "x_passcode.not_set_up", setup: func(_ *testing.T, jb *xtJB) { jb.recErr = juiceboxgo.ErrNotRegistered }, p: xPasscodeParams{Pin: xtPin("1357")}, want: "ok"},
		{name: "x_passcode.skipped", p: xPasscodeParams{Skip: true}, want: "ok"},
		{name: "x_passcode.error.xchat_unreachable", setup: func(_ *testing.T, jb *xtJB) { jb.recErr = juiceboxgo.ErrTransient }, p: xPasscodeParams{Pin: xtPin("1357")}, want: "error -32000"},
		{name: "x_passcode.error.xchat_keys_unusable", setup: func(_ *testing.T, jb *xtJB) { jb.secret = make([]byte, 32) }, p: xPasscodeParams{Pin: xtPin("1357")}, want: "error -32000"},
		{name: "x_passcode.error.busy", p: xPasscodeParams{Pin: xtPin("1357")}, busy: true, want: "error -32000"},
		{name: "x_passcode.error.invalid_pin", p: xPasscodeParams{Pin: xtPin("12345")}, want: "error -32602"},
	}
	for _, tc := range passcodes {
		t.Run(tc.name, func(t *testing.T) {
			b, _, jb := xtPending(t)
			xkStopOnCleanup(t, b)
			if tc.setup != nil {
				tc.setup(t, jb)
			}
			rec := xkListen(b, false)
			p := tc.p
			p.AccountID = xtSelf
			if tc.busy {
				b.xPassMu.Lock()
			}
			out := xkRPC(t, b, rec, "x_passcode", p)
			if tc.busy {
				b.xPassMu.Unlock()
			}
			xkWant(t, tc.name, out, tc.want)
			add(t, tc.name, out)
			if tc.name != "x_passcode.success" {
				return
			}
			out = xkRPC(t, b, rec, "x_passcode", xPasscodeParams{AccountID: xtSelf, Pin: xtPin("2468")})
			xkWant(t, "x_passcode.error.no_login_waiting", out, "error -32602")
			add(t, "x_passcode.error.no_login_waiting", out)
			out = xkRPC(t, b, rec, "export_store", map[string]any{"account_id": xtSelf})
			xkWant(t, "export_store.after_passcode", out, "ok")
			xkStoreBytes(out)
			add(t, "export_store.after_passcode", out)
		})
	}

	// ─── resume ─────────────────────────────────────────────────────────────
	now := time.Now()
	resumes := []struct {
		name    string
		sess    *twittermeow.CachedSession
		loadErr error
		want    string
	}{
		{name: "resume.resumed.fresh", sess: &twittermeow.CachedSession{InitializedAt: now.Add(-time.Hour), LastSaved: now.Add(-time.Hour),
			CacheVersion: twittermeow.CurrentCacheVersion}, want: "resumed"},
		{name: "resume.resumed.full", sess: &twittermeow.CachedSession{InitializedAt: now.Add(-72 * time.Hour), LastSaved: now.Add(-30 * time.Hour),
			CacheVersion: twittermeow.CurrentCacheVersion}, want: "resumed"},
		{name: "resume.token_invalidated", loadErr: xtTwitterErrs(401, 32), want: "token_invalidated"},
		{name: "resume.rate_limited", loadErr: xtTwitterErrs(429, 88), want: "rate_limited"},
		{name: "resume.resumed.restricted", loadErr: xtTwitterErrs(403, 326), want: "resumed"},
	}
	for _, tc := range resumes {
		t.Run(tc.name, func(t *testing.T) {
			xtSeams(t, &xtAPI{prof: xtProf(), loadErr: tc.loadErr}, &xtJB{})
			b := NewBridge(t.TempDir())
			xkStopOnCleanup(t, b)
			state := map[string]any{}
			if tc.sess != nil {
				state["db"] = xtWriteStore(t, b.dataDir, tc.sess)
			}
			rec := xkListen(b, false)
			out := xkRPC(t, b, rec, "resume", resumeParams{Channel: "x", AccountID: xtSelf, Cookies: xtCookies(), State: state, Keys: xtKeys()})
			xkWant(t, tc.name, out, tc.want)
			add(t, tc.name, out)
		})
	}

	// ─── begin_events ───────────────────────────────────────────────────────
	t.Run("begin_events.restricted", func(t *testing.T) {
		b, _, _, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{noSession: true, loadErr: xtTwitterErrs(403, 326)})
		xPace.restrictedWait = time.Hour // xtFastPace puts it back
		rec := xkListen(b, false)
		out := xkRPC(t, b, rec, "begin_events", beginEventsParams{AccountID: xtSelf, Backfilled: true})
		xkWant(t, "begin_events.restricted", out, "ok")
		add(t, "begin_events.restricted", out)
		out = xkRPC(t, b, rec, "begin_events", beginEventsParams{AccountID: xtSelf, Backfilled: true})
		xkWant(t, "begin_events.already_running", out, "already_running")
		add(t, "begin_events.already_running", out)
	})
	t.Run("begin_events.first_import", func(t *testing.T) {
		b, _, _, _ := xtLegacyConn(t, xtImportLeg(t), xtLegOpts{})
		rec := xkListen(b, false)
		out := xkRPC(t, b, rec, "begin_events", beginEventsParams{AccountID: xtSelf})
		xkWant(t, "begin_events.first_import", out, "ok")
		xtWait(t, "import complete", func() bool { _, ok := rec.find(`"backfill":"complete"`); return ok })
		time.Sleep(100 * time.Millisecond) // anything after the end of the import shows too
		out["events"] = rec.snapshot()
		add(t, "begin_events.first_import", out)
		n, _ := rec.find(`"backfill":"complete"`)
		add(t, "event.sync_progress.backfill_complete", n)
		if n, ok := rec.find(`"type":"contact"`); ok {
			add(t, "event.contact", n)
		} else {
			t.Error("no contact in the first import")
		}
		if n, ok := rec.find(`"type":"chat_state"`); ok {
			add(t, "event.group_name.inbox", n)
		} else {
			t.Error("no group name in the first import")
		}
	})

	// ─── legacy events ──────────────────────────────────────────────────────
	t.Run("legacy events", func(t *testing.T) {
		b, c, _ := xtSendConn(t, &xtLeg{}, xtLegOpts{})
		rec := xkListen(b, true)
		feed := func(name string, evt types.TwitterEvent, dedupe bool) {
			rec.reset()
			c.feed(evt, false, dedupe)
			add(t, name, events(rec))
		}
		feed("event.message.legacy", xkMsg(xtID(300), xtOneToOne, xtOther, xtSentMs, "Invented hello"), true)
		feed("event.message.legacy_outbound", xkMsg(xtID(307), xtOneToOne, xtSelf, xtSentMs, "Invented reply"), true)
		edited := xkMsg(xtID(301), xtOneToOne, xtOther, xtSentMs, "Invented edited")
		edited.MessageData.EditCount = 1
		feed("event.message_edit.legacy", edited, true)
		withReaction := xkMsg(xtID(302), xtOneToOne, xtOther, xtSentMs, "Invented liked")
		withReaction.MessageReactions = []types.MessageReaction{{ID: xtID(320), Time: xtSentMs, ConversationID: xtOneToOne,
			MessageID: xtID(302), ReactionKey: "funny", SenderID: xtSelf}}
		feed("event.message.legacy_with_reaction", withReaction, true)
		feed("event.reaction_added.legacy", &types.MessageReactionCreate{ID: xtID(303), Time: xtSentMs, ConversationID: xtOneToOne,
			MessageID: xtID(300), ReactionKey: "funny", SenderID: xtOther}, true)
		feed("event.reaction_removed.legacy", &types.MessageReactionDelete{ID: xtID(304), Time: xtSentMs, ConversationID: xtOneToOne,
			MessageID: xtID(300), ReactionKey: "funny", SenderID: xtOther}, true)
		feed("event.message_deleted.legacy", &types.MessageDelete{ID: xtID(305), Time: xtSentMs, ConversationID: xtOneToOne,
			Messages: []types.MessagesDeleted{{MessageID: xtID(300)}}}, true)
		feed("event.group_name.legacy", &types.ConversationNameUpdate{ID: xtID(306), Time: xtSentMs, ConversationID: xtGroup,
			ConversationName: "Invented Renamed", ByUserID: xtOther}, false)
		feed("event.message.legacy_group", xkMsg(xtID(308), xtGroup, xtOther, xtSentMs, "Invented group hello"), true)
	})
	t.Run("legacy undecryptable keyless", func(t *testing.T) {
		b, c, _, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{keyless: true})
		rec := xkListen(b, true)
		m := xkMsg(xtID(309), xtOneToOne, xtOther, xtSentMs, "")
		m.MessageData.Notice = &types.MessageNotice{Type: types.MessageNoticeUndecryptable}
		c.feed(m, false, true)
		add(t, "event.account_status.needs_user.xchat_passcode_needed.legacy_undecryptable", events(rec))
	})

	// ─── account_status from polling ────────────────────────────────────────
	polls := []struct {
		name    string
		err     error
		keyless bool
		initial bool
	}{
		{name: "connected"},
		{name: "needs_user.token_invalidated", err: xtTwitterErrs(401, 32)},
		{name: "needs_user.xchat_passcode_needed", err: xtTwitterErrs(403, 141), keyless: true},
		{name: "waiting.rate_limited", err: xtTwitterErrs(429, 88)},
		{name: "waiting.disconnected", err: errXtNoNetwork},
		{name: "waiting.cursor_reset", err: xtTwitterErrs(400, 130), initial: true},
		{name: "restricted.x_locked", err: xtTwitterErrs(403, 326)},
		{name: "restricted.x_suspended", err: xtTwitterErrs(403, 63)},
	}
	for _, tc := range polls {
		t.Run("poll "+tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			if tc.initial {
				leg.initial = func(context.Context) (*response.InboxInitialStateResponse, error) {
					return &response.InboxInitialStateResponse{InboxInitialState: &response.TwitterInboxData{Cursor: "CUR-RESET"}}, nil
				}
			}
			b, c, _, _ := xtLegacyConn(t, leg, xtLegOpts{keyless: tc.keyless})
			rec := xkListen(b, true)
			c.onPoll(&types.PollingError{Error: tc.err, Gen: xGen}, nil)
			add(t, "event.account_status."+tc.name, events(rec))
		})
	}

	// ─── X Chat events ──────────────────────────────────────────────────────
	t.Run("x chat events", func(t *testing.T) {
		b, c, _ := xtSendConn(t, &xtLeg{}, xtLegOpts{})
		fx := xtiFake(c, nil, nil, true)
		xtiCaught(fx)
		rec := xkListen(b, true)
		one, group := xtOther+":"+xtSelf, "g"+xtGroup
		on := func(name string, evt types.TwitterEvent) {
			rec.reset()
			fx.onEvent(context.Background(), evt)
			add(t, name, events(rec))
		}
		on("event.message.xchat", xkXChatMsg(xtID(310), one, xtOther, "Invented secret hello"))
		photo := xkXChatMsg(xtID(311), one, xtOther, "")
		photo.ConversationKeyVersion = "1712345678901"
		photo.MessageData.Attachments = []*types.Attachment{{Photo: &types.AttachmentInfo{IDStr: "a1", MediaHashKey: "hashA",
			MediaURLHTTPS: "https://ton.x.com/i/ton/data/dm/1/2/a.png", OriginalInfo: types.OriginalInfo{Width: 640, Height: 480}, FilesizeBytes: 1234},
			XChatKind: "media", XChatKeyInfo: &crypto.AttachmentKeyInfo{SenderID: xtOther, MessageID: "0b7c4a62-5f0e-4d4e-9a57-1f2d3c4b5a69", AttachmentID: "a1"}}}
		photo.MessageData.Attachment = photo.MessageData.Attachments[0]
		on("event.message.xchat_photo", photo)
		on("event.message_edit.xchat", &types.MessageEdit{ID: xtID(312), SequenceID: xtID(312), ConversationID: one,
			MessageData: types.MessageData{ID: xtID(310), Time: xtSentMs, SenderID: xtOther, Text: "Invented secret fixed"}})
		on("event.reaction_added.xchat", &types.MessageReactionCreate{ID: xtID(313), Time: xtSentMs, ConversationID: one,
			MessageID: xtID(310), EmojiReaction: "👍", SenderID: xtOther})
		on("event.reaction_removed.xchat", &types.MessageReactionDelete{ID: xtID(314), Time: xtSentMs, ConversationID: one,
			MessageID: xtID(310), EmojiReaction: "👍", SenderID: xtOther})
		on("event.message_deleted.xchat", &types.MessageDelete{ID: xtID(315), Time: xtSentMs, ConversationID: one,
			Messages: []types.MessagesDeleted{{MessageID: xtID(310)}}})
		on("event.group_name.xchat", &types.ConversationNameUpdate{ID: xtID(316), Time: xtSentMs, ConversationID: group,
			ConversationName: "Invented Secret Group", ByUserID: xtOther})
		on("event.message.xchat_group", xkXChatMsg(xtID(317), group, xtOther, "Invented secret group hello"))
		on("event.unsupported.xchat", &types.XChatUnsupportedMessage{SequenceID: xtID(318), ConversationID: one, SenderID: xtOther,
			Time: xtSentMs, Version: 9})
		bad := xkXChatMsg(xtID(319), one, xtOther, "")
		bad.MessageData.Notice = &types.MessageNotice{Type: types.MessageNoticeUndecryptable, KeyVersion: "1712345678901"}
		// The card goes up only when X says our keys are no longer the account's newest (x.go keysMayBeStale).
		c.api.(*xtAPI).pk = xtPK(t, xtSelf, xtPublished(t, "1900000000000000000", true), xtPublished(t, xtKeys().SigningKeyVersion, true))
		rec.reset()
		fx.onEvent(context.Background(), bad)
		xtKeyIdle(t, c)
		add(t, "event.account_status.needs_user.xchat_passcode_needed.xchat_undecryptable", events(rec))
	})

	// ─── fetch_history ──────────────────────────────────────────────────────
	t.Run("fetch_history", func(t *testing.T) {
		in := xkMsg(xtID(95), xtOneToOne, xtOther, xtOldMs, "Invented plain hello")
		outb := xkMsg(xtID(94), xtOneToOne, xtSelf, xtOldMs, "Invented plain reply")
		edited := xkMsg(xtID(93), xtOneToOne, xtOther, xtOldMs, "Invented edited")
		edited.MessageData.EditCount = 1
		liked := xkMsg(xtID(92), xtOneToOne, xtOther, xtOldMs, "Invented liked")
		liked.MessageReactions = []types.MessageReaction{{ID: xtID(88), Time: xtOldMs, ConversationID: xtOneToOne,
			MessageID: xtID(92), ReactionKey: "funny", SenderID: xtSelf}}
		photo := xkMsg(xtID(91), xtOneToOne, xtOther, xtOldMs, "")
		photo.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{
			MediaURLHTTPS: "https://ton.twitter.com/1.1/ton/data/dm/1800000000000000091/1600/abc.jpg",
			OriginalInfo:  types.OriginalInfo{Width: 1200, Height: 800}, FilesizeBytes: 4321}}
		video := xkMsg(xtID(96), xtOneToOne, xtOther, xtOldMs, "")
		video.MessageData.Attachment = &types.Attachment{Video: &types.AttachmentInfo{Type: "video", VideoInfo: types.VideoInfo{DurationMillis: 10400,
			Variants: []types.Variant{
				{ContentType: "application/x-mpegURL", URL: "https://video.twimg.com/dm_video/1/pl/a.m3u8"},
				{Bitrate: 256000, ContentType: "video/mp4", URL: "https://video.twimg.com/dm_video/1/vid/320x240/low.mp4"},
				{Bitrate: 832000, ContentType: "video/mp4", URL: "https://video.twimg.com/dm_video/1/vid/640x480/high.mp4"}}}}}
		oneEntries := []types.RawTwitterEvent{xkEntry(t, video), xkEntry(t, in), xkEntry(t, outb), xkEntry(t, edited), xkEntry(t, liked), xkEntry(t, photo)}
		groupEntries := []types.RawTwitterEvent{xkEntry(t, xkMsg(xtID(97), xtGroup, xtOther, xtOldMs, "Invented group history"))}
		leg := &xtLeg{conv: func(_ context.Context, id string, _ *payload.DMRequestQuery) (*response.ConversationDMResponse, error) {
			if id == xtGroup {
				return xtPage(groupEntries...), nil
			}
			return &response.ConversationDMResponse{ConversationTimeline: &response.TwitterInboxData{
				Status: types.PaginationStatusHasMore, MinEntryID: xtID(90), Entries: oneEntries}}, nil
		}}
		b, _, _ := xtSendConn(t, leg, xtLegOpts{})
		rec := xkListen(b, true)
		out := xkRPC(t, b, rec, "fetch_history", historyParams{AccountID: xtSelf, ThreadID: xtThread, Cursor: xtID(100), Count: 10})
		xkWant(t, "fetch_history.one_to_one", out, "ok")
		add(t, "fetch_history.one_to_one", out)
		out = xkRPC(t, b, rec, "fetch_history", historyParams{AccountID: xtSelf, ThreadID: xtGroup, Cursor: xtID(100), Count: 10})
		xkWant(t, "fetch_history.group", out, "ok")
		add(t, "fetch_history.group", out)
	})

	// ─── send_message ───────────────────────────────────────────────────────
	t.Run("send_message.text", func(t *testing.T) {
		leg := &xtLeg{}
		leg.send = xtEcho(t, 200, nil, nil)
		b, _, _ := xtSendConn(t, leg, xtLegOpts{})
		rec := xkListen(b, true)
		out := xkRPC(t, b, rec, "send_message", xtSendP(xtThread, "Invented hello"))
		xkWant(t, "send_message.text", out, "ok")
		add(t, "send_message.text", out)
	})
	t.Run("send_message.attachment", func(t *testing.T) {
		leg := &xtLeg{}
		leg.upload = func(context.Context, *payload.UploadMediaQuery, []byte) (*response.FinalizedUploadMediaResponse, error) {
			return &response.FinalizedUploadMediaResponse{MediaIDString: "7770001"}, nil
		}
		leg.send = func(_ context.Context, pl *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
			m := xtSentMsg(xtID(400), pl.ConversationID, xtSelf, pl.RequestID)
			m.MessageData.Text = ""
			m.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{
				MediaURLHTTPS: "https://ton.twitter.com/1.1/ton/data/dm/400/401/abc.png", OriginalInfo: types.OriginalInfo{Width: 8, Height: 8}}}
			return xtSentAnswer(t, m), nil
		}
		b, _, _ := xtSendConn(t, leg, xtLegOpts{})
		rec := xkListen(b, true)
		p := xtSendP(xtThread, "")
		p.Attachment = &MediaBlob{Data: xtPNG, Mime: "image/png", Name: "Invented Photo.png"}
		out := xkRPC(t, b, rec, "send_message", p)
		xkWant(t, "send_message.attachment", out, "ok")
		add(t, "send_message.attachment", out)
	})
	sendErrs := []struct {
		name string
		err  error
		pdf  bool
		want string
	}{
		{name: "x_cannot_message", err: xtTwitterErrs(403, 349), want: "error -32011"},
		{name: "provider_rate_limited", err: xtTwitterErrs(429, 88), want: "error -32010"},
		{name: "not_connected", err: xtTwitterErrs(401, 32), want: "error -32012"},
		{name: "x_restricted", err: xtTwitterErrs(403, 326), want: "error -32011"},
		{name: "x_too_long", err: xtTwitterErrs(403, 354), want: "error -32011"},
		{name: "x_media_rejected", pdf: true, want: "error -32011"},
	}
	for _, tc := range sendErrs {
		t.Run("send_message.error."+tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			leg.send = func(context.Context, *payload.SendDirectMessagePayload) (*response.TwitterInboxData, error) {
				return nil, tc.err
			}
			b, _, _ := xtSendConn(t, leg, xtLegOpts{})
			rec := xkListen(b, true)
			p := xtSendP(xtThread, "Invented hello")
			if tc.pdf {
				p.Text = ""
				p.Attachment = &MediaBlob{Data: make([]byte, 10), Mime: "application/pdf", Name: "Invented.pdf"}
			}
			out := xkRPC(t, b, rec, "send_message", p)
			xkWant(t, "send_message.error."+tc.name, out, tc.want)
			add(t, "send_message.error."+tc.name, out)
			if tc.name == "x_cannot_message" {
				// The helper's own limits, as it hands them to the server to keep: here the
				// refusal it just counted.
				xtWait(t, "safeguards saved", func() bool { return len(rec.sgs()) > 0 })
				add(t, "event.sync_progress.safeguards", rec.sgs()[0])
			}
		})
	}

	// ─── delete_for_me ──────────────────────────────────────────────────────
	t.Run("delete_for_me.legacy", func(t *testing.T) {
		leg := &xtLeg{}
		leg.del = xdDone
		b, _, _ := xtSendConn(t, leg, xtLegOpts{})
		out := xkRPC(t, b, nil, "delete_for_me", xdP(xtThread, "x:"+xtID(999)))
		xkWant(t, "delete_for_me.legacy", out, "ok")
		add(t, "delete_for_me.legacy", out)
	})
	deleteErrs := []struct {
		name string
		err  error
		want string
	}{
		{name: "provider_rate_limited", err: xtTwitterErrs(429, 88), want: "error -32010"},
		{name: "x_refused", err: xtTwitterErrs(404, 34), want: "error -32011"},
	}
	for _, tc := range deleteErrs {
		t.Run("delete_for_me.error."+tc.name, func(t *testing.T) {
			leg := &xtLeg{}
			leg.del = func(context.Context, *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error) {
				return nil, tc.err
			}
			b, _, _ := xtSendConn(t, leg, xtLegOpts{})
			out := xkRPC(t, b, nil, "delete_for_me", xdP(xtThread, "x:"+xtID(999)))
			xkWant(t, "delete_for_me.error."+tc.name, out, tc.want)
			add(t, "delete_for_me.error."+tc.name, out)
		})
	}

	// ─── download_media / export_store ──────────────────────────────────────
	t.Run("download_media", func(t *testing.T) {
		b := xtDLConn(t, &xtDL{h: func(*http.Request) *http.Response { return xtResp(200, xtPNG, "Content-Type", "image/png") }})
		ref := xtLegRef(t, "https://ton.twitter.com/1.1/ton/data/dm/1/2/abc.jpg", "image/jpeg", "photo.jpg")
		out := xkRPC(t, b, nil, "download_media", mediaParams{AccountID: xtSelf, MediaRef: ref})
		xkWant(t, "download_media.legacy", out, "ok")
		add(t, "download_media.legacy", out)
	})
	t.Run("export_store", func(t *testing.T) {
		b, _, _, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
		out := xkRPC(t, b, nil, "export_store", map[string]any{"account_id": xtSelf})
		xkWant(t, "export_store.saved", out, "ok")
		xkStoreBytes(out)
		add(t, "export_store.saved", out)
	})

	if t.Failed() {
		return
	}
	if os.Getenv("X_CONTRACT_WRITE") == "1" {
		if err := os.MkdirAll(filepath.Dir(xkFile), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(xkFile, xkJSON(samples, true), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Logf("wrote %d samples to %s", len(samples), xkFile)
		return
	}
	raw, err := os.ReadFile(xkFile)
	if err != nil {
		t.Fatalf("%v: run with X_CONTRACT_WRITE=1 to write it", err)
	}
	var want map[string]json.RawMessage
	if err := json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	names := map[string]bool{}
	for k := range want {
		names[k] = true
	}
	for k := range samples {
		names[k] = true
	}
	sorted := make([]string, 0, len(names))
	for k := range names {
		sorted = append(sorted, k)
	}
	sort.Strings(sorted)
	for _, k := range sorted {
		w, inFile := want[k]
		g, made := samples[k]
		switch {
		case !made:
			t.Errorf("sample %q is in %s but no longer produced", k, xkFile)
		case !inFile:
			t.Errorf("sample %q is new: run with X_CONTRACT_WRITE=1", k)
		default:
			var wv any
			dec := json.NewDecoder(bytes.NewReader(w))
			dec.UseNumber()
			if err := dec.Decode(&wv); err != nil {
				t.Fatal(err)
			}
			if wb, gb := xkJSON(wv, false), xkJSON(g, false); !bytes.Equal(wb, gb) {
				t.Errorf("sample %q differs\nwant %s\ngot  %s", k, wb, gb)
			}
		}
	}
}

// xkStoreBytes: the exported store's bytes hold the session's clock times; the sample
// keeps their presence, not their value.
func xkStoreBytes(out map[string]any) {
	resp := out["response"].(rpcResponse)
	if m, ok := resp.Result.(map[string]any); ok {
		if d, ok := m["data"].([]byte); ok && len(d) > 0 {
			m["data"] = "<store-bytes>"
		}
	}
}
