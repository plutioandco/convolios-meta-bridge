package main

import (
	"context"
	"errors"
	"sync"
	"time"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/appstate"
	"go.mau.fi/whatsmeow/proto/waCommon"
	watypes "go.mau.fi/whatsmeow/types"
	"google.golang.org/protobuf/proto"
)

// WhatsApp's "Mark as unread" is one of the account's settings, kept in step between the user's
// devices as a mute is (app state): a mark on the whole chat. mautrix-whatsapp sends it the same way
// (HandleMarkedUnread), and takes it off with the same setting saying "read".
//
// So the chats marked from here are remembered (in the session store: a restart keeps them), and
// reading one of them here takes its mark off again. Only our own marks: one made on the phone is the
// phone's to take off.

// unreadMarks: chat → when it was marked unread from here.
type unreadMarks struct {
	mu     sync.Mutex
	loaded bool
	at     map[string]time.Time
}

// loadUnread reads the stored marks, once. A read that fails is tried again at the next look; what
// is in memory by then is kept. The caller holds c.unread.mu.
func (c *waConn) loadUnread(ctx context.Context) {
	u := &c.unread
	if u.at == nil {
		u.at = map[string]time.Time{}
	}
	db := c.storeDB()
	if u.loaded || db == nil {
		return
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS convolios_unread_marks (chat TEXT PRIMARY KEY, at INTEGER NOT NULL)`); err != nil {
		logf("whatsapp unread marks: %v", err)
		return
	}
	rows, err := db.QueryContext(ctx, `SELECT chat, at FROM convolios_unread_marks`)
	if err != nil {
		logf("whatsapp unread marks: %v", err)
		return
	}
	defer rows.Close()
	stored := map[string]time.Time{}
	for rows.Next() {
		var chat string
		var at int64
		if err := rows.Scan(&chat, &at); err != nil {
			logf("whatsapp unread marks: %v", err)
			return
		}
		stored[chat] = time.UnixMilli(at)
	}
	if err := rows.Err(); err != nil {
		logf("whatsapp unread marks: %v", err)
		return
	}
	for chat, at := range stored {
		if _, ok := u.at[chat]; !ok {
			u.at[chat] = at
		}
	}
	u.loaded = true
}

// unreadMarkedAt is when the chat was marked unread from here, zero when it wasn't.
func (c *waConn) unreadMarkedAt(ctx context.Context, thread string) time.Time {
	c.unread.mu.Lock()
	defer c.unread.mu.Unlock()
	c.loadUnread(ctx)
	return c.unread.at[thread]
}

func (c *waConn) rememberUnread(ctx context.Context, thread string, at time.Time) {
	c.unread.mu.Lock()
	defer c.unread.mu.Unlock()
	c.loadUnread(ctx)
	c.unread.at[thread] = at
	db := c.storeDB()
	if db == nil {
		return
	}
	if _, err := db.ExecContext(ctx, `INSERT INTO convolios_unread_marks (chat, at) VALUES (?, ?) ON CONFLICT (chat) DO UPDATE SET at = excluded.at`, thread, at.UnixMilli()); err != nil {
		logf("whatsapp unread mark not kept: %v", err)
	}
}

// forgetUnread drops the chat's mark when it was made no later than upTo: one made after that
// (the user marked the chat again meanwhile) stays.
func (c *waConn) forgetUnread(ctx context.Context, thread string, upTo time.Time) {
	c.unread.mu.Lock()
	defer c.unread.mu.Unlock()
	c.loadUnread(ctx)
	at, ok := c.unread.at[thread]
	if !ok || at.After(upTo) {
		return
	}
	delete(c.unread.at, thread)
	db := c.storeDB()
	if db == nil {
		return
	}
	if _, err := db.ExecContext(ctx, `DELETE FROM convolios_unread_marks WHERE chat = ?`, thread); err != nil {
		logf("whatsapp unread mark not dropped: %v", err)
	}
}

// MarkUnread shows the chat as unread on the user's other devices.
func (c *waConn) MarkUnread(ctx context.Context, p markUnreadParams) error {
	chat, err := c.parseThread(p.ThreadID)
	if err != nil {
		return err
	}
	at := time.Now()
	err = c.sendChatRead(ctx, chat, false, p.lastMessage)
	if maybeMarked(err) {
		c.rememberUnread(ctx, c.chatThread(chat), at)
	}
	return err
}

// maybeMarked: whether WhatsApp may have taken a mark whose send ended this way. Not when it never
// went out ("not yet") or was refused; any other answer may have come after it was taken, and is
// remembered too: taking off a mark that isn't there changes nothing, one nobody takes off stays.
func maybeMarked(err error) bool {
	var refused *providerRefusal
	_, notYet := RetryAfter(err)
	return !notYet && !errors.As(err, &refused)
}

// clearUnread takes our own mark off a chat that is being read here. It never fails the read (the
// receipts have gone out by now): a mark that can't be taken off yet stays remembered, and the
// chat's next read tries again.
func (c *waConn) clearUnread(ctx context.Context, chat watypes.JID, last lastMessage) {
	thread := c.chatThread(chat)
	at := c.unreadMarkedAt(ctx, thread)
	if at.IsZero() {
		return
	}
	if err := c.sendChatRead(ctx, chat, true, last); err != nil {
		var refused *providerRefusal
		if !errors.As(err, &refused) {
			logf("whatsapp unread mark not taken off yet: %v", err)
			return
		}
		logf("whatsapp refused taking an unread mark off: %v", err)
	}
	c.forgetUnread(ctx, thread, at)
}

// sendChatRead writes the chat's read mark into the account's settings, on top of a verified state
// as a mute is (SetMute): settings out of step or out of reach are "not yet", never a refusal.
func (c *waConn) sendChatRead(ctx context.Context, chat watypes.JID, read bool, last lastMessage) error {
	if !c.appStateHealthy(ctx, appstate.WAPatchRegularLow) {
		return &limitError{errAppStateResyncing, time.Minute}
	}
	if err := c.cli.FetchAppState(ctx, appstate.WAPatchRegularLow, false, false); err != nil {
		logf("whatsapp settings not synced before a read mark: %v", err)
		return &limitError{errAppStateResyncing, time.Minute}
	}
	// Counted only now that the write goes out: a wait for the settings uses none of the budget up.
	if err := c.admitChatRead(read); err != nil {
		return err
	}
	if err := c.cli.SendAppState(ctx, c.chatReadPatch(chat, read, last)); err != nil {
		if errors.Is(err, whatsmeow.ErrAppStateUpdate) {
			return &providerRefusal{reason: "app_state_refused", err: err}
		}
		return err
	}
	return nil
}

// admitChatRead counts the write as one of the account's actions. Taking our own mark off belongs
// to reading the chat, which the limit on reads has let through already (Bridge.MarkRead): a full
// action budget doesn't hold it back, a paused or restricted account does.
func (c *waConn) admitChatRead(read bool) error {
	if c.sg == nil {
		return nil
	}
	err := c.sg.CheckAction()
	if read && errors.Is(err, ErrRateLimited) {
		return nil
	}
	return err
}

// chatReadPatch is the setting for one chat, naming the chat's last message as mautrix-whatsapp
// does. Without one that can be named it goes with the time alone, as there for an empty chat.
func (c *waConn) chatReadPatch(chat watypes.JID, read bool, last lastMessage) appstate.PatchInfo {
	sender, id, err := parseExtID(last.LastExternalID)
	if err != nil || id == "" || sender.User == "" || last.LastAtMs <= 0 {
		return appstate.BuildMarkChatAsRead(chat, read, time.Time{}, nil)
	}
	own := c.own()
	key := &waCommon.MessageKey{
		RemoteJID: proto.String(chat.String()),
		FromMe:    proto.Bool(sender.User == own.pn.User || sender.User == own.lid.User),
		ID:        proto.String(id),
	}
	if chat.Server == watypes.GroupServer {
		key.Participant = proto.String(sender.ToNonAD().String())
	}
	return appstate.BuildMarkChatAsRead(chat, read, time.UnixMilli(last.LastAtMs), key)
}
