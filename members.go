package main

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"go.mau.fi/whatsmeow"
	watypes "go.mau.fi/whatsmeow/types"
)

// A WhatsApp group's members, for the "@" picker (group_members). One paced read of the group from
// WhatsApp per call; each member is a Mention in the forms received messages use, with the token to
// put after "@" when mentioning them in that group.

// GroupMembers is the group_members result. Left: the account is not in the group any more (or it
// is gone), so WhatsApp won't list it.
type GroupMembers struct {
	Members []Mention `json:"members"`
	Left    bool      `json:"left"`
}

// memberJID: a participant's JID as this group addresses its members (the LID in a LID-addressed
// group, the phone number otherwise), which is what "@token" and MentionedJID must carry there,
// and the participant's other form when WhatsApp gave it. Empty for anything that isn't a user.
func memberJID(p watypes.GroupParticipant, mode watypes.AddressingMode) (jid, alt watypes.JID) {
	lid, pn := p.LID.ToNonAD(), p.PhoneNumber.ToNonAD()
	if lid.Server != watypes.HiddenUserServer {
		lid = watypes.EmptyJID
	}
	if pn.Server != watypes.DefaultUserServer {
		pn = watypes.EmptyJID
	}
	listed := p.JID.ToNonAD()
	switch {
	case mode == watypes.AddressingModeLID && !lid.IsEmpty():
		return lid, pn
	case mode == watypes.AddressingModePN && !pn.IsEmpty():
		return pn, lid
	// No mode given (or a member without that form): as WhatsApp listed them.
	case listed.Server == watypes.HiddenUserServer:
		return listed, pn
	case listed.Server == watypes.DefaultUserServer:
		return listed, lid
	}
	return watypes.EmptyJID, watypes.EmptyJID
}

// memberMentions: one Mention per participant, in WhatsApp's order, and each one's JID in the
// group's addressing mode (the token is its user part).
func memberMentions(info *watypes.GroupInfo, own ownUser, lookup func(jid, alt watypes.JID) Party) ([]Mention, []watypes.JID) {
	members, jids := []Mention{}, []watypes.JID{}
	seen := map[string]bool{}
	for _, p := range info.Participants {
		jid, alt := memberJID(p, info.AddressingMode)
		if !digitsOnly(jid.User) || seen[jid.User] {
			continue
		}
		seen[jid.User] = true
		members = append(members, userMentionOf(jid.User, jid, alt, own, lookup))
		jids = append(jids, jid)
	}
	return members, jids
}

// GroupMembers lists a group's members (paced as a read). Only one read per group runs at a time:
// an ask while one is under way (the server gave up waiting and asked again) gets that read's answer
// instead of queueing another (shareMemberRead).
func (c *waConn) GroupMembers(ctx context.Context, thread string) (*GroupMembers, error) {
	chat, err := watypes.ParseJID(thread)
	if err != nil || chat.Server != watypes.GroupServer {
		return nil, fmt.Errorf("not a group: %q", thread)
	}
	return c.shareMemberRead(ctx, chat.ToNonAD().String(), func() (*GroupMembers, error) {
		if !c.sg.WaitRead(c.stop) {
			return nil, errors.New("stopped")
		}
		// whatsmeow keeps the LID <-> phone pair of every participant listed with both.
		info, err := c.cli.GetGroupInfo(ctx, chat)
		if errors.Is(err, whatsmeow.ErrNotInGroup) || errors.Is(err, whatsmeow.ErrGroupNotFound) {
			if err := c.rememberMembers(ctx, chat, nil); err != nil {
				logf("whatsapp group members: %v", err)
			}
			return &GroupMembers{Members: []Mention{}, Left: true}, nil
		}
		if err != nil {
			return nil, err
		}
		if info == nil {
			return nil, errors.New("no group info")
		}
		return c.listMembers(ctx, chat, info)
	})
}

// memberRead: one group's member list being read; done closes when res and err are set.
type memberRead struct {
	done chan struct{}
	res  *GroupMembers
	err  error
}

// shareMemberRead runs read for a group unless a read of it is already under way, in which case it
// waits for that one's answer. The read itself is never cut short by a caller leaving.
func (c *waConn) shareMemberRead(ctx context.Context, group string, read func() (*GroupMembers, error)) (*GroupMembers, error) {
	c.mu.Lock()
	r, running := c.memberReads[group]
	if !running {
		r = &memberRead{done: make(chan struct{})}
		c.memberReads[group] = r
	}
	c.mu.Unlock()
	if !running {
		go func() {
			defer close(r.done)
			r.res, r.err = read()
			c.mu.Lock()
			delete(c.memberReads, group)
			c.mu.Unlock()
		}()
	}
	select {
	case <-r.done:
		return r.res, r.err
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-c.stop:
		return nil, errors.New("stopped")
	}
}

// listMembers turns what WhatsApp said about a group into the result, and remembers the members:
// a member listed in one form only (a LID without a phone number, or the reverse) who isn't a
// contact is in neither the LID map nor the contacts, and "@token" for them must still go out as
// a mention. If that can't be kept, nothing is returned rather than members whose mention would
// silently be plain text.
func (c *waConn) listMembers(ctx context.Context, chat watypes.JID, info *watypes.GroupInfo) (*GroupMembers, error) {
	members, jids := memberMentions(info, c.own(), c.lookupParty)
	if err := c.rememberMembers(ctx, chat, jids); err != nil {
		return nil, fmt.Errorf("keep group members: %w", err)
	}
	return &GroupMembers{Members: members}, nil
}

func (c *waConn) rememberMembers(ctx context.Context, chat watypes.JID, members []watypes.JID) error {
	db := c.storeDB()
	if db == nil {
		return errors.New("no session store")
	}
	return saveGroupMembers(ctx, db, chat.ToNonAD().String(), members)
}

// groupMember: WhatsApp listed this user as a member of a group (group_members).
func (c *waConn) groupMember(ctx context.Context, j watypes.JID) bool {
	db := c.storeDB()
	return db != nil && knownGroupMember(ctx, db, j)
}

// groupMemberSet: a group's members as this process knows them, for sending to it: the members
// WhatsApp last listed for the picker (group_members), else whatsmeow's own data about the group,
// which every group send reads anyway (whatsmeow send.go, getCachedGroupData), so nothing more is
// asked of WhatsApp. Empty when neither is to be had.
func (c *waConn) groupMemberSet(ctx context.Context, chat watypes.JID) map[watypes.JID]bool {
	set := map[watypes.JID]bool{}
	var members []watypes.JID
	if db := c.storeDB(); db != nil {
		members = savedGroupMembers(ctx, db, chat.ToNonAD().String())
	}
	if len(members) == 0 {
		if g, err := c.cli.DangerousInternals().GetCachedGroupData(ctx, chat); err == nil && g != nil {
			members = g.Members
		}
	}
	for _, m := range members {
		set[m.ToNonAD()] = true
	}
	return set
}

// saveGroupMembers replaces a group's members as WhatsApp last listed them. They live in the
// session store, so a restart (or the account moving to another machine) doesn't forget them.
// One transaction on the store's only connection (openSessionStore): nothing else may be looked
// up in the store until it ends, so everything in here goes through tx.
func saveGroupMembers(ctx context.Context, db *sql.DB, group string, members []watypes.JID) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS convolios_group_members (member TEXT NOT NULL, group_jid TEXT NOT NULL, PRIMARY KEY (member, group_jid)) WITHOUT ROWID`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM convolios_group_members WHERE group_jid = ?`, group); err != nil {
		return err
	}
	for _, m := range members {
		if _, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO convolios_group_members (member, group_jid) VALUES (?, ?)`, m.ToNonAD().String(), group); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// savedGroupMembers: a group's members as saveGroupMembers kept them. Every row is read and the rows
// closed before it returns, so the store's only connection is free for the next lookup. No table
// yet (no group ever listed), or any error, gives none.
func savedGroupMembers(ctx context.Context, db *sql.DB, group string) []watypes.JID {
	rows, err := db.QueryContext(ctx, `SELECT member FROM convolios_group_members WHERE group_jid = ?`, group)
	if err != nil {
		return nil
	}
	defer rows.Close()
	var out []watypes.JID
	for rows.Next() {
		var s string
		if rows.Scan(&s) != nil {
			return nil
		}
		if j, err := watypes.ParseJID(s); err == nil {
			out = append(out, j.ToNonAD())
		}
	}
	if rows.Err() != nil {
		return nil
	}
	return out
}

// knownGroupMember gives the store's connection back before it returns (Scan closes the row).
// No table yet means no group was ever listed.
func knownGroupMember(ctx context.Context, db *sql.DB, j watypes.JID) bool {
	var one int
	return db.QueryRowContext(ctx, `SELECT 1 FROM convolios_group_members WHERE member = ? LIMIT 1`, j.ToNonAD().String()).Scan(&one) == nil
}
