package main

import (
	"context"
	"slices"
	"testing"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/response"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// An X group's "@" list (group_members): everyone the inbox or X Chat last listed, a member who
// never wrote too, with the name and username X gave; nothing is asked of X.

const (
	xmQuiet = "900000000000000011" // in the group, never wrote
	xmGone  = "900000000000000012" // removed from the group
)

func xmList(t *testing.T, c *xConn, thread string) *GroupMembers {
	t.Helper()
	g, err := c.GroupMembers(context.Background(), thread)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

func xmTokens(g *GroupMembers) []string {
	if g == nil {
		return nil
	}
	out := []string{}
	for _, m := range g.Members {
		out = append(out, m.Token)
	}
	return out
}

func TestXGroupMembersFromTheInbox(t *testing.T) {
	_, c, _, _ := xtLegacyConn(t, &xtLeg{}, xtLegOpts{})
	in := xtInbox(t)
	in.Conversations[xtGroup] = xtConvOf(xtGroup, "1765000000200", "Invented Group", xtSelf, xtOther, xmQuiet)
	in.Users[xmQuiet] = &types.User{IDStr: xmQuiet, Name: " Invented Quiet ", ScreenName: "@invented_quiet"}
	c.keepInbox(in)

	g := xmList(t, c, xtGroup)
	want := []Mention{
		{Token: xtSelf, Handle: xtSelf, Name: "Invented Person", Username: "invented", Self: true},
		{Token: xtOther, Handle: xtOther, Name: "Invented Other", Username: "invented_other"},
		{Token: xmQuiet, Handle: xmQuiet, Name: "Invented Quiet", Username: "invented_quiet"},
	}
	if g == nil || g.Left || !slices.Equal(g.Members, want) {
		t.Fatalf("members %+v, want %+v", g, want)
	}
	if got := xmTokens(xmList(t, c, xchatConvID(xtGroup))); !slices.Equal(got, xmTokens(g)) {
		t.Fatalf("the X Chat form of the id lists %v", got)
	}

	// A later page with no participant list keeps the last one.
	bare := xtInbox(t)
	bare.Conversations[xtGroup] = xtConvOf(xtGroup, "1765000000500", "Invented Group")
	c.keepInbox(bare)
	if got := xmTokens(xmList(t, c, xtGroup)); !slices.Equal(got, []string{xtSelf, xtOther, xmQuiet}) {
		t.Fatalf("a page without the list changed it to %v", got)
	}
	// A new list replaces it: someone left.
	left := xtInbox(t)
	left.Conversations[xtGroup] = xtConvOf(xtGroup, "1765000000600", "Invented Group", xtSelf, xmQuiet)
	c.keepInbox(left)
	if got := xmTokens(xmList(t, c, xtGroup)); !slices.Equal(got, []string{xtSelf, xmQuiet}) {
		t.Fatalf("after someone left: %v", got)
	}

	if g := xmList(t, c, xtHidden); g == nil || !g.Left || len(g.Members) != 0 {
		t.Fatalf("a group we are not in: %+v", g)
	}
	if g := xmList(t, c, "1700000000000000099"); g == nil || g.Left || g.Members == nil || len(g.Members) != 0 {
		t.Fatalf("a group not listed yet: %+v (want no members, not left)", g)
	}
	if g := xmList(t, c, xtOneToOne); g != nil {
		t.Fatalf("a 1:1 answered %+v, want none", g)
	}
}

func TestXGroupMembersFromXChat(t *testing.T) {
	c, _, fx, _, _ := xcConn(t, false)
	const group = "1700000000000000021"
	res := func(id string) response.XChatUserResult { return response.XChatUserResult{RestID: id} }
	it := xcData(xchatConvID(group))
	it.ConversationDetail.ParticipantsResults = []response.XChatUserResult{res(xtSelf), res(xtOther)}
	it.ConversationDetail.GroupMembersResults = []response.XChatUserResult{res(xtOther), res(xmQuiet), res(xmGone)}
	it.ConversationDetail.GroupAdminsResults = []response.XChatUserResult{res(xtSelf)}
	it.ConversationDetail.GroupRemovedUsers = []response.XChatUserResult{res(xmGone)}
	fx.learn(it)

	g := xmList(t, c, group)
	if g == nil || g.Left || !slices.Equal(xmTokens(g), []string{xtSelf, xtOther, xmQuiet}) {
		t.Fatalf("members %+v", g)
	}
	if !g.Members[0].Self || g.Members[1].Self {
		t.Fatalf("self marked wrong: %+v", g.Members)
	}

	// The next inbox item without lists (a group we hold the key for) keeps them.
	xcKey(t, c, xchatConvID(group))
	fx.learn(xcData(xchatConvID(group)))
	if got := xmTokens(xmList(t, c, group)); !slices.Equal(got, []string{xtSelf, xtOther, xmQuiet}) {
		t.Fatalf("an item without lists changed them to %v", got)
	}

	// Removed: the group answers left.
	out := xcData(xchatConvID(group))
	out.ConversationDetail.GroupMembersResults = []response.XChatUserResult{res(xtOther)}
	out.ConversationDetail.GroupRemovedUsers = []response.XChatUserResult{res(xtSelf)}
	fx.learn(out)
	if g := xmList(t, c, group); g == nil || !g.Left || len(g.Members) != 0 {
		t.Fatalf("after we were removed: %+v", g)
	}
}
