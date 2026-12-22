package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waAdv"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/store/sqlstore"
	watypes "go.mau.fi/whatsmeow/types"
)

func lidJID(user string) watypes.JID { return watypes.NewJID(user, watypes.HiddenUserServer) }
func pnJID(user string) watypes.JID  { return watypes.NewJID(user, watypes.DefaultUserServer) }

// The token is the participant's JID user in the group's addressing mode; the other form goes to
// the lookup as alt; the account's own entry is self; a member nobody has named has no name.
func TestMemberMentions(t *testing.T) {
	own := ownUser{pn: pnJID("971500000001"), lid: lidJID("45550100000001"), name: "Leo"}
	names := map[string]string{"40990000000002": "Sara Ali", "447700900123": "Tom"}
	type asked struct{ jid, alt string }
	var lookups []asked
	lookup := func(jid, alt watypes.JID) Party {
		lookups = append(lookups, asked{jid.String(), alt.String()})
		return Party{Handle: jid.String(), AltHandle: alt.String(), Name: names[jid.User]}
	}
	withDevice := lidJID("40990000000002")
	withDevice.Device = 7
	cases := []struct {
		name    string
		info    *watypes.GroupInfo
		want    []Mention
		jids    []string
		lookups []asked
	}{
		{
			name: "LID-addressed group",
			info: &watypes.GroupInfo{AddressingMode: watypes.AddressingModeLID, Participants: []watypes.GroupParticipant{
				{JID: own.lid, LID: own.lid, PhoneNumber: own.pn},
				{JID: withDevice, LID: withDevice, PhoneNumber: pnJID("971500000002")},
				{JID: lidJID("40990000000003"), LID: lidJID("40990000000003")},
				{JID: lidJID("40990000000003"), LID: lidJID("40990000000003")},
				{JID: watypes.NewJID("120363000000000009", watypes.GroupServer)},
			}},
			want: []Mention{
				{Token: "45550100000001", Handle: "45550100000001@lid", AltHandle: "971500000001@s.whatsapp.net", Name: "Leo", Self: true},
				{Token: "40990000000002", Handle: "40990000000002@lid", AltHandle: "971500000002@s.whatsapp.net", Name: "Sara Ali"},
				{Token: "40990000000003", Handle: "40990000000003@lid"},
			},
			jids:    []string{"45550100000001@lid", "40990000000002@lid", "40990000000003@lid"},
			lookups: []asked{{"40990000000002@lid", "971500000002@s.whatsapp.net"}, {"40990000000003@lid", ""}},
		},
		{
			name: "phone-addressed group",
			info: &watypes.GroupInfo{AddressingMode: watypes.AddressingModePN, Participants: []watypes.GroupParticipant{
				{JID: pnJID("447700900123"), PhoneNumber: pnJID("447700900123"), LID: lidJID("40990000000004")},
				{JID: own.pn, PhoneNumber: own.pn},
				{JID: pnJID("447700900124"), PhoneNumber: pnJID("447700900124")},
			}},
			want: []Mention{
				{Token: "447700900123", Handle: "447700900123@s.whatsapp.net", AltHandle: "40990000000004@lid", Name: "Tom"},
				{Token: "971500000001", Handle: "45550100000001@lid", AltHandle: "971500000001@s.whatsapp.net", Name: "Leo", Self: true},
				{Token: "447700900124", Handle: "447700900124@s.whatsapp.net"},
			},
			jids:    []string{"447700900123@s.whatsapp.net", "971500000001@s.whatsapp.net", "447700900124@s.whatsapp.net"},
			lookups: []asked{{"447700900123@s.whatsapp.net", "40990000000004@lid"}, {"447700900124@s.whatsapp.net", ""}},
		},
		{
			// A LID-addressed group whose list names a member by phone still mentions them by LID.
			name: "LID-addressed, listed by phone",
			info: &watypes.GroupInfo{AddressingMode: watypes.AddressingModeLID, Participants: []watypes.GroupParticipant{
				{JID: pnJID("971500000002"), PhoneNumber: pnJID("971500000002"), LID: lidJID("40990000000002")},
			}},
			want:    []Mention{{Token: "40990000000002", Handle: "40990000000002@lid", AltHandle: "971500000002@s.whatsapp.net", Name: "Sara Ali"}},
			jids:    []string{"40990000000002@lid"},
			lookups: []asked{{"40990000000002@lid", "971500000002@s.whatsapp.net"}},
		},
		{
			name: "no addressing mode: as WhatsApp listed them",
			info: &watypes.GroupInfo{Participants: []watypes.GroupParticipant{
				{JID: lidJID("40990000000003"), LID: lidJID("40990000000003")},
				{JID: pnJID("447700900124"), PhoneNumber: pnJID("447700900124")},
			}},
			want:    []Mention{{Token: "40990000000003", Handle: "40990000000003@lid"}, {Token: "447700900124", Handle: "447700900124@s.whatsapp.net"}},
			jids:    []string{"40990000000003@lid", "447700900124@s.whatsapp.net"},
			lookups: []asked{{"40990000000003@lid", ""}, {"447700900124@s.whatsapp.net", ""}},
		},
		{name: "nobody", info: &watypes.GroupInfo{}, want: []Mention{}, jids: nil},
	}
	for _, tc := range cases {
		lookups = nil
		got, jids := memberMentions(tc.info, own, lookup)
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: members = %+v\nwant %+v", tc.name, got, tc.want)
		}
		var gotJIDs []string
		for _, j := range jids {
			gotJIDs = append(gotJIDs, j.String())
		}
		if !reflect.DeepEqual(gotJIDs, tc.jids) {
			t.Errorf("%s: jids = %v, want %v", tc.name, gotJIDs, tc.jids)
		}
		if !reflect.DeepEqual(lookups, tc.lookups) {
			t.Errorf("%s: looked up %v, want %v", tc.name, lookups, tc.lookups)
		}
	}
}

// The wire shape the server reads.
func TestGroupMembersJSON(t *testing.T) {
	b, _ := json.Marshal(&GroupMembers{Members: []Mention{
		{Token: "45550100000001", Handle: "45550100000001@lid", AltHandle: "971500000001@s.whatsapp.net", Name: "Leo", Self: true},
		{Token: "40990000000003", Handle: "40990000000003@lid"},
	}})
	want := `{"members":[{"token":"45550100000001","handle":"45550100000001@lid","alt_handle":"971500000001@s.whatsapp.net","name":"Leo","self":true},{"token":"40990000000003","handle":"40990000000003@lid"}],"left":false}`
	if string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
	b, _ = json.Marshal(&GroupMembers{Members: []Mention{}, Left: true})
	if string(b) != `{"members":[],"left":true}` {
		t.Errorf("left group = %s", b)
	}
}

func memberTestConn(t *testing.T, ctx context.Context, path string) (*waConn, *sqlstore.Container, *sql.DB) {
	t.Helper()
	container, err := openSessionStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		storeDBs.Delete(container)
		_ = container.Close()
	})
	own := pnJID("971500000001")
	own.Device = 3
	dev, err := container.GetDevice(ctx, own)
	if err != nil {
		t.Fatal(err)
	}
	if dev == nil {
		dev = container.NewDevice()
		dev.ID = &own
		dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	}
	dev.LID = lidJID("45550100000001")
	dev.PushName = "Leo"
	if err := dev.Save(ctx); err != nil {
		t.Fatal(err)
	}
	v, _ := storeDBs.Load(container)
	return &waConn{cli: whatsmeow.NewClient(dev, nil), container: container, memberReads: map[string]*memberRead{}}, container, v.(*sql.DB)
}

// Every member group_members returns can be mentioned afterwards: "@token" resolves to the JID in
// the form the group uses, also for a member WhatsApp listed in one form only who is no contact
// (neither the LID map nor the contacts know them), and also after a restart.
func TestGroupMemberTokensResolve(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "wa.db")
	c, container, db := memberTestConn(t, ctx, path)
	st := c.cli.Store

	ownLID, ownPN := lidJID("45550100000001"), pnJID("971500000001")
	saraLID, saraPN := lidJID("40990000000002"), pnJID("971500000002")
	lidOnly, pnOnly := lidJID("40990000000003"), pnJID("447700900124")
	lidGroup := watypes.NewJID("120363000000000001", watypes.GroupServer)
	pnGroup := watypes.NewJID("120363000000000002", watypes.GroupServer)
	if err := st.Contacts.PutContactName(ctx, saraPN, "Sara", "Sara Ali"); err != nil { // first name, full name
		t.Fatal(err)
	}
	// What GetGroupInfo itself keeps: the pair of every participant listed with both forms.
	if err := st.LIDs.PutManyLIDMappings(ctx, []store.LIDMapping{{LID: ownLID, PN: ownPN}, {LID: saraLID, PN: saraPN}}); err != nil {
		t.Fatal(err)
	}
	for _, tok := range []string{lidOnly.User, pnOnly.User} {
		if j, ok := c.resolveToken(ctx, tok); ok {
			t.Fatalf("@%s resolved to %s before any group listed it", tok, j)
		}
	}

	res, err := c.listMembers(ctx, lidGroup, &watypes.GroupInfo{AddressingMode: watypes.AddressingModeLID, Participants: []watypes.GroupParticipant{
		{JID: ownLID, LID: ownLID, PhoneNumber: ownPN},
		{JID: saraLID, LID: saraLID, PhoneNumber: saraPN},
		{JID: lidOnly, LID: lidOnly},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if want := []Mention{
		{Token: ownLID.User, Handle: ownLID.String(), AltHandle: ownPN.String(), Name: "Leo", Self: true},
		{Token: saraLID.User, Handle: saraLID.String(), AltHandle: saraPN.String(), Name: "Sara Ali"},
		{Token: lidOnly.User, Handle: lidOnly.String()},
	}; !reflect.DeepEqual(res.Members, want) || res.Left {
		t.Errorf("LID group = %+v\nwant %+v", res, want)
	}
	for _, m := range res.Members {
		if j, ok := c.resolveToken(ctx, m.Token); !ok || j.String() != m.Token+"@lid" {
			t.Errorf("LID group: @%s resolved to %q (%v), want %s@lid", m.Token, j, ok, m.Token)
		}
	}

	res, err = c.listMembers(ctx, pnGroup, &watypes.GroupInfo{AddressingMode: watypes.AddressingModePN, Participants: []watypes.GroupParticipant{
		{JID: ownPN, PhoneNumber: ownPN, LID: ownLID},
		{JID: saraPN, PhoneNumber: saraPN, LID: saraLID},
		{JID: pnOnly, PhoneNumber: pnOnly},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if want := []Mention{
		{Token: ownPN.User, Handle: ownLID.String(), AltHandle: ownPN.String(), Name: "Leo", Self: true},
		{Token: saraPN.User, Handle: saraLID.String(), AltHandle: saraPN.String(), Name: "Sara Ali"},
		// Party's form for a phone number with no known LID.
		{Token: pnOnly.User, Handle: pnOnly.String(), AltHandle: pnOnly.String()},
	}; !reflect.DeepEqual(res.Members, want) {
		t.Errorf("phone group = %+v\nwant %+v", res.Members, want)
	}
	for _, m := range res.Members {
		if j, ok := c.resolveToken(ctx, m.Token); !ok || j.String() != m.Token+"@s.whatsapp.net" {
			t.Errorf("phone group: @%s resolved to %q (%v), want %s@s.whatsapp.net", m.Token, j, ok, m.Token)
		}
	}

	text := "@" + lidOnly.User + " @" + saraLID.User + " @" + pnOnly.User + " @999"
	if got, jids := c.sendMentions(ctx, lidGroup, text, nil); got != text || !reflect.DeepEqual(jids, []string{lidOnly.String(), saraLID.String(), pnOnly.String()}) {
		t.Errorf("sendMentions = %q %v", got, jids)
	}
	// The group lists Sara by LID: her phone token goes out as her LID. A token nobody knows goes out
	// as its label. A DM keeps its text, with no mentions.
	text = "hi @" + saraPN.User + " and @447700900999"
	labels := map[string]string{"447700900999": "Tom Lee"}
	if got, jids := c.sendMentions(ctx, lidGroup, text, labels); got != "hi @"+saraLID.User+" and @Tom Lee" || !reflect.DeepEqual(jids, []string{saraLID.String()}) {
		t.Errorf("sendMentions (LID group, phone token) = %q %v", got, jids)
	}
	if got, jids := c.sendMentions(ctx, saraPN, text, labels); got != text || jids != nil {
		t.Errorf("sendMentions (DM) = %q %v", got, jids)
	}
	if got := c.ResolveHandles(ctx, []string{lidOnly.User}); !reflect.DeepEqual(got, []Mention{{Token: lidOnly.User, Handle: lidOnly.String()}}) {
		t.Errorf("ResolveHandles = %+v", got)
	}
	if n := db.Stats().InUse; n != 0 {
		t.Fatalf("%d connection(s) left in use; the store has only one", n)
	}

	// A restart: nothing in memory, the members are still known.
	storeDBs.Delete(container)
	if err := container.Close(); err != nil {
		t.Fatal(err)
	}
	c, _, _ = memberTestConn(t, ctx, path)
	for tok, want := range map[string]string{lidOnly.User: lidOnly.String(), pnOnly.User: pnOnly.String()} {
		if j, ok := c.resolveToken(ctx, tok); !ok || j.String() != want {
			t.Errorf("after a restart: @%s resolved to %q (%v), want %s", tok, j, ok, want)
		}
	}

	// A new list replaces the group's old one; other groups keep theirs.
	if _, err := c.listMembers(ctx, lidGroup, &watypes.GroupInfo{AddressingMode: watypes.AddressingModeLID, Participants: []watypes.GroupParticipant{
		{JID: ownLID, LID: ownLID, PhoneNumber: ownPN},
	}}); err != nil {
		t.Fatal(err)
	}
	if j, ok := c.resolveToken(ctx, lidOnly.User); ok {
		t.Errorf("@%s still resolves to %s after leaving the group's list", lidOnly.User, j)
	}
	if _, ok := c.resolveToken(ctx, pnOnly.User); !ok {
		t.Errorf("@%s of another group was forgotten", pnOnly.User)
	}
}

// A group with no saved members: its members as whatsmeow keeps them for sending decide the form; a
// group with neither (and no connection to ask) resolves each token as anywhere else, and the
// message still goes out.
func TestSendMentionsGroupForms(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c, _, db := memberTestConn(t, ctx, filepath.Join(t.TempDir(), "wa.db"))
	saraLID, saraPN := lidJID("40990000000002"), pnJID("971500000002")
	if err := c.cli.Store.LIDs.PutManyLIDMappings(ctx, []store.LIDMapping{{LID: saraLID, PN: saraPN}}); err != nil {
		t.Fatal(err)
	}
	cached := watypes.NewJID("120363000000000003", watypes.GroupServer)
	c.cli.DangerousInternals().CacheGroupInfo(&watypes.GroupInfo{JID: cached, AddressingMode: watypes.AddressingModeLID,
		Participants: []watypes.GroupParticipant{{JID: saraLID, LID: saraLID, PhoneNumber: saraPN}}}, true)
	text := "@" + saraPN.User + " hi"
	if got, jids := c.sendMentions(ctx, cached, text, nil); got != "@"+saraLID.User+" hi" || !reflect.DeepEqual(jids, []string{saraLID.String()}) {
		t.Errorf("cached group = %q %v", got, jids)
	}
	unknown := watypes.NewJID("120363000000000004", watypes.GroupServer)
	if got, jids := c.sendMentions(ctx, unknown, text, map[string]string{saraPN.User: "Sara"}); got != text || !reflect.DeepEqual(jids, []string{saraPN.String()}) {
		t.Errorf("unknown group = %q %v", got, jids)
	}
	if got := c.groupMemberSet(ctx, unknown); len(got) != 0 {
		t.Errorf("unknown group has members %v", got)
	}
	if n := db.Stats().InUse; n != 0 {
		t.Fatalf("%d connection(s) left in use; the store has only one", n)
	}
}

// One member read per group at a time: an ask while a read runs never starts another and gets that
// read's answer; once it ends, the next ask reads again.
func TestShareMemberRead(t *testing.T) {
	c := &waConn{memberReads: map[string]*memberRead{}}
	var reads atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	want := &GroupMembers{Members: []Mention{{Token: "40990000000002"}}}
	read := func() (*GroupMembers, error) {
		if reads.Add(1) == 1 {
			close(started)
		}
		<-release
		return want, nil
	}
	ctx := context.Background()
	type answer struct {
		res *GroupMembers
		err error
	}
	answers := make(chan answer, 2)
	ask := func() {
		res, err := c.shareMemberRead(ctx, "g", read)
		answers <- answer{res, err}
	}
	go ask()
	<-started
	// An ask that gives up waiting leaves the read running.
	gone, cancelGone := context.WithCancel(ctx)
	cancelGone()
	if _, err := c.shareMemberRead(gone, "g", read); err == nil {
		t.Errorf("a cancelled ask got an answer")
	}
	go ask()
	time.Sleep(50 * time.Millisecond)
	close(release)
	for range 2 {
		if a := <-answers; a.err != nil || a.res != want {
			t.Errorf("answer = %+v, %v", a.res, a.err)
		}
	}
	if n := reads.Load(); n != 1 {
		t.Errorf("%d reads for one group at once, want 1", n)
	}
	if res, err := c.shareMemberRead(ctx, "g", read); err != nil || res != want || reads.Load() != 2 {
		t.Errorf("the next ask after the read ended: %+v %v, reads %d", res, err, reads.Load())
	}
}

// An Instagram group lists its members from the chat list already held (nothing asked of Instagram):
// each token is the member's FBID, with the username and name known for it, and the account itself
// marked. A 1:1 chat isn't a group (nil: the bridge answers none); a chat not held yet has no members.
func TestInstagramGroupMembers(t *testing.T) {
	jar, err := buildCookieJar(mtypes.Instagram, map[string]string{"sessionid": "s", "csrftoken": "c", "ds_user_id": "200"})
	if err != nil {
		t.Fatal(err)
	}
	const group, dm = "340282366841710300949128100000000001", "340282366841710300949128100000000002"
	c := &instagramConn{jar: jar, threads: map[string]*igThreadIDs{
		group: {isGroup: true, others: []string{"17841400000000001", "17841400000000002", "17841400000000001", "", "200"}},
		dm:    {others: []string{"17841400000000001"}},
	}, names: map[string]string{"17841400000000001": "Sara Ali", "200": "Leo"}, users: map[string]string{"17841400000000001": "sara.ali", "200": "leo"}}
	ctx := context.Background()
	got, err := c.GroupMembers(ctx, group)
	if err != nil {
		t.Fatal(err)
	}
	want := &GroupMembers{Members: []Mention{
		{Token: "17841400000000001", Handle: "17841400000000001", Name: "Sara Ali", Username: "sara.ali"},
		{Token: "17841400000000002", Handle: "17841400000000002"},
		{Token: "200", Handle: "200", Name: "Leo", Username: "leo", Self: true},
	}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("group = %+v\nwant    %+v", got, want)
	}
	b, _ := json.Marshal(got)
	wantJSON := `{"members":[{"token":"17841400000000001","handle":"17841400000000001","username":"sara.ali","name":"Sara Ali"},{"token":"17841400000000002","handle":"17841400000000002"},{"token":"200","handle":"200","username":"leo","name":"Leo","self":true}],"left":false}`
	if string(b) != wantJSON {
		t.Errorf("wire = %s\nwant   %s", b, wantJSON)
	}
	if got, err := c.GroupMembers(ctx, dm); got != nil || err != nil {
		t.Errorf("1:1 chat = %+v, %v; want nil", got, err)
	}
	if got, err := c.GroupMembers(ctx, "340282366841710300949128100000000003"); err != nil || got == nil || got.Members == nil || len(got.Members) != 0 {
		t.Errorf("unknown chat = %+v, %v; want no members", got, err)
	}
}

// A Messenger group lists its members from the participant rows already held. An encrypted group
// takes the rows under its own id and under every thread key mapped to it. A 1:1 chat answers nil
// (the bridge sends {none:true}); a group with no rows yet answers no members.
func TestMessengerGroupMembers(t *testing.T) {
	c := newTestMessenger(t)
	c.recordThreads(&table.LSTable{
		LSVerifyContactRowExists: []*table.LSVerifyContactRowExists{{ContactId: 101, Name: "Sara Ali"}, {ContactId: 100, Name: "Leo"}},
		LSAddParticipantIdToGroupThread: []*table.LSAddParticipantIdToGroupThread{
			{ThreadKey: 5, ContactId: 100}, {ThreadKey: 5, ContactId: 101}, {ThreadKey: 5, ContactId: 102},
			{ThreadKey: 900, ContactId: 101},
			{ThreadKey: 7, ContactId: 103}, {ThreadKey: 7, ContactId: 101},
			{ThreadKey: 8, ContactId: 104},
		},
		LSUpdateThreadAuthorityAndMappingWithOTIDFromJID: []*table.LSUpdateThreadAuthorityAndMappingWithOTIDFromJID{{ThreadJID: 900, ThreadKey: 7}},
		LSVerifyHybridThreadExists:                       []*table.LSVerifyHybridThreadExists{{ThreadKey: 8, ThreadJID: 900}, {ThreadKey: 9}},
	})
	c.mu.Lock()
	c.threadIsGroup[6] = false
	c.mu.Unlock()
	ctx := context.Background()
	for _, tc := range []struct {
		thread string
		want   *GroupMembers
	}{
		{"5", &GroupMembers{Members: []Mention{
			{Token: "100", Handle: "100", Name: "Leo", Self: true},
			{Token: "101", Handle: "101", Name: "Sara Ali"},
			{Token: "102", Handle: "102"},
		}}},
		{"e2ee:900@g.us", &GroupMembers{Members: []Mention{
			{Token: "101", Handle: "101", Name: "Sara Ali"},
			{Token: "103", Handle: "103"},
			{Token: "104", Handle: "104"},
		}}},
		{"6", nil},
		{"e2ee:101@msgr", nil},
		{"e2ee:abc@g.us", &GroupMembers{Members: []Mention{}}},
		{"e2ee:12@g.us", &GroupMembers{Members: []Mention{}}},
		{"77", &GroupMembers{Members: []Mention{}}},
	} {
		got, err := c.GroupMembers(ctx, tc.thread)
		if err != nil || !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s = %+v, %v\nwant %+v", tc.thread, got, err, tc.want)
		}
	}
	if _, err := c.GroupMembers(ctx, "x"); err == nil {
		t.Errorf("a thread id that isn't one got no error")
	}

	// Over RPC a chat that isn't a group answers {none:true}, a group its members.
	c.b.install(c)
	res, rerr := c.b.GroupMembers(ctx, groupInfoParams{AccountID: "100", ThreadID: "6"})
	if b, _ := json.Marshal(res); rerr != nil || string(b) != `{"none":true}` {
		t.Errorf("1:1 over RPC = %s, %v", b, rerr)
	}
	res, rerr = c.b.GroupMembers(ctx, groupInfoParams{AccountID: "100", ThreadID: "5"})
	if g, ok := res.(*GroupMembers); rerr != nil || !ok || len(g.Members) != 3 {
		t.Errorf("group over RPC = %+v, %v", res, rerr)
	}
}
