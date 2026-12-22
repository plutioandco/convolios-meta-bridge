package main

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waAdv"
	watypes "go.mau.fi/whatsmeow/types"
)

// The session store has one connection. Reading the stored mutes must give it back before any
// chat's id is looked up: with the rows still open, the lookup waited on its own read and held the
// id cache's lock, so the whole account stood still for two minutes at every start.
func TestStoredMutesFreeTheStoreBeforeLookups(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	path := filepath.Join(t.TempDir(), "wa.db")
	container, err := openSessionStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	own := watypes.NewJID("971500000001", watypes.DefaultUserServer)
	own.Device = 3
	dev := container.NewDevice()
	dev.ID = &own
	dev.Account = &waAdv.ADVSignedDeviceIdentity{Details: []byte{1}, AccountSignature: make([]byte, 64), AccountSignatureKey: make([]byte, 32), DeviceSignature: make([]byte, 64)}
	if err := dev.Save(ctx); err != nil {
		t.Fatal(err)
	}
	withLID := watypes.NewJID("971500000002", watypes.DefaultUserServer)
	noLID := watypes.NewJID("971500000003", watypes.DefaultUserServer)
	group := watypes.NewJID("120363000000000001", watypes.GroupServer)
	for chat, until := range map[watypes.JID]time.Time{withLID: time.Unix(1900000000, 0), noLID: {}, group: {}} {
		if err := dev.ChatSettings.PutMutedUntil(ctx, chat, until); err != nil {
			t.Fatal(err)
		}
	}
	lid := watypes.NewJID("40990000000001", watypes.HiddenUserServer)
	if err := dev.LIDs.PutLIDMapping(ctx, lid, withLID); err != nil {
		t.Fatal(err)
	}
	// Opened again, as at every start: nothing about these ids is in memory yet, so each lookup reads the store.
	storeDBs.Delete(container)
	if err := container.Close(); err != nil {
		t.Fatal(err)
	}
	container, err = openSessionStore(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	defer container.Close()
	defer storeDBs.Delete(container)
	v, _ := storeDBs.Load(container)
	db := v.(*sql.DB)

	mutes, err := storedMutes(ctx, db, own.String())
	if err != nil {
		t.Fatal(err)
	}
	if len(mutes) != 3 {
		t.Fatalf("storedMutes gave %d chats, want 3", len(mutes))
	}
	if n := db.Stats().InUse; n != 0 {
		t.Fatalf("storedMutes left %d connection(s) in use; the store has only one", n)
	}
	muted := 0
	for _, m := range mutes {
		if m.until != 0 {
			muted++
		}
		if m.chat.Server != watypes.DefaultUserServer {
			continue
		}
		look, done := context.WithTimeout(ctx, 3*time.Second)
		got, err := container.LIDMap.GetLIDForPN(look, m.chat)
		done()
		if err != nil {
			t.Fatalf("lookup of %s after reading the mutes: %v", m.chat, err)
		}
		if m.chat.User == withLID.User && got.User != lid.User {
			t.Errorf("lookup of %s = %q, want %q", m.chat, got.User, lid.User)
		}
		if m.chat.User == noLID.User && !got.IsEmpty() {
			t.Errorf("lookup of %s = %q, want none", m.chat, got.User)
		}
	}
	if muted != 1 {
		t.Errorf("muted chats = %d, want 1", muted)
	}
}
