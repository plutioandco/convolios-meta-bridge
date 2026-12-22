package main

// X's key store and the file export_store hands the server to seal (x-<account_id>.json).
//
// What it keeps: the per-conversation X Chat keys the library unwraps (by key version, plus the
// versions known not to be wrapped for our key pair, plus the per-conversation send token), the
// cached X web session (so a restart doesn't load x.com/messages again within the library's
// 24 h / 48 h limits) and the account's public profile (so a resume on that session can still
// answer its name and picture). What it never keeps: the account's own keys (they arrive in
// the `keys` param and live in memory only), cookies, the passcode.
//
// Conversation ids are stored under OUR thread id (legacy form, x.go xThreadID), so a key the
// library files under "a:b" or "g123" is the same entry the legacy transport's "a-b" / "123"
// would find. Every method mirrors the reference store (connector/keystore.go).

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

const (
	xStoreFormat = 1
	// The library's own limits for reusing a saved web session (connector/client.go:135-136).
	xSessionMaxSinceSave = 24 * time.Hour
	xSessionMaxSinceInit = 48 * time.Hour
)

// xKeys is the account's own X Chat key pair, as the server keeps it (CONTRACT.md §2 XKeys).
// secret_key decrypts conversation keys, signing_key signs our messages.
type xKeys struct {
	SecretKey         string `json:"secret_key"`
	SigningKey        string `json:"signing_key"`
	SigningKeyVersion string `json:"signing_key_version"`
}

type xKeyData struct {
	Key       []byte     `json:"key"`
	CreatedAt time.Time  `json:"created_at"`
	ExpiresAt *time.Time `json:"expires_at,omitempty"`
}

// xConvKeys is one conversation's keys. NotForUs maps a key version to the signing key
// version it was found not to be wrapped for (re-checked once our key version changes).
type xConvKeys struct {
	Keys     map[string]*xKeyData `json:"keys,omitempty"`
	NotForUs map[string]string    `json:"not_for_us,omitempty"`
	Token    string               `json:"token,omitempty"`
}

// xProfile is the account's public face, kept for resumes that reuse the cached session.
type xProfile struct {
	Username  string `json:"username,omitempty"`
	Name      string `json:"name,omitempty"`
	AvatarURL string `json:"avatar_url,omitempty"`
}

type xStoreFile struct {
	V       int                        `json:"v"`
	Account string                     `json:"account"`
	Profile *xProfile                  `json:"profile,omitempty"`
	Convs   map[string]*xConvKeys      `json:"convs,omitempty"`
	Session *twittermeow.CachedSession `json:"session,omitempty"`
}

// xStore implements crypto.KeyStore for one account.
type xStore struct {
	mu      sync.RWMutex
	account string
	convs   map[string]*xConvKeys
	profile xProfile
	// saved is the cached session read from the file (resume decides whether to reuse it).
	saved *twittermeow.CachedSession
	// own is the account's key pair: memory only, never exported.
	own *crypto.SigningKeyPair
}

var _ crypto.KeyStore = (*xStore)(nil)

func newXStore(account string) *xStore {
	return &xStore{account: account, convs: map[string]*xConvKeys{}}
}

func xStoreName(account string) string { return "x-" + account + ".json" }

// loadXStore reads <dataDir>/<name> for this account. Missing, unreadable, garbled or another
// account's file all mean "start empty" (CONTRACT.md §2 export_store); the second value says
// why, for the log.
func loadXStore(dataDir, name, account string) (*xStore, string) {
	s := newXStore(account)
	if name == "" {
		return s, ""
	}
	if name != filepath.Base(name) || strings.ContainsAny(name, `/\`) || name == "." || name == ".." {
		return s, "store name is not a plain file name"
	}
	raw, err := os.ReadFile(filepath.Join(dataDir, name))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, "no saved store"
		}
		return s, "saved store unreadable"
	}
	if why := s.importJSON(raw); why != "" {
		return newXStore(account), why
	}
	return s, ""
}

func (s *xStore) importJSON(raw []byte) string {
	var f xStoreFile
	if err := json.Unmarshal(raw, &f); err != nil {
		return "saved store garbled"
	}
	if f.V != xStoreFormat {
		return "saved store has an unknown format"
	}
	if s.account != "" && f.Account != s.account {
		return "saved store belongs to another account"
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, ck := range f.Convs {
		tid := xThreadID(id)
		if ck == nil || !xValidThread(tid) {
			continue
		}
		s.convs[tid] = ck
	}
	if f.Profile != nil {
		s.profile = *f.Profile
	}
	s.saved = f.Session
	return ""
}

// export is the file for export_store: nil when there is nothing worth keeping. sess is the
// client's live session (nil before the first page load); it is copied, never shared.
func (s *xStore) export(sess *twittermeow.CachedSession, now time.Time) ([]byte, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f := xStoreFile{V: xStoreFormat, Account: s.account}
	if len(s.convs) > 0 {
		f.Convs = s.convs
	}
	if sess != nil && !sess.InitializedAt.IsZero() {
		cp := *sess
		cp.LastSaved = now
		f.Session = &cp
	}
	if s.profile != (xProfile{}) {
		p := s.profile
		f.Profile = &p
	}
	if f.Convs == nil && f.Session == nil {
		return nil, nil
	}
	return json.Marshal(f)
}

// usableSession returns the saved session when the library's rule allows reusing it
// (connector/client.go:236-240): saved within 24 h, initialised within 48 h, same cache version.
func (s *xStore) usableSession(now time.Time) *twittermeow.CachedSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess := s.saved
	if sess == nil || sess.CacheVersion != twittermeow.CurrentCacheVersion ||
		!sess.LastSaved.Add(xSessionMaxSinceSave).After(now) || !sess.InitializedAt.Add(xSessionMaxSinceInit).After(now) {
		return nil
	}
	cp := *sess
	return &cp
}

// staleSession is the saved session whatever its age (same cache version only): the reference
// connects on it when the page load meets a Cloudflare challenge (connector/client.go:268-275).
func (s *xStore) staleSession() *twittermeow.CachedSession {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.saved == nil || s.saved.CacheVersion != twittermeow.CurrentCacheVersion {
		return nil
	}
	cp := *s.saved
	return &cp
}

// savedCursor is the polling cursor of the saved session, carried over a fresh page load
// (connector/client.go:255-258).
func (s *xStore) savedCursor() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.saved == nil {
		return ""
	}
	return s.saved.PollingCursor
}

func (s *xStore) setProfile(p xProfile) {
	s.mu.Lock()
	s.profile = p
	s.mu.Unlock()
}

func (s *xStore) getProfile() xProfile {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.profile
}

// setOwnKeys installs the account's key pair (nil clears it). A pair that doesn't parse is
// refused, and the caller treats the account as keyless.
func (s *xStore) setOwnKeys(k *xKeys) error {
	if k == nil || (k.SecretKey == "" && k.SigningKey == "") {
		s.mu.Lock()
		s.own = nil
		s.mu.Unlock()
		return nil
	}
	if k.SecretKey == "" || k.SigningKey == "" || k.SigningKeyVersion == "" {
		return errors.New("incomplete X Chat keys")
	}
	pair, err := crypto.LoadSigningKeyPair(s.account, k.SigningKeyVersion, k.SigningKey, k.SecretKey)
	if err != nil || pair.SigningKey == nil || pair.DecryptKey == nil {
		// The parse error never carries the key itself, but there is nothing to add to it.
		return errors.New("X Chat keys don't parse")
	}
	s.mu.Lock()
	s.own = pair
	s.mu.Unlock()
	return nil
}

func (s *xStore) hasOwnKeys() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.own != nil
}

func (s *xStore) ownVersion() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.own == nil {
		return ""
	}
	return s.own.KeyVersion
}

// ownKeys is the pair as the server keeps it (echoed in the login result when ready).
func (s *xStore) ownKeys() *xKeys {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.own == nil {
		return nil
	}
	return &xKeys{SecretKey: s.own.DecryptKeyB64, SigningKey: s.own.SigningKeyB64, SigningKeyVersion: s.own.KeyVersion}
}

// hasConvKey says whether any key is held for this conversation (either id form).
func (s *xStore) hasConvKey(conv string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.convs[xThreadID(conv)]
	return ck != nil && len(ck.Keys) > 0
}

// hasKeyNotForUs says whether X has a key for this conversation that is not sealed to the keys
// we hold (either id form): the chat is encrypted and we can't open it.
func (s *xStore) hasKeyNotForUs(conv string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.convs[xThreadID(conv)]
	return ck != nil && len(ck.NotForUs) > 0
}

// isXChatConv says whether this conversation is known to be on X Chat: a key, a not-for-us
// mark or a conversation token is held for it (a token alone: X Chat carries the chat, encrypted
// or not). The reference decides the same way from keys or token (connector/dbmeta.go:72-74).
func (s *xStore) isXChatConv(conv string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.convs[xThreadID(conv)]
	return ck != nil && (len(ck.Keys) > 0 || len(ck.NotForUs) > 0 || ck.Token != "")
}

func (s *xStore) conv(id string, create bool) *xConvKeys {
	tid := xThreadID(id)
	ck := s.convs[tid]
	if ck == nil && create {
		ck = &xConvKeys{}
		s.convs[tid] = ck
	}
	return ck
}

func (s *xStore) ownVersionLocked() string {
	if s.own == nil {
		return ""
	}
	return s.own.KeyVersion
}

// ─── crypto.KeyStore ───────────────────────────────────────────────────────

func (s *xStore) GetConversationKey(_ context.Context, conversationID, keyVersion string) (*crypto.ConversationKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.conv(conversationID, false)
	if ck == nil {
		return nil, crypto.ErrKeyNotFound
	}
	d, ok := ck.Keys[keyVersion]
	if !ok || d == nil {
		if v, nf := ck.NotForUs[keyVersion]; nf && v == s.ownVersionLocked() {
			return nil, crypto.ErrKeyNotForUs
		}
		return nil, crypto.ErrKeyNotFound
	}
	return &crypto.ConversationKey{ConversationID: conversationID, KeyVersion: keyVersion,
		Key: append([]byte(nil), d.Key...), CreatedAt: d.CreatedAt, ExpiresAt: d.ExpiresAt}, nil
}

func (s *xStore) PutConversationKey(_ context.Context, key *crypto.ConversationKey) error {
	if key == nil {
		return errors.New("conversation key cannot be nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ck := s.conv(key.ConversationID, true)
	if ck.Keys == nil {
		ck.Keys = map[string]*xKeyData{}
	}
	ck.Keys[key.KeyVersion] = &xKeyData{Key: append([]byte(nil), key.Key...), CreatedAt: key.CreatedAt, ExpiresAt: key.ExpiresAt}
	return nil
}

func (s *xStore) PutConversationKeyNotForUs(_ context.Context, conversationID, keyVersion string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	ck := s.conv(conversationID, true)
	own := s.ownVersionLocked()
	if v, ok := ck.NotForUs[keyVersion]; ok && v == own {
		return nil
	}
	if ck.NotForUs == nil {
		ck.NotForUs = map[string]string{}
	}
	ck.NotForUs[keyVersion] = own
	return nil
}

func (s *xStore) DeleteConversationKey(_ context.Context, conversationID, keyVersion string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ck := s.conv(conversationID, false); ck != nil {
		delete(ck.Keys, keyVersion)
	}
	return nil
}

func (s *xStore) GetLatestConversationKey(_ context.Context, conversationID string) (*crypto.ConversationKey, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.conv(conversationID, false)
	if ck == nil {
		return nil, crypto.ErrKeyNotFound
	}
	var best string
	var bd *xKeyData
	for v, d := range ck.Keys {
		if d != nil && (bd == nil || methods.CompareSnowflake(v, best) > 0) {
			best, bd = v, d
		}
	}
	if bd == nil {
		return nil, crypto.ErrKeyNotFound
	}
	return &crypto.ConversationKey{ConversationID: conversationID, KeyVersion: best,
		Key: append([]byte(nil), bd.Key...), CreatedAt: bd.CreatedAt, ExpiresAt: bd.ExpiresAt}, nil
}

func (s *xStore) GetOwnSigningKey(context.Context) (*crypto.SigningKeyPair, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.own == nil {
		return nil, crypto.ErrKeyNotFound
	}
	cp := *s.own
	return &cp, nil
}

// PutOwnSigningKey is refused: we never create or replace the account's keys (CONTRACT.md §0).
// Only the library's key bootstrap calls it, and we never call that.
func (s *xStore) PutOwnSigningKey(context.Context, *crypto.SigningKeyPair) error {
	return errors.New("own keys are not replaced here")
}

func (s *xStore) GetPublicKey(context.Context, string, string) (*crypto.PublicKeyInfo, error) {
	return nil, crypto.ErrKeyNotFound
}

func (s *xStore) PutPublicKey(context.Context, *crypto.PublicKeyInfo) error { return nil }

func (s *xStore) GetConversationToken(_ context.Context, conversationID string) (string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	ck := s.conv(conversationID, false)
	if ck == nil || ck.Token == "" {
		return "", crypto.ErrKeyNotFound
	}
	return ck.Token, nil
}

func (s *xStore) PutConversationToken(_ context.Context, conversationID, token string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conv(conversationID, true).Token = token
	return nil
}
