package main

// What the X helper never asks of X: anything that changes the user's account, or that tells X
// what the user did in our app (docs/ANTI_BAN.md, X, T4). Those library calls are not in the code
// at all; this keeps them out, the ones behind an interface seam too.
//
// Three exceptions, held to their exact lines (xNeverBut): accepting a message request, which
// happens only as part of the user's own reply into that request; X Chat's unencrypted send,
// which goes only into a chat X's own data shows no key for (x_chat_send.go route); and the
// user's own Delete of a message, for them only as X's "Delete for you" is (delete_for_me), never
// for everyone.

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The library's and the key service's calls we never make, by name.
var xNeverNames = regexp.MustCompile(`\b(` + strings.Join([]string{
	// the account and its keys
	"Logout", "Register", "Delete", "AddXChatPublicKey", "CreateXChatDMKey", "SetPushNotificationConfig",
	"SetUserDMBlocked",
	// conversations
	"AcceptConversation", "AcceptMessageRequest", "AddParticipants", "AddXChatGroupMembers",
	"RemoveXChatGroupMembers", "SetXChatGroupAdmin", "DeleteConversation", "DeleteXChatConversation",
	"EditXChatGroupAvatar", "EditXChatGroupTitle", "UpdateConversationAvatar", "UpdateConversationName",
	"MuteConversation", "UnmuteConversation", "PinConversation", "UnpinConversation",
	"SendXChatPinConversation", "SendXChatUnpinConversation", "SetXChatConversationTTL",
	// what the user did: read, typing, which chat is open
	"MarkConversationRead", "SendXChatReadReceipt", "SendXChatMarkConversationUnread",
	"SendTypingNotification", "SendXChatTypingNotification", "SetActiveConversation",
	// messages: no reaction, edit or unsend in v1, never a hand-made copy on X Chat, and an
	// unencrypted one or a delete for you only from its one place (xNeverBut)
	"React", "SendXChatReaction", "SendEncryptedEdit", "DeleteMessageForMe", "DeleteXChatMessage",
	"SendUnencryptedMessage", "SendRawEncryptedMessage", "SendXChatPayload",
}, "|") + `)\b`)

// The connector's own methods of those names: they answer without asking X anything.
var xNeverOwn = map[string]bool{
	"func (c *xConn) React(context.Context, reactParams) error {": true,
	"func (c *xConn) Logout(context.Context) error {":             true,
}

// The account changes the helper makes: the accept that the user's own reply into a message
// request needs (x_legacy_send.go legAccept, x_chat_send.go accept), and the user's own delete
// for them only (x_legacy_send.go DeleteForMe, x_chat_send.go deleteForMe: DeleteForAll false is
// part of the line). And the one unencrypted X Chat send (x_chat_send.go send, after route).
// Allowed as these exact lines only, each in its file and each there exactly once: a seam and its
// single call.
var xNeverBut = map[string]string{
	"AcceptConversation(ctx context.Context, conversationID string) error":                                                                                     "x_legacy.go",
	"return struct{}{}, c.leg.AcceptConversation(ctx, conv)":                                                                                                   "x_legacy_send.go",
	"AcceptMessageRequest(ctx context.Context, conv, otherUserID string) (*payload.MessageEvent, error)":                                                       "x_chat.go",
	"return x.lib.AcceptMessageRequest(c, conv, other)":                                                                                                        "x_chat_send.go",
	"SendUnencryptedMessage(ctx context.Context, o twittermeow.SendEncryptedMessageOpts) (*response.SendMessageMutationResponse, error)":                       "x_chat.go",
	"return x.lib.SendUnencryptedMessage(c, opts)":                                                                                                             "x_chat_send.go",
	"DeleteMessageForMe(ctx context.Context, variables *payload.DMMessageDeleteMutationVariables) (*response.DMMessageDeleteMutationResponse, error)":          "x_legacy.go",
	"return c.leg.DeleteMessageForMe(ctx, &payload.DMMessageDeleteMutationVariables{MessageID: id})":                                                           "x_legacy_send.go",
	"DeleteXChatMessage(ctx context.Context, opts twittermeow.DeleteXChatMessageOpts) error":                                                                   "x_chat.go",
	"return struct{}{}, x.lib.DeleteXChatMessage(c, twittermeow.DeleteXChatMessageOpts{ConversationID: conv, SequenceIDs: []string{id}, DeleteForAll: false})": "x_chat_send.go",
}

var xNeverComment = regexp.MustCompile(`(^|[^:"])//.*$`)

// xNeverScan gives the lines of one source that name a call we never make ("line: text"), and
// counts in met the allowed lines (xNeverBut) it finds in their own file.
func xNeverScan(file, src string, met map[string]int) []string {
	var hits []string
	for i, line := range strings.Split(src, "\n") {
		trim := strings.TrimSpace(line)
		if xNeverOwn[trim] {
			continue
		}
		if f, ok := xNeverBut[trim]; ok && f == file {
			met[trim]++
			continue
		}
		code := xNeverComment.ReplaceAllString(line, "$1")
		if xNeverNames.MatchString(code) {
			hits = append(hits, strings.TrimSpace(line)+" (line "+itoa(i+1)+")")
		}
	}
	return hits
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

func TestXNeverChangesTheAccount(t *testing.T) {
	// The scan itself: a call is found, through a seam too; a comment and a longer name are not.
	for src, want := range map[string]int{
		"\treturn c.client.Logout(ctx)\n":                               1,
		"\tLogout(ctx context.Context) error\n":                         1,
		"\t_ = x.lib.SendXChatReadReceipt(ctx, conv, seq)\n":            1,
		"\terr := jb.Register(ctx, pin, secret, info, 20)\n":            1,
		"\tu := \"https://x.com\"; _ = c.leg.MarkConversationRead(q)\n": 1,
		"// We never call Logout or Register.\n":                        0,
		"\tc.Stop() // not X's Logout\n":                                0,
		"\tcase *types.MessageDelete, *types.MessageReactionCreate:\n":  0,
		"\treturn cl.CheckRegistration(ctx)\n":                          0,
		"func (c *xConn) Logout(context.Context) error {\n":             0,
	} {
		if got := xNeverScan("x.go", src, map[string]int{}); len(got) != want {
			t.Fatalf("scan of %q: %d hits, want %d (%v)", src, len(got), want, got)
		}
	}
	// The exception is its exact line in its own file, and nothing near it.
	for line, file := range xNeverBut {
		met := map[string]int{}
		if got := xNeverScan(file, "\t"+line+"\n", met); len(got) != 0 || met[line] != 1 {
			t.Fatalf("allowed line %q in %s: hits %v, met %d", line, file, got, met[line])
		}
		if got := xNeverScan("x.go", "\t"+line+"\n", met); len(got) != 1 {
			t.Fatalf("allowed line %q in another file: %d hits, want 1", line, len(got))
		}
	}
	for _, src := range []string{
		"\t_ = c.leg.AcceptConversation(ctx, conv)\n",
		"\treturn struct{}{}, c.leg.AcceptConversation(ctx, other)\n",
		"\t_, err := x.lib.AcceptMessageRequest(ctx, conv, user)\n",
		"\treturn x.lib.AcceptMessageRequest(c, conv, user)\n",
		"\t_, _ = x.lib.SendUnencryptedMessage(c, opts)\n",
		"\treturn x.lib.SendUnencryptedMessage(ctx, o)\n",
		"\treturn struct{}{}, x.lib.DeleteXChatMessage(c, twittermeow.DeleteXChatMessageOpts{ConversationID: conv, SequenceIDs: []string{id}, DeleteForAll: true})\n",
		"\treturn struct{}{}, x.lib.DeleteXChatMessage(c, twittermeow.DeleteXChatMessageOpts{ConversationID: conv, SequenceIDs: []string{id}})\n",
		"\treturn c.leg.DeleteMessageForMe(ctx, &payload.DMMessageDeleteMutationVariables{MessageID: other})\n",
		"\t_, _ = c.leg.DeleteMessageForMe(ctx, v)\n",
	} {
		for _, file := range []string{"x_legacy_send.go", "x_chat_send.go"} {
			if got := xNeverScan(file, src, map[string]int{}); len(got) != 1 {
				t.Fatalf("scan of %q as %s: %d hits, want 1", src, file, len(got))
			}
		}
	}

	files, err := filepath.Glob("x*.go")
	if err != nil {
		t.Fatal(err)
	}
	read, met := 0, map[string]int{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		raw, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		read++
		for _, hit := range xNeverScan(f, string(raw), met) {
			t.Errorf("%s names a call the helper never makes: %s", f, hit)
		}
	}
	for line, file := range xNeverBut {
		if met[line] != 1 {
			t.Errorf("%s: the allowed line %q is there %d times, want exactly once", file, line, met[line])
		}
	}
	// x.go, x_keys.go, x_ids.go, x_legacy.go, x_legacy_send.go, x_convert.go, x_convert_attach.go,
	// x_media.go, x_chat.go, x_chat_send.go, x_chat_media.go.
	if read < 11 {
		t.Fatalf("only %d X source files read; run from the helper's folder", read)
	}
}
