package main

import (
	"encoding/base64"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-meta/pkg/messagix/table"
	"go.mau.fi/whatsmeow/proto/waArmadilloApplication"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	watypes "go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestMessageExpiry(t *testing.T) {
	sent := time.Date(2026, 10, 4, 12, 0, 0, 0, time.UTC)
	if messageExpiry(sent, 0, false, nil) != nil {
		t.Fatal("an ordinary message never expires")
	}
	if got := messageExpiry(sent, 7*86400, true, nil); !got.Equal(sent.Add(7 * 24 * time.Hour)) {
		t.Fatalf("its own timer: %v", got)
	}
	if got := messageExpiry(sent, 0, true, nil); !got.Equal(sent.Add(24 * time.Hour)) {
		t.Fatalf("disappearing but timer unknown: the shortest timer: %v", got)
	}
	switchedOn := sent.Add(-time.Hour)
	if got := messageExpiry(sent, 0, false, &histExpiry{chatTimer: 90 * 86400, settingAt: switchedOn}); !got.Equal(sent.Add(90 * 24 * time.Hour)) {
		t.Fatalf("history after the timer was set: the chat's timer applies: %v", got)
	}
	if messageExpiry(sent, 0, false, &histExpiry{chatTimer: 7 * 86400, settingAt: sent.Add(24 * time.Hour)}) != nil {
		t.Fatal("history from before the timer was switched on never expires")
	}
	if got := messageExpiry(sent, 0, true, &histExpiry{chatTimer: 86400, settingAt: sent.Add(24 * time.Hour)}); !got.Equal(sent.Add(24 * time.Hour)) {
		t.Fatalf("history that was disappearing under an earlier setting, timer unreadable: the shortest timer: %v", got)
	}
	page := sent.Add(48 * time.Hour)
	if got := messageExpiry(sent, 7*86400, true, &histExpiry{at: &page}); !got.Equal(page) {
		t.Fatalf("the history page's own expiry wins: %v", got)
	}
	if messageExpiry(sent, 7*86400, true, &histExpiry{kept: true, at: &page}) != nil {
		t.Fatal("kept in chat: never expires")
	}
}

func TestUpTo(t *testing.T) {
	at := time.Date(2026, 10, 6, 9, 0, 0, 0, time.UTC)
	if got := upTo(1_700_000_000, at); got.Unix() != 1_700_000_000 {
		t.Fatalf("the clear's own last-message time: %v", got)
	}
	if got := upTo(0, at); !got.Equal(at) {
		t.Fatalf("no range: the action's time: %v", got)
	}
}

func TestMediaRefKeepsNoQuoteOrThumbnail(t *testing.T) {
	m := &waE2E.Message{ImageMessage: &waE2E.ImageMessage{
		URL: proto.String("https://mmg.whatsapp.net/x"), DirectPath: proto.String("/v/t62/x"), MediaKey: []byte{1, 2, 3},
		Mimetype: proto.String("image/jpeg"), FileLength: proto.Uint64(10), JPEGThumbnail: []byte("THUMB"),
		Caption:     proto.String("my caption"),
		ContextInfo: &waE2E.ContextInfo{StanzaID: proto.String("Q1"), QuotedMessage: &waE2E.Message{Conversation: proto.String("the quoted secret")}},
	}}
	a, ok := waAttachment(m)
	if !ok {
		t.Fatal("an image is media")
	}
	raw, _ := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(a.MediaRef, "wa:image:"))
	var back waE2E.ImageMessage
	if err := proto.Unmarshal(raw, &back); err != nil {
		t.Fatal(err)
	}
	if back.GetDirectPath() != "/v/t62/x" || len(back.GetMediaKey()) != 3 || back.GetMimetype() != "image/jpeg" {
		t.Fatal("the ref keeps what download needs")
	}
	if back.ContextInfo != nil || back.JPEGThumbnail != nil || back.Caption != nil {
		t.Fatal("the ref holds no quoted message, thumbnail or caption")
	}
	if strings.Contains(string(raw), "the quoted secret") || strings.Contains(string(raw), "THUMB") {
		t.Fatal("no copy of another message inside the ref")
	}
	if m.ImageMessage.ContextInfo == nil || a.Caption != "my caption" {
		t.Fatal("the original message and the shown caption are untouched")
	}
}

// A Messenger chat deleted on the phone erases it here too (PRIVACY_PLAN §3, U4). messagix reports
// it as LSDeleteThread; until 2026-10-08 nothing read that field, so the chat stayed.
func TestMessengerThreadDeleteErases(t *testing.T) {
	at := time.Date(2026, 10, 8, 9, 30, 0, 0, time.UTC)
	got := threadDeletes(&table.LSTable{LSDeleteThread: []*table.LSDeleteThread{
		{ThreadKey: 1234567890123}, {ThreadKey: 0}, nil,
	}}, at)
	if len(got) != 1 {
		t.Fatalf("expected one delete (a thread key of 0 and a nil row are not deletes), got %d", len(got))
	}
	if got[0].ThreadID != "1234567890123" || !got[0].Deleted {
		t.Fatalf("wrong delete: %+v", got[0])
	}
	if got[0].UpTo == nil || !got[0].UpTo.Equal(at) {
		t.Fatal("a thread delete must be bounded by when we heard it, so a later message survives")
	}
	if threadDeletes(nil, at) != nil || threadDeletes(&table.LSTable{}, at) != nil {
		t.Fatal("no delete in the table means no event")
	}
}

// A view-once photo or video in an encrypted Messenger chat is a marker: no media, no caption, nothing to
// fetch later (PRIVACY_PLAN U3). Messenger sends one two ways: wrapped as view-once, or from its camera, to be
// seen once or once more. A camera photo sent to keep in the chat, and an ordinary photo, come as before.
func TestMessengerViewOnceIsAMarker(t *testing.T) {
	transport := &waMediaTransport.WAMediaTransport{
		Integral:  &waMediaTransport.WAMediaTransport_Integral{DirectPath: proto.String("/v/t62/x"), MediaKey: []byte{1, 2, 3}},
		Ancillary: &waMediaTransport.WAMediaTransport_Ancillary{FileLength: proto.Uint64(10), Mimetype: proto.String("image/jpeg")},
	}
	photo := &waMediaTransport.ImageTransport{Integral: &waMediaTransport.ImageTransport_Integral{Transport: transport}}
	film := &waMediaTransport.VideoTransport{Integral: &waMediaTransport.VideoTransport_Integral{Transport: transport}}
	caption := &waCommon.MessageText{Text: proto.String("for your eyes only @101@msgr"), MentionedJID: []string{"101@msgr"}}
	image := &waConsumerApplication.ConsumerApplication_ImageMessage{Caption: caption}
	video := &waConsumerApplication.ConsumerApplication_VideoMessage{Caption: caption}
	if image.Set(photo) != nil || video.Set(film) != nil {
		t.Fatal("the test's own photo and video")
	}

	them := watypes.NewJID("100000000000002", watypes.MessengerServer)
	n := 0
	at := func(m *events.FBMessage) *events.FBMessage {
		n++
		m.Info = watypes.MessageInfo{MessageSource: watypes.MessageSource{Chat: them, Sender: them}, ID: "M" + strconv.Itoa(n), Timestamp: time.Now()}
		return m
	}
	consumer := func(c waConsumerApplication.ConsumerApplication_Content_Content) *events.FBMessage {
		return at(&events.FBMessage{Message: &waConsumerApplication.ConsumerApplication{Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{Content: &waConsumerApplication.ConsumerApplication_Content{Content: c}}}}})
	}
	camera := func(kind *waArmadilloApplication.Armadillo_Content_RavenMessage_EphemeralType, isVideo bool) *events.FBMessage {
		r := &waArmadilloApplication.Armadillo_Content_RavenMessage{EphemeralType: kind}
		var err error
		if isVideo {
			err = r.SetVideoMessage(film)
		} else {
			err = r.SetImageMessage(photo)
		}
		if err != nil {
			t.Fatal("the test's own camera photo")
		}
		return at(&events.FBMessage{Message: &waArmadilloApplication.Armadillo{Payload: &waArmadilloApplication.Armadillo_Payload{
			Payload: &waArmadilloApplication.Armadillo_Payload_Content{Content: &waArmadilloApplication.Armadillo_Content{
				Content: &waArmadilloApplication.Armadillo_Content_RavenMessage_{RavenMessage: r}}}}}})
	}
	onceMore := waArmadilloApplication.Armadillo_Content_RavenMessage_ALLOW_REPLAY.Enum()
	kept := waArmadilloApplication.Armadillo_Content_RavenMessage_KEEP_IN_CHAT.Enum()
	wrapped := func(v *waConsumerApplication.ConsumerApplication_ViewOnceMessage) *waConsumerApplication.ConsumerApplication_Content_ViewOnceMessage {
		return &waConsumerApplication.ConsumerApplication_Content_ViewOnceMessage{ViewOnceMessage: v}
	}
	onceImage := wrapped(&waConsumerApplication.ConsumerApplication_ViewOnceMessage{ViewOnceContent: &waConsumerApplication.ConsumerApplication_ViewOnceMessage_ImageMessage{ImageMessage: image}})
	onceVideo := wrapped(&waConsumerApplication.ConsumerApplication_ViewOnceMessage{ViewOnceContent: &waConsumerApplication.ConsumerApplication_ViewOnceMessage_VideoMessage{VideoMessage: video}})

	b := NewBridge(t.TempDir())
	var got []Message
	b.SetNotifier(func(_ string, params any) {
		if p, ok := params.(map[string]any); ok && p["type"] == EvMessage {
			got = append(got, p["payload"].(Message))
		}
	})
	c := &messengerConn{b: b, accountID: "100000000000001"}
	sent := func(evt *events.FBMessage) (Message, string) {
		got = nil
		c.emitE2EE(evt)
		if len(got) != 1 {
			t.Fatalf("one message in, %d out", len(got))
		}
		raw, _ := json.Marshal(got[0])
		return got[0], string(raw)
	}

	for _, tc := range []struct {
		name string
		evt  *events.FBMessage
	}{
		{"a view-once photo", consumer(onceImage)},
		{"a view-once video", consumer(onceVideo)},
		{"a camera photo to see once", camera(nil, false)},
		{"a camera video to see once more", camera(onceMore, true)},
	} {
		m, raw := sent(tc.evt)
		if m.Unsupported != "messenger_view_once" || m.BodyText != "" || len(m.Attach) != 0 || m.Content != nil ||
			strings.Contains(raw, "fbe2ee:") || strings.Contains(raw, "eyes only") {
			t.Errorf("%s: want the marker alone, got %s", tc.name, raw)
		}
		// Who it's with stays, so the marker lands in their conversation.
		if m.ThreadID != e2eeThreadPrefix+them.String() || !m.Encrypted || m.OtherParty == nil || m.OtherParty.Handle != them.User {
			t.Errorf("%s: the marker has lost its conversation: %s", tc.name, raw)
		}
	}
	// Nothing hands out a view-once photo's media, whoever asks.
	if a, text, ok := e2eeAttachment(&waConsumerApplication.ConsumerApplication_Content{Content: onceImage}); ok || text != "" || a.MediaRef != "" {
		t.Errorf("a view-once photo read as an attachment: %+v %q", a, text)
	}

	for _, tc := range []struct {
		name, kind, words string
		evt               *events.FBMessage
	}{
		{"a camera photo kept in the chat", "image", "", camera(kept, false)},
		{"a camera video kept in the chat", "video", "", camera(kept, true)},
		{"an ordinary photo", "image", "for your eyes only @101", consumer(&waConsumerApplication.ConsumerApplication_Content_ImageMessage{ImageMessage: image})},
		{"an ordinary video", "video", "for your eyes only @101", consumer(&waConsumerApplication.ConsumerApplication_Content_VideoMessage{VideoMessage: video})},
	} {
		m, raw := sent(tc.evt)
		if m.Unsupported != "" || len(m.Attach) != 1 || m.Attach[0].Kind != tc.kind || !strings.HasPrefix(m.Attach[0].MediaRef, "fbe2ee:") || m.BodyText != tc.words {
			t.Errorf("%s: want it as before, got %s", tc.name, raw)
		}
	}
}
