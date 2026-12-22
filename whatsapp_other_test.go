package main

import (
	"testing"
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/proto"
)

// Every WhatsApp message type lands as text/media, typed content, activity, nothing, or a named unknown.
func TestClassifyWA(t *testing.T) {
	poll := &waE2E.PollCreationMessage{Name: proto.String("Lunch?"), Options: []*waE2E.PollCreationMessage_Option{{OptionName: proto.String("Yes")}, {OptionName: proto.String("No")}}}
	lat, lng := 25.2, 55.27
	cases := []struct {
		name string
		m    *waE2E.Message
		want func(parsed) bool
	}{
		{"text", &waE2E.Message{Conversation: proto.String("hi")}, func(p parsed) bool { return p.Text == "hi" }},
		{"photo with caption", &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("look")}}, func(p parsed) bool { return len(p.Attach) == 1 && p.Text == "look" }},
		{"poll v1", &waE2E.Message{PollCreationMessage: poll}, func(p parsed) bool {
			return p.Content != nil && p.Content.Kind == "poll" && p.Content.Title == "Lunch?" && len(p.Content.Options) == 2
		}},
		{"poll v4 (wrapped)", &waE2E.Message{PollCreationMessageV4: &waE2E.FutureProofMessage{Message: &waE2E.Message{PollCreationMessage: poll}}}, func(p parsed) bool { return p.Content != nil && p.Content.Kind == "poll" }},
		{"poll v6", &waE2E.Message{PollCreationMessageV6: poll}, func(p parsed) bool { return p.Content != nil && p.Content.Kind == "poll" }},
		{"location", &waE2E.Message{LocationMessage: &waE2E.LocationMessage{Name: proto.String("Office"), DegreesLatitude: &lat, DegreesLongitude: &lng}}, func(p parsed) bool {
			return p.Content != nil && p.Content.Kind == "location" && p.Content.Title == "Office" && *p.Content.Lat == lat
		}},
		{"live location", &waE2E.Message{LiveLocationMessage: &waE2E.LiveLocationMessage{DegreesLatitude: &lat, DegreesLongitude: &lng}}, func(p parsed) bool { return p.Content != nil && p.Content.Live }},
		{"contacts", &waE2E.Message{ContactsArrayMessage: &waE2E.ContactsArrayMessage{DisplayName: proto.String("3 contacts"), Contacts: []*waE2E.ContactMessage{{DisplayName: proto.String("Ava")}, {DisplayName: proto.String("Ben")}, {DisplayName: proto.String("Cy")}}}}, func(p parsed) bool {
			return p.Content != nil && p.Content.Kind == "contact" && len(p.Content.Contacts) == 3 && p.Content.Contacts[0].Name == "Ava"
		}},
		{"contact with its card", &waE2E.Message{ContactMessage: &waE2E.ContactMessage{DisplayName: proto.String("Bader"),
			Vcard: proto.String("BEGIN:VCARD\nVERSION:3.0\nN:;Bader;;;\nFN:Bader\nitem1.TEL;waid=971501234567:+971 50 123 4567\nitem1.X-ABLabel:Mobile\nEMAIL;type=INTERNET:bader@example.com\nEND:VCARD")}}, func(p parsed) bool {
			c := p.Content.Contacts[0]
			return c.Name == "Bader" && len(c.Phones) == 1 && c.Phones[0] == "+971 50 123 4567" && len(c.Emails) == 1 && c.Emails[0] == "bader@example.com"
		}},
		{"event", &waE2E.Message{EventMessage: &waE2E.EventMessage{Name: proto.String("Dinner"), StartTime: proto.Int64(1760000000)}}, func(p parsed) bool {
			return p.Content != nil && p.Content.Kind == "event" && p.Content.StartsAt != nil
		}},
		{"group invite", &waE2E.Message{GroupInviteMessage: &waE2E.GroupInviteMessage{GroupName: proto.String("Padel")}}, func(p parsed) bool { return p.Content != nil && p.Content.Kind == "invite" }},
		{"pin", &waE2E.Message{PinInChatMessage: &waE2E.PinInChatMessage{Type: waE2E.PinInChatMessage_PIN_FOR_ALL.Enum()}}, func(p parsed) bool { return p.Activity != nil && p.Activity.Kind == "pin" }},
		{"unpin", &waE2E.Message{PinInChatMessage: &waE2E.PinInChatMessage{Type: waE2E.PinInChatMessage_UNPIN_FOR_ALL.Enum()}}, func(p parsed) bool { return p.Skip }},
		{"call log, missed", &waE2E.Message{CallLogMesssage: &waE2E.CallLogMessage{CallOutcome: waE2E.CallLogMessage_MISSED.Enum(), IsVideo: proto.Bool(true)}}, func(p parsed) bool {
			return p.Activity != nil && p.Activity.Kind == "call" && p.Activity.Outcome == "missed" && p.Activity.Video
		}},
		{"call log, answered", &waE2E.Message{CallLogMesssage: &waE2E.CallLogMessage{CallOutcome: waE2E.CallLogMessage_CONNECTED.Enum(), DurationSecs: proto.Int64(245)}}, func(p parsed) bool {
			return p.Activity != nil && p.Activity.Outcome == "answered" && p.Activity.DurationS == 245
		}},
		{"disappearing timer", &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_EPHEMERAL_SETTING.Enum(), EphemeralExpiration: proto.Uint32(604800)}}, func(p parsed) bool {
			return p.Activity != nil && p.Activity.Kind == "timer" && p.Activity.Seconds == 604800
		}},
		{"album header", &waE2E.Message{AlbumMessage: &waE2E.AlbumMessage{}}, func(p parsed) bool { return p.Skip }},
		{"poll vote", &waE2E.Message{PollUpdateMessage: &waE2E.PollUpdateMessage{}}, func(p parsed) bool { return p.Skip }},
		{"event RSVP", &waE2E.Message{EncEventResponseMessage: &waE2E.EncEventResponseMessage{}}, func(p parsed) bool { return p.Skip }},
		{"keys only", &waE2E.Message{SenderKeyDistributionMessage: &waE2E.SenderKeyDistributionMessage{}, MessageContextInfo: &waE2E.MessageContextInfo{}}, func(p parsed) bool { return p.Skip }},
		{"unknown type is named", &waE2E.Message{StickerPackMessage: &waE2E.StickerPackMessage{}, MessageContextInfo: &waE2E.MessageContextInfo{}}, func(p parsed) bool {
			return p.Unknown && p.Type == "stickerPackMessage"
		}},
		{"nil", nil, func(p parsed) bool { return p.Skip }},
	}
	for _, c := range cases {
		if p := classifyWA(c.m); !c.want(p) {
			t.Errorf("%s: %+v", c.name, p)
		}
	}
}

// An album's photo is shown; the HD copy or motion of a photo already shown isn't.
func TestHiddenChild(t *testing.T) {
	with := func(at waE2E.MessageAssociation_AssociationType) *waE2E.Message {
		return &waE2E.Message{MessageContextInfo: &waE2E.MessageContextInfo{MessageAssociation: &waE2E.MessageAssociation{AssociationType: at.Enum()}}}
	}
	if waHiddenChild(with(waE2E.MessageAssociation_MEDIA_ALBUM)) {
		t.Error("an album photo must show")
	}
	for _, at := range []waE2E.MessageAssociation_AssociationType{waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD, waE2E.MessageAssociation_HD_VIDEO_DUAL_UPLOAD, waE2E.MessageAssociation_MOTION_PHOTO} {
		if !waHiddenChild(with(at)) {
			t.Errorf("%s must not show twice", at)
		}
	}
}

// A reply can be any type: its reply link and timer are read from whichever content it carries.
func TestAnyContextInfo(t *testing.T) {
	ci := &waE2E.ContextInfo{StanzaID: proto.String("ABC"), Expiration: proto.Uint32(86400)}
	for name, m := range map[string]*waE2E.Message{
		"location": {LocationMessage: &waE2E.LocationMessage{ContextInfo: ci}},
		"poll":     {PollCreationMessage: &waE2E.PollCreationMessage{ContextInfo: ci}},
		"contact":  {ContactMessage: &waE2E.ContactMessage{ContextInfo: ci}},
		"text":     {ExtendedTextMessage: &waE2E.ExtendedTextMessage{ContextInfo: ci}},
	} {
		if got := anyContextInfo(m); got.GetStanzaID() != "ABC" || got.GetExpiration() != 86400 {
			t.Errorf("%s: %+v", name, got)
		}
	}
	if anyContextInfo(&waE2E.Message{Conversation: proto.String("x")}) != nil {
		t.Error("plain text has no context")
	}
}

func TestStubActivity(t *testing.T) {
	if a := stubActivity(waWeb.WebMessageInfo_CALL_MISSED_VIDEO, nil); a == nil || a.Kind != "call" || a.Outcome != "missed" || !a.Video {
		t.Errorf("missed video call: %+v", a)
	}
	if a := stubActivity(waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD, []string{"Ava", "Ben"}); a == nil || a.Text != "Ava and Ben joined the group" {
		t.Errorf("join: %+v", a)
	}
	if a := stubActivity(waWeb.WebMessageInfo_GROUP_CHANGE_SUBJECT, []string{"Padel 🎾"}); a == nil || a.Text != "Group renamed to Padel 🎾" {
		t.Errorf("rename: %+v", a)
	}
	if a := stubActivity(waWeb.WebMessageInfo_E2E_ENCRYPTED, nil); a != nil {
		t.Errorf("encryption notice must be skipped: %+v", a)
	}
}

// A call log has no direction: connected for the whole call with no offer means the phone made it;
// otherwise the outcome tells.
func TestCallLogDirection(t *testing.T) {
	at := *unixTime(1760000000)
	log := func(o waE2E.CallLogMessage_CallOutcome, secs int64) *waE2E.CallLogMessage {
		return &waE2E.CallLogMessage{CallOutcome: o.Enum(), DurationSecs: proto.Int64(secs)}
	}
	up := &waConn{connectedAt: at.Add(-time.Hour)}
	if d := up.callLogDirection(log(waE2E.CallLogMessage_MISSED, 0), at, false); d != "outbound" {
		t.Errorf("connected throughout, no offer: the phone made it, got %s", d)
	}
	if d := up.callLogDirection(log(waE2E.CallLogMessage_MISSED, 0), at, true); d != "inbound" {
		t.Errorf("history, missed: a call to you, got %s", d)
	}
	late := &waConn{connectedAt: at.Add(-time.Minute)}
	if d := late.callLogDirection(log(waE2E.CallLogMessage_SILENCED_UNKNOWN_CALLER, 0), at, false); d != "inbound" {
		t.Errorf("reconnected during the call, silenced: a call to you, got %s", d)
	}
	if d := late.callLogDirection(log(waE2E.CallLogMessage_CONNECTED, 600), at, false); d != "outbound" {
		t.Errorf("reconnected during the call, answered: taken as yours, got %s", d)
	}
	down := &waConn{}
	if d := down.callLogDirection(log(waE2E.CallLogMessage_MISSED, 0), at, false); d != "inbound" {
		t.Errorf("not connected, missed: a call to you, got %s", d)
	}
}

// A contact card in the shapes the apps send: folded lines, a number only in waid, duplicates once.
func TestParseVCard(t *testing.T) {
	c := parseVCard("", "BEGIN:VCARD\r\nFN:Ava\r\n  Lee\r\nTEL;type=CELL;waid=971500000001:\r\nTEL:+44 20 7946 0000\r\nTEL:+44 20 7946 0000\r\nEND:VCARD")
	if c.Name != "Ava Lee" || len(c.Phones) != 2 || c.Phones[0] != "+971500000001" || c.Phones[1] != "+44 20 7946 0000" {
		t.Errorf("%+v", c)
	}
}

// A reply links to the message it answers and carries its words for the quote on the other phone.
func TestReplyContext(t *testing.T) {
	ci := replyContext(sendParams{ReplyToID: "971500000001@s.whatsapp.net/3EB0ABC", ReplyText: "are we still on for Tuesday?"})
	if ci == nil || ci.GetStanzaID() != "3EB0ABC" || ci.GetParticipant() != "971500000001@s.whatsapp.net" ||
		ci.GetQuotedMessage().GetConversation() != "are we still on for Tuesday?" {
		t.Errorf("reply: %+v", ci)
	}
	if replyContext(sendParams{Text: "hi"}) != nil {
		t.Error("a plain message has no reply")
	}
	if replyContext(sendParams{ReplyToID: "not-a-key"}) != nil {
		t.Error("an unreadable key is no reply")
	}
}
