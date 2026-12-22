package main

import (
	"testing"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

func TestBusinessMessagesReadAsText(t *testing.T) {
	cases := []struct {
		name string
		msg  *waE2E.Message
		want string
	}{
		{"quick-reply buttons (the consultancy's 'shall I check slots?')", &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			Body:   &waE2E.InteractiveMessage_Body{Text: proto.String("Would you like me to check the earliest slots?")},
			Footer: &waE2E.InteractiveMessage_Footer{Text: proto.String("Visa Desk")},
			InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
					{Name: proto.String("quick_reply"), ButtonParamsJSON: proto.String(`{"display_text":"Yes","id":"y"}`)},
					{Name: proto.String("quick_reply"), ButtonParamsJSON: proto.String(`{"display_text":"No","id":"n"}`)},
				}}}}},
			"Would you like me to check the earliest slots?\nVisa Desk\nYes · No"},
		{"link, call and copy-code buttons show where they lead", &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			Header: &waE2E.InteractiveMessage_Header{Title: proto.String("Your advisor is ready")},
			Body:   &waE2E.InteractiveMessage_Body{Text: proto.String("Join at 11:00")},
			InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
					{Name: proto.String("cta_url"), ButtonParamsJSON: proto.String(`{"display_text":"Join call","url":"https://meet.example.com/abc"}`)},
					{Name: proto.String("cta_call"), ButtonParamsJSON: proto.String(`{"display_text":"Call us","phone_number":"+12025550123"}`)},
					{Name: proto.String("cta_copy"), ButtonParamsJSON: proto.String(`{"display_text":"Copy code","copy_code":"4821"}`)},
				}}}}},
			"Your advisor is ready\nJoin at 11:00\nJoin call https://meet.example.com/abc · Call us +12025550123 · Copy code 4821"},
		{"a menu button lists its rows", &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{
			Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Pick a slot")},
			InteractiveMessage: &waE2E.InteractiveMessage_NativeFlowMessage_{NativeFlowMessage: &waE2E.InteractiveMessage_NativeFlowMessage{
				Buttons: []*waE2E.InteractiveMessage_NativeFlowMessage_NativeFlowButton{
					{Name: proto.String("single_select"), ButtonParamsJSON: proto.String(`{"title":"Slots","sections":[{"title":"This week","rows":[{"title":"Tue 11:00","id":"1"},{"title":"Wed 10:00","id":"2"}]}]}`)},
				}}}}},
			"Pick a slot\nTue 11:00 · Wed 10:00"},
		{"template with URL and call buttons", &waE2E.Message{TemplateMessage: &waE2E.TemplateMessage{
			HydratedTemplate: &waE2E.TemplateMessage_HydratedFourRowTemplate{
				Title:               &waE2E.TemplateMessage_HydratedFourRowTemplate_HydratedTitleText{HydratedTitleText: "Booking confirmed"},
				HydratedContentText: proto.String("Tuesday 29 September, 11:00"),
				HydratedFooterText:  proto.String("Reply STOP to opt out"),
				HydratedButtons: []*waE2E.HydratedTemplateButton{
					{HydratedButton: &waE2E.HydratedTemplateButton_UrlButton{UrlButton: &waE2E.HydratedTemplateButton_HydratedURLButton{DisplayText: proto.String("Manage"), URL: proto.String("https://x.ae/b/1")}}},
					{HydratedButton: &waE2E.HydratedTemplateButton_QuickReplyButton{QuickReplyButton: &waE2E.HydratedTemplateButton_HydratedQuickReplyButton{DisplayText: proto.String("Reschedule")}}},
				}}}},
			"Booking confirmed\nTuesday 29 September, 11:00\nReply STOP to opt out\nManage https://x.ae/b/1 · Reschedule"},
		{"old-style buttons message", &waE2E.Message{ButtonsMessage: &waE2E.ButtonsMessage{
			Header:      &waE2E.ButtonsMessage_Text{Text: "Delivery"},
			ContentText: proto.String("Your parcel arrives today"),
			Buttons: []*waE2E.ButtonsMessage_Button{
				{ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Track")}},
				{ButtonText: &waE2E.ButtonsMessage_Button_ButtonText{DisplayText: proto.String("Change time")}},
			}}},
			"Delivery\nYour parcel arrives today\nTrack · Change time"},
		{"list message", &waE2E.Message{ListMessage: &waE2E.ListMessage{
			Title: proto.String("Menu"), Description: proto.String("What do you need?"),
			Sections: []*waE2E.ListMessage_Section{{Rows: []*waE2E.ListMessage_Row{{Title: proto.String("Visa")}, {Title: proto.String("Passport")}}}}}},
			"Menu\nWhat do you need?\nVisa · Passport"},
		{"what the user tapped on the phone", &waE2E.Message{ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{
			Response: &waE2E.ButtonsResponseMessage_SelectedDisplayText{SelectedDisplayText: "Yes"}}}, "Yes"},
		{"a tapped template button", &waE2E.Message{TemplateButtonReplyMessage: &waE2E.TemplateButtonReplyMessage{SelectedDisplayText: proto.String("Reschedule")}}, "Reschedule"},
		{"a tapped menu row", &waE2E.Message{ListResponseMessage: &waE2E.ListResponseMessage{Title: proto.String("Tue 11:00")}}, "Tue 11:00"},
		{"a tapped native-flow reply", &waE2E.Message{InteractiveResponseMessage: &waE2E.InteractiveResponseMessage{
			Body: &waE2E.InteractiveResponseMessage_Body{Text: proto.String("Wed 10:00")}}}, "Wed 10:00"},
		{"plain text is untouched", &waE2E.Message{Conversation: proto.String("hello")}, "hello"},
		{"a truly unknown message stays empty (keeps the placeholder)", &waE2E.Message{}, ""},
	}
	for _, c := range cases {
		if got := textOf(c.msg); got != c.want {
			t.Errorf("%s:\n got %q\nwant %q", c.name, got, c.want)
		}
	}
}

// Businesses often wrap interactive messages as view-once; whatsmeow unwraps them
// before we see them, and they must read as text, not as a private view-once photo.
func TestWrappedBusinessMessageReads(t *testing.T) {
	inner := &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Your advisor will call you now")}}}
	evt := (&events.Message{RawMessage: &waE2E.Message{ViewOnceMessage: &waE2E.FutureProofMessage{Message: inner}}}).UnwrapRaw()
	if got := textOf(evt.Message); got != "Your advisor will call you now" {
		t.Fatalf("got %q", got)
	}
}

func TestLongMenusAreCut(t *testing.T) {
	var rows []*waE2E.ListMessage_Row
	for i := 0; i < 20; i++ {
		rows = append(rows, &waE2E.ListMessage_Row{Title: proto.String(string(rune('A' + i)))})
	}
	got := textOf(&waE2E.Message{ListMessage: &waE2E.ListMessage{Sections: []*waE2E.ListMessage_Section{{Rows: rows}}}})
	if want := "A · B · C · D · E · F · G · H · I · J · K · L · …"; got != want {
		t.Fatalf("got %q want %q", got, want)
	}
}

// A tap on the phone replies to the business's question: the reply keeps that link.
func TestTappedReplyKeepsItsQuote(t *testing.T) {
	ctx := &waE2E.ContextInfo{StanzaID: proto.String("ABC123"), Participant: proto.String("12025550123@s.whatsapp.net"),
		QuotedMessage: &waE2E.Message{InteractiveMessage: &waE2E.InteractiveMessage{Body: &waE2E.InteractiveMessage_Body{Text: proto.String("Shall I book Tuesday?")}}}}
	m := &waE2E.Message{ButtonsResponseMessage: &waE2E.ButtonsResponseMessage{
		Response: &waE2E.ButtonsResponseMessage_SelectedDisplayText{SelectedDisplayText: "Yes"}, ContextInfo: ctx}}
	got := contextInfo(m)
	if got.GetStanzaID() != "ABC123" || textOf(got.GetQuotedMessage()) != "Shall I book Tuesday?" {
		t.Fatalf("got stanza %q, quote %q", got.GetStanzaID(), textOf(got.GetQuotedMessage()))
	}
}
