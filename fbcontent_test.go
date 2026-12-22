package main

import (
	"testing"

	"go.mau.fi/whatsmeow/proto/waArmadilloApplication"
	"go.mau.fi/whatsmeow/proto/waArmadilloXMA"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// Every encrypted Messenger message lands as text/media, typed content, activity, nothing, or a named unknown.
func TestClassifyFBE2EE(t *testing.T) {
	consumer := func(c *waConsumerApplication.ConsumerApplication_Content) *events.FBMessage {
		return &events.FBMessage{Message: &waConsumerApplication.ConsumerApplication{Payload: &waConsumerApplication.ConsumerApplication_Payload{
			Payload: &waConsumerApplication.ConsumerApplication_Payload_Content{Content: c}}}}
	}
	armadillo := func(c *waArmadilloApplication.Armadillo_Content) *events.FBMessage {
		return &events.FBMessage{Message: &waArmadilloApplication.Armadillo{Payload: &waArmadilloApplication.Armadillo_Payload{
			Payload: &waArmadilloApplication.Armadillo_Payload_Content{Content: c}}}}
	}
	xma := func(x *waArmadilloXMA.ExtendedContentMessage) *events.FBMessage {
		return armadillo(&waArmadilloApplication.Armadillo_Content{Content: &waArmadilloApplication.Armadillo_Content_ExtendedContentMessage{ExtendedContentMessage: x}})
	}
	lat, lng := 25.2, 55.27
	cases := []struct {
		name string
		evt  *events.FBMessage
		want func(parsed) bool
	}{
		{"text", consumer(&waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_MessageText{MessageText: &waCommon.MessageText{Text: proto.String("hi")}}}),
			func(p parsed) bool { return p.Text == "hi" }},
		{"location", consumer(&waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_LocationMessage{LocationMessage: &waConsumerApplication.ConsumerApplication_LocationMessage{
			Location: &waConsumerApplication.ConsumerApplication_Location{Name: proto.String("Office"), DegreesLatitude: &lat, DegreesLongitude: &lng}}}}),
			func(p parsed) bool {
				return p.Content != nil && p.Content.Kind == "location" && p.Content.Title == "Office" && *p.Content.Lng == lng
			}},
		{"live location", consumer(&waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_LiveLocationMessage{LiveLocationMessage: &waConsumerApplication.ConsumerApplication_LiveLocationMessage{
			Location: &waConsumerApplication.ConsumerApplication_Location{DegreesLatitude: &lat, DegreesLongitude: &lng}}}}),
			func(p parsed) bool { return p.Content != nil && p.Content.Live }},
		{"poll", consumer(&waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_PollCreationMessage{PollCreationMessage: &waConsumerApplication.ConsumerApplication_PollCreationMessage{
			Name: proto.String("Lunch?"), Options: []*waConsumerApplication.ConsumerApplication_Option{{OptionName: proto.String("Yes")}}}}}),
			func(p parsed) bool {
				return p.Content != nil && p.Content.Kind == "poll" && p.Content.Options[0] == "Yes"
			}},
		{"poll vote", consumer(&waConsumerApplication.ConsumerApplication_Content{Content: &waConsumerApplication.ConsumerApplication_Content_PollUpdateMessage{PollUpdateMessage: &waConsumerApplication.ConsumerApplication_PollUpdateMessage{}}}),
			func(p parsed) bool { return p.Skip }},
		{"like", armadillo(&waArmadilloApplication.Armadillo_Content{Content: &waArmadilloApplication.Armadillo_Content_CommonSticker_{CommonSticker: &waArmadilloApplication.Armadillo_Content_CommonSticker{}}}),
			func(p parsed) bool { return p.Text == "👍" }},
		{"screenshot", armadillo(&waArmadilloApplication.Armadillo_Content{Content: &waArmadilloApplication.Armadillo_Content_ScreenshotAction_{ScreenshotAction: &waArmadilloApplication.Armadillo_Content_ScreenshotAction{}}}),
			func(p parsed) bool {
				return p.Activity != nil && p.Activity.Kind == "notice" && p.Activity.Text == "Took a screenshot"
			}},
		{"view-once opened", armadillo(&waArmadilloApplication.Armadillo_Content{Content: &waArmadilloApplication.Armadillo_Content_RavenActionNotifMessage_{RavenActionNotifMessage: &waArmadilloApplication.Armadillo_Content_RavenActionNotifMessage{}}}),
			func(p parsed) bool { return p.Skip }},
		{"shared link", xma(&waArmadilloXMA.ExtendedContentMessage{MessageText: proto.String("look"), TitleText: proto.String("A post"),
			Ctas: []*waArmadilloXMA.ExtendedContentMessage_CTA{{NativeURL: proto.String("https://www.facebook.com/reel/123")}}}),
			func(p parsed) bool {
				return p.Text == "look" && len(p.Attach) == 1 && p.Attach[0].Kind == "share" && p.Attach[0].Share.Title == "A post" && p.Attach[0].Share.URL != ""
			}},
		{"shared place", xma(&waArmadilloXMA.ExtendedContentMessage{TitleText: proto.String("Café"),
			Ctas: []*waArmadilloXMA.ExtendedContentMessage_CTA{{NativeURL: proto.String("messenger://location_share?lat=25.2&long=55.27")}}}),
			func(p parsed) bool {
				return p.Content != nil && p.Content.Kind == "location" && p.Content.Title == "Café" && *p.Content.Lat == 25.2
			}},
		{"empty extended content is named", xma(&waArmadilloXMA.ExtendedContentMessage{}), func(p parsed) bool { return p.Unknown && p.Type != "" }},
		{"timer only", &events.FBMessage{FBApplication: &waMsgApplication.MessageApplication{Metadata: &waMsgApplication.MessageApplication_Metadata{
			Ephemeral: &waMsgApplication.MessageApplication_Metadata_ChatEphemeralSetting{ChatEphemeralSetting: &waMsgApplication.MessageApplication_EphemeralSetting{EphemeralExpiration: proto.Uint32(86400)}}}}},
			func(p parsed) bool {
				return p.Activity != nil && p.Activity.Kind == "timer" && p.Activity.Seconds == 86400
			}},
		{"nothing", &events.FBMessage{}, func(p parsed) bool { return p.Skip }},
	}
	for _, c := range cases {
		if p := classifyFBE2EE(c.evt); !c.want(p) {
			t.Errorf("%s: %+v", c.name, p)
		}
	}
}
