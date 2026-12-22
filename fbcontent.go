package main

import (
	"encoding/base64"
	"fmt"
	"net/url"
	"strconv"
	"strings"

	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/armadilloutil"
	"go.mau.fi/whatsmeow/proto/waArmadilloApplication"
	"go.mau.fi/whatsmeow/proto/waArmadilloXMA"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"go.mau.fi/whatsmeow/proto/waMsgApplication"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

// classifyFBE2EE: what one encrypted Messenger message is (parsed, wacontent.go). Messenger sends
// two families: ConsumerApplication (text, media, places, contacts, polls) and Armadillo (shares,
// galleries, view-once media, likes, screenshots). Mirrors mautrix-meta's msgconv/from-whatsapp.go
// (waConsumerToMatrix, waArmadilloToMatrix).
func classifyFBE2EE(evt *events.FBMessage) parsed {
	switch m := evt.Message.(type) {
	case *waConsumerApplication.ConsumerApplication:
		if c := m.GetPayload().GetContent(); c != nil {
			return classifyConsumer(c)
		}
		return parsed{Skip: true} // application data (revokes, handled before) and signalling
	case *waArmadilloApplication.Armadillo:
		if c := m.GetPayload().GetContent(); c != nil {
			return classifyArmadillo(c)
		}
		return parsed{Skip: true}
	case nil:
		// No message, only the chat's disappearing-messages setting changing.
		if s := evt.FBApplication.GetMetadata().GetChatEphemeralSetting(); s != nil {
			return parsed{Activity: fbTimer(s)}
		}
		return parsed{Skip: true}
	default:
		return parsed{Unknown: true, Type: fmt.Sprintf("%T", m)}
	}
}

func fbTimer(s *waMsgApplication.MessageApplication_EphemeralSetting) *Activity {
	return &Activity{Kind: "timer", Seconds: int(s.GetEphemeralExpiration())}
}

func classifyConsumer(c *waConsumerApplication.ConsumerApplication_Content) parsed {
	switch {
	case c.GetMessageText() != nil:
		return parsed{Text: c.GetMessageText().GetText(), MentionedJID: c.GetMessageText().GetMentionedJID()}
	case c.GetExtendedTextMessage() != nil:
		t := c.GetExtendedTextMessage().GetText()
		return parsed{Text: t.GetText(), MentionedJID: t.GetMentionedJID()}
	case c.GetStatusTextMessage() != nil:
		t := c.GetStatusTextMessage().GetText().GetText()
		return parsed{Text: t.GetText(), MentionedJID: t.GetMentionedJID()}
	case c.GetLocationMessage() != nil:
		l := c.GetLocationMessage().GetLocation()
		lat, lng := l.GetDegreesLatitude(), l.GetDegreesLongitude()
		return parsed{Content: &Content{Kind: "location", Title: first(l.GetName(), c.GetLocationMessage().GetAddress()), Lat: &lat, Lng: &lng}}
	case c.GetLiveLocationMessage() != nil:
		l := c.GetLiveLocationMessage().GetLocation()
		lat, lng := l.GetDegreesLatitude(), l.GetDegreesLongitude()
		return parsed{Content: &Content{Kind: "location", Live: true, Lat: &lat, Lng: &lng}}
	case c.GetContactMessage() != nil:
		return parsed{Content: &Content{Kind: "contact", Contacts: []Card{fbContact(c.GetContactMessage())}}}
	case c.GetContactsArrayMessage() != nil:
		var cards []Card
		for _, x := range c.GetContactsArrayMessage().GetContacts() {
			cards = append(cards, fbContact(x))
		}
		if len(cards) == 0 {
			cards = []Card{{Name: c.GetContactsArrayMessage().GetDisplayName()}}
		}
		return parsed{Content: &Content{Kind: "contact", Contacts: cards}}
	case c.GetPollCreationMessage() != nil:
		p := c.GetPollCreationMessage()
		opts := make([]string, 0, len(p.GetOptions()))
		for _, o := range p.GetOptions() {
			opts = append(opts, o.GetOptionName())
		}
		return parsed{Content: &Content{Kind: "poll", Title: p.GetName(), Options: opts}}
	case c.GetGroupInviteMessage() != nil:
		return parsed{Content: &Content{Kind: "invite", Title: c.GetGroupInviteMessage().GetGroupName()}}
	case c.GetPollUpdateMessage() != nil:
		return parsed{Skip: true} // a vote
	case c.GetViewOnceMessage() != nil:
		return parsed{ViewOnce: true}
	}
	if a, caption, ok := e2eeAttachment(c); ok {
		return parsed{Text: caption, Attach: []Attachment{a}, MentionedJID: fbCaptionMentions(c)}
	}
	return parsed{Unknown: true, Type: fmt.Sprintf("%T", c.GetContent())}
}

// fbCaptionMentions: who a photo's or video's caption mentions, from the caption e2eeAttachment
// shows.
func fbCaptionMentions(c *waConsumerApplication.ConsumerApplication_Content) []string {
	if m := c.GetImageMessage(); m != nil {
		return m.GetCaption().GetMentionedJID()
	}
	return c.GetVideoMessage().GetCaption().GetMentionedJID()
}

func fbContact(x *waConsumerApplication.ConsumerApplication_ContactMessage) Card {
	if t, err := x.Decode(); err == nil {
		return parseVCard(t.GetAncillary().GetDisplayName(), t.GetIntegral().GetVcard())
	}
	return Card{}
}

func classifyArmadillo(c *waArmadilloApplication.Armadillo_Content) parsed {
	switch x := c.GetContent().(type) {
	case *waArmadilloApplication.Armadillo_Content_ExtendedContentMessage:
		return fbExtended(x.ExtendedContentMessage)
	case *waArmadilloApplication.Armadillo_Content_RavenMessage_:
		return fbRaven(x.RavenMessage)
	case *waArmadilloApplication.Armadillo_Content_RavenMessageMsgr:
		return fbRaven(x.RavenMessageMsgr)
	case *waArmadilloApplication.Armadillo_Content_ImageGalleryMessage_:
		images, err := x.ImageGalleryMessage.Decode()
		if err != nil {
			return parsed{Unknown: true, Type: "image gallery: " + err.Error()}
		}
		var out parsed
		for _, img := range images {
			if a, ok := fbMedia("image", whatsmeow.MediaImage, img.GetIntegral().GetTransport()); ok {
				out.Attach = append(out.Attach, a)
			}
		}
		if len(out.Attach) == 0 {
			return parsed{Unknown: true, Type: "image gallery"}
		}
		return out
	case *waArmadilloApplication.Armadillo_Content_CommonSticker_:
		return parsed{Text: "👍"} // the like button, small to large
	case *waArmadilloApplication.Armadillo_Content_BumpExistingMessage_:
		return parsed{Text: "Bumped a message"}
	case *waArmadilloApplication.Armadillo_Content_NoteReplyMessage_:
		if t := x.NoteReplyMessage.GetTextContent().GetText(); t != "" {
			return parsed{Text: t}
		}
		return parsed{Unknown: true, Type: "note reply"}
	case *waArmadilloApplication.Armadillo_Content_ScreenshotAction_:
		what := "Took a screenshot"
		if x.ScreenshotAction.GetScreenshotType() == waArmadilloApplication.Armadillo_Content_ScreenshotAction_SCREEN_RECORDING {
			what = "Recorded the screen"
		}
		return parsed{Activity: &Activity{Kind: "notice", Text: what}}
	case *waArmadilloApplication.Armadillo_Content_RavenActionNotifMessage_:
		return parsed{Skip: true} // a view-once photo was opened: like a read receipt
	case *waArmadilloApplication.Armadillo_Content_PaymentsTransactionMessage_:
		p := x.PaymentsTransactionMessage
		if p.GetAmount() != "" {
			return parsed{Content: &Content{Kind: "invoice", Title: strings.TrimSpace(p.GetAmount() + " " + p.GetCurrency())}} // "Payment: 120 AED"
		}
		return fbExtended(p.GetExtendedContentMessage())
	}
	return parsed{Unknown: true, Type: fmt.Sprintf("%T", c.GetContent())}
}

// fbExtended: a shared link, post, reel or story, a place, or a reply to a story.
func fbExtended(x *waArmadilloXMA.ExtendedContentMessage) parsed {
	if x == nil {
		return parsed{Unknown: true, Type: "extended content"}
	}
	link := ""
	for _, cta := range x.GetCtas() {
		u, err := url.Parse(cta.GetNativeURL())
		if err != nil {
			continue
		}
		if u.Scheme == "messenger" && u.Host == "location_share" {
			lat, err1 := strconv.ParseFloat(u.Query().Get("lat"), 64)
			lng, err2 := strconv.ParseFloat(u.Query().Get("long"), 64)
			c := &Content{Kind: "location", Title: first(x.GetTitleText(), x.GetSubtitleText())}
			if err1 == nil && err2 == nil {
				c.Lat, c.Lng = &lat, &lng
			}
			return parsed{Content: c}
		}
		if link == "" && (u.Scheme == "https" || u.Scheme == "http") {
			link = cleanLink(u.String())
		}
	}
	if link == "" {
		for _, cta := range x.GetCtas() {
			if l := cleanLink(cta.GetActionURL()); l != "" {
				link = l
				break
			}
		}
	}
	if x.GetTargetType() == waArmadilloXMA.ExtendedContentMessage_FB_STORY_REPLY {
		// The reply itself travels inside, as an ordinary message.
		if inner := fbStoryReply(x); !inner.Unknown && !inner.Skip {
			if link != "" {
				inner.Attach = append(inner.Attach, Attachment{Kind: "share", Share: &Share{URL: link, Title: "Story", Kind: "story"}})
			}
			return inner
		}
	}
	if link == "" && x.GetTitleText() == "" && x.GetMessageText() == "" {
		return parsed{Unknown: true, Type: "extended content " + x.GetTargetType().String()}
	}
	out := parsed{Text: x.GetMessageText(), MentionedJID: x.GetMentionedJID()}
	if link != "" || x.GetTitleText() != "" {
		out.Attach = []Attachment{{Kind: "share", Share: &Share{
			URL: link, Title: x.GetTitleText(), Author: x.GetHeaderTitle(), Caption: x.GetSubtitleText(), Kind: shareKind(link),
		}}}
	}
	return out
}

func fbStoryReply(x *waArmadilloXMA.ExtendedContentMessage) parsed {
	var app waMsgApplication.MessageApplication
	if _, err := armadilloutil.Unmarshal(&app, x.GetAssociatedMessage(), 2); err != nil {
		return parsed{Unknown: true}
	}
	var consumer waConsumerApplication.ConsumerApplication
	if _, err := armadilloutil.Unmarshal(&consumer, app.GetPayload().GetSubProtocol().GetConsumerMessage(), 1); err != nil {
		return parsed{Unknown: true}
	}
	if c := consumer.GetPayload().GetContent(); c != nil {
		return classifyConsumer(c)
	}
	return parsed{Skip: true}
}

// fbRaven: a photo or video from Messenger's camera. Sent to be seen once, or once more ("allow
// replay"), it is view-once: nothing of it is read here. Only one sent to keep in the chat is a
// photo or video like any other.
func fbRaven(r *waArmadilloApplication.Armadillo_Content_RavenMessage) parsed {
	if r.GetEphemeralType() != waArmadilloApplication.Armadillo_Content_RavenMessage_KEEP_IN_CHAT {
		return parsed{ViewOnce: true}
	}
	if r.GetImageMessage() != nil {
		if t, err := r.DecodeImageMessage(); err == nil {
			if a, ok := fbMedia("image", whatsmeow.MediaImage, t.GetIntegral().GetTransport()); ok {
				return parsed{Attach: []Attachment{a}}
			}
		}
	}
	if r.GetVideoMessage() != nil {
		if t, err := r.DecodeVideoMessage(); err == nil {
			if a, ok := fbMedia("video", whatsmeow.MediaVideo, t.GetIntegral().GetTransport()); ok {
				return parsed{Attach: []Attachment{a}}
			}
		}
	}
	return parsed{Unknown: true, Type: "camera photo or video"}
}

// fbMedia: an encrypted attachment; the bytes are fetched later through download_media with
// the transport in MediaRef.
func fbMedia(kind string, mt whatsmeow.MediaType, t *waMediaTransport.WAMediaTransport) (Attachment, bool) {
	if t.GetIntegral() == nil {
		return Attachment{}, false
	}
	raw, err := proto.Marshal(t.GetIntegral())
	if err != nil {
		return Attachment{}, false
	}
	return Attachment{
		Kind: kind, Size: int64(t.GetAncillary().GetFileLength()), Mime: t.GetAncillary().GetMimetype(),
		MediaRef: "fbe2ee:" + string(mt) + ":" + base64.RawURLEncoding.EncodeToString(raw),
	}, true
}
