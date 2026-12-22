package main

import (
	"time"

	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/proto/waWeb"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// parsed is what one message is, the same for WhatsApp (classifyWA, for new messages, edits and
// history alike) and encrypted Messenger (classifyFBE2EE): text and media, a typed Content (poll,
// event, place, contact…), an Activity (call, pin…), nothing to show (Skip), or a type we can't
// show yet (Unknown, named in Type for the log).
type parsed struct {
	Text     string
	Attach   []Attachment
	Content  *Content
	Activity *Activity
	Skip     bool
	Unknown  bool
	Type     string
	// MentionedJID (encrypted Messenger): who Text mentions, as "@<id>@msgr" in it (nameFBMentions).
	MentionedJID []string
	// ViewOnce (encrypted Messenger): a photo or video sent to be seen once. Nothing of it comes with
	// this: no media, no caption (PRIVACY_PLAN U3).
	ViewOnce bool
}

// Fields that only carry keys or metadata: a message with nothing else has nothing to show.
var waControlFields = map[protoreflect.Name]bool{
	"messageContextInfo": true, "senderKeyDistributionMessage": true, "fastRatchetKeySenderKeyDistributionMessage": true,
}

// Types that change nothing in the chat on their own: an album's header (its photos come as
// their own messages), poll votes, event RSVPs, history notices, keep-in-chat and reactions
// (handled before classifying), status-only extras.
func waSilent(m *waE2E.Message) bool {
	return m.GetAlbumMessage() != nil || m.GetPollUpdateMessage() != nil || m.GetEncEventResponseMessage() != nil ||
		m.GetMessageHistoryNotice() != nil || m.GetMessageHistoryBundle() != nil || m.GetKeepInChatMessage() != nil ||
		m.GetReactionMessage() != nil || m.GetEncReactionMessage() != nil || m.GetPollAddOptionMessage() != nil ||
		m.GetEncCommentMessage() != nil || m.GetStickerSyncRmrMessage() != nil
}

func classifyWA(m *waE2E.Message) parsed {
	if m == nil {
		return parsed{Skip: true}
	}
	if a, ok := waAttachment(m); ok {
		return parsed{Text: textOf(m), Attach: []Attachment{a}}
	}
	if t := textOf(m); t != "" {
		return parsed{Text: t}
	}
	if c := waContent(m); c != nil {
		return parsed{Content: c}
	}
	if a, skip := waActivity(m); a != nil || skip {
		return parsed{Activity: a, Skip: skip}
	}
	if waSilent(m) {
		return parsed{Skip: true}
	}
	var fields []string
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		if !waControlFields[fd.Name()] {
			fields = append(fields, string(fd.Name()))
		}
		return true
	})
	if len(fields) == 0 {
		return parsed{Skip: true}
	}
	t := fields[0]
	for _, f := range fields[1:] {
		t += "," + f
	}
	return parsed{Unknown: true, Type: t}
}

// waContent: something the person sent that isn't text or media.
func waContent(m *waE2E.Message) *Content {
	if p := waPoll(m); p != nil {
		opts := make([]string, 0, len(p.GetOptions()))
		for _, o := range p.GetOptions() {
			opts = append(opts, o.GetOptionName())
		}
		return &Content{Kind: "poll", Title: p.GetName(), Options: opts}
	}
	switch {
	case m.GetLocationMessage() != nil:
		x := m.GetLocationMessage()
		lat, lng := x.GetDegreesLatitude(), x.GetDegreesLongitude()
		title := x.GetName()
		if title == "" {
			title = x.GetAddress()
		}
		return &Content{Kind: "location", Title: title, Lat: &lat, Lng: &lng}
	case m.GetLiveLocationMessage() != nil:
		x := m.GetLiveLocationMessage()
		lat, lng := x.GetDegreesLatitude(), x.GetDegreesLongitude()
		return &Content{Kind: "location", Live: true, Lat: &lat, Lng: &lng}
	case m.GetContactMessage() != nil:
		x := m.GetContactMessage()
		return &Content{Kind: "contact", Contacts: []Card{parseVCard(x.GetDisplayName(), x.GetVcard())}}
	case m.GetContactsArrayMessage() != nil:
		var cards []Card
		for _, x := range m.GetContactsArrayMessage().GetContacts() {
			cards = append(cards, parseVCard(x.GetDisplayName(), x.GetVcard()))
		}
		if len(cards) == 0 {
			cards = []Card{{Name: m.GetContactsArrayMessage().GetDisplayName()}}
		}
		return &Content{Kind: "contact", Contacts: cards}
	case m.GetEventMessage() != nil:
		x := m.GetEventMessage()
		title := x.GetName()
		if x.GetIsCanceled() {
			title = "Cancelled: " + title
		}
		return &Content{Kind: "event", Title: title, StartsAt: unixTime(x.GetStartTime()), Place: x.GetLocation().GetName()}
	case m.GetGroupInviteMessage() != nil:
		return &Content{Kind: "invite", Title: m.GetGroupInviteMessage().GetGroupName()}
	case m.GetScheduledCallCreationMessage() != nil:
		x := m.GetScheduledCallCreationMessage()
		return &Content{Kind: "scheduled_call", Title: x.GetTitle(), StartsAt: unixTime(x.GetScheduledTimestampMS() / 1000)}
	}
	return nil
}

// waPoll: a poll in any of WhatsApp's versions (v4 comes wrapped).
func waPoll(m *waE2E.Message) *waE2E.PollCreationMessage {
	v4 := m.GetPollCreationMessageV4().GetMessage()
	for _, p := range []*waE2E.PollCreationMessage{m.GetPollCreationMessage(), m.GetPollCreationMessageV2(), m.GetPollCreationMessageV3(),
		v4.GetPollCreationMessage(), v4.GetPollCreationMessageV3(), m.GetPollCreationMessageV5(), m.GetPollCreationMessageV6()} {
		if p != nil {
			return p
		}
	}
	return nil
}

// waActivity: something that happened in the chat. skip: it leaves nothing (an unpin).
func waActivity(m *waE2E.Message) (a *Activity, skip bool) {
	switch {
	case m.GetPinInChatMessage() != nil:
		if m.GetPinInChatMessage().GetType() != waE2E.PinInChatMessage_PIN_FOR_ALL {
			return nil, true
		}
		return &Activity{Kind: "pin"}, false
	case m.GetCallLogMesssage() != nil:
		return callFromLog(m.GetCallLogMesssage()), false
	case m.GetBcallMessage() != nil:
		return &Activity{Kind: "call"}, false
	case m.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_EPHEMERAL_SETTING:
		return &Activity{Kind: "timer", Seconds: int(m.GetProtocolMessage().GetEphemeralExpiration())}, false
	}
	return nil, false
}

// callFromLog: the phone's record of a finished call (its outcome and length). It has no
// direction; a matching incoming offer (rememberCall) makes it inbound.
func callFromLog(x *waE2E.CallLogMessage) *Activity {
	a := &Activity{Kind: "call", Video: x.GetIsVideo(), DurationS: int(x.GetDurationSecs())}
	switch x.GetCallOutcome() {
	case waE2E.CallLogMessage_CONNECTED, waE2E.CallLogMessage_ACCEPTED_ELSEWHERE:
		a.Outcome = "answered"
	case waE2E.CallLogMessage_REJECTED:
		a.Outcome = "declined"
	case waE2E.CallLogMessage_ONGOING:
		a.Outcome = "incoming"
	default: // missed, failed, silenced
		a.Outcome = "missed"
	}
	return a
}

// waHiddenChild: an "associated child" that adds nothing to the chat: the HD copy or motion of a
// photo or video already shown (its parent).
func waHiddenChild(m *waE2E.Message) bool {
	switch m.GetMessageContextInfo().GetMessageAssociation().GetAssociationType() {
	case waE2E.MessageAssociation_HD_IMAGE_DUAL_UPLOAD, waE2E.MessageAssociation_HD_VIDEO_DUAL_UPLOAD,
		waE2E.MessageAssociation_HEVC_VIDEO_DUAL_UPLOAD, waE2E.MessageAssociation_MOTION_PHOTO:
		return true
	}
	return false
}

// anyContextInfo: the reply/forward/timer details of any message type (a reply can be a poll, a
// place or a contact, not only text or media): the first content field that has a contextInfo.
func anyContextInfo(m *waE2E.Message) *waE2E.ContextInfo {
	if ci := contextInfo(m); ci != nil {
		return ci
	}
	var found *waE2E.ContextInfo
	m.ProtoReflect().Range(func(fd protoreflect.FieldDescriptor, v protoreflect.Value) bool {
		if fd.Kind() != protoreflect.MessageKind || fd.IsList() || fd.IsMap() {
			return true
		}
		sub := v.Message()
		if f := sub.Descriptor().Fields().ByName("contextInfo"); f != nil && sub.Has(f) {
			if ci, ok := sub.Get(f).Message().Interface().(*waE2E.ContextInfo); ok {
				found = ci
				return false
			}
		}
		return true
	})
	return found
}

// stubActivity: a history entry with no message, only a type (WhatsApp's "system messages").
// Missed calls and group changes become activity; encryption notices and the rest are skipped.
func stubActivity(st waWeb.WebMessageInfo_StubType, names []string) *Activity {
	who := func() string {
		switch len(names) {
		case 0:
			return "Someone"
		case 1:
			return names[0]
		}
		out := names[0]
		for _, n := range names[1 : len(names)-1] {
			out += ", " + n
		}
		return out + " and " + names[len(names)-1]
	}
	switch st {
	case waWeb.WebMessageInfo_CALL_MISSED_VOICE, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VOICE:
		return &Activity{Kind: "call", Outcome: "missed"}
	case waWeb.WebMessageInfo_CALL_MISSED_VIDEO, waWeb.WebMessageInfo_CALL_MISSED_GROUP_VIDEO:
		return &Activity{Kind: "call", Outcome: "missed", Video: true}
	case waWeb.WebMessageInfo_GROUP_CREATE:
		return &Activity{Kind: "group", Text: "Group created"}
	case waWeb.WebMessageInfo_GROUP_CHANGE_SUBJECT:
		if len(names) > 0 {
			return &Activity{Kind: "group", Text: "Group renamed to " + names[0]}
		}
		return &Activity{Kind: "group", Text: "Group renamed"}
	case waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD, waWeb.WebMessageInfo_GROUP_PARTICIPANT_INVITE, waWeb.WebMessageInfo_GROUP_PARTICIPANT_ADD_REQUEST_JOIN:
		return &Activity{Kind: "member", Text: who() + " joined the group"}
	case waWeb.WebMessageInfo_GROUP_PARTICIPANT_REMOVE:
		return &Activity{Kind: "member", Text: who() + " removed from the group"}
	case waWeb.WebMessageInfo_GROUP_PARTICIPANT_LEAVE:
		return &Activity{Kind: "member", Text: who() + " left the group"}
	}
	return nil
}

func unixTime(s int64) *time.Time {
	if s <= 0 {
		return nil
	}
	t := time.Unix(s, 0).UTC()
	return &t
}
