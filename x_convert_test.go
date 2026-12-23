package main

// Library events -> ours. Every id, name and link here is invented: self "100", the other
// person "200", their DM "100-200" (X Chat "100:200"), a group "300" (X Chat "g300").

import (
	"encoding/base64"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
	"go.mau.fi/mautrix-twitter/pkg/twittermeow/methods"
)

const xConvTMs = "1765000000000"

var xConvTAt = time.UnixMilli(1765000000000)

func xConvTCtx(encrypted bool) xConvCtx {
	return xConvCtx{
		Self:      "100",
		SelfName:  "me_test",
		Users:     map[string]*types.User{"200": {Name: " Bo Test ", ScreenName: "@bo_test"}},
		Encrypted: encrypted,
	}
}

var xConvTBo = Party{Handle: "200", Name: "Bo Test", Username: "bo_test"}

// xConvTMsg is a message as either transport gives it: X Chat sets ID = SequenceID.
func xConvTMsg(encrypted bool, id, conv, sender, text string) *types.Message {
	m := &types.Message{ID: id, ConversationID: conv, MessageData: types.MessageData{ID: id, Time: xConvTMs, SenderID: sender, Text: text}}
	if encrypted {
		m.SequenceID = id
		m.RequestID = "0b7c4a62-5f0e-4d4e-9a57-1f2d3c4b5a69"
	}
	return m
}

func xConvTOne(t *testing.T, c xConvCtx, m *types.Message) *Message {
	t.Helper()
	out, ok := xConvMessage(c, m)
	if !ok {
		t.Fatalf("message dropped")
	}
	return out
}

func xConvTParse(t *testing.T, ref string) xMediaRef {
	t.Helper()
	r, err := xMediaParseRef(ref)
	if err != nil {
		t.Fatalf("media_ref %s: %v", ref, err)
	}
	return r
}

func TestXConvLegacyDM(t *testing.T) {
	c := xConvTCtx(false)
	m := xConvTMsg(false, "1500", "200-100", "200", "see https://t.co/abc1 &amp; &lt;b&gt;")
	m.MessageData.Entities = &types.Entities{URLs: []types.URLs{{URL: "https://t.co/abc1", ExpandedURL: "https://example.com/page", Indices: []int{4, 21}}}}
	got := xConvTOne(t, c, m)
	want := &Message{
		ExternalID: "x:1500", ThreadID: "100-200", ThreadKind: "dm", Direction: "inbound",
		Sender: xConvTBo, OtherParty: &xConvTBo, BodyText: "see https://example.com/page & <b>", SentAt: xConvTAt,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("\n got %+v\nwant %+v", got, want)
	}

	// Own message: outbound, the other side is still Bo.
	own := xConvTOne(t, c, xConvTMsg(false, "1501", "100-200", "100", "hi"))
	if own.Direction != "outbound" || own.Sender.Handle != "100" || own.OtherParty == nil || *own.OtherParty != xConvTBo {
		t.Fatalf("outbound: %+v", own)
	}

	// No timestamps: a legacy id is a snowflake and carries its own time.
	m = xConvTMsg(false, "1865000000000000000", "100-200", "200", "old")
	m.MessageData.Time = ""
	if got := xConvTOne(t, c, m); got.SentAt.IsZero() || got.SentAt.Year() < 2020 {
		t.Fatalf("snowflake time: %v", got.SentAt)
	}

	// The entry id stands in when MessageData has none.
	m = xConvTMsg(false, "1502", "100-200", "200", "x")
	m.MessageData.ID = ""
	if got := xConvTOne(t, c, m); got.ExternalID != "x:1502" {
		t.Fatalf("entry id: %s", got.ExternalID)
	}
}

func TestXConvXChatDM(t *testing.T) {
	c := xConvTCtx(true)
	got := xConvTOne(t, c, xConvTMsg(true, "7001", "200:100", "100", " hi "))
	if got.ExternalID != "x:7001" || got.ThreadID != "100-200" || !got.Encrypted || got.Direction != "outbound" ||
		got.BodyText != "hi" || got.OtherParty == nil || *got.OtherParty != xConvTBo || !got.SentAt.Equal(xConvTAt) {
		t.Fatalf("x chat dm: %+v", got)
	}

	// The external id is the sequence id, never the uuid.
	m := xConvTMsg(true, "7002", "100:200", "200", "x")
	m.ID, m.MessageData.ID = m.RequestID, m.RequestID
	if got := xConvTOne(t, c, m); got.ExternalID != "x:7002" {
		t.Fatalf("sequence id: %s", got.ExternalID)
	}

	drops := map[string]*types.Message{
		"uuid id": func() *types.Message {
			m := xConvTMsg(true, "x", "100:200", "200", "x")
			m.SequenceID = m.RequestID
			return m
		}(),
		"no time": func() *types.Message {
			m := xConvTMsg(true, "7003", "100:200", "200", "x")
			m.MessageData.Time = ""
			return m
		}(),
		"bad thread":      xConvTMsg(true, "7004", "100:abc", "200", "x"),
		"bad sender":      xConvTMsg(true, "7005", "100:200", "", "x"),
		"empty":           xConvTMsg(true, "7006", "100:200", "200", "  "),
		"own, not our dm": xConvTMsg(true, "7007", "200:400", "100", "x"),
		"not our dm":      xConvTMsg(true, "7009", "200:400", "200", "x"),
		"not in our dm":   xConvTMsg(true, "7010", "100:200", "400", "x"),
		"nil":             nil,
	}
	for name, m := range drops {
		if got, ok := xConvMessage(c, m); ok {
			t.Errorf("%s: kept %+v", name, got)
		}
	}
	if _, ok := xConvMessage(xConvCtx{Encrypted: true}, xConvTMsg(true, "7008", "100:200", "200", "x")); ok {
		t.Errorf("no Self: kept")
	}
}

func TestXConvGroupAndMentions(t *testing.T) {
	c := xConvTCtx(true)
	c.ThreadName = "Team"
	m := xConvTMsg(true, "7100", "g300", "200", "@me_test lunch?")
	m.MessageData.Entities = &types.Entities{UserMentions: []types.UserMention{{Indices: []int{0, 8}}}}
	got := xConvTOne(t, c, m)
	if got.ThreadID != "300" || got.ThreadKind != "group" || got.ThreadName != "Team" || got.OtherParty != nil || !got.Mentioned || got.Mentions != nil {
		t.Fatalf("group: %+v", got)
	}

	cases := map[string]struct {
		ent   *types.Entities
		reply types.ReplyData
		want  bool
	}{
		"by id":        {&types.Entities{UserMentions: []types.UserMention{{IDStr: "100"}}}, types.ReplyData{}, true},
		"by numeric":   {&types.Entities{UserMentions: []types.UserMention{{ID: 100}}}, types.ReplyData{}, true},
		"by name":      {&types.Entities{UserMentions: []types.UserMention{{ScreenName: "ME_TEST"}}}, types.ReplyData{}, true},
		"someone else": {&types.Entities{UserMentions: []types.UserMention{{IDStr: "400", ScreenName: "other", Indices: []int{0, 6}}}}, types.ReplyData{}, false},
		"reply to us":  {nil, types.ReplyData{ID: "7000", SenderID: "100"}, true},
		"reply to bo":  {nil, types.ReplyData{ID: "7000", SenderID: "200"}, false},
	}
	for name, tc := range cases {
		m := xConvTMsg(true, "7101", "g300", "200", "hello there")
		m.MessageData.Entities, m.MessageData.ReplyData = tc.ent, tc.reply
		if got := xConvTOne(t, c, m); got.Mentioned != tc.want {
			t.Errorf("%s: mentioned %v", name, got.Mentioned)
		}
	}
	// Our own group message never mentions us; a DM never sets it.
	m = xConvTMsg(true, "7102", "g300", "100", "@me_test")
	m.MessageData.Entities = &types.Entities{UserMentions: []types.UserMention{{IDStr: "100"}}}
	if xConvTOne(t, c, m).Mentioned {
		t.Errorf("own group message mentioned")
	}
	m.MessageData.SenderID, m.ConversationID = "200", "100:200"
	if xConvTOne(t, c, m).Mentioned {
		t.Errorf("dm mentioned")
	}
}

func TestXConvLinksText(t *testing.T) {
	ent := func(u ...types.URLs) *types.Entities { return &types.Entities{URLs: u} }
	cases := []struct {
		name, raw string
		ent       *types.Entities
		media     []xConvSpan
		edited    bool
		want      string
	}{
		{"x chat raw token, short indices", "go https://t.co/xyz9, now", ent(types.URLs{Indices: []int{3, 10}}), nil, false, "go https://t.co/xyz9, now"},
		{"two links", "a https://t.co/1 b https://t.co/2", ent(
			types.URLs{ExpandedURL: "https://one.example", Indices: []int{2, 16}},
			types.URLs{ExpandedURL: "https://two.example", Indices: []int{19, 33}}), nil, false, "a https://one.example b https://two.example"},
		{"emoji before link counts runes", "😀 https://t.co/e", ent(types.URLs{ExpandedURL: "https://e.example", Indices: []int{2, 16}}), nil, false, "😀 https://e.example"},
		{"media link dropped with its space", "look https://t.co/m1", nil, []xConvSpan{{start: 5, end: 20}}, false, "look"},
		{"media link at the start", "https://t.co/m1", nil, []xConvSpan{{start: 0, end: 15}}, false, ""},
		{"media without indices: trailing t.co", "hey https://t.co/zz9 ", nil, []xConvSpan{{start: -1, end: -1}}, false, "hey"},
		{"no media: t.co stays", "hey https://t.co/zz9", nil, nil, false, "hey https://t.co/zz9"},
		{"indices past the end clamp to it", "abc", ent(types.URLs{ExpandedURL: "https://x.example", Indices: []int{9, 20}}), nil, false, "abchttps://x.example"},
		{"edited prefix", "Edited: new words", nil, nil, true, "new words"},
		{"prefix kept when not an edit", "Edited: new words", nil, nil, false, "Edited: new words"},
		{"only three entities unescaped", "&lt;&gt;&amp;&quot;", nil, nil, false, "<>&&quot;"},
	}
	for _, tc := range cases {
		if got := xConvText(tc.raw, tc.ent, tc.media, tc.edited); got != tc.want {
			t.Errorf("%s: %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestXConvLegacyMedia(t *testing.T) {
	c := xConvTCtx(false)
	photo := xConvTMsg(false, "1600", "100-200", "200", "look https://t.co/med1")
	photo.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{
		Indices: []int{5, 22}, MediaURLHTTPS: "https://ton.twitter.com/1.1/ton/data/dm/1600/1601/abc.jpg",
		OriginalInfo: types.OriginalInfo{Width: 1200, Height: 800}, FilesizeBytes: 4321,
	}}
	got := xConvTOne(t, c, photo)
	wantAtt := []Attachment{{
		Kind: "image", Mime: "image/jpeg", Name: "photo-1600-1.jpg", Size: 4321, Width: 1200, Height: 800,
		MediaRef: `{"v":1,"t":"legacy","url":"https://ton.twitter.com/1.1/ton/data/dm/1600/1601/abc.jpg","mime":"image/jpeg","name":"photo-1600-1.jpg"}`,
	}}
	if got.BodyText != "look" || !reflect.DeepEqual(got.Attach, wantAtt) {
		t.Fatalf("photo:\n got %q %+v\nwant %+v", got.BodyText, got.Attach, wantAtt)
	}

	// png by URL; media only (the link was the whole text).
	png := xConvTMsg(false, "1601", "100-200", "200", "https://t.co/med2")
	png.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{Indices: []int{0, 17}, MediaURL: "http://ton.twitter.com/1.1/ton/data/dm/1/2/p.PNG"}}
	got = xConvTOne(t, c, png)
	if got.BodyText != "" || len(got.Attach) != 1 || got.Attach[0].Mime != "image/png" || got.Attach[0].Name != "photo-1601-1.png" ||
		xConvTParse(t, got.Attach[0].MediaRef).URL != "https://ton.twitter.com/1.1/ton/data/dm/1/2/p.PNG" {
		t.Fatalf("png: %q %+v", got.BodyText, got.Attach)
	}

	variants := []types.Variant{
		{ContentType: "application/x-mpegURL", URL: "https://video.twimg.com/dm_video/1/pl/a.m3u8"},
		{Bitrate: 256000, ContentType: "video/mp4", URL: "https://video.twimg.com/dm_video/1/vid/320x240/low.mp4"},
		{Bitrate: 832000, ContentType: "video/mp4", URL: "https://video.twimg.com/dm_video/1/vid/640x480/high.mp4"},
		{Bitrate: 999999, ContentType: "video/mp4", URL: "https://evil.example/high.mp4"},
	}
	video := xConvTMsg(false, "1602", "100-200", "100", "clip https://t.co/v1")
	video.MessageData.Attachment = &types.Attachment{Video: &types.AttachmentInfo{Type: "video", VideoInfo: types.VideoInfo{DurationMillis: 10400, Variants: variants[:3]}}}
	got = xConvTOne(t, c, video)
	if got.BodyText != "clip" || len(got.Attach) != 1 {
		t.Fatalf("video: %q %+v", got.BodyText, got.Attach)
	}
	if a := got.Attach[0]; a.Kind != "video" || a.Mime != "video/mp4" || a.Name != "video-1602-1.mp4" || a.Duration != 10 ||
		xConvTParse(t, a.MediaRef).URL != "https://video.twimg.com/dm_video/1/vid/640x480/high.mp4" {
		t.Fatalf("video attachment: %+v", a)
	}

	// An mp4 off X's hosts is never picked, even at the top bitrate; with none left the video is
	// dropped and its link stays in the text.
	mixed := xConvTMsg(false, "1607", "100-200", "200", "")
	mixed.MessageData.Attachment = &types.Attachment{Video: &types.AttachmentInfo{VideoInfo: types.VideoInfo{Variants: variants}}}
	if a := xConvTOne(t, c, mixed).Attach; len(a) != 1 || xConvTParse(t, a[0].MediaRef).URL != "https://video.twimg.com/dm_video/1/vid/640x480/high.mp4" {
		t.Fatalf("mixed variants: %+v", a)
	}
	foreign := xConvTMsg(false, "1603", "100-200", "200", "https://t.co/v2")
	foreign.MessageData.Attachment = &types.Attachment{Video: &types.AttachmentInfo{VideoInfo: types.VideoInfo{Variants: []types.Variant{variants[0], variants[3]}}}}
	got = xConvTOne(t, c, foreign)
	if len(got.Attach) != 0 || got.BodyText != "https://t.co/v2" {
		t.Fatalf("no mp4: %q %+v", got.BodyText, got.Attach)
	}

	gif := xConvTMsg(false, "1604", "100-200", "200", "")
	gif.MessageData.Attachment = &types.Attachment{AnimatedGif: &types.AttachmentInfo{Type: "animated_gif", VideoInfo: types.VideoInfo{Variants: variants[1:2]}}}
	if a := xConvTOne(t, c, gif).Attach; len(a) != 1 || a[0].Kind != "gif" || a[0].Mime != "video/mp4" || a[0].Name != "gif-1604-1.mp4" {
		t.Fatalf("gif: %+v", a)
	}

	// Media given only as the message's entity media (no attachment field set).
	ent := xConvTMsg(false, "1605", "100-200", "200", "pic https://t.co/p")
	ent.MessageData.Attachment = &types.Attachment{}
	ent.MessageData.Entities = &types.Entities{Media: []types.AttachmentInfo{{Type: "photo", MediaURLHTTPS: "https://pbs.twimg.com/dm/1.jpg"}}}
	if got := xConvTOne(t, c, ent); len(got.Attach) != 1 || got.Attach[0].Kind != "image" || got.BodyText != "pic" {
		t.Fatalf("entity media: %q %+v", got.BodyText, got.Attach)
	}

	// A photo link off X's hosts is refused, so the message keeps only its text.
	bad := xConvTMsg(false, "1606", "100-200", "200", "x")
	bad.MessageData.Attachment = &types.Attachment{Photo: &types.AttachmentInfo{MediaURLHTTPS: "https://evil.example/a.jpg"}}
	if got := xConvTOne(t, c, bad); len(got.Attach) != 0 {
		t.Fatalf("foreign photo kept: %+v", got.Attach)
	}
}

func TestXConvXChatMedia(t *testing.T) {
	c := xConvTCtx(true)
	key := func(att string) *crypto.AttachmentKeyInfo {
		return &crypto.AttachmentKeyInfo{SenderID: "200", MessageID: "0b7c4a62-5f0e-4d4e-9a57-1f2d3c4b5a69", AttachmentID: att}
	}
	m := xConvTMsg(true, "7200", "100:200", "200", "five things")
	m.ConversationKeyVersion = "1712345678901"
	m.MessageData.Attachments = []*types.Attachment{
		{Photo: &types.AttachmentInfo{IDStr: "a1", MediaHashKey: "hashA", MediaURLHTTPS: "https://ton.x.com/i/ton/data/dm/1/2/a.png",
			OriginalInfo: types.OriginalInfo{Width: 640, Height: 480}, FilesizeBytes: 1234}, XChatKind: "media", XChatKeyInfo: key("a1")},
		{Video: &types.AttachmentInfo{MediaHashKey: "hashB", VideoInfo: types.VideoInfo{DurationMillis: 4600}}, XChatKind: "media", XChatKeyInfo: key("a2")},
		{Video: &types.AttachmentInfo{MediaHashKey: "hashC", AudioOnly: true, VideoInfo: types.VideoInfo{DurationMillis: 2400}}, XChatKind: "media", XChatKeyInfo: key("a3")},
		{AnimatedGif: &types.AttachmentInfo{MediaHashKey: "hashD"}, XChatKind: "media", XChatKeyInfo: key("a4")},
		{File: &types.AttachmentInfo{MediaHashKey: "hashE", Filename: "Report\nQ1.pdf", FilesizeBytes: 999}, XChatKind: "media"},
		{XChatKind: "money"},
		nil,
	}
	m.MessageData.Attachment = m.MessageData.Attachments[0]
	got := xConvTOne(t, c, m)
	if got.BodyText != "five things" || len(got.Attach) != 5 {
		t.Fatalf("x chat media: %q %d attachments", got.BodyText, len(got.Attach))
	}
	want := []struct {
		kind, mime, name, hash, url, att string
		dur                              int
	}{
		{"image", "image/png", "photo-7200-1.png", "hashA", "https://ton.x.com/i/ton/data/dm/1/2/a.png", "a1", 0},
		{"video", "video/mp4", "video-7200-2.mp4", "hashB", "", "a2", 5},
		{"voice", "audio/mp4", "voice-7200-3.m4a", "hashC", "", "a3", 2},
		{"gif", "image/gif", "gif-7200-4.gif", "hashD", "", "a4", 0},
		{"document", "application/pdf", "ReportQ1.pdf", "hashE", "", "", 0},
	}
	for i, w := range want {
		a := got.Attach[i]
		if a.Kind != w.kind || a.Mime != w.mime || a.Name != w.name || a.Duration != w.dur || a.URL != "" {
			t.Errorf("attachment %d: %+v", i, a)
			continue
		}
		r := xConvTParse(t, a.MediaRef)
		if r.Kind != xMediaXChat || r.ConversationID != "100:200" || r.MediaHashKey != w.hash || r.KeyVersion != "1712345678901" ||
			r.URL != w.url || r.Mime != w.mime || r.Name != w.name {
			t.Errorf("ref %d: %+v", i, r)
		}
		if w.att == "" {
			if r.KeyInfo != nil {
				t.Errorf("ref %d: key %+v", i, r.KeyInfo)
			}
		} else if r.KeyInfo == nil || *r.KeyInfo != *key(w.att) {
			t.Errorf("ref %d: key %+v", i, r.KeyInfo)
		}
	}
	if a := got.Attach[0]; a.Size != 1234 || a.Width != 640 || a.Height != 480 {
		t.Errorf("photo sizes: %+v", a)
	}

	// Group media: the conversation id DownloadXChatMedia wants is "g<id>"; an mp4 variant
	// makes a gif an mp4 and becomes the fallback URL; a bad key version is left out.
	g := xConvTMsg(true, "7201", "g300", "200", "")
	g.MessageData.ConversationKeyVersion = "bad/kv"
	g.MessageData.Attachments = []*types.Attachment{{AnimatedGif: &types.AttachmentInfo{MediaHashKey: "hashF",
		VideoInfo: types.VideoInfo{Variants: []types.Variant{{ContentType: "video/mp4", URL: "https://video.twimg.com/dm_gif/1/g.mp4"}}}}}}
	a := xConvTOne(t, c, g).Attach
	if len(a) != 1 || a[0].Mime != "video/mp4" || a[0].Name != "gif-7201-1.mp4" {
		t.Fatalf("group gif: %+v", a)
	}
	if r := xConvTParse(t, a[0].MediaRef); r.ConversationID != "g300" || r.KeyVersion != "" || r.URL != "https://video.twimg.com/dm_gif/1/g.mp4" {
		t.Fatalf("group gif ref: %+v", r)
	}

	// A media hash X Chat's download would choke on drops the attachment, not the message.
	h := xConvTMsg(true, "7202", "100:200", "200", "x")
	h.MessageData.Attachments = []*types.Attachment{{Photo: &types.AttachmentInfo{MediaHashKey: "../../etc"}}}
	if a := xConvTOne(t, c, h).Attach; len(a) != 0 {
		t.Fatalf("bad hash kept: %+v", a)
	}
}

func TestXConvShares(t *testing.T) {
	c := xConvTCtx(false)
	card := xConvTMsg(false, "1700", "100-200", "200", "read https://t.co/card1")
	card.MessageData.Entities = &types.Entities{URLs: []types.URLs{{URL: "https://t.co/card1", ExpandedURL: "https://example.com/a", Indices: []int{5, 23}}}}
	card.MessageData.Attachment = &types.Attachment{Card: &types.AttachmentCard{BindingValues: types.AttachmentCardBinding{
		CardURL:     types.AttachmentCardBindingValue{StringValue: "https://t.co/card1"},
		Title:       types.AttachmentCardBindingValue{StringValue: "Example &amp; Co"},
		Description: types.AttachmentCardBindingValue{StringValue: "A page"},
	}}}
	got := xConvTOne(t, c, card)
	want := []Attachment{{Kind: "share", Share: &Share{URL: "https://example.com/a", Title: "Example & Co", Caption: "A page", Kind: "link"}}}
	if got.BodyText != "read https://example.com/a" || !reflect.DeepEqual(got.Attach, want) {
		t.Fatalf("card: %q %+v", got.BodyText, got.Attach)
	}

	// X Chat card with a sealed banner picture.
	xc := xConvTCtx(true)
	bc := xConvTMsg(true, "7300", "100:200", "200", "https://t.co/c2")
	bc.MessageData.Attachments = []*types.Attachment{{Card: &types.AttachmentCard{BindingValues: types.AttachmentCardBinding{
		CardURL: types.AttachmentCardBindingValue{StringValue: "https://www.instagram.com/reel/abc/"},
		Title:   types.AttachmentCardBindingValue{StringValue: "A reel"},
	}}, URLBannerMediaHashKey: "bannerH", XChatKind: "url", XChatKeyInfo: &crypto.AttachmentKeyInfo{SenderID: "200", MessageID: "m-7300", AttachmentID: "c1"}}}
	got = xConvTOne(t, xc, bc)
	if len(got.Attach) != 1 || got.Attach[0].Share == nil || got.Attach[0].Share.Kind != "reel" || got.Attach[0].Mime != "image/jpeg" {
		t.Fatalf("banner card: %+v", got.Attach)
	}
	if r := xConvTParse(t, got.Attach[0].MediaRef); r.Kind != xMediaXChat || r.MediaHashKey != "bannerH" || r.KeyInfo == nil || r.KeyInfo.AttachmentID != "c1" {
		t.Fatalf("banner ref: %+v", r)
	}

	// A card whose link isn't http(s) keeps its title, never the link.
	js := xConvTMsg(false, "1701", "100-200", "200", "")
	js.MessageData.Attachment = &types.Attachment{Card: &types.AttachmentCard{BindingValues: types.AttachmentCardBinding{
		CardURL: types.AttachmentCardBindingValue{StringValue: "javascript:alert(1)"},
		Title:   types.AttachmentCardBindingValue{StringValue: "Title"},
	}}}
	if a := xConvTOne(t, c, js).Attach; len(a) != 1 || a[0].Share.URL != "" || a[0].Share.Title != "Title" {
		t.Fatalf("js card: %+v", a)
	}

	tw := xConvTMsg(false, "1702", "100-200", "200", "https://t.co/tw1")
	tw.MessageData.Attachment = &types.Attachment{Tweet: &types.AttachmentTweet{
		ExpandedURL: "https://x.com/bo_test/status/123",
		Status: types.AttachmentTweetStatus{FullText: "hello &amp; bye", User: types.User{Name: "Bo", ScreenName: "bo_test"},
			Entities: types.Entities{Media: []types.AttachmentInfo{{Type: "photo", MediaURLHTTPS: "https://pbs.twimg.com/media/p1.jpg",
				OriginalInfo: types.OriginalInfo{Width: 100, Height: 50}}}}},
	}}
	got = xConvTOne(t, c, tw)
	wantTw := Attachment{Kind: "share", Mime: "image/jpeg", Width: 100, Height: 50,
		MediaRef: `{"v":1,"t":"legacy","url":"https://pbs.twimg.com/media/p1.jpg","mime":"image/jpeg"}`,
		Share:    &Share{URL: "https://x.com/bo_test/status/123", Title: "Bo on X", Author: "bo_test", Caption: "hello & bye", Kind: "post"}}
	if len(got.Attach) != 1 || !reflect.DeepEqual(got.Attach[0], wantTw) {
		t.Fatalf("tweet:\n got %+v %+v\nwant %+v", got.Attach, got.Attach[0].Share, wantTw)
	}

	// X Chat gives a post as its link only.
	xt := xConvTMsg(true, "7301", "100:200", "200", "https://x.com/bo_test/status/123")
	xt.MessageData.Attachments = []*types.Attachment{{Tweet: &types.AttachmentTweet{ExpandedURL: "https://x.com/bo_test/status/123"}, XChatKind: "post"}}
	if a := xConvTOne(t, xc, xt).Attach; len(a) != 1 || a[0].Share.Title != "Post on X" || a[0].MediaRef != "" {
		t.Fatalf("x chat post: %+v", a)
	}
}

func TestXConvReplyTTLPending(t *testing.T) {
	c := xConvTCtx(false)
	m := xConvTMsg(false, "1800", "100-200", "200", "yes")
	m.MessageData.ReplyData = types.ReplyData{ID: "1400", Text: " earlier &amp; more ", SenderID: "100"}
	m.MessageData.TTL = 24 * time.Hour
	f := false
	m.Trusted = &f
	got := xConvTOne(t, c, m)
	if got.ReplyToID != "x:1400" || got.QuotedText != "earlier & more" || got.PlatformStatus != "pending" ||
		got.ExpiresAt == nil || !got.ExpiresAt.Equal(xConvTAt.Add(24*time.Hour)) || got.Mentioned {
		t.Fatalf("reply/ttl/pending: %+v", got)
	}

	tr := true
	m.Trusted = &tr
	m.MessageData.ReplyData.ID = "1800" // a reply to itself is no reply
	if got := xConvTOne(t, c, m); got.ReplyToID != "" || got.PlatformStatus != "" {
		t.Fatalf("trusted / self reply: %+v", got)
	}
	c.Pending, c.History = true, true
	if got := xConvTOne(t, c, m); got.PlatformStatus != "pending" || !got.History {
		t.Fatalf("pending ctx: %+v", got)
	}
}

func TestXConvEdits(t *testing.T) {
	// A legacy message already edited when we see it: the message, and an edit for a row we hold.
	c := xConvTCtx(false)
	m := xConvTMsg(false, "1900", "100-200", "200", "Edited: new words")
	m.MessageData.EditCount = 1
	outs := xConvEvent(c, m)
	if len(outs) != 2 || outs[0].Type != EvMessage || outs[1].Type != EvMessageEdit {
		t.Fatalf("legacy edited: %+v", outs)
	}
	msg := outs[0].Payload.(*Message)
	ed := outs[1].Payload.(*MessageEdit)
	if msg.BodyText != "new words" || !reflect.DeepEqual(ed, &MessageEdit{ExternalID: "x:1900", ThreadID: "100-200", BodyText: "new words", EditedAt: msg.SentAt}) {
		t.Fatalf("legacy edited: %+v / %+v", msg, ed)
	}
	if outs := xConvEvent(xConvTCtx(true), xConvTMsg(true, "7400", "100:200", "200", "x")); len(outs) != 1 {
		t.Fatalf("x chat message: %d events", len(outs))
	}

	// Legacy edit event: target MessageData.ID, else the entry id; time from the snowflake.
	le := &types.MessageEdit{ID: "1865000000000000001", ConversationID: "100-200", MessageData: types.MessageData{Text: "Edited: hi &amp; bye"}}
	got, ok := xConvEdit(c, le)
	if !ok || got.ExternalID != "x:1865000000000000001" || got.BodyText != "hi & bye" || got.EditedAt.IsZero() {
		t.Fatalf("legacy edit: %+v %v", got, ok)
	}

	// X Chat: the target is the edited message's sequence id, never a uuid or the edit's own.
	xc := xConvTCtx(true)
	xe := &types.MessageEdit{ID: "7410", SequenceID: "7410", ConversationID: "100:200", MessageData: types.MessageData{ID: "7400", Time: xConvTMs, Text: "fixed"}}
	outs = xConvEvent(xc, xe)
	if !reflect.DeepEqual(outs, []xConvOut{{EvMessageEdit, &MessageEdit{ExternalID: "x:7400", ThreadID: "100-200", BodyText: "fixed", EditedAt: xConvTAt}}}) {
		t.Fatalf("x chat edit: %+v", outs)
	}
	for name, target := range map[string]string{"uuid": "0b7c4a62-5f0e-4d4e-9a57-1f2d3c4b5a69", "own seq": "7410", "empty": ""} {
		e := *xe
		e.MessageData.ID = target
		if got, ok := xConvEdit(xc, &e); ok {
			t.Errorf("x chat edit %s: kept %+v", name, got)
		}
	}
	e := *xe
	e.MessageData.Time = ""
	if _, ok := xConvEdit(xc, &e); ok {
		t.Errorf("x chat edit without a time kept")
	}
}

func TestXConvDeletes(t *testing.T) {
	d := &types.MessageDelete{ConversationID: "g300", Messages: []types.MessagesDeleted{{MessageID: "1500"}, {MessageID: "1500"}, {MessageID: "bad"}, {MessageID: "1501"}}}
	outs := xConvEvent(xConvTCtx(false), d)
	want := []xConvOut{
		{EvMessageDelete, &MessageDelete{ExternalID: "x:1500", ThreadID: "300", ForAll: true}},
		{EvMessageDelete, &MessageDelete{ExternalID: "x:1501", ThreadID: "300", ForAll: true}},
	}
	if !reflect.DeepEqual(outs, want) {
		t.Fatalf("deletes: %+v", outs)
	}
	if outs := xConvEvent(xConvTCtx(false), &types.MessageDelete{ConversationID: "nope", Messages: d.Messages}); outs != nil {
		t.Fatalf("bad thread: %+v", outs)
	}
}

func TestXConvReactions(t *testing.T) {
	c := xConvTCtx(false)
	outs := xConvEvent(c, &types.MessageReactionCreate{ID: "1950", Time: xConvTMs, ConversationID: "200-100", MessageID: "1500", ReactionKey: "funny", SenderID: "200"})
	want := []xConvOut{{EvReaction, &Reaction{ExternalID: "x:1500", ThreadID: "100-200", Sender: xConvTBo, Emoji: "😂", At: xConvTAt}}}
	if !reflect.DeepEqual(outs, want) {
		t.Fatalf("legacy reaction: %+v", outs)
	}

	r, ok := xConvReaction(c, &types.MessageReaction{ID: "1951", Time: xConvTMs, ConversationID: "100-200", MessageID: "1500", EmojiReaction: "❤", ReactionKey: "agree", SenderID: "200"}, false)
	if !ok || r.Emoji != "❤️" {
		t.Fatalf("emoji wins over the key, fully qualified: %+v", r)
	}

	outs = xConvEvent(c, &types.MessageReactionDelete{ID: "1952", Time: xConvTMs, ConversationID: "100-200", MessageID: "1500", ReactionKey: "funny"})
	if len(outs) != 1 {
		t.Fatalf("removal: %+v", outs)
	}
	if rr := outs[0].Payload.(*Reaction); rr.Emoji != "" || !rr.FromMe || rr.Sender.Handle != "100" {
		t.Fatalf("removal by us (no sender): %+v", rr)
	}

	// Legacy: no time -> the reaction id's snowflake. X Chat: no time -> dropped.
	if r, ok := xConvReaction(c, &types.MessageReaction{ID: "1865000000000000002", ConversationID: "100-200", MessageID: "1500", EmojiReaction: "👍", SenderID: "200"}, false); !ok || r.At.IsZero() {
		t.Fatalf("legacy snowflake time: %+v %v", r, ok)
	}
	xc := xConvTCtx(true)
	ok7 := &types.MessageReaction{ID: "7500", Time: xConvTMs, ConversationID: "100:200", MessageID: "7400", EmojiReaction: "👍", SenderID: "100"}
	if r, ok := xConvReaction(xc, ok7, false); !ok || r.ExternalID != "x:7400" || !r.FromMe || r.Emoji != "👍" {
		t.Fatalf("x chat reaction: %+v %v", r, ok)
	}
	drops := map[string]types.MessageReaction{
		"x chat own seq":   {ID: "7500", Time: xConvTMs, ConversationID: "100:200", MessageID: "7500", EmojiReaction: "👍"},
		"x chat uuid":      {ID: "7500", Time: xConvTMs, ConversationID: "100:200", MessageID: "0b7c4a62-5f0e", EmojiReaction: "👍"},
		"x chat no time":   {ID: "7500", ConversationID: "100:200", MessageID: "7400", EmojiReaction: "👍"},
		"unknown key":      {ID: "7500", Time: xConvTMs, ConversationID: "100:200", MessageID: "7400", ReactionKey: "shrug"},
		"bad sender":       {ID: "7500", Time: xConvTMs, ConversationID: "100:200", MessageID: "7400", EmojiReaction: "👍", SenderID: "bo"},
		"bad conversation": {ID: "7500", Time: xConvTMs, ConversationID: "abc", MessageID: "7400", EmojiReaction: "👍"},
	}
	for name, r := range drops {
		if got, ok := xConvReaction(xc, &r, false); ok {
			t.Errorf("%s: kept %+v", name, got)
		}
	}
	// A removal needs no emoji.
	if _, ok := xConvReaction(xc, &types.MessageReaction{ID: "7501", Time: xConvTMs, ConversationID: "100:200", MessageID: "7400", SenderID: "200"}, true); !ok {
		t.Errorf("x chat removal dropped")
	}
}

func TestXConvGroupName(t *testing.T) {
	c := xConvTCtx(true)
	outs := xConvEvent(c, &types.ConversationNameUpdate{ConversationID: "g300", ConversationName: "  Team  "})
	if !reflect.DeepEqual(outs, []xConvOut{{EvChatState, &ChatState{ThreadID: "300", Name: "Team"}}}) {
		t.Fatalf("rename: %+v", outs)
	}
	sealed := "1712345678901:" + base64.StdEncoding.EncodeToString(make([]byte, 48))
	if outs := xConvEvent(c, &types.ConversationNameUpdate{ConversationID: "g300", ConversationName: sealed}); outs != nil {
		t.Fatalf("sealed name shown: %+v", outs)
	}
	if outs := xConvEvent(c, &types.ConversationNameUpdate{ConversationID: "g300", ConversationName: base64.RawStdEncoding.EncodeToString(make([]byte, 41))}); outs != nil {
		t.Fatalf("sealed name (raw base64) shown: %+v", outs)
	}
	var gotConv string
	c.DecryptName = func(conv, enc string) (string, bool) {
		gotConv = conv
		return " Secret team ", enc == sealed
	}
	s, ok := xConvGroupName(c, &types.ConversationNameUpdate{ConversationID: "g300", ConversationName: sealed})
	if !ok || s.Name != "Secret team" || gotConv != "g300" {
		t.Fatalf("opened name: %+v %v %q", s, ok, gotConv)
	}
	for name, u := range map[string]*types.ConversationNameUpdate{
		"dm":    {ConversationID: "100:200", ConversationName: "Team"},
		"blank": {ConversationID: "g300", ConversationName: "   "},
		"nil":   nil,
	} {
		if s, ok := xConvGroupName(c, u); ok {
			t.Errorf("%s: kept %+v", name, s)
		}
	}
	if !xConvEncryptedName(sealed) || xConvEncryptedName("Weekend plans") || xConvEncryptedName("Team") || xConvEncryptedName("") {
		t.Errorf("xConvEncryptedName")
	}
}

func TestXConvNotices(t *testing.T) {
	c := xConvTCtx(true)
	call := func(id, conv string, n types.MessageNotice) *types.Message {
		m := xConvTMsg(true, id, conv, xConvServiceAccount, "")
		m.MessageData.Notice = &n
		return m
	}
	got := xConvTOne(t, c, call("7600", "100:200", types.MessageNotice{Type: types.MessageNoticeCallEnded, DurationSeconds: 65, SenderID: xConvServiceAccount}))
	if got.Direction != "inbound" || got.Sender != xConvTBo || !reflect.DeepEqual(got.Activity, &Activity{Kind: "call", Video: true, Outcome: "answered", DurationS: 65}) {
		t.Fatalf("ended call: %+v %+v", got, got.Activity)
	}
	got = xConvTOne(t, c, call("7601", "100:200", types.MessageNotice{Type: types.MessageNoticeCallMissed, AudioOnly: true, SenderID: "100"}))
	if got.Direction != "outbound" || !reflect.DeepEqual(got.Activity, &Activity{Kind: "call", Outcome: "missed"}) {
		t.Fatalf("missed call: %+v %+v", got, got.Activity)
	}
	got = xConvTOne(t, c, call("7602", "100:200", types.MessageNotice{Type: types.MessageNoticeCallStarted}))
	if !reflect.DeepEqual(got.Activity, &Activity{Kind: "call", Video: true}) {
		t.Fatalf("started call: %+v", got.Activity)
	}
	if outs := xConvEvent(c, call("7603", "g300", types.MessageNotice{Type: types.MessageNoticeCallEnded})); outs != nil {
		t.Fatalf("group notice from the service account: %+v", outs)
	}

	und := call("7604", "100:200", types.MessageNotice{Type: types.MessageNoticeUndecryptable})
	und.ConversationKeyVersion = "1712345678901"
	if outs := xConvEvent(c, und); outs != nil {
		t.Fatalf("undecryptable emitted: %+v", outs)
	}
	if kv, ok := xConvUndecryptable(und); !ok || kv != "1712345678901" {
		t.Fatalf("xConvUndecryptable: %q %v", kv, ok)
	}
	und.MessageData.Notice.KeyVersion = "1712345678999"
	if kv, _ := xConvUndecryptable(und); kv != "1712345678999" {
		t.Fatalf("notice key version first: %q", kv)
	}
	if _, ok := xConvUndecryptable(xConvTMsg(true, "7605", "100:200", "200", "x")); ok {
		t.Fatalf("plain message called undecryptable")
	}
}

func TestXConvUnsupported(t *testing.T) {
	c := xConvTCtx(false) // the event itself says X Chat
	outs := xConvEvent(c, &types.XChatUnsupportedMessage{SequenceID: "7700", ConversationID: "100:200", SenderID: "200", Time: xConvTMs, Version: 9})
	if len(outs) != 1 {
		t.Fatalf("unsupported: %+v", outs)
	}
	m := outs[0].Payload.(*Message)
	if m.Unsupported != "x_unsupported" || !m.Encrypted || m.ExternalID != "x:7700" || m.ThreadID != "100-200" || m.BodyText != "" {
		t.Fatalf("unsupported: %+v", m)
	}

	// Only attachments we can't show: kept, named by X Chat's kind.
	pay := xConvTMsg(true, "7701", "100:200", "200", "")
	pay.MessageData.Attachments = []*types.Attachment{nil, {XChatKind: "payment_receipt"}}
	if got := xConvTOne(t, xConvTCtx(true), pay); got.Unsupported != "x_payment_receipt" {
		t.Fatalf("payment: %+v", got)
	}
	odd := xConvTMsg(true, "7702", "100:200", "200", "")
	odd.MessageData.Attachments = []*types.Attachment{{XChatKind: "Bad Kind!"}}
	if got := xConvTOne(t, xConvTCtx(true), odd); got.Unsupported != "x_unsupported" {
		t.Fatalf("odd kind: %+v", got)
	}

	// Event types we don't convert.
	for _, e := range []types.TwitterEvent{&types.XChatTyping{}, &types.ParticipantsJoin{},
		&types.ConversationCreate{}, &types.TrustConversation{}, &types.XChatKeyChange{}, &types.PollingError{}, nil} {
		if outs := xConvEvent(c, e); outs != nil {
			t.Errorf("%T: %+v", e, outs)
		}
	}
}

func TestXConvRead(t *testing.T) {
	c := xConvTCtx(false)
	// The account's own read, no sender (the inbox's last read): read_self, up to the message's own time.
	outs := xConvEvent(c, &types.ConversationRead{ConversationID: "200-100", LastReadEventID: "1865000000000000002"})
	upTo := methods.ParseSnowflake("1865000000000000002")
	want := []xConvOut{{EvReceipt, &Receipt{ThreadID: "100-200", ExternalIDs: []string{"x:1865000000000000002"}, Type: "read_self",
		From: Party{Handle: "100"}, At: upTo, ReadUpTo: &upTo}}}
	if !reflect.DeepEqual(outs, want) {
		t.Fatalf("own read: %+v", outs)
	}
	// Bo read it: read, from Bo; never past when it was read.
	r, ok := xConvRead(c, &types.ConversationRead{ID: "1950", Time: xConvTMs, ConversationID: "100-200", LastReadEventID: "2005000000000000002", SenderID: "200"})
	if !ok || r.Type != "read" || r.From != xConvTBo || !r.At.Equal(xConvTAt) || !r.ReadUpTo.Equal(xConvTAt) {
		t.Fatalf("bo's read: %+v %v", r, ok)
	}
	// A group: anyone in it.
	if r, ok := xConvRead(c, &types.ConversationRead{ConversationID: "300", LastReadEventID: "1865000000000000002", SenderID: "400"}); !ok || r.ThreadID != "300" || r.Type != "read" {
		t.Fatalf("group read: %+v %v", r, ok)
	}

	// X Chat: sequence ids are no times, so up to when it was read.
	xc := xConvTCtx(true)
	r, ok = xConvRead(xc, &types.ConversationRead{ID: "7600", Time: xConvTMs, ConversationID: "100:200", LastReadEventID: "7500", SenderID: "100"})
	if !ok || r.ThreadID != "100-200" || r.Type != "read_self" || !reflect.DeepEqual(r.ExternalIDs, []string{"x:7500"}) || !r.ReadUpTo.Equal(xConvTAt) {
		t.Fatalf("x chat own read: %+v %v", r, ok)
	}
	drops := map[string]struct {
		c xConvCtx
		r types.ConversationRead
	}{
		"no last read":      {c, types.ConversationRead{ConversationID: "100-200"}},
		"last read uuid":    {xc, types.ConversationRead{Time: xConvTMs, ConversationID: "100:200", LastReadEventID: "0b7c4a62-5f0e"}},
		"bad conversation":  {c, types.ConversationRead{ConversationID: "abc", LastReadEventID: "1865000000000000002"}},
		"not in the dm":     {c, types.ConversationRead{ConversationID: "100-200", LastReadEventID: "1865000000000000002", SenderID: "300"}},
		"someone else's dm": {c, types.ConversationRead{ConversationID: "200-300", LastReadEventID: "1865000000000000002"}},
		"bad sender":        {c, types.ConversationRead{ConversationID: "300", LastReadEventID: "1865000000000000002", SenderID: "bo"}},
		"x chat no time":    {xc, types.ConversationRead{ConversationID: "100:200", LastReadEventID: "7500"}},
	}
	for name, d := range drops {
		if got, ok := xConvRead(d.c, &d.r); ok {
			t.Errorf("%s: kept %+v", name, got)
		}
	}
	if _, ok := xConvRead(xConvCtx{}, &types.ConversationRead{ConversationID: "100-200", LastReadEventID: "1865000000000000002"}); ok {
		t.Errorf("kept with no account")
	}
}

func TestXConvContact(t *testing.T) {
	got, ok := xConvContact("200", &types.User{Name: " Bo ", ScreenName: "@bo", ProfileImageURLHTTPS: "https://pbs.twimg.com/profile_images/1/a_normal.jpg"})
	if !ok || got != (ContactInfo{Handle: "200", Name: "Bo", Source: "profile", Username: "bo", AvatarURL: "https://pbs.twimg.com/profile_images/1/a_normal.jpg"}) {
		t.Fatalf("contact: %+v", got)
	}
	got, _ = xConvContact("", &types.User{ID: 555, ProfileImageURLHTTPS: "https://evil.example/a.jpg", ProfileImageURL: "http://pbs.twimg.com/profile_images/2/b.jpg"})
	if got.Handle != "555" || got.AvatarURL != "https://pbs.twimg.com/profile_images/2/b.jpg" {
		t.Fatalf("fallbacks: %+v", got)
	}
	if got, _ := xConvContact("", &types.User{IDStr: "556", ProfileImageURLHTTPS: "https://ton.x.com/a.jpg"}); got.Handle != "556" || got.AvatarURL != "" {
		t.Fatalf("avatar off the picture host: %+v", got)
	}
	for _, bad := range []struct {
		id string
		u  *types.User
	}{{"abc", &types.User{}}, {"", &types.User{}}, {"200", nil}} {
		if got, ok := xConvContact(bad.id, bad.u); ok {
			t.Errorf("kept %+v", got)
		}
	}
}

// TestXConvPartyPicture: a message names its people with the picture link their contact event gives (the
// inbox can name someone a batch before the message that adds them, and doesn't say it twice); never ours.
func TestXConvPartyPicture(t *testing.T) {
	const pic = "https://pbs.twimg.com/profile_images/1/bo_normal.jpg"
	for _, encrypted := range []bool{false, true} {
		c := xConvTCtx(encrypted)
		c.Users["200"].ProfileImageURLHTTPS = pic
		c.Users["100"] = &types.User{Name: "Me", ScreenName: "me_test", ProfileImageURLHTTPS: "https://pbs.twimg.com/profile_images/9/me_normal.jpg"}
		bo := Party{Handle: "200", Name: "Bo Test", Username: "bo_test", AvatarURL: pic}
		conv := "100-200"
		if encrypted {
			conv = "100:200"
		}

		in := xConvTOne(t, c, xConvTMsg(encrypted, "7900", conv, "200", "hi"))
		if in.Sender != bo || in.OtherParty == nil || *in.OtherParty != bo {
			t.Fatalf("encrypted=%v inbound: sender %+v, other %+v", encrypted, in.Sender, in.OtherParty)
		}
		out := xConvTOne(t, c, xConvTMsg(encrypted, "7901", conv, "100", "hey"))
		if out.Direction != "outbound" || out.Sender.AvatarURL != "" || out.OtherParty == nil || *out.OtherParty != bo {
			t.Fatalf("encrypted=%v outbound: sender %+v, other %+v", encrypted, out.Sender, out.OtherParty)
		}
		// A link off X's picture host is none, as the contact event has it.
		c.Users["200"].ProfileImageURLHTTPS = "https://evil.example/bo.jpg"
		if got := xConvTOne(t, c, xConvTMsg(encrypted, "7902", conv, "200", "hi")).Sender; got.AvatarURL != "" || got.Name != "Bo Test" {
			t.Fatalf("encrypted=%v off-host link: %+v", encrypted, got)
		}
	}
}

func TestXConvMimeAndNames(t *testing.T) {
	for name, want := range map[string]string{
		"a.PDF": "application/pdf", "b.docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
		"c": "application/octet-stream", "d.nope-ext": "application/octet-stream", "e.M4A": "audio/mp4",
	} {
		if got := xConvFileMime(name); got != want {
			t.Errorf("xConvFileMime(%q) = %q, want %q", name, got, want)
		}
	}
	if xConvPhotoMime("https://pbs.twimg.com/a.png?format=x", "") != "image/png" || xConvPhotoMime("https://pbs.twimg.com/a.jpg", "") != "image/jpeg" ||
		xConvPhotoMime("", "shot.png") != "image/png" {
		t.Errorf("xConvPhotoMime")
	}
	// A file with no usable name gets one from the message id.
	m := xConvTMsg(true, "7800", "100:200", "200", "")
	m.MessageData.Attachments = []*types.Attachment{{File: &types.AttachmentInfo{MediaHashKey: "h", Filename: "\x00\n"}}}
	if a := xConvTOne(t, xConvTCtx(true), m).Attach; len(a) != 1 || a[0].Name != "file-7800-1" || a[0].Mime != "application/octet-stream" {
		t.Fatalf("nameless file: %+v", a)
	}
}

// TestXConvNothingLogs: the conversion and media_ref code never logs, prints or opens anything.
func TestXConvNothingLogs(t *testing.T) {
	files, err := filepath.Glob("x_*.go")
	if err != nil {
		t.Fatal(err)
	}
	checked := 0
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || !(strings.HasPrefix(f, "x_convert") || strings.HasPrefix(f, "x_media")) {
			continue
		}
		checked++
		file, err := parser.ParseFile(token.NewFileSet(), f, nil, 0)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		for _, imp := range file.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			if p == "fmt" || p == "os" || p == "net" || p == "net/http" || p == "io/ioutil" || strings.Contains(p, "log") ||
				strings.Contains(p, "connector") {
				t.Errorf("%s imports %s", f, p)
			}
		}
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			switch fn := call.Fun.(type) {
			case *ast.Ident:
				if fn.Name == "print" || fn.Name == "println" || fn.Name == "panic" || fn.Name == "logf" {
					t.Errorf("%s calls %s", f, fn.Name)
				}
			case *ast.SelectorExpr:
				switch fn.Sel.Name {
				case "Info", "Debug", "Warn", "Error", "Trace", "Msg", "Msgf", "Printf", "Println", "Fatal":
					if fn.Sel.Name != "Error" || len(call.Args) > 0 {
						t.Errorf("%s calls .%s", f, fn.Sel.Name)
					}
				}
			}
			return true
		})
	}
	if checked < 3 {
		t.Fatalf("checked %d files", checked)
	}
}

// TestXConvOnlyOurThreads: a 1:1 chat we aren't in, or someone who isn't in ours, never becomes
// a chat, a reaction, an edit or a delete of ours.
func TestXConvOnlyOurThreads(t *testing.T) {
	for _, enc := range []bool{false, true} {
		c := xConvTCtx(enc)
		theirs, ours, group, notes := "200-400", "100-200", "300", "100-100"
		if enc {
			theirs, ours, group, notes = "200:400", "100:200", "g300", "100:100"
		}
		if got, ok := xConvMessage(c, xConvTMsg(enc, "1600", theirs, "200", "x")); ok {
			t.Errorf("enc=%v: a message in a chat we aren't in was kept: %+v", enc, got)
		}
		if got, ok := xConvMessage(c, xConvTMsg(enc, "1601", ours, "400", "x")); ok {
			t.Errorf("enc=%v: a message from someone outside our chat was kept: %+v", enc, got)
		}
		react := func(conv, sender string) *types.MessageReaction {
			return &types.MessageReaction{ID: "1602", Time: xConvTMs, ConversationID: conv, MessageID: "1500", EmojiReaction: "👍", SenderID: sender}
		}
		if got, ok := xConvReaction(c, react(ours, "400"), false); ok {
			t.Errorf("enc=%v: a reaction from someone outside our chat was kept: %+v", enc, got)
		}
		if got, ok := xConvReaction(c, react(theirs, "200"), false); ok {
			t.Errorf("enc=%v: a reaction in a chat we aren't in was kept: %+v", enc, got)
		}
		if _, ok := xConvReaction(c, react(ours, "200"), false); !ok {
			t.Errorf("enc=%v: a reaction in our chat was dropped", enc)
		}
		if _, ok := xConvReaction(c, react(group, "400"), false); !ok {
			t.Errorf("enc=%v: a group reaction was dropped", enc)
		}
		del := &types.MessageDelete{ConversationID: theirs, Messages: []types.MessagesDeleted{{MessageID: "1500"}}}
		if outs := xConvDeletes(c, del); outs != nil {
			t.Errorf("enc=%v: a delete in a chat we aren't in was kept: %+v", enc, outs)
		}
		edit := func(conv string) *types.MessageEdit {
			return &types.MessageEdit{ID: "1865000000000000003", SequenceID: "1865000000000000003", ConversationID: conv,
				MessageData: types.MessageData{ID: "1500", Time: xConvTMs, Text: "x"}}
		}
		if got, ok := xConvEdit(c, edit(theirs)); ok {
			t.Errorf("enc=%v: an edit in a chat we aren't in was kept: %+v", enc, got)
		}
		if _, ok := xConvEdit(c, edit(ours)); !ok {
			t.Errorf("enc=%v: an edit in our chat was dropped", enc)
		}
		// A group's id names nobody, so anyone can write there.
		if _, ok := xConvMessage(c, xConvTMsg(enc, "1604", group, "400", "x")); !ok {
			t.Errorf("enc=%v: a group message was dropped", enc)
		}
		// Notes to self: both sides are us.
		got, ok := xConvMessage(c, xConvTMsg(enc, "1605", notes, "100", "note"))
		if !ok || got.Direction != "outbound" || got.ThreadID != "100-100" || got.OtherParty == nil || got.OtherParty.Handle != "100" {
			t.Errorf("enc=%v: notes to self: %+v %v", enc, got, ok)
		}
	}
}

// TestXConvTimeBounds: a time X couldn't have stamped is no time at all, and whatever comes out
// can be written as JSON (a year past 9999 can't, and that event would be lost without a word).
func TestXConvTimeBounds(t *testing.T) {
	for _, ms := range []string{"9223372036854775807", "253402300800000", "1765000000", "-5"} {
		// X Chat has nothing else to go by.
		m := xConvTMsg(true, "7900", "100:200", "200", "x")
		m.MessageData.Time, m.Time = ms, ms
		if got, ok := xConvMessage(xConvTCtx(true), m); ok {
			t.Errorf("x chat message with time %s kept: %v", ms, got.SentAt)
		}
		r := &types.MessageReaction{ID: "7901", Time: ms, ConversationID: "100:200", MessageID: "7900", EmojiReaction: "👍", SenderID: "200"}
		if got, ok := xConvReaction(xConvTCtx(true), r, false); ok {
			t.Errorf("x chat reaction with time %s kept: %v", ms, got.At)
		}
		e := &types.MessageEdit{ID: "7902", SequenceID: "7902", ConversationID: "100:200", MessageData: types.MessageData{ID: "7900", Time: ms, Text: "x"}}
		e.Time = ms
		if got, ok := xConvEdit(xConvTCtx(true), e); ok {
			t.Errorf("x chat edit with time %s kept: %v", ms, got.EditedAt)
		}
		// Legacy falls back to the time its id carries.
		l := xConvTMsg(false, "1865000000000000004", "100-200", "200", "x")
		l.MessageData.Time, l.Time = ms, ms
		got, ok := xConvMessage(xConvTCtx(false), l)
		if !ok || got.SentAt.Year() < 2020 || got.SentAt.Year() > 2100 {
			t.Fatalf("legacy message with time %s: %+v %v", ms, got, ok)
		}
		if _, err := json.Marshal(got); err != nil {
			t.Fatalf("legacy message with time %s can't be written: %v", ms, err)
		}
	}
	// A time to disappear at is written too.
	m := xConvTMsg(true, "7903", "100:200", "200", "x")
	m.MessageData.TTL = time.Duration(1<<63 - 1)
	got := xConvTOne(t, xConvTCtx(true), m)
	if _, err := json.Marshal(got); err != nil || got.ExpiresAt == nil {
		t.Fatalf("longest timer: %v %+v", err, got)
	}
}

// TestXConvEmbeddedReactions: the legacy inbox hands a message's reactions over inside it.
func TestXConvEmbeddedReactions(t *testing.T) {
	c := xConvTCtx(false)
	m := xConvTMsg(false, "1500", "100-200", "100", "hi")
	m.MessageReactions = []types.MessageReaction{
		{ID: "1950", Time: xConvTMs, ConversationID: "100-200", MessageID: "1500", ReactionKey: "like", SenderID: "200"},
		{EmojiReaction: "👍", SenderID: "100"}, // only who and what
		{ID: "1951", Time: xConvTMs, ConversationID: "200-400", MessageID: "9999", EmojiReaction: "🔥", SenderID: "200"}, // names another chat and message
		{ID: "1952", Time: xConvTMs, EmojiReaction: "🔥", SenderID: "400"},                                               // someone outside the chat
		{ID: "1953", Time: xConvTMs, ReactionKey: "shrug", SenderID: "200"},                                             // a word we don't know
	}
	before := append([]types.MessageReaction(nil), m.MessageReactions...)
	outs := xConvEvent(c, m)
	if len(outs) == 0 || outs[0].Type != EvMessage {
		t.Fatalf("message first: %+v", outs)
	}
	want := []xConvOut{
		{EvReaction, &Reaction{ExternalID: "x:1500", ThreadID: "100-200", Sender: xConvTBo, Emoji: xConvLegacyReactions["like"], At: xConvTAt}},
		{EvReaction, &Reaction{ExternalID: "x:1500", ThreadID: "100-200", Sender: Party{Handle: "100"}, Emoji: "👍", At: xConvTAt, FromMe: true}},
		{EvReaction, &Reaction{ExternalID: "x:1500", ThreadID: "100-200", Sender: xConvTBo, Emoji: "🔥", At: xConvTAt}},
	}
	if !reflect.DeepEqual(outs[1:], want) {
		t.Fatalf("reactions:\n got %+v\nwant %+v", outs[1:], want)
	}
	if !reflect.DeepEqual(before, m.MessageReactions) {
		t.Fatalf("the library's values were changed: %+v", m.MessageReactions)
	}
	for _, o := range outs {
		if _, err := json.Marshal(o.Payload); err != nil {
			t.Fatalf("%s can't be written: %v", o.Type, err)
		}
	}
	// X Chat sends reactions as their own events; nothing inside a message is read.
	x := xConvTMsg(true, "7950", "100:200", "200", "hi")
	x.MessageReactions = m.MessageReactions
	if outs := xConvEvent(xConvTCtx(true), x); len(outs) != 1 {
		t.Fatalf("x chat: %d events", len(outs))
	}
}
