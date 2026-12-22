package main

// media_ref build / parse / validate. Every value here is invented.

import (
	"reflect"
	"strings"
	"testing"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/crypto"
)

func TestXMediaRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		in   xMediaRef
		want string
	}{
		{"xchat full", xMediaRef{
			Kind: xMediaXChat, ConversationID: "100:200", MediaHashKey: "abcDEF_123-x.y=", KeyVersion: "1712345678901",
			KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "100", MessageID: "m-1", AttachmentID: "a-1"},
			URL:     "https://ton.x.com/i/ton/data/dm/1/2/abc.jpg", Mime: "image/jpeg", Name: "photo-5-1.jpg",
		}, `{"v":1,"t":"xchat","conv":"100:200","hash":"abcDEF_123-x.y=","kv":"1712345678901","key":{"sender":"100","msg":"m-1","att":"a-1"},"url":"https://ton.x.com/i/ton/data/dm/1/2/abc.jpg","mime":"image/jpeg","name":"photo-5-1.jpg"}`},
		{"xchat conversation key, group", xMediaRef{Kind: xMediaXChat, ConversationID: "g42", MediaHashKey: "h1"},
			`{"v":1,"t":"xchat","conv":"g42","hash":"h1"}`},
		{"xchat own attachment id", xMediaRef{Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h",
			KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "9223372036854775807", MessageID: "m", AttachmentID: "m#2"}},
			`{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"9223372036854775807","msg":"m","att":"m#2"}}`},
		{"legacy", xMediaRef{Kind: xMediaLegacy, URL: "https://ton.twitter.com/1.1/ton/data/dm/1/2/x.png?a=b&c=d", Mime: "image/png", Name: "Ünïcode name.png"},
			`{"v":1,"t":"legacy","url":"https://ton.twitter.com/1.1/ton/data/dm/1/2/x.png?a=b&c=d","mime":"image/png","name":"Ünïcode name.png"}`},
		{"bare", xMediaRef{Kind: xMediaBareURL, URL: "https://video.twimg.com/dm_video/1/vid/720x1280/a.mp4?tag=1"},
			`https://video.twimg.com/dm_video/1/vid/720x1280/a.mp4?tag=1`},
		{"bare pbs", xMediaRef{Kind: xMediaBareURL, URL: "https://pbs.twimg.com/dm_gif_preview/1/a.jpg"},
			`https://pbs.twimg.com/dm_gif_preview/1/a.jpg`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := xMediaBuildRef(tc.in)
			if err != nil {
				t.Fatalf("build: %v", err)
			}
			if got != tc.want {
				t.Fatalf("build:\n got %s\nwant %s", got, tc.want)
			}
			back, err := xMediaParseRef(got)
			if err != nil {
				t.Fatalf("parse: %v", err)
			}
			if !reflect.DeepEqual(back, tc.in) {
				t.Fatalf("round trip:\n got %+v\nwant %+v", back, tc.in)
			}
		})
	}
}

func TestXMediaParseRefuses(t *testing.T) {
	long := `{"v":1,"t":"legacy","url":"https://ton.x.com/` + strings.Repeat("a", xMediaRefMax) + `"}`
	refused := map[string]string{
		"empty":               ``,
		"too long":            long,
		"not json or url":     `ton.x.com/a`,
		"broken json":         `{"v":1,"t":"legacy","url":"https://ton.x.com/a"`,
		"array":               `[1]`,
		"unknown key":         `{"v":1,"t":"legacy","url":"https://ton.x.com/a","extra":1}`,
		"wrong case key":      `{"v":1,"t":"legacy","URL":"https://ton.x.com/a"}`,
		"wrong case key nest": `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"Att":"a"}}`,
		"unknown nested key":  `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"att":"a","x":"y"}}`,
		"key not object":      `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":"a"}`,
		"key null":            `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":null}`,
		"version 2":           `{"v":2,"t":"legacy","url":"https://ton.x.com/a"}`,
		"version missing":     `{"t":"legacy","url":"https://ton.x.com/a"}`,
		"version string":      `{"v":"1","t":"legacy","url":"https://ton.x.com/a"}`,
		"unknown type":        `{"v":1,"t":"tg","url":"https://ton.x.com/a"}`,
		"trailing data":       `{"v":1,"t":"legacy","url":"https://ton.x.com/a"} {}`,
		"trailing garbage":    `{"v":1,"t":"legacy","url":"https://ton.x.com/a"}x`,
		"duplicate, bad last": `{"v":1,"t":"legacy","url":"https://ton.x.com/a","url":"https://evil.example/a"}`,
		"duplicate, bad 1st":  `{"v":1,"t":"legacy","url":"https://evil.example/a","url":"https://ton.x.com/b"}`,
		"duplicate version":   `{"v":1,"v":1,"t":"legacy","url":"https://ton.x.com/a"}`,
		"duplicate nested":    `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","msg":"m","att":"a","att":"b"}}`,
		"duplicate key obj":   `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","msg":"m","att":"a"},"key":{"sender":"1","msg":"m","att":"b"}}`,
		"null mime":           `{"v":1,"t":"legacy","url":"https://ton.x.com/a","mime":null}`,
		"object as a value":   `{"v":1,"t":"legacy","url":"https://ton.x.com/a","name":{"a":"b"}}`,
		"list as a value":     `{"v":1,"t":"legacy","url":"https://ton.x.com/a","name":["a"]}`,
		"true as a value":     `{"v":1,"t":"legacy","url":"https://ton.x.com/a","name":true}`,
		"nested in key":       `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","msg":"m","att":{"a":"b"}}}`,
		"legacy null conv":    `{"v":1,"t":"legacy","url":"https://ton.x.com/a","conv":null}`,
		"legacy empty conv":   `{"v":1,"t":"legacy","url":"https://ton.x.com/a","conv":""}`,
		"legacy empty hash":   `{"v":1,"t":"legacy","url":"https://ton.x.com/a","hash":""}`,
		"legacy empty kv":     `{"v":1,"t":"legacy","url":"https://ton.x.com/a","kv":""}`,
		"legacy empty key":    `{"v":1,"t":"legacy","url":"https://ton.x.com/a","key":{}}`,
		"conv legacy form":    `{"v":1,"t":"xchat","conv":"1-2","hash":"h"}`,
		"conv path":           `{"v":1,"t":"xchat","conv":"1:2/../x","hash":"h"}`,
		"conv missing":        `{"v":1,"t":"xchat","hash":"h"}`,
		"hash slash":          `{"v":1,"t":"xchat","conv":"1:2","hash":"a/b"}`,
		"hash dotdot":         `{"v":1,"t":"xchat","conv":"1:2","hash":"a..b"}`,
		"hash leading dot":    `{"v":1,"t":"xchat","conv":"1:2","hash":".a"}`,
		"hash missing":        `{"v":1,"t":"xchat","conv":"1:2"}`,
		"hash query":          `{"v":1,"t":"xchat","conv":"1:2","hash":"a?b"}`,
		"kv bad":              `{"v":1,"t":"xchat","conv":"1:2","hash":"h","kv":"1/2"}`,
		"key empty att":       `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","msg":"m"}}`,
		"key bad sender":      `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"me","msg":"m","att":"a"}}`,
		"key no sender":       `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"msg":"m","att":"a"}}`,
		"key sender too big":  `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"9223372036854775808","msg":"m","att":"a"}}`,
		"key no msg":          `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","att":"a"}}`,
		"key only att":        `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"att":"a"}}`,
		"key space":           `{"v":1,"t":"xchat","conv":"1:2","hash":"h","key":{"sender":"1","msg":"m","att":"a b"}}`,
		"xchat bad url":       `{"v":1,"t":"xchat","conv":"1:2","hash":"h","url":"https://evil.example/a"}`,
		"legacy no url":       `{"v":1,"t":"legacy"}`,
		"legacy http":         `{"v":1,"t":"legacy","url":"http://ton.x.com/a"}`,
		"legacy other host":   `{"v":1,"t":"legacy","url":"https://example.com/a"}`,
		"legacy with key":     `{"v":1,"t":"legacy","url":"https://ton.x.com/a","key":{"att":"a"}}`,
		"legacy with hash":    `{"v":1,"t":"legacy","url":"https://ton.x.com/a","hash":"h"}`,
		"legacy with conv":    `{"v":1,"t":"legacy","url":"https://ton.x.com/a","conv":"1:2"}`,
		"bad mime":            `{"v":1,"t":"legacy","url":"https://ton.x.com/a","mime":"image/jpeg; x=y"}`,
		"upper mime":          `{"v":1,"t":"legacy","url":"https://ton.x.com/a","mime":"Image/JPEG"}`,
		"control in name":     `{"v":1,"t":"legacy","url":"https://ton.x.com/a","name":"a\nb"}`,
		"line sep in name":    "{\"v\":1,\"t\":\"legacy\",\"url\":\"https://ton.x.com/a\",\"name\":\"a b\"}",
		"name too long":       `{"v":1,"t":"legacy","url":"https://ton.x.com/a","name":"` + strings.Repeat("n", xMediaNameMax+1) + `"}`,
		"invalid utf8":        "{\"v\":1,\"t\":\"legacy\",\"url\":\"https://ton.x.com/a\",\"name\":\"\xff\"}",
		"bare http":           `http://ton.x.com/a`,
		"bare other host":     `https://example.com/a.jpg`,
		"bare lookalike":      `https://ton.x.com.evil.example/a`,
		"bare lookalike 2":    `https://evilton.x.com/a`,
		"bare suffix host":    `https://x.com/a`,
		"bare trailing dot":   `https://ton.x.com./a`,
		"bare port":           `https://ton.x.com:443/a`,
		"bare userinfo":       `https://user@ton.x.com/a`,
		"bare userinfo host":  `https://ton.x.com@evil.example/a`,
		"bare fragment":       `https://ton.x.com/a#b`,
		"bare backslash":      `https://ton.x.com\@evil.example/a`,
		"bare no path":        `https://ton.x.com`,
		"bare root path":      `https://ton.x.com/`,
		"bare space":          `https://ton.x.com/a b`,
		"bare non ascii":      `https://ton.x.com/ä`,
		"bare upper scheme":   `HTTPS://ton.x.com/a`,
		"bare ip":             `https://127.0.0.1/a`,
		"bare idn lookalike":  `https://tоn.x.com/a`,
		"bare double slash":   `https:///ton.x.com/a`,
	}
	for name, ref := range refused {
		t.Run(name, func(t *testing.T) {
			// A key given twice is refused whichever copy looks right (encoding/json would keep the last).
			r, err := xMediaParseRef(ref)
			if err == nil {
				t.Fatalf("accepted %+v", r)
			}
			if ref != "" && strings.Contains(err.Error(), ref) {
				t.Fatalf("error quotes the ref")
			}
			for _, bit := range []string{"evil", "ton.x.com", "1:2", "a..b", "user@"} {
				if strings.Contains(ref, bit) && strings.Contains(err.Error(), bit) {
					t.Fatalf("error %q echoes %q from the input", err, bit)
				}
			}
		})
	}
}

func TestXMediaBuildRefuses(t *testing.T) {
	bad := map[string]xMediaRef{
		"no kind":              {URL: "https://ton.x.com/a"},
		"xchat no conv":        {Kind: xMediaXChat, MediaHashKey: "h"},
		"xchat legacy conv":    {Kind: xMediaXChat, ConversationID: "1-2", MediaHashKey: "h"},
		"xchat no hash":        {Kind: xMediaXChat, ConversationID: "1:2"},
		"xchat bad hash":       {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "../x"},
		"xchat bad kv":         {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyVersion: "a b"},
		"xchat empty att":      {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "1", MessageID: "m"}},
		"xchat key no sender":  {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyInfo: &crypto.AttachmentKeyInfo{MessageID: "m", AttachmentID: "a"}},
		"xchat key big sender": {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "9223372036854775808", MessageID: "m", AttachmentID: "a"}},
		"xchat key no msg":     {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "1", AttachmentID: "a"}},
		"xchat bad url":        {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", URL: "https://example.com/a"},
		"legacy no url":        {Kind: xMediaLegacy},
		"legacy http":          {Kind: xMediaLegacy, URL: "http://ton.x.com/a"},
		"legacy with hash":     {Kind: xMediaLegacy, URL: "https://ton.x.com/a", MediaHashKey: "h"},
		"legacy with key":      {Kind: xMediaLegacy, URL: "https://ton.x.com/a", KeyInfo: &crypto.AttachmentKeyInfo{AttachmentID: "a"}},
		"legacy with kv":       {Kind: xMediaLegacy, URL: "https://ton.x.com/a", KeyVersion: "1"},
		"bare with mime":       {Kind: xMediaBareURL, URL: "https://ton.x.com/a", Mime: "image/jpeg"},
		"bare with name":       {Kind: xMediaBareURL, URL: "https://ton.x.com/a", Name: "a.jpg"},
		"bare other host":      {Kind: xMediaBareURL, URL: "https://example.com/a"},
		"bad mime":             {Kind: xMediaLegacy, URL: "https://ton.x.com/a", Mime: "jpeg"},
		"control name":         {Kind: xMediaLegacy, URL: "https://ton.x.com/a", Name: "a\x00b"},
		"url too long":         {Kind: xMediaLegacy, URL: "https://ton.x.com/" + strings.Repeat("a", xMediaURLMax)},
		"key msg too long":     {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: "h", KeyInfo: &crypto.AttachmentKeyInfo{SenderID: "1", MessageID: strings.Repeat("m", xMediaKeyMax+1), AttachmentID: "a"}},
		"hash too long":        {Kind: xMediaXChat, ConversationID: "1:2", MediaHashKey: strings.Repeat("h", 513)},
		"unknown kind value":   {Kind: xMediaKind(9), URL: "https://ton.x.com/a"},
	}
	for name, r := range bad {
		t.Run(name, func(t *testing.T) {
			if got, err := xMediaBuildRef(r); err == nil {
				t.Fatalf("built %s", got)
			}
		})
	}
}

func TestXMediaNormalizeURL(t *testing.T) {
	cases := map[string]string{
		"//pbs.twimg.com/media/a.jpg":         "https://pbs.twimg.com/media/a.jpg",
		"http://pbs.twimg.com/media/a.jpg":    "https://pbs.twimg.com/media/a.jpg",
		"HTTP://ton.twitter.com/a":            "https://ton.twitter.com/a",
		"HTTPS://ton.twitter.com/a":           "https://ton.twitter.com/a",
		"  https://video.twimg.com/a.mp4  ":   "https://video.twimg.com/a.mp4",
		"https://PBS.twimg.com/a.jpg":         "https://PBS.twimg.com/a.jpg",
		"https://example.com/a.jpg":           "",
		"ftp://pbs.twimg.com/a":               "",
		"pbs.twimg.com/a.jpg":                 "",
		"":                                    "",
		"https://t.co/abc":                    "",
		"https://pbs.twimg.com.example.com/a": "",
	}
	for in, want := range cases {
		if got := xMediaNormalizeURL(in); got != want {
			t.Errorf("xMediaNormalizeURL(%q) = %q, want %q", in, got, want)
		}
	}
	if got := xMediaPickURL("", "https://example.com/a", "//pbs.twimg.com/b.jpg", "https://ton.x.com/c"); got != "https://pbs.twimg.com/b.jpg" {
		t.Errorf("xMediaPickURL = %q", got)
	}
	if got := xMediaPickURL("https://example.com/a"); got != "" {
		t.Errorf("xMediaPickURL kept a foreign host: %q", got)
	}
}

func TestXMediaCleanName(t *testing.T) {
	if got := xMediaCleanName(" report\x00\n.pdf "); got != "report.pdf" {
		t.Errorf("control characters: %q", got)
	}
	if got := xMediaCleanName("a b c\u0085d"); got != "abcd" {
		t.Errorf("separators: %q", got)
	}
	if got := xMediaCleanName("bad\xffname"); got != "badname" {
		t.Errorf("invalid utf8: %q", got)
	}
	long := strings.Repeat("é", 200) // 400 bytes
	got := xMediaCleanName(long)
	if len(got) > xMediaNameMax || !strings.HasPrefix(long, got) || len(got) != 254 {
		t.Errorf("cut: %d bytes", len(got))
	}
	if xMediaCleanName("") != "" {
		t.Errorf("empty stays empty")
	}
	// What it returns always builds.
	if _, err := xMediaBuildRef(xMediaRef{Kind: xMediaLegacy, URL: "https://ton.x.com/a", Name: xMediaCleanName(long + "\x07")}); err != nil {
		t.Errorf("clean name refused: %v", err)
	}
}
