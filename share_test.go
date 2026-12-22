package main

import (
	"testing"

	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

func TestShareKind(t *testing.T) {
	cases := map[string]string{
		"https://www.instagram.com/reel/DPx1aBcD/?igsh=abc": "reel",
		"https://www.instagram.com/reels/DPx1aBcD/":         "reel",
		"https://www.instagram.com/p/C9zZ1/":                "post",
		"https://www.instagram.com/stories/someone/3456/":   "story",
		"https://www.facebook.com/reel/123456":              "reel",
		"https://fb.watch/abc123/":                          "reel",
		"https://www.airbnb.com/rooms/1":                    "link",
		"":                                                  "link",
	}
	for in, want := range cases {
		if got := shareKind(in); got != want {
			t.Errorf("shareKind(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestCleanLinkDropsFacebookRedirect(t *testing.T) {
	got := cleanLink("https://l.facebook.com/l.php?u=https%3A%2F%2Fexample.com%2Fa&h=AT0")
	if got != "https://example.com/a" {
		t.Fatalf("got %q", got)
	}
	if cleanLink("https://www.instagram.com/reel/x/") != "https://www.instagram.com/reel/x/" {
		t.Fatal("a plain link changed")
	}
}

func TestInstagramReelShare(t *testing.T) {
	a, ok := igShare(&slidetypes.MessageContentXMA{XMA: &slidetypes.XMAContent{
		TargetURL: "https://www.instagram.com/reel/DPx1aBcD/", TargetID: "3712345678901234567", HeaderTitleText: "natgeo",
		CaptionBodyText: "A whale breaching", PreviewImage: &slidetypes.XMAPreviewImage{URL: "https://cdn.example/p.jpg", Width: 720, Height: 1280},
	}})
	if !ok || a.Kind != "share" || a.Share.Kind != "reel" || a.Share.Author != "natgeo" || a.Share.Caption != "A whale breaching" {
		t.Fatalf("got %+v %+v", a, a.Share)
	}
	if a.Share.MediaID != "3712345678901234567" {
		t.Fatalf("post id not kept: %q", a.Share.MediaID)
	}
	if a.MediaRef != "url:https://cdn.example/p.jpg" || a.Width != 720 || a.Height != 1280 {
		t.Fatalf("preview picture not kept: %+v", a)
	}
	if _, ok := igShare(&slidetypes.MessageContentXMA{XMA: &slidetypes.XMAContent{}}); ok {
		t.Fatal("an empty share should be nothing")
	}
}

func TestMessengerShareKeepsItsVideo(t *testing.T) {
	x := &table.WrappedXMA{LSInsertXmaAttachment: &table.LSInsertXmaAttachment{
		PlayableUrl: "https://video.example/v.mp4", PlayableUrlMimeType: "video/mp4", PreviewUrl: "https://cdn.example/p.jpg",
		TitleText: "Funny clip", HeaderTitle: "Someone", PreviewWidth: 1080, PreviewHeight: 1920,
	}, CTA: &table.LSInsertAttachmentCta{ActionUrl: "https://l.facebook.com/l.php?u=https%3A%2F%2Fwww.facebook.com%2Freel%2F99"}}
	a := messengerShare(x)
	if a.MediaRef != "url:https://video.example/v.mp4" || a.Mime != "video/mp4" {
		t.Fatalf("video not used: %+v", a)
	}
	if a.Share.URL != "https://www.facebook.com/reel/99" || a.Share.Kind != "reel" || a.Share.Title != "Funny clip" {
		t.Fatalf("got %+v", a.Share)
	}
}

func TestMediaIDFromCode(t *testing.T) {
	for code, want := range map[string]string{
		"B": "1", "BA": "64", "_": "63", "BAAAAAAAAAA": "1152921504606846976",
		// A private post's code: the id is its first 11 characters.
		"BAAAAAAAAAAxyzPrivateSuffix": "1152921504606846976",
		"": "", "A": "", "bad!": "",
	} {
		if got := mediaIDFromCode(code); got != want {
			t.Errorf("%q: got %q, want %q", code, got, want)
		}
	}
	if numericID("12a") != "" || numericID("42") != "42" {
		t.Fatal("numericID")
	}
}
