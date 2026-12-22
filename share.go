package main

import (
	"context"
	"errors"
	"math/big"
	"net/url"
	"strings"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/instameow/slidetypes"
	"go.mau.fi/mautrix-meta/pkg/messagix/responses"
	"go.mau.fi/mautrix-meta/pkg/messagix/table"
)

// A post, reel, story or link someone sent in Instagram or Messenger ("XMA"). It comes as a
// preview picture (Messenger often sends the video itself) plus where it leads and what it
// says. The fields follow mautrix-meta's conversion (igconv/xma.go, msgconv/from-meta.go).
// An Instagram reel's video is asked for only when it's played (igPostVideo).
type Share struct {
	URL     string `json:"url,omitempty"`
	Title   string `json:"title,omitempty"`
	Author  string `json:"author,omitempty"`
	Caption string `json:"caption,omitempty"`
	Kind    string `json:"kind,omitempty"` // reel, post, story, link
	// Instagram's id for the shared post or reel (XMA target_id), when it gave one.
	MediaID string `json:"media_id,omitempty"`
}

// shareKind reads what a share is from where it leads.
func shareKind(link string) string {
	u, err := url.Parse(link)
	if err != nil || u.Host == "" {
		return "link"
	}
	host, path := strings.ToLower(u.Host), strings.ToLower(u.Path)
	if !strings.Contains(host, "instagram.com") && !strings.Contains(host, "facebook.com") && !strings.Contains(host, "fb.watch") {
		return "link"
	}
	switch {
	case strings.Contains(path, "/reel/"), strings.Contains(path, "/reels/"), strings.HasPrefix(host, "fb.watch"):
		return "reel"
	case strings.Contains(path, "/stories/"):
		return "story"
	case strings.Contains(path, "/p/"), strings.Contains(path, "/posts/"):
		return "post"
	}
	return "link"
}

// cleanLink drops Facebook's redirect wrapper (l.facebook.com/l.php?u=…) to the real address.
func cleanLink(addr string) string {
	u, err := url.Parse(addr)
	if err == nil && u.Path == "/l.php" {
		if real := u.Query().Get("u"); real != "" {
			return real
		}
	}
	return addr
}

// withMedia points a share at its picture or video, fetched like any other media.
func withMedia(a Attachment, mediaURL, mime string, width, height, duration int) Attachment {
	if mediaURL == "" {
		return a
	}
	a.URL, a.MediaRef, a.Mime = mediaURL, "url:"+mediaURL, mime
	a.Width, a.Height, a.Duration = width, height, duration
	return a
}

// igShare: an Instagram share. ok is false when it carries nothing to show.
func igShare(content *slidetypes.MessageContentXMA) (Attachment, bool) {
	x := content.XMA
	if x == nil {
		return Attachment{}, false
	}
	link := cleanLink(x.TargetURL)
	header, _ := x.XMAHeaderTitle.(string)
	a := Attachment{Kind: "share", Share: &Share{
		URL: link, Title: first(x.TitleText, x.XMATitle), Author: first(x.HeaderTitleText, header),
		Caption: first(x.CaptionBodyText, x.SubtitleText), Kind: shareKind(link), MediaID: numericID(x.TargetID),
	}}
	img := x.PreviewImage
	if img == nil || img.URL == "" {
		img = x.XMAPreviewImage
	}
	if img != nil {
		a = withMedia(a, img.URL, "", img.Width, img.Height, 0)
	}
	if link == "" && a.Share.Title == "" && a.MediaRef == "" {
		return Attachment{}, false
	}
	return a, true
}

// messengerShare: a Messenger share, with its video when Messenger sends one.
func messengerShare(x *table.WrappedXMA) Attachment {
	link := ""
	if x.CTA != nil {
		link = cleanLink(x.CTA.ActionUrl)
	}
	if link == "" {
		link = cleanLink(x.ActionUrl)
	}
	a := Attachment{Kind: "share", Share: &Share{
		URL: link, Title: x.TitleText, Author: x.HeaderTitle,
		Caption: first(x.CaptionBodyText, x.SubtitleText), Kind: shareKind(link),
	}}
	if x.PlayableUrl != "" {
		return withMedia(a, x.PlayableUrl, x.PlayableUrlMimeType, int(x.PreviewWidth), int(x.PreviewHeight), 0)
	}
	return withMedia(a, x.PreviewUrl, x.PreviewUrlMimeType, int(x.PreviewWidth), int(x.PreviewHeight), 0)
}

func numericID(s string) string {
	if s == "" || strings.Trim(s, "0123456789") != "" {
		return ""
	}
	return s
}

// shortcodeAlphabet: a post's code ("instagram.com/reel/<code>/") is its id written in base 64.
const shortcodeAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// mediaIDFromCode reads a post's id from its code. A private post's code carries more after the
// first 11 characters, which are the id.
func mediaIDFromCode(code string) string {
	if len(code) > 11 {
		code = code[:11]
	}
	n := new(big.Int)
	for _, ch := range code {
		i := strings.IndexRune(shortcodeAlphabet, ch)
		if i < 0 {
			return ""
		}
		n.Lsh(n, 6).Or(n, big.NewInt(int64(i)))
	}
	if n.Sign() == 0 {
		return ""
	}
	return n.String()
}

// igPostVideo: a shared post or reel's video, as mautrix-meta refetches one
// (igconnector/directmedia.go: FetchMedia by the media's id, then the largest video version).
// The ref is "igpost:<id>:<code>" (api/app.ts); either part can be empty.
func igPostVideo(ctx context.Context, client *instameow.Client, ref string) (*MediaBlob, error) {
	id, code, _ := strings.Cut(strings.TrimPrefix(ref, "igpost:"), ":")
	if numericID(id) == "" {
		id = mediaIDFromCode(code)
	}
	if id == "" {
		return nil, errors.New("no post id")
	}
	resp, err := client.FetchMedia(ctx, id, code)
	if err != nil {
		return nil, err
	}
	if resp == nil || len(resp.Items) == 0 || resp.Items[0] == nil {
		return nil, errors.New("post not found")
	}
	// A carousel's first video.
	items := append([]*responses.Items{resp.Items[0]}, resp.Items[0].CarouselMedia...)
	for _, it := range items {
		if it == nil {
			continue
		}
		best, res := "", 0
		for _, v := range it.VideoVersions {
			if v.Width*v.Height > res || best == "" {
				best, res = v.URL, v.Width*v.Height
			}
		}
		if best != "" {
			return fetchURL(ctx, best)
		}
	}
	return nil, errors.New("the post has no video")
}
