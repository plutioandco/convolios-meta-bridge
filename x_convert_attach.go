package main

// X attachments -> ours (CONTRACT.md §3 attachments, media_ref in x_media.go). The choice of
// what an attachment is follows connector/msgconv.go twitterAttachmentToMatrix; mime types,
// names and "no mp4, no video" follow the old paid route (server sync/x.ts:240-260), so a moved
// account's media looks the same.
//
// Legacy messages carry one attachment (MessageData.Attachment); X Chat messages carry a list
// (MessageData.Attachments, the first also in Attachment). Every one becomes its own Attachment.

import (
	"math"
	"mime"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"strings"

	"go.mau.fi/mautrix-twitter/pkg/twittermeow/data/types"
)

// xConvMediaKind is what a media attachment is, before it becomes one of our kinds.
type xConvMediaKind int

const (
	xConvPhoto xConvMediaKind = iota + 1
	xConvGif
	xConvVideo
	xConvVoice
	xConvFile
)

const xConvLinkMax = 2048

// xConvAttachments turns a message's attachments into ours. The spans are the media links X put
// in the text for the attachments we kept (the text drops them, the attachment shows itself);
// a kept legacy attachment with no indices adds a span at -1 so the text drops a trailing t.co
// link instead (x.ts dmText). Library values are read, never changed.
func xConvAttachments(c xConvCtx, m *types.Message, id, thread string) ([]Attachment, []xConvSpan) {
	md := &m.MessageData
	list := md.Attachments
	if len(list) == 0 && md.Attachment != nil {
		list = []*types.Attachment{md.Attachment}
	}
	var out []Attachment
	var spans []xConvSpan
	n := 0
	for _, a := range list {
		if a == nil {
			continue
		}
		if info, kind := xConvPickMedia(a, md.Entities); info != nil {
			n++
			att, ok := xConvMediaAttachment(c, m, info, kind, a, id, thread, n)
			if !ok {
				continue
			}
			out = append(out, att)
			if len(info.Indices) >= 2 {
				spans = append(spans, xConvSpan{start: info.Indices[0], end: info.Indices[1]})
			} else if !c.Encrypted {
				spans = append(spans, xConvSpan{start: -1, end: -1})
			}
			continue
		}
		if a.Card != nil {
			if att, ok := xConvCard(c, m, a, thread, md.Entities); ok {
				out = append(out, att)
			}
			continue
		}
		if a.Tweet != nil {
			if att, ok := xConvTweet(a.Tweet); ok {
				out = append(out, att)
			}
		}
		// Anything else (payments, money, bot messages: XChatKind) has nothing to show.
	}
	return out, spans
}

// xConvPickMedia: which media an attachment holds, like msgconv.go:541-618 and applyMediaInfo.
// The message's first entity media stands in only when the attachment is nothing else (the
// reference also lets it turn a card into a photo; a card is a card).
func xConvPickMedia(a *types.Attachment, ent *types.Entities) (*types.AttachmentInfo, xConvMediaKind) {
	switch {
	case a.Photo != nil:
		return a.Photo, xConvPhoto
	case a.AnimatedGif != nil:
		return a.AnimatedGif, xConvGif
	case a.Video != nil:
		if a.Video.AudioOnly {
			return a.Video, xConvVoice
		}
		return a.Video, xConvVideo
	case a.File != nil:
		return a.File, xConvFile
	}
	info := a.Media
	if info == nil && a.Card == nil && a.Tweet == nil && ent != nil && len(ent.Media) > 0 {
		info = &ent.Media[0]
	}
	if info == nil {
		return nil, 0
	}
	switch strings.ToLower(info.Type) {
	case "photo":
		return info, xConvPhoto
	case "animated_gif", "gif":
		return info, xConvGif
	case "audio":
		return info, xConvVoice
	case "video":
	default:
		if len(info.VideoInfo.Variants) == 0 && info.VideoInfo.DurationMillis <= 0 {
			return info, xConvPhoto
		}
	}
	if info.AudioOnly {
		return info, xConvVoice
	}
	return info, xConvVideo
}

// xConvMediaAttachment builds one media attachment and its media_ref. An X Chat attachment
// (it has a media hash key) is fetched with DownloadXChatMedia; a legacy one from its URL on
// X's media hosts. ok=false: nothing we could fetch, or a video/gif with no mp4 (x.ts:244).
func xConvMediaAttachment(c xConvCtx, m *types.Message, info *types.AttachmentInfo, kind xConvMediaKind,
	a *types.Attachment, id, thread string, n int) (Attachment, bool) {
	out := Attachment{}
	if info.FilesizeBytes > 0 {
		out.Size = info.FilesizeBytes
	}
	if info.OriginalInfo.Width > 0 && info.OriginalInfo.Height > 0 {
		out.Width, out.Height = info.OriginalInfo.Width, info.OriginalInfo.Height
	}
	if ms := info.VideoInfo.DurationMillis; ms > 0 && kind != xConvPhoto && kind != xConvFile {
		out.Duration = int(math.Round(float64(ms) / 1000))
	}
	hash := info.MediaHashKey
	stem := strconv.Itoa(n)
	if xDigitsRe.MatchString(id) {
		stem = id + "-" + stem
	}
	var link string // legacy fetch URL, or X Chat's unencrypted fallback
	switch kind {
	case xConvPhoto:
		out.Kind = "image"
		link = xMediaPickURL(info.MediaURLHTTPS, info.MediaURL, info.ExpandedURL, info.URL)
		out.Mime = xConvPhotoMime(link, info.Filename)
		ext := "jpg"
		if out.Mime == "image/png" {
			ext = "png"
		}
		out.Name = "photo-" + stem + "." + ext
	case xConvGif, xConvVideo, xConvVoice:
		link = xConvBestMP4(info.VideoInfo.Variants)
		if link == "" && hash == "" {
			return Attachment{}, false
		}
		switch kind {
		case xConvGif:
			out.Kind, out.Mime, out.Name = "gif", "video/mp4", "gif-"+stem+".mp4"
			if link == "" {
				// X Chat's own gif: msgconv.go:563 guesses image/gif.
				out.Mime, out.Name = "image/gif", "gif-"+stem+".gif"
			}
		case xConvVideo:
			out.Kind, out.Mime, out.Name = "video", "video/mp4", "video-"+stem+".mp4"
		default:
			out.Kind, out.Mime, out.Name = "voice", "audio/mp4", "voice-"+stem+".m4a"
		}
	case xConvFile:
		out.Kind = "document"
		link = xMediaPickURL(info.MediaURLHTTPS, info.MediaURL, info.ExpandedURL, info.URL)
		out.Name = xMediaCleanName(info.Filename)
		if out.Name == "" {
			out.Name = "file-" + stem
		}
		out.Mime = xConvFileMime(out.Name)
	default:
		return Attachment{}, false
	}

	r := xMediaRef{Kind: xMediaLegacy, URL: link, Mime: out.Mime, Name: out.Name}
	if hash != "" {
		r = xMediaRef{
			Kind:           xMediaXChat,
			URL:            link,
			ConversationID: xConvMediaConv(m, thread),
			MediaHashKey:   hash,
			KeyVersion:     xConvKeyVersion(m),
			KeyInfo:        a.XChatKeyInfo,
			Mime:           out.Mime,
			Name:           out.Name,
		}
	} else if link == "" {
		return Attachment{}, false
	}
	ref, err := xMediaBuildRef(r)
	if err != nil {
		return Attachment{}, false
	}
	out.MediaRef = ref
	return out, true
}

// xConvMediaConv: the X Chat conversation id DownloadXChatMedia wants ("a:b" / "g123"): the
// message's own when it is in that form, else made from the legacy thread id.
func xConvMediaConv(m *types.Message, thread string) string {
	if xMediaConvRe.MatchString(m.ConversationID) {
		return m.ConversationID
	}
	return xchatConvID(thread)
}

// xConvKeyVersion: the conversation key version the message was sealed with (msgconv.go:914
// passes msg.ConversationKeyVersion); "" = the latest.
func xConvKeyVersion(m *types.Message) string {
	kv := m.MessageData.ConversationKeyVersion
	if kv == "" {
		kv = m.ConversationKeyVersion
	}
	if !xMediaKVRe.MatchString(kv) {
		return ""
	}
	return kv
}

// xConvBestMP4: the highest-bitrate video/mp4 variant on X's media hosts (x.ts bestMp4), its URL
// normalised; "" if none. HLS playlists are never picked: they aren't a file. A variant off X's
// hosts is skipped before the bitrate compare, so it can't hide a good one.
func xConvBestMP4(vs []types.Variant) string {
	best, rate := "", -1
	for _, v := range vs {
		if !strings.EqualFold(strings.TrimSpace(v.ContentType), "video/mp4") {
			continue
		}
		u := xMediaNormalizeURL(v.URL)
		if u != "" && v.Bitrate > rate {
			best, rate = u, v.Bitrate
		}
	}
	return best
}

var xConvPNG = regexp.MustCompile(`(?i)\.png(\?|$)`)

// xConvPhotoMime: png when the URL or file name says so (x.ts photoMime), else jpeg.
func xConvPhotoMime(link, filename string) string {
	if xConvPNG.MatchString(link) || xConvPNG.MatchString(filename) {
		return "image/png"
	}
	return "image/jpeg"
}

// xConvFileTypes: the common ones, fixed, so a file's type doesn't depend on the machine's
// mime tables; anything else asks the standard library (as msgconv.go:613 does).
var xConvFileTypes = map[string]string{
	".pdf":  "application/pdf",
	".txt":  "text/plain",
	".csv":  "text/csv",
	".json": "application/json",
	".zip":  "application/zip",
	".rtf":  "application/rtf",
	".doc":  "application/msword",
	".docx": "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
	".xls":  "application/vnd.ms-excel",
	".xlsx": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
	".ppt":  "application/vnd.ms-powerpoint",
	".pptx": "application/vnd.openxmlformats-officedocument.presentationml.presentation",
	".svg":  "image/svg+xml",
	".png":  "image/png",
	".jpg":  "image/jpeg",
	".jpeg": "image/jpeg",
	".gif":  "image/gif",
	".webp": "image/webp",
	".heic": "image/heic",
	".mp4":  "video/mp4",
	".mov":  "video/quicktime",
	".mp3":  "audio/mpeg",
	".m4a":  "audio/mp4",
}

func xConvFileMime(name string) string {
	ext := strings.ToLower(path.Ext(name))
	if t, ok := xConvFileTypes[ext]; ok {
		return t
	}
	if ext != "" {
		if t, _, err := mime.ParseMediaType(mime.TypeByExtension(ext)); err == nil && len(t) <= xMediaMimeMax && xMediaMimeRe.MatchString(t) {
			return t
		}
	}
	return "application/octet-stream"
}

// xConvCard: a link preview -> a share attachment (msgconv.go attachmentCardToMatrix). The link
// is the card's t.co address written out from the message's URL entities. X Chat's banner
// picture comes sealed (URLBannerMediaHashKey) and becomes the share's media.
func xConvCard(c xConvCtx, m *types.Message, a *types.Attachment, thread string, ent *types.Entities) (Attachment, bool) {
	b := a.Card.BindingValues
	link := strings.TrimSpace(b.CardURL.StringValue)
	if ent != nil && link != "" {
		for _, u := range ent.URLs {
			if u.URL == link && u.ExpandedURL != "" {
				link = strings.TrimSpace(u.ExpandedURL)
				break
			}
		}
	}
	if !xConvLinkOK(link) {
		link = ""
	}
	share := &Share{
		URL:     link,
		Title:   xConvUnescape(strings.TrimSpace(b.Title.StringValue)),
		Caption: xConvUnescape(strings.TrimSpace(b.Description.StringValue)),
		Kind:    shareKind(link),
	}
	if share.URL == "" && share.Title == "" {
		return Attachment{}, false
	}
	out := Attachment{Kind: "share", Share: share}
	if a.URLBannerMediaHashKey != "" {
		ref, err := xMediaBuildRef(xMediaRef{
			Kind:           xMediaXChat,
			ConversationID: xConvMediaConv(m, thread),
			MediaHashKey:   a.URLBannerMediaHashKey,
			KeyVersion:     xConvKeyVersion(m),
			KeyInfo:        a.XChatKeyInfo,
			Mime:           "image/jpeg",
		})
		if err == nil {
			out.Mime, out.MediaRef = "image/jpeg", ref
		}
	}
	return out, true
}

// xConvTweet: a shared post -> a share attachment, kind "post" (msgconv.go attachmentTweetToMatrix).
// The post's first photo is its picture. X Chat gives only the link (the reference fetches the
// rest with GetTweetPreview, which is network: not done here, the share keeps the link).
func xConvTweet(t *types.AttachmentTweet) (Attachment, bool) {
	link := strings.TrimSpace(t.ExpandedURL)
	if !xConvLinkOK(link) {
		link = ""
	}
	st := &t.Status
	share := &Share{
		URL:     link,
		Title:   "Post on X",
		Author:  strings.TrimPrefix(strings.TrimSpace(st.User.ScreenName), "@"),
		Caption: strings.TrimSpace(xConvUnescape(st.FullText)),
		Kind:    "post",
	}
	if name := strings.TrimSpace(st.User.Name); name != "" {
		share.Title = name + " on X"
	}
	if share.URL == "" && share.Caption == "" {
		return Attachment{}, false
	}
	out := Attachment{Kind: "share", Share: share}
	if len(st.Entities.Media) > 0 && st.Entities.Media[0].Type == "photo" {
		ph := &st.Entities.Media[0]
		if u := xMediaPickURL(ph.MediaURLHTTPS, ph.MediaURL); u != "" {
			mt := xConvPhotoMime(u, "")
			if ref, err := xMediaBuildRef(xMediaRef{Kind: xMediaLegacy, URL: u, Mime: mt}); err == nil {
				out.Mime, out.MediaRef = mt, ref
				if ph.OriginalInfo.Width > 0 && ph.OriginalInfo.Height > 0 {
					out.Width, out.Height = ph.OriginalInfo.Width, ph.OriginalInfo.Height
				}
			}
		}
	}
	return out, true
}

// xConvLinkOK: a link a share may carry: http(s), a host, no user info, visible characters,
// not absurdly long. It is shown, never fetched.
func xConvLinkOK(s string) bool {
	if s == "" || len(s) > xConvLinkMax || strings.ContainsFunc(s, xMediaControlRune) || strings.ContainsAny(s, " \t") {
		return false
	}
	u, err := url.Parse(s)
	if err != nil || u.Host == "" || u.User != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	return scheme == "https" || scheme == "http"
}
