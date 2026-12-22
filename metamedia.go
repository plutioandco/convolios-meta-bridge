package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"image/color"
	"image/draw"
	_ "image/gif"
	_ "image/jpeg"
	"image/png"
	"net/http"
	"strconv"
	"strings"
	"time"

	"go.mau.fi/mautrix-meta/pkg/instameow"
	"go.mau.fi/mautrix-meta/pkg/messagix"
	"go.mau.fi/mautrix-meta/pkg/messagix/dgw"
	"go.mau.fi/mautrix-meta/pkg/messagix/httpclient"
	mtypes "go.mau.fi/mautrix-meta/pkg/messagix/types"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waCommon"
	"go.mau.fi/whatsmeow/proto/waConsumerApplication"
	"go.mau.fi/whatsmeow/proto/waMediaTransport"
	"google.golang.org/protobuf/proto"
)

// Files to Instagram and Messenger, the way mautrix-meta sends them
// (msgconv/mediadl/upload.go, msgconv/to-whatsapp.go). Plain chats upload to
// Meta's web media endpoint for an attachment fbid, then send that id; neither
// takes a caption, so the server sends the text as its own message. Encrypted
// Messenger chats upload like WhatsApp and wrap the media in a consumer message.

// errUpload marks a file that never reached Meta: nothing was sent.
func errUpload(err error) error { return &notSent{reason: "upload_failed", err: err} }

// metaSendError sorts an Instagram or Messenger send error the way mautrix-meta does
// (igconnector/errors.go wrapInstagramError, connector/errors.go wrapMetaError). Only the
// ones it marks certain become refused or notSent. Timeouts, Meta's 429 and other LS or
// GraphQL errors stay raw: httpclient retries, so an earlier try may have landed, and the
// parent records them unknown and never resends.
func metaSendError(channel string, err error) error {
	var ns *notSent
	var pr *providerRefusal
	if _, wait := RetryAfter(err); wait || errors.As(err, &ns) || errors.As(err, &pr) {
		return err
	}
	switch {
	case errors.Is(err, instameow.ErrClientIsNil), errors.Is(err, messagix.ErrClientIsNil), errors.Is(err, dgw.ErrSocketNotOpen):
		return &notSent{reason: "not_connected", err: err}
	case errors.Is(err, dgw.ErrAckTimeout), errors.Is(err, dgw.ErrReceiveTimeout), errors.Is(err, dgw.ErrClosedBeforeTimeout),
		errors.Is(err, httpclient.ErrRateLimited):
		return err
	case errors.Is(err, httpclient.ErrTokenInvalidated):
		return &providerRefusal{reason: "meta_logged_out", err: err}
	case errors.Is(err, httpclient.ErrChallengeRequired), errors.Is(err, httpclient.ErrCheckpointRequired),
		errors.Is(err, httpclient.ErrConsentRequired), errors.Is(err, httpclient.ErrAccountSuspended):
		return &providerRefusal{reason: "meta_account_check", err: err}
	case errors.Is(err, mtypes.ErrContentUnavailable):
		// Meta's "content unavailable" (1357031): it refused this message, often a notice on the account.
		return &providerRefusal{reason: channel + "_refused", err: err}
	case errors.Is(err, instameow.ErrThreadNotFound):
		return &providerRefusal{reason: "instagram_thread_not_found", err: err}
	}
	return err
}

// Meta's size caps, from mautrix-meta's capabilities (connector and igconnector
// capabilities.go): photos, GIFs and stickers 8 MB, other files 25 MB, and any file
// 100 MB in an encrypted Messenger chat. Checked before upload so nothing is spent.
const (
	metaMaxImage = 8 * 1000 * 1000
	metaMaxFile  = 25 * 1000 * 1000
	metaMaxE2EE  = 100 * 1000 * 1000
)

func metaFileTooLarge(a *MediaBlob, e2ee bool) error {
	if a == nil {
		return nil
	}
	limit, reason := metaMaxFile, "too_large"
	if e2ee {
		limit = metaMaxE2EE
	} else if strings.HasPrefix(bareMime(blobMime(a)), "image/") {
		limit, reason = metaMaxImage, "photo_too_large"
	}
	if len(a.Data) <= limit {
		return nil
	}
	return &providerRefusal{reason: reason, err: fmt.Errorf("%d bytes, the most is %d", len(a.Data), limit)}
}

// metaE2EETypes are what an encrypted Messenger chat shows inline (mautrix-meta's
// metaCapsWithE2E: no webm or ogg video there). Anything else goes as a document.
var metaE2EETypes = map[string]whatsmeow.MediaType{
	"image/jpeg": whatsmeow.MediaImage, "image/png": whatsmeow.MediaImage, "image/webp": whatsmeow.MediaImage,
	"image/gif": whatsmeow.MediaVideo, // Messenger plays GIFs as videos
	"video/mp4": whatsmeow.MediaVideo, "video/quicktime": whatsmeow.MediaVideo,
	"audio/mpeg": whatsmeow.MediaAudio, "audio/mp4": whatsmeow.MediaAudio, "audio/wav": whatsmeow.MediaAudio,
}

// sentAttachment describes a file sent by fbid. Meta gives no download link for
// it until the echo; the server keeps the bytes it sent, so the ref is only a label.
func sentAttachment(a *MediaBlob, fbid int64) *Attachment {
	mime := blobMime(a)
	kind := "document"
	switch {
	case mime == "image/gif":
		kind = "gif"
	case strings.HasPrefix(mime, "image/"):
		kind = "image"
	case strings.HasPrefix(mime, "video/"):
		kind = "video"
	case strings.HasPrefix(mime, "audio/"):
		kind = "audio"
	}
	return &Attachment{Kind: kind, Mime: mime, Name: a.Name, Size: int64(len(a.Data)), MediaRef: "fbid:" + strconv.FormatInt(fbid, 10)}
}

func blobMime(a *MediaBlob) string {
	if a.Mime != "" {
		return a.Mime
	}
	return http.DetectContentType(a.Data)
}

// mercuryUpload returns the attachment fbid for a file. threadKey only sets the referer.
func mercuryUpload(ctx context.Context, h *httpclient.HTTPClient, threadKey int64, a *MediaBlob) (int64, error) {
	name := a.Name
	if name == "" {
		name = "file"
	}
	resp, err := h.SendMercuryUploadRequest(ctx, threadKey, &httpclient.MercuryUploadMedia{Filename: name, MimeType: blobMime(a), MediaData: a.Data})
	if err != nil {
		return 0, errUpload(err)
	}
	id := resp.Payload.RealMetadata.GetFbId()
	if id == 0 {
		return 0, errUpload(errors.New("no attachment id came back"))
	}
	return id, nil
}

// e2eeMedia uploads a file for an encrypted Messenger chat and wraps it.
func e2eeMedia(ctx context.Context, cli *whatsmeow.Client, a *MediaBlob) (waConsumerApplication.ConsumerApplication_Content_Content, error) {
	data, mime := a.Data, blobMime(a)
	w, h := 0, 0
	if strings.HasPrefix(mime, "image/") {
		if mime == "image/png" {
			data = pngNRGBA(data) // Messenger rejects some PNG colour models
		}
		if cfg, _, err := image.DecodeConfig(bytes.NewReader(data)); err == nil {
			w, h = cfg.Width, cfg.Height
		}
	}
	mt, ok := metaE2EETypes[bareMime(mime)]
	if !ok {
		mt = whatsmeow.MediaDocument
	}
	up, err := cli.Upload(ctx, data, mt)
	if err != nil {
		return nil, errUpload(err)
	}
	// Messenger's apps won't show media without thumbnail dimensions.
	tw, th := w, h
	if tw > 400 {
		th, tw = th*400/tw, 400
	}
	if th > 400 {
		tw, th = tw*400/th, 400
	}
	if tw == 0 {
		tw, th = 400, 400
	}
	tr := &waMediaTransport.WAMediaTransport{
		Integral: &waMediaTransport.WAMediaTransport_Integral{FileSHA256: up.FileSHA256, MediaKey: up.MediaKey, FileEncSHA256: up.FileEncSHA256,
			DirectPath: &up.DirectPath, MediaKeyTimestamp: proto.Int64(time.Now().Unix())},
		Ancillary: &waMediaTransport.WAMediaTransport_Ancillary{FileLength: proto.Uint64(uint64(len(data))), Mimetype: proto.String(mime),
			Thumbnail: &waMediaTransport.WAMediaTransport_Ancillary_Thumbnail{ThumbnailWidth: proto.Uint32(uint32(tw)), ThumbnailHeight: proto.Uint32(uint32(th))},
			ObjectID:  &up.ObjectID},
	}
	switch mt {
	case whatsmeow.MediaImage:
		m := &waConsumerApplication.ConsumerApplication_ImageMessage{Caption: &waCommon.MessageText{}}
		err = m.Set(&waMediaTransport.ImageTransport{Integral: &waMediaTransport.ImageTransport_Integral{Transport: tr},
			Ancillary: &waMediaTransport.ImageTransport_Ancillary{Width: proto.Uint32(uint32(w)), Height: proto.Uint32(uint32(h))}})
		return &waConsumerApplication.ConsumerApplication_Content_ImageMessage{ImageMessage: m}, err
	case whatsmeow.MediaVideo:
		m := &waConsumerApplication.ConsumerApplication_VideoMessage{Caption: &waCommon.MessageText{}}
		anc := &waMediaTransport.VideoTransport_Ancillary{Width: proto.Uint32(uint32(w)), Height: proto.Uint32(uint32(h))}
		if mime == "image/gif" {
			anc.GifPlayback = proto.Bool(true)
		}
		err = m.Set(&waMediaTransport.VideoTransport{Integral: &waMediaTransport.VideoTransport_Integral{Transport: tr}, Ancillary: anc})
		return &waConsumerApplication.ConsumerApplication_Content_VideoMessage{VideoMessage: m}, err
	case whatsmeow.MediaAudio:
		m := &waConsumerApplication.ConsumerApplication_AudioMessage{PTT: proto.Bool(false)}
		err = m.Set(&waMediaTransport.AudioTransport{Integral: &waMediaTransport.AudioTransport_Integral{Transport: tr},
			Ancillary: &waMediaTransport.AudioTransport_Ancillary{}})
		return &waConsumerApplication.ConsumerApplication_Content_AudioMessage{AudioMessage: m}, err
	default:
		name := a.Name
		if name == "" {
			name = "file"
		}
		m := &waConsumerApplication.ConsumerApplication_DocumentMessage{FileName: proto.String(name)}
		err = m.Set(&waMediaTransport.DocumentTransport{Integral: &waMediaTransport.DocumentTransport_Integral{Transport: tr},
			Ancillary: &waMediaTransport.DocumentTransport_Ancillary{}})
		return &waConsumerApplication.ConsumerApplication_Content_DocumentMessage{DocumentMessage: m}, err
	}
}

func pngNRGBA(data []byte) []byte {
	cfg, err := png.DecodeConfig(bytes.NewReader(data))
	if err != nil || cfg.ColorModel == color.NRGBAModel {
		return data
	}
	img, err := png.Decode(bytes.NewReader(data))
	if err != nil {
		return data
	}
	b := img.Bounds()
	out := image.NewNRGBA(image.Rect(0, 0, b.Dx(), b.Dy()))
	draw.Draw(out, out.Bounds(), img, b.Min, draw.Src)
	var buf bytes.Buffer
	if png.Encode(&buf, out) != nil {
		return data
	}
	return buf.Bytes()
}
