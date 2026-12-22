package main

import (
	"encoding/json"
	"strings"

	"go.mau.fi/whatsmeow/proto/waE2E"
)

// Businesses on WhatsApp send messages with buttons, menus and templates
// (bookings, deliveries, codes). There is nothing to tap on this side, so each
// one becomes plain text: its title, body and footer, then the options it
// offers on one line ("Yes · No", "Website https://…"), which the user can
// answer by typing. The replies the user taps on the phone read as what they chose.

// maxOptions keeps a long menu to one readable line.
const maxOptions = 12

func businessText(m *waE2E.Message) string {
	switch {
	case m.GetInteractiveMessage() != nil:
		return interactiveText(m.GetInteractiveMessage())
	case m.GetTemplateMessage() != nil:
		return templateText(m.GetTemplateMessage())
	case m.GetButtonsMessage() != nil:
		b := m.GetButtonsMessage()
		var opts []string
		for _, btn := range b.GetButtons() {
			label := btn.GetButtonText().GetDisplayText()
			if label == "" {
				label = flowButtonLabel(btn.GetNativeFlowInfo().GetParamsJSON())
			}
			opts = append(opts, label)
		}
		return lines(b.GetText(), b.GetContentText(), b.GetFooterText(), options(opts))
	case m.GetListMessage() != nil:
		l := m.GetListMessage()
		var opts []string
		for _, s := range l.GetSections() {
			for _, r := range s.GetRows() {
				opts = append(opts, r.GetTitle())
			}
		}
		return lines(l.GetTitle(), l.GetDescription(), l.GetFooterText(), options(opts))
	case m.GetButtonsResponseMessage() != nil:
		return m.GetButtonsResponseMessage().GetSelectedDisplayText()
	case m.GetTemplateButtonReplyMessage() != nil:
		return m.GetTemplateButtonReplyMessage().GetSelectedDisplayText()
	case m.GetListResponseMessage() != nil:
		r := m.GetListResponseMessage()
		return first(r.GetTitle(), r.GetDescription())
	case m.GetInteractiveResponseMessage() != nil:
		return m.GetInteractiveResponseMessage().GetBody().GetText()
	}
	return ""
}

// businessContext is what a business message (or the user's tap on one) replies to,
// so a tapped "Yes" shows as the answer to its question.
func businessContext(m *waE2E.Message) *waE2E.ContextInfo {
	switch {
	case m.GetInteractiveMessage() != nil:
		return m.GetInteractiveMessage().GetContextInfo()
	case m.GetTemplateMessage() != nil:
		return m.GetTemplateMessage().GetContextInfo()
	case m.GetButtonsMessage() != nil:
		return m.GetButtonsMessage().GetContextInfo()
	case m.GetListMessage() != nil:
		return m.GetListMessage().GetContextInfo()
	case m.GetButtonsResponseMessage() != nil:
		return m.GetButtonsResponseMessage().GetContextInfo()
	case m.GetTemplateButtonReplyMessage() != nil:
		return m.GetTemplateButtonReplyMessage().GetContextInfo()
	case m.GetListResponseMessage() != nil:
		return m.GetListResponseMessage().GetContextInfo()
	case m.GetInteractiveResponseMessage() != nil:
		return m.GetInteractiveResponseMessage().GetContextInfo()
	}
	return nil
}

func interactiveText(im *waE2E.InteractiveMessage) string {
	if cards := im.GetCarouselMessage().GetCards(); len(cards) > 0 {
		out := []string{im.GetBody().GetText()}
		for _, card := range cards {
			out = append(out, interactiveText(card))
		}
		return strings.Join(nonEmpty(out), "\n\n")
	}
	var opts []string
	for _, btn := range im.GetNativeFlowMessage().GetButtons() {
		opts = append(opts, flowButtonOptions(btn.GetButtonParamsJSON())...)
	}
	h := im.GetHeader()
	return lines(h.GetTitle(), h.GetSubtitle(), im.GetBody().GetText(), im.GetFooter().GetText(), options(opts))
}

func templateText(tm *waE2E.TemplateMessage) string {
	if im := tm.GetInteractiveMessageTemplate(); im != nil {
		return interactiveText(im)
	}
	t := tm.GetHydratedTemplate()
	if t == nil {
		t = tm.GetHydratedFourRowTemplate()
	}
	var opts []string
	for _, b := range t.GetHydratedButtons() {
		switch {
		case b.GetQuickReplyButton() != nil:
			opts = append(opts, b.GetQuickReplyButton().GetDisplayText())
		case b.GetUrlButton() != nil:
			opts = append(opts, withTarget(b.GetUrlButton().GetDisplayText(), b.GetUrlButton().GetURL()))
		case b.GetCallButton() != nil:
			opts = append(opts, withTarget(b.GetCallButton().GetDisplayText(), b.GetCallButton().GetPhoneNumber()))
		}
	}
	return lines(t.GetHydratedTitleText(), t.GetHydratedContentText(), t.GetHydratedFooterText(), options(opts))
}

// A button's parameters are JSON: {"display_text":"Visit","url":"https://…"},
// {"display_text":"Call","phone_number":"+971…"}, {"display_text":"Copy code","copy_code":"4821"},
// or a menu: {"title":"Choose","sections":[{"rows":[{"title":"Tuesday 11:00"}]}]}.
type flowParams struct {
	DisplayText string `json:"display_text"`
	Title       string `json:"title"`
	URL         string `json:"url"`
	PhoneNumber string `json:"phone_number"`
	CopyCode    string `json:"copy_code"`
	Sections    []struct {
		Rows []struct {
			Title string `json:"title"`
		} `json:"rows"`
	} `json:"sections"`
}

func flowButtonOptions(raw string) []string {
	var p flowParams
	if json.Unmarshal([]byte(raw), &p) != nil {
		return nil
	}
	var rows []string
	for _, s := range p.Sections {
		for _, r := range s.Rows {
			rows = append(rows, r.Title)
		}
	}
	if len(nonEmpty(rows)) > 0 {
		return rows
	}
	label := first(p.DisplayText, p.Title)
	return []string{withTarget(label, first(p.URL, p.PhoneNumber, p.CopyCode))}
}

func flowButtonLabel(raw string) string {
	if opts := nonEmpty(flowButtonOptions(raw)); len(opts) > 0 {
		return opts[0]
	}
	return ""
}

// "Visit website" + "https://x.ae" → "Visit website https://x.ae": what the button does, readable.
func withTarget(label, target string) string {
	label, target = strings.TrimSpace(label), strings.TrimSpace(target)
	if target == "" || strings.Contains(label, target) {
		return label
	}
	return strings.TrimSpace(label + " " + target)
}

func options(opts []string) string {
	opts = nonEmpty(opts)
	if len(opts) > maxOptions {
		opts = append(opts[:maxOptions], "…")
	}
	return strings.Join(opts, " · ")
}

func lines(parts ...string) string {
	return strings.Join(nonEmpty(parts), "\n")
}

func nonEmpty(parts []string) []string {
	out := make([]string, 0, len(parts))
	seen := map[string]bool{}
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" && !seen[p] {
			seen[p] = true
			out = append(out, p)
		}
	}
	return out
}

func first(vals ...string) string {
	for _, v := range vals {
		if v = strings.TrimSpace(v); v != "" {
			return v
		}
	}
	return ""
}
