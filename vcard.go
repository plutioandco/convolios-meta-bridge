package main

import (
	"slices"
	"strings"
)

// Card: a shared contact as the person sent it: the name and every number and email on it.
type Card struct {
	Name   string   `json:"name"`
	Phones []string `json:"phones,omitempty"`
	Emails []string `json:"emails,omitempty"`
}

// parseVCard reads the contact card WhatsApp, Messenger and Telegram attach to a shared contact
// (vCard 3.0: "FN:Ava Lee", "item1.TEL;waid=971501234567:+971 50 123 4567", "EMAIL;type=INTERNET:ava@x.com").
// The display name the app sent wins over FN when both are there.
func parseVCard(display, v string) Card {
	c := Card{Name: strings.TrimSpace(display)}
	// Long lines are folded onto the next starting with a space (RFC 6350 §3.2).
	v = strings.NewReplacer("\r\n ", "", "\n ", "", "\r\n\t", "", "\n\t", "").Replace(v)
	for _, line := range strings.Split(strings.ReplaceAll(v, "\r\n", "\n"), "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		if i := strings.LastIndex(key, "."); i >= 0 && !strings.Contains(key[:i], ";") {
			key = key[i+1:] // "item1.TEL" → "TEL"
		}
		prop, params, _ := strings.Cut(key, ";")
		switch strings.ToUpper(prop) {
		case "FN":
			if c.Name == "" {
				c.Name = value
			}
		case "TEL":
			if value == "" {
				// WhatsApp may leave the number only in its waid parameter.
				for _, p := range strings.Split(params, ";") {
					if k, id, ok := strings.Cut(p, "="); ok && strings.EqualFold(k, "waid") && id != "" {
						value = "+" + id
					}
				}
			}
			if value != "" && !slices.Contains(c.Phones, value) {
				c.Phones = append(c.Phones, value)
			}
		case "EMAIL":
			if value != "" && !slices.Contains(c.Emails, value) {
				c.Emails = append(c.Emails, value)
			}
		}
	}
	return c
}
