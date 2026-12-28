package main

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"go.mau.fi/whatsmeow"
)

// WhatsApp's two answers to a first message it won't take: 463 (new chats limited) and 475 (too many new
// people). Each is a definite no, counts as one refusal and holds new chats for a day, while replies go on.
func TestWAFirstContactRefusals(t *testing.T) {
	for code, reason := range map[string]string{"463": "whatsapp_reachout_timelock", "475": "whatsapp_new_contact_cap"} {
		t.Run(code, func(t *testing.T) {
			sg := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
			first := SendIntent{ThreadID: "a", Text: "x", NewChat: true}
			if err := sg.CheckSend(first); err != nil {
				t.Fatalf("a first message before any refusal: %v", err)
			}
			err := waSendError(sg, "whatsapp", fmt.Errorf("%w %s", whatsmeow.ErrServerReturnedError, code))
			var no *providerRefusal
			if !errors.As(err, &no) || no.reason != reason {
				t.Fatalf("got %v, want a refusal %s", err, reason)
			}
			if n := len(sg.refusals.events); n != 1 {
				t.Fatalf("%d refusals counted, want 1", n)
			}
			err = sg.CheckSend(SendIntent{ThreadID: "b", Text: "x", NewChat: true})
			if !errors.Is(err, ErrNewChatsLocked) {
				t.Fatalf("the next first message: got %v, want new chats locked", err)
			}
			if wait, ok := RetryAfter(err); !ok || wait < 23*time.Hour || wait > 24*time.Hour {
				t.Fatalf("locked for %v, want a day", wait)
			}
			if err := sg.CheckSend(SendIntent{ThreadID: "c", Text: "x"}); err != nil {
				t.Fatalf("a reply while new chats are locked: %v", err)
			}
		})
	}
}

// The end WhatsApp itself gives for the limit is never cut short by our own day.
func TestWAFirstContactKeepsALaterEnd(t *testing.T) {
	sg := NewSafeguards("whatsapp", time.Now().Add(-30*24*time.Hour))
	sg.LockNewChats(time.Now().Add(60 * time.Hour))
	_ = waSendError(sg, "whatsapp", fmt.Errorf("%w 463", whatsmeow.ErrServerReturnedError))
	err := sg.CheckSend(SendIntent{ThreadID: "a", Text: "x", NewChat: true})
	if wait, ok := RetryAfter(err); !errors.Is(err, ErrNewChatsLocked) || !ok || wait < 59*time.Hour {
		t.Fatalf("got %v, wait %v, want locked for 60 h", err, wait)
	}
}
