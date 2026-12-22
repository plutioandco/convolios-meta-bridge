package main

import "testing"

func TestNumberOnly(t *testing.T) {
	for s, want := range map[string]bool{
		"‪+447700900123‬": true, "+44 7700 900456": true, "0501234567": true,
		"Acme Travel": false, "Bob 2": false, "": false, "~": false,
	} {
		if got := numberOnly(s); got != want {
			t.Errorf("numberOnly(%q) = %v, want %v", s, got, want)
		}
	}
}
