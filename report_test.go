package main

import (
	"strings"
	"testing"
	"time"
)

func TestReport(t *testing.T) {
	if got := redact(`{"token":"abc","email":"a@b.com"} Bearer xyz`); strings.Contains(got, "abc") ||
		strings.Contains(got, "a@b") || strings.Contains(got, "xyz") {
		t.Fatal(got)
	}
	r, now := NewRecorder(), time.Now()
	r.Add(Result{Flow: "f", Owner: "f", Step: "s", Intended: now, Start: now, Done: now.Add(time.Second)}, 500)
	for _, c := range r.Snapshot().Charts {
		if c.Affected != 1 || c.Slow != 1 {
			t.Fatalf("%+v", c)
		}
	}
}
