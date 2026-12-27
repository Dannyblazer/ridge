package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

// Slow responses must not delay the arrival schedule.
func TestOpenLoop(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		time.Sleep(time.Second)
	}))
	defer srv.Close()
	s := Step{Name: "get", Method: "GET", Path: "/"}
	s.Expect.Status = 200
	c := &Config{BaseURL: srv.URL, MaxConcurrency: 20, MaxRPS: 1000, MaxWait: time.Second,
		Timeout: 5 * time.Second, RampUp: time.Second, Flows: []Flow{{Name: "f", AppSize: 10, Steps: []Step{s}}}}
	e := NewEngine(c, "test")
	began := time.Now()
	e.Run(context.Background())
	if d := time.Since(began); d > 3*time.Second {
		t.Fatalf("users ran one after another: %v", d)
	}
	if got := e.rec.Snapshot().Flows[0].Completed; got != 10 {
		t.Fatalf("completed = %d", got)
	}
}
