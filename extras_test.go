package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestSpike(t *testing.T) {
	got := offsets(10, 10*time.Second, Spike{At: 3 * time.Second, Percent: 50})
	n := 0
	for _, d := range got {
		if d == 3*time.Second {
			n++
		}
	}
	if len(got) != 10 || n != 5 {
		t.Fatal(got)
	}
}

func TestRefresh(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			w.Write([]byte(`{"token":"new"}`))
		} else if r.Header.Get("Authorization") != "new" {
			w.WriteHeader(401)
		}
	}))
	defer srv.Close()
	get := Step{Name: "get", Method: "GET", Path: "/"}
	get.Expect.Status = 200
	login := Step{Name: "login", Method: "POST", Path: "/login", Extract: map[string]string{"token": "token"}}
	login.Expect.Status = 200
	c := &Config{BaseURL: srv.URL, MaxConcurrency: 5, MaxRPS: 100, MaxWait: time.Second, Timeout: time.Second}
	c.Auth.Refresh = []Step{login}
	e := NewEngine(c, "test")
	_, ok := e.steps(context.Background(), srv.Client(), "f", "f", []Step{get},
		map[string]string{"Authorization": "{{token}}"}, map[string]string{"token": "old"}, 0, time.Now())
	if !ok {
		t.Fatal("expected refresh and retry")
	}
}
