package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"slices"
	"strings"
	"sync"
	"time"
)

type Engine struct {
	cfg   *Config
	runID string
	rec   *Recorder
	tr    *http.Transport
	slots chan struct{}

	mu   sync.Mutex
	next time.Time // next free rate-limit slot

	data     []map[string]string
	sessions []session
	shard, shards int
}

func NewEngine(c *Config, runID string) *Engine {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = c.MaxConcurrency
	tr.MaxIdleConnsPerHost = c.MaxConcurrency
	return &Engine{cfg: c, runID: runID, rec: NewRecorder(), tr: tr,
		slots: make(chan struct{}, c.MaxConcurrency)}
}

func sleepUntil(ctx context.Context, t time.Time) bool {
	timer := time.NewTimer(time.Until(t))
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// acquire waits for a concurrency slot and a rate slot.
func (e *Engine) acquire(ctx context.Context) bool {
	select {
	case e.slots <- struct{}{}:
	case <-ctx.Done():
		return false
	}
	e.mu.Lock()
	if now := time.Now(); e.next.Before(now) {
		e.next = now
	}
	at := e.next
	e.next = e.next.Add(time.Second / time.Duration(e.cfg.MaxRPS))
	e.mu.Unlock()
	if !sleepUntil(ctx, at) {
		<-e.slots
		return false
	}
	return true
}

// Run starts users on schedule. It never waits for one user before starting the next.
func (e *Engine) Run(ctx context.Context) {
	var wg sync.WaitGroup
	start := time.Now()
	base := 0
	for _, f := range e.cfg.Flows {
		wg.Add(1)
		go func(f Flow, base int) {
			defer wg.Done()
			for i, off := range offsets(f.AppSize, e.cfg.RampUp, e.cfg.Spike) {
				if e.shards > 1 && (base+i)%e.shards != e.shard {
					continue
				}
				at := start.Add(f.StartOffset + off)
				if !sleepUntil(ctx, at) {
					return
				}
				wg.Add(1)
				go func(idx int) {
					defer wg.Done()
					e.user(ctx, f, idx, at)
				}(base + i)
			}
		}(f, base)
		base += f.AppSize
	}
	wg.Wait()
}

func (e *Engine) user(ctx context.Context, f Flow, idx int, at time.Time) {
	first := []string{"Ada", "Tunde", "Ngozi", "Emeka", "Zainab", "Kofi"}
	vars := map[string]string{
		"index": fmt.Sprint(idx),
		"name":  first[(e.cfg.Seed+idx)%len(first)],
		"email": fmt.Sprintf("ridge-%s-%d@example.test", e.runID, idx),
		"phone": fmt.Sprintf("+999%s%07d", e.runID[max(0, len(e.runID)-4):], idx),
	}
	if idx < len(e.data) {
		for k, v := range e.data[idx] {
			vars[k] = v
		}
	}
	jar, _ := cookiejar.New(nil)
	client := &http.Client{Transport: e.tr, Jar: jar, Timeout: e.cfg.Timeout}
	e.rec.Started(f.Name)

	ready, ok := at, true
	if f.RequiresAuth {
		ready, ok = e.steps(ctx, client, "login", f.Name, e.cfg.Auth.Steps, nil, vars, idx, ready)
	}
	if ok {
		var auth map[string]string
		if f.RequiresAuth {
			auth = e.cfg.Auth.Headers
		}
		_, ok = e.steps(ctx, client, f.Name, f.Name, f.Steps, auth, vars, idx, ready)
	}
	if len(e.cfg.Cleanup) > 0 {
		e.mu.Lock()
		e.sessions = append(e.sessions, session{client, vars})
		e.mu.Unlock()
	}
	if ctx.Err() == nil {
		e.rec.Finished(f.Name, ok)
	}
}

// steps runs each group. A group's intended start is when the previous group
// finished (or the scheduled time) plus think time.
func (e *Engine) steps(ctx context.Context, c *http.Client, flow, owner string, steps []Step,
	auth map[string]string, vars map[string]string, idx int, ready time.Time) (time.Time, bool) {
	for _, g := range groups(steps) {
		results := make([]Result, len(g))
		found := make([]map[string]string, len(g))
		var wg sync.WaitGroup
		for i, s := range g {
			wg.Add(1)
			go func(i int, s Step) {
				defer wg.Done()
				intended := ready.Add(time.Duration(s.ThinkMS) * time.Millisecond)
				results[i], found[i] = e.request(ctx, c, s, auth, vars, intended)
			}(i, s)
		}
		wg.Wait() // vars is only written after this point
		if ctx.Err() != nil {
			return ready, false
		}
		expired := func(r Result) bool { return r.Status == 401 && r.Err != "" }
		if auth != nil && len(e.cfg.Auth.Refresh) > 0 && slices.ContainsFunc(results, expired) {
			last := ready
			for _, r := range results {
				if r.Done.After(last) {
					last = r.Done
				}
			}
			at, ok := e.steps(ctx, c, "login", owner, e.cfg.Auth.Refresh, nil, vars, idx, last)
			if !ok {
				return at, false
			}
			for i, r := range results { // one retry only
				if expired(r) {
					results[i], found[i] = e.request(ctx, c, g[i], auth, vars, at)
				}
			}
		}
		ok := true
		for i, r := range results {
			r.Flow, r.Owner, r.Step, r.User = flow, owner, g[i].Name, idx
			e.rec.Add(r, g[i].SlowMS)
			ok = ok && r.Err == ""
			if r.Done.After(ready) {
				ready = r.Done
			}
			for k, v := range found[i] {
				vars[k] = v
			}
		}
		if !ok {
			return ready, false
		}
	}
	return ready, true
}

func (e *Engine) request(ctx context.Context, c *http.Client, s Step, auth, vars map[string]string,
	intended time.Time) (r Result, found map[string]string) {
	r.Intended = intended
	if !sleepUntil(ctx, intended) {
		return r, nil
	}
	wait, cancel := context.WithDeadline(ctx, intended.Add(e.cfg.MaxWait))
	defer cancel()
	if !e.acquire(wait) {
		r.Done, r.Dropped, r.Err = time.Now(), true, "dropped: exceeded max_wait"
		return r, nil
	}
	defer func() { <-e.slots }()

	req, err := http.NewRequestWithContext(ctx, s.Method,
		strings.TrimRight(e.cfg.BaseURL, "/")+render(s.Path, vars), strings.NewReader(render(s.Payload, vars)))
	if err != nil {
		r.Done, r.Start, r.Err = time.Now(), time.Now(), err.Error()
		return r, nil
	}
	for _, h := range []map[string]string{auth, s.Headers} {
		for k, v := range h {
			req.Header.Set(k, render(v, vars))
		}
	}
	r.Start = time.Now()
	resp, err := c.Do(req)
	if err != nil {
		r.Done, r.Err = time.Now(), redact(err.Error())
		return r, nil
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	r.Done, r.Status = time.Now(), resp.StatusCode
	clean := redact(string(body))
	snippet := clean[:min(len(clean), 200)]
	switch {
	case err != nil:
		r.Err = err.Error()
	case resp.StatusCode != s.Expect.Status:
		r.Err = fmt.Sprintf("status %d: %s", resp.StatusCode, snippet)
	case !strings.Contains(string(body), s.Expect.Contains):
		r.Err = "body assertion failed: " + snippet
	}
	if r.Err != "" || len(s.Extract) == 0 {
		return r, nil
	}
	var doc any
	if err := json.Unmarshal(body, &doc); err != nil {
		r.Err = "response is not JSON: " + snippet
		return r, nil
	}
	found = map[string]string{}
	for name, path := range s.Extract {
		v := doc
		for _, key := range strings.Split(path, ".") {
			m, _ := v.(map[string]any)
			v = m[key]
		}
		str, isStr := v.(string)
		if !isStr {
			r.Err = "extract: no string at " + path
			return r, nil
		}
		found[name] = str
	}
	return r, found
}
