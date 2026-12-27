package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"runtime"
	"slices"
	"sync"
	"time"
)

type Spike struct {
	At      time.Duration `yaml:"at"`
	Over    time.Duration `yaml:"over"`
	Percent int           `yaml:"percent"`
}

// offsets spreads users over the ramp, with an optional burst.
func offsets(n int, ramp time.Duration, s Spike) []time.Duration {
	k := n * max(0, min(s.Percent, 100)) / 100
	out := make([]time.Duration, 0, n)
	for i := range n - k {
		out = append(out, ramp*time.Duration(i)/time.Duration(n-k))
	}
	for i := range k {
		out = append(out, s.At+s.Over*time.Duration(i)/time.Duration(k))
	}
	slices.Sort(out)
	return out
}

// loadCSV reads one row per user; column names become template variables.
func loadCSV(path string, need int) ([]map[string]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, err
	}
	if len(rows)-1 < need {
		return nil, fmt.Errorf("%s has too few rows for %d users", path, need)
	}
	var out []map[string]string
	for _, row := range rows[1:] {
		m := map[string]string{}
		for i, col := range rows[0] {
			m[col] = row[i]
		}
		out = append(out, m)
	}
	return out, nil
}

type session struct {
	client *http.Client
	vars   map[string]string
}

// Cleanup runs the cleanup steps for every user. It is left out of the charts.
func (e *Engine) Cleanup(ctx context.Context) {
	jobs := make(chan session)
	var wg sync.WaitGroup
	for range max(1, min(e.cfg.MaxConcurrency, e.cfg.MaxRPS)) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for s := range jobs {
				for _, step := range e.cfg.Cleanup {
					r, found := e.request(ctx, s.client, step, e.cfg.Auth.Headers, s.vars, time.Now())
					if r.Err != "" {
						log.Printf("cleanup failed for %s: %s", s.vars["email"], r.Err)
						break
					}
					for k, v := range found {
						s.vars[k] = v
					}
				}
			}
		}()
	}
	for _, s := range e.sessions {
		jobs <- s
	}
	close(jobs)
	wg.Wait()
}

type Health struct {
	Goroutines int
	HeapMB     uint64
	MaxLagMS   float64
}

// Monitor samples the generator itself until ctx ends.
func (r *Recorder) Monitor(ctx context.Context) {
	for {
		due := time.Now().Add(time.Second)
		if !sleepUntil(ctx, due) {
			return
		}
		lag := ms(time.Since(due))
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		r.mu.Lock()
		r.health = Health{runtime.NumGoroutine(), m.HeapAlloc >> 20, max(r.health.MaxLagMS, lag)}
		r.mu.Unlock()
	}
}

// Base is one chart's saved figures.
type Base struct {
	Mean, P50, P95, P99, Throughput, ErrorRate float64
}

func (r *Recorder) LoadBaseline(path string) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, &r.baseline)
}

func (r *Recorder) SaveBaseline(path string) error {
	out := map[string]Base{}
	for _, c := range r.Snapshot().Charts {
		t := c.Total
		out[c.Name] = Base{t.Mean, t.P50, t.P95, t.P99, c.Throughput, c.ErrorRate}
	}
	b, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o600)
}
