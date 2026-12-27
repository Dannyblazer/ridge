package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"
)

type Event struct {
	Kind, Flow string
	OK         bool
	Result     Result
	SlowMS     float64
}

type batch struct {
	Shard  int
	Events []Event
	Health Health
	Done   bool
}

type assignment struct {
	Shard, Shards int
	RunID         string
}

type reply struct{ Stop bool }

func configHash(path string) string {
	b, err := os.ReadFile(path)
	if err != nil {
		log.Fatal(err)
	}
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func serve(addr string, rec *Recorder, stop func()) {
	http.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) { w.Write(page) })
	http.HandleFunc("GET /data", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(rec.Snapshot())
	})
	http.HandleFunc("POST /stop", func(http.ResponseWriter, *http.Request) { stop() })
	go func() { log.Fatal(http.ListenAndServe(addr, nil)) }()
}

func post(c *http.Client, url string, in, out any) error {
	b, err := json.Marshal(in)
	if err != nil {
		return err
	}
	req, err := http.NewRequest("POST", url, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("X-Ridge-Token", os.Getenv("RIDGE_TOKEN"))
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("coordinator returned %s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func runCoordinator(n int, runID, addr, hash, base, save string) {
	token := os.Getenv("RIDGE_TOKEN")
	if token == "" {
		log.Fatal("set RIDGE_TOKEN on the coordinator and every worker")
	}
	rec := NewRecorder()
	if base != "" {
		if err := rec.LoadBaseline(base); err != nil {
			log.Fatal(err)
		}
	}
	var mu sync.Mutex
	joined, stop := 0, false
	ready := make(chan struct{})
	seen, done, health := map[int]time.Time{}, map[int]bool{}, map[int]Health{}

	handle := func(path string, h http.HandlerFunc) {
		http.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Ridge-Token") != token {
				w.WriteHeader(http.StatusForbidden)
				return
			}
			h(w, r)
		})
	}
	handle("/join", func(w http.ResponseWriter, r *http.Request) {
		var got string
		json.NewDecoder(r.Body).Decode(&got)
		mu.Lock()
		if got != hash || joined == n {
			mu.Unlock()
			http.Error(w, "config differs or run is full", http.StatusConflict)
			return
		}
		shard := joined
		joined++
		if joined == n {
			for i := range n {
				seen[i] = time.Now()
			}
			rec.mu.Lock()
			rec.begin = time.Now()
			rec.mu.Unlock()
			close(ready)
		}
		mu.Unlock()
		select {
		case <-ready: // all workers start together
			json.NewEncoder(w).Encode(assignment{shard, n, runID})
		case <-r.Context().Done():
		}
	})
	handle("/ingest", func(w http.ResponseWriter, r *http.Request) {
		var b batch
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil || b.Shard < 0 || b.Shard >= n {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		for _, e := range b.Events {
			switch e.Kind {
			case "start":
				rec.Started(e.Flow)
			case "finish":
				rec.Finished(e.Flow, e.OK)
			case "result":
				rec.Add(e.Result, e.SlowMS)
			}
		}
		mu.Lock()
		defer mu.Unlock()
		seen[b.Shard], done[b.Shard], health[b.Shard] = time.Now(), b.Done, b.Health
		var total Health
		for _, h := range health {
			total.Goroutines += h.Goroutines
			total.HeapMB += h.HeapMB
			total.MaxLagMS = max(total.MaxLagMS, h.MaxLagMS)
		}
		rec.mu.Lock()
		rec.health = total
		rec.mu.Unlock()
		json.NewEncoder(w).Encode(reply{stop})
	})
	kill := func() { mu.Lock(); stop = true; mu.Unlock() }
	serve(addr, rec, kill)
	log.Printf("waiting for %d workers on %s", n, addr)

	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	select {
	case <-ready:
	case <-sig:
		return
	}
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	for finished := 0; finished < n; {
		select {
		case <-sig:
			kill()
		case <-tick.C:
		}
		mu.Lock()
		finished = 0
		for i := range n {
			if done[i] {
				finished++
			} else if time.Since(seen[i]) > 15*time.Second {
				finished++
				rec.mu.Lock()
				rec.lost = true
				rec.mu.Unlock()
			}
		}
		mu.Unlock()
	}
	if save != "" {
		if err := rec.SaveBaseline(save); err != nil {
			log.Print(err)
		}
	}
	log.Print("run ended; press Ctrl+C to close the dashboard")
	<-sig
}

func runWorker(cfg *Config, url, hash string) {
	var a assignment
	if err := post(http.DefaultClient, url+"/join", hash, &a); err != nil {
		log.Fatal(err)
	}
	cfg.MaxRPS /= a.Shards // the caps apply to the whole run
	cfg.MaxConcurrency /= a.Shards
	if cfg.MaxRPS < 1 || cfg.MaxConcurrency < 1 {
		log.Fatal("max_rps and max_concurrency must be at least the worker count")
	}
	e := NewEngine(cfg, a.RunID)
	e.shard, e.shards, e.rec.remote = a.Shard, a.Shards, true
	if cfg.DataCSV != "" {
		users := 0
		for _, f := range cfg.Flows {
			users += f.AppSize
		}
		var err error
		if e.data, err = loadCSV(cfg.DataCSV, users); err != nil {
			log.Fatal(err)
		}
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt)
	defer cancel()
	go e.rec.Monitor(ctx)
	finished := make(chan struct{})
	go func() { e.Run(ctx); close(finished) }()

	client := &http.Client{Timeout: 10 * time.Second}
	var queue []Event
	fails, over := 0, false
	for {
		select {
		case <-finished:
			over, finished = true, nil
		case <-time.After(time.Second):
		}
		e.rec.mu.Lock()
		queue = append(queue, e.rec.pending...)
		e.rec.pending = nil
		h := e.rec.health
		e.rec.mu.Unlock()
		size := min(len(queue), 5000)
		last := over && size == len(queue)
		var r reply
		if err := post(client, url+"/ingest", batch{a.Shard, queue[:size], h, last}, &r); err != nil {
			log.Print(err)
			if fails++; fails >= 10 {
				cancel() // the kill switch can't reach us, so stop
				if over {
					break
				}
			}
			continue
		}
		fails, queue = 0, queue[size:]
		if r.Stop {
			cancel()
		}
		if last {
			break
		}
	}
	if len(cfg.Cleanup) > 0 {
		c, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		defer stop()
		e.Cleanup(c)
	}
}
