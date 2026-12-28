package main

import (
	"cmp"
	"context"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"
)

//go:embed dashboard.html
var page []byte

var itoa = strconv.Itoa

func compare(a, b string) int { return cmp.Compare(a, b) }

func main() {
	path := flag.String("config", "ridge.yaml", "config file")
	runID := flag.String("run-id", fmt.Sprint(time.Now().Unix()), "run ID used in test data")
	addr := flag.String("addr", "127.0.0.1:8089", "dashboard address")
	confirm := flag.Bool("confirm-production", false, "allow a production run")
	flag.Parse()

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	if strings.HasPrefix(strings.ToLower(cfg.Environment), "prod") && !*confirm {
		log.Fatal("refusing to run against production without -confirm-production")
	}

	ctx, kill := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	e := NewEngine(cfg, *runID)

	http.HandleFunc("GET /", func(w http.ResponseWriter, _ *http.Request) { w.Write(page) })
	http.HandleFunc("GET /data", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(e.rec.Snapshot())
	})
	http.HandleFunc("POST /stop", func(http.ResponseWriter, *http.Request) { kill() })
	go func() { log.Fatal(http.ListenAndServe(*addr, nil)) }()
	log.Printf("run %s, dashboard at http://%s", *runID, *addr)

	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	select {
	case <-done:
	case <-sig:
		kill()
		<-done
	}
	log.Print("run ended; press Ctrl+C to close the dashboard")
	<-sig
}
