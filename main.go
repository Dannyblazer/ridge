package main

import (
	"cmp"
	"context"
	_ "embed"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"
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
	base := flag.String("baseline", "", "baseline file to compare with")
	save := flag.String("save-baseline", "", "write this run's p95 values to a file")
	workers := flag.Int("workers", 0, "coordinate this many workers")
	join := flag.String("join", "", "coordinator URL; run as a worker")
	flag.Parse()

	cfg, err := loadConfig(*path)
	if err != nil {
		log.Fatal(err)
	}
	if strings.HasPrefix(strings.ToLower(cfg.Environment), "prod") && !*confirm {
		log.Fatal("refusing to run against production without -confirm-production")
	}
	if err := godotenv.Load(); err != nil {
		// optional: only fatal if you require .env to exist
	}

	if *join != "" {
		runWorker(cfg, *join, configHash(*path))
		return
	}
	if *workers > 0 {
		runCoordinator(*workers, *runID, *addr, configHash(*path), *base, *save)
		return
	}
	ctx, kill := context.WithCancel(context.Background())
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	e := NewEngine(cfg, *runID)

	if *base != "" {
		if err := e.rec.LoadBaseline(*base); err != nil {
			log.Fatal(err)
		}
	}
	if cfg.DataCSV != "" {
		users := 0
		for _, f := range cfg.Flows {
			users += f.AppSize
		}
		if e.data, err = loadCSV(cfg.DataCSV, users); err != nil {
			log.Fatal(err)
		}
	}
	go e.rec.Monitor(ctx)

	serve(*addr, e.rec, kill)
	log.Printf("run %s, dashboard at http://%s", *runID, *addr)

	done := make(chan struct{})
	go func() { e.Run(ctx); close(done) }()
	select {
	case <-done:
	case <-sig:
		kill()
		<-done
	}
	if *save != "" {
		if err := e.rec.SaveBaseline(*save); err != nil {
			log.Print(err)
		}
	}
	if len(cfg.Cleanup) > 0 {
		log.Print("cleaning up test users (Ctrl+C to abort)")
		c, stop := signal.NotifyContext(context.Background(), os.Interrupt)
		e.Cleanup(c)
		stop()
	}
	log.Print("run ended; press Ctrl+C to close the dashboard")
	<-sig
}
