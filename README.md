# Ridge

    go mod tidy
    go test -race ./...
    go run . -config ridge.yaml

Dashboard: http://127.0.0.1:8089. Point `base_url` at a test system.

## How it works
config -> per-flow scheduler -> one goroutine per user -> rate/concurrency gate -> shared HTTP transport -> in-memory recorder -> dashboard.

Latency is measured from the intended start. Dependent steps are intended at the previous response plus think time.

## Not built yet
Token refresh, baselines, spike profiles, JSON Schema, CSV import, cleanup hooks, HDR histograms, database storage, self-monitoring, distributed workers.

## Scaling
Samples are held in memory and re-sorted on each dashboard refresh, so keep runs to thousands of users. Raise `ulimit -n` for high concurrency. HTTP/1.1 to one ip:port is limited to about 28,000 connections per source IP on default Linux.
