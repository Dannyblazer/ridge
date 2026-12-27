# Ridge

    go mod tidy
    go test -race ./...
    go run . -config ridge.yaml

Dashboard: http://127.0.0.1:8089. Point `base_url` at a test system.

## How it works
config -> per-flow scheduler -> one goroutine per user -> rate/concurrency gate -> shared HTTP transport -> in-memory recorder -> dashboard.

Latency is measured from the intended start. Dependent steps are intended at the previous response plus think time.

## Not built yet
HDR histograms, database storage, CPU monitoring, batched CSV loading.

## Options
- `-save-baseline base.json`, then `-baseline base.json` on later runs.
- `auth.refresh`: steps run once on a 401, before one retry.
- `spike`, `data_csv`, `cleanup`: see `ridge.yaml`.

## Scaling
Samples are held in memory and re-sorted on each dashboard refresh, so keep runs to thousands of users. Raise `ulimit -n` for high concurrency. HTTP/1.1 to one ip:port is limited to about 28,000 connections per source IP on default Linux.

## Distributed run
Use the same config on every machine and set the same `RIDGE_TOKEN`.

    go run . -workers 2 -addr 10.0.0.1:8089      # coordinator
    go run . -join http://10.0.0.1:8089          # on each worker

Use a private network: traffic is plain HTTP and the dashboard has no login. Keep clocks synced with NTP so charts line up.

## Scaling limits
- DNS: new connections trigger lookups. Reuse connections and use a caching resolver.
- TLS: each new connection costs a handshake on both sides. Session resumption is not enabled, so ramp up gradually.
- Memory: each goroutine needs a few KB, and each open connection adds buffers. Every sample is also kept, so memory grows with run length.
- GC: a large sample heap means longer collections. Set `GOMEMLIMIT` and watch timer lag on the dashboard.

Response snippets are redacted by pattern. Check them before sharing a report. Baselines saved by an older version must be saved again.
