# Ridge

Ridge is a load-testing tool for API user journeys, written in Go. It runs many virtual users through flows such as signup, login and checkout at the same time, and charts response times per flow and per endpoint.

**Version:** v0.1.0. Every `ridge.yaml` key is described in the [Configuration Reference](docs/configuration.md).

## Features

- Concurrent flows, each with its own user count and start offset
- Open-loop arrivals: a slow response does not delay the next user
- Reusable login flow with per-user tokens and cookies
- Dependent steps, parallel steps and think time
- Generated test data per virtual user
- Concurrency and request-rate caps
- Live dashboard with mean, p50, p95 and p99
- Stop button and production guard

## Requirements

- Go 1.23 or newer
- An API you are allowed to load test, ideally on a test database you can reset

## Quick start

```bash
go mod tidy
go test -race ./...
go run . -config ridge.yaml
```

Open http://127.0.0.1:8089. Set `app_size: 1` for every flow on your first run.

To build a binary:

```bash
go build -o ridge .
./ridge -config ridge.yaml
```

The dashboard page is embedded in the binary. The config file is not.

## How it works

```text
ridge.yaml -> per-flow scheduler -> one goroutine per user
           -> concurrency and rate caps -> shared HTTP transport -> your API
           -> in-memory recorder -> dashboard
```

1. Each user gets an arrival time based on `ramp_up` and `start_offset`.
2. At that time Ridge starts a goroutine for the user.
3. If the flow needs login, the auth steps run first.
4. Steps run in order, except those marked `parallel`.
5. A failed step stops only that user.

### Why latency starts at the intended time

If Ridge is busy and sends a request late, measuring from the send time would hide the wait. This is called coordinated omission.

| Measure | From | To |
|---|---|---|
| Total | Intended start | Response |
| Queue | Intended start | Actual send |
| Server | Actual send | Response |

For a user's first step, the intended start is the arrival time. For later steps, it is the previous response plus think time.

## Reading the dashboard

- **Flow lines** show users started, completed, failed, slow and affected. Affected means slow or failed.
- **Charts** show one point per second in which requests completed.
- **Run degraded** means a request was dropped or a chart's queue p95 passed 100ms.
- **Failures** lists the first 50.

| What you see | What it suggests |
|---|---|
| High server time, low queue | The API is slow. |
| High queue, low server time | Ridge's caps or machine are limiting the run. |
| Both high | Slow responses are filling `max_concurrency`. |
| Latency climbing through the run | Requests arrive faster than the API handles them. |

The data is also available as JSON at `GET /data`. `POST /stop` ends the run.

## Finding your API's limit

1. Confirm a one-user run passes.
2. Keep `ramp_up` fixed and run 50, 100, 200 and 300 users per flow.
3. Record server p95, queue p95 and errors for each run.
4. Watch the API's CPU, memory and database connections.
5. The limit is near the point where latency rises sharply.

Keep `max_rps` and `max_concurrency` well above the load you want, so Ridge is not the limit. Running Ridge on the same machine as the API makes them compete for CPU, so use separate machines for capacity figures.

## Checking Ridge's accuracy

Point a flow at a test endpoint that always waits 2 seconds. With the caps well above the load, server latency should be about 2,000ms and queue delay near zero.

## Safety

- Only test systems you own or have permission to test.
- An `environment` starting with `prod` needs `-confirm-production`.
- Keep the dashboard on `127.0.0.1`. It has no login.
- Failure snippets are redacted by pattern. Check them before sharing.
- Do not commit real credentials in `ridge.yaml`.
- Test users are not deleted. Clean up your test database yourself.

## Project layout

| File | Purpose |
|---|---|
| `main.go` | Flags, dashboard server, run lifecycle |
| `config.go` | Loads and validates the YAML, renders templates |
| `engine.go` | Scheduling, users, login, requests, caps |
| `metrics.go` | Results, percentiles, snapshots |
| `redact.go` | Masks secrets in failure messages |
| `dashboard.html` | The web page |
| `engine_test.go` | Checks that slow responses do not serialize users |
| `ridge.yaml` | Example config |

## Known limitations

- Results are held in memory and lost on exit, so keep runs small.
- There is no token refresh.
- The run still starts if the dashboard port is busy, and the program then exits.
- Each virtual user runs its flow once.
- Ridge does not monitor its own CPU or memory.

## Roadmap

| Version | Planned |
|---|---|
| v0.2.0 | Config schema, token refresh, cleanup hooks, baselines |
| v0.3.0 | HDR histograms, CPU monitoring, richer reports, database storage |
| v0.4.0 | Spike profiles, distributed workers |

## Contributing

Work on a branch per feature. Before merging, run:

```bash
gofmt -l .
go vet ./...
go test -race ./...
```