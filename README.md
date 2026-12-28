# Ridge v0.1.0

    go mod tidy
    go test -race ./...
    go run . -config ridge.yaml

Dashboard: http://127.0.0.1:8089. Point `base_url` at a test system.

## Limits
- No token refresh and no automatic cleanup of test users.
- Results are held in memory and lost on exit. Keep runs small.
- Failure snippets are redacted by pattern only. Check before sharing.
