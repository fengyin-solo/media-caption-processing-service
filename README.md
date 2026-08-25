# Media Caption Processing Service

This Go service models the runtime pieces behind caption ingestion and delivery. It accepts caption segments, builds tracks, publishes batches, keeps short-lived caches, records audit entries, and coordinates retry and shutdown behavior.

## Packages

- `internal/adapter`: downstream clients, decoders, builders, pools, and resource leases.
- `internal/store`: in-memory caption caches, delivery transactions, and versioned jobs.
- `internal/worker`: channel producers and retry workers.
- `internal/service`: request-level orchestration across the runtime components.

## Development

```bash
go build ./...
go test ./...
```

The project uses only the Go standard library.
