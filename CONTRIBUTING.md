# Contributing

Thanks for your interest. This is a personal learning project, so contributions are welcome but I'm slow to review — please open an issue first to discuss anything bigger than a typo.

## Development workflow

```bash
make test      # all tests with race detector
make lint      # go vet + gofmt check
make build     # produce ./bin/nimbus-server and ./bin/nimbus-cli
```

## What's open

See [`docs/lessons.md`](./docs/lessons.md) for the v2 backlog. The most useful additions, in priority order:

1. Group commit on the WAL
2. Leveled compaction (replace L0→L1 full merge)
3. gRPC API for the replication protocol (currently in-process)
4. Snapshot transfer for new replicas
5. Block-level compression (Snappy/zstd)

## Code style

- `gofmt -s` clean. CI enforces this.
- Comments explain *why*, not *what* — assume the reader can read the code.
- Public APIs get godoc-style comments. Internal helpers, only if non-obvious.
- Tests use `testify` only if a new external dep would clearly pay for itself. Right now we have zero external deps and intend to keep it that way.

## Reporting bugs

Open an issue with:
- The exact commands you ran
- What you expected
- What you got (logs, stack traces)
- A minimal repro if you can
