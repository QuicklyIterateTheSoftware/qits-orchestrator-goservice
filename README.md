# qits-orchestrator-goservice

Go implementation of `qits-orchestrator` (`qits-4212`): technical process orchestration (`gc`, `scan`, `sbom-check`), durable run/step audit log (`op_run`, `op_step` in PostgreSQL via `sqlc` + `pgx/v5`), daily schedules, debounced deployment-triggered garbage collection, and artifacts cleanup repository listing.

## Build and test

```bash
sqlc generate
go vet ./...
gotestsum --junitfile .qits-reports/go-root.xml -- -coverprofile=.qits-reports/go-cover.out ./...
```

Regenerate golden masters and outbound consumer pacts:

```bash
QITS_GOLDEN_UPDATE=true go test ./internal/contracts/...
```
