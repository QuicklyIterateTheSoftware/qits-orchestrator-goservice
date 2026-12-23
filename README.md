# qits-orchestrator-goservice

Go implementation of `qits-orchestrator` (`qits-4212`): technical process orchestration (`gc`, `scan`, `sbom-check`), durable run/step audit log (`op_run`, `op_step` in PostgreSQL via `sqlc` + `pgx/v5`), daily schedules, debounced deployment-triggered garbage collection, and artifacts cleanup repository listing.

The gc's host steps (disk usage, host images, orphan volumes, build cache) ask every connected target through qits-system-goservice (`QITS_ORCHESTRATOR_TARGETS_SYSTEM_URL`, default `https://system.qits.$QITS_DOMAIN`); see `AGENTS.md`.

## Build and test

```bash
sqlc generate
go run qits.wohlben.eu/qits-integrations-golib/openapigen generate   # after a change in docs/openapi.yml
go vet ./...
gotestsum --junitfile .qits-reports/go-root.xml -- -coverprofile=.qits-reports/go-cover.out ./...
```

Regenerate golden masters and outbound consumer pacts:

```bash
QITS_GOLDEN_UPDATE=true go test ./internal/contracts/...
```
