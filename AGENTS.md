# qits-orchestrator-goservice

Go service implementing `qits-orchestrator` (ported from `qits-orchestrator-service` in `qits-4212`).

## Key invariants

- **Audit log**: `op_run` and `op_step` in `qits_orchestrator` record every run and peer call verbatim (response bodies capped at 1 MiB with truncation marker; parsed up to 64 MiB for pin sets).
- **Single-threaded execution**: `internal/run.Executor` serializes all process runs on one worker goroutine; `internal/store.RunStore.Open` atomically prevents overlapping runs of the same kind (abandoning stale `RUNNING` rows older than `runs.abandon-after`, default `PT3H`).
- **Fail-closed GC**: all 4 keep-set pin sources (`pins.deployments`, `pins.dependencies`, `pins.workspaces`, `pins.projects`) gate every destructive step; 503 answers retry up to 6 times 30s apart. `pins.mirror-images` is independent so `mirror.sweep` falls back to its own window rule if image pins fail.
- **Contracts**: `internal/contracts` enforces OpenAPI parity, all 12 provider golden-master states, deployed consumer pacts (`contracts.provider` + `contracts.former-providers`), all 12 outbound peer pacts, and `contracts.Guard`.
- **SQLC**: regenerate `internal/store/*.go` via `sqlc generate` whenever `migrations/` or `internal/store/queries/` changes.
