# qits-orchestrator-goservice

Go service implementing `qits-orchestrator` (ported from `qits-orchestrator-service` in `qits-4212`).

## Key invariants

- **Audit log**: `op_run` and `op_step` in `qits_orchestrator` record every run and peer call verbatim (response bodies capped at 1 MiB with truncation marker; parsed up to 64 MiB for pin sets).
- **Single-threaded execution**: `internal/run.Executor` serializes all process runs on one worker goroutine; `internal/store.RunStore.Open` atomically prevents overlapping runs of the same kind (abandoning stale `RUNNING` rows older than `runs.abandon-after`, default `PT3H`).
- **Fail-closed GC**: all 4 keep-set pin sources (`pins.deployments`, `pins.dependencies`, `pins.workspaces`, `pins.projects`) gate every destructive step; 503 answers retry up to 6 times 30s apart. `pins.mirror-images` is independent so `mirror.sweep` falls back to its own window rule if image pins fail.
- **Host cleanup through qits-system** (`qits-4263`): `usage.before`, `usage.after`, `containers.images`, `containers.volumes` and `containers.build-cache` (ids kept: qits-landing-app renders them; their `target` is now `system`) list `GET /system/api/targets` and ask every `connected` target in turn through `/system/api/targets/{id}/docker/{disk-usage,gc/images,gc/volumes,gc/build-cache}`, each call bounded by `QITS_ORCHESTRATOR_GC_HOST_CLEANUP_CALL_TIMEOUT` (default `PT630S`, above qits-system's 615 s). Every target gets the same body, so the deployment pins (`keep`) travel to each. The step's answer is `{targets:[{id,name,hostCleanup,status ANSWERED|FAILED|DISCONNECTED,httpStatus,report|error}]}` and its summary names every target; a disconnected target is not asked, a failing one does not stop the others, and the step fails only when no target answered (list unreadable, none connected, or every connected one failed). There is no qits-containers peer any more.
- **Contracts**: `internal/contracts` enforces OpenAPI parity, all 12 provider golden-master states, deployed consumer pacts (`contracts.provider` + `contracts.former-providers`), all 12 outbound peer pacts, and `contracts.Guard`.
- **SQLC**: regenerate `internal/store/*.go` via `sqlc generate` whenever `migrations/` or `internal/store/queries/` changes.
