# qits-orchestrator-goservice

Go implementation of `qits-orchestrator` (`qits-4212`): technical process orchestration (`gc`, `scan`, `sbom-check`), durable run/step audit log (`op_run`, `op_step` in PostgreSQL via `sqlc` + `pgx/v5`), daily schedules, debounced deployment-triggered garbage collection, and artifacts cleanup repository listing.

The registry clean-up keeps images from declarative pin sources, including the desired agent images from nodes-control (`pins.agent-images`, `GET /nodes/api/pins/images` at `QITS_ORCHESTRATOR_TARGETS_NODES_URL`, default `https://nodes.$QITS_DOMAIN`). Without that answer a run deletes nothing in the registry.

The step `branches.stale` asks qits-projects-goservice for the stale branches of finished work items: DONE or DROPPED, with commits that main lacks, the newest more than 14 days old. A real run removes them, and the git host keeps their last commits; a dry run only names them. `staleBranchesOnlyReport` in `internal/process/gc/stalebranches.go` makes every run a report. Read the whole list within three days with `qits orchestrator run --id <run> --step branches.stale`; the summary keeps the first 20.

## Which images are in use

The registry clean-up keeps images named by declarative pin sources (deployments, dependencies, workspaces, projects, and `pins.agent-images` from nodes-control's `GET /nodes/api/pins/images`: the desired images its agents run or are to run, including for nodes that are away). Since `qits-6069`, orchestrator GC no longer scrapes per-node Docker image lists or `/cleanup`, so an offline or stale node does not halt central registry GC; only an unreachable or failing nodes-control stops deletion in the registry. `usage.before` and `usage.after` show the file systems of the nodes.

Until `qits-6007` qits-system was asked too. `QITS_ORCHESTRATOR_GC_IMAGES_IN_USE_FROM`, `QITS_ORCHESTRATOR_GC_HOST_CLEANUP_CALL_TIMEOUT` and `QITS_ORCHESTRATOR_TARGETS_SYSTEM_URL` are no longer read. The way back is a rollback of this service, while qits-system still runs.

## How long runs are kept

A pass a minute after the start, and then every hour, deletes what is old (`internal/store/purge.go`). Age counts from the start of a run.

| What | Kept for | Setting |
| --- | --- | --- |
| request and response bodies of a step | 3 days | `QITS_ORCHESTRATOR_RUNS_KEEP_BODIES_FOR` (`P3D`) |
| a run and its steps | 30 days | `QITS_ORCHESTRATOR_RUNS_KEEP_FOR` (`P30D`) |
| the newest runs of each kind | always, without their old bodies | `QITS_ORCHESTRATOR_RUNS_KEEP_NEWEST` (`20`) |
| time between two passes | | `QITS_ORCHESTRATOR_RUNS_PURGE_INTERVAL` (`PT1H`) |

A `RUNNING` run is never touched, and an interrupted run that is still to be run again is never deleted. A step without its bodies keeps everything else, and the API answers it like a step that never had any. The service does not start with a value of zero or less.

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
