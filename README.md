# qits-orchestrator-goservice

Go implementation of `qits-orchestrator` (`qits-4212`): technical process orchestration (`gc`, `scan`, `sbom-check`), durable run/step audit log (`op_run`, `op_step` in PostgreSQL via `sqlc` + `pgx/v5`), daily schedules, debounced deployment-triggered garbage collection, and artifacts cleanup repository listing.

The gc's host steps (disk usage, the runners' own builders) ask every connected target through qits-system-goservice (`QITS_ORCHESTRATOR_TARGETS_SYSTEM_URL`, default `https://system.qits.$QITS_DOMAIN`); see `AGENTS.md`.

The registry clean-up keeps the images that the nodes of nodes-control have and that its agents run (`QITS_ORCHESTRATOR_TARGETS_NODES_URL`, default `https://nodes.$QITS_DOMAIN`). Without that answer a run deletes nothing in the registry.

The step `branches.stale` asks qits-projects-goservice for the stale branches of finished work items: DONE or DROPPED, with commits that main lacks, the newest more than 14 days old. A real run removes them, and the git host keeps their last commits; a dry run only names them. `staleBranchesOnlyReport` in `internal/process/gc/stalebranches.go` makes every run a report. Read the whole list within three days with `qits orchestrator run --id <run> --step branches.stale`; the summary keeps the first 20.

## Which images are in use

The registry clean-up deletes no image that a machine uses. Two services know them: qits-system, from the containers on its targets, and nodes-control, from the images on its nodes. `QITS_ORCHESTRATOR_GC_IMAGES_IN_USE_FROM` says who is asked (`qits-5958`); the service does not start with another value.

| Value | Kept in the registry |
| --- | --- |
| `both` (default) | what either names. One that does not answer, or has an old list, stops the deletion there |
| `nodes` | what nodes-control names. `pins.comparison` still asks qits-system: an image in use that would go stops the sweep, and a qits-system that does not answer stops nothing. `pins.runner-images` and `pins.images-in-use` are skipped, and `usage.before` and `usage.after` show the file systems of the nodes |

To switch from `both` to `nodes`:

1. Have a qits-artifacts that takes `nodeImages` (`qits-5958`). An older one deletes nothing for `nodes`.
2. Start a dry run: `qits orchestrator start --kind gc --dry-run`.
3. Read `qits orchestrator run --id <run> --step pins.comparison`. It names every image and machine that only one of the two knows, and for an image that only qits-system names, whether the new list alone would delete it. It is `FAILED` when one would go, when that cannot be said, or when a target with images in use is no node. Go on only when it is `SUCCEEDED`. The image may still be kept by another rule than the nodes: the summary names the rule.
4. Set `QITS_ORCHESTRATOR_GC_IMAGES_IN_USE_FROM` to `nodes` and redeploy.
5. When qits-release leases no runner any more, set `QITS_ORCHESTRATOR_GC_RUNNER_BUILDERS_ENABLED` to `false` too. `containers.build-cache`, which cleans the runners' own image builders, is then skipped, and no step needs qits-system.

The way back is `both` and a redeployment, while qits-system still runs.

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
