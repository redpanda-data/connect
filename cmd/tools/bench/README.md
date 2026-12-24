# Benchmark suites: the contract and the helper

Every connector benchmark suite under `internal/impl` is run the same way, so that a person or an agent can find out what can be benchmarked, what it needs, how to run it and what the numbers were, without reading each suite's Taskfile and README.

```bash
task bench:list                               # every suite, what it needs, its scenarios
task bench:list -- postgres_cdc               # one suite: its scenarios with their sizes, its notes
task bench:start SUITE=aws_dynamodb_cdc       # run a whole benchmark, writes result.json
task bench:start SUITE=postgres_cdc SCENARIO=snapshot-narrow ROWS=10000
task bench:start SUITE=postgres_cdc BIN=/path/to/redpanda-connect   # measure another version
task bench:check                              # suites follow the contract
```

`task` is the interface. This directory holds the small Go helper behind it: it reads a suite's manifest, checks its prerequisites, wraps the run of its pipeline, and turns the log of the `benchmark` processor into a result JSON document.

Suites are migrated to the contract one at a time. `task bench:list` shows all of them: the ones that are not migrated are listed with what they lack, and are still run by hand from their README.

## The suite contract

A suite is a directory with four files.

| File | Purpose |
|---|---|
| `Taskfile.yaml` | The five suite tasks, plus one include of the shared Taskfile. Always `.yaml`. |
| `bench.yaml` | The manifest: what the suite is, what it needs, its scenarios. |
| `benchmark_config.yaml` | The pipeline under test. A suite may have more than one config. |
| `README.md` | What a manifest cannot say: how to read the numbers, what limits them. |

### The tasks

| Task | Does |
|---|---|
| `bench:up` | Starts the dependencies and creates the schema. Safe to run when a previous run was left up. |
| `bench:load` | Loads the data for the scenario. Leaves the same state however many times it runs. |
| `bench:reset` | Clears what a run leaves behind (checkpoints, replication slots, consumer groups). Keeps the data. |
| `bench:run` | Runs the pipeline in the foreground, exits by itself once the source is drained, and writes `result.json`. |
| `bench:down` | Removes everything `bench:up` started. Succeeds when nothing is up. |
| `bench:start` | From the shared include: `bench:down`, the prerequisite check, then up, load, reset, run, and down again. |
| `bench:rerun` | From the shared include: reset and run, on a suite that is already up and loaded. |

The suite writes the first five. All five exist in every suite, as a no-op when there is nothing to do, so the same sequence works everywhere. A suite may have any other tasks it likes.

`bench:start` tears the suite down even when a step fails or the run is interrupted. `KEEP=1` skips that teardown, to run again with `bench:rerun` or to look around.

`SCENARIO`, `ROWS` and `ROW_BYTES` say what to load, and they also label the result. Give `bench:rerun`, or a `bench:run` started by hand, the same values as the load. A run that is given other values is labelled with those: the helper notices when a pipeline that drained its source did not count the rows it was labelled with, and adds a warning to the result.

### The shared include

Each suite includes [`taskfiles/bench-suite.yml`](../../../taskfiles/bench-suite.yml) with `flatten: true`. It defines `bench:start` and `bench:rerun` once, and three internal tasks a suite's `bench:run` calls:

| Task | Variables | Does |
|---|---|---|
| `bench:connect` | `CONFIG`, optional `ARGS` | Runs `bench:build-connect`, then runs the binary on the config, under the helper. The build is not part of the measured run, and `CORES` limits the pipeline only. |
| `bench:build-connect` | none | Builds Redpanda Connect from this checkout into `target/bench/bin/`. Does nothing when `BIN` is set. |
| `bench:measure` | `CMD` | Runs any command that logs `benchmark` processor stats, under the helper. A command that starts Connect itself finds the binary in `BENCH_CONNECT_BIN`, and must set `GOMAXPROCS` to `BENCH_CORES` for it when that is not empty. |

A minimal suite Taskfile:

```yaml
version: '3'

includes:
  std:
    taskfile: ../../../../taskfiles/bench-suite.yml
    flatten: true

vars:
  SCENARIO: '{{.SCENARIO | default "snapshot"}}'
  ROWS: '{{.ROWS | default "150000"}}'
  BATCH: '{{.BATCH | default "1000"}}'

env:
  BENCH_VAR_BATCH: '{{.BATCH}}'

tasks:
  bench:up: ...
  bench:load: ...
  bench:reset: ...
  bench:down: ...
  bench:run:
    cmds:
      - task: bench:connect
        vars: {CONFIG: ./benchmark_config.yaml}
```

### Variables

Every suite accepts these, and ignores the ones that do not apply to it.

| Variable | Meaning |
|---|---|
| `SCENARIO` | Which scenario to load and run. Default: the first one in the manifest. |
| `ROWS` | Rows to load: the scenario's total across its tables. Default: the scenario's own number. |
| `ROW_BYTES` | Approximate size of a row. Default: the scenario's own number. |
| `CORES` | Sets `GOMAXPROCS` for the pipeline. Default: unset. |
| `BIN` | Absolute path of the Redpanda Connect binary to measure. Default: a build of this checkout. |
| `IDLE_TIMEOUT` | How long without a message ends the run. Default `30s`. |
| `KEEP` | When set, `bench:start` skips the teardown. |

The suite's Taskfile is the one place that holds defaults, so a task run by hand behaves like the one-liner:

- It declares `SCENARIO`, and `ROWS` and `ROW_BYTES` where it can honour them, as top-level variables with their defaults. A default may depend on the scenario.
- A scenario is a name the suite's tasks act on. The Taskfile owns what it does (which table, which config, which flags); the manifest names and describes it.
- A knob of the suite itself, such as `BATCH`, is recorded with the result when the Taskfile exports it in its top-level `env` block as `BENCH_VAR_<NAME>`. The pipeline config can read the same variable, for example `count: ${BENCH_VAR_BATCH:1000}`.

From the repository root the standard variables are passed with `SUITE`, and a suite's own knobs go after `--`:

```bash
task bench:start SUITE=postgres_cdc SCENARIO=snapshot-narrow CORES=4 -- BATCH=5000
```

Inside the suite's directory everything is a plain variable: `task bench:start CORES=4 BATCH=5000`.

### Measuring another version

`BIN` runs a binary that was built or downloaded elsewhere, so a suite can measure a version that does not contain it.
The version must know every field of the suite's pipeline config.

The result then names that binary in `connect_version` and `build_sha`.
A local build has its commit in its build information.
A released binary has only its version, so its `build_sha` is empty.
A binary that says neither gives a warning, and its result cannot be recorded.

One run measures one binary.
To compare two versions, load once, run each version several times with `bench:rerun`, change which one goes first, and compare the medians with their ranges.
Results from two machines do not compare.

### How a run stops

Most suites read a source that never ends. The pipeline's input is therefore wrapped in `read_until` with an idle timeout:

```yaml
input:
  read_until:
    idle_timeout: ${BENCH_IDLE_TIMEOUT:30s}
    input:
      postgres_cdc: ...
```

When no message has arrived for that long, Connect shuts down cleanly and the `benchmark` processor logs its total. The idle timer runs from start-up, not from the first message: a source that is slow to produce its first message needs a larger `IDLE_TIMEOUT` default in its Taskfile.

The helper also interrupts a run that outlasts the scenario's `max_duration` (ten minutes when the manifest does not say).

A pipeline that cannot be wrapped can be stopped from outside instead: with `IDLE_SAMPLES=5` the helper interrupts it once it has seen messages and then five samples in a row without one. A suite sets either default, `IDLE_TIMEOUT` or `IDLE_SAMPLES`, as a top-level variable of its own Taskfile.

Every pipeline has a [`benchmark` processor](https://docs.redpanda.com/redpanda-connect/components/processors/benchmark/) with `interval: 1s` and `count_bytes: true`. Its `rolling stats` lines are the samples and its `total stats` line, logged at shutdown, is the total. Either log format works.

A suite that writes somewhere (an output, or a pipeline into Kafka) counts what reached the destination as well, since the `benchmark` processor only sees what the pipeline processed. It sets `VERIFY`, a top-level variable of its Taskfile, to a shell command that prints that count, for example `VERIFY: 'docker exec mysql mysql -N -e "SELECT COUNT(*) FROM bench_events"'`. After an `ok` run the helper runs it in the suite's directory, records the count as `delivered`, and warns when it is not `messages`, the number the pipeline processed. When the pipeline drained its source, `messages` is itself checked against `dataset.rows` (see `warnings`), so a run that stopped at `max_duration` is compared with what it processed, not with what was loaded. `bench:reset` must then also empty the destination.

A scenario that must write while the pipeline reads (CDC streaming where the pipeline starts first) starts its writer from inside `bench:run`. The contract only asks that `bench:run` exits by itself and logs its stats.

### Metrics of the suite itself

Throughput is not the point of every suite.
A suite that measures something else, such as latency, writes it as JSON to `metrics.json` in the directory `BENCH_OUT_DIR`, before its `bench:run` command exits.
The helper copies it into the result as `metrics`, so `bench:record` keeps it.
A suite can create the file empty when it starts. A run that is stopped before the metrics are written then has a warning.
The suite owns the shape and describes it in its README.
See the stream scenarios of the [Oracle suite](../../../internal/impl/oracledb/bench/README.md#streaming) for an example.

The pipeline still needs the `benchmark` processor: a run without samples is not a measurement.

### The manifest

```yaml
name: postgres_cdc              # unique, used on the command line
component: postgres_cdc         # the connector under test, by its config name
kind: input                     # input, output, processor, cache, pipeline or comparison
summary: Snapshot read throughput of postgres_cdc on PostgreSQL 16 in Docker
results: docs/benchmark-results/postgres.md   # optional, where past runs are described
requires:
  tools: [docker, go, psql]     # looked up on PATH; docker also checks the daemon
  env: ["REDPANDA_LICENSE_FILEPATH|REDPANDA_LICENSE"]   # optional; A|B means either
  ports: [5432]                 # optional; must be free before bench:up
  arch: [arm64, amd64]          # optional; the host must be one of these
  notes: Free text for what cannot be checked (retention windows, an account).
scenarios:                      # at least one; the first is the default
  - name: snapshot-wide
    description: 150k rows of about 650 KB from the users table
    max_duration: 30m           # optional, default 10m
```

Unknown keys are rejected. `bench:start` checks `requires` before it starts anything and prints one `missing:` line for each thing the host lacks.

A suite that measures another engine (Kafka Connect, Debezium) does it some other way than the `benchmark` processor. It gets a manifest with `kind: comparison`, which needs only `name`, `summary` and a README: it is listed, and is run by hand.

## The result document

Each run writes `result.json` and `run.log` to `target/bench/<suite>/<scenario>/<timestamp>/`, which is git-ignored. The helper prints the result, without its samples, when the run ends, and exits non-zero unless the status is `ok`.

```json
{
  "schema_version": 1,
  "suite": "aws_dynamodb_cdc",
  "component": "aws_dynamodb_cdc",
  "scenario": "streams",
  "status": "ok",
  "connect_version": "v4.99.0-12-g0123abc",
  "build_sha": "0123abc0123abc0123abc0123abc0123abc0123a",
  "git_dirty": false,
  "started_at": "2026-12-02T16:53:56Z",
  "finished_at": "2026-12-02T16:54:40Z",
  "duration_seconds": 43.7,
  "stop_reason": "exited",
  "host": {"os": "darwin", "arch": "arm64", "cpus": 14, "go_version": "go1.27.4"},
  "dataset": {"rows": 450000},
  "env": {"gomaxprocs": 4},
  "vars": {"cores": "4", "idle_timeout": "30s"},
  "messages": 450000,
  "summary": {
    "samples": 5,
    "median_mb_s": 237.2, "p5_mb_s": 54.1, "p95_mb_s": 256.7, "peak_mb_s": 256.7, "mean_mb_s": 186.3,
    "median_msg_s": 114500, "p5_msg_s": 26070, "p95_msg_s": 124000, "peak_msg_s": 124000, "mean_msg_s": 90000
  },
  "total": {"msg_per_sec": 10227.2, "mb_per_sec": 21.2},
  "samples": [{"t": 0, "msg_per_sec": 0, "mb_per_sec": 0}],
  "result_path": "target/bench/aws_dynamodb_cdc/streams/20261202T165356Z/result.json",
  "log_path": "target/bench/aws_dynamodb_cdc/streams/20261202T165356Z/run.log"
}
```

The values above are an illustration of the shape, not a measurement.

| Field | Meaning |
|---|---|
| `status` | `ok`: messages were measured. `no_samples`: the run logged no sample with messages. `failed`: the pipeline failed or the run was interrupted, see `error`. |
| `stop_reason` | Why the run ended: `exited` (the pipeline stopped by itself), `idle`, `max_duration` or `interrupted`. |
| `connect_version`, `build_sha`, `git_dirty` | The tree that was measured: `git describe`, the commit, and whether tracked files had uncommitted changes. With `BIN`, the version and the commit of that binary, and `git_dirty` is set when the binary or this checkout had uncommitted changes. |
| `warnings` | Present when an `ok` result may not mean what its labels say. There are five: the pipeline drained its source but `messages` is not `dataset.rows`, which happens when a run is given another `SCENARIO` or `ROWS` than the load; the `VERIFY` count is not `messages`; that count could not be read; the binary in `BIN` does not say which version it is; or the `metrics.json` of the suite could not be read. A result with a warning cannot be recorded. |
| `started_at`, `finished_at`, `duration_seconds` | The run of the pipeline only, without setup, the build of Connect, and teardown. It includes the idle timeout at the end. |
| `dataset` | The effective `ROWS` and `ROW_BYTES` of the run. Left out for a suite that has neither. |
| `env` | `gomaxprocs` (from `CORES`, else `GOMAXPROCS`, else the CPU count) and `gomemlimit` when `GOMEMLIMIT` is set. |
| `vars` | The suite's own knobs, from its `BENCH_VAR_*` exports, with `cores` and `idle_timeout`. |
| `messages` | The sum of the one-second samples: the number of messages the pipeline processed. |
| `delivered` | What the suite's `VERIFY` command counted at the destination after the run. Left out for a suite without one, and when the count failed. |
| `metrics` | What the suite measured itself, from its `metrics.json`. Left out for a suite that writes none. |
| `samples` | One entry per `rolling stats` line. `t` is the index of the sample, which is seconds with the required `interval: 1s`. |
| `summary` | Aggregates over the **active window**: the samples from the first to the last one that saw messages. Warm-up and the idle tail are left out, a stall in the middle is not. `samples` is the size of that window. |
| `total` | The lifetime average the processor logs at shutdown. It includes warm-up and the idle timeout, so it is much lower than the summary. Absent when the pipeline was killed before it logged it. |

All `mb` figures are decimal megabytes (1 MB = 1,000,000 bytes), the unit the `benchmark` processor logs. The `summary` and `samples` field names and the percentile method are those of the AWS harness in [`benchmarking/aws`](../../../benchmarking/aws/README.md), and `connect_version` and `build_sha` are named as in its catalogue, so a reader of one result reads the other.

Adding a field does not change `schema_version`. Renaming or removing one does.

Compare `summary.median_msg_s` between runs, not `peak` or `total`, unless the suite has `metrics` and says to compare those. A run with a `summary.samples` of a few seconds is too short to compare: load more data with `ROWS`.

### Keeping a result in git

```bash
task bench:record SUITE=aws_dynamodb_cdc      # the latest ok result of the default scenario
```

copies the result, without its samples, to `docs/benchmark-results/data/<suite>/<date>-<scenario>.json`. A result measured on a tree with uncommitted changes is refused, because its `build_sha` does not say what ran: commit first, then run and record. The markdown files in `docs/benchmark-results/` stay for the prose: what changed, what limits the number.

## Migrating a suite

1. Name the Taskfile `Taskfile.yaml` and add the include of `taskfiles/bench-suite.yml` with `flatten: true`.
2. Write the five `bench:*` tasks. `bench:down` must succeed when nothing is up, and `bench:load` must leave the same data however many times it runs.
3. Declare `SCENARIO`, and `ROWS` and `ROW_BYTES` if the loader can honour them, as top-level variables. Export the suite's knobs as `BENCH_VAR_<NAME>`.
4. Give the pipeline the `benchmark` processor and the `read_until` wrap, and make `bench:run` call `bench:connect`.
5. Add `bench.yaml`.
6. `task bench:check`, then `task bench:start SUITE=<name> ROWS=<a small number>` and read `result.json`: `status` is `ok` and `messages` is the number of rows loaded.

`TestRepositorySuites` runs the same validation as `task bench:check` in the unit tests, so a manifest that drifts from its Taskfile fails CI.

## The helper's commands

The tasks above call these. They can be run directly with `go run ./cmd/tools/bench <command>`.

| Command | Does |
|---|---|
| `list [--json] [suite]` | Lists every suite: the ones that follow the contract, the comparison suites, and the ones still to migrate with what they lack. With a suite, prints its summary, what it needs, its notes, and each scenario with its description. |
| `check` | Fails when a suite with a manifest does not follow the contract. |
| `dir <suite>` | Prints the directory of a suite. |
| `preflight [--scenario NAME] [--skip-ports] [--binary PATH] <suite-or-dir>` | Checks the suite, the scenario, the prerequisites and the binary to measure. |
| `measure --suite DIR [--scenario NAME] [--out DIR] [--max-duration D] [--idle-samples N] [--binary PATH] -- <command>` | Runs the command in the suite's directory and writes `result.json` and `run.log`. |
| `save [--scenario NAME] [--allow-dirty] <suite>` | Records the latest ok result under `docs/benchmark-results/data`. |
| `parse [--samples]` | Reads a Connect log on stdin and prints its throughput as JSON, for a log captured by hand. |

The shared include was written and tested with Task 3.53.1. It needs a Task version that supports `flatten` on includes.
