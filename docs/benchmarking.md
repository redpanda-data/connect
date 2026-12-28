# Benchmarking Redpanda Connect Components

This document describes how to benchmark Redpanda Connect connectors — the standard approach, the tools involved, and how to record and report results.

## Overview

Each connector that needs benchmarking gets a self-contained `bench/` directory inside its implementation package (e.g. `internal/impl/<component>/bench/`). The benchmark suite should be fully reproducible from a single `task` invocation and should measure throughput of the connector under realistic conditions.

The general approach:

1. Stand up the external dependency (database, message broker, etc.) in Docker
2. Generate a realistic dataset
3. Run Redpanda Connect with the connector configured, using the built-in `benchmark` processor to measure throughput
4. Record results (msg/sec, MB/sec) in the PR description and under `docs/benchmark-results/`

Every suite is run the same way. This is the **suite contract**, and it is what lets a person or an agent run a benchmark without reading the suite first:

```bash
task bench:list                               # every suite, what it needs, its scenarios
task bench:start SUITE=aws_dynamodb_cdc       # up, load, reset, run, down; writes result.json
task bench:start SUITE=postgres_cdc SCENARIO=snapshot-narrow ROWS=10000
task bench:start SUITE=postgres_cdc BIN=/path/to/redpanda-connect   # measure another version
task bench:check                              # suites follow the contract
```

The contract, the manifest and the result document are specified in [`cmd/tools/bench/README.md`](../cmd/tools/bench/README.md). This guide explains how to build a suite that follows it. Suites written before the contract are being migrated one at a time; `task bench:list` shows which ones are still run by hand from their README.

## Real-Endpoint Benchmarks and Soaks (AWS)

The local Docker path above is the first phase. The second phase — real
endpoints on dedicated AWS infrastructure, including sustained soak runs
with CloudWatch alarms and a rolling regression baseline — lives in
[`benchmarking/aws/`](../benchmarking/aws/README.md):

- [`benchmarking/aws/README.md`](../benchmarking/aws/README.md) — the
  runner, scenarios, one-command sweeps (`task aws:bench`), and cost
  controls.
- [`benchmarking/aws/SOAK.md`](../benchmarking/aws/SOAK.md) — nightly and
  PR-comparison soaks (`/soak`), alerting, and how to add a scenario.

AWS results land in the auto-managed section of
[`docs/benchmark-results/SUMMARY.md`](benchmark-results/SUMMARY.md)
(regenerate with `task aws:summary`).

## Directory Structure

Place benchmarking files in `internal/impl/<component>/bench/`:

```
internal/impl/<component>/bench/
├── README.md                # How to run, prerequisites, expected output
├── Taskfile.yaml            # The bench:* tasks of the suite contract
├── bench.yaml               # Manifest: what the suite is, what it needs, its scenarios
├── benchmark_config.yaml    # Redpanda Connect pipeline config
├── docker-compose.yml       # (optional) Multi-service setups
├── create.sql               # (optional) Schema creation scripts
├── users.sql                # (optional) Data generation scripts
└── main.go                  # (optional) Programmatic data seeding
```

## Step-by-Step Guide

### 1. Set Up the External Dependency

Use Docker to run the service locally. Define tasks in `Taskfile.yaml` for starting, stopping, and managing the container. Use the same image that production would use — avoid "lite" or "local" variants unless that's the only option (e.g. DynamoDB Local), and document the limitation.

```yaml
version: '3'

# bench:start and bench:rerun come from this include.
includes:
  std:
    taskfile: ../../../../taskfiles/bench-suite.yml
    flatten: true

vars:
  SCENARIO: '{{.SCENARIO | default "snapshot"}}'

tasks:
  bench:up:
    desc: Start the service and create the schema
    cmds:
      - task: bench:down
      - |
        docker run -d \
          --name <service-name> \
          -p <host-port>:<container-port> \
          -e <ENV_VARS> \
          <image>
      - task: create

  bench:down:
    desc: Stop and remove the service
    # Quiet and successful when the container does not exist.
    cmd: docker rm -fv <service-name> >/dev/null 2>&1 || true

  service:logs:
    cmd: docker logs -f <service-name>
```

`bench:up` and `bench:down` are two of the five tasks every suite has: `bench:up`, `bench:load`, `bench:reset`, `bench:run` and `bench:down`. The number of `../` in the include depends on how deep the suite is; `task bench:check` fails when it is wrong.

For benchmarks involving multiple services (e.g. source and destination clusters), use a `docker-compose.yml` instead.

**Reproducibility controls** — For consistent results across runs, pin resources in your docker-compose:

- **CPU pinning** (`cpuset`) — Prevents OS scheduling noise. Assign dedicated cores to each container so they don't compete.
- **Memory limits** (`mem_limit`) — Prevents the OOM killer and keeps conditions consistent.
- **Go runtime tuning** — Set `GOMAXPROCS` and `GOMEMLIMIT` on Connect containers to control goroutine scheduling and GC pressure.

See the [migrator benchmark](../internal/impl/redpanda/migrator/bench/docker-compose.yml) for an example that pins source, destination, loader, and migrator to separate CPU sets:

```yaml
  migrator:
    environment:
      GOMAXPROCS: "3"
      GOMEMLIMIT: "3GiB"
    cpuset: "5,6,7"
    mem_limit: 3500M
```

### 2. Generate Test Data

**Dataset design** — Use multiple tables with different schemas (e.g. users, products, orders) rather than one giant table. This is more realistic and matters for CDC connectors where per-table parallelism is a factor. Use realistic row sizes (1-2KB is typical).

**Make the size a variable.** `bench:load` loads the data, and takes the amount from two standard variables: `ROWS` (rows to load) and `ROW_BYTES` (approximate size of a row), where the loader can honour them. Declare both at the top of the Taskfile with the suite's usual size as the default, and pass them to the script or the seeder. A quick run to check that a suite still works is then `task bench:start ROWS=10000`, and a run with heavy rows is the same command with another `ROW_BYTES`. `bench:load` must leave the same data however many times it runs: empty the tables first.

There are three approaches depending on the connector:

**SQL scripts** — For database connectors, write SQL scripts that generate bulk data. Use stored procedures with loops for large datasets:

```sql
-- Example: generate 500,000 rows
DECLARE @i INT = 0;
WHILE @i < 500000
BEGIN
    INSERT INTO users (name, email, created_at)
    VALUES (CONCAT('user-', @i), CONCAT('user', @i, '@example.com'), GETDATE());
    SET @i = @i + 1;
END
```

Call the scripts from `bench:load`. The [Postgres suite](../internal/impl/postgresql/bench/Taskfile.yaml) passes the size as `psql` variables:

```yaml
vars:
  ROWS: '{{.ROWS | default "150000"}}'
  ROW_BYTES: '{{.ROW_BYTES | default "1500"}}'

tasks:
  bench:load:
    desc: Empty the tables and load ROWS rows of about ROW_BYTES
    cmds:
      - psql {{.DSN}} -c "TRUNCATE users;"
      - psql {{.DSN}} -v ON_ERROR_STOP=1 -v rows={{.ROWS}} -v row_bytes={{.ROW_BYTES}} -f users.sql
```

**Go seeder program** — For services with native Go SDKs (e.g. DynamoDB), write a `main.go` that seeds data using concurrent workers. Use `BatchWriteItem` or equivalent bulk APIs for speed. See the [DynamoDB benchmark](../internal/impl/aws/dynamodb/bench/main.go) for a reference implementation using 16 concurrent workers to insert 450k items.

**Bloblang `generate` input** — For benchmarks that just need raw message throughput (e.g. migrator benchmarks), use a Redpanda Connect config with `generate` input:

```yaml
input:
  generate:
    interval: ""          # As fast as possible
    count: 30_000_000
    batch_size: 1_000
    mapping: |
      root = "<your payload here>"
```

### 3. Configure the Benchmark Pipeline

Create `benchmark_config.yaml` — a Redpanda Connect config that reads from the connector under test and sinks to `drop: {}` (discard output). The key element is the **`benchmark` processor** which logs rolling throughput statistics:

```yaml
http:
  debug_endpoints: true    # Required for profiling

input:
  read_until:              # Ends the run once the source is drained
    idle_timeout: ${BENCH_IDLE_TIMEOUT:30s}
    input:
      <your_connector>:
        # connector-specific config
        batching:
          count: 1000      # Tune batch size for throughput

output:
  processors:
    - benchmark:
        interval: 1s       # How often to log stats
        count_bytes: true   # Report MB/sec in addition to msg/sec
  drop: {}                  # Discard output — we only care about read throughput

logger:
  level: INFO

metrics:
  prometheus:
    add_process_metrics: true
    add_go_metrics: true
```

Key configuration points:

- **`read_until` with `idle_timeout`**: most sources never end, so without it the pipeline runs until someone presses Ctrl-C. With it, Connect shuts down once no message has arrived for the timeout, and the `benchmark` processor logs its total. The wrap was measured on the DynamoDB and Postgres suites and has no measurable cost (see their results files, 2026-12-02). The timer runs from start-up: a source that is slow to produce its first message needs a larger `IDLE_TIMEOUT` default in its Taskfile.
- **`interval: 1s` and `count_bytes: true`** on the `benchmark` processor are required: the result document is built from its one-second samples.
- **`http.debug_endpoints: true`** — Exposes pprof endpoints at `localhost:4195` for CPU/memory/blocking profiling
- **`benchmark` processor** — Logs `msg/sec` and `bytes/sec` at the configured interval
- **`drop: {}`** — Eliminates output overhead so you measure only input throughput
- **Prometheus metrics** — Enables process and Go runtime metrics for monitoring via Grafana

**Batch size tuning** — The `batching.count` parameter has a significant impact on throughput and varies widely across connectors. Existing benchmarks range from 1,000 (SQL Server, DynamoDB) to 140,000 (Oracle CDC). Experiment with this value — too small means excessive per-batch overhead, too large means memory pressure and latency spikes. Document what you tested and what worked best.

**Docker image architecture** — On Apple Silicon (ARM), make sure you're using the correct image architecture. The migrator benchmark explicitly uses `redpandadata/connect:edge-arm64`. Running an x86 image under Rosetta/QEMU emulation will tank throughput numbers and produce misleading results.

### 4. Run the Benchmark

`bench:run` runs the pipeline. It calls `bench:connect`, a task of the shared include that runs Redpanda Connect from this checkout on a config, captures its log and writes the result. The suite does not spell out a path to `cmd/redpanda-connect`:

```yaml
  bench:run:
    desc: Run the pipeline until the source is drained, and write result.json
    cmds:
      - task: bench:connect
        vars:
          CONFIG: ./benchmark_config.yaml
```

A suite that writes somewhere (an output, or a pipeline into Kafka) also sets `VERIFY`, a top-level variable of its Taskfile, to a shell command that prints how many messages reached the destination. After the run the helper records that count and warns when it differs from what the pipeline processed, so lost or duplicated writes do not go unnoticed. `bench:reset` must then also empty the destination. See [How a run stops](../cmd/tools/bench/README.md#how-a-run-stops) for the details, and the [MySQL write suite](../internal/impl/mysql/bench/mysql-write/rpcn/Taskfile.yaml) for an example.

The whole sequence is then one command, from the suite's directory or from the repository root:

```bash
task bench:start                        # in the suite's directory
task bench:start SUITE=<suite name>     # from the repository root
```

`bench:start` checks the prerequisites declared in `bench.yaml`, then runs `bench:up`, `bench:load`, `bench:reset` and `bench:run`, and always finishes with `bench:down`, also when a step fails or the run is interrupted. `KEEP=1` leaves the suite up.

Or step by step:

```bash
task bench:up         # start the service and create the schema
task bench:load       # load the data
task bench:reset      # clear what a previous run left behind
task bench:run        # run the pipeline, write result.json
task bench:down       # remove everything
```

You should see rolling throughput logs:

```
INFO rolling stats: 101000 msg/sec, 135 MB/sec  @service=redpanda-connect ...
INFO rolling stats: 104000 msg/sec, 139 MB/sec  @service=redpanda-connect ...
```

### 5. Reset Between Runs

Most CDC connectors maintain a checkpoint/cursor. `bench:reset` clears it, and anything else a run leaves behind (replication slots, consumer groups), and keeps the data:

```yaml
  bench:reset:
    desc: Drop the checkpoint so the next run reads from the start
    cmd: <command to drop checkpoint table/cache>
```

To measure again on data that is already loaded, keep the suite up and use `bench:rerun`, which is `bench:reset` followed by `bench:run`:

```bash
task bench:start KEEP=1
task bench:rerun CORES=4
task bench:down
```

A suite's own tuning knob, such as a batch size, is a Taskfile variable that the suite exports as `BENCH_VAR_<NAME>` in its top-level `env` block. The config reads it (`count: ${BENCH_VAR_BATCH:1000}`) and the result records it.

### 6. Write the README

Every `bench/` directory must have a `README.md` that includes:

1. **Prerequisites** — tools to install (e.g. `brew install sqlcmd`, Docker, etc.)
2. **How to Run** — step-by-step commands
3. **Expected Output** — sample throughput logs so reviewers know what "good" looks like
4. **Notes** — any caveats (e.g. single-shard limitations, container resource constraints, data retention windows)

### 7. Write the Manifest

`bench.yaml` says what the suite is and what it needs, in a form that is checked before a run. A missing prerequisite then fails at once with a message that names it, not as "0 msg/sec" a minute later:

```yaml
name: widget_cdc                # unique, used as SUITE=
component: widget_cdc           # the connector under test
kind: input                     # input, output, processor, cache, pipeline or comparison
summary: Snapshot and streaming read throughput of widget_cdc on Widget 5 in Docker
results: docs/benchmark-results/widget-cdc.md
requires:
  tools: [docker, go, widgetcli]
  env: ["REDPANDA_LICENSE_FILEPATH|REDPANDA_LICENSE"]   # an enterprise connector
  ports: [5544]
  arch: [amd64]                 # when the image has no ARM build
  notes: Change tables are purged after 3 days.
scenarios:                      # the first is the default
  - name: snapshot
    description: Full snapshot of 1M rows of about 1.5 KB
  - name: streaming
    description: 1M inserts read from the change tables
    max_duration: 20m
```

Then run `task bench:check`. It fails when the manifest and the Taskfile disagree, and the same check runs in the unit tests. The full list of keys is in [`cmd/tools/bench/README.md`](../cmd/tools/bench/README.md).

A suite that measures another engine (Kafka Connect, Debezium) for comparison gets a manifest with `kind: comparison`, a `name` and a `summary`. It is listed and run by hand.

## Snapshot vs Streaming

Give each mode its own scenario in the manifest. A streaming scenario whose writes must happen while the pipeline reads starts its writer from inside `bench:run`.

For CDC connectors, benchmark **both modes separately** — they have very different performance characteristics:

- **Snapshot mode** — Reads the full current state of tables. Benefits from greater read concurrency and typically achieves higher throughput. Behaves similarly across SQL-based connectors since it's essentially a bulk `SELECT`. Oracle CDC snapshot hit ~140K msg/sec vs ~50K for streaming.
- **Streaming mode** — Reads change events from a log (CDC tables, LogMiner, DynamoDB Streams, etc.). Often single-threaded per table and constrained by the source system's change capture mechanism. This is the mode that matters most for production workloads.

Report both numbers. Snapshot throughput establishes a ceiling; streaming throughput is what customers will actually experience.

Throughput does not show how long a committed change takes to arrive.
A suite can add its own metrics, such as latency, to the result: see [Metrics of the suite itself](../cmd/tools/bench/README.md#metrics-of-the-suite-itself).

## Data Retention and Timing

Some source systems have retention windows for change data:

- **DynamoDB Streams** — 24 hour retention. Insert data and run the benchmark promptly.
- **Oracle LogMiner** — SCN windows and redo log retention. Configure RMAN archive log policies appropriately (see `rman_setup.rman` in the Oracle benchmark).
- **SQL Server CDC** — Cleanup jobs may purge change tables. Disable or extend the retention period for benchmarking.

Document any retention-related constraints in the benchmark README so others don't waste time debugging "0 msg/sec" output.

## Profiling

For deeper investigation, use the profiling tools in `resources/docker/profiling/`:

```bash
# Start Prometheus + Grafana monitoring stack
cd resources/docker/profiling
task up
# Grafana: http://localhost:3000
# Prometheus: http://localhost:9090

# Capture profiles (requires debug_endpoints: true in your config)
task profile:cpu    # 30s CPU profile
task profile:mem    # Memory heap profile
task profile:block  # Goroutine blocking profile

# View profiles in browser
task pprof:cpu
task pprof:mem
task pprof:block
```

For long-running profiling sessions, consider a streaming data generator that produces continuous load (see the migrator's `loader-streaming.yaml` which generates ~100MB/s indefinitely).

## Reporting Results

Record benchmark results **in the PR description**. Include:

- **Runtime environment** — laptop/VM specs, OS, Docker resource limits
- **Dataset** — row count, approximate size (e.g. "1.4KB × 21M rows = 24GB")
- **Throughput** — rolling stats output showing msg/sec and MB/sec
- **Profiling artifacts** — screenshots of Grafana dashboards, Go runtime metrics, memory profiles
- **Observations** — bottleneck analysis, what was tried to improve performance, comparison with other tools if relevant

### Bottleneck Analysis

Good benchmark PRs don't just report numbers — they investigate where the bottleneck is. Techniques used in past benchmarks:

- **Bypass the connector** — Use `sql_raw` input or a simpler input to rule out the connector's own code as the bottleneck vs the source system (done in the SQL Server CDC benchmark).
- **Check connection utilization** — Log `sql.DBStats` to see how many connections are actually in use. The SQL Server benchmark revealed only 1 of 100 connections was active, proving the bottleneck was single-threaded reads, not Connect.
- **Vary the environment** — Test against local Docker, native installs, and cloud-hosted instances (e.g. Azure SQL Premium) to isolate whether containerization overhead matters.
- **Parallelize across tables** — If the source is single-connection-bound per table, test with multiple tables to see if throughput scales linearly with connections.
- **Compare with competitors** — A quick run with Debezium or an equivalent tool establishes whether throughput limits are inherent to the protocol (e.g. Oracle LogMiner) or specific to Connect's implementation.

### The Result Document

Every run of a suite that follows the contract writes `result.json` and `run.log` under `target/bench/<suite>/<scenario>/<timestamp>/`, and prints the result when it ends. It holds the status, the commit that was measured, the host, the dataset, the knobs, the message count, and the throughput over the active window of the run:

```bash
task bench:start SUITE=aws_dynamodb_cdc
jq '{status, messages, median: .summary.median_msg_s, mb: .summary.median_mb_s}' \
  target/bench/aws_dynamodb_cdc/streams/*/result.json
```

- Check `status` first. `ok` means messages were measured, `no_samples` means the pipeline logged no stats (no `benchmark` processor, or no data), `failed` means the pipeline failed or was interrupted.
- Check `messages` against the rows you loaded. A snapshot of 10M rows that counts 10M messages read everything. When a suite says how many rows it loaded and the count differs, the result carries a `warnings` entry: the usual cause is a `bench:rerun` that was not given the `SCENARIO` and `ROWS` of the load.
- Compare `summary.median_msg_s` between runs, not the peak, and not `total`, which averages over the idle timeout as well.
- One run is not a comparison. On the Postgres suite, runs on the same data differ by about 10%, and the first run after a load is slower than the ones that follow. Take several.

The fields are described in [`cmd/tools/bench/README.md`](../cmd/tools/bench/README.md).

### Persisting Results to File

For post-hoc analysis, you can write benchmark output to a file instead of (or in addition to) dropping it:

```yaml
output:
  processors:
    - benchmark:
        interval: 1s
        count_bytes: true
  file:
    path: "./results.json"
    codec: lines
```

### Recording Results

In addition to the PR description, add or update a results file in [`docs/benchmark-results/`](benchmark-results/). Each connector gets its own file (e.g. `mssqlserver-cdc.md`). Append new runs as dated sections so we can track performance over time.

For a suite that follows the contract, also keep the result itself:

```bash
task bench:record SUITE=<suite name> [SCENARIO=<scenario>]
```

copies the latest `ok` result, without its samples, to `docs/benchmark-results/data/<suite>/<date>-<scenario>.json`. Commit it with the dated section, and link it from there. The JSON is what a later run is compared with; the section says what changed and what limits the number. A result measured on a tree with uncommitted changes is refused: commit, run, then record.

When adding a new result, include:
- Date and PR link
- Environment details (hardware, Docker config, resource limits)
- Dataset description (row count, row size, total size)
- Configuration highlights (batch size, parallelism, tuning parameters)
- Throughput table and raw log output
- Observations and bottleneck analysis

Example from the SQL Server CDC benchmark PR:

> Runtime: ~4m 30s
> Dataset: 1.4kb × 21,198,489 rows = 24.1GB
>
> ```
> INFO rolling stats: 101000 msg/sec, 135 MB/sec
> INFO rolling stats: 104000 msg/sec, 139 MB/sec
> INFO rolling stats: 103000 msg/sec, 138 MB/sec
> ```

## Existing Benchmarks

For a non-technical overview suitable for sales, marketing, and other non-engineering audiences, see the [Performance Summary](benchmark-results/SUMMARY.md).

The list of suites is not kept by hand any more. It is read from the tree:

```bash
task bench:list                 # a table
task bench:list -- <suite>      # one suite: its scenarios with their sizes, what it needs, its notes
task bench:list -- --json       # everything as JSON, for a script or an agent
```

It shows, for every suite, its name, the connector it measures, its scenarios, what it needs and where it lives. Comparison suites and suites that do not follow the contract yet are listed after the table, the latter with what they lack. Each suite's manifest points to its results file in [`docs/benchmark-results/`](benchmark-results/).

## Keeping Results Up to Date

Benchmark results go stale. Follow these practices to keep them current:

1. **When adding a new benchmark suite** — Create a corresponding results file in `docs/benchmark-results/`, name it in the `results` key of the suite's `bench.yaml`, and update `docs/benchmark-results/SUMMARY.md`.

2. **When modifying a connector's performance path** — Re-run the benchmark and append a new dated section to the results file. This includes changes to batching, buffering, connection handling, serialization, or any code that sits in the hot path.

3. **When re-running an existing benchmark** — Always append (don't replace) so we can track performance over time. Include the date, PR link, and what changed since the last run.

4. **During code review** — The `/review` skill includes a benchmarking check. It will flag PRs that add or modify `bench/` directories without a `bench.yaml`, the `bench:*` tasks and a passing `task bench:check`, PRs that do so without updating results files, and PRs that include throughput numbers in the description without recording them in `docs/benchmark-results/` (the dated section, and the result JSON for a suite that follows the contract). It will also note when performance-critical connector changes may warrant a benchmark re-run.

## Go Benchmark Tests

For unit-level benchmarks of internal components (serialization, conversion, etc.), use standard Go `testing.B` benchmarks in `*_test.go` files. Use `b.ReportMetric()` to report domain-specific metrics (e.g. spans/sec) and `b.ReportAllocs()` for allocation tracking:

```go
func BenchmarkConvert(b *testing.B) {
    // setup...
    b.ReportAllocs()
    for b.Loop() {
        // operation under test
    }
    b.ReportMetric(float64(itemCount)/b.Elapsed().Seconds(), "items/sec")
}
```

These are complementary to the integration-level benchmarks described above and are useful for isolating performance of specific code paths.
