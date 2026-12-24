# Oracle CDC Benchmark

Snapshot throughput and streaming latency of the `oracledb_cdc` input on Oracle Database Free in Docker, with an optional Debezium comparison.

The benchmarks follow the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../cmd/tools/bench/README.md): the same `bench:*` tasks as every other suite, and a `result.json` for each run. See [`docs/benchmark-results/oracledb-cdc.md`](../../../../docs/benchmark-results/oracledb-cdc.md) for past results.

## Prerequisites

- Docker and Go.
- An Oracle container registry account. Accept the terms at https://container-registry.oracle.com, then `docker login container-registry.oracle.com` once, before the first pull.
- An enterprise license: `oracledb_cdc` does not start without one. Set `REDPANDA_LICENSE_FILEPATH` (or `REDPANDA_LICENSE`).
- Port 1521 free.

`task bench:start` checks the tools, the license and the port before it starts anything.

## Running

From the repository root:

```bash
task bench:start SUITE=oracledb_cdc                              # users: 10M small rows
task bench:start SUITE=oracledb_cdc SCENARIO=snapshot-wide       # cart: 3M rows of about 1 KB
task bench:start SUITE=oracledb_cdc SCENARIO=stream-held-commit  # latency while a transaction stays open
```

or from this directory:

```bash
task bench:start SCENARIO=snapshot-wide ROWS=500000 ROW_BYTES=4000 CORES=4
```

The scenarios that start with `stream` are described in [Streaming](#streaming). The rest of this section is about the snapshot scenarios.

Each run starts Oracle Database Free, enables ARCHIVELOG mode, creates the `TESTPDB` pluggable database with its tables and the CDB common users, loads the scenario's table, snapshots it in CDB mode until the input goes idle, writes the result, and removes the container. Starting Oracle takes about 30 seconds.

| Scenario | Table | Default `ROWS` | Default `ROW_BYTES` | Load time |
|---|---|---|---|---|
| `snapshot-narrow` (default) | `users` | 10,000,000 | (no sized column, about 270 B a row) | about 1 minute |
| `snapshot-wide` | `cart` | 3,000,000 | 1,000 (about 1.2 KB a row) | about 2 minutes |

| Variable | Meaning |
|---|---|
| `ROWS` | Rows to load. `ROWS=10000` is a quick check that the suite works, but a run of a few seconds is too short to compare. |
| `ROW_BYTES` | Length of the `info` column of `cart`, up to 4,000 (the limit of `RPAD` in Oracle SQL); `bench:load` refuses more. Ignored by `snapshot-narrow`. |
| `CORES` | Sets `GOMAXPROCS` (omit for unbounded). |
| `BATCH` | Sets `snapshot_max_batch_size` (default 160,000). Recorded with the result. |
| `CONTAINER`, `PORT` | The container name and host port (default `oracledb`, 1521), to keep several datasets side by side. See below. |
| `KEEP` | `KEEP=1` leaves Oracle up and loaded after the run. |

Oracle Database Free holds at most 12 GB of user data. `info` is an `NCLOB`, stored at 2 bytes a character, so `snapshot-wide` holds about `ROWS` times `ROW_BYTES` times 2 bytes, and an `info` longer than about 2,000 characters is stored out of the row, in chunks of at least 8 KB. Lower `ROWS` when you raise `ROW_BYTES`: 500,000 rows of 4,000 characters is about 4 GB, with about 4.8 GB of archived redo, and takes about 6 minutes to load. The database runs in ARCHIVELOG mode, as LogMiner needs, so every row loaded is also written to the archived redo logs, in a recovery area capped at 20 GB: 3M `cart` rows of 1 KB write about 9.4 GB of it. The lite image has no RMAN to delete them, so `bench:load` refuses to start once the recovery area is more than 40% full. Run `task bench:up` for a fresh database (`bench:start` always does).

To run again on the same data, without reloading:

```bash
task bench:start SUITE=oracledb_cdc KEEP=1
task bench:rerun SUITE=oracledb_cdc
task -d internal/impl/oracledb/bench bench:down
```

Two datasets can live side by side in two containers, for example `CONTAINER=oracledb-big PORT=1533`, with the tasks run one at a time from this directory (`bench:up`, `bench:load`, `bench:rerun`). `bench:start` checks that port 1521 is free whatever `PORT` says, so it needs the default container down. From the repository root, `PORT` and `CONTAINER` are suite knobs and go after `--`: `task bench:rerun SUITE=oracledb_cdc -- PORT=1533 CONTAINER=oracledb-big`.

The tasks can also be run one at a time from this directory: `bench:up`, `bench:load`, `bench:reset`, `bench:run`, `bench:down`. `bench:load` empties the three tables first, so it leaves the same data however many times it runs (`APPEND=1` keeps what is there).

## How a run is measured

`benchmark_config.yaml` snapshots the tables in `snapshot_and_stream` mode, wrapped in `read_until` with an idle timeout, and drops the messages. Once the snapshot is done the input streams from LogMiner, sees no changes, and `read_until` ends the run after `IDLE_TIMEOUT` (30 seconds by default). `snapshot_only` would end the input right after the last row, before the `benchmark` processor samples the last second, and the result would count fewer messages than were read.

`bench:reset` drops the SCN checkpoint in `C##RPCN.CDC_CHECKPOINT_TESTPDB`, so the next run snapshots again.

## PDB mode

The suite connects through the CDB root. To connect to the `TESTPDB` service directly:

1. In `benchmark_config.yaml`, use the commented-out `TESTPDB` `connection_string` and remove `pdb_name`. The CDB common users that `bench:up` creates are simply unused.
2. Between runs, also drop the PDB checkpoint cache, since `bench:reset` only drops the CDB one:

   ```bash
   task sqlcl:pdb:drop-cache
   ```

## Streaming

The stream scenarios measure how long a committed row takes to leave the pipeline, and check that every row arrives.
A driver in `streaming/` writes the load and receives the rows from the pipeline.

```bash
task bench:stream BIN=/path/to/redpanda-connect
```

This starts Oracle, runs the three scenarios, and removes Oracle.
Without `BIN`, it builds and measures this checkout.
It takes about 5 minutes.

| Scenario | Load |
|---|---|
| `stream-steady` | Single-row commits, no open transaction |
| `stream-held-commit` | The same, with one transaction held open and then committed |
| `stream-held-rollback` | The same, with one transaction held open and then rolled back |

Every scenario commits up to 100 rows a second to a captured table, and writes 40 MB/s of redo from a table that is not captured.

| Variable | Meaning |
|---|---|
| `BIN` | The binary to measure, as an absolute path. It works from v4.115.7. |
| `HOLD` | Seconds that a scenario runs, and that its transaction stays open. Default 45. |
| `REDO` | Target MB/s of redo. Default 40. |
| `KEEP` | With `bench:stream`, `KEEP=1` uses the Oracle that is up, and leaves it up. |

The numbers are in `metrics` in `result.json`. The throughput in `summary` says nothing here, because the load has a fixed rate.

`metrics.performance`:

- `latency_seconds`: the time from the COMMIT of a single row until that row leaves the pipeline.
- `held_latency_seconds`: the same for the rows of the held transaction.
- `latency_p99_per_5s`: how the latency changes during the run.
- `load`: the row rate and the redo rate that the writer reached.
- `mining`: the LogMiner windows, how much redo they read, and how much of it an earlier window had already read.

`metrics.correctness` counts the rows that were lost, wrong, delivered without a COMMIT, or duplicated.
Zero lost rows means that this load lost no rows. Some losses need an exact moment, such as a window that ends inside a wide row. Integration tests cover those.

`connect.log`, next to `result.json`, is the full debug log of the binary.

To compare two versions, start Oracle once and run each version several times on it, in alternating order:

```bash
task bench:stream KEEP=1 BIN=/path/to/old
task bench:stream KEEP=1 BIN=/path/to/new
task bench:down
```

After several stream runs, `bench:load` refuses to load a snapshot scenario into the same database, because Oracle still counts the redo that `bench:reset` deleted. Use `bench:start`, which starts a fresh one.

Check that `load` agrees between the versions. If it does not, the latencies do not compare. Then compare the medians, with the range of the runs next to them.

## Streaming throughput

To benchmark the throughput of LogMiner streaming instead of the snapshot, set `snapshot_mode` in `benchmark_config.yaml` to `none`, start the suite with `task bench:up`, start Redpanda Connect with `task bench:run ROWS=1000000`, then load the data from a second terminal with `task bench:load APPEND=1 ROWS=1000000`, so the inserts are streamed as they are committed. Give both commands the same `ROWS`: the run is labelled with it, and a result whose message count differs from its labelled rows gets a warning and cannot be recorded. LogMiner streams far slower than the snapshot reads, so keep `ROWS` small enough to finish within the scenario's `max_duration` (5 minutes); a run stopped at `max_duration` counts only what it saw. Raise `IDLE_TIMEOUT` if the load takes longer than 30 seconds to start.

## Debezium comparison

`docker-compose.debezium.yaml` runs Debezium Server and Kafka against an Oracle database already running, with its configuration in `debezium-conf/`, and `benchmark_config_debezium.yaml` is the matching Redpanda Connect pipeline. They predate the suite contract and are run by hand, from the comments in those files and the `debezium:*` tasks. They still point at the earlier Oracle XE setup, and have not been checked against this suite's database.

## Recording results

`task bench:record SUITE=oracledb_cdc` keeps the latest `ok` result in `docs/benchmark-results/data/oracledb_cdc/`. Describe what changed and what limits the number in a new dated section of [`docs/benchmark-results/oracledb-cdc.md`](../../../../docs/benchmark-results/oracledb-cdc.md). See [`docs/benchmarking.md`](../../../../docs/benchmarking.md) for the full guide.
