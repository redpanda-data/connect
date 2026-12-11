# MySQL Benchmark Suites

This folder holds five benchmark suites. The three Redpanda Connect suites follow the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../cmd/tools/bench/README.md): the same `bench:*` tasks as every other suite, and a `result.json` for each run. The two comparison suites measure Kafka Connect and are run by hand.

| Folder | Suite | Measures |
|---|---|---|
| this folder | `mysql_cdc` | Snapshot read throughput of the `mysql_cdc` input, into `drop` |
| `mysql-read/rpcn/` | `mysql_cdc_kafka` | Snapshot of `mysql_cdc` into a Kafka topic |
| `mysql-read/debezium/` | `mysql_debezium_kafka_connect` | Debezium MySQL source on Kafka Connect, the comparison for `mysql_cdc_kafka` |
| `mysql-write/rpcn/` | `sql_insert_mysql` | `sql_insert` writing a Kafka topic into MySQL |
| `mysql-write/jdbc-sink/` | `mysql_jdbc_sink_kafka_connect` | Confluent JDBC sink on Kafka Connect, the comparison for `sql_insert_mysql` |

See [`docs/benchmark-results/mysql-cdc.md`](../../../../docs/benchmark-results/mysql-cdc.md) for past results. The rest of this README is about the `mysql_cdc` suite in this folder.

## Prerequisites

- Docker and Go. The MySQL client runs inside the container.
- An enterprise license: `mysql_cdc` does not start without one. Set `REDPANDA_LICENSE_FILEPATH` (or `REDPANDA_LICENSE`).
- Port 3306 free.

`task bench:start` checks the tools, the license and the port before it starts anything.

## Running

From the repository root:

```bash
task bench:start SUITE=mysql_cdc
```

or from this directory:

```bash
task bench:start ROWS=1000000 ROW_BYTES=2000 CORES=4
```

Each run starts MySQL 8.0 with the binlog enabled, creates the `users`, `products` and `cart` tables, loads `cart`, snapshots the three tables into `drop` until the input goes idle, writes the result, and removes the container. With no Kafka in the way, the number is the read ceiling of `mysql_cdc`.

| Scenario | Table | Default `ROWS` | Default `ROW_BYTES` | Load time |
|---|---|---|---|---|
| `snapshot` | `cart` | 10,000,000 | 500 (about 600 B a row as JSON) | about 80 seconds |

| Variable | Meaning |
|---|---|
| `ROWS` | Rows to load into `cart`. `ROWS=10000` is a quick check that the suite works, but a run of a few seconds is too short to compare. |
| `ROW_BYTES` | Length in characters of the `info` column (`TEXT`, at most 65,535 bytes). |
| `CORES` | Sets `GOMAXPROCS` (omit for unbounded). |
| `BATCH` | Sets `batching.count` of the input (default 1,000). Recorded with the result. |
| `CONTAINER`, `PORT` | The container name and host port (default `mysql-bench`, 3306), to keep several datasets side by side. See below. |
| `KEEP` | `KEEP=1` leaves MySQL up and loaded after the run. |

To run again on the same data, without reloading:

```bash
task bench:start SUITE=mysql_cdc KEEP=1
task bench:rerun SUITE=mysql_cdc
task -d internal/impl/mysql/bench bench:down
```

Two datasets can live side by side in two containers, for example `CONTAINER=mysql-bench-big PORT=3307`, with the tasks run one at a time from this directory (`bench:up`, `bench:load`, `bench:rerun`). `bench:start` checks that port 3306 is free whatever `PORT` says, so it needs the default container down. From the repository root, `PORT` and `CONTAINER` are suite knobs and go after `--`: `task bench:rerun SUITE=mysql_cdc -- PORT=3307 CONTAINER=mysql-bench-big`.

The tasks can also be run one at a time from this directory: `bench:up`, `bench:load`, `bench:reset`, `bench:run`, `bench:down`. `bench:load` truncates the three tables first, so it leaves the same data however many times it runs.

## How a run is measured

`benchmark_config.yaml` snapshots the tables with `stream_snapshot: true`, wrapped in `read_until` with an idle timeout, and drops the messages. Once the snapshot is done the input streams the binlog, sees no changes, and `read_until` ends the run after `IDLE_TIMEOUT` (30 seconds by default).

`bench:reset` empties the checkpoint directory (`/tmp/<CONTAINER>_checkpoint`), so the next run snapshots again.

## Benchmarking streaming

To benchmark the binlog stream instead of the snapshot, set `stream_snapshot` in `benchmark_config.yaml` to `false`, start the suite with `task bench:up` and clear the checkpoint with `task bench:reset` (it lives in `/tmp` and outlives the container), start Redpanda Connect with `task bench:run ROWS=1000000`, then load the data from a second terminal with `task bench:load ROWS=1000000`, within `IDLE_TIMEOUT` of the start, so the inserts are streamed as they are committed.

## Recording results

`task bench:record SUITE=mysql_cdc` keeps the latest `ok` result in `docs/benchmark-results/data/mysql_cdc/`. Describe what changed and what limits the number in a new dated section of [`docs/benchmark-results/mysql-cdc.md`](../../../../docs/benchmark-results/mysql-cdc.md). See [`docs/benchmarking.md`](../../../../docs/benchmarking.md) for the full guide.
