# Microsoft SQL Server CDC Benchmark

Stream throughput of the `microsoft_sql_server_cdc` input replaying the change tables of SQL Server 2025 in Docker.

The suite follows the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../cmd/tools/bench/README.md): the same `bench:*` tasks as every other suite, and a `result.json` for each run. See [`docs/benchmark-results/mssqlserver-cdc.md`](../../../../docs/benchmark-results/mssqlserver-cdc.md) for past results.

## Prerequisites

- Docker and Go. `sqlcmd` runs inside the container, so it does not need installing.
- An enterprise license: `microsoft_sql_server_cdc` does not start without one. Set `REDPANDA_LICENSE_FILEPATH` (or `REDPANDA_LICENSE`).
- Port 1433 free.

`task bench:start` checks the tools, the license and the port before it starts anything.

## Running

From the repository root:

```bash
task bench:start SUITE=microsoft_sql_server_cdc                          # cart: 2M rows of about 1.2 KB
task bench:start SUITE=microsoft_sql_server_cdc SCENARIO=stream-wide     # users: 150k rows of about 8 KB
```

or from this directory:

```bash
task bench:start SCENARIO=stream-wide ROWS=50000 CORES=4
```

Each run starts SQL Server 2025 with its agent, creates `testdb` with CDC enabled on its tables, loads the scenario's table, waits until the CDC capture job has copied every row into the table's change table, replays the change tables until the input goes idle, writes the result, and removes the container. Starting SQL Server takes about 20 seconds.

The image is `mcr.microsoft.com/mssql/server:2025-latest`, the one the integration tests use. It is amd64 only, so on Apple silicon it runs under emulation, and SQL Server is slower there than on an amd64 host.

| Scenario | Table | Default `ROWS` | Default `ROW_BYTES` | Load time |
|---|---|---|---|---|
| `stream-narrow` (default) | `cart` | 2,000,000 | 1,000 (about 1.2 KB a row) | about 70 seconds |
| `stream-wide` | `users` | 150,000 | 8,000 (about 8 KB a row) | about 95 seconds |

| Variable | Meaning |
|---|---|
| `ROWS` | Rows to load. `ROWS=10000` is a quick check that the suite works, but a run of a few seconds is too short to compare. |
| `ROW_BYTES` | Length in characters of the text column of the scenario's table: `info` of `cart`, `about` of `users`. Both are `NVARCHAR(MAX)`, stored at 2 bytes a character. |
| `CORES` | Sets `GOMAXPROCS` (omit for unbounded). |
| `BATCH` | Sets `batching.count` of the input (default 1,000). Recorded with the result. |
| `CONTAINER`, `PORT` | The container name and host port (default `mssqlserver`, 1433), to keep several datasets side by side. See below. |
| `KEEP` | `KEEP=1` leaves SQL Server up and loaded after the run. |
| `CAPTURE_TIMEOUT` | Seconds `bench:load` waits for the capture job to copy every row (default 600). Raise it for a large `ROWS`. |

The load times include the wait for the capture job. SQL Server stores the rows twice, in the table and in its change table, and the database grows to about 19 GB of Docker disk (10.6 GB of data, 7.9 GB of log) at either scenario's default size; it is removed with the container.

Disk is what limits the `stream-wide` default. At 150,000 rows a run gives only about 12 one-second samples, and the wide samples are noisy, so a larger `ROWS` gives a steadier median if you have the disk. The disk grows with `ROWS`: 300,000 rows needs about twice as much.

To run again on the same data, without reloading:

```bash
task bench:start SUITE=microsoft_sql_server_cdc KEEP=1
task bench:rerun SUITE=microsoft_sql_server_cdc
task -d internal/impl/mssqlserver/bench bench:down
```

Two datasets can live side by side in two containers, for example `CONTAINER=mssqlserver-big PORT=1434`, with the tasks run one at a time from this directory (`bench:up`, `bench:load`, `bench:rerun`). `bench:start` checks that port 1433 is free whatever `PORT` says, so it needs the default container down. From the repository root, `PORT` and `CONTAINER` are suite knobs and go after `--`: `task bench:rerun SUITE=microsoft_sql_server_cdc -- PORT=1434 CONTAINER=mssqlserver-big`.

The tasks can also be run one at a time from this directory: `bench:up`, `bench:load`, `bench:reset`, `bench:run`, `bench:down`. `bench:load` empties both tables and their change tables first, so it leaves the same data however many times it runs. SQL Server rejects `TRUNCATE TABLE` on a CDC-enabled table, so it disables CDC on each table, truncates it, and enables CDC again, which starts an empty change table.

## How a run is measured

`benchmark_config.yaml` runs the input with `stream_snapshot: false`: no snapshot is taken, and on its first run the input reads each change table from the start, so it receives one insert for every row `bench:load` loaded. The input is wrapped in `read_until` with an idle timeout, and the messages are dropped. Once the change tables are drained the input polls for new changes, sees none, and `read_until` ends the run after `IDLE_TIMEOUT` (30 seconds by default).

`bench:load` waits until the change table holds as many rows as the table, so a run never measures the capture job instead of the input.

`bench:reset` drops the checkpoint cache table, `rpcn.CdcCheckpointCache`, so the next run replays the change tables from the start.

## Benchmarking the snapshot

No scenario measures the snapshot. To try it, set `stream_snapshot: true` in `benchmark_config.yaml` (and `snapshot_max_batch_size`, which only applies then), and check that `messages` in `result.json` matches the rows loaded.

## Recording results

`task bench:record SUITE=microsoft_sql_server_cdc` keeps the latest `ok` result in `docs/benchmark-results/data/microsoft_sql_server_cdc/`. Describe what changed and what limits the number in a new dated section of [`docs/benchmark-results/mssqlserver-cdc.md`](../../../../docs/benchmark-results/mssqlserver-cdc.md). See [`docs/benchmarking.md`](../../../../docs/benchmarking.md) for the full guide.
