# PostgreSQL Benchmark

Two benchmark scenarios:

1. **CDC / Snapshot** — `postgres_cdc` input reading directly from PostgreSQL via logical replication
2. **Kafka → PostgreSQL** — Redpanda Connect vs Kafka Connect (JDBC Sink) writing from Kafka into PostgreSQL

See [`docs/benchmark-results/postgres.md`](../../../../docs/benchmark-results/postgres.md) for full results.

---

## CDC / Snapshot Benchmarks

The snapshot benchmarks follow the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../cmd/tools/bench/README.md): the same `bench:*` tasks as every other suite, and a `result.json` for each run.

### Prerequisites

- Docker, Go, and the PostgreSQL client tools (`psql`, `pg_isready`):

  ```bash
  # macOS
  brew install postgresql

  # Ubuntu/Debian
  sudo apt install postgresql-client
  ```

- An enterprise license: `postgres_cdc` does not start without one. Set `REDPANDA_LICENSE_FILEPATH` (or `REDPANDA_LICENSE`).
- Port 5432 free.

`task bench:start` checks all of these before it starts anything.

### Running

From the repository root:

```bash
task bench:start SUITE=postgres_cdc                              # users: 150K large rows
task bench:start SUITE=postgres_cdc SCENARIO=snapshot-narrow     # cart: 10M small rows
```

or from this directory:

```bash
task bench:start SCENARIO=snapshot-narrow CORES=4 BATCH=5000
```

Each run starts PostgreSQL 16 with `wal_level=logical`, creates the tables, loads the scenario's table, runs a blocking snapshot until the input goes idle, writes the result, and removes the container.

| Scenario | Table | Default `ROWS` | Default `ROW_BYTES` | Bound by |
|---|---|---|---|---|
| `snapshot-wide` (default) | `users` | 150,000 | 650,000 | I/O |
| `snapshot-narrow` | `cart` | 10,000,000 | 520 | CPU |

| Variable | Meaning |
|---|---|
| `ROWS` | Rows to load. `ROWS=10000` is a run of a few seconds. |
| `ROW_BYTES` | Size of the row's text column (`about` or `info`). |
| `CORES` | Sets `GOMAXPROCS` (omit for unbounded). |
| `BATCH` | Sets `batching.count` (default 1000). Recorded with the result. |
| `IDLE_TIMEOUT` | How long without a message ends the run (default `30s`). |
| `KEEP` | `KEEP=1` leaves PostgreSQL up after the run. |

Both scenarios fit in about 6 GB of Docker disk at their default size. The wide rows are 91 GB of text, but the text repeats, so PostgreSQL stores the table compressed in about 1.2 GB. The snapshot still reads and emits all 91 GB, and with `BATCH=1000` a batch of wide rows is about 650 MB in memory.

`task bench:list -- postgres_cdc` prints the scenarios with their sizes.

### Re-running

To run again on the same data, for example with another `BATCH` or `CORES`:

```bash
task bench:start SCENARIO=snapshot-narrow KEEP=1
task bench:rerun SCENARIO=snapshot-narrow BATCH=5000
task bench:rerun SCENARIO=snapshot-narrow CORES=4
task bench:down
```

Give `bench:rerun` the same `SCENARIO`, `ROWS` and `ROW_BYTES` as the run that loaded the data. They label the result: a rerun without them is labelled with the defaults, and the result then carries a warning that its message count does not match its rows.

The first run after a load is slower than the ones that follow, because PostgreSQL has not cached the table yet. Compare runs taken after a first one.

### Individual tasks

```bash
task bench:up         # start PostgreSQL and create the tables
task bench:load       # empty the tables and load the scenario's table
task bench:reset      # drop the replication slot and the checkpoints
task bench:run        # run the snapshot until the input goes idle
task bench:down       # stop and remove the container, no leftover files
```

### Incremental snapshot and CDC mode

`benchmark_config_incremental.yaml` holds the incremental-snapshot setup (`stream_snapshot` off, a signal table, a file cache for the checkpoint). It is outside the suite contract: it runs until interrupted and writes no result.

These steps were not run when the suite was moved to the contract (2026-12-02); only the commands they expand to were checked.

```bash
# terminal 1: start the connector (creates the replication slot)
task bench:up
task bench:run:cdc

# terminal 2: insert cart rows while the connector is running
task bench:load APPEND=1 SCENARIO=snapshot-narrow
task psql:signal:snapshot-execute:cart     # backfill cart incrementally
```

`APPEND=1` skips the truncate. `SCENARIO` picks the table: `snapshot-narrow` loads `cart`, `snapshot-wide` loads `users`.

### Teardown

```bash
task bench:down       # stops and removes the container, no leftover files
```

---

## Kafka → PostgreSQL Benchmarks

Infrastructure is provided by the [`kafka-connector/`](./kafka-connector/) subfolder (Kafka + PostgreSQL + Kafka Connect in Docker).

### Setup

```bash
cd kafka-connector
task up
```

### Load data once, run multiple times

```bash
# From bench/ (this folder):

# Step 1 — produce 10M messages to Kafka (run once per comparison set)
task bench:kafka:load COUNT=10000000

# Step 2 — run Redpanda Connect benchmark (repeat with different params)
task bench:kafka MAX_IN_FLIGHT=64
task bench:kafka MAX_IN_FLIGHT=128 CORES=4
```

### Run Kafka Connect benchmark

```bash
cd kafka-connector
task bench:run COUNT=10000000
```

### Teardown

```bash
cd kafka-connector
task down
```
