# Kafka to MySQL with Redpanda Connect

Write throughput of the `sql_insert` output writing the events of a Kafka topic (`kafka_franz` input) into MySQL 8.0. It is the counterpart of the JDBC sink comparison in [`../jdbc-sink`](../jdbc-sink/README.md).

The suite follows the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../../../cmd/tools/bench/README.md). See [`docs/benchmark-results/mysql-cdc.md`](../../../../../../docs/benchmark-results/mysql-cdc.md) for past results.

## Prerequisites

- Docker (with Compose) and Go. No license is needed: `sql_insert` and `kafka_franz` are not enterprise components.
- Ports 3306 and 9092 free.

## Running

From the repository root:

```bash
task bench:start SUITE=sql_insert_mysql
```

or from this directory:

```bash
task bench:start ROWS=1000000 CORES=4 BATCH=5000
```

Each run starts Kafka and MySQL with Docker Compose, creates the `bench_events` table, produces the events to the `bench-events` topic (16 partitions), empties the table and rewinds the consumer group, writes the topic into MySQL until the input goes idle, counts the rows in the table, writes the result, and removes the containers.

| Scenario | Default `ROWS` | Event size | Load time |
|---|---|---|---|
| `insert` | 5,000,000 | about 70 B as JSON | about 30 seconds |

`ROWS` is the number of events, and so of rows written. `CORES` sets `GOMAXPROCS` (the suite used to default to 1; it is now unbounded, like every suite). `BATCH` sets `batching.count` of the Kafka input, so the rows of each `INSERT` (default 10,000). `KEEP=1` leaves the containers up after the run, for `task bench:rerun SUITE=sql_insert_mysql`, then `task -d internal/impl/mysql/bench/mysql-write/rpcn bench:down`.

## How a run is measured

`benchmark_config.yaml` reads the topic with `kafka_franz`, wrapped in `read_until` with an idle timeout, through a `benchmark` processor, into `sql_insert`. The processor counts what the pipeline hands to the output. After the run, the Taskfile's `VERIFY` counts the rows of `bench_events`, which the result records as `delivered`; a count other than `ROWS` is a warning, and the result cannot be recorded.

`bench:reset` truncates `bench_events` and rewinds the consumer group to the start of the topic, so the next run writes every event again.

## Recording results

`task bench:record SUITE=sql_insert_mysql` keeps the latest `ok` result in `docs/benchmark-results/data/sql_insert_mysql/`, and the results go in a new dated section of [`docs/benchmark-results/mysql-cdc.md`](../../../../../../docs/benchmark-results/mysql-cdc.md).
