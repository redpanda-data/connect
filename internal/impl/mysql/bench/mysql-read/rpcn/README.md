# MySQL to Kafka with Redpanda Connect

Snapshot throughput of the `mysql_cdc` input reading MySQL 8.0 into a Kafka topic with `kafka_franz`. It is the counterpart of the Debezium comparison in [`../debezium`](../debezium/README.md), and loads its rows with the same loader (random values, so the same shape, not the same rows).

The suite follows the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../../../cmd/tools/bench/README.md). See [`docs/benchmark-results/mysql-cdc.md`](../../../../../../docs/benchmark-results/mysql-cdc.md) for past results.

## Prerequisites

- Docker (with Compose) and Go.
- An enterprise license: `mysql_cdc` does not start without one. Set `REDPANDA_LICENSE_FILEPATH` (or `REDPANDA_LICENSE`).
- Ports 3306 and 9092 free.

## Running

From the repository root:

```bash
task bench:start SUITE=mysql_cdc_kafka
```

or from this directory:

```bash
task bench:start ROWS=1000000 CORES=4 BATCH=10000
```

Each run starts MySQL and Kafka with Docker Compose, creates the `cart` table, loads it, recreates the topic empty, snapshots `cart` into the topic until the input goes idle, counts the records in the topic, writes the result, and removes the containers.

| Scenario | Default `ROWS` | Row size | Load time |
|---|---|---|---|
| `snapshot` | 10,000,000 | about 230 B as JSON | about 2 minutes |

`ROWS` is the number of `cart` rows. The loader is the one the Debezium comparison uses, with random values, so the rows have no `ROW_BYTES` knob and `bench:load` rejects one. `CORES` sets `GOMAXPROCS`, `BATCH` sets `batching.count` of the input (default 1,000), and `KEEP=1` leaves the containers up after the run, for `task bench:rerun SUITE=mysql_cdc_kafka`, then `task -d internal/impl/mysql/bench/mysql-read/rpcn bench:down`.

## How a run is measured

`benchmark_config.yaml` snapshots `cart` with `stream_snapshot: true`, wrapped in `read_until` with an idle timeout. The `benchmark` processor sits on the output, so it counts what the pipeline hands to `kafka_franz`. After the run, the Taskfile's `VERIFY` sums the end offsets of the topic, which the result records as `delivered`; a count other than `ROWS` is a warning, and the result cannot be recorded.

`bench:reset` empties the checkpoint directory and recreates the topic, so the next run snapshots again into an empty topic.

## CDC benchmark by hand

The `cdc:*` tasks run the CDC benchmark the way the suite did before the contract, and are not a scenario: `cdc:run` starts the connector from the current binlog position, inserts rows, and polls the topic for throughput. They use `cdc_config.yaml`.

```bash
task bench:up
task cdc:build
task cdc:load
task cdc:run CORES=4 CDC_BATCH=5000 COUNT=1000000
task cdc:all COUNT=1000000 OUT=results.txt   # cores 1, 2, 4, 8 x batch 1000, 5000, 10000
task bench:down
```

## Recording results

`task bench:record SUITE=mysql_cdc_kafka` keeps the latest `ok` result in `docs/benchmark-results/data/mysql_cdc_kafka/`, and the results go in a new dated section of [`docs/benchmark-results/mysql-cdc.md`](../../../../../../docs/benchmark-results/mysql-cdc.md).
