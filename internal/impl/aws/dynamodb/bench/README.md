# Benchmarking DynamoDB CDC Component

Benchmark demonstrating throughput of Redpanda's DynamoDB CDC Connector.

This suite follows the benchmark suite contract described in [`cmd/tools/bench/README.md`](../../../../../cmd/tools/bench/README.md): the same `bench:*` tasks as every other suite, and a `result.json` for each run.

## Prerequisites

Docker (for DynamoDB Local) and Go (already required to build the project). Port 8000 must be free. `task bench:start` checks all three before it starts anything.

## How to Run

From the repository root:

```bash
task bench:start SUITE=aws_dynamodb_cdc
```

or from this directory:

```bash
task bench:start
```

This starts DynamoDB Local, creates the tables, seeds 450k items (3 tables x 150k), runs the pipeline until the streams are drained, writes the result, and removes the container. The result is printed and saved under `target/bench/aws_dynamodb_cdc/streams/<timestamp>/`.

### Variables

| Variable | Default | Meaning |
|---|---|---|
| `ROWS` | `450000` | Items across the three tables. `ROWS=30000` is a run of a few seconds. |
| `CORES` | unset | Sets `GOMAXPROCS` for the pipeline. |
| `IDLE_TIMEOUT` | `30s` | How long without a record ends the run. |
| `KEEP` | unset | `KEEP=1` leaves DynamoDB Local up after the run. |

There is no `ROW_BYTES`: the seeder builds its own items, of about 2 KB each.

### Re-running

To run again without re-seeding, keep the suite up and use `bench:rerun`, which drops the checkpoint table and runs the pipeline:

```bash
task bench:start KEEP=1
task bench:rerun
task bench:down
```

### Individual tasks

```bash
task bench:up         # start DynamoDB Local and create the tables
task bench:load       # restart DynamoDB Local empty and seed the tables
task bench:reset      # drop the checkpoint table
task bench:run        # run the pipeline until the streams are drained
task bench:down       # stop and remove the container
task dynamodb:logs    # follow the container's log
```

## Notes

- DynamoDB Streams retain records for **24 hours**. Insert data and run the benchmark promptly.
- DynamoDB Local runs in-memory (`-inMemory` flag), so data is lost on container restart. `bench:load` relies on that to start from empty tables.
- Memory bounds the dataset: 900k items use about 5.8 GiB in the container. With the default Docker Desktop memory, stay under about 1M items.
- The pipeline's input is wrapped in `read_until` so that the run stops by itself. See "How a run stops" in the contract.

### Expected Output

```
INFO rolling stats: 99000 msg/sec, 204 MB/sec    @service=redpanda-connect bytes/sec=2.03882848e+08 label="" msg/sec=99000 path=root.output.processors.0
INFO rolling stats: 95516 msg/sec, 198 MB/sec    @service=redpanda-connect bytes/sec=1.97727183e+08 label="" msg/sec=95516 path=root.output.processors.0
INFO rolling stats: 102000 msg/sec, 216 MB/sec   @service=redpanda-connect bytes/sec=2.1581314e+08 label="" msg/sec=102000 path=root.output.processors.0
```

followed by `Idle timeout reached`, the `total stats` line, and the result as JSON. Read `summary.median_msg_s` in the result, not `total`: the total is an average over the whole run, idle timeout included.

> **Note:** DynamoDB Local uses a single shard per table. With 3 tables the connector fully saturates each shard. Real AWS DynamoDB scales horizontally with multiple shards per table.

## Recording Results

After a run on a committed tree, `task bench:record SUITE=aws_dynamodb_cdc` copies the result to `docs/benchmark-results/data/aws_dynamodb_cdc/`. Then append a dated section to [`docs/benchmark-results/dynamodb-cdc.md`](../../../../../docs/benchmark-results/dynamodb-cdc.md) with what changed and what you observed. See [`docs/benchmarking.md`](../../../../../docs/benchmarking.md) for the full guide.
