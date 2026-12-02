# PostgreSQL Benchmark Results

**Environment:** Intel Core i7-10850H @ 2.70GHz, 32 GB RAM, WSL2 (Linux 6.6.87.2), x86_64

See [`internal/impl/postgresql/bench/`](../../internal/impl/postgresql/bench/) for configs and run instructions.

---

## CDC / Snapshot — Small Rows (cart table)

Full snapshot of `public.cart`: 10,000,000 rows × ~600 B. Varying `GOMAXPROCS` and `batching.count`.

### msg/sec

| GOMAXPROCS  | batch=1000 | batch=5000 | batch=10000 |
|-------------|------------|------------|-------------|
| 1           |    134,287 |    130,555 |     129,603 |
| 2           |    212,852 |    218,055 |     214,555 |
| 4           |    276,259 |    296,138 |     264,454 |
| 8           |    300,760 |    318,660 |     284,733 |
| (unbounded) |    211,111 |            |             |

### MB/sec

| GOMAXPROCS  | batch=1000 | batch=5000 | batch=10000 |
|-------------|------------|------------|-------------|
| 1           |         81 |         78 |          78 |
| 2           |        128 |        131 |         129 |
| 4           |        166 |        178 |         159 |
| 8           |        181 |        192 |         171 |
| (unbounded) |        127 |            |             |

**Observations:**
- Core scaling is strong up to 4 cores (1→2: ~1.58×, 2→4: ~1.30×), then plateaus (4→8: ~1.09×).
- `batch=5000` is the sweet spot — consistently fastest across all core counts.
- `batch=10000` regresses at higher core counts due to memory pressure and pipeline stall time waiting to fill a batch.
- At 1 core, batch size has no effect (~130K msg/sec), confirming the bottleneck is connector read throughput, not batch assembly.

---

## CDC / Snapshot — Large Rows (users table)

Full snapshot of `public.users`: 150,000 rows × ~625 KB. I/O bound workload.

### msg/sec

| GOMAXPROCS  | batch=1000 | batch=5000 | batch=10000 |
|-------------|------------|------------|-------------|
| 1           |        883 |        843 |         N/A |
| 2           |      1,166 |      1,134 |       1,024 |
| 4           |      1,145 |        N/A |         N/A |
| 8           |      1,145 |        N/A |         N/A |

### MB/sec

| GOMAXPROCS  | batch=1000 | batch=5000 | batch=10000 |
|-------------|------------|------------|-------------|
| 1           |        580 |        554 |         N/A |
| 2           |        766 |        745 |         673 |
| 4           |        752 |        N/A |         N/A |
| 8           |        752 |        N/A |         N/A |

**Observations:** Throughput plateaus at 2 cores (1,166 msg/sec, 766 MB/sec) and is flat from 4→8 cores — purely I/O bound. Additional cores provide no benefit. Contrast with cart where throughput scaled to 318K msg/sec at 8 cores.

---

## Kafka → PostgreSQL: Redpanda Connect vs Kafka Connect (JDBC Sink)

Both connectors read from a 16-partition `bench-events` Kafka topic and write to a `bench_events` PostgreSQL table. Dataset: 10,000,000 rows × ~200 B (synthetic events: id, category, value, ts).

See [`internal/impl/postgresql/bench/kafka-connector/`](../../internal/impl/postgresql/bench/kafka-connector/) for setup.

### Comparison (best configuration per connector)

| Connector                 | Configuration        | Elapsed | Throughput     |
|---------------------------|----------------------|---------|----------------|
| Kafka Connect (JDBC Sink) | 16 tasks, batch=3000 |     55s | 181,818 msg/s  |
| Redpanda Connect          | mif=64               |     70s | 130,952 msg/s  |

Kafka Connect is **~1.39× faster** on this workload. Its JDBC sink tasks amortise PostgreSQL round-trips more aggressively than RPCN's `sql_insert` output bounded by `max_in_flight`.

### Redpanda Connect tuning runs

| max_in_flight | GOMAXPROCS | Kafka CPUs | Elapsed | Throughput     |
|---------------|------------|------------|---------|----------------|
| 16            | uncapped   | uncapped   |     88s | 103,825 msg/s  |
| 64            | uncapped   | uncapped   |     70s | 130,952 msg/s  |
| 128           | uncapped   | uncapped   |     96s | 104,166 msg/s  |
| 128           | 4          | uncapped   |     96s | 104,166 msg/s  |
| 128           | 8          | uncapped   |    145s |  68,965 msg/s  |
| 128           | 4          | 1          |    121s |  70,300 msg/s  |
| 64            | uncapped   | 2          |     89s | 112,359 msg/s  |
| 64            | uncapped   | 3          |    101s |  99,009 msg/s  |

**Observations:**
- **Sweet spot: `mif=64`, uncapped Kafka** — 130,952 msg/s.
- Increasing `max_in_flight` beyond 64 causes PostgreSQL connection contention and hurts performance.
- Adding GOMAXPROCS cores degrades throughput — the bottleneck is PostgreSQL write throughput, not CPU.
- Capping Kafka CPU below 2 cores throttles fetch throughput and becomes the new bottleneck.

---

## CDC / Streaming — reader microbenchmark (2026-09-17, [#4812](https://github.com/redpanda-data/connect/pull/4812))

**Environment:** Apple M4 Pro (14 cores), 48 GB RAM, macOS 26.2, go1.26.6 darwin/arm64. No Docker: `BenchmarkStreamMessages` drives `Stream.streamMessages` against an in-process fake walsender over TCP loopback, with a consumer goroutine that only counts rows.

**Dataset:** 200,000 synthetic `orders` inserts of ~1.2 KB WAL each (1,100 B text payload), 100 rows per transaction, pgoutput `proto_version 1` text tuples.

**Configuration:** reader only, default caps (1000 rows / 4 MiB of WAL per streaming batch, channel depth 4). The input's consumer stage (JSON marshal, metadata, batcher, checkpoint) is not in the loop, so ns/row is the reader plus the fake sender's pgproto3 encoding and loopback syscalls, not a pure decode cost.

```
go test ./internal/impl/postgresql/pglogicalstream/ -run '^$' -bench BenchmarkStreamMessages -benchmem -benchtime 200000x -count 3
```

| Tree | ns/row | MB/s | B/row | allocs/row |
|---|---|---|---|---|
| before: main plus the benchmark only (38060f7ec) | 3,485-3,564 | 326-333 | 10,760 | 59 |
| after: PR #4812 head | 1,952-2,024 | 574-595 | 10,225 | 48 |

Raw output, before:

```
BenchmarkStreamMessages-14    200000    3485 ns/op    333.42 MB/s    10760 B/op    59 allocs/op
BenchmarkStreamMessages-14    200000    3520 ns/op    330.13 MB/s    10758 B/op    59 allocs/op
BenchmarkStreamMessages-14    200000    3564 ns/op    326.05 MB/s    10757 B/op    59 allocs/op
```

Raw output, after (5 runs):

```
BenchmarkStreamMessages-14    200000    1952 ns/op    595.20 MB/s    10224 B/op    48 allocs/op
BenchmarkStreamMessages-14    200000    2012 ns/op    577.65 MB/s    10225 B/op    48 allocs/op
BenchmarkStreamMessages-14    200000    2004 ns/op    579.71 MB/s    10225 B/op    48 allocs/op
BenchmarkStreamMessages-14    200000    2024 ns/op    574.08 MB/s    10225 B/op    48 allocs/op
BenchmarkStreamMessages-14    200000    2022 ns/op    574.61 MB/s    10224 B/op    48 allocs/op
```

**Observations:**
- About 1.75× on the reader path: one channel send per transaction instead of per row, one receive-deadline context per standby cycle instead of per row, one hard-stop context per stream instead of per WAL frame.
- The gain is a lower per-row reader cost. The reader/consumer overlap the buffered channel enables is not visible here because the consumer is a counter; it shows up only in the end-to-end runs below.
- With no `batching` policy and `batch_transactions` off (the default), the input's consumer still emits one message per row, so end-to-end throughput in that configuration is bounded by the consumer stage rather than the reader.

**Pending (real-endpoint phase):** the Docker harness in [`internal/impl/postgresql/bench/`](../../internal/impl/postgresql/bench/) (cart table, GOMAXPROCS 1/2/4/8) for the default configuration, `batch_transactions: true`, and `batching.count: 1000`, plus a rerun of the AWS orders-cdc scenario. Both need an enterprise license on the bench host; results will be appended here as a further dated section when run.

---

## CDC / Snapshot: suite contract, and how a run stops (2026-12-02, CON-649)

**What changed in the suite:**
- It now follows the benchmark suite contract (`cmd/tools/bench/README.md`). `task bench:start SUITE=postgres_cdc` runs the whole benchmark and writes a `result.json`. The `bench:users` and `bench:cart` tasks are replaced by the scenarios `snapshot-wide` and `snapshot-narrow`.
- `benchmark_config.yaml` measures the blocking snapshot again (`stream_snapshot: true`, no mapping, `benchmark` processor plus `drop`), which is what the tables above measured. The incremental-snapshot setup it held since #5145 is now `benchmark_config_incremental.yaml`. With that setup in the measured config, the two snapshot tasks passed `stream_snapshot=true` to a config with incremental snapshot enabled, a combination the input rejects.
- The input is wrapped in `read_until` with an idle timeout so that the run stops by itself. Results from this date on are measured with that wrap.
- The data scripts take the row count and the size of the text column as `psql` variables (`ROWS`, `ROW_BYTES`). The defaults are the old sizes: 150,000 rows of about 650 KB for `users`, 10,000,000 rows of about 520 B for `cart`.

**Environment:** Apple M4 Pro, 14 cores, macOS, Go 1.27.4; PostgreSQL 16 in Docker Desktop (14 CPUs, 7.75 GiB). This is a different machine from the tables above, so the numbers are not comparable with them.

**Default-size run of `snapshot-narrow`** (10,000,000 rows, `batching.count: 1000`, all cores, first run after the load), recorded in [`data/postgres_cdc/2026-12-02-snapshot-narrow.json`](data/postgres_cdc/2026-12-02-snapshot-narrow.json):

| Metric | Value |
|---|---|
| Messages | 10,000,000 of 10,000,000 |
| Median throughput | 452,304 msg/sec, 274 MB/sec |
| Peak | 593,000 msg/sec |
| Active window | 24 one-second samples |

**Default-size run of `snapshot-wide`** (150,000 rows of 650,000 characters of text, `batching.count: 1000`, all cores, first run after the load), recorded in [`data/postgres_cdc/2026-12-02-snapshot-wide.json`](data/postgres_cdc/2026-12-02-snapshot-wide.json):

| Metric | Value |
|---|---|
| Messages | 150,000 of 150,000 |
| Median throughput | 1,000 msg/sec, 650 MB/sec |
| Mean throughput | 1,456 msg/sec, 947 MB/sec |
| Peak | 3,000 msg/sec, 1,951 MB/sec |
| Active window | 103 one-second samples |

- Every sample is a whole number of batches: 1,000, 2,000 or 3,000 rows in a second, because a batch is 1,000 rows (650 MB). That is why the median is exactly 1,000. With batches this coarse the mean describes the run better than the median; a smaller `BATCH` gives a finer reading.
- The `users` table holds 91 GB of text and takes 1.2 GB on disk. The text of each row repeats one short pattern, so PostgreSQL stores it compressed. The snapshot reads and emits the full 91 GB, but the disk it reads from is small: this scenario measures decompression and transfer, not disk I/O.

**Does the wrap change the numbers?** The same comparison as on the DynamoDB suite (`dynamodb-cdc.md`, same date), here with a window of about 20 samples: the 10M-row `cart` table loaded once, then `task bench:rerun` alternating between the suite's config and a copy without the `read_until` layer, which the helper interrupts after five samples without a message. The figure is `summary.median_msg_s` of each run.

| Run | Wrapped (msg/s) | Unwrapped (msg/s) |
|---|---|---|
| 1 | 453,000 | 589,000 |
| 2 | 576,000 | 482,000 |
| 3 | 571,764 | 522,000 |
| 4 | 566,000 | 566,000 |
| **Median** | **568,882** | **544,000** |

Every run, wrapped or not, ended with status `ok`, logged its `total stats` line, and counted exactly 10,000,000 messages.

- The wrapped median is 104.6% of the unwrapped one. The wrap has no measurable cost: the difference between the two columns is smaller than the spread inside each (453,000 to 576,000 wrapped, 482,000 to 589,000 unwrapped).
- The first wrapped run was the first run on freshly loaded data, like the recorded run above, and both sit near 453,000 msg/sec. Later runs are faster with either config. PostgreSQL had not cached the table yet: compare runs taken after a first one.
- With this spread, a difference between two builds of less than about 10% cannot be read from one run each. Take several.

**Still pending from the 2026-09-17 section:** the `GOMAXPROCS` 1/2/4/8 sweep for the default configuration and `batch_transactions: true`, and the rerun of the AWS orders-cdc scenario. The suite can now do the sweep with `task bench:rerun SUITE=postgres_cdc SCENARIO=snapshot-narrow CORES=<n>`.
