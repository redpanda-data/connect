# Oracle CDC Benchmark Results

Benchmark suite: `internal/impl/oracledb/bench/`

## 2026-03 — Initial Benchmark

**PR:** https://github.com/redpanda-data/connect/pull/4082

**Environment:**
- Oracle Database Express Edition (XE) 21c running in Docker
- Container image: `container-registry.oracle.com/database/express:latest`

**Dataset:** 18,000,000 rows, ~3GB

```sql
SELECT segment_name, bytes / 1024 / 1024 AS mb FROM dba_segments WHERE owner = 'TESTDB';

SEGMENT_NAME         MB
_______________ _______
USERS              2950
SYS_C008322         288
```

**Configuration:**
- `snapshot_max_batch_size: 160000`
- `logminer.scn_window_size: 190000`
- `batching.count: 140000`

### Snapshot Results

| Metric | Value |
|---|---|
| Messages/sec | ~140,000 |

Snapshot mode benefits from greater concurrency and behaves similarly across SQL-based connectors.

### LogMiner Streaming Results

| Metric | Value |
|---|---|
| Total runtime | ~12 minutes |
| Average throughput | ~50,000 msg/sec (total average: 25,000 msg/sec) |
| Peak throughput | ~70,000-90,000 msg/sec |

**Observations:**
- LogMiner was never designed for CDC and has inherent performance limitations:
  - Requires buffering transactions until `COMMIT` or `ROLLBACK` before flushing
  - Large gaps between redo log SCNs before reaching relevant data
  - Single-threaded by nature
- Removing the buffering layer improved things slightly but not significantly, confirming the bottleneck is LogMiner fetch speed
- Quick comparison with Debezium's Oracle CDC (also LogMiner-based) showed similar throughput, confirming this is a protocol limitation, not a Connect limitation

## Snapshot: suite contract (2026-12-07, CON-649)

**What changed in the suite:**
- It now follows the benchmark suite contract (`cmd/tools/bench/README.md`). `task bench:start SUITE=oracledb_cdc` runs the whole benchmark and writes a `result.json`, with the scenarios `snapshot-narrow` (the `users` table) and `snapshot-wide` (the `cart` table). Each scenario loads one table, so the messages of a run are the rows of that table.
- The pipeline drops its output instead of writing every row to `benchmark_results.json`, which also measured the disk, and logs at `INFO` instead of `DEBUG`. Results from this date on measure the input on its own.
- The input runs in `snapshot_and_stream` mode wrapped in `read_until`, instead of `snapshot_only`. `snapshot_only` ends the input right after the last row, before the `benchmark` processor samples the last second: a run of 1,000,000 rows counted 952,161. With the wrap the run idles for 30 seconds after the snapshot and every row is counted.
- The `cart` load takes the length of the `info` column as `ROW_BYTES` (default 1,000, as before; at most 4,000).
- The recovery area for archived redo is 20 GB instead of 10 GB: every row loaded is also written there, and 3M `cart` rows write about 9.4 GB.

**Environment:** Apple M4 Pro, 14 cores, macOS, Go 1.27.4; Oracle Database Free 26ai (`container-registry.oracle.com/database/free:latest-lite`, arm64) in Docker Desktop (14 CPUs, 7.75 GiB), CDB mode. This is a different database and machine from the section above (Oracle XE 21c), so the numbers are not comparable with it.

Both runs: `task bench:start` on a fresh container (up, load, run, down), `snapshot_max_batch_size: 160000`, `max_parallel_snapshot_tables: 8`, all cores, at commit `3d09a9d5c`. That commit was later rebased away, so the result files carry a `build_sha` that is no longer on any branch. It was `main` at `504dcad2f` plus this suite's first two commits: its `internal/impl/oracledb/bench/` is identical to `ddec44303` on this branch, and to rebuild the measured tree, check out `504dcad2f` and cherry-pick `e252512bf` and `ddec44303`. The rebase also brought in #5348 (`unbounded_number_handling`), which touches the snapshot path. The commit after the runs only renames the DSN variable to `BENCH_ORACLE_DSN` and caps `ROW_BYTES` at 4,000, so the pipeline config is otherwise the same.

**`snapshot-narrow`** (10,000,000 `users` rows of about 270 B), recorded in [`data/oracledb_cdc/2026-12-07-snapshot-narrow.json`](data/oracledb_cdc/2026-12-07-snapshot-narrow.json):

| Metric | Value |
|---|---|
| Messages | 10,000,000 of 10,000,000 |
| Median throughput | 738,409 msg/sec, 198 MB/sec |
| Peak | 913,644 msg/sec |
| Active window | 14 one-second samples |

**`snapshot-wide`** (3,000,000 `cart` rows with a 1,000-character `info`, about 1.2 KB a row), recorded in [`data/oracledb_cdc/2026-12-07-snapshot-wide.json`](data/oracledb_cdc/2026-12-07-snapshot-wide.json):

| Metric | Value |
|---|---|
| Messages | 3,000,000 of 3,000,000 |
| Median throughput | 291,335 msg/sec, 354 MB/sec |
| Peak | 326,561 msg/sec |
| Active window | 11 one-second samples |

- Earlier runs with the same pipeline config gave 721,972 msg/sec (narrow, a `bench:rerun` on an uncommitted tree with the same config) and 291,539 msg/sec (wide, a `bench:rerun` at `3d09a9d5c`), so a run is repeatable to within a few percent here. One run a side is still not a comparison.
- The windows are short (11 to 14 samples) because the loads are bounded: Oracle Database Free holds 12 GB of user data and the archived redo of a load has to fit in the recovery area. For heavier rows, raise `ROW_BYTES` and lower `ROWS` together (for example `ROWS=500000 ROW_BYTES=4000`): `info` is an `NCLOB` at 2 bytes a character, so 3M rows of 4,000 characters would not fit.
