# SQL Server CDC Benchmark Results

Benchmark suite: `internal/impl/mssqlserver/bench/`

## 2026-12-08: suite contract (CON-649)

The suite now follows the benchmark suite contract (`cmd/tools/bench/README.md`): `task bench:start SUITE=microsoft_sql_server_cdc` starts SQL Server, loads the data, replays the change tables until the input goes idle, writes `result.json` and removes the container. The results are in `data/microsoft_sql_server_cdc/`.

**What changed from the runs below:**
- SQL Server 2025 (`mcr.microsoft.com/mssql/server:2025-latest`, the integration-test image) instead of Azure SQL Edge. It is amd64 only, so on this Mac it runs under emulation, where the 2025-10-17 run used SQL Edge natively on ARM.
- One table per scenario instead of a 21M-row dataset: 2M `cart` rows of 1,000 characters (narrow), 150k `users` rows of 8,000 characters (wide).
- The pipeline is wrapped in `read_until`, so a run ends by itself 30 seconds after the last change, and `messages` counts every change: both runs counted exactly the rows loaded.
- `bench:load` waits until the capture job has copied every row into the change table, so the run measures the input, not the capture job.
- The old `users.sql` asked for about 500 KB rows, but `REPLICATE` of a non-`MAX` type stops at 8,000 bytes, so its rows were about 8 KB. The wide scenario keeps 8,000 characters.

**Environment:** Apple M4 Pro, 14 cores, 48 GB; Docker Desktop 29.4.0 with 14 CPUs and 8 GB; Go 1.27.4; `GOMAXPROCS` unset; build `4146cb5b2`, the first commit of the PR before it was rebased onto main. That commit is no longer on any branch. The rebase changed no file under `internal/impl/mssqlserver/` or the bench tooling, and the later review fixes only removed tables the runs did not load (`dbo.cart2`, and `dbo.products`, which was in `include` but empty).

| Scenario | Rows | Messages | Median | Peak | Samples |
|---|---|---|---|---|---|
| `stream-narrow` (cart) | 2,000,000 | 2,000,000 | 99,500 msg/s, 121 MB/s | 139,000 msg/s | 22 |
| `stream-wide` (users) | 150,000 | 150,000 | 11,000 msg/s, 91 MB/s | 23,000 msg/s | 12 |

**Observations:**
- Runs vary by about 20%: two earlier 1M-row narrow runs gave medians of 103,000 and 124,000 msg/s, and two earlier wide runs 12,500 and 14,500 msg/s. Only 9 to 12 samples at 1M rows is why the narrow default is 2M.
- The wide samples swing from 2,600 to 23,000 msg/s within a run. This was not investigated.
- The narrow median is close to the 105,000 to 119,000 msg/s of the 2025-10-17 run, even though SQL Server now runs under emulation.

## 2025-10-17 — Michal's Run (Native ARM MSSQL)

**PR:** https://github.com/redpanda-data/connect/pull/3696

**Environment:**
- MSSQL running natively on ARM via Azure SQL Edge image (not x86 emulation)
- Colima VM: 4 vCPUs, 12GB RAM
- MSSQL free edition (limited to 4 CPUs)
- Single table CDC streaming

**Dataset:** 1.4KB x 21,198,489 rows = 24.1GB

**Results:**

| Metric | Value |
|---|---|
| Throughput | ~140-154 MB/sec |
| Messages/sec | ~105,000-119,000 |
| Peak | 154 MB/sec (119K msg/sec) |

```
INFO rolling stats: 116000 msg/sec, 150 MB/sec
INFO rolling stats: 119000 msg/sec, 154 MB/sec
INFO rolling stats: 113000 msg/sec, 146 MB/sec
INFO rolling stats: 114000 msg/sec, 147 MB/sec
INFO rolling stats: 105000 msg/sec, 136 MB/sec
```

**Observations:**
- SQL Server was melting 1 of 4 available cores (106% CPU)
- Only 1 of 100 configured connections was in use (`sql.DBStats{OpenConnections:1, InUse:1}`)
- Bottleneck is single-connection CDC reads, not Connect
- Theoretically 4x improvement possible by streaming multiple tables in parallel (proven at ~2x with 2 tables, 136% CPU)

### Multi-table test (2 tables, 2 connections)

```
INFO rolling stats: 76000 msg/sec, 102 MB/sec
INFO rolling stats: 69000 msg/sec, 92 MB/sec
INFO rolling stats: 74000 msg/sec, 99 MB/sec
```

SQL Server at 136% CPU with 2 connections active. Per-table throughput lower but total throughput scaled with connections.

## 2025-10-15 — Joe's Initial Run (Docker on Mac)

**PR:** https://github.com/redpanda-data/connect/pull/3696

**Environment:**
- macOS laptop
- SQL Server running in Docker (Azure SQL Edge, x86 emulation layer)
- Single table CDC snapshot

**Dataset:** 1.4KB x 21,198,489 rows = 24.1GB

**Results:**

| Metric | Value |
|---|---|
| Throughput | ~130-139 MB/sec |
| Messages/sec | ~65,000-105,000 |
| Total runtime | ~4m 30s |

```
INFO rolling stats: 81000 msg/sec, 108 MB/sec
INFO rolling stats: 101000 msg/sec, 135 MB/sec
INFO rolling stats: 104000 msg/sec, 139 MB/sec
INFO rolling stats: 99000 msg/sec, 133 MB/sec
INFO rolling stats: 105000 msg/sec, 141 MB/sec
INFO rolling stats: 103000 msg/sec, 138 MB/sec
```

**Observations:**
- Could not exceed ~139 MB/sec regardless of:
  - Increasing cores available to Connect
  - Running directly against SQL Server on a Linux VM
  - Running against various Azure SQL sizes (including Premium P1, 125 DTUs)
  - Using `sql_raw` input to rule out the CDC component
- Bottleneck is SQL Server's single-connection read throughput, not Connect
