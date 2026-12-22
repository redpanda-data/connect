# Redpanda Connect Performance Summary

Last updated: 2026-03-16

## At a Glance

| Connector | Peak Throughput | Messages/sec | What Was Tested |
|---|---|---|---|
| **Redpanda Migrator** | **1 GB/s** | 1,035,000 | Cluster-to-cluster data migration (30GB) |
| **DynamoDB CDC** | **216 MB/s** | 102,000 | Change data capture from 3 DynamoDB tables |
| **SQL Server CDC** | **154 MB/s** | 119,000 | Change data capture from SQL Server |
| **Oracle CDC (snapshot)** | — | 738,000 (narrow rows), 291,000 (wide rows, 354 MB/s) | Initial table snapshot from Oracle Database Free (2026-12-07) |
| **Oracle CDC (streaming)** | — | 50,000–90,000 | Real-time change streaming via LogMiner |
| **SAP HANA** | — | ~49,000 (bulk), ~42,000 (incrementing) | Bulk and incremental reads from SAP HANA |

## What These Numbers Mean

**Redpanda Migrator** can move data between Redpanda clusters at over 1 gigabyte per second. A 30GB migration completes in roughly 30 seconds.

**DynamoDB CDC** captures changes from DynamoDB tables at up to 216 MB/s. In production with multiple shards per table, throughput can scale further.

**SQL Server CDC** reads change data from SQL Server at up to 154 MB/s. Throughput scales linearly with the number of tables being captured — each table uses its own database connection.

**Oracle CDC** has two operating modes. Snapshot mode (bulk reading existing data) reads about 738,000 messages per second on narrow rows of about 270 B and about 291,000 messages per second (354 MB/s) on rows of about 1.2 KB, on Oracle Database Free 26ai (2026-12-07). The earlier figure of ~140,000 messages per second was the 2026-03 run on Oracle XE 21c on another machine; see [Oracle CDC](oracledb-cdc.md) for both. Streaming mode (real-time changes via Oracle's LogMiner) processes 50,000–90,000 messages per second. The streaming throughput is limited by Oracle's LogMiner subsystem itself, not by Redpanda Connect — competing products (e.g. Debezium) show similar numbers on the same workload.

**SAP HANA** reads table data at up to ~49,000 messages per second in bulk mode and ~42,000 messages per second in incrementing mode. The dominant tuning parameter is `fetch_size`: increasing it from 1,000 to 10,000 roughly doubles throughput by reducing HANA cursor round-trips. Core count has minimal impact because reads are single-connection bound. Query mode reaches ~95,000 messages per second with a large `fetch_size`, since it avoids server-side cursor iteration between fetches.

## Test Conditions

All benchmarks were run on developer laptops with the source databases running in Docker containers. Production deployments on dedicated hardware with properly sized databases will typically perform better.

These numbers represent **read throughput** — how fast Redpanda Connect can ingest data from each source. Write throughput to destination systems depends on the target and is benchmarked separately.

## Detailed Results

For full methodology, raw output, environment details, and bottleneck analysis, see the individual result files:

- [Redpanda Migrator](redpanda-migrator.md)
- [SQL Server CDC](mssqlserver-cdc.md)
- [Oracle CDC](oracledb-cdc.md)
- [DynamoDB CDC](dynamodb-cdc.md)
- [SAP HANA](sap-hana.md)

<!-- bench:aws:start - auto-generated, do not edit by hand -->
<!-- Copyright 2025 Redpanda Data, Inc. -->
## AWS Bench Results

Last refreshed: 2026-08-20

| Connector / Scenario  | Best vCPU | Connect MB/s | Last Run    |
|-----------------------|-----------|--------------|-------------|
| *(no AWS runs yet)*   |        —  |          —   | —           |

Each row is the **latest** run of that scenario. Raw samples + Prometheus snapshots live under `results/<connector>/<scenario>/`.

To regenerate without running a bench: `task aws:summary`

<!-- bench:aws:end -->

## How Benchmarks Are Run

See the [Benchmarking Guide](../benchmarking.md) for the full process. In short: each connector has a reproducible benchmark suite that stands up the source system in Docker, generates test data, and measures throughput using Redpanda Connect's built-in benchmark processor.
