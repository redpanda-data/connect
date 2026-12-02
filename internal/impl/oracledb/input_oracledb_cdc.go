// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/Jeffail/shutdown"
	"github.com/cenkalti/backoff/v4"
	_ "github.com/sijms/go-ora/v2"
	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/confx"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/xstream"
	"github.com/redpanda-data/connect/v4/internal/license"
	cdcreplication "github.com/redpanda-data/connect/v4/internal/replication"
	"github.com/redpanda-data/connect/v4/internal/sqlredact"
)

const (
	ociFieldConnectionString          = "connection_string"
	ociFieldWalletPath                = "wallet_path"
	ociFieldWalletPassword            = "wallet_password"
	ociFieldPrefetchRows              = "prefetch_rows"
	ociFieldSocketTimeout             = "socket_timeout"
	ociFieldStreamSnapshot            = "stream_snapshot"
	ociFieldMaxParallelSnapshotTables = "max_parallel_snapshot_tables"
	ociFieldSnapshotMaxBatchSize      = "snapshot_max_batch_size"
	ociFieldSnapshotConnBackoff       = "snapshot_connection_backoff"
	ociFieldTablesExclude             = "exclude"
	ociFieldTablesInclude             = "include"
	ociFieldCheckpointLimit           = "checkpoint_limit"
	ociFieldCheckpointCache           = "checkpoint_cache"
	ociFieldCheckpointCacheKey        = "checkpoint_cache_key"
	ociFieldCheckpointCacheTableName  = "checkpoint_cache_table_name"
	ociFieldBatching                  = "batching"
	ociFieldPDBName                   = "pdb_name"
	ociFieldSnapshotMode              = "snapshot_mode"
	ociFieldUnboundedNumberHandling   = "unbounded_number_handling"

	//-- logminer specific
	ociFieldLogMiner             = "logminer"
	ociFieldSCNWindowSize        = "scn_window_size"
	ociFieldMinSCNWindowSize     = "min_scn_window_size"
	ociFieldMaxSCNWindowSize     = "max_scn_window_size"
	ociFieldBackoffInterval      = "backoff_interval"
	ociFieldMiningInterval       = "mining_interval"
	ociFieldMiningStrategy       = "strategy"
	ociFieldMaxTransactionEvents = "max_transaction_events"
	ociFieldMaxTransactionAge    = "max_transaction_age"
	ociFieldLOBEnabled           = "lob_enabled"
	ociFieldTransactionCache     = "transaction_cache"
	ociFieldTransactionCacheKey  = "transaction_cache_key"
	ociFieldMaxSessionAge        = "max_session_age"
	ociFieldWindowStrategy       = "window_strategy"
	ociFieldRedoVolumeMin        = "redo_volume_min"
	ociFieldRedoVolumeGrowthMax  = "redo_volume_growth_max"

	//-- xstream specific
	ociFieldXStream                = "xstream"
	ociFieldXSOutboundServerName   = "outbound_server_name"
	ociFieldXSCreateOutboundServer = "create_outbound_server"
	ociFieldXSClientLibraryPath    = "client_library_path"

	//-- snapshot specific
	ociFieldSnapshotFilters = "snapshot_filters"

	//-- default values
	shutdownTimeout      = 5 * time.Second
	defaultSocketTimeout = 300
)

func init() {
	service.MustRegisterBatchInput("oracledb_cdc", oracleDBStreamConfigSpec, newOracleDBCDCInput)
}

var oracleDBStreamConfigSpec = service.NewConfigSpec().
	Categories("Services").
	Version("4.83.0").
	Summary("Enables Change Data Capture by consuming from OracleDB.").
	Description(`Streams changes from an Oracle database for Change Data Capture (CDC). Use the ` + "`" + ociFieldSnapshotMode + "`" + ` field to control whether existing data is captured in an initial snapshot before streaming changes.

== Metadata

This input adds the following metadata fields to each message:

- ` + "`database_schema`" + `: The database schema for the table where the message originates from.
- ` + "`table_name`" + `: Name of the table that the message originated from.
- ` + "`operation`" + `: Type of operation that generated the message: ` + "`read`" + `, ` + "`delete`" + `, ` + "`insert`" + `, or ` + "`update`" + `. ` + "`read`" + ` is from messages that are read in the initial snapshot phase.
- ` + "`scn`" + `: The System Change Number in Oracle. Messages published as part of a snapshot will contain Oracle's current SCN captured at time of snapshot.
- ` + "`transaction_id`" + `: The Oracle transaction ID in ` + "`USN.SLOT.SEQ`" + ` format, identifying the transaction that produced the change. Not present on snapshot (` + "`read`" + `) messages.
- ` + "`source_ts_ms`" + `: The timestamp of when Oracle wrote the change record into the redo log, expressed as milliseconds since the Unix epoch. This reflects the database server's wall-clock time at the moment the DML executed, not the transaction commit time. The host wall-clock time is converted to UTC using the database's current UTC offset (from ` + "`SYSTIMESTAMP`" + `), refreshed each mining cycle. A change mined after a daylight saving transition that happened after it was written is off by the DST difference (typically one hour). Not present on snapshot (` + "`read`" + `) messages.
- ` + "`commit_ts_ms`" + `: The timestamp of the transaction commit, expressed as milliseconds since the Unix epoch. Sourced from ` + "`V$LOGMNR_CONTENTS.TIMESTAMP`" + ` on the COMMIT redo record: this is Oracle's wall-clock time when the commit was written to the redo log, not a dedicated commit-timestamp column. The host wall-clock time is converted to UTC using the database's current UTC offset (from ` + "`SYSTIMESTAMP`" + `), refreshed each mining cycle. A change mined after a daylight saving transition that happened after it was written is off by the DST difference (typically one hour). For snapshot (` + "`read`" + `) messages, this reflects Oracle's ` + "`SYSTIMESTAMP`" + ` at the moment the snapshot SCN was captured, so all snapshot messages share the same value.
- ` + "`username`" + `: The Oracle database username of the session that performed the DML, sourced from ` + "`V$LOGMNR_CONTENTS.USERNAME`" + `. Not present on snapshot (` + "`read`" + `) messages, nor on change messages where Oracle reports a NULL or empty username.
- ` + "`rs_id`" + `: The LogMiner record set ID from ` + "`V$LOGMNR_CONTENTS.RS_ID`" + `, identifying the redo record that produced the change. Use ` + "`rs_id`" + `, ` + "`ssn`" + ` and ` + "`row_seq`" + ` together to identify one row change and to order the changes of a transaction. Not present on snapshot (` + "`read`" + `) messages, nor on LOB-only synthetic updates.
- ` + "`ssn`" + `: The SQL sequence number from ` + "`V$LOGMNR_CONTENTS.SSN`" + `. Compare it numerically. Not present whenever ` + "`rs_id`" + ` is not present.
- ` + "`row_seq`" + `: The position of the row change among the consecutive row changes that report the same ` + "`rs_id`" + ` and ` + "`ssn`" + `. It starts at 0 in redo order. Oracle reports the same ` + "`rs_id`" + ` and ` + "`ssn`" + ` for every row of an array DML redo record, such as a bulk ` + "`DELETE`" + ` of up to 255 rows. This field tells those rows apart. It is 0 for every other change. LogMiner returns the rows of one redo record one after the other, and the connector counts them in that order. Compare it numerically. Not present whenever ` + "`rs_id`" + ` is not present.
- ` + "`schema`" + `: The table schema, for use with schema-aware downstream processors such as ` + "`schema_registry_encode`" + `. When new columns are detected in CDC events, the schema is automatically refreshed from the Oracle catalog. Dropped columns are reflected after a connector restart. ` + "`DATE`" + ` columns are declared as timestamps in milliseconds, and every ` + "`TIMESTAMP`" + ` variant is declared in microseconds.

== Permissions

Streaming reads ` + "`V$THREAD`" + ` to avoid reading past changes the database has not yet written to the redo log. The Connect user must be able to read it. ` + "`SELECT_CATALOG_ROLE`" + ` and ` + "`SELECT ANY DICTIONARY`" + ` both cover it. Otherwise run ` + "`GRANT SELECT ON V_$THREAD TO <user>`" + `.

When using the default Oracle based cache, the Connect user requires permission to create tables and stored procedures, and the ` + "`rpcn`" + ` schema must already exist. Refer to ` + "`" + ociFieldCheckpointCacheTableName + "`" + ` for more information.

When ` + "`" + ociFieldMaxParallelSnapshotTables + "`" + ` is greater than 1, tables with an enabled and validated primary key and no ` + "`" + ociFieldSnapshotFilters + "`" + ` entry are considered for splitting into parallel chunks. Planning and reading those chunks uses flashback queries (` + "`AS OF SCN`" + `) pinned to the SCN captured at the start of the snapshot. For tables it does not own, the Connect user then requires the ` + "`FLASHBACK`" + ` object privilege on each table (` + "`GRANT FLASHBACK ON <schema>.<table> TO <user>`" + `) or ` + "`GRANT FLASHBACK ANY TABLE TO <user>`" + `, in addition to ` + "`SELECT`" + `. A table the user can't read with flashback queries isn't split: a warning is logged and a single reader reads it with a full scan, as when ` + "`" + ociFieldMaxParallelSnapshotTables + "`" + ` is 1. Because every chunk reads as of that one SCN, the database's undo retention must also cover the full duration of the snapshot, otherwise reads fail with ORA-01555 (snapshot too old).

== Performance

Streaming throughput is bounded by the LogMiner session, not by CPU. Each pipeline mines the redo stream through a single synchronous LogMiner reader, so adding cores to Redpanda Connect does not raise the capture rate. To capture more aggregate change volume from one database, run multiple pipelines that each ` + "`include`" + ` a disjoint set of tables. Every pipeline gets its own LogMiner reader.

Large transactions and driver fetch size: left to itself, the Oracle driver sizes each fetch to roughly 128 KiB based on the declared maximum width of the selected columns. As a result, wide columns such as LogMiner's redo SQL yield only a handful of rows per network round trip. This can make large committed transactions appear minutes late while the database, network and connector all look idle. Each round trip costs a full network exchange, and a large transaction requires thousands of them. The connector therefore fetches ` + "`" + ociFieldPrefetchRows + "`" + ` rows per round trip (500 by default). Raise it for large transactions over high-latency links. A ` + "`PREFETCH_ROWS`" + ` query parameter in ` + "`" + ociFieldConnectionString + "`" + ` takes precedence over the field.

Unresponsive databases: if the database stops responding without closing the connection, a query can wait indefinitely while the input still reports as connected. The connector therefore limits each network read from and write to the database to ` + "`" + ociFieldSocketTimeout + "`" + ` seconds. When it's exceeded, the query fails, and the input reconnects and resumes from its last checkpoint. Recovery can take a few multiples of ` + "`" + ociFieldSocketTimeout + "`" + `, because shutting down the stalled session and each failed reconnect attempt also wait for it. The limit applies to every individual read and write on every connection the input opens, including snapshot queries. It is not a limit on a whole query, because it restarts with each read or write. It must exceed the longest time Oracle takes to return the first rows of any query. A ` + "`TIMEOUT`" + `, ` + "`READ TIMEOUT`" + ` or ` + "`SOCKET TIMEOUT`" + ` query parameter in ` + "`" + ociFieldConnectionString + "`" + `, matched case-insensitively, takes precedence over the field.

The checkpoint advances about every 10 seconds after every delivered batch is acknowledged, also while the monitored tables are idle. On an idle database it can stay up to ` + "`" + ociFieldLogMiner + "." + ociFieldMinSCNWindowSize + "`" + ` SCNs behind the current SCN, because the input does not mine smaller ranges. It can trail further still, because mining never advances past the point up to which the log writer has written redo. That point can lag slightly behind the current SCN. The checkpoint never moves past the start of a transaction that is still open. With ` + "`" + ociFieldBatching + ".count`" + ` and no ` + "`" + ociFieldBatching + ".period`" + `, rows can wait in the batcher until more rows arrive, and the checkpoint does not advance until they flush. Set a ` + "`period`" + ` to prevent this. Keep redo logs for longer than the longest open transaction and the longest pipeline outage. If the checkpointed SCN is no longer available, the input cannot resume and fails with ORA-01291. Alert on a stagnant checkpoint SCN or repeated ORA errors.

A flashback or point-in-time recovery on the source database followed by ` + "`OPEN RESETLOGS`" + ` permanently invalidates any checkpoint taken before that event. The checkpoint belongs to a prior database incarnation, and no log file from either incarnation covers the gap. This is a different failure from the retention case above, and it surfaces as ORA-01291. Increasing retention will not help, because the problem is incarnation identity rather than log availability. Recovery always requires clearing the connector's checkpoint so it resumes from the database's current SCN. With the default Oracle-based checkpoint cache, the checkpoint row lives in the same database, so the flashback rolls it back rather than clearing it. It must be deleted explicitly. Clearing the checkpoint alone loses any changes committed between the last checkpoint and the restart. To avoid that gap, clear the checkpoint and set ` + "`" + ociFieldSnapshotMode + "`" + ` to ` + "`snapshot_and_stream`" + ` together. Setting ` + "`" + ociFieldSnapshotMode + "`" + ` alone has no effect, since a checkpoint that is still present skips snapshotting entirely.
		`).
	Field(service.NewStringField(ociFieldConnectionString).
		Description("The connection string of the Oracle database to connect to. You can supply additional connection options as URL query parameters, for example: `oracle://user:password@host:1522/service?WALLET=/opt/oracle/wallet&SSL=true`.").
		ShortDescription("The connection string of the Oracle database. Options may be supplied as URL query parameters.").
		Example("oracle://username:password@host:port/service_name").
		Example("oracle://user:password@host:1522/service?WALLET=/opt/oracle/wallet&SSL=true"),
	).
	Field(service.NewStringField(ociFieldWalletPath).
		Description("Path to the Oracle Wallet directory. When set, this automatically enables SSL. The directory must contain either `cwallet.sso` (auto-login, does not require a password) or `ewallet.p12` (requires `wallet_password`).").Version("4.87.0").
		ShortDescription("Path to the Oracle Wallet directory, which enables SSL automatically.").
		Example("/opt/oracle/wallet").
		Optional(),
	).
	Field(service.NewStringField(ociFieldWalletPassword).
		Secret().
		Description(`Password for the ` + "`" + `ewallet.p12` + "`" + ` PKCS#12 wallet file. Only use this when the wallet directory contains ` + "`" + `ewallet.p12` + "`" + ` rather than ` + "`" + `cwallet.sso` + "`" + `.`).Version("4.87.0").
		ShortDescription("Password for the ewallet.p12 wallet file. Not needed when the wallet directory holds cwallet.sso.").
		Optional(),
	).
	Field(service.NewIntField(ociFieldPrefetchRows).
		Description("The number of rows fetched per network round-trip, for both snapshot and streaming reads. Higher values mean fewer round-trips but more memory per fetch, for each table snapshotted in parallel. A `PREFETCH_ROWS` query parameter in `connection_string` takes precedence.").Version("4.111.0").
		ShortDescription("Rows fetched per network round-trip from Oracle; raising this can reduce round-trip-bound read latency for wide rows at the cost of increased memory.").
		Default(500).
		LintRule(`root = if this <= 0 { [ "` + ociFieldPrefetchRows + ` must be greater than 0" ] }`),
	).
	Field(service.NewIntField(ociFieldSocketTimeout).
		Description("The maximum number of seconds to wait for each network read from or write to the database, on every connection the input opens, during both snapshot and streaming. It restarts with each read or write, so it does not limit how long a whole query takes. When it's exceeded, the query fails and the input reconnects, resuming from its last checkpoint. This prevents the input from hanging indefinitely if the database stops responding without closing the connection. It must exceed the longest time Oracle takes to return the first rows of any query, such as a snapshot query against a large table. Set to `0` to disable. A `TIMEOUT`, `READ TIMEOUT` or `SOCKET TIMEOUT` query parameter in `connection_string`, matched case-insensitively, takes precedence.").
		ShortDescription("Maximum seconds to wait for each network read or write to Oracle before failing and reconnecting. Set to 0 to disable it.").
		Default(defaultSocketTimeout).
		LintRule(`root = if this < 0 { [ "` + ociFieldSocketTimeout + ` must be greater than or equal to 0" ] }`).
		Version("4.120.0"),
	).
	Field(service.NewBoolField(ociFieldStreamSnapshot).
		Description("If set to true, the connector will query all the existing data as a part of snapshot process. Otherwise, it will start from the current System Change Number position.").
		ShortDescription("Query all existing data as a snapshot first. Otherwise streaming starts from the current SCN.").
		Example(true).
		Default(false).
		Deprecated(),
	).
	Field(service.NewStringEnumField(ociFieldSnapshotMode,
		string(SnapshotModeNone),
		string(SnapshotModeSnapshotOnly),
		string(SnapshotModeSnapshotAndStream)).
		Description("Controls snapshot behavior. `none` (default) skips snapshotting and starts streaming from the current SCN. `snapshot_only` performs a full snapshot, persists the SCN checkpoint, then stops without streaming. `snapshot_and_stream` performs a full snapshot then transitions to streaming. Only tables with a `" + ociFieldSnapshotFilters + "` entry are snapshotted in primary key order. Rows of other tables arrive in no guaranteed order.").
		ShortDescription("Controls snapshot behaviour, from skipping it entirely to a full snapshot before streaming.").
		Optional().
		Version("4.99.0"),
	).
	Field(service.NewStringAnnotatedEnumField(ociFieldUnboundedNumberHandling, map[string]string{
		string(replication.UnboundedNumberPrecise): "Emit these columns as arbitrary-precision decimals: schema type `BIG_DECIMAL` and canonical decimal string values. Lossless.",
		string(replication.UnboundedNumberFloat64): "Emit these columns as `FLOAT64` with float64 values, in both snapshot and streaming. Loses precision beyond roughly 15 to 17 significant digits. Integer values above 2^53 are rounded, so distinct keys can become equal.",
	}).
		Description("Controls how `NUMBER` columns with no exact bounded representation are typed and emitted. These are `NUMBER` with no declared precision or scale (which includes `FLOAT`), and `NUMBER` with a negative scale. They also include `NUMBER` with a scale greater than its precision, and `NUMBER` with a precision above the bounded decimal limit. Columns that map to an integer or a bounded decimal are unaffected. Changing this changes the emitted `schema` metadata for the affected columns, so a downstream schema registry subject sees a different type for them.").
		ShortDescription("Whether unbounded Oracle NUMBER columns are emitted as exact decimals or as float64.").
		Default(string(replication.UnboundedNumberPrecise)).
		Advanced().
		Version("4.122.0"),
	).
	Field(cdcreplication.MaxParallelSnapshotTablesField("Each reader reads one table, or one range chunk of a large table. Tables are only split into chunks when this is greater than 1.\n\nA table is not split, and is read by a single reader alongside the other tables, when it has a `" + ociFieldSnapshotFilters + "` entry. The same is true when it has no primary key, or one that isn't enabled and validated, or when it has too few distinct keys to split. It is also true when it has a key that must be sampled (anything other than a single NUMBER, FLOAT, DATE or TIMESTAMP column) but no optimizer statistics.\n\nTables are split into at most one chunk per 10,000 rows, so tables with fewer than 20,000 rows aren't split. The row count comes from the table's optimizer statistics. When those are missing or show fewer than 20,000 rows, for example because they're stale, the connector counts the table's rows instead, stopping once it has counted enough to plan every chunk.\n\nEach parallel reader holds its own database connection, so keep this well below the database's `processes` and `sessions` limits, allowing for the other connections the database serves. If the database runs out of connections, readers wait for one to be released and retry with backoff. The snapshot fails only if no reader can get a connection in time. See `" + ociFieldSnapshotConnBackoff + "`.").
		LintRule(`root = if this <= 0 { [ "` + ociFieldMaxParallelSnapshotTables + ` must be greater than 0" ] }`),
	).
	Field(service.NewIntField(ociFieldSnapshotMaxBatchSize).
		Description("The maximum number of rows fetched per query when taking a snapshot of a table that is paged by primary key. This applies to tables with a `" + ociFieldSnapshotFilters + "` entry configured. It also applies to tables with a primary key that are split into parallel range chunks, which happens only when `" + ociFieldMaxParallelSnapshotTables + "` is greater than 1. All other tables are streamed through a single unordered cursor, where this value only paces how often a cancellation is checked.").
		Default(1000).
		LintRule(`root = if this <= 0 { [ "` + ociFieldSnapshotMaxBatchSize + ` must be greater than 0" ] }`),
	).
	Field(service.NewBackOffField(ociFieldSnapshotConnBackoff, false, replication.DefaultSnapshotConnBackoff()).
		Description("Instead of failing a snapshot, the connector retries acquiring a connection when the database has no capacity for another one, for example when `" + ociFieldMaxParallelSnapshotTables + "` exceeds its `processes` or `sessions` limits. Readers wait for a connection to be released, retrying with exponential backoff. The snapshot fails only if a reader can't get one within `" + ociFieldSnapshotConnBackoff + ".max_elapsed_time` while no other reader holds a connection. While another reader holds one, the snapshot is still progressing, so the reader keeps waiting.").
		Version("4.118.0").
		Advanced(),
	).
	// logminer config
	Field(service.NewObjectField(ociFieldLogMiner,
		service.NewIntField(ociFieldSCNWindowSize).
			Description(`The SCN range to mine per cycle. Each cycle reads changes between the current SCN and current SCN + `+ociFieldSCNWindowSize+`. Smaller values mean more frequent queries with lower memory usage but higher overhead; larger values reduce query frequency and improve throughput at the cost of higher memory usage per cycle.`).
			Default(logminer.DefaultSCNWindowSize),
		service.NewIntField(ociFieldMinSCNWindowSize).
			Description("The minimum SCN gap required before starting a new LogMiner session. When the gap between the connector's current position and the database's current SCN is smaller than this value, the mining cycle is skipped and the connector backs off instead. This prevents excessive LogMiner start/stop cycles on low-traffic databases where Oracle background activity advances the SCN without producing relevant events. This gate applies regardless of `"+ociFieldWindowStrategy+"`. Set to 0 to disable.").Version("4.97.0").
			ShortDescription("The minimum SCN gap required before a new LogMiner session is started.").
			Default(logminer.DefaultMinSCNWindowSize),
		service.NewIntField(ociFieldMaxSCNWindowSize).
			Description(`The maximum SCN range that can be mined in a single cycle. The window starts at `+ociFieldSCNWindowSize+` and grows by `+ociFieldSCNWindowSize+` each cycle that ends at the cap (backlog present), up to this limit. It shrinks by the same step each cycle that catches up to the database. This allows the connector to automatically mine larger windows during heavy backlog and smaller windows during steady state.`).Version("4.97.0").
			Default(logminer.DefaultMaxSCNWindowSize),
		service.NewStringEnumField(ociFieldWindowStrategy, string(logminer.WindowStrategySCNWindow), string(logminer.WindowStrategyRedoVolume)).
			Description(`Controls how the SCN range mined per cycle is sized:

- `+"`"+string(logminer.WindowStrategySCNWindow)+"` (default): Grows and shrinks a fixed SCN increment (`"+ociFieldSCNWindowSize+"`) based on its backlog, bounded by `"+ociFieldMinSCNWindowSize+"` and `"+ociFieldMaxSCNWindowSize+"`"+`.
- `+"`"+string(logminer.WindowStrategyRedoVolume)+"`: Sizes the range by a fixed redo-volume budget calculated by log size (configured by `"+ociFieldRedoVolumeMin+"` and `"+ociFieldRedoVolumeGrowthMax+"`), independent of raw SCN movement. This can be helpful when a database's SCN can advance without matching real transaction volume (for example, a Multitenant Container Database (CDB) shared SCN bumped by another Pluggable Database (PDB)), since `"+string(logminer.WindowStrategySCNWindow)+"` would otherwise burn cycles growing its window over mostly-empty ranges, while `"+string(logminer.WindowStrategyRedoVolume)+"` sizes each cycle by the redo it actually reads. On Real Application Clusters (RAC), the `"+string(logminer.WindowStrategyRedoVolume)+"` budget applies per open thread, so volume mined per cycle scales with the number of open threads.\n\nThe input fails at startup if a field that belongs to the other strategy is set to a value other than its default.").
			ShortDescription("How the mined SCN range per cycle is sized: by a growing/shrinking SCN window, or by a fixed redo-volume budget.").
			Default(string(logminer.WindowStrategySCNWindow)).
			Advanced(),
		service.NewIntField(ociFieldRedoVolumeMin).
			Description("The approximate minimum number of redo logs to read per redo thread in each mining cycle. Consider increasing this value if redo logs are small and rotate frequently, decreasing if redo logs are very large. Only applies when `"+ociFieldWindowStrategy+"` is `"+string(logminer.WindowStrategyRedoVolume)+"`.").
			ShortDescription("The minimum redo volume, in multiples of the online redo log size, mined per cycle per redo thread, under the "+string(logminer.WindowStrategyRedoVolume)+" window strategy.").
			Default(logminer.DefaultRedoVolumeMin).
			Advanced(),
		service.NewIntField(ociFieldRedoVolumeGrowthMax).
			Description("The ceiling the per-thread redo-volume budget can grow to. The ceiling applies independently to each open redo thread, so on Real Application Clusters (RAC) configurations the total volume mined per cycle scales with the number of threads. The budget starts at `"+ociFieldRedoVolumeMin+"` and grows automatically whenever something prevents the mining window from advancing, such as a long-running transaction holding it in place or a redo log being recycled mid-query, up to this limit. Only applies when `"+ociFieldWindowStrategy+"` is `"+string(logminer.WindowStrategyRedoVolume)+"`.").
			ShortDescription("The maximum redo volume the per-thread budget grows to, under the "+string(logminer.WindowStrategyRedoVolume)+" window strategy.").
			Default(logminer.DefaultRedoVolumeGrowthMax).
			Advanced(),
		service.NewDurationField(ociFieldBackoffInterval).
			Description("The interval between attempts to check for new changes once all data is processed. For low traffic tables increasing this value can reduce network traffic to the server.").
			ShortDescription("Interval between checks for new changes once all data is processed.").
			Default(logminer.DefaultMiningBackoffInterval.String()).
			Example("5s").Example("1m"),
		service.NewDurationField(ociFieldMiningInterval).
			Description("The interval between mining cycles during normal operation. Controls how frequently LogMiner polls for new changes when not caught up.").
			ShortDescription("Interval between mining cycles, controlling how often LogMiner polls for new changes.").
			Default(logminer.DefaultMiningInterval.String()).
			Example("100ms").Example("1s"),
		service.NewStringField(ociFieldMiningStrategy).
			Description("Controls how LogMiner retrieves data dictionary information. `online_catalog` uses the current data dictionary for best performance but cannot capture DDL changes. Currently, only `online_catalog` is supported.").
			ShortDescription("How LogMiner retrieves data dictionary information. online_catalog performs best but cannot capture DDL.").
			Default(logminer.DefaultMiningStrategy),
		service.NewIntField(ociFieldMaxTransactionEvents).
			Description("The maximum number of events that can be buffered for a single transaction. If a transaction exceeds this limit it is discarded. Set to 0 to disable the limit.").
			ShortDescription("Maximum events buffered for a single transaction. Exceeding it discards the transaction. Set to 0 to disable.").
			Default(logminer.DefaultMaxTransactionEvents),
		service.NewDurationField(ociFieldMaxTransactionAge).
			Description("The longest a transaction may stay open. A transaction open for longer is discarded. The age is measured on the database's clock, not the connector's. Set to 0 to disable. While a transaction is open, the reader re-reads redo from the start of that transaction in every mining cycle. This is because LogMiner can hold back a row of a table with a LOB column until later redo is read. It applies to every open transaction, including one that has not changed a captured table, such as a session left idle in a transaction on another table. Such a transaction also holds back the checkpoint. A long-open transaction on a busy database therefore slows the reader. One that stays open for longer than archived redo logs are retained stops the connector, because the redo from its start is no longer available. Set this below the archived log retention to prevent that.").Version("4.123.0").
			ShortDescription("Longest a transaction may stay open before it is discarded. Set to 0 to disable.").
			Default(logminer.DefaultMaxTransactionAge.String()).
			Example("30m").
			LintRule(`root = if this.parse_duration().catch(0) < 0 { [ "`+ociFieldMaxTransactionAge+` must be 0 or greater" ] }`).
			Advanced(),
		service.NewBoolField(ociFieldLOBEnabled).
			Description("When enabled, large object (CLOB, BLOB) columns are included in both snapshot and streaming change events. When disabled, these columns are still present but contain no values. Enabling this option introduces additional performance overhead and increases memory requirements. While a transaction that changed a LOB stays open, every mining window re-reads redo back to the start of that transaction, because LogMiner can only rebuild a LOB from a session that starts before it. Long-running transactions with LOB changes therefore increase mining work, and a window can read more redo than the scn_window_size and redo_volume settings imply.").Version("4.84.1").
			ShortDescription("Include large object (CLOB, BLOB) columns in snapshot and change events. They are empty when disabled.").
			Default(logminer.DefaultLOBEnabled),
		service.NewStringField(ociFieldTransactionCache).
			Description(`A xref:components:caches/about.adoc[cache resource] to use for buffering in-flight transactions. When set, DML events are serialized and stored in the named cache rather than held in memory, reducing connector memory usage for workloads with large or long-running transactions. If not set, an in-memory buffer is used.

Each in-flight transaction is stored as N+1 cache entries: one metadata key holding the transaction ID, start SCN, and event count; and one event key per DML event. A transaction with 1000 events occupies 1001 cache entries. Each AddEvent call writes exactly two keys regardless of how many events the transaction has already accumulated.

This cache is designed for low-latency stores with cheap per-operation cost. Redis and Memcached are the recommended backends. The built-in `+"`"+`memory:{}`+"`"+` cache works but provides no durability across restarts. High-latency or per-request-cost stores such as S3 or DynamoDB are not recommended. A transaction with 1000 events generates approximately 3000 cache operations across its lifetime, and because LogMiner processes events on a single goroutine, per-call latency directly reduces throughput. A backend that causes timeouts or errors will also cause the mining cycle to restart from an earlier checkpoint SCN, which can result in duplicate event delivery.`).Version("4.94.0").
			ShortDescription("A cache resource for buffering in-flight transactions, where DML events are serialized and stored.").
			Optional(),
		service.NewStringField(ociFieldTransactionCacheKey).
			Description("The key prefix used when storing transactions in `"+ociFieldTransactionCache+"`. An alternative prefix must be set if multiple `oracledb_cdc` inputs share the same cache resource, since Oracle transaction IDs (USN.SLOT.SEQ) are only unique within a single Oracle instance and would otherwise collide.").Version("4.94.0").
			Default(logminer.DefaultTransactionCacheKey).
			Optional(),
		service.NewDurationField(ociFieldMaxSessionAge).
			Description("The maximum duration a single LogMiner session may stay open before being forcibly ended and restarted, even if the underlying redo log files haven't changed. By default, a LogMiner session is only restarted when a redo log switch is detected. On databases where switches are infrequent, a session can stay open for a long time, and LogMiner has been observed to accumulate server-side PGA memory (particularly around online catalog dictionary lookups) until Oracle terminates the session with ORA-04036. Setting this forces a periodic restart independent of log switches. Set to 0 (default) to disable and restart only on log switches.").Version("4.103.2").
			ShortDescription("Maximum duration before a LogMiner session is force-restarted, independent of redo log switches.").
			Default(logminer.DefaultMaxSessionAge.String()).
			Example("20m").
			LintRule(`root = if this.parse_duration().catch(0) < 0 { [ "`+ociFieldMaxSessionAge+` must be 0 or greater" ] }`).
			Optional(),
	).Description("LogMiner configuration settings. LogMiner is the default way to read changes. It cannot be combined with `" + ociFieldXStream + "`."),
	).
	// xstream config
	Field(service.NewObjectField(ociFieldXStream,
		service.NewStringField(ociFieldXSOutboundServerName).
			Description("The name of the XStream outbound server to attach to. Only one client can attach to an outbound server at a time, so each pipeline needs its own. The connection user must be the connect user of the outbound server.").
			ShortDescription("The name of the XStream outbound server to attach to.").
			Example("RPCN_XOUT").
			LintRule(`root = if this == "" { [ "must not be empty" ] } else if this.length() > 30 { [ "must not exceed 30 characters" ] }`),
		service.NewBoolField(ociFieldXSCreateOutboundServer).
			Description("Whether to create the outbound server, for the tables matched by `"+ociFieldTablesInclude+"` and `"+ociFieldTablesExclude+"`, when it does not exist. This calls `DBMS_XSTREAM_ADM.CREATE_OUTBOUND`, so the connection user needs the `XSTREAM_CAPTURE` role. An outbound server that already exists is used as it is, even if it captures a different set of tables. The connector never drops the outbound server: drop it with `DBMS_XSTREAM_ADM.DROP_OUTBOUND` when the pipeline is retired, otherwise the database keeps the redo logs that the server still needs.").
			ShortDescription("Create the outbound server for the included tables when it does not exist.").
			Default(false),
		service.NewStringField(ociFieldXSClientLibraryPath).
			Description("The path of the Oracle client library (`libclntsh.so`), which XStream requires. When not set, the library is loaded from the system library search path (for example `LD_LIBRARY_PATH`). The first `oracledb_cdc` input that connects decides which library the process loads.").
			ShortDescription("The path of the Oracle client library (libclntsh.so). Defaults to the system library search path.").
			Example("/opt/oracle/instantclient_23_26/libclntsh.so").
			Optional().
			Advanced(),
		service.NewBoolField(ociFieldLOBEnabled).
			Description("When enabled, large object (CLOB, BLOB) columns are included in both snapshot and streaming change events. When disabled, these columns are still present but contain no values.").
			ShortDescription("Include large object (CLOB, BLOB) columns in snapshot and change events. They are empty when disabled.").
			Default(xstream.DefaultLOBEnabled),
	).Description("XStream configuration settings. When set, the input reads changes from an XStream outbound server and not from LogMiner. It cannot be combined with `" + ociFieldLogMiner + "` settings.\n\nXStream requires the Oracle client library (Oracle Instant Client) on the host that runs Redpanda Connect, on Linux or macOS. The database must be in `ARCHIVELOG` mode with `enable_goldengate_replication` set to `TRUE`. In Oracle Database Enterprise Edition, XStream requires an Oracle GoldenGate license.\n\nThe Oracle client makes the XStream connection, and it does not use `" + ociFieldWalletPath + "`, `" + ociFieldSocketTimeout + "` or the query parameters of `" + ociFieldConnectionString + "`.\n\nThe outbound server sends each transaction after it commits, and the input holds the rows of one transaction in memory until its commit arrives, so memory use grows with the size of the largest transaction.\n\nMetadata differences from LogMiner: `rs_id`, `ssn` and `row_seq` are not set. `username` is only set when the capture process of the outbound server includes the `username` attribute, which the input requests when it creates the server. `source_ts_ms` and `commit_ts_ms` come from the source time of the row and of the commit that the outbound server reports.\n\nChanges made through `DBMS_LOB` (piecewise LOB writes, trims and erases) are not captured. LOB values that are written with `INSERT` and `UPDATE` statements are.").
		Optional().
		Version("4.121.0"),
	).
	Field(service.NewStringMapField(ociFieldSnapshotFilters).
		Description(`A map of fully-qualified table names (for example ` + "`" + `SCHEMA.TABLE` + "`" + `) to SQL ` + "`" + `SELECT` + "`" + ` queries that override the default snapshot query for each table. Use this to filter or shape the rows captured during the initial snapshot.

Each query must project every column of the table's primary key (all columns of a composite key), even if it otherwise selects only a subset of columns. During a snapshot, Redpanda Connect pages through a table's rows by filtering and sorting on the full primary key against the query's own result set. If a primary key column isn't projected, the snapshot fails part-way through, after the first batch of rows is read.

A table with a query here is never split into parallel chunks, whatever ` + "`" + ociFieldMaxParallelSnapshotTables + "`" + ` is set to. A single reader pages through it in one ` + "`READ ONLY`" + ` transaction. It is also read without flashback queries (` + "`AS OF SCN`" + `), so it reflects the table when that transaction starts rather than the SCN captured at the start of the snapshot.`).Version("4.101.0").
		ShortDescription("A map of fully-qualified table names to SELECT queries, overriding the default snapshot query per table.").
		Example(map[string]any{
			"TESTDB.USERS":    "SELECT * FROM TESTDB.USERS",
			"TESTDB.PRODUCTS": "SELECT * FROM TESTDB.PRODUCTS WHERE ID > 1000",
		}).
		Optional(),
	).
	Field(service.NewStringListField(ociFieldTablesInclude).
		Description("Regular expressions for tables to include. Tables owned by common users, whose names start with `C##`, are never captured, even when a pattern matches them.").
		Example("SCHEMA.PRODUCTS"),
	).
	Field(service.NewStringListField(ociFieldTablesExclude).
		Description("Regular expressions for tables to exclude.").
		Example("SCHEMA.PRIVATETABLE").
		Optional(),
	).
	Field(service.NewStringField(ociFieldCheckpointCache).
		Description("A xref:components:caches/about.adoc[cache resource] to use for storing the current System Change Number (SCN) that has been successfully delivered. This allows Redpanda Connect to continue from that SCN upon restart, rather than consume the entire state of OracleDB redo logs. If not set, the default Oracle-based cache is used. See `" + ociFieldCheckpointCacheTableName + "` for more information.").
		Optional(),
	).
	Field(service.NewStringField(ociFieldCheckpointCacheTableName).
		Description("The identifier for the checkpoint cache table name. If no `" + ociFieldCheckpointCache + "` field is specified, this input will automatically create a table and stored procedure under the `rpcn` schema to act as a checkpoint cache. This table stores the latest processed System Change Number (SCN) that has been successfully delivered, allowing Redpanda Connect to resume from that point upon restart rather than reconsume the entire redo log. When `" + ociFieldPDBName + "` is set and this field is left at its default value, the table name is automatically derived per PDB (for example, `RPCN.CDC_CHECKPOINT_MYPDB`) to avoid SCN collisions between pipelines monitoring different PDBs. Set this field explicitly to opt out of that auto-derivation.").
		Default(defaultCheckpointCache).
		Example("RPCN.CHECKPOINT_CACHE").
		Optional(),
	).
	Field(service.NewStringField(ociFieldCheckpointCacheKey).
		Description("The key to use to store the snapshot position in `" + ociFieldCheckpointCache + "`. An alternative key can be provided if multiple CDC inputs share the same cache.").
		Default("oracledb_cdc").
		LintRule(`root = if this == "" { [ "must not be empty" ] } else if this.length() > ` + strconv.Itoa(checkpointCacheKeyLimit) + ` { [ "must not exceed ` + strconv.Itoa(checkpointCacheKeyLimit) + ` characters" ] }`).
		Optional(),
	).
	Field(service.NewIntField(ociFieldCheckpointLimit).
		Description("The maximum number of messages that can be processed at a given time. Increasing this limit enables parallel processing and batching at the output level. Any given System Change Number (SCN) will not be acknowledged unless all messages under that offset are delivered in order to preserve at least once delivery guarantees.").
		ShortDescription("The maximum number of messages that can be processed at a given time.").
		Default(1024),
	).
	Field(service.NewStringField(ociFieldPDBName).
		Description("The name of the pluggable database (PDB) to monitor. Set this field only when the connection reaches Oracle through the CDB root service. If the connection is already scoped to a PDB, the input fails at startup. When set, LogMiner output is scoped to this PDB via `SRC_CON_NAME` filtering and catalog queries use `ALTER SESSION SET CONTAINER` to switch context. Requires `GRANT SET CONTAINER TO <user> CONTAINER=ALL`. Leave this field unset to monitor the database that the connection is already scoped to.").Version("4.88.0").
		ShortDescription("The name of the pluggable database (PDB) to monitor.").
		Optional(),
	).
	Field(service.NewAutoRetryNacksToggleField()).
	Field(service.NewBatchPolicyField(ociFieldBatching))

type asyncMessage struct {
	msg   service.MessageBatch
	ackFn service.AckFunc
}

// Config is the configuration for a Oracle connector.
type Config struct {
	ConnectionString     string
	SnapshotMode         SnapshotMode
	UnboundedNumbers     replication.UnboundedNumberMode
	SnapshotMaxBatchSize int
	SnapshotMaxWorkers   int
	SnapshotConnBackoff  *backoff.ExponentialBackOff
	SnapshotFilters      map[string]string
	TablesFilter         *confx.RegexpFilter
	SCNCache             string
	SCNCacheKey          string
	CpCacheTableName     string
	PDBName              string
}

type oracleDBCDCInput struct {
	cfg Config
	// lmCfg is nil when the input streams from XStream, and xsCfg is nil when
	// it streams from LogMiner.
	lmCfg *logminer.Config
	xsCfg *xstream.Config
	db    *sql.DB

	res *service.Resources
	// publisher is rebuilt by Connect when poisoned, and read by ReadBatch
	// and Close on other goroutines: atomic so those reads can never observe
	// a torn or stale pointer and Close always stops the CURRENT publisher.
	publisher atomic.Pointer[batchPublisher]
	metrics   *service.Metrics

	stopSig          *shutdown.Signaller
	snapshotOnlyDone atomic.Bool
	log              *service.Logger
	cpCache          service.Cache

	// batching and checkpointLimit are retained so Connect can rebuild a
	// poisoned publisher (see batchPublisher.poisoned).
	batching        service.BatchPolicy
	checkpointLimit int

	// persistMu serializes cacheSCN writes and lastPersistedSCN keeps them
	// monotonic: ack functions run on concurrent pipeline goroutines, and
	// after a publisher rebuild a previous session's late acks may still
	// arrive - without ordering, a stale write could regress the durable
	// resume position.
	persistMu        sync.Mutex
	lastPersistedSCN replication.SCN

	// poolCloses tracks connection pools Connect is closing in the background,
	// so Close can wait for them.
	poolCloses sync.WaitGroup
}

func newOracleDBCDCInput(conf *service.ParsedConfig, resources *service.Resources) (s service.BatchInput, err error) {
	var (
		connectionString     string
		snapshotMode         SnapshotMode
		unboundedNumbers     replication.UnboundedNumberMode
		snapshotMaxWorkers   int
		snapshotMaxBatchSize int

		scnCache, scnCacheKey        string
		tableIncludes, tableExcludes []*regexp.Regexp
		batcher                      *service.Batcher
		cp                           *checkpoint.Capped[replication.SCN]
		cpCache                      service.Cache
		cpCacheTableName             string
		lmCfg                        *logminer.Config
		xsCfg                        *xstream.Config

		logger = resources.Logger()
	)

	if err := license.CheckRunningEnterprise(resources); err != nil {
		return nil, err
	}
	if connectionString, err = conf.FieldString(ociFieldConnectionString); err != nil {
		return nil, err
	}
	if snapshotMode, err = parseSnapshotMode(conf); err != nil {
		return nil, err
	}
	if unboundedNumbers, err = parseUnboundedNumberMode(conf); err != nil {
		return nil, err
	}
	if snapshotMaxWorkers, err = conf.FieldInt(ociFieldMaxParallelSnapshotTables); err != nil {
		return nil, err
	} else if snapshotMaxWorkers <= 0 {
		return nil, fmt.Errorf("%s must be greater than 0, got %d", ociFieldMaxParallelSnapshotTables, snapshotMaxWorkers)
	}
	if snapshotMaxBatchSize, err = conf.FieldInt(ociFieldSnapshotMaxBatchSize); err != nil {
		return nil, err
	} else if snapshotMaxBatchSize <= 0 {
		return nil, fmt.Errorf("%s must be greater than 0, got %d", ociFieldSnapshotMaxBatchSize, snapshotMaxBatchSize)
	}
	snapshotConnBackoff, err := conf.FieldBackOff(ociFieldSnapshotConnBackoff)
	if err != nil {
		return nil, err
	}
	if lmCfg, err = parseLogMinerConfig(conf); err != nil {
		return nil, err
	}
	if xsCfg, err = parseXStreamConfig(conf, connectionString); err != nil {
		return nil, err
	}
	if xsCfg != nil {
		// The spec gives every logminer field a default, so the block always
		// parses. It is in use only when a field differs from its default.
		if lmCfg != nil && *lmCfg != *logminer.NewDefaultConfig() {
			return nil, fmt.Errorf("%s and %s cannot both be set", ociFieldLogMiner, ociFieldXStream)
		}
		lmCfg = nil
	}

	// snapshot filters
	var snapshotFilters map[string]string
	if conf.Contains(ociFieldSnapshotFilters) {
		if snapshotFilters, err = conf.FieldStringMap(ociFieldSnapshotFilters); err != nil {
			return nil, err
		}
		if snapshotFilters, err = replication.NormalizeSnapshotFilterKeys(snapshotFilters); err != nil {
			return nil, fmt.Errorf("validating snapshot filters: %w", err)
		}
		if err := replication.ValidateSnapshotFilters(snapshotFilters); err != nil {
			return nil, fmt.Errorf("validating snapshot filters: %w", err)
		}
	}

	// tables
	if includes, err := conf.FieldStringList(ociFieldTablesInclude); err != nil {
		return nil, err
	} else if tableIncludes, err = confx.ParseRegexpPatterns(includes); err != nil {
		return nil, err
	}
	if excludes, err := conf.FieldStringList(ociFieldTablesExclude); err != nil {
		return nil, err
	} else if tableExcludes, err = confx.ParseRegexpPatterns(excludes); err != nil {
		return nil, err
	}

	// cache
	// if no cache component is specified then we fall back to default SQL based version
	if scnCacheKey, err = conf.FieldString(ociFieldCheckpointCacheKey); err != nil {
		return nil, err
	}
	if conf.Contains(ociFieldCheckpointCache) {
		if scnCache, err = conf.FieldString(ociFieldCheckpointCache); err != nil {
			return nil, err
		}
	}

	if cpCacheTableName, err = conf.FieldString(ociFieldCheckpointCacheTableName); err != nil {
		return nil, err
	}

	var pdbName string
	if conf.Contains(ociFieldPDBName) {
		if pdbName, err = conf.FieldString(ociFieldPDBName); err != nil {
			return nil, err
		}
		if pdbName != "" && !validOracleIdentifier.MatchString(pdbName) {
			return nil, fmt.Errorf("invalid pdb_name %q: must be a valid Oracle identifier (letters, digits, _ $ # — starting with a letter)", pdbName)
		}
		if pdbName != "" && cpCacheTableName == defaultCheckpointCache {
			cpCacheTableName = "RPCN.CDC_CHECKPOINT_" + strings.ToUpper(pdbName)
		}
		if lmCfg != nil {
			lmCfg.PDBName = pdbName
		}
		if xsCfg != nil {
			xsCfg.PDBName = pdbName
		}
	}

	// checkpointing
	var checkpointLimit int
	if checkpointLimit, err = conf.FieldInt(ociFieldCheckpointLimit); err != nil {
		return nil, err
	}
	cp = checkpoint.NewCapped[replication.SCN](int64(checkpointLimit))

	// batching
	var policy service.BatchPolicy
	if policy, err = conf.FieldBatchPolicy(ociFieldBatching); err != nil {
		return nil, err
	} else if policy.IsNoop() {
		policy.Count = 1
	}
	if batcher, err = policy.NewBatcher(resources); err != nil {
		return nil, err
	}

	// connecting string flags
	overrides := make(map[string]string)
	if err := parseWalletConfig(conf, overrides); err != nil {
		return nil, fmt.Errorf("parsing oracle wallet config: %w", err)
	}
	if xsCfg != nil && len(overrides) > 0 {
		return nil, fmt.Errorf("%s is not supported with %s: the Oracle client makes the XStream connection, so configure the wallet in its sqlnet.ora", ociFieldWalletPath, ociFieldXStream)
	}
	if err := parseSocketTimeoutConfig(conf, overrides, logger); err != nil {
		return nil, fmt.Errorf("parsing oracle %q config: %w", ociFieldSocketTimeout, err)
	}
	if prefetchRows, err := parsePrefetchRowsConfig(conf, overrides, logger); err != nil {
		return nil, fmt.Errorf("parsing oracle %q config: %w", ociFieldPrefetchRows, err)
	} else if lmCfg != nil {
		lmCfg.PrefetchRows = prefetchRows
	}

	if connectionString, err = buildConnectionString(connectionString, overrides, logger); err != nil {
		return nil, fmt.Errorf("building connection string: %w", err)
	}

	o := oracleDBCDCInput{
		cfg: Config{
			ConnectionString:     connectionString,
			SnapshotMode:         snapshotMode,
			UnboundedNumbers:     unboundedNumbers,
			SnapshotMaxWorkers:   snapshotMaxWorkers,
			SnapshotMaxBatchSize: snapshotMaxBatchSize,
			SnapshotConnBackoff:  snapshotConnBackoff,
			SnapshotFilters:      snapshotFilters,
			SCNCache:             scnCache,
			SCNCacheKey:          scnCacheKey,
			CpCacheTableName:     cpCacheTableName,
			PDBName:              pdbName,
			TablesFilter: &confx.RegexpFilter{
				Include: tableIncludes,
				Exclude: tableExcludes,
			},
		},
		lmCfg:           lmCfg,
		xsCfg:           xsCfg,
		res:             resources,
		log:             logger,
		metrics:         resources.Metrics(),
		stopSig:         shutdown.NewSignaller(),
		cpCache:         cpCache,
		batching:        policy,
		checkpointLimit: checkpointLimit,
	}

	pub := newBatchPublisher(batcher, cp, logger)
	pub.cacheSCN = o.cacheSCN
	o.publisher.Store(pub)

	defer func() {
		if err != nil {
			pub.Close()
		}
	}()

	// Has stopped is how we notify that we're not connected. This will get reset at connection time.
	o.stopSig.TriggerHasStopped()

	batchInput, err := service.AutoRetryNacksBatchedToggled(conf, &o)
	if err != nil {
		return nil, err
	}

	return conf.WrapBatchInputExtractTracingSpanMapping("oracledb_cdc", batchInput)
}

// rebuildPublisherIfPoisoned returns the current publisher, replacing it
// first when a failed send or a sealed flush queue poisoned it: the old
// generation is closed (in-flight ack functions keep resolving into the
// abandoned tracker, where cacheSCN's monotonic guard makes any stale
// persist a no-op) and a fresh batcher and tracker take its place, so the
// new session resumes from the last durable SCN.
func (o *oracleDBCDCInput) rebuildPublisherIfPoisoned() (*batchPublisher, error) {
	publisher := o.publisher.Load()
	if !publisher.poisoned() {
		return publisher, nil
	}
	if err := publisher.queue.Err(); err != nil {
		o.log.Warnf("Rebuilding publisher: rows were dropped, so the flush queue is sealed: %v", err)
	} else {
		o.log.Warn("Rebuilding publisher: a batch could not be handed to the pipeline, so the previous checkpoint tracker is pinned")
	}
	publisher.Close()
	batcher, err := o.batching.NewBatcher(o.res)
	if err != nil {
		return nil, fmt.Errorf("rebuilding batcher: %w", err)
	}
	publisher = newBatchPublisher(batcher, checkpoint.NewCapped[replication.SCN](int64(o.checkpointLimit)), o.log)
	publisher.cacheSCN = o.cacheSCN
	o.publisher.Store(publisher)
	return publisher, nil
}

func (o *oracleDBCDCInput) Connect(ctx context.Context) (resErr error) {
	var (
		userTables    []replication.UserTable
		columnLogging replication.ColumnLogging
		cachedSCN     replication.SCN
		isCDB         bool
	)
	defer func() {
		if hint := socketTimeoutHint(resErr); hint != "" {
			resErr = fmt.Errorf("%w%s", resErr, hint)
		}
	}()

	// A failed batch send leaves an unresolvable slot in the ordered tracker
	// (see sendTracked), and a sealed flush queue refuses every later batch
	// (see batchPublisher.queue), so a poisoned publisher can never checkpoint again.
	// Rebuild it with a fresh tracker: the new session resumes from the last
	// durable SCN, which is necessarily before the orphaned rows, and the old
	// session's late acks resolve into the abandoned tracker (cacheSCN's
	// monotonic guard turns any stale write into a no-op).
	publisher, err := o.rebuildPublisherIfPoisoned()
	if err != nil {
		return err
	}

	if o.db != nil {
		o.closeDBInBackground(o.db)
		o.db = nil
	}

	if o.db, err = sqlredact.Open("oracle", o.cfg.ConnectionString); err != nil {
		return fmt.Errorf("connecting to oracle database: %w", err)
	}
	defer func() {
		if resErr != nil {
			o.closeDBInBackground(o.db)
		}
	}()

	if err = o.db.PingContext(ctx); err != nil {
		return fmt.Errorf("validating connection to oracle database: %w", err)
	}

	if isCDB, err = o.detectContainerContext(ctx); err != nil {
		return fmt.Errorf("detecting current container context: %w", err)
	}

	// In CDB mode the auto-derived checkpoint table uses the common-user prefix C##RPCN.
	// At parse time we don't yet know if we're in CDB mode, so fix up the name here.
	cpCacheTable := o.cfg.CpCacheTableName
	if isCDB {
		cpCacheTable = cdbCheckpointTable(cpCacheTable)
	}

	// No cache specified, so use the default internal Oracle-based cache. It is
	// rebuilt on every connect along with the main pool: go-ora does not mark a
	// connection bad when a read times out, so the old pool can keep one whose
	// late reply to the timed-out query would be read as the reply to its next
	// query. The swap holds persistMu so it never races an in-flight cacheSCN.
	if o.cfg.SCNCache == "" {
		c, err := newCheckpointCache(ctx, o.cfg.ConnectionString, cpCacheTable, o.cfg.SCNCacheKey, o.log)
		if err != nil {
			return fmt.Errorf("initialising oracle based checkpoint cache: %w", err)
		}
		o.persistMu.Lock()
		prev := o.cpCache
		o.cpCache = c
		o.persistMu.Unlock()
		if prev != nil {
			o.closeCheckpointCacheInBackground(prev)
		}
	}

	// For CDB mode, run VerifyUserTables on a dedicated connection switched to the PDB
	// (ALTER SESSION SET CONTAINER + ALL_* views, no CDB_* view privileges needed).
	if isCDB {
		if err = func() error {
			conn, err := o.db.Conn(ctx)
			if err != nil {
				return fmt.Errorf("getting connection for PDB '%s': %w", o.cfg.PDBName, err)
			}
			defer func() {
				if err := conn.Close(); err != nil {
					o.log.Errorf("Closing connection following table verification: %v", err)
				}
			}()

			if _, err = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+o.cfg.PDBName); err != nil {
				return fmt.Errorf("switching session to PDB '%s' for user table verification: %w", o.cfg.PDBName, err)
			}
			defer func() {
				if _, resetErr := conn.ExecContext(context.Background(), "ALTER SESSION SET CONTAINER = CDB$ROOT"); resetErr != nil {
					o.log.Errorf("Failed to reset session to root container after user table verification: %v", resetErr)
				}
			}()

			if userTables, err = replication.VerifyUserTables(ctx, conn, o.cfg.TablesFilter, o.log); err != nil {
				return fmt.Errorf("verifying user defined tables: %w", err)
			}
			if o.lmCfg.LOBEnabled {
				columnLogging = replication.DetectColumnLogging(ctx, conn, userTables, o.log)
				columnLogging.Warn(o.log)
			}

			return nil
		}(); err != nil {
			return err
		}
	} else {
		if userTables, err = replication.VerifyUserTables(ctx, o.db, o.cfg.TablesFilter, o.log); err != nil {
			return fmt.Errorf("verifying user defined tables: %w", err)
		}
		if o.lmCfg.LOBEnabled {
			columnLogging = replication.DetectColumnLogging(ctx, o.db, userTables, o.log)
			columnLogging.Warn(o.log)
		}
	}

	// Validate that every table named in snapshot filters is actually being monitored.
	if err = replication.SnapshotFilterTablesExist(userTables, o.cfg.SnapshotFilters); err != nil {
		return fmt.Errorf("verifying snapshot filters: %w", err)
	}

	// Pre-fetch schemas for all monitored tables. A fresh cache is created on every Connect()
	// so reconnections always reflect the current catalog state. The schemaCache handles its
	// own container switching internally for CDB mode cache misses.
	var pdbNameForCache string
	if isCDB {
		pdbNameForCache = o.cfg.PDBName
	}
	schemas := newSchemaCache(o.db, pdbNameForCache, o.cfg.UnboundedNumbers, o.log)
	for _, t := range userTables {
		if _, _, err := schemas.schemaForEvent(ctx, t, nil); err != nil {
			o.log.Warnf("Failed to pre-fetch schema for %s.%s: %v", t.Schema, t.Name, err)
		}
	}

	publisher.schemas = schemas

	if cachedSCN, err = o.getCachedSCN(ctx); err != nil {
		if errors.Is(err, service.ErrKeyNotFound) {
			o.log.Infof("No SCN found in checkpoint cache")
			cachedSCN = replication.InvalidSCN
		} else {
			return fmt.Errorf("getting cached SCN: %w", err)
		}
	} else {
		switch {
		case cachedSCN != replication.InvalidSCN:
			o.log.Infof("Resuming from cached SCN value: %d", cachedSCN)
		default:
			// this is an edgecase, but re-snapshotting is the best solution here if/should this state be possible.
			return errors.New("unable to restore SCN from cache, consider clearing checkpoint cache and running snapshot to avoid missing data")
		}
	}

	// setup snapshotting and streaming

	type streamProcessor interface {
		FindStartPos(ctx context.Context) (replication.SCN, error)
		ReadChanges(ctx context.Context, startPos replication.SCN) error
	}
	var (
		snapshotter *replication.Snapshot
		streaming   streamProcessor // logminer processor
	)

	// no cached SCN means we're not recovering from a restart
	if !o.cfg.SnapshotMode.IsSnapshotNone() && cachedSCN == replication.InvalidSCN {
		if snapshotter, err = replication.NewSnapshot(ctx, o.cfg.ConnectionString, userTables, o.cfg.SnapshotFilters, publisher, o.lobEnabled(), o.cfg.UnboundedNumbers, pdbNameForCache, o.cfg.SnapshotConnBackoff, o.log, o.metrics); err != nil {
			return fmt.Errorf("creating database snapshotter: %w", err)
		}
		defer func() {
			if err != nil {
				_ = snapshotter.Close()
			}
		}()
	} else {
		o.log.Infof("Snapshotting disabled, skipping...")
	}

	switch {
	case o.xsCfg != nil:
		reader := xstream.NewReader(o.db, userTables, publisher, o.xsCfg, o.persistedSCN, o.log)
		// Before the snapshot SCN or the start SCN is read: a new outbound
		// server only captures changes made after its creation.
		if err = reader.EnsureOutboundServer(ctx); err != nil {
			return err
		}
		if cachedSCN != replication.InvalidSCN {
			if err = reader.CheckResumable(ctx, cachedSCN); err != nil {
				return err
			}
		}
		streaming = reader
	case o.lmCfg != nil:
		var txnCache logminer.TransactionCache
		if o.lmCfg.TransactionCacheConfig.CacheName != "" {
			txnCache = logminer.NewConnectCacheResource(o.res, o.lmCfg.TransactionCacheConfig, o.metrics, o.log)
		}
		miner := logminer.NewMiner(o.db, userTables, publisher, o.lmCfg, txnCache, o.metrics, o.log)
		miner.SetColumnLogging(columnLogging)
		streaming = miner
	default:
		return errors.New("logminer or xstream configuration required for streaming")
	}

	if cachedSCN == replication.InvalidSCN && snapshotter == nil {
		if cachedSCN, err = streaming.FindStartPos(ctx); err != nil {
			return fmt.Errorf("fetching current SCN: %w", err)
		}
		o.log.Infof("No cached SCN found, fetched current position from database: %d", cachedSCN)
	}

	// Reset our stop signal and snapshot-only completion flag
	o.stopSig = shutdown.NewSignaller()
	o.snapshotOnlyDone.Store(false)

	go func() {
		var (
			err      error
			startSCN = cachedSCN
		)
		softCtx, cancel := o.stopSig.SoftStopCtx(context.Background())
		defer cancel()

		// snapshot if no SCN exists then store checkpoint once complete
		if snapshotter != nil {
			if startSCN, err = o.processSnapshot(softCtx, snapshotter); err != nil {
				if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
					o.log.Infof("Snapshotting stopped: %s", err)
				} else {
					o.log.Errorf("Snapshotting failed: %s%s", err, socketTimeoutHint(err))
				}
				o.stopSig.TriggerHasStopped()
				return
			}

			// Flush the partial snapshot batch still held by the batcher, then
			// block until every snapshot batch is acknowledged downstream.
			// Persisting the SCN any earlier would let a crash in this window
			// skip un-acked snapshot rows on restart. Blocks until acks drain
			// or soft-stop (no timeout, by design; see postgres_cdc's
			// equivalent barrier).
			if err = publisher.flushCurrent(softCtx); err != nil {
				// A graceful stop lands here whenever shutdown hits the
				// handoff window (nothing drains msgChan any more, so the
				// blocked send exits via softCtx): normal operation, Info.
				// Genuine flush failures keep the error level.
				if errors.Is(err, context.Canceled) && !o.stopSig.IsHardStopSignalled() {
					o.log.Infof("Interrupted while flushing remaining snapshot batches. Snapshot will re-run on restart (may cause duplicate data): %s", err)
				} else {
					o.log.Errorf("Failed to flush remaining snapshot batches. Snapshot will re-run on restart (may cause duplicate data): %s", err)
				}
				o.stopSig.TriggerHasStopped()
				return
			}
			if err = publisher.waitSnapshotAcks(softCtx); err != nil {
				o.log.Infof("Interrupted while waiting for snapshot acknowledgements. Snapshot will re-run on restart (may cause duplicate data): %s", err)
				o.stopSig.TriggerHasStopped()
				return
			}

			if err = o.cacheSCN(softCtx, startSCN); err != nil {
				o.log.Errorf("Failed to capture SCN after snapshot completion. Snapshot will re-run on restart (may cause duplicate data): %s", err)
				o.stopSig.TriggerHasStopped()
				return
			}

			o.log.Infof("Successfully captured SCN following snapshot: %d", startSCN)
		}

		if o.cfg.SnapshotMode.IsSnapshotOnly() {
			if err = publisher.FlushRemaining(softCtx); err != nil {
				o.log.Errorf("Failed to flush remaining snapshot events: %s", err)
			}
			o.log.Infof("Snapshot-only mode complete, stopping at SCN %s", startSCN)
			o.snapshotOnlyDone.Store(true)
			o.stopSig.TriggerHasStopped()
			return
		}

		// streaming
		wg, _ := errgroup.WithContext(softCtx)
		wg.Go(func() error {
			if err := streaming.ReadChanges(softCtx, startSCN); err != nil {
				return fmt.Errorf("streaming from %s: %w", o.streamSource(), err)
			}
			return nil
		})
		if err := wg.Wait(); err != nil && softCtx.Err() == nil && !errors.Is(err, context.Canceled) {
			o.log.Errorf("Error during Oracle CDC Component: %s%s", err, socketTimeoutHint(err))
		} else {
			o.log.Info("Successfully shutdown Oracle CDC Component")
		}
		o.stopSig.TriggerHasStopped()
	}()

	return nil
}

// lobEnabled reports whether LOB column values are captured.
func (o *oracleDBCDCInput) lobEnabled() bool {
	if o.xsCfg != nil {
		return o.xsCfg.LOBEnabled
	}
	return o.lmCfg.LOBEnabled
}

// streamSource names what the input streams changes from.
func (o *oracleDBCDCInput) streamSource() string {
	if o.xsCfg != nil {
		return ociFieldXStream
	}
	return ociFieldLogMiner
}

// persistedSCN returns the SCN of the last durable checkpoint of this run, or
// InvalidSCN before the first one.
func (o *oracleDBCDCInput) persistedSCN() replication.SCN {
	o.persistMu.Lock()
	defer o.persistMu.Unlock()
	return o.lastPersistedSCN
}

func (o *oracleDBCDCInput) getCachedSCN(ctx context.Context) (replication.SCN, error) {
	var (
		cacheVal []byte
		cErr     error
	)

	// Use internal Oracle-based cache if set (when no external cache configured),
	// otherwise use external cache resource
	if o.cpCache != nil {
		cacheVal, cErr = o.cpCache.Get(ctx, o.cfg.SCNCacheKey)
	} else {
		if err := o.res.AccessCache(ctx, o.cfg.SCNCache, func(c service.Cache) {
			cacheVal, cErr = c.Get(ctx, o.cfg.SCNCacheKey)
		}); err != nil {
			return replication.InvalidSCN, fmt.Errorf("accessing cache for reading: %w", err)
		}
	}

	if errors.Is(cErr, service.ErrKeyNotFound) {
		return replication.InvalidSCN, service.ErrKeyNotFound
	} else if cErr != nil {
		return replication.InvalidSCN, fmt.Errorf("reading checkpoint from cache: %w", cErr)
	} else if len(cacheVal) == 0 {
		return replication.InvalidSCN, errors.New("empty SCN cache value")
	}

	scn, err := replication.SCNFromBytes(cacheVal)
	if err != nil {
		return replication.InvalidSCN, fmt.Errorf("parsing SCN from cache: %w", err)
	}
	return scn, nil
}

func (o *oracleDBCDCInput) cacheSCN(ctx context.Context, scn replication.SCN) error {
	if scn == replication.InvalidSCN {
		return errors.New("SCN for caching is empty")
	}

	// Serialized and monotonic: concurrent acks (and, after a publisher
	// rebuild, a previous session's late acks) must never land a stale SCN
	// over a newer durable position. SCNs only grow, so skipping
	// non-advancing writes is always safe.
	o.persistMu.Lock()
	defer o.persistMu.Unlock()
	if o.lastPersistedSCN.IsValid() && scn <= o.lastPersistedSCN {
		return nil
	}

	// Use internal Oracle-based cache if set (when no external cache configured),
	// otherwise use external cache resource
	var cErr error
	if o.cpCache != nil {
		cErr = o.cpCache.Set(ctx, o.cfg.SCNCacheKey, scn.Bytes(), nil)
	} else {
		if err := o.res.AccessCache(ctx, o.cfg.SCNCache, func(c service.Cache) {
			cErr = c.Set(ctx, o.cfg.SCNCacheKey, scn.Bytes(), nil)
		}); err != nil {
			return fmt.Errorf("accessing cache for writing: %w", err)
		}
	}

	if cErr != nil {
		return fmt.Errorf("persisting checkpoint to cache: %w", cErr)
	}
	o.lastPersistedSCN = scn
	return nil
}

func (o *oracleDBCDCInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	pub := o.publisher.Load()
	// Observed so a dead flush loop cannot silently stall the pipeline: with
	// period-only batching that loop is the only flusher, and its error paths
	// poison the publisher but cannot force a reconnect themselves.
	pubStopped := pub.shutSig.HasStoppedChan()
	for {
		select {
		case m := <-pub.msgs():
			return m.msg, m.ackFn, nil
		case <-pubStopped:
			if pub.poisoned() {
				// Fatal flush-loop exit: tear the session down BEFORE handing
				// control to Connect - the session goroutine may still be
				// alive and holds o.db and o.stopSig, which Connect replaces.
				// Every session path escapes on the soft stop (contexts
				// cancel, sealed admissions refuse), and the constructor
				// leaves HasStopped triggered, so this wait is bounded; ctx
				// remains the escape hatch regardless.
				o.stopSig.TriggerSoftStop()
				select {
				case <-o.stopSig.HasStoppedChan():
				case <-ctx.Done():
					return nil, nil, ctx.Err()
				}
				return nil, nil, service.ErrNotConnected
			}
			// Deliberate stop (FlushRemaining at the snapshot-only handoff):
			// keep draining - the final flushed batch is still delivered on
			// msgs() after the loop exits.
			pubStopped = nil
		case <-o.stopSig.HasStoppedChan():
			if o.snapshotOnlyDone.Load() {
				return nil, nil, service.ErrEndOfInput
			}
			return nil, nil, service.ErrNotConnected
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (o *oracleDBCDCInput) processSnapshot(ctx context.Context, snapshot *replication.Snapshot) (replication.SCN, error) {
	var (
		scn replication.SCN
		err error
	)
	if scn, err = snapshot.Prepare(ctx); err != nil {
		_ = snapshot.Close()
		return replication.InvalidSCN, fmt.Errorf("preparing snapshot: %w", err)
	}
	if err = snapshot.Read(ctx, o.cfg.SnapshotMaxWorkers, o.cfg.SnapshotMaxBatchSize); err != nil {
		_ = snapshot.Close()
		return replication.InvalidSCN, fmt.Errorf("reading snapshot: %w", err)
	}
	if err = snapshot.Close(); err != nil {
		return replication.InvalidSCN, fmt.Errorf("closing snapshot connections: %w", err)
	}
	o.log.Infof("Completed running snapshot process")

	return scn, nil
}

func (o *oracleDBCDCInput) Close(ctx context.Context) error {
	if o.stopSig == nil {
		return o.waitForPoolCloses(ctx) // Never connected
	}
	// Mark the publisher as stopping BEFORE any cancellation propagates: the
	// session's contexts unwind off stopSig, and sendTracked needs the flag
	// already visible to log the graceful unwind at debug rather than warn.
	if pub := o.publisher.Load(); pub != nil {
		pub.stopping.Store(true)
	}
	o.stopSig.TriggerSoftStop()
	select {
	case <-ctx.Done():
	case <-time.After(shutdownTimeout):
	case <-o.stopSig.HasStoppedChan():
	}

	o.stopSig.TriggerHardStop()
	select {
	case <-ctx.Done():
	case <-time.After(shutdownTimeout):
		o.log.Error("failed to shutdown 'oracledb_cdc' component within the timeout")
	case <-o.stopSig.HasStoppedChan():
	}

	if pub := o.publisher.Load(); pub != nil {
		pub.Close()
	}

	// Close both resources and combine errors to avoid resource leaks
	var closeErr error
	if o.cpCache != nil {
		if err := o.cpCache.Close(ctx); err != nil {
			closeErr = fmt.Errorf("closing checkpoint cache: %w", err)
		}
	}
	if o.db != nil {
		if err := o.db.Close(); err != nil {
			if closeErr != nil {
				closeErr = fmt.Errorf("%w; closing database: %w", closeErr, err)
			} else {
				closeErr = fmt.Errorf("closing database: %w", err)
			}
		}
	}

	return errors.Join(closeErr, o.waitForPoolCloses(ctx))
}

// waitForPoolCloses waits, bounded by ctx, for the pools closeDBInBackground
// is still closing.
func (o *oracleDBCDCInput) waitForPoolCloses(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		o.poolCloses.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("waiting for previous connection pools to close: %w", ctx.Err())
	}
}

// closeDBInBackground closes a discarded pool without blocking the reconnect,
// since each idle connection's logoff can prolong a socket_timeout.
func (o *oracleDBCDCInput) closeDBInBackground(db *sql.DB) {
	o.poolCloses.Go(func() {
		if err := db.Close(); err != nil {
			o.log.Debugf("Closing previous Oracle connection pool: %v", err)
		}
	})
}

// closeCheckpointCacheInBackground closes a replaced checkpoint cache, and its
// connection pool, without blocking the reconnect, for the same reason as
// closeDBInBackground.
func (o *oracleDBCDCInput) closeCheckpointCacheInBackground(c service.Cache) {
	o.poolCloses.Go(func() {
		if err := c.Close(context.Background()); err != nil {
			o.log.Debugf("Closing previous Oracle checkpoint cache: %v", err)
		}
	})
}

func parseLogMinerConfig(conf *service.ParsedConfig) (*logminer.Config, error) {
	var (
		err error
		cfg *logminer.Config
	)
	if conf.Contains(ociFieldLogMiner) {
		lmConf := conf.Namespace(ociFieldLogMiner)
		cfg = logminer.NewDefaultConfig()

		if strategy, err := lmConf.FieldString(ociFieldWindowStrategy); err != nil {
			return nil, err
		} else {
			cfg.WindowStrategy = logminer.WindowStrategy(strategy)
		}

		// redo_volume or scn_window
		switch cfg.WindowStrategy {
		case logminer.WindowStrategyRedoVolume:
			if cfg.RedoVolumeMin, err = lmConf.FieldInt(ociFieldRedoVolumeMin); err != nil {
				return nil, err
			} else if cfg.RedoVolumeMin <= 0 {
				return nil, fmt.Errorf("logminer.%s must be greater than 0, got %d", ociFieldRedoVolumeMin, cfg.RedoVolumeMin)
			}
			if cfg.RedoVolumeGrowthMax, err = lmConf.FieldInt(ociFieldRedoVolumeGrowthMax); err != nil {
				return nil, err
			} else if cfg.RedoVolumeGrowthMax < cfg.RedoVolumeMin {
				return nil, fmt.Errorf("logminer.%s (%d) must be greater than or equal to logminer.%s (%d)", ociFieldRedoVolumeGrowthMax, cfg.RedoVolumeGrowthMax, ociFieldRedoVolumeMin, cfg.RedoVolumeMin)
			} else if cfg.RedoVolumeGrowthMax < logminer.MinRedoVolumeGrowthCeiling {
				return nil, fmt.Errorf("logminer.%s (%d) must be at least %d, since 1 can never grow past a single reselected file, permanently stalling progress", ociFieldRedoVolumeGrowthMax, cfg.RedoVolumeGrowthMax, logminer.MinRedoVolumeGrowthCeiling)
			}
			// ensure scn_window configs aren't set
			if scnWindowSize, err := lmConf.FieldInt(ociFieldSCNWindowSize); err != nil {
				return nil, err
			} else if scnWindowSize != logminer.DefaultSCNWindowSize {
				return nil, fmt.Errorf("logminer.%s has no effect when logminer.%s is %q", ociFieldSCNWindowSize, ociFieldWindowStrategy, string(logminer.WindowStrategyRedoVolume))
			}
			if maxSCNWindowSize, err := lmConf.FieldInt(ociFieldMaxSCNWindowSize); err != nil {
				return nil, err
			} else if maxSCNWindowSize != logminer.DefaultMaxSCNWindowSize {
				return nil, fmt.Errorf("logminer.%s has no effect when logminer.%s is %q", ociFieldMaxSCNWindowSize, ociFieldWindowStrategy, string(logminer.WindowStrategyRedoVolume))
			}
		case logminer.WindowStrategySCNWindow:
			if cfg.SCNWindowSize, err = lmConf.FieldInt(ociFieldSCNWindowSize); err != nil {
				return nil, err
			} else if cfg.SCNWindowSize <= 0 {
				return nil, fmt.Errorf("logminer.%s must be greater than 0, got %d", ociFieldSCNWindowSize, cfg.SCNWindowSize)
			}
			if cfg.MaxSCNWindowSize, err = lmConf.FieldInt(ociFieldMaxSCNWindowSize); err != nil {
				return nil, err
			} else if cfg.MaxSCNWindowSize < cfg.SCNWindowSize {
				return nil, fmt.Errorf("logminer.%s (%d) must be greater than or equal to logminer.%s (%d)", ociFieldMaxSCNWindowSize, cfg.MaxSCNWindowSize, ociFieldSCNWindowSize, cfg.SCNWindowSize)
			}
			// ensure redo_volume configs aren't set
			if redoVolumeMin, err := lmConf.FieldInt(ociFieldRedoVolumeMin); err != nil {
				return nil, err
			} else if redoVolumeMin != logminer.DefaultRedoVolumeMin {
				return nil, fmt.Errorf("logminer.%s has no effect when logminer.%s is %q", ociFieldRedoVolumeMin, ociFieldWindowStrategy, string(logminer.WindowStrategySCNWindow))
			}
			if redoVolumeGrowthMax, err := lmConf.FieldInt(ociFieldRedoVolumeGrowthMax); err != nil {
				return nil, err
			} else if redoVolumeGrowthMax != logminer.DefaultRedoVolumeGrowthMax {
				return nil, fmt.Errorf("logminer.%s has no effect when logminer.%s is %q", ociFieldRedoVolumeGrowthMax, ociFieldWindowStrategy, string(logminer.WindowStrategySCNWindow))
			}
		default:
			return nil, fmt.Errorf("logminer.%s unrecognized strategy", ociFieldWindowStrategy)
		}

		// Applies regardless of window_strategy - it gates whether a mining
		// cycle starts at all, before either strategy sizes the window.
		if cfg.MinSCNWindowSize, err = lmConf.FieldInt(ociFieldMinSCNWindowSize); err != nil {
			return nil, err
		} else if cfg.MinSCNWindowSize < 0 {
			return nil, fmt.Errorf("logminer.%s must be 0 or greater, got %d", ociFieldMinSCNWindowSize, cfg.MinSCNWindowSize)
		}

		if cfg.MiningBackoffInterval, err = lmConf.FieldDuration(ociFieldBackoffInterval); err != nil {
			return nil, err
		}
		if cfg.MiningInterval, err = lmConf.FieldDuration(ociFieldMiningInterval); err != nil {
			return nil, err
		}
		if strategy, err := lmConf.FieldString(ociFieldMiningStrategy); err != nil {
			return nil, err
		} else {
			cfg.MiningStrategy = logminer.MiningStrategy(strategy)
		}
		if cfg.MaxTransactionEvents, err = lmConf.FieldInt(ociFieldMaxTransactionEvents); err != nil {
			return nil, err
		}
		if cfg.MaxTransactionEvents < 0 {
			return nil, fmt.Errorf("logminer.%s must be greater than or equal to 0, got %d", ociFieldMaxTransactionEvents, cfg.MaxTransactionEvents)
		}
		if cfg.MaxTransactionAge, err = lmConf.FieldDuration(ociFieldMaxTransactionAge); err != nil {
			return nil, err
		}
		if cfg.MaxTransactionAge < 0 {
			return nil, fmt.Errorf("logminer.%s must be greater than or equal to 0, got %s", ociFieldMaxTransactionAge, cfg.MaxTransactionAge)
		}
		if cfg.LOBEnabled, err = lmConf.FieldBool(ociFieldLOBEnabled); err != nil {
			return nil, err
		}
		if cfg.MaxSessionAge, err = lmConf.FieldDuration(ociFieldMaxSessionAge); err != nil {
			return nil, err
		}
		if cfg.MaxSessionAge < 0 {
			return nil, fmt.Errorf("logminer.%s must be greater than or equal to 0, got %s", ociFieldMaxSessionAge, cfg.MaxSessionAge)
		}
		// support cache_resources for buffering logminer transactions
		if lmConf.Contains(ociFieldTransactionCache) {
			if cfg.TransactionCacheConfig.CacheName, err = lmConf.FieldString(ociFieldTransactionCache); err != nil {
				return nil, err
			}
			if cfg.TransactionCacheConfig.CacheKey, err = lmConf.FieldString(ociFieldTransactionCacheKey); err != nil {
				return nil, err
			}
			if cfg.TransactionCacheConfig.MaxEvents, err = lmConf.FieldInt(ociFieldMaxTransactionEvents); err != nil {
				return nil, err
			}
		}
	}

	return cfg, nil
}

// parseXStreamConfig returns the XStream configuration, or nil when the
// xstream block is not set. connStr is the connection string as configured.
func parseXStreamConfig(conf *service.ParsedConfig, connStr string) (*xstream.Config, error) {
	if !conf.Contains(ociFieldXStream) {
		return nil, nil
	}
	var (
		xsConf = conf.Namespace(ociFieldXStream)
		cfg    = &xstream.Config{}
		err    error
	)
	if cfg.OutboundServerName, err = xsConf.FieldString(ociFieldXSOutboundServerName); err != nil {
		return nil, err
	}
	if cfg.CreateOutboundServer, err = xsConf.FieldBool(ociFieldXSCreateOutboundServer); err != nil {
		return nil, err
	}
	if xsConf.Contains(ociFieldXSClientLibraryPath) {
		if cfg.ClientLibraryPath, err = xsConf.FieldString(ociFieldXSClientLibraryPath); err != nil {
			return nil, err
		}
	}
	if cfg.LOBEnabled, err = xsConf.FieldBool(ociFieldLOBEnabled); err != nil {
		return nil, err
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("%s.%w", ociFieldXStream, err)
	}
	if cfg.Target, err = xstream.ParseTarget(connStr); err != nil {
		return nil, fmt.Errorf("%s: %w", ociFieldXStream, err)
	}
	return cfg, nil
}

func socketTimeoutHint(err error) string {
	if !logminer.IsSocketTimeout(err) {
		return ""
	}
	return fmt.Sprintf(" (the database did not reply within %[1]s: if it was slow rather than unresponsive, consider raising %[1]s)", ociFieldSocketTimeout)
}
