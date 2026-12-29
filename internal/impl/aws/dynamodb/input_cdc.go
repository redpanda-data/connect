// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package dynamodb

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Jeffail/shutdown"
	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	dynamodbtypes "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams"
	"github.com/aws/aws-sdk-go-v2/service/dynamodbstreams/types"
	smithymiddleware "github.com/aws/smithy-go/middleware"
	smithytime "github.com/aws/smithy-go/time"
	"github.com/cenkalti/backoff/v4"

	"github.com/redpanda-data/benthos/v4/public/service"
	baws "github.com/redpanda-data/connect/v4/internal/impl/aws"
	"github.com/redpanda-data/connect/v4/internal/impl/aws/config"
	incsnapshot "github.com/redpanda-data/connect/v4/internal/impl/aws/dynamodb/incrementalsnapshot"
	"github.com/redpanda-data/connect/v4/internal/license"
)

type asyncMessage struct {
	msg   service.MessageBatch
	ackFn service.AckFunc
}

const (
	defaultDynamoDBBatchSize       = 1000 // AWS max limit
	defaultDynamoDBPollInterval    = "1s"
	defaultDynamoDBThrottleBackoff = "100ms"
	defaultShutdownTimeout         = 10 * time.Second
	defaultAPICallTimeout          = 30 * time.Second // Timeout for AWS API calls
	shardRefreshInterval           = 30 * time.Second // Interval for refreshing shard list
	shardCleanupInterval           = 5 * time.Minute  // Interval for cleaning up exhausted shards
	// shardRefreshCycleBudget bounds one shard-discovery refresh cycle. Each
	// AWS call inside the cycle carries its own defaultAPICallTimeout, so the
	// cycle budget must be a multiple of it - otherwise a single hung call
	// consumes the whole cycle and a large shard backlog converges one
	// truncated pass at a time (INC-2974). Progress made inside an expired
	// budget is still committed; the next tick continues where it stopped.
	shardRefreshCycleBudget = 4 * defaultAPICallTimeout

	// Metrics
	metricShardsTracked           = "dynamodb_cdc_shards_tracked"
	metricShardsActive            = "dynamodb_cdc_shards_active"
	metricSnapshotState           = "dynamodb_cdc_snapshot_state"
	metricSnapshotRecordsRead     = "dynamodb_cdc_snapshot_records_read"
	metricSnapshotSegmentsActive  = "dynamodb_cdc_snapshot_segments_active"
	metricSnapshotBufferOverflow  = "dynamodb_cdc_snapshot_buffer_overflow"
	metricCheckpointFailures      = "dynamodb_cdc_checkpoint_failures"
	metricSnapshotSegmentDuration = "dynamodb_cdc_snapshot_segment_duration"
	metricFailoverSkipped         = "dynamodb_cdc_failover_skipped"
	metricSnapshotWindowDropped   = "dynamodb_cdc_snapshot_window_dropped_items"
	metricSnapshotWindowHeld      = "dynamodb_cdc_snapshot_window_held_items"
	metricSnapshotWindowWait      = "dynamodb_cdc_snapshot_window_wait"
	metricBackfillTablesPending   = "dynamodb_cdc_snapshot_backfill_tables_pending"

	// Config field names.
	dciFieldTables                 = "tables"
	dciFieldTableDiscoveryMode     = "table_discovery_mode"
	dciFieldTableTagFilter         = "table_tag_filter"
	dciFieldTableDiscoveryInterval = "table_discovery_interval"
	dciFieldCheckpointTable        = "checkpoint_table"
	dciFieldCheckpointNamespace    = "checkpoint_namespace"
	dciFieldGlobalTable            = "global_table"
	dciFieldGlobalTableReplicas    = "global_table_replicas"
	dciFieldBatchSize              = "batch_size"
	dciFieldPollInterval           = "poll_interval"
	dciFieldStartFrom              = "start_from"
	dciFieldCheckpointLimit        = "checkpoint_limit"
	dciFieldMaxTrackedShards       = "max_tracked_shards"
	dciFieldCheckpointRetryInitial = "checkpoint_retry_initial_interval"
	dciFieldCheckpointRetryMax     = "checkpoint_retry_max_interval"
	dciFieldThrottleBackoff        = "throttle_backoff"
	dciFieldSnapshotMode           = "snapshot_mode"
	dciFieldSnapshotSegments       = "snapshot_segments"
	dciFieldSnapshotBatchSize      = "snapshot_batch_size"
	dciFieldSnapshotThrottle       = "snapshot_throttle"
	dciFieldSnapshotDedupe         = "snapshot_deduplicate"
	dciFieldSnapshotBufferSize     = "snapshot_buffer_size"
	dciFieldIncrementalSnapshot    = "incremental_snapshot"
	dciFieldIncSnapshotEnabled     = "enabled"
	dciFieldIncSnapshotMargin      = "watermark_margin"
	dciFieldIncSnapshotIdleGrace   = "idle_shard_grace"
	dciFieldSignalTable            = "signal_table_name"

	// Snapshot states.
	snapshotStateNotStarted int32 = 0
	snapshotStateInProgress int32 = 1
	snapshotStateComplete   int32 = 2
	snapshotStateFailed     int32 = 3

	// Snapshot modes.
	snapshotModeNone   = "none"
	snapshotModeOnly   = "snapshot_only"
	snapshotModeAndCDC = "snapshot_and_cdc"
	// snapshotModeIncremental backfills through a page window released as the
	// stream catches up, interleaved with live CDC. It is not a snapshot_mode
	// value: incremental_snapshot.enabled selects it.
	snapshotModeIncremental = "incremental"

	// Table discovery modes.
	discoveryModeSingle      = "single"
	discoveryModeTag         = "tag"
	discoveryModeIncludelist = "includelist"
)

// signalTableDescription documents the signal_table_name field.
const signalTableDescription = `A DynamoDB table used to send control signals to the input. Leave empty (the default)
to disable control signals. When set, the table must exist and have a
stream enabled with view type ` + "`NEW_IMAGE`" + ` or ` + "`NEW_AND_OLD_IMAGES`" + `, otherwise the input fails to
connect. It must not also appear in ` + "`" + dciFieldTables + "`" + `, which is rejected at startup. Tag discovery
never treats it as a source table, even when its tags match. The signal table is always streamed
alongside the source tables. So the input runs in multi-table mode whenever it is set, and
` + "`" + dciFieldSnapshotMode + "`" + ` must then be ` + "`none`" + `.

Each signal is an item with these attributes:

- **id**: the table's partition key, of any scalar type. It identifies the signal in logs. Each
  signal must use a new id, for example a UUID or a timestamp
- **type**: a string (` + "`S`" + `), the signal type (see supported signals below)
- **data**: a string (` + "`S`" + `) holding a JSON object with the signal parameters

Only inserted items are signals. Modified and removed items are streamed but not acted on.
Writing a signal with an id already in the table overwrites that item and has no effect (the
input logs a warning). Write each signal with a new id.

Signals are read from the signal table's stream like any other change. With
` + "`" + dciFieldStartFrom + ": trim_horizon`" + ` (the default) and no checkpoint state yet, the first start reads
the stream's retained records, which cover the last 24 hours. So ` + "`snapshot-execute`" + ` items written
in that time are executed on that first start.

Signal records are emitted downstream as regular messages, with the ` + "`dynamodb_table`" + ` metadata
field set to the signal table. To exclude them from downstream processing, filter on that field
with a ` + "`mapping`" + ` processor:

` + "```yaml" + `
pipeline:
  processors:
    - mapping: |
        root = if meta("dynamodb_table") == "rpcn_signals" { deleted() } else { this }
` + "```" + `

**Supported signals**

**` + "`log`" + `**: recognized and logged when received. The ` + "`data`" + ` attribute must contain a JSON
object with a ` + "`message`" + ` key, whose value is written to the input's log output.

**` + "`snapshot-execute`" + `**: backfills the named tables incrementally, alongside streaming. Requires
` + "`" + dciFieldIncrementalSnapshot + "." + dciFieldIncSnapshotEnabled + ": true`" + `. Without it, the signal is logged with a warning and
ignored. The ` + "`data`" + ` attribute must contain a JSON object with a ` + "`tables`" + ` key listing table names,
for example ` + "`{\"tables\": [\"orders\", \"customers\"]}`" + `. Every named table must be one this input
streams, with a stream view of ` + "`NEW_IMAGE`" + ` or ` + "`NEW_AND_OLD_IMAGES`" + `. If any table fails these
checks, the whole request is rejected and logged, and nothing is queued.

With ` + "`" + dciFieldIncrementalSnapshot + "." + dciFieldIncSnapshotEnabled + ": true`" + ` and ` + "`signal_table_name`" + ` set, tables are backfilled only on
request. At startup, and for tables found by discovery, a table is queued only when one of these
is true:

- It has a backfill in progress.
- It has a request recorded that has not completed.
- It has a completed backfill whose stream checkpoint is stale (the stream has trimmed changes
  the backfill no longer covers). That backfill is reset and run again.

Every other table waits for a signal.

Each table joins the back of the backfill queue. A table already queued is not queued twice. A
table being backfilled finishes its current backfill and is not queued again, and the input logs a
warning. To read that table again, send the signal again once its backfill completes. A table
whose backfill has completed is read again from the start, so to snapshot a table again, send
another signal that names it.

A table's snapshot rows (` + "`snapshot#complete`" + `, ` + "`snapshot#segment#N`" + ` and ` + "`snapshot#requested`" + `)
are in that table's partition of the checkpoint table. The partition's hash key is the table's
stream ARN, or the source table name when ` + "`" + dciFieldGlobalTable + "`" + ` is set. It is prefixed with
` + "`<namespace>#`" + ` when ` + "`" + dciFieldCheckpointNamespace + "`" + ` is set.

Send a signal with the AWS CLI, generating a new id for each one. This example is for a signal
table whose primary key is a partition key named ` + "`id`" + `, with no sort key. The input does not
check the key schema of the signal table. It reads ` + "`id`" + `, ` + "`type`" + ` and ` + "`data`" + ` from the
inserted item by name:

` + "```sh" + `
aws dynamodb put-item --table-name rpcn_signals --item '{
  "id":   {"S": "'"$(uuidgen)"'"},
  "type": {"S": "snapshot-execute"},
  "data": {"S": "{\"tables\": [\"orders\"]}"}
}'
` + "```"

func dynamoDBCDCInputConfig() *service.ConfigSpec {
	return service.NewConfigSpec().
		Stable().
		Version("4.79.0").
		Categories("Services", "AWS").
		Summary("Reads change data capture (CDC) events from DynamoDB Streams.").
		Description(`
Consumes records from DynamoDB Streams with automatic checkpointing and shard management.

DynamoDB Streams capture item-level changes in DynamoDB tables. This input supports:

- Automatic shard discovery and management
- Checkpoint-based resumption after restarts
- Concurrent processing of multiple shards
- Optional initial snapshot of existing table data
- Multi-table streaming with auto-discovery by tags or explicit table lists

== Table discovery modes

This input supports three table discovery modes:

- `+"`single`"+` (default) - Stream from the tables specified in the `+"`tables`"+` field
- `+"`tag`"+` - Auto-discover and stream from multiple tables based on DynamoDB table tags. Use `+"`table_tag_filter`"+` to filter tables (for example, `+"`key:value`"+`)
- `+"`includelist`"+` - Stream from an explicit list of tables specified in the `+"`tables`"+` field. This mode is kept for backward compatibility. Use `+"`single`"+` instead.

When the input streams from more than one table, it reads from all matching tables simultaneously. Each table maintains its own checkpoint state. In `+"`tag`"+` or `+"`includelist`"+` mode, use `+"`table_discovery_interval`"+` to periodically rescan for new tables (useful for dynamically tagged tables).

In `+"`tag`"+` mode, the input calls `+"`dynamodb:ListTables`"+`, then `+"`dynamodb:DescribeTable`"+` and `+"`dynamodb:ListTagsOfResource`"+` on every table it lists. Grant those two actions on every table in the region, not only on the tables that match the filter. A table the input cannot describe or read tags from is skipped with a warning.

== Prerequisites

The source DynamoDB table(s) must have https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html[DynamoDB Streams^] enabled. You can enable streams with one of these view types:

- `+"`KEYS_ONLY`"+` - Only the key attributes of the modified item
- `+"`NEW_IMAGE`"+` - The entire item as it appears after the modification
- `+"`OLD_IMAGE`"+` - The entire item as it appeared before the modification
- `+"`NEW_AND_OLD_IMAGES`"+` - Both the new and old item images

== Snapshots

When `+"`snapshot_mode`"+` is set to `+"`snapshot_only`"+` or `+"`snapshot_and_cdc`"+`, or `+"`incremental_snapshot.enabled`"+` is `+"`true`"+`, the input scans the entire table instead of, before, or while streaming changes. This is useful for:

- Building a replica or cache with all existing data
- Syncing historical data to a data warehouse
- Populating a search index with existing records

The `+"`snapshot_only`"+` and `+"`snapshot_and_cdc`"+` modes are supported only when streaming from a single table. With `+"`table_discovery_mode: tag`"+`, either mode fails at startup, even when the filter matches only one table. An `+"`includelist`"+` with exactly one table supports them, unless `+"`signal_table_name`"+` is set. A signal table makes the input multi-table, so both modes then fail at startup. The incremental snapshot also works in multi-table mode, including with `+"`signal_table_name`"+` set.

WARNING: Snapshots use the DynamoDB Scan API which consumes read capacity units (RCUs). For large tables, this can be expensive and take considerable time. Use `+"`snapshot_segments`"+` and `+"`snapshot_throttle`"+` to control RCU consumption.

NOTE: In `+"`snapshot_only`"+` and `+"`snapshot_and_cdc`"+` modes, snapshots use eventually consistent reads and do not provide point-in-time consistency. Records modified during the snapshot may appear in both the snapshot and CDC stream (with different values). Use `+"`snapshot_deduplicate`"+` to minimize duplicates.

When `+"`incremental_snapshot.enabled`"+` is `+"`true`"+`, each table is backfilled page by page while it streams, in single- or multi-table mode. In multi-table mode, this includes tables found by periodic discovery. When `+"`signal_table_name`"+` is set, a table is instead backfilled when a `+"`snapshot-execute`"+` signal names it, apart from the exceptions listed under `+"`signal_table_name`"+`. A snapshot item is dropped when a stream record for its key arrives while its page is held. So no snapshot item leaves the input after a newer change to the same key. Once the stream catches up, the last event the input emits for each key matches that key's current state in the table. The exception is an item whose delete was lost to the stream retention (see Downtime longer than the stream retention below). This ordering holds at the input. Output stages with `+"`max_in_flight`"+` above 1 can still reorder messages. Incremental mode requires a stream view of `+"`NEW_IMAGE`"+` or `+"`NEW_AND_OLD_IMAGES`"+`, uses strongly consistent Scans (twice the RCU), and backfills each table once unless a signal asks for it again. Each page waits a few seconds for the stream to catch up before it is released, so for large tables raise `+"`snapshot_segments`"+` and `+"`snapshot_batch_size`"+` (for example to 10 and 1000). A backfill that fails is retried in the background from its acknowledged progress, while the table keeps streaming. In multi-table mode, a backfill that fails to start is retried the same way, and the other queued tables are backfilled meanwhile. In single-table mode, a backfill that fails the connection is retried with its own backoff. Retries wait 30 seconds at first and double up to 10 minutes between attempts. A failure that only a permission or configuration change can fix (AWS returns `+"`AccessDeniedException`"+`, `+"`UnrecognizedClientException`"+` or `+"`ValidationException`"+`, or the checkpoint table is missing) waits 10 minutes from the first attempt. In multi-table mode, a table deleted before its backfill completes is dropped from the queue, and the input logs an error. The input does not retry it until it restarts.

== Checkpointing

Checkpoints are stored in a separate DynamoDB table (configured with `+"`checkpoint_table`"+`). This table is created automatically if it does not exist. On restart, the input resumes from the last checkpointed position for each shard. Snapshot progress is also checkpointed, allowing resumption mid-snapshot after failures. The principal needs `+"`dynamodb:UpdateItem`"+` on the checkpoint table, in addition to the read and write permissions it already uses. With `+"`incremental_snapshot.enabled: true`"+`, or when `+"`signal_table_name`"+` is set, it also needs `+"`dynamodb:DeleteItem`"+` on the checkpoint table, because resetting snapshot progress and clearing a handled snapshot request both delete rows.

Without a namespace, checkpoints are keyed only by stream and shard (or by source table and shard when `+"`global_table`"+` is enabled). Multiple pipelines that read the same stream and share one `+"`checkpoint_table`"+` without a namespace overwrite each other's positions, which causes skipped or duplicated events.

Multiple independent pipelines can share a single checkpoint table by giving each one a distinct `+"`checkpoint_namespace`"+` (for example one namespace per developer or environment). Namespaces isolate checkpoints from each other: a pipeline only sees checkpoints written under its own namespace, so changing (or removing) the namespace causes the pipeline to restart from `+"`start_from`"+`. Namespaces do not coordinate consumers: two pipelines sharing the _same_ namespace still overwrite each other's checkpoints.

The namespace is prefixed to the checkpoint key. When a pipeline restarts under a namespace that has no checkpoints yet, it starts from `+"`start_from`"+`. With `+"`start_from: trim_horizon`"+`, this replays all records still available in the stream's 24-hour retention window. Switching back to a previously used namespace resumes from that namespace's last checkpoints.

=== Ordering across shard splits

DynamoDB Streams splits shards over time. The input reads a child shard only after its parent shard is read to the end, so the changes to an item keep their order. In these cases the input reads a child shard without waiting, and an older change to an item can arrive after a newer one:

- The first start with `+"`start_from: latest`"+`. Every shard starts at its latest position.
- A parent shard that the input cannot open for several refresh cycles. A warning is logged.
- A parent shard that the stream reports as not found.

=== Downtime longer than the stream retention

DynamoDB Streams keeps records for 24 hours. If the pipeline stops for longer, a stored checkpoint can point at records that are gone, and the changes between the checkpoint and the oldest kept record are lost. A warning is logged.

- With `+"`snapshot_mode: none`"+`, the shard resumes from `+"`TRIM_HORIZON`"+`.
- With `+"`snapshot_mode: snapshot_and_cdc`"+` and a completed snapshot, the input runs the full snapshot again, so every item gets its current state. The CDC readers also resume from `+"`TRIM_HORIZON`"+`, so expect duplicates. The intermediate changes are still lost.
- With `+"`incremental_snapshot.enabled: true`"+` and a completed backfill, the input resets the backfill and runs it again while the table streams. The CDC readers also resume from `+"`TRIM_HORIZON`"+`. The intermediate changes are still lost.

A repeated snapshot or backfill reads only the items that are in the table. An item that was deleted during the lost window is not read, and the input emits no `+"`REMOVE`"+` event for it. A downstream copy of the table keeps that item.

== Alternative

For better performance and longer retention (up to 1 year vs 24 hours), consider using Kinesis Data Streams for DynamoDB with the `+"`aws_kinesis`"+` input instead.

== Message format

Each change event is a JSON object with the fields `+"`tableName`"+`, `+"`eventID`"+`, `+"`eventName`"+` (`+"`INSERT`"+`, `+"`MODIFY`"+`, or `+"`REMOVE`"+`), `+"`eventVersion`"+`, `+"`eventSource`"+`, and `+"`awsRegion`"+`, plus a `+"`dynamodb`"+` object. The `+"`dynamodb`"+` object contains `+"`keys`"+`, `+"`newImage`"+`, and `+"`oldImage`"+` when the stream view type provides them, along with `+"`sequenceNumber`"+`, `+"`streamViewType`"+`, and `+"`sizeBytes`"+`. Snapshot records have an `+"`eventName`"+` of `+"`READ`"+`, carry the whole item in `+"`dynamodb.newImage`"+`, and carry its primary key in `+"`dynamodb.keys`"+`, as stream events do.

Attribute values are converted from DynamoDB's typed format, such as `+"`{\"S\": \"value\"}`"+`, to plain values, such as `+"`\"value\"`"+`. Number attributes stay strings, so convert them in a mapping if you need numeric values.

== Metadata

This input adds the following metadata fields to each message:

- `+"`dynamodb_shard_id`"+` - The shard ID from which the record was read (not set on snapshot records)
- `+"`dynamodb_sequence_number`"+` - The sequence number of the record in the stream (not set on snapshot records)
- `+"`dynamodb_approximate_creation_time`"+` - RFC3339 approximate creation time of the stream record (not set on snapshot records)
- `+"`dynamodb_event_name`"+` - The type of change: `+"`INSERT`"+`, `+"`MODIFY`"+`, `+"`REMOVE`"+`, or `+"`READ`"+` (for snapshot records)
- `+"`dynamodb_table`"+` - The name of the DynamoDB table
- `+"`dynamodb_snapshot_segment`"+` - The scan segment that read the record (set only on snapshot records)

== Metrics

This input emits the following metrics:

- `+"`dynamodb_cdc_shards_tracked`"+` - Total number of shards being tracked (gauge)
- `+"`dynamodb_cdc_shards_active`"+` - Number of shards currently being read from (gauge)
- `+"`dynamodb_cdc_snapshot_state`"+` - Snapshot state: 0=`+"`not_started`"+`, 1=`+"`in_progress`"+`, 2=`+"`complete`"+`, 3=`+"`failed`"+` (gauge). In multi-table mode, it covers the incremental snapshot queue: `+"`in_progress`"+` while a table is backfilled, `+"`failed`"+` while a failed table waits to retry, and `+"`complete`"+` otherwise.
- `+"`dynamodb_cdc_snapshot_records_read`"+` - Total records read during snapshot (counter)
- `+"`dynamodb_cdc_snapshot_segments_active`"+` - Number of active snapshot scan segments (gauge)
- `+"`dynamodb_cdc_snapshot_buffer_overflow`"+` - Incremented when the deduplication buffer exceeds its size limit, disabling dedup (counter)
- `+"`dynamodb_cdc_snapshot_segment_duration`"+` - Time taken by each snapshot scan segment to complete (timer)
- `+"`dynamodb_cdc_checkpoint_failures`"+` - Number of failed checkpoint writes to the checkpoint table (counter)
- `+"`dynamodb_cdc_failover_skipped`"+` - Records skipped during global-table failover replay because they predate the resumed cutoff (counter)
- `+"`dynamodb_cdc_snapshot_window_held_items`"+` - Snapshot items held in the incremental snapshot window, waiting for the streams to catch up (gauge)
- `+"`dynamodb_cdc_snapshot_window_dropped_items`"+` - Snapshot items dropped by the incremental snapshot window because a stream record for the same key arrived while the page was read or held (counter)
- `+"`dynamodb_cdc_snapshot_window_wait`"+` - Time from reading an incremental snapshot page to releasing it (timer)
- `+"`dynamodb_cdc_snapshot_backfill_tables_pending`"+` - Tables queued for an incremental backfill that has not started yet (gauge)

== Global table checkpoints (multi-region failover)

In active/active or active/passive multi-region deployments, set `+"`global_table: true`"+` and list the other regions in `+"`global_table_replicas`"+` so the auto-created checkpoint table is provisioned as a DynamoDB Global Table (v2). Checkpoints then replicate across regions: a failed-over pipeline resumes near the last committed position instead of replaying the whole stream. Because each region's stream has its own sequence numbers, cross-region resume is time-based (at-least-once, replaying from the trim horizon up to the last replicated record time). Same-region restarts still resume exactly. If the checkpoint table already exists, enabling `+"`global_table`"+` reconciles it towards the desired configuration: any missing replica regions are added by calling `+"`UpdateTable`"+`. The existing table must have been created in global mode (it must use a `+"`TableId`"+` hash key). Pointing `+"`global_table`"+` at a pre-existing non-global checkpoint table fails fast with a clear error rather than mutating it.

When `+"`global_table`"+` is enabled the principal additionally needs `+"`dynamodb:CreateTable`"+`, `+"`dynamodb:UpdateTable`"+`, `+"`dynamodb:DescribeTable`"+`, `+"`dynamodb:DescribeLimits`"+`, `+"`iam:CreateServiceLinkedRole`"+`, and create/describe permissions in each replica region.
`).
		Fields(
			service.NewStringListField(dciFieldTables).
				Description("List of table names to stream from. For single table mode, provide one table. For multi-table mode, provide multiple tables.").Version("4.83.0").
				ShortDescription("Table names to stream from. Provide one for single-table mode, or several for multi-table.").
				Default([]any{}),
			service.NewStringEnumField(dciFieldTableDiscoveryMode, "single", "tag", "includelist").
				Description("`single`: Streams from tables specified in the `tables` list. `tag`: Auto-discovers tables by tags (ignores the `tables` field). `includelist`: Streams from tables in the `tables` list. Use `single` instead; `includelist` is kept for backward compatibility.").Version("4.83.0").
				ShortDescription("How tables are discovered: single, tag, or includelist.").
				Default("single").
				Advanced(),
			service.NewStringField(dciFieldTableTagFilter).
				Description("Multi-tag filter in the format `key1:v1,v2;key2:v3,v4`. Matches tables where (key1=v1 OR key1=v2) AND (key2=v3 OR key2=v4). Required when `table_discovery_mode` is `tag`.").Version("4.83.0").
				ShortDescription("Multi-tag filter such as key1:v1,v2;key2:v3. Required when table_discovery_mode is tag.").
				Default("").
				Advanced(),
			service.NewDurationField(dciFieldTableDiscoveryInterval).
				Description("Interval for rescanning and discovering new tables when using `tag` or `includelist` mode. Set to 0 to disable periodic rescanning.").Version("4.83.0").
				ShortDescription("How often to rescan for new tables in tag or includelist mode. Set to 0 to disable.").
				Default("5m").
				Advanced(),
			service.NewStringField(dciFieldCheckpointTable).
				Description("DynamoDB table name for storing checkpoints. Will be created if it doesn't exist.").
				Default("redpanda_dynamodb_checkpoints"),
			service.NewStringField(dciFieldCheckpointNamespace).
				Description("Isolates this pipeline's checkpoints within a shared `checkpoint_table` by prefixing the namespace to the checkpoint key. Use this so that multiple pipelines reading the same stream can share one checkpoint table without overwriting each other's positions, for example per-developer or per-environment test pipelines. Leave empty (the default) to keep the original checkpoint keys unchanged. A namespace isolates readers but does not coordinate them: pipelines that share the same namespace still collide. Changing or removing the namespace changes the checkpoint key. If no checkpoints exist yet under the new key, the pipeline starts from `start_from`. Switching back to a previously used namespace resumes from that namespace's last checkpoints. The value cannot contain a `#` character.").Version("4.101.0").
				ShortDescription("Namespace for checkpoints, letting independent pipelines share one checkpoint table without overwriting each other.").
				Default(""),
			service.NewBoolField(dciFieldGlobalTable).
				Description("Provision the checkpoint table as a DynamoDB Global Table (v2) so checkpoints replicate across regions. Requires `global_table_replicas`. When the table is auto-created it is created as a global table; when it already exists, its replicas are reconciled (missing regions are added by calling `UpdateTable`). The existing table must have been created in global mode (`TableId` hash key). Enabling this against a pre-existing non-global checkpoint table fails fast with a clear error.").
				ShortDescription("Provision the checkpoint table as a DynamoDB Global Table so checkpoints replicate across regions. Requires global_table_replicas.").
				Default(false).
				Advanced().
				Version("4.99.0"),
			service.NewStringListField(dciFieldGlobalTableReplicas).
				Description("Regions other than this pipeline's own region to replicate the checkpoint table to. The pipeline's own region is always included. Required when `global_table` is true. Applied both when the checkpoint table is created and, for an existing global table, when reconciling replicas (missing regions are added; this list is not used to remove regions).").
				ShortDescription("Additional regions to replicate the checkpoint table to. This pipeline's own region is always included.").
				Default([]any{}).
				Advanced().
				Version("4.99.0"),
			service.NewIntField(dciFieldBatchSize).
				Description("Maximum number of records to read per shard in a single request. Valid range: 1-1000.").
				Default(defaultDynamoDBBatchSize).
				LintRule(`root = if this < 1 || this > 1000 { ["batch_size must be between 1 and 1000"] }`).
				Advanced(),
			service.NewDurationField(dciFieldPollInterval).
				Description("Time to wait between polling attempts when no records are available.").
				Default(defaultDynamoDBPollInterval).
				Advanced(),
			service.NewStringEnumField(dciFieldStartFrom, "trim_horizon", "latest").
				Description("Where to start reading on a genuinely fresh pipeline (no checkpoint state exists yet under this `checkpoint_namespace` for the stream). `trim_horizon` starts from the oldest available record, `latest` starts from new records.\n\n`latest` is honoured only on that first discovery: once any checkpoint state exists, shards discovered later - rotation children found by the periodic refresh, and any checkpoint-less shard after a restart - always start at `trim_horizon` so their backlog is never skipped. In practice a restart under `latest` therefore replays from each shard's oldest retained record rather than only new records; at-least-once delivery takes precedence over the configured start position.").
				ShortDescription("Where a fresh pipeline starts: trim_horizon for the oldest record, or latest. After any checkpoint state exists, new shards always start at trim_horizon.").
				Default("trim_horizon"),
			service.NewIntField(dciFieldCheckpointLimit).
				Description("Maximum number of unacknowledged messages before forcing a checkpoint update. Lower values provide better recovery guarantees but increase write overhead.").
				ShortDescription("Maximum unacknowledged messages before a checkpoint update is forced.").
				Default(1000).
				Advanced(),
			service.NewIntField(dciFieldMaxTrackedShards).
				Description("Maximum number of shards holding acknowledgement state at once. A shard is normally forgotten once it has been read to the end, its last batch has been acknowledged and its final checkpoint is written. This limit therefore bounds the shards being read concurrently, not the shards seen over the pipeline's lifetime. Past this limit acknowledgements return an error.").
				Default(10000).
				Advanced(),
			service.NewDurationField(dciFieldCheckpointRetryInitial).
				Description("Time to wait before retrying a failed checkpoint write. The wait doubles after each consecutive failure, up to `checkpoint_retry_max_interval`, and resets once every failed write has landed. Shards whose writes succeed keep being checkpointed while a failed shard waits.").
				ShortDescription("Time to wait before retrying a failed checkpoint write, doubling on each consecutive failure.").
				Default("1s").
				LintRule(`root = if this.parse_duration().catch(0) <= 0 { ["checkpoint_retry_initial_interval must be greater than 0"] }`).
				Advanced().
				Version("4.119.0"),
			service.NewDurationField(dciFieldCheckpointRetryMax).
				Description("Maximum time to wait between retries of a failed checkpoint write. While the checkpoint table keeps failing, acknowledged positions and closed shards' completion markers stay unpersisted for up to this long between attempts.").
				ShortDescription("Maximum time to wait between retries of a failed checkpoint write.").
				Default("30s").
				LintRule(`root = if this.parse_duration().catch(0) <= 0 { ["checkpoint_retry_max_interval must be greater than 0"] }`).
				Advanced().
				Version("4.119.0"),
			service.NewAutoRetryNacksToggleField().Version("4.106.0"),
			service.NewDurationField(dciFieldThrottleBackoff).
				Description("Time to wait when applying backpressure due to too many in-flight messages.").
				Default(defaultDynamoDBThrottleBackoff).
				Advanced(),
			service.NewStringEnumField(dciFieldSnapshotMode, "none", "snapshot_only", "snapshot_and_cdc").
				Description("`none`: Streams CDC events only (default). `snapshot_only`: Performs a one-time full table scan with no ongoing streaming. `snapshot_and_cdc`: Scans the entire table, then streams changes. `snapshot_only` and `snapshot_and_cdc` require a single table. They fail at startup with `table_discovery_mode: tag`, with more than one table in `tables`, or with `signal_table_name` set. To backfill while streaming, leave this at `none` and set `incremental_snapshot.enabled: true`.").Version("4.82.0").
				ShortDescription("Snapshot behaviour: none for CDC only, snapshot_only, or snapshot_and_cdc.").
				Default("none"),
			service.NewIntField(dciFieldSnapshotSegments).
				Description("Number of parallel scan segments (1-10). Higher parallelism scans faster but consumes more Read Capacity Units (RCUs). A lower value is safer to start with. A snapshot that resumes from stored progress keeps the segment count it started with. A changed value applies to the next snapshot.").Version("4.82.0").
				ShortDescription("Number of parallel scan segments, from 1 to 10. Higher parallelism scans faster but uses more RCUs.").
				Default(1).
				LintRule(`root = if this < 1 || this > 10 { ["snapshot_segments must be between 1 and 10"] }`).
				Advanced(),
			service.NewIntField(dciFieldSnapshotBatchSize).
				Description("Records per scan request during snapshot. Maximum 1000. Lower values provide better backpressure control but require more API calls.").Version("4.82.0").
				ShortDescription("Records per scan request during snapshot, up to 1000.").
				Default(100).
				LintRule(`root = if this < 1 || this > 1000 { ["snapshot_batch_size must be between 1 and 1000"] }`).
				Advanced(),
			service.NewDurationField(dciFieldSnapshotThrottle).
				Description("Minimum time between scan requests per segment. Use this to limit Read Capacity Unit (RCU) consumption during snapshot.").Version("4.82.0").
				Default("100ms").
				LintRule(`root = if this.parse_duration().catch(0) <= 0 { ["snapshot_throttle must be greater than 0"] }`).
				Advanced(),
			service.NewBoolField(dciFieldSnapshotDedupe).
				Description("Deduplicate records that appear in both snapshot and CDC stream. During the snapshot, the input buffers the keys of the scanned items. It skips CDC events for those keys that are stamped more than 1 minute before the snapshot start. If the buffer is exceeded, deduplication is disabled to prevent data loss. If the host clock is more than 1 minute ahead of the AWS clock, the input can skip CDC events for writes made immediately after the snapshot start. Those writes are lost. Writes made in the minute before the snapshot start can appear as duplicates. It has no effect with `incremental_snapshot.enabled: true`.").Version("4.82.0").
				ShortDescription("Deduplicate records appearing in both the snapshot and the CDC stream, which requires buffering the keys of scanned items.").
				Default(true).
				Advanced(),
			service.NewIntField(dciFieldSnapshotBufferSize).
				Description("Maximum scanned item keys to buffer for deduplication (approximately 100 bytes per entry). If exceeded, deduplication is disabled and duplicates may be emitted. It has no effect with `incremental_snapshot.enabled: true`.").Version("4.82.0").
				ShortDescription("Maximum scanned item keys buffered for deduplication. Deduplication is disabled if exceeded.").
				Default(100000).
				Advanced(),
			service.NewObjectField(dciFieldIncrementalSnapshot,
				service.NewBoolField(dciFieldIncSnapshotEnabled).
					Description("Backfills each table while streaming, in single- or multi-table mode (in multi-table mode, tables found by discovery are backfilled too). It never emits a snapshot item after a newer change to the same key. With `signal_table_name` set, a table is backfilled only when a `snapshot-execute` signal names it, apart from the exceptions listed under `signal_table_name`. It requires a stream view of `NEW_IMAGE` or `NEW_AND_OLD_IMAGES`, and reads with strongly consistent Scans (twice the RCU of the other modes). It backfills a table once, even if that table was previously only streamed. A `snapshot-execute` signal backfills a completed table again. Each page waits a few seconds for the stream to catch up, so for large tables raise `snapshot_segments` and `snapshot_batch_size` (for example to 10 and 1000). It also needs `dynamodb:DeleteItem` on the checkpoint table, because a stale-checkpoint reset and a repeat signal delete snapshot progress rows. It needs `snapshot_mode: none`: the other modes read the same items, and the input fails to start if both are set.").
					ShortDescription("Backfill each table while streaming, in single- or multi-table mode.").
					Default(false),
				service.NewDurationField(dciFieldIncSnapshotMargin).
					Description("Extra time a snapshot page is held after every shard has streamed past the time of its Scan. The margin covers clock skew between this host and AWS, plus stream publication delay. For an idle shard, the input treats the start of its last empty poll, minus this margin, as the point the shard has streamed to. A page can therefore wait up to twice the margin before release. This only affects the order in which snapshot items leave the input relative to older stream events. It does not affect the correctness of the final value emitted for each key.").
					ShortDescription("Extra hold time per snapshot page for clock skew and stream delay.").
					Default("2s").
					LintRule(`root = if this.parse_duration().catch(-1) < 0 { ["watermark_margin must not be negative"] }`),
				service.NewDurationField(dciFieldIncSnapshotIdleGrace).
					Description("How long a stream shard that has never returned a record must keep returning empty reads before it is treated as caught up. Until then it holds back every snapshot page of its table. It also bounds how long a listed shard that has no reader yet (for example one that is still failing to start) holds back pages. This only affects the order in which snapshot items leave the input relative to older stream events. It does not affect the correctness of the final value emitted for each key.").
					ShortDescription("How long a shard with no records holds back snapshot pages.").
					Default("1m").
					LintRule(`root = if this.parse_duration().catch(0) <= 0 { ["idle_shard_grace must be greater than 0"] }`),
			).
				Description("Backfills each table while it streams, the same way as `incremental_snapshot` in `postgres_cdc` and `mongodb_cdc`. Turn it on with `enabled`. The other fields tune it and have no effect while it is off. The page size, segment count and throttle come from `snapshot_batch_size`, `snapshot_segments` and `snapshot_throttle`.").
				ShortDescription("Backfill tables while streaming, and its tuning.").
				Version("4.120.0").
				Advanced(),
			service.NewStringField(dciFieldSignalTable).
				Description(signalTableDescription).Version("4.120.0").
				ShortDescription("A DynamoDB table whose stream carries control signals, such as snapshot-execute requests.").
				Example("rpcn_signals").
				Default("").
				Optional(),
		).
		Fields(config.SessionFields()...).
		Example(
			"Consume CDC events",
			"Read change events from a DynamoDB table with streams enabled.",
			`
input:
  aws_dynamodb_cdc:
    tables: [my-table]
    region: us-east-1
`,
		).
		Example(
			"Start from latest",
			"Only process new changes, ignoring existing stream data.",
			`
input:
  aws_dynamodb_cdc:
    tables: [orders]
    start_from: latest
    region: us-west-2
`,
		).
		Example(
			"Snapshot and CDC",
			"Scan all existing records, then stream ongoing changes.",
			`
input:
  aws_dynamodb_cdc:
    tables: [products]
    snapshot_mode: snapshot_and_cdc
    snapshot_segments: 5
    region: us-east-1
`,
		).
		Example(
			"Auto-discover tables by tag",
			"Automatically discover and stream from all tables with a specific tag.",
			`
input:
  aws_dynamodb_cdc:
    table_discovery_mode: tag
    table_tag_filter: "stream-enabled:true"
    table_discovery_interval: 5m
    region: us-east-1
`,
		).
		Example(
			"Auto-discover tables by multiple tags",
			"Discover tables matching multiple tag criteria with OR logic per key, AND logic across keys.",
			`
input:
  aws_dynamodb_cdc:
    table_discovery_mode: tag
    table_tag_filter: "environment:prod,staging;team:data,analytics"
    table_discovery_interval: 5m
    region: us-east-1
    # Matches tables with: (environment=prod OR environment=staging) AND (team=data OR team=analytics)
`,
		).
		Example(
			"Share a checkpoint table across pipelines",
			"Give each pipeline that reads the same stream its own `checkpoint_namespace` so that they can share one checkpoint table without overwriting each other's positions. A second pipeline uses the same configuration with a different namespace, such as `dev-bob`.",
			`
input:
  aws_dynamodb_cdc:
    tables: [orders]
    checkpoint_table: shared_dynamodb_checkpoints
    checkpoint_namespace: dev-alice
    start_from: trim_horizon
    region: us-east-1
`,
		).
		Example(
			"Stream from multiple specific tables",
			"Stream from an explicit list of tables simultaneously.",
			`
input:
  aws_dynamodb_cdc:
    table_discovery_mode: includelist
    tables:
      - orders
      - customers
      - products
    region: us-west-2
`,
		)
}

func init() {
	err := service.RegisterBatchInput(
		"aws_dynamodb_cdc", dynamoDBCDCInputConfig(),
		func(conf *service.ParsedConfig, mgr *service.Resources) (service.BatchInput, error) {
			in, err := newDynamoDBCDCInputFromConfig(conf, mgr)
			if err != nil {
				return nil, err
			}
			// With the toggle on (default) transient downstream failures are
			// replayed in-process; with it off a nack pins the shard's
			// checkpoint frontier and redelivery happens on restart.
			return service.AutoRetryNacksBatchedToggled(conf, in)
		})
	if err != nil {
		panic(err)
	}
}

type snapshotConfig struct {
	mode       string
	segments   int
	batchSize  int
	throttle   time.Duration
	dedupe     bool
	bufferSize int
	// watermarkMargin is the incremental window's extra hold time.
	watermarkMargin time.Duration
	// idleShardGrace is how long a never-productive shard may return empty
	// reads before it is treated as caught up.
	idleShardGrace time.Duration
}

type dynamoDBCDCConfig struct {
	tables                 []string
	tableDiscoveryMode     string
	tableTagFilter         string              // Multi-tag filter: "key1:v1,v2;key2:v3"
	parsedTagFilter        map[string][]string // Parsed filter for efficient matching
	tableDiscoveryInterval time.Duration
	checkpointTable        string
	checkpointNamespace    string
	globalTable            bool
	globalTableReplicas    []string
	batchSize              int
	pollInterval           time.Duration
	startFrom              string
	checkpointLimit        int
	maxTrackedShards       int
	checkpointRetryInitial time.Duration
	checkpointRetryMax     time.Duration
	throttleBackoff        time.Duration
	snapshot               snapshotConfig
	signalTable            string
}

type tableStream struct {
	tableName     string
	streamArn     string
	keySchema     []dynamodbtypes.KeySchemaElement // Table's primary key schema for deduplication
	checkpointer  *Checkpointer
	recordBatcher *RecordBatcher

	mu           sync.RWMutex // Level 2 lock - never hold when acquiring dynamoDBCDCInput.mu
	shardReaders map[string]*dynamoDBShardReader
	// completedShards records shards whose reader reached the end of the
	// closed shard (NextShardIterator == nil). DescribeStream keeps listing
	// closed shards for the stream's 24h retention window, so without this
	// set a shard pruned from shardReaders by the cleanup ticker would be
	// rediscovered as new and read again from its checkpoint (or
	// TRIM_HORIZON) on every refresh after cleanup. Entries are dropped once
	// the shard is no longer listed. Guarded by the same lock as
	// shardReaders (ts.mu).
	completedShards map[string]struct{}
	snapshot        *snapshotState
	incremental     *incsnapshot.State // nil unless the incremental snapshot is enabled
	shardRefreshCh  chan struct{}      // Signal coordinator to refresh shards immediately
	// parentFailures tracks shards discovery fails to prepare across refresh
	// cycles, so an unreadable parent cannot hold its children back forever.
	parentFailures parentPrepareFailures
	// streamSpec is the table's stream specification at initialization,
	// checked before an incremental backfill.
	streamSpec *dynamodbtypes.StreamSpecification
	// coordinatorDone is closed when the table's coordinator goroutine exits.
	coordinatorDone chan struct{}
	// isSignalTable marks the table named by signal_table_name: its reader acts
	// on control signals before each batch is sent.
	isSignalTable bool

	// activeShards is the number of running shard readers, published by this
	// table's coordinator and summed across tables into the shards_active
	// gauge (see updateActiveShardsMetric).
	activeShards atomic.Int64

	// honorStartFrom is true only until the first successful shard discovery
	// of a pipeline with no pre-existing checkpoint state. start_from applies
	// exclusively to that case: shards that appear later (stream rotation
	// children) or after a restart with state must start at TRIM_HORIZON, or
	// their backlog would be silently skipped under start_from: latest.
	honorStartFrom atomic.Bool
}

// dynamoDBCDCInput is the main input struct for DynamoDB CDC.
//
// Lock hierarchy: always acquire d.mu before ts.mu to prevent deadlocks.
// Never hold ts.mu when acquiring d.mu.
type dynamoDBCDCInput struct {
	// releaseTick overrides the incremental backfill release interval; tests
	// only, zero in production.
	releaseTick time.Duration
	// backfillRetryBackoff overrides the backoff between retries of a failed
	// incremental backfill; tests only, nil in production.
	backfillRetryBackoff func() backoff.BackOff
	// backfillNeedsChangeWait overrides the wait before retrying a backfill
	// that failed with an error only a change can fix; tests only, zero in
	// production.
	backfillNeedsChangeWait time.Duration
	// backfillRetries paces multi-table incremental prepare and backfill
	// retries per table.
	backfillRetries backfillRetries

	conf          dynamoDBCDCConfig
	awsConf       aws.Config
	dynamoClient  *dynamodb.Client
	streamsClient *dynamodbstreams.Client
	log           *service.Logger
	metrics       dynamoDBCDCMetrics

	mu           sync.RWMutex            // Level 1 lock - acquire before tableStream.mu (protects tableStreams map only)
	msgChan      chan asyncMessage       // immutable after Connect()
	shutSig      *shutdown.Signaller     // immutable after Connect()
	tableStreams map[string]*tableStream // keyed by table name

	// Legacy fields for backward compatibility with single table mode
	resolvedTable string // Actual table name for single-table path; may differ from conf.tables in tag discovery mode
	streamArn     *string
	keySchema     []dynamodbtypes.KeySchemaElement // Table's primary key schema for deduplication
	checkpointer  *Checkpointer
	recordBatcher *RecordBatcher
	shardReaders  map[string]*dynamoDBShardReader
	// completedShards records shards whose reader reached the end of the
	// closed shard (NextShardIterator == nil). DescribeStream keeps listing
	// closed shards for the stream's 24h retention window, so without this
	// set a shard pruned from shardReaders by the cleanup ticker would be
	// rediscovered as new and read again from its checkpoint (or
	// TRIM_HORIZON) on every refresh after cleanup. Entries are dropped once
	// the shard is no longer listed. Guarded by the same lock as
	// shardReaders (d.mu).
	completedShards map[string]struct{}
	snapshot        *snapshotState     // nil if snapshot mode is "none"
	incremental     *incsnapshot.State // nil unless the incremental snapshot is enabled
	shardRefreshCh  chan struct{}      // Signal coordinator to refresh shards immediately
	// parentFailures tracks shards discovery fails to prepare across refresh
	// cycles, so an unreadable parent cannot hold its children back forever.
	parentFailures parentPrepareFailures

	// refreshInterval and cleanupInterval override shardRefreshInterval and
	// shardCleanupInterval when non-zero (tests drive coordinators with
	// millisecond intervals).
	refreshInterval time.Duration
	cleanupInterval time.Duration

	backgroundWorkers sync.WaitGroup // Tracks background goroutines for proper cleanup

	// ackMu makes Close wait for the ack functions that are running. Each ack
	// function holds the read lock while it checks closed and does its work.
	// Close holds the write lock to set closed. After that, no ack function
	// runs, and all later acks are dropped without a checkpoint. Close has no
	// timeout for this wait: the ack context limits a running checkpoint
	// write, and Benthos waits for its own pending acks before it calls Close.
	ackMu sync.RWMutex
	// closed is true after Close starts. The ack functions read it, and drop
	// the ack when it is true. Guarded by ackMu.
	closed bool

	// msgSenders tracks single-table producers outside the shard coordinator
	// (the incremental backfill) that send on msgChan. The coordinator waits
	// on it before closing msgChan, so a late send cannot hit a closed channel.
	msgSenders sync.WaitGroup
	// backfillCancel cancels the single-table incremental backfill; the
	// shard coordinator calls it before waiting on msgSenders. Set before the
	// coordinator starts; nil when no backfill runs.
	backfillCancel context.CancelFunc
	// backfills orders multi-table incremental backfills; nil unless
	// the incremental snapshot is enabled in multi-table mode.
	backfills *incsnapshot.TableQueue

	// honorStartFrom (single-table path; see tableStream.honorStartFrom for
	// multi-table) is true only until the first successful shard discovery of
	// a pipeline with no pre-existing checkpoint state. start_from applies
	// exclusively to that case: shards that appear later (stream rotation
	// children) or after a restart with state must start at TRIM_HORIZON, or
	// their backlog would be silently skipped under start_from: latest.
	honorStartFrom atomic.Bool
}

type dynamoDBCDCMetrics struct {
	shardsTracked           *service.MetricGauge
	shardsActive            *service.MetricGauge
	snapshotState           *service.MetricGauge
	snapshotRecordsRead     *service.MetricCounter
	snapshotSegmentsActive  *service.MetricGauge
	snapshotBufferOverflow  *service.MetricCounter // Counts buffer overflow events
	snapshotSegmentDuration *service.MetricTimer   // Tracks segment scan duration
	checkpointFailures      *service.MetricCounter // Counts checkpoint write failures
	failoverSkipped         *service.MetricCounter // Counts records skipped during global-table failover replay
	snapshotWindowDropped   *service.MetricCounter // Counts snapshot items a stream touch removed (skipped at Hold or dropped while held)
	snapshotWindowHeld      *service.MetricGauge   // Live items held in incremental snapshot windows
	snapshotWindowWait      *service.MetricTimer   // Time from a page's read to its release
	backfillTablesPending   *service.MetricGauge   // Tables queued whose incremental backfill has not started yet
}

// newDynamoDBCDCMetrics builds the input's metric set (shared with tests so
// the field list cannot drift and leave nil gauges behind).
func newDynamoDBCDCMetrics(m *service.Metrics) dynamoDBCDCMetrics {
	return dynamoDBCDCMetrics{
		shardsTracked:           m.NewGauge(metricShardsTracked),
		shardsActive:            m.NewGauge(metricShardsActive),
		snapshotState:           m.NewGauge(metricSnapshotState),
		snapshotRecordsRead:     m.NewCounter(metricSnapshotRecordsRead),
		snapshotSegmentsActive:  m.NewGauge(metricSnapshotSegmentsActive),
		snapshotBufferOverflow:  m.NewCounter(metricSnapshotBufferOverflow),
		snapshotSegmentDuration: m.NewTimer(metricSnapshotSegmentDuration),
		checkpointFailures:      m.NewCounter(metricCheckpointFailures),
		failoverSkipped:         m.NewCounter(metricFailoverSkipped),
		snapshotWindowDropped:   m.NewCounter(metricSnapshotWindowDropped),
		snapshotWindowHeld:      m.NewGauge(metricSnapshotWindowHeld),
		snapshotWindowWait:      m.NewTimer(metricSnapshotWindowWait),
		backfillTablesPending:   m.NewGauge(metricBackfillTablesPending),
	}
}

type dynamoDBShardReader struct {
	shardID   string
	iterator  *string
	exhausted bool
	// lastSequenceNumber is the sequence number of the most recent record read
	// from the shard. It is used to obtain a fresh iterator that resumes exactly
	// where reading left off if the current iterator expires (see
	// refreshExpiredIterator).
	lastSequenceNumber string
	failoverCutoff     time.Time // global-table failover: skip records at/under this time
}

// snapshotState encapsulates all state related to snapshot scanning.
// This is only allocated when snapshot mode is enabled (not "none").
type snapshotState struct {
	state         atomic.Int32 // 0=not_started, 1=in_progress, 2=complete, 3=failed
	errOnce       sync.Once    // ensures error is set exactly once
	err           error        // error if snapshot fails (write-once, read-many)
	startTime     time.Time
	endTime       time.Time
	seqBuffer     *snapshotSequenceBuffer
	scanner       *SnapshotScanner
	recordsRead   atomic.Int64
	segmentsTotal int
}

// waitAckGate blocks until every batch counted on gate has been acked or
// nacked, or ctx is cancelled. The gate is per connection attempt: batches a
// previous attempt left buffered in a replaced msgChan settle (or leak) on
// their own attempt's gate and can never wedge the current one.
func waitAckGate(ctx context.Context, gate *sync.WaitGroup) error {
	drained := make(chan struct{})
	go func() {
		// May outlive this call if ctx fires first; bounded by process lifetime.
		gate.Wait()
		close(drained)
	}()
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// snapshotSequenceBuffer tracks the snapshot start time of each item the
// snapshot emitted. CDC events use it to skip versions of an item that the
// snapshot already emitted.
//
// Architecture: Lock-free sharded hash table design
//
// Instead of a single map with one lock (which would cause severe contention
// with parallel snapshot segment readers), this uses 32 independent shards,
// each with its own lock. Keys are distributed across shards using FNV-1a hash.
//
// Concurrency improvement: 10-30x less lock contention on high-core machines
//
// Example: On a 64-core machine scanning a 100M row table with 10 parallel segments:
//   - Single lock: All 10 goroutines fight for 1 lock = ~90% time waiting
//   - 32 shards:   Each goroutine gets its own shard 97% of the time = ~3% time waiting
//
// Why 32 shards? Power-of-2 for fast modulo (hash%numBufferShards), and matches typical core counts.
const numBufferShards = 32

type snapshotSequenceBuffer struct {
	shards           [numBufferShards]bufferShard // Independent shards with separate locks
	maxSize          int
	totalCount       atomic.Int64 // Track total size across all shards (lock-free)
	overflow         atomic.Bool  // true if buffer exceeded maxSize
	overflowReported atomic.Bool  // true if overflow has been reported to metrics (emit once)
}

// bufferShard is a single shard of the buffer with its own lock.
// Each shard handles ~1/32 of all keys (on average, due to FNV-1a distribution).
type bufferShard struct {
	mu sync.RWMutex

	// sequences maps an item key to the snapshot start time. It stores
	// time.Time, not a formatted string, because the snapshot start is in the
	// host zone and the stream record time is in UTC. Strings in different
	// zones do not compare in time order.
	sequences map[string]time.Time
}

func newSnapshotSequenceBuffer(maxSize int) *snapshotSequenceBuffer {
	buf := &snapshotSequenceBuffer{
		maxSize: maxSize,
	}
	// Initialize each shard
	for i := range buf.shards {
		buf.shards[i].sequences = make(map[string]time.Time, maxSize/numBufferShards)
	}
	return buf
}

// getShard returns the shard for a given key using FNV-1a hash.
//
// Performance rationale: This function is called millions of times during snapshot scans
// and is a hot path. The inline FNV-1a implementation provides:
//
//  1. Zero allocations (vs hash/fnv.New32a which allocates)
//  2. ~2-3x faster than the standard library version
//  3. Excellent key distribution across 32 shards
//
// The sharded design provides 10-30x better concurrency on high-core machines by
// reducing lock contention. With 32 shards and FNV-1a's good distribution, most
// goroutines access different shards simultaneously rather than fighting over one lock.
//
// FNV-1a algorithm: https://en.wikipedia.org/wiki/Fowler%E2%80%93Noll%E2%80%93Vo_hash_function
func (s *snapshotSequenceBuffer) getShard(key string) *bufferShard {
	// FNV-1a constants (32-bit version)
	const offset32 = 2166136261 // FNV offset basis
	const prime32 = 16777619    // FNV prime

	hash := uint32(offset32)
	for i := 0; i < len(key); i++ {
		hash ^= uint32(key[i]) // XOR with byte
		hash *= prime32        // Multiply by FNV prime
	}
	return &s.shards[hash%numBufferShards]
}

func (s *snapshotSequenceBuffer) RecordSnapshotItem(key string, snapshotStart time.Time) {
	// Quick overflow check without locking
	if s.overflow.Load() {
		return
	}

	shard := s.getShard(key)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// Check if key already exists (update, not insert)
	if _, exists := shard.sequences[key]; exists {
		shard.sequences[key] = snapshotStart
		return
	}

	// Check total size before inserting
	newTotal := s.totalCount.Add(1)
	if newTotal > int64(s.maxSize) {
		// Only set overflow once to avoid repeated metric increments
		if !s.overflow.Load() {
			s.overflow.Store(true)
		}
		s.totalCount.Add(-1) // Revert the count
		return
	}

	shard.sequences[key] = snapshotStart
}

func (s *snapshotSequenceBuffer) ShouldSkipCDCEvent(key string, cdcTime time.Time) bool {
	// If buffer overflowed, we can't deduplicate reliably
	// Better to emit duplicates than lose data
	if s.overflow.Load() {
		return false
	}

	shard := s.getShard(key)
	shard.mu.RLock()
	snapshotStart, exists := shard.sequences[key]
	shard.mu.RUnlock()

	if !exists {
		return false
	}

	// Skip only if the CDC event happened before the snapshot start, so the snapshot already emitted this version.
	// ApproximateCreationDateTime is rounded down to the second, but the snapshot start keeps nanoseconds. An event
	// stamped in the start second can have happened after the start, so we keep it (a possible duplicate, not a loss).
	return cdcTime.Before(snapshotStart.Truncate(time.Second))
}

func (s *snapshotSequenceBuffer) IsOverflow() bool {
	return s.overflow.Load()
}

func (s *snapshotSequenceBuffer) Size() int {
	return int(s.totalCount.Load())
}

// parseTableTagFilter parses tag filter.
// Format: "key1:v1,v2;key2:v3,v4" means (key1=v1 OR key1=v2) AND (key2=v3 OR key2=v4)
// Returns: map[tagKey][]acceptableValues for efficient matching
func parseTableTagFilter(filter string) (map[string][]string, error) {
	if filter == "" {
		return nil, nil
	}

	result := make(map[string][]string)

	// Split by semicolon to get key-value groups
	for pair := range strings.SplitSeq(filter, ";") {
		// Trim whitespace to allow "key1:v1 ; key2:v2" format
		pair = strings.TrimSpace(pair)
		if pair == "" {
			continue
		}

		// Split by first colon to separate key from values
		parts := strings.SplitN(pair, ":", 2)
		if len(parts) != 2 {
			return nil, fmt.Errorf("invalid tag filter format at '%s': expected 'key:value1,value2' format", pair)
		}

		key := strings.TrimSpace(parts[0])
		if key == "" {
			return nil, fmt.Errorf("empty tag key in filter '%s'", pair)
		}

		// Check for duplicate keys
		if _, exists := result[key]; exists {
			return nil, fmt.Errorf("duplicate tag key '%s' in filter", key)
		}

		// Split values by comma
		valueStr := strings.TrimSpace(parts[1])
		if valueStr == "" {
			return nil, fmt.Errorf("empty tag value list for key '%s'", key)
		}

		values := strings.Split(valueStr, ",")
		trimmedValues := make([]string, 0, len(values))

		for _, v := range values {
			trimmed := strings.TrimSpace(v)
			if trimmed != "" {
				trimmedValues = append(trimmedValues, trimmed)
			}
		}

		if len(trimmedValues) == 0 {
			return nil, fmt.Errorf("no valid values for tag key '%s'", key)
		}

		result[key] = trimmedValues
	}

	if len(result) == 0 {
		return nil, fmt.Errorf("no valid tag filters found in '%s'", filter)
	}

	return result, nil
}

// newInputRecordBatcher builds the input's record batcher over cp. The
// budget scales with the larger of checkpoint_limit and batch_size: readers
// reserve the full batch_size before every read, so a checkpoint_limit below
// batch_size must not shrink the budget below what batch-sized reads need -
// otherwise TryReserve refuses whenever anything is in flight and the whole
// input serializes to one batch in flight globally. The persister is started
// separately (RecordBatcher.Run) once the input's workers are running.
func newInputRecordBatcher(conf dynamoDBCDCConfig, cp *Checkpointer, failures *service.MetricCounter, log *service.Logger) *RecordBatcher {
	// Built explicitly so a nil *Checkpointer stays a nil interface (tests).
	var store checkpointer
	if cp != nil {
		store = cp
	}
	b := NewRecordBatcher(conf.maxTrackedShards, max(conf.checkpointLimit, conf.batchSize), store, failures, log)
	// Configs built in tests leave these zero; keep the defaults then.
	if conf.checkpointRetryInitial > 0 {
		b.retryInitial = conf.checkpointRetryInitial
	}
	if conf.checkpointRetryMax > 0 {
		b.retryMax = conf.checkpointRetryMax
	}
	return b
}

// validateDynamoDBCDCConfig validates the configuration for consistency
func validateDynamoDBCDCConfig(conf dynamoDBCDCConfig) error {
	// Validate tag discovery mode requirements
	if conf.tableDiscoveryMode == discoveryModeTag {
		if conf.tableTagFilter == "" {
			return errors.New("table_tag_filter is required when table_discovery_mode is 'tag'")
		}
	}

	// Validate tables list for non-tag modes
	if conf.tableDiscoveryMode != discoveryModeTag && len(conf.tables) == 0 {
		return errors.New("tables list cannot be empty when table_discovery_mode is 'single' or 'includelist'")
	}

	if conf.globalTable && len(conf.globalTableReplicas) == 0 {
		return errors.New("global_table requires at least one replica region in global_table_replicas")
	}

	if conf.signalTable != "" && slices.Contains(conf.tables, conf.signalTable) {
		return fmt.Errorf("signal_table_name %q must not also appear in tables", conf.signalTable)
	}

	if strings.Contains(conf.checkpointNamespace, "#") {
		return errors.New("checkpoint_namespace must not contain '#'")
	}

	// The GetRecords Limit range; also keeps batch_size at or below the
	// tracker budget's floor so a reservation can always eventually fit.
	if conf.batchSize < 1 || conf.batchSize > 1000 {
		return errors.New("batch_size must be between 1 and 1000")
	}

	if conf.checkpointRetryMax < conf.checkpointRetryInitial {
		return fmt.Errorf("checkpoint_retry_max_interval (%v) must not be less than checkpoint_retry_initial_interval (%v)", conf.checkpointRetryMax, conf.checkpointRetryInitial)
	}

	// Validate snapshot configuration
	if conf.snapshot.segments < 1 || conf.snapshot.segments > 10 {
		return errors.New("snapshot_segments must be between 1 and 10")
	}

	if conf.snapshot.batchSize < 1 || conf.snapshot.batchSize > 1000 {
		return errors.New("snapshot_batch_size must be between 1 and 1000")
	}

	if conf.snapshot.mode != snapshotModeNone && conf.snapshot.throttle <= 0 {
		return fmt.Errorf("snapshot_throttle must be greater than 0, got %v", conf.snapshot.throttle)
	}

	// Snapshot modes other than incremental are only supported for
	// single-table streaming; incremental is multi-table capable.
	// Tag discovery is always multi-table. Includelist with >1 table is multi-table.
	// Includelist with exactly 1 table routes to the single-table path at
	// runtime, unless a signal table is set: it is one more stream.
	isMultiTable := conf.tableDiscoveryMode == discoveryModeTag ||
		len(conf.tables) > 1 || conf.signalTable != ""
	if conf.signalTable != "" && conf.snapshot.mode != snapshotModeNone && conf.snapshot.mode != snapshotModeIncremental {
		return fmt.Errorf("snapshot_mode %q cannot be used with signal_table_name: a signal table makes the input multi-table; use snapshot_mode none, with incremental_snapshot.enabled for a backfill", conf.snapshot.mode)
	}
	if conf.snapshot.mode != snapshotModeNone && conf.snapshot.mode != snapshotModeIncremental && isMultiTable {
		return fmt.Errorf("snapshot_mode %q is not supported with multi-table streaming; use snapshot_mode: none, with incremental_snapshot.enabled for a backfill", conf.snapshot.mode)
	}
	if conf.snapshot.watermarkMargin < 0 {
		return fmt.Errorf("incremental_snapshot.watermark_margin must not be negative, got %v", conf.snapshot.watermarkMargin)
	}
	if conf.snapshot.idleShardGrace <= 0 {
		return fmt.Errorf("incremental_snapshot.idle_shard_grace must be greater than 0, got %v", conf.snapshot.idleShardGrace)
	}

	return nil
}

func dynamoCDCInputConfigFromParsed(pConf *service.ParsedConfig) (conf dynamoDBCDCConfig, err error) {
	if conf.tables, err = pConf.FieldStringList(dciFieldTables); err != nil {
		return
	}
	if conf.tableDiscoveryMode, err = pConf.FieldString(dciFieldTableDiscoveryMode); err != nil {
		return
	}
	if conf.tableTagFilter, err = pConf.FieldString(dciFieldTableTagFilter); err != nil {
		return
	}
	// Parse tag filter at config time if provided
	if conf.tableTagFilter != "" {
		if conf.parsedTagFilter, err = parseTableTagFilter(conf.tableTagFilter); err != nil {
			return conf, fmt.Errorf("invalid table_tag_filter: %w", err)
		}
	}
	if conf.tableDiscoveryInterval, err = pConf.FieldDuration(dciFieldTableDiscoveryInterval); err != nil {
		return
	}
	if conf.checkpointTable, err = pConf.FieldString(dciFieldCheckpointTable); err != nil {
		return
	}
	if conf.checkpointNamespace, err = pConf.FieldString(dciFieldCheckpointNamespace); err != nil {
		return
	}
	if conf.globalTable, err = pConf.FieldBool(dciFieldGlobalTable); err != nil {
		return
	}
	if conf.globalTableReplicas, err = pConf.FieldStringList(dciFieldGlobalTableReplicas); err != nil {
		return
	}
	if conf.batchSize, err = pConf.FieldInt(dciFieldBatchSize); err != nil {
		return
	}
	if conf.pollInterval, err = pConf.FieldDuration(dciFieldPollInterval); err != nil {
		return
	}
	if conf.startFrom, err = pConf.FieldString(dciFieldStartFrom); err != nil {
		return
	}
	if conf.checkpointLimit, err = pConf.FieldInt(dciFieldCheckpointLimit); err != nil {
		return
	}
	if conf.maxTrackedShards, err = pConf.FieldInt(dciFieldMaxTrackedShards); err != nil {
		return
	}
	if conf.checkpointRetryInitial, err = pConf.FieldDuration(dciFieldCheckpointRetryInitial); err != nil {
		return
	}
	if conf.checkpointRetryMax, err = pConf.FieldDuration(dciFieldCheckpointRetryMax); err != nil {
		return
	}
	if conf.throttleBackoff, err = pConf.FieldDuration(dciFieldThrottleBackoff); err != nil {
		return
	}
	if conf.snapshot.mode, err = pConf.FieldString(dciFieldSnapshotMode); err != nil {
		return
	}
	// Lint rejects it as an enum value, but a config parsed without lint
	// would otherwise still select the internal mode.
	if conf.snapshot.mode == snapshotModeIncremental {
		err = fmt.Errorf("%s: %s is not a valid option, set %s.%s: true instead", dciFieldSnapshotMode, snapshotModeIncremental, dciFieldIncrementalSnapshot, dciFieldIncSnapshotEnabled)
		return
	}
	if conf.snapshot.segments, err = pConf.FieldInt(dciFieldSnapshotSegments); err != nil {
		return
	}
	if conf.snapshot.batchSize, err = pConf.FieldInt(dciFieldSnapshotBatchSize); err != nil {
		return
	}
	if conf.snapshot.throttle, err = pConf.FieldDuration(dciFieldSnapshotThrottle); err != nil {
		return
	}
	if conf.snapshot.dedupe, err = pConf.FieldBool(dciFieldSnapshotDedupe); err != nil {
		return
	}
	if conf.snapshot.bufferSize, err = pConf.FieldInt(dciFieldSnapshotBufferSize); err != nil {
		return
	}
	if conf.snapshot.watermarkMargin, err = pConf.FieldDuration(dciFieldIncrementalSnapshot, dciFieldIncSnapshotMargin); err != nil {
		return
	}
	if conf.snapshot.idleShardGrace, err = pConf.FieldDuration(dciFieldIncrementalSnapshot, dciFieldIncSnapshotIdleGrace); err != nil {
		return
	}
	if conf.signalTable, err = pConf.FieldString(dciFieldSignalTable); err != nil {
		return
	}
	var incEnabled bool
	if incEnabled, err = pConf.FieldBool(dciFieldIncrementalSnapshot, dciFieldIncSnapshotEnabled); err != nil {
		return
	}
	if incEnabled {
		// Both read the same items, so enabling both would deliver them twice.
		if conf.snapshot.mode != snapshotModeNone {
			err = fmt.Errorf("%s.%s requires %s: none, got %q: the two are mutually exclusive snapshot modes", dciFieldIncrementalSnapshot, dciFieldIncSnapshotEnabled, dciFieldSnapshotMode, conf.snapshot.mode)
			return
		}
		conf.snapshot.mode = snapshotModeIncremental
	}
	return
}

func newDynamoDBCDCInputFromConfig(pConf *service.ParsedConfig, mgr *service.Resources) (*dynamoDBCDCInput, error) {
	if err := license.CheckRunningEnterprise(mgr); err != nil {
		return nil, err
	}

	conf, err := dynamoCDCInputConfigFromParsed(pConf)
	if err != nil {
		return nil, err
	}

	// Validate configuration
	if err := validateDynamoDBCDCConfig(conf); err != nil {
		return nil, err
	}

	awsConf, err := baws.GetSession(context.Background(), pConf)
	if err != nil {
		return nil, err
	}
	if conf.globalTable && awsConf.Region == "" {
		return nil, errors.New("global_table requires an AWS region to be configured (set `region` or the AWS_REGION environmental variable)")
	}

	input := &dynamoDBCDCInput{
		conf:         conf,
		awsConf:      awsConf,
		shardReaders: make(map[string]*dynamoDBShardReader),
		tableStreams: make(map[string]*tableStream),
		shutSig:      shutdown.NewSignaller(),
		log:          mgr.Logger(),
		metrics:      newDynamoDBCDCMetrics(mgr.Metrics()),
	}

	// Always initialize snapshot state (needed for state tracking and metrics)
	input.snapshot = &snapshotState{
		segmentsTotal: conf.snapshot.segments,
	}
	// The dedupe buffer only serves snapshot_and_cdc: snapshot_only never
	// streams, and incremental orders snapshot items through its window.
	if conf.snapshot.mode == snapshotModeAndCDC && conf.snapshot.dedupe {
		input.snapshot.seqBuffer = newSnapshotSequenceBuffer(conf.snapshot.bufferSize)
	}
	// Same multi-table test as validation. Multi-table incremental keeps its
	// state per table stream instead.
	isMultiTable := conf.tableDiscoveryMode == discoveryModeTag || len(conf.tables) > 1 || conf.signalTable != ""
	if conf.snapshot.mode == snapshotModeIncremental && !isMultiTable {
		input.incremental = incsnapshot.NewState(conf.snapshot.watermarkMargin, conf.snapshot.idleShardGrace)
	}

	return input, nil
}

// discoverTables discovers tables based on the configured discovery mode
func (d *dynamoDBCDCInput) discoverTables(ctx context.Context) ([]string, error) {
	switch d.conf.tableDiscoveryMode {
	case discoveryModeSingle, discoveryModeIncludelist:
		if len(d.conf.tables) == 0 {
			return nil, errors.New("tables list cannot be empty when table_discovery_mode is single or includelist")
		}
		return d.conf.tables, nil

	case discoveryModeTag:
		if d.conf.tableTagFilter == "" {
			return nil, errors.New("table_tag_filter cannot be empty when table_discovery_mode is tag")
		}
		return d.discoverTablesByTag(ctx)

	default:
		return nil, fmt.Errorf("unsupported table_discovery_mode: %s", d.conf.tableDiscoveryMode)
	}
}

// discoverTablesByTag discovers tables that match the configured tag key/value
func (d *dynamoDBCDCInput) discoverTablesByTag(ctx context.Context) ([]string, error) {
	var matchingTables []string
	var lastEvaluatedTableName *string

	// List all tables (paginated)
	for {
		listInput := &dynamodb.ListTablesInput{
			Limit: aws.Int32(100),
		}
		if lastEvaluatedTableName != nil {
			listInput.ExclusiveStartTableName = lastEvaluatedTableName
		}

		listOutput, err := d.dynamoClient.ListTables(ctx, listInput)
		if err != nil {
			return nil, fmt.Errorf("listing tables: %w", err)
		}

		// Check each table for matching tags
		for _, tableName := range listOutput.TableNames {
			// The signal table is streamed as such, never as a source table.
			if tableName == d.conf.signalTable {
				continue
			}

			// Get table ARN first (with timeout)
			descCtx, descCancel := context.WithTimeout(ctx, defaultAPICallTimeout)
			descOutput, err := d.dynamoClient.DescribeTable(descCtx, &dynamodb.DescribeTableInput{
				TableName: aws.String(tableName),
			})
			descCancel()
			if err != nil {
				d.log.Warnf("Failed to describe table %s: %v", tableName, err)
				continue
			}

			if descOutput.Table.TableArn == nil {
				d.log.Warnf("Table %s has no ARN, skipping", tableName)
				continue
			}

			// List tags for the table (with pagination and timeout)
			var nextToken *string
			foundMatch := false
			matchedTags := make(map[string]bool)
			for {
				tagsCtx, tagsCancel := context.WithTimeout(ctx, defaultAPICallTimeout)
				tagsOutput, err := d.dynamoClient.ListTagsOfResource(tagsCtx, &dynamodb.ListTagsOfResourceInput{
					ResourceArn: descOutput.Table.TableArn,
					NextToken:   nextToken,
				})
				tagsCancel()
				if err != nil {
					d.log.Warnf("Failed to list tags for table %s: %v", tableName, err)
					break
				}

				// Check if table has matching tags

				for _, tag := range tagsOutput.Tags {
					if tag.Key == nil || tag.Value == nil {
						continue
					}

					// Check if this tag key is in our filter
					acceptedValues, exists := d.conf.parsedTagFilter[*tag.Key]
					if !exists {
						continue // Not a key we're filtering on
					}

					// Check if the value matches any accepted value for this key
					if slices.Contains(acceptedValues, *tag.Value) {
						matchedTags[*tag.Key] = true
					}
				}

				// Must match ALL keys (AND logic across keys)
				if len(matchedTags) == len(d.conf.parsedTagFilter) {
					matchingTables = append(matchingTables, tableName)
					d.log.Infof("Discovered table %s matching tag filter with tags: %v", tableName, matchedTags)
					foundMatch = true
				}

				if foundMatch || tagsOutput.NextToken == nil {
					break
				}
				nextToken = tagsOutput.NextToken
			}
		}

		lastEvaluatedTableName = listOutput.LastEvaluatedTableName
		if lastEvaluatedTableName == nil {
			break
		}
	}

	if len(matchingTables) == 0 {
		d.log.Warnf("No tables found matching tag filter: %s", d.conf.tableTagFilter)
	}

	return matchingTables, nil
}

func (d *dynamoDBCDCInput) Connect(ctx context.Context) error {
	d.dynamoClient = dynamodb.NewFromConfig(d.awsConf)
	d.streamsClient = dynamodbstreams.NewFromConfig(d.awsConf)

	// Initialize message channel with buffer to reduce blocking between scanner and processor
	// Buffer size of 1000 allows scanner to work ahead without blocking
	d.msgChan = make(chan asyncMessage, 1000)
	d.shardRefreshCh = make(chan struct{}, 1)

	// Discover tables based on configured mode
	tables, err := d.discoverTables(ctx)
	if err != nil {
		return fmt.Errorf("discovering tables: %w", err)
	}
	if d.conf.signalTable != "" {
		tables = slices.DeleteFunc(slices.Clone(tables), func(t string) bool { return t == d.conf.signalTable })
	}

	if len(tables) == 0 {
		return errors.New("no tables found to stream from")
	}

	d.log.Infof("Discovered %d table(s) to stream: %v", len(tables), tables)

	// The signal table is one more stream, so the input always takes the
	// multi-table path when one is set.
	if d.conf.signalTable != "" {
		return d.connectMultipleTables(ctx, append(tables, d.conf.signalTable))
	}

	// Use optimized single-table code path when there is exactly one table
	// This covers both "single" mode and "includelist" mode with one table
	if len(tables) == 1 {
		return d.connectSingleTable(ctx, tables[0])
	}

	// Multi-table mode (includelist with >1 table, or tag discovery)
	return d.connectMultipleTables(ctx, tables)
}

// connectSingleTable handles the single table mode (legacy behavior)
func (d *dynamoDBCDCInput) connectSingleTable(ctx context.Context, tableName string) error {
	d.resolvedTable = tableName
	// Get stream ARN
	descTable, err := d.dynamoClient.DescribeTable(ctx, &dynamodb.DescribeTableInput{
		TableName: &tableName,
	})
	if err != nil {
		if _, ok := errors.AsType[*types.ResourceNotFoundException](err); ok {
			return fmt.Errorf("table %s does not exist", tableName)
		}
		return fmt.Errorf("describing table %s: %w", tableName, err)
	}

	d.streamArn = descTable.Table.LatestStreamArn
	if d.streamArn == nil {
		return fmt.Errorf("no stream enabled on table %s", tableName)
	}

	// Store key schema for snapshot deduplication
	d.keySchema = descTable.Table.KeySchema
	if d.conf.snapshot.mode == snapshotModeIncremental {
		if err := incsnapshot.RequireNewImage(tableName, descTable.Table.StreamSpecification); err != nil {
			return err
		}
	}

	// Initialize checkpointer
	d.checkpointer, err = NewCheckpointer(ctx, d.dynamoClient, CheckpointerConfig{
		TableName:            d.conf.checkpointTable,
		SourceTable:          tableName,
		StreamArn:            *d.streamArn,
		Namespace:            d.conf.checkpointNamespace,
		CheckpointLimit:      d.conf.checkpointLimit,
		GlobalTable:          d.conf.globalTable,
		Region:               d.awsConf.Region,
		ReplicaRegions:       d.conf.globalTableReplicas,
		ClearSnapshotRequest: d.conf.signalTable != "",
	}, d.log)
	if err != nil {
		return fmt.Errorf("creating checkpointer: %w", err)
	}

	// Initialize record batcher. Its checkpoint persister starts with the
	// shard coordinator (startSingleTableCoordinator), once this attempt
	// can no longer fail: Benthos retries a failed Connect, and a worker
	// started before the checkpoint state probe or shard discovery would
	// outlive the attempt that started it.
	d.recordBatcher = newInputRecordBatcher(d.conf, d.checkpointer, d.metrics.checkpointFailures, d.log)

	// start_from only applies to a genuinely fresh pipeline: if any checkpoint
	// state already exists, shards without checkpoints are rotation children
	// created while we were down and must be read from TRIM_HORIZON.
	hasState, err := d.checkpointer.HasAnyState(ctx)
	if err != nil {
		return fmt.Errorf("probing checkpoint state: %w", err)
	}
	d.honorStartFrom.Store(!hasState)

	d.log.Infof("Connected to DynamoDB stream: %s", *d.streamArn)

	// Handle snapshot mode
	if d.conf.snapshot.mode != snapshotModeNone {
		return d.connectWithSnapshot(ctx, tableName, descTable.ResultMetadata)
	}

	// CDC-only mode (existing behavior)
	return d.connectCDCOnly(ctx)
}

// connectMultipleTables handles streaming from multiple tables simultaneously
func (d *dynamoDBCDCInput) connectMultipleTables(ctx context.Context, tables []string) error {
	// Initialize each table stream
	var signalErr error
	for _, tableName := range tables {
		if _, err := d.initializeTableStream(ctx, tableName); err != nil {
			if tableName == d.conf.signalTable {
				signalErr = err
				continue
			}
			d.log.Errorf("Failed to initialize table stream for %s: %v", tableName, err)
			// Continue with other tables rather than failing completely
			continue
		}
	}

	d.mu.RLock()
	tableCount := len(d.tableStreams)
	_, signalOK := d.tableStreams[d.conf.signalTable]
	d.mu.RUnlock()

	// Signals cannot be sent without the signal table, so its failure is not
	// tolerated like a source table's.
	if d.conf.signalTable != "" && !signalOK {
		if signalErr == nil {
			signalErr = fmt.Errorf("signal_table_name %s was not initialized", d.conf.signalTable)
		}
		return signalErr
	}

	// A signal table alone has nothing to stream.
	sourceCount := tableCount
	if d.conf.signalTable != "" {
		sourceCount--
	}
	if sourceCount == 0 {
		return errors.New("initializing table streams: none succeeded")
	}

	d.log.Infof("Successfully initialized %d table stream(s)", tableCount)

	// The queue exists before any coordinator starts: the signal table's
	// reader may push to it as soon as it runs, and so may a retried prepare.
	if d.conf.snapshot.mode == snapshotModeIncremental {
		d.backfills = incsnapshot.NewTableQueue()
	}

	// Incremental backfills are prepared before any shard is discovered or
	// any coordinator starts, so a stale-checkpoint reset precedes every
	// reader checkpoint advance. Only tables that need a backfill are queued.
	// A failed prepare is retried in the background, outliving this Connect
	// call (but not the input).
	var needBackfill []string
	if d.conf.snapshot.mode == snapshotModeIncremental {
		d.mu.RLock()
		streams := maps.Clone(d.tableStreams)
		d.mu.RUnlock()
		retryCtx := context.WithoutCancel(ctx)
		for _, tableName := range slices.Sorted(maps.Keys(streams)) {
			if d.prepareOrRetryTableBackfill(ctx, retryCtx, tableName, streams[tableName]) {
				needBackfill = append(needBackfill, tableName)
			}
		}
	}

	// Discover shards synchronously so that shard iterators (especially LATEST)
	// are positioned before Connect returns. This prevents a race where writes
	// between Connect() and async shard discovery would be invisible.
	d.mu.RLock()
	for tableName, ts := range d.tableStreams {
		if err := d.refreshTableShards(ctx, tableName, ts); err != nil {
			d.log.Warnf("Failed to discover shards for table %s: %v", tableName, err)
		}
	}
	d.mu.RUnlock()

	// Tables are queued by name so the backfill order (and its logs) is
	// deterministic.
	for _, tableName := range needBackfill {
		d.backfills.Push(tableName)
	}

	// Start coordinators for all tables
	d.mu.RLock()
	for tableName, ts := range d.tableStreams {
		d.startTableCoordinator(tableName, ts)
	}
	d.mu.RUnlock()

	// The queue worker starts after every coordinator, so each table's shard
	// readers are running before its Scan begins.
	if d.conf.snapshot.mode == snapshotModeIncremental {
		d.startBackgroundWorker("incremental snapshot queue", d.runBackfillQueue)
	}

	// Start periodic table discovery if enabled
	if d.conf.tableDiscoveryInterval > 0 && d.conf.tableDiscoveryMode != discoveryModeSingle {
		d.startBackgroundWorker("periodic table discovery", d.periodicTableDiscovery)
	}

	// Signal HasStopped when all background workers finish so Close() doesn't
	// wait for the full shutdown timeout. In single-table mode startShardCoordinator
	// handles this directly; in multi-table mode we need a watcher goroutine.
	go func() {
		d.backgroundWorkers.Wait()
		close(d.msgChan)
		d.shutSig.TriggerHasStopped()
	}()

	return nil
}

// initializeTableStream creates and initializes a tableStream for a given table.
// Returns (true, nil) if a new stream was created, (false, nil) if it already existed.
func (d *dynamoDBCDCInput) initializeTableStream(ctx context.Context, tableName string) (bool, error) {
	// Quick check under read lock to avoid unnecessary API calls.
	d.mu.RLock()
	_, exists := d.tableStreams[tableName]
	d.mu.RUnlock()
	if exists {
		d.log.Debugf("Table stream for %s already initialized", tableName)
		return false, nil
	}

	// Perform AWS API calls outside the lock to avoid blocking other consumers.
	descCtx, descCancel := context.WithTimeout(ctx, defaultAPICallTimeout)
	descTable, err := d.dynamoClient.DescribeTable(descCtx, &dynamodb.DescribeTableInput{
		TableName: &tableName,
	})
	descCancel()
	if err != nil {
		return false, fmt.Errorf("describing table %s: %w", tableName, err)
	}

	if descTable.Table.LatestStreamArn == nil {
		return false, fmt.Errorf("no stream enabled on table %s", tableName)
	}

	streamArn := *descTable.Table.LatestStreamArn

	// Signals are read from the inserted item, so the stream must carry it.
	isSignalTable := tableName == d.conf.signalTable
	if isSignalTable {
		if err := incsnapshot.RequireSignalStreamView(tableName, descTable.Table.StreamSpecification); err != nil {
			return false, err
		}
	}

	// Initialize checkpointer for this table
	checkpointer, err := NewCheckpointer(ctx, d.dynamoClient, CheckpointerConfig{
		TableName:            d.conf.checkpointTable,
		SourceTable:          tableName,
		StreamArn:            streamArn,
		Namespace:            d.conf.checkpointNamespace,
		CheckpointLimit:      d.conf.checkpointLimit,
		GlobalTable:          d.conf.globalTable,
		Region:               d.awsConf.Region,
		ReplicaRegions:       d.conf.globalTableReplicas,
		ClearSnapshotRequest: d.conf.signalTable != "",
	}, d.log)
	if err != nil {
		return false, fmt.Errorf("creating checkpointer for table %s: %w", tableName, err)
	}

	// Initialize record batcher for this table; its persister starts with
	// the table's coordinator (startTableCoordinator).
	recordBatcher := newInputRecordBatcher(d.conf, checkpointer, d.metrics.checkpointFailures, d.log)

	// start_from only applies to a genuinely fresh pipeline: if any checkpoint
	// state already exists for this table, shards without checkpoints are
	// rotation children created while we were down and must be read from
	// TRIM_HORIZON.
	hasState, err := checkpointer.HasAnyState(ctx)
	if err != nil {
		return false, fmt.Errorf("probing checkpoint state for table %s: %w", tableName, err)
	}

	// Re-check under write lock before inserting (another goroutine may have
	// initialized this table concurrently during periodic discovery).
	d.mu.Lock()
	defer d.mu.Unlock()

	if _, exists := d.tableStreams[tableName]; exists {
		d.log.Debugf("Table stream for %s initialized by another goroutine", tableName)
		return false, nil
	}

	// Create table stream
	// Only snapshot_mode none, with or without the incremental snapshot,
	// reaches the multi-table path
	// (validated at config time).
	ts := &tableStream{
		tableName:      tableName,
		streamArn:      streamArn,
		keySchema:      descTable.Table.KeySchema,
		checkpointer:   checkpointer,
		recordBatcher:  recordBatcher,
		shardReaders:   make(map[string]*dynamoDBShardReader),
		shardRefreshCh: make(chan struct{}, 1),
		streamSpec:     descTable.Table.StreamSpecification,
		// Closed by the goroutine startTableCoordinator launches.
		coordinatorDone: make(chan struct{}),
		isSignalTable:   isSignalTable,
	}
	// The signal table is never backfilled, so it gets no incremental state.
	if d.conf.snapshot.mode == snapshotModeIncremental && !isSignalTable {
		ts.incremental = incsnapshot.NewState(d.conf.snapshot.watermarkMargin, d.conf.snapshot.idleShardGrace)
	}
	ts.honorStartFrom.Store(!hasState)

	// Marked prepare-pending as it is published, under the same d.mu hold,
	// so no signal or queue pop can find the table before its first prepare
	// (at connect or discovery) has run. That prepare clears the mark. The
	// mark's mutex is a leaf lock, so taking it under d.mu is safe.
	if ts.incremental != nil {
		d.backfillRetries.beginPrepare(tableName)
	}
	d.tableStreams[tableName] = ts
	d.log.Infof("Initialized table stream for %s (stream ARN: %s)", tableName, streamArn)

	return true, nil
}

// connectCDCOnly starts CDC streaming without snapshot (original behavior)
func (d *dynamoDBCDCInput) connectCDCOnly(ctx context.Context) error {
	// Mark snapshot as complete (never started)
	d.snapshot.state.Store(snapshotStateComplete)
	d.metrics.snapshotState.Set(int64(snapshotStateComplete))

	// Initialize shards
	if err := d.refreshShards(ctx); err != nil {
		return fmt.Errorf("initializing shards: %w", err)
	}

	// Verify at least one shard reader started successfully
	d.mu.Lock()
	activeCount := len(d.shardReaders)
	d.mu.Unlock()

	if activeCount == 0 {
		return errors.New("initializing shard readers: no active shards available")
	}

	// Start the shard coordinator and the checkpoint persister in the background
	d.startSingleTableCoordinator()

	return nil
}

// snapshotDedupeClockSkewMargin is the time that handleSnapshotBatch subtracts
// from the snapshot start when it records a scanned item for the dedupe. The
// start comes from the host clock and stream stamps from the AWS clock, so a
// host clock ahead of AWS can stamp a write after the start as older than the
// start. A larger margin gives more duplicates, never loss. 1 min is far more
// than the skew of a host that syncs its clock with NTP.
const snapshotDedupeClockSkewMargin = time.Minute

// warnIfHostClockAhead logs a warning when the clock skew that the SDK measured
// on an AWS response puts the host clock more than
// snapshotDedupeClockSkewMargin ahead of AWS.
func (d *dynamoDBCDCInput) warnIfHostClockAhead(md smithymiddleware.Metadata) {
	// The SDK skew is the AWS time minus the host time.
	if skew, ok := awsmiddleware.GetAttemptSkew(md); ok && -skew > snapshotDedupeClockSkewMargin {
		d.log.Warnf("The host clock is about %v ahead of AWS, more than the %v that %s allows. The input can skip CDC events for writes made just after the snapshot start. Sync the host clock, or set %s: false to keep these writes as duplicates.",
			(-skew).Round(time.Second), snapshotDedupeClockSkewMargin, dciFieldSnapshotDedupe, dciFieldSnapshotDedupe)
	}
}

// connectWithSnapshot handles snapshot + CDC coordination. descTableMetadata
// holds the clock skew that the SDK measured on DescribeTable.
func (d *dynamoDBCDCInput) connectWithSnapshot(ctx context.Context, tableName string, descTableMetadata smithymiddleware.Metadata) error {
	if d.conf.snapshot.mode == snapshotModeIncremental {
		return d.connectIncrementalSingle(ctx, tableName)
	}

	// Record snapshot start time BEFORE doing anything else
	d.snapshot.startTime = time.Now()

	// Check if we have a partial snapshot checkpoint
	snapshotCheckpoint, err := d.checkpointer.SnapshotProgress(ctx)
	if err != nil {
		return fmt.Errorf("getting snapshot progress: %w", err)
	}

	if snapshotCheckpoint.IsComplete() {
		d.log.Info("Snapshot was completed in previous run")

		// CRITICAL SAFETY CHECK: Verify CDC checkpoints are still valid
		// If connector was down >24h, DynamoDB Streams data is gone!
		switch d.conf.snapshot.mode {
		case snapshotModeAndCDC:
			isCDCStale, err := d.isCDCCheckpointStale(ctx)
			if err != nil {
				d.log.Warnf("Failed to check CDC checkpoint staleness: %v, proceeding with caution", err)
			} else if isCDCStale {
				d.log.Warn("CDC checkpoint is stale (stream data no longer available), re-running snapshot to prevent data loss")
				d.log.Info("This happens when the connector was down >24 hours (DynamoDB Streams retention limit)")

				// Clear the snapshot completion marker to force re-snapshot
				// Don't return here - fall through to run snapshot again
				snapshotCheckpoint = NewSnapshotCheckpoint() // Reset to empty
			} else {
				// CDC checkpoint is valid, safe to skip snapshot
				d.snapshot.state.Store(snapshotStateComplete)
				d.metrics.snapshotState.Set(int64(snapshotStateComplete))
				return d.connectCDCOnly(ctx)
			}
		case snapshotModeOnly:
			// Snapshot already done, nothing more to do.
			// Signal completion via SoftStop so ReadBatch returns ErrEndOfInput,
			// and HasStopped so Close() doesn't wait for the shutdown timeout.
			// Returning ErrEndOfInput directly from Connect would cause an
			// infinite reconnect loop because the framework retries Connect on any error.
			d.log.Info("Snapshot-only mode: snapshot complete, exiting")
			d.snapshot.state.Store(snapshotStateComplete)
			d.metrics.snapshotState.Set(int64(snapshotStateComplete))
			close(d.msgChan)
			d.shutSig.TriggerSoftStop()
			d.shutSig.TriggerHasStopped()
			return nil
		}
	}

	// CRITICAL ORDERING FOR DATA LOSS PREVENTION:
	// 1. Start CDC readers FIRST (if snapshot_and_cdc mode)
	//    This ensures we capture ALL changes that happen during snapshot
	if d.conf.snapshot.mode == snapshotModeAndCDC {
		if d.conf.snapshot.dedupe {
			d.warnIfHostClockAhead(descTableMetadata)
		}

		d.log.Info("Starting CDC readers before snapshot to prevent data loss")

		// Initialize shards
		if err := d.refreshShards(ctx); err != nil {
			return fmt.Errorf("initializing shards: %w", err)
		}

		// The snapshot's data-loss guarantee depends on CDC readers running
		// first, so committing zero shards must fail the connection attempt
		// (per-shard preparation failures are non-fatal inside refreshShards)
		// rather than silently snapshotting without CDC coverage.
		d.mu.RLock()
		activeCount := len(d.shardReaders)
		d.mu.RUnlock()
		if activeCount == 0 {
			return errors.New("initializing shard readers: no active shards available")
		}

		// Start the shard coordinator and the checkpoint persister in the background
		d.startSingleTableCoordinator()

		d.log.Info("CDC readers started, will capture changes during snapshot")
	}

	// 2. NOW start snapshot (while CDC is capturing changes in parallel)
	d.snapshot.state.Store(snapshotStateInProgress)
	d.metrics.snapshotState.Set(int64(snapshotStateInProgress))

	// Initialize snapshot scanner. Progress persistence is ack-gated: the
	// tracker below persists a segment's position only once every batch at or
	// below it has been acknowledged downstream.
	// The tracker and completion gate are scoped to this connection attempt
	// and captured by the scanner callbacks below: a previous attempt's
	// still-live scanner keeps its own pair, so it can neither interleave a
	// second scan cursor into this attempt's ordered tracker (which would
	// break TrackBatch's scan-order contract and could persist positions or
	// Complete=true past un-acked items) nor leave this attempt's gate
	// permanently un-drainable via batches orphaned in a replaced msgChan.
	segments := resolveSnapshotSegments(snapshotCheckpoint, d.conf.snapshot.segments, tableName, d.log)
	ackTracker := newSnapshotAckTracker(d.checkpointer, defaultSnapshotCheckpointBatchInterval, segments, d.log)
	ackGate := new(sync.WaitGroup)
	d.mu.RLock()
	keySchema := d.keySchema
	d.mu.RUnlock()
	d.snapshot.scanner = NewSnapshotScanner(SnapshotScannerConfig{
		Client:    d.dynamoClient,
		Table:     tableName,
		Segments:  segments,
		BatchSize: d.conf.snapshot.batchSize,
		Throttle:  d.conf.snapshot.throttle,
		Logger:    d.log,
	})

	// Set batch callback to send snapshot records to msgChan
	d.snapshot.scanner.SetBatchCallback(func(ctx context.Context, items []map[string]dynamodbtypes.AttributeValue, segment int, lastKey map[string]dynamodbtypes.AttributeValue) error {
		return d.handleSnapshotBatch(ctx, items, segment, tableName, keySchema, lastKey, ackTracker, ackGate)
	})

	// Set progress callback to update metrics
	d.snapshot.scanner.SetProgressCallback(func(_, _ int, _ int64) {
		d.metrics.snapshotSegmentsActive.Set(int64(d.snapshot.scanner.ActiveSegments()))
	})

	// Seal each segment behind its in-flight batches so Complete=true only
	// persists after they are all acknowledged. A failed completion WRITE is
	// non-fatal: aborting the scan over a retryable store error would cancel
	// every sibling segment and discard their un-persisted acked progress.
	// The marker is already registered in the tracker either way, and the
	// write is re-driven by FlushCompleted once the ack gate drains.
	d.snapshot.scanner.SetSegmentSealedCallback(func(ctx context.Context, segment int) error {
		if err := ackTracker.SealSegment(ctx, segment); err != nil {
			d.metrics.checkpointFailures.Incr(1)
			d.log.Warnf("Failed to persist completion for snapshot segment %d (will retry once all acks drain): %v", segment, err)
		}
		return nil
	})

	// Set segment completion callback to track scan duration
	d.snapshot.scanner.SetSegmentCompleteCallback(func(_ int, duration time.Duration, _ int64) {
		d.metrics.snapshotSegmentDuration.Timing(duration.Nanoseconds())
	})

	// Start snapshot in background
	scanCtx, scanCancel := d.shutSig.SoftStopCtx(context.Background())
	d.backgroundWorkers.Add(1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				d.log.Errorf("Snapshot scanner panicked: %v", r)
				d.snapshot.errOnce.Do(func() {
					d.snapshot.err = fmt.Errorf("snapshot scanner panicked: %v", r)
				})
				d.snapshot.state.Store(snapshotStateFailed)
				d.metrics.snapshotState.Set(int64(snapshotStateFailed))
			}
			d.backgroundWorkers.Done()
		}()
		defer scanCancel()
		d.log.Info("Starting snapshot scan")
		if err := d.snapshot.scanner.Scan(scanCtx, snapshotCheckpoint); err != nil {
			if !errors.Is(err, context.Canceled) {
				wrappedErr := fmt.Errorf("snapshot scan failed for table %s: %w", tableName, err)
				d.log.Errorf("%v", wrappedErr)
				d.snapshot.errOnce.Do(func() {
					d.snapshot.err = wrappedErr
				})
				d.snapshot.state.Store(snapshotStateFailed)
				d.metrics.snapshotState.Set(int64(snapshotStateFailed))
				return
			}
		}

		// The scan has read everything, but the snapshot is only complete once
		// every emitted batch has settled downstream: marking it complete any
		// earlier would let a crash skip un-acked items on restart. Blocks
		// until acks drain or soft-stop.
		if err := waitAckGate(scanCtx, ackGate); err == nil {
			// Every batch has settled; re-drive any completion write that
			// failed transiently at seal time (nothing else can retry it -
			// the seal is each segment's last settle event). Failure here is
			// non-fatal: the global complete marker below is the durable
			// fact once written, and a restart before it merely re-scans
			// from the last durable per-segment position (duplicates, never
			// loss).
			if flushErr := ackTracker.FlushCompleted(scanCtx); flushErr != nil {
				d.metrics.checkpointFailures.Incr(1)
				d.log.Warnf("Failed to re-drive snapshot completion writes for table %s: %v", tableName, flushErr)
			}
		} else {
			if errors.Is(err, context.Canceled) {
				// Graceful shutdown mid-snapshot: nothing is wrong, the
				// un-acked items simply resume from acknowledged progress on
				// the next run. Info rather than warn - a clean stop is normal
				// operation - but visible, since the snapshot will resume and
				// redeliver on the next run (matching oracledb/mssqlserver's
				// interrupted-handoff logging).
				d.log.Infof("Snapshot for table %s interrupted by shutdown; it will resume from acknowledged progress on the next run", tableName)
				return
			}
			wrappedErr := fmt.Errorf("snapshot completion gate for table %s: %w", tableName, err)
			d.log.Errorf("%v (the snapshot will resume from acknowledged progress on restart)", wrappedErr)
			d.snapshot.errOnce.Do(func() {
				d.snapshot.err = wrappedErr
			})
			d.snapshot.state.Store(snapshotStateFailed)
			d.metrics.snapshotState.Set(int64(snapshotStateFailed))
			return
		}

		// Snapshot complete
		d.snapshot.endTime = time.Now()
		d.snapshot.state.Store(snapshotStateComplete)
		d.metrics.snapshotState.Set(int64(snapshotStateComplete))

		// Mark as complete in checkpoint
		if err := d.checkpointer.MarkSnapshotComplete(scanCtx); err != nil {
			d.log.Errorf("Failed to mark snapshot complete: %v", err)
		}

		d.log.Infof("Snapshot scan completed: %d records in %v",
			d.snapshot.recordsRead.Load(), d.snapshot.endTime.Sub(d.snapshot.startTime))

		// If snapshot_only mode, close the input
		if d.conf.snapshot.mode == snapshotModeOnly {
			d.log.Info("Snapshot-only mode complete, triggering shutdown")
			d.shutSig.TriggerSoftStop()
		}
	}()

	// In snapshot_only mode, no shard coordinator runs so nothing calls
	// TriggerHasStopped(). Start a watcher goroutine that signals after all
	// background workers (the snapshot goroutine) finish so Close() doesn't
	// wait for the full shutdown timeout. This covers both completion and failure.
	if d.conf.snapshot.mode == snapshotModeOnly {
		go func() {
			d.backgroundWorkers.Wait()
			close(d.msgChan)
			d.shutSig.TriggerHasStopped()
		}()
	}

	return nil
}

// describeStreamPager is the minimum surface of *dynamodbstreams.Client
// needed by describeStreamAllShards. Defined so tests can supply a fake
// without depending on the concrete AWS SDK client.
type describeStreamPager interface {
	DescribeStream(ctx context.Context, in *dynamodbstreams.DescribeStreamInput, opts ...func(*dynamodbstreams.Options)) (*dynamodbstreams.DescribeStreamOutput, error)
}

// maxDescribeStreamPages caps describeStreamAllShards iterations as a
// defense against a misbehaving AWS API returning valid different
// continuation tokens indefinitely. 1000 pages = 100k shards, three orders
// of magnitude beyond any realistic DynamoDB Streams workload (real streams
// rotate ~24 shards per 4h shard lifecycle).
const maxDescribeStreamPages = 1000

// describeStreamAllShards calls DescribeStream repeatedly, chaining
// ExclusiveStartShardId = LastEvaluatedShardId from the previous response,
// and accumulates shards across all pages. DescribeStream returns at most
// 100 shards per call; on high-write streams the lifetime shard count
// exceeds the page size within hours, and a single un-paginated call hides
// the currently-open shards behind the LastEvaluatedShardId boundary.
func describeStreamAllShards(ctx context.Context, client describeStreamPager, streamArn *string) ([]types.Shard, error) {
	var (
		all     []types.Shard
		startID *string
	)
	for page := range maxDescribeStreamPages {
		// Bound each page like every other AWS call in a discovery cycle:
		// the SDK's default HTTP client has no overall response timeout, and
		// an unbounded hang here would otherwise consume the caller's whole
		// cycle budget before a single shard could be prepared.
		pageCtx, cancel := context.WithTimeout(ctx, defaultAPICallTimeout)
		out, err := client.DescribeStream(pageCtx, &dynamodbstreams.DescribeStreamInput{
			StreamArn:             streamArn,
			ExclusiveStartShardId: startID,
		})
		cancel()
		if err != nil {
			return nil, err
		}
		for _, s := range out.StreamDescription.Shards {
			if s.ShardId == nil {
				continue
			}
			all = append(all, s)
		}
		next := out.StreamDescription.LastEvaluatedShardId
		// AWS signals end-of-pagination via nil; also treat a non-nil
		// pointer to the empty string as terminal to defend against
		// interposing proxies that materialize the field.
		if next == nil || *next == "" {
			return all, nil
		}
		// Guard against a misbehaving service that returns the same
		// cursor we just sent — would otherwise spin forever.
		if startID != nil && *next == *startID {
			return nil, fmt.Errorf("DescribeStream returned same LastEvaluatedShardId %q on page %d; aborting", *next, page)
		}
		startID = next
	}
	return nil, fmt.Errorf("describeStreamAllShards: exceeded %d pages without nil LastEvaluatedShardId; aborting", maxDescribeStreamPages)
}

// isCDCCheckpointStale checks if any CDC checkpoint points to expired stream data.
// Returns true if any checkpoint is stale (stream data no longer available).
// This happens when the connector was down >24 hours (DynamoDB Streams retention limit).
func (d *dynamoDBCDCInput) isCDCCheckpointStale(ctx context.Context) (bool, error) {
	return d.isCDCCheckpointStaleFor(ctx, d.checkpointer, d.streamArn)
}

// isCDCCheckpointStaleFor is isCDCCheckpointStale for any table's checkpointer
// and stream.
func (d *dynamoDBCDCInput) isCDCCheckpointStaleFor(ctx context.Context, cp *Checkpointer, streamArn *string) (bool, error) {
	// Get current shards from the stream (paginated; see describeStreamAllShards).
	shards, err := describeStreamAllShards(ctx, d.streamsClient, streamArn)
	if err != nil {
		return false, fmt.Errorf("describing stream: %w", err)
	}

	if len(shards) == 0 {
		// No shards = no data = checkpoint doesn't matter
		return false, nil
	}

	for _, shard := range shards {
		shardID := *shard.ShardId

		// Resolve how this shard would resume, using the same global-table-aware
		// logic as the real readers. After a regional failover the checkpoint
		// row holds another region's sequence number, which ResolveResume
		// classifies as a time-based failover replay (resumeFailover) rather
		// than an exact resume — so we must NOT probe it with that foreign
		// sequence number against this region's stream. Doing so previously
		// errored and was misread as a stale checkpoint, forcing a needless full
		// re-snapshot on the first restart after failover.
		decision, err := cp.ResolveResume(ctx, shardID)
		if err != nil {
			return false, fmt.Errorf("resolving resume for shard %s: %w", shardID, err)
		}

		// Only an exact (same-region) resume can be stale: its sequence number
		// belongs to this stream, so a failed iterator means the data has been
		// trimmed (connector down beyond the retention window). Failover and
		// default resumes read from the trim horizon, which is always valid.
		if !cdcCheckpointProbeNeeded(decision.Mode) {
			continue
		}

		// Try to get a shard iterator using the checkpointed sequence number.
		// Only TrimmedDataAccessException means the sequence is older than the
		// trim horizon and data has expired. Any other failure (throttling, a
		// network error) says nothing about staleness and is returned, so a
		// transient probe error never restarts a snapshot from scratch.
		_, err = d.streamsClient.GetShardIterator(ctx, &dynamodbstreams.GetShardIteratorInput{
			StreamArn:         streamArn,
			ShardId:           shard.ShardId,
			ShardIteratorType: types.ShardIteratorTypeAfterSequenceNumber,
			SequenceNumber:    &decision.SequenceNumber,
		})
		if isTrimmedDataAccessError(err) {
			d.log.Warnf("Shard %s checkpoint is stale: %v", shardID, err)
			d.log.Warn("CDC checkpoint is stale - data may have been lost during downtime")
			return true, nil
		}
		if err != nil {
			return false, fmt.Errorf("probing checkpoint of shard %s: %w", shardID, err)
		}
	}

	return false, nil
}

// cdcCheckpointProbeNeeded reports whether a shard's resume decision warrants
// probing the stream to detect a stale (trimmed) checkpoint. Only an exact,
// same-region resume carries a sequence number valid against this stream;
// failover and default resumes read from the trim horizon and are never stale.
func cdcCheckpointProbeNeeded(mode resumeMode) bool {
	return mode == resumeExact
}

// preparedShard is a discovered shard resolved to a start position with its
// iterator acquired, ready to be committed as a shard reader.
type preparedShard struct {
	shardID  string
	iterator *string
	cutoff   time.Time
	// completed is set when the checkpoint store already marks the shard as
	// read to the end (resumeCompleted): no iterator is acquired and the
	// caller records the shard as completed instead of registering a reader.
	completed bool
	// trimmed reports that the checkpoint was beyond the stream's retention
	// and the iterator fell back to TRIM_HORIZON.
	trimmed bool
}

// prepareShardReader resolves where a shard should start (global-table
// aware) and acquires its iterator. Each AWS call carries its own timeout so
// one hung call cannot stall an entire discovery cycle. tableSuffix is
// appended to log lines on the multi-table path (e.g. " (table foo)").
func (d *dynamoDBCDCInput) prepareShardReader(ctx context.Context, cp *Checkpointer, streamArn *string, shardID, tableSuffix string, honorStartFrom bool) (preparedShard, error) {
	resolveCtx, cancel := context.WithTimeout(ctx, defaultAPICallTimeout)
	decision, err := cp.ResolveResume(resolveCtx, shardID)
	cancel()
	if err != nil {
		return preparedShard{}, fmt.Errorf("resolving resume for shard %s: %w", shardID, err)
	}

	var (
		iteratorType   types.ShardIteratorType
		sequenceNumber *string
		cutoff         time.Time
		trimmed        bool
	)
	switch decision.Mode {
	case resumeCompleted:
		d.log.Debugf("Shard %s%s was read to the end by an earlier run, skipping", shardID, tableSuffix)
		return preparedShard{shardID: shardID, completed: true}, nil
	case resumeExact:
		iteratorType = types.ShardIteratorTypeAfterSequenceNumber
		seq := decision.SequenceNumber
		sequenceNumber = &seq
		d.log.Infof("Resuming shard %s%s from checkpoint: %s", shardID, tableSuffix, seq)
	case resumeFailover:
		iteratorType = types.ShardIteratorTypeTrimHorizon
		cutoff = decision.Cutoff
		d.log.Infof("Failover resume for shard %s%s from trim horizon, skipping records at/before %s", shardID, tableSuffix, cutoff.Format(time.RFC3339))
	default:
		iteratorType = initialIteratorType(d.conf.startFrom, honorStartFrom)
		d.log.Infof("Starting shard %s%s from %s", shardID, tableSuffix, iteratorType)
	}

	iter, err := d.acquireShardIterator(ctx, streamArn, shardID, iteratorType, sequenceNumber)
	if err != nil && iteratorType == types.ShardIteratorTypeAfterSequenceNumber && isTrimmedDataAccessError(err) {
		// The checkpoint points at records the stream has already trimmed
		// (the pipeline was down beyond the 24h retention window). Retrying
		// the same position fails forever, which would leave the shard, and
		// every child shard held back behind it, unread until it ages out of
		// the listing. Everything still retained is newer than the
		// checkpoint, so read it from TRIM_HORIZON, as a running reader does
		// when GetRecords hits trimmed data.
		d.log.Warnf("Checkpoint for shard %s%s points at trimmed stream data, records between it and the trim horizon were lost; resuming from TRIM_HORIZON", shardID, tableSuffix)
		trimmed = true
		iter, err = d.acquireShardIterator(ctx, streamArn, shardID, types.ShardIteratorTypeTrimHorizon, nil)
	}
	if err != nil {
		return preparedShard{}, fmt.Errorf("getting iterator for shard %s: %w", shardID, err)
	}

	return preparedShard{shardID: shardID, iterator: iter.ShardIterator, cutoff: cutoff, trimmed: trimmed}, nil
}

// acquireShardIterator calls GetShardIterator under its own timeout.
func (d *dynamoDBCDCInput) acquireShardIterator(ctx context.Context, streamArn *string, shardID string, iteratorType types.ShardIteratorType, sequenceNumber *string) (*dynamodbstreams.GetShardIteratorOutput, error) {
	iterCtx, cancel := context.WithTimeout(ctx, defaultAPICallTimeout)
	defer cancel()
	return d.streamsClient.GetShardIterator(iterCtx, &dynamodbstreams.GetShardIteratorInput{
		StreamArn:         streamArn,
		ShardId:           &shardID,
		ShardIteratorType: iteratorType,
		SequenceNumber:    sequenceNumber,
	})
}

// shardStatus is what shard discovery knows about a shard: known means it has
// a registered reader or was already read to the end; completed means the
// latter.
type shardStatus struct {
	known     bool
	completed bool
}

// parentReleaseAfterFailures is how many consecutive refresh cycles a listed
// parent shard may fail to prepare before its children are read anyway.
const parentReleaseAfterFailures = 5

// childWaitWarnAfterCycles is how many consecutive refresh cycles a child
// shard may be held back behind its parent before a warning is logged (and
// logged again every as many cycles while it keeps waiting). A parent that
// prepares but whose reader keeps failing is never released, so without the
// warning its children could go unread for up to 24h with no signal.
const childWaitWarnAfterCycles = 20

// parentPrepareFailures remembers, across refresh cycles, the listed shards
// that discovery failed to prepare. A child is normally held back until its
// parent is read to the end, but a parent that can never be prepared would
// then stall its whole lineage until it ages out of the listing (up to 24h).
// A parent whose GetShardIterator reports ResourceNotFoundException is gone
// and releases its children right away; a parent failing for any other
// reason releases them after parentReleaseAfterFailures consecutive cycles.
// Neither persists a completion marker: the parent is still retried and read
// if it becomes readable. It also counts how long each child has been held
// back, so a child stuck behind a parent that prepares but never finishes is
// reported (see childWaitWarnAfterCycles). The zero value is ready to use.
type parentPrepareFailures struct {
	mu       sync.Mutex
	failures map[string]int      // consecutive failed prepares per shard
	gone     map[string]struct{} // shards GetShardIterator reported not found
	released map[string]struct{} // shards whose children were released (logged once)
	waits    map[string]int      // consecutive cycles a child shard was held back
}

// recordFailure counts a failed prepare of shardID.
func (p *parentPrepareFailures) recordFailure(shardID string, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if isStreamsResourceNotFoundError(err) {
		if p.gone == nil {
			p.gone = map[string]struct{}{}
		}
		p.gone[shardID] = struct{}{}
	}
	if p.failures == nil {
		p.failures = map[string]int{}
	}
	p.failures[shardID]++
	delete(p.waits, shardID)
}

// recordSuccess clears shardID's failure history once it prepares.
func (p *parentPrepareFailures) recordSuccess(shardID string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.failures, shardID)
	delete(p.gone, shardID)
	delete(p.released, shardID)
	delete(p.waits, shardID)
}

// recordWait counts another refresh cycle in which childID was held back
// behind its parent and returns the number of consecutive such cycles.
func (p *parentPrepareFailures) recordWait(childID string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.waits == nil {
		p.waits = map[string]int{}
	}
	p.waits[childID]++
	return p.waits[childID]
}

// release reports whether the children of parentID may be read although
// parentID is listed and not read to the end. firstRelease is true the first
// time a parent is released for repeated failures, so the caller warns once.
func (p *parentPrepareFailures) release(parentID string) (release, firstRelease bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if _, gone := p.gone[parentID]; gone {
		return true, false
	}
	if p.failures[parentID] < parentReleaseAfterFailures {
		return false, false
	}
	if _, logged := p.released[parentID]; logged {
		return true, false
	}
	if p.released == nil {
		p.released = map[string]struct{}{}
	}
	p.released[parentID] = struct{}{}
	return true, true
}

// prune forgets shards that are no longer listed.
func (p *parentPrepareFailures) prune(listed map[string]struct{}) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for shardID := range p.failures {
		if _, ok := listed[shardID]; !ok {
			delete(p.failures, shardID)
			delete(p.gone, shardID)
			delete(p.released, shardID)
		}
	}
	for shardID := range p.waits {
		if _, ok := listed[shardID]; !ok {
			delete(p.waits, shardID)
		}
	}
}

// prepareNewShards resolves and acquires iterators for every discovered shard
// not already known (per status). A shard that fails to prepare is skipped,
// counted, and retried on a later cycle rather than aborting the batch, and
// the loop stops early once ctx's budget is exhausted so the shards prepared
// so far can still be committed by the caller: an all-or-nothing cycle can
// never converge on a large shard backlog, because a single error each pass
// discards every prepared shard and the next pass starts over from zero
// (INC-2974). Truncation and per-shard failures are logged here, not returned
// - the caller commits whatever came back.
//
// A child shard is held back while its parent is still listed and not read
// to the end: reading both concurrently would deliver an item's newer
// updates (child) before its older ones (parent backlog). An unlisted parent
// has aged out of the stream and counts as done. Shards the checkpoint store
// marks completed come back with completed set, which also releases their
// children within the same cycle. A parent whose checkpoint has been trimmed
// is resumed from TRIM_HORIZON by prepareShardReader rather than failing every
// cycle, so it cannot hold its descendants back indefinitely; a parent that
// fails to prepare for another reason is handled by parents (see
// parentPrepareFailures).
//
// The ordering does not apply while start_from: latest is still honored (the
// first discovery of a fresh pipeline): every shard then starts at LATEST, so
// a parent has no backlog for its child to overtake, and deferring the child
// would start it at TRIM_HORIZON on a later cycle once honorStartFrom is
// cleared, replaying records the user asked to skip.
func (d *dynamoDBCDCInput) prepareNewShards(ctx context.Context, cp *Checkpointer, streamArn *string, shards []types.Shard, status func(string) shardStatus, parents *parentPrepareFailures, tableSuffix string, honorStartFrom bool) []preparedShard {
	var (
		prepared     []preparedShard
		failedShards int
		firstErr     error
	)

	listed := make(map[string]struct{}, len(shards))
	for _, shard := range shards {
		listed[*shard.ShardId] = struct{}{}
	}
	parents.prune(listed)
	completedNow := map[string]struct{}{}
	orderLineage := initialIteratorType(d.conf.startFrom, honorStartFrom) != types.ShardIteratorTypeLatest
	parentDone := func(shard types.Shard) bool {
		parentID := aws.ToString(shard.ParentShardId)
		if parentID == "" || !orderLineage {
			return true
		}
		if _, isListed := listed[parentID]; !isListed {
			return true
		}
		if _, done := completedNow[parentID]; done {
			return true
		}
		if status(parentID).completed {
			return true
		}
		release, firstRelease := parents.release(parentID)
		if firstRelease {
			d.log.Warnf("Parent shard %s%s failed to prepare on %d consecutive refresh cycles; reading its child shards without waiting for it, so their changes may be delivered before older changes still in the parent", parentID, tableSuffix, parentReleaseAfterFailures)
		}
		return release
	}

	var pending []types.Shard
	for _, shard := range shards {
		if !status(*shard.ShardId).known {
			pending = append(pending, shard)
		}
	}

	// Each pass prepares every pending shard whose parent is done; a parent
	// resolved as completed in one pass releases its children in the next.
	for progress := true; progress && len(pending) > 0; {
		progress = false
		var deferred []types.Shard
		for _, shard := range pending {
			if ctx.Err() != nil {
				d.log.Infof("Shard discovery budget expired after preparing %d shards%s; the remaining shards will be discovered on the next refresh cycle", len(prepared), tableSuffix)
				return d.logPrepareFailures(prepared, failedShards, len(shards), tableSuffix, firstErr)
			}
			if !parentDone(shard) {
				deferred = append(deferred, shard)
				continue
			}
			progress = true

			shardID := *shard.ShardId
			p, err := d.prepareShardReader(ctx, cp, streamArn, shardID, tableSuffix, honorStartFrom)
			if err != nil {
				parents.recordFailure(shardID, err)
				failedShards++
				if firstErr == nil {
					firstErr = err
				}
				d.log.Debugf("Failed to prepare shard %s%s, will retry on the next refresh cycle: %v", shardID, tableSuffix, err)
				continue
			}
			parents.recordSuccess(shardID)
			if p.completed {
				completedNow[shardID] = struct{}{}
			}
			prepared = append(prepared, p)
		}
		pending = deferred
	}
	if len(pending) > 0 {
		d.log.Debugf("Holding back %d child shards%s until their parent shards are read to the end", len(pending), tableSuffix)
		for _, shard := range pending {
			if cycles := parents.recordWait(*shard.ShardId); cycles%childWaitWarnAfterCycles == 0 {
				d.log.Warnf("Child shard %s%s has waited %d refresh cycles for parent shard %s to be read to the end; its changes are not delivered until the parent finishes or ages out of the stream (up to 24h), check the logs for errors reading the parent", *shard.ShardId, tableSuffix, cycles, aws.ToString(shard.ParentShardId))
			}
		}
	}

	return d.logPrepareFailures(prepared, failedShards, len(shards), tableSuffix, firstErr)
}

func (d *dynamoDBCDCInput) logPrepareFailures(prepared []preparedShard, failedShards, discovered int, tableSuffix string, firstErr error) []preparedShard {
	if failedShards > 0 {
		d.log.Warnf("Failed to prepare %d of %d discovered shards this refresh cycle%s; they will be retried on the next cycle (first error: %v)",
			failedShards, discovered, tableSuffix, firstErr)
	}
	return prepared
}

func (d *dynamoDBCDCInput) refreshShards(ctx context.Context) error {
	shards, err := describeStreamAllShards(ctx, d.streamsClient, d.streamArn)
	if err != nil {
		return err
	}

	d.mu.Lock()
	pruned := pruneCompletedShards(d.completedShards, shards)
	d.mu.Unlock()
	forgetShards(d.recordBatcher, pruned)

	newShards := d.prepareNewShards(ctx, d.checkpointer, d.streamArn, shards, func(shardID string) shardStatus {
		d.mu.RLock()
		defer d.mu.RUnlock()
		return lookupShard(d.shardReaders, d.completedShards, shardID)
	}, &d.parentFailures, "", d.honorStartFrom.Load())

	// Add all new shard readers in a single critical section
	if len(newShards) > 0 {
		d.mu.Lock()
		for _, s := range newShards {
			// Double-check shard wasn't added by another goroutine
			if lookupShard(d.shardReaders, d.completedShards, s.shardID).known {
				continue
			}
			if s.completed {
				markShardCompleted(d.shardReaders, &d.completedShards, s.shardID)
				continue
			}
			d.shardReaders[s.shardID] = &dynamoDBShardReader{
				shardID:        s.shardID,
				iterator:       s.iterator,
				failoverCutoff: s.cutoff,
			}
		}
		totalShards := len(d.shardReaders)
		d.mu.Unlock()

		d.log.Infof("Tracking %d shards", totalShards)
		d.metrics.shardsTracked.Set(int64(totalShards))

		// The first discovery to commit shards has positioned the fresh
		// pipeline; anything discovered from here on (including retries of
		// shards that failed to prepare above) starts at TRIM_HORIZON -
		// at-least-once delivery takes precedence over start_from: latest. A
		// cycle that committed nothing keeps the flag so start_from still
		// applies once discovery first succeeds.
		d.honorStartFrom.Store(false)
	}

	if inc := d.incremental; inc != nil {
		d.mu.RLock()
		for id := range d.shardReaders {
			inc.Register(id)
		}
		// A shard the checkpoint store already marks completed gets no
		// reader but is still listed: count it as exhausted, or the tracker
		// would never settle.
		for id := range d.completedShards {
			inc.Exhausted(id)
		}
		d.mu.RUnlock()
		described := make([]string, 0, len(shards))
		for _, s := range shards {
			described = append(described, aws.ToString(s.ShardId))
		}
		inc.RefreshDone(described)
	}

	return nil
}

// lookupShard reports what shard discovery knows about shardID: whether it
// has a registered reader or was already read to the end of the closed shard
// (known), and whether it is the latter (completed). The caller holds the
// lock guarding both maps.
func lookupShard(readers map[string]*dynamoDBShardReader, completed map[string]struct{}, shardID string) shardStatus {
	if _, exists := completed[shardID]; exists {
		return shardStatus{known: true, completed: true}
	}
	_, exists := readers[shardID]
	return shardStatus{known: exists}
}

// pruneCompletedShards forgets completed shards that DescribeStream no longer
// lists (aged out of the stream's retention window), bounding the set to the
// closed shards still in retention, and returns the forgotten shard IDs. The
// caller holds the lock guarding the set.
func pruneCompletedShards(completed map[string]struct{}, listed []types.Shard) []string {
	if len(completed) == 0 {
		return nil
	}
	stillListed := make(map[string]struct{}, len(listed))
	for _, shard := range listed {
		stillListed[aws.ToString(shard.ShardId)] = struct{}{}
	}
	var pruned []string
	for shardID := range completed {
		if _, exists := stillListed[shardID]; !exists {
			delete(completed, shardID)
			pruned = append(pruned, shardID)
		}
	}
	return pruned
}

// forgetShards drops the batcher's tracker state for completed shards that
// aged out of the stream. Normally that state is already gone once the
// shard's last batch settled and the persister wrote its final position
// (RecordBatcher.CloseShard); this catches entries whose final write kept
// failing. The shard can no longer be read, so its unpersisted frontier is
// worthless and is dropped too.
func forgetShards(batcher *RecordBatcher, shardIDs []string) {
	for _, shardID := range shardIDs {
		batcher.forgetShard(shardID, false)
	}
}

// markShardCompleted flags a reader that has read its closed shard to the end
// as exhausted (so the cleanup ticker prunes it) and records the shard in
// completed (allocated on first use) so later discovery cycles do not
// re-register it. The caller holds the lock guarding both.
func markShardCompleted(readers map[string]*dynamoDBShardReader, completed *map[string]struct{}, shardID string) {
	if reader, exists := readers[shardID]; exists {
		reader.exhausted = true
	}
	if *completed == nil {
		*completed = make(map[string]struct{})
	}
	(*completed)[shardID] = struct{}{}
}

// shardRefreshInterval is how often coordinators re-list the stream's shards.
func (d *dynamoDBCDCInput) shardRefreshInterval() time.Duration {
	if d.refreshInterval > 0 {
		return d.refreshInterval
	}
	return shardRefreshInterval
}

// shardCleanupInterval is how often coordinators prune exhausted readers.
func (d *dynamoDBCDCInput) shardCleanupInterval() time.Duration {
	if d.cleanupInterval > 0 {
		return d.cleanupInterval
	}
	return shardCleanupInterval
}

// shardReaderState is a coordinator's point-in-time view of one registered
// reader, copied under the lock guarding the readers map: exhausted is
// written by the reader goroutine, so the coordinator must not read it from
// the shared struct unlocked.
type shardReaderState struct {
	reader    *dynamoDBShardReader
	exhausted bool
}

// snapshotShardReaders copies the registered readers' state. The caller
// holds the lock guarding readers.
func snapshotShardReaders(readers map[string]*dynamoDBShardReader) map[string]shardReaderState {
	out := make(map[string]shardReaderState, len(readers))
	for shardID, reader := range readers {
		out[shardID] = shardReaderState{reader: reader, exhausted: reader.exhausted}
	}
	return out
}

// syncShardReaders reconciles a coordinator's running reader goroutines with
// the registered readers: it starts one (via start) for every non-exhausted
// reader without a goroutine, and stops goroutines whose reader was removed.
// startedFor records which reader each goroutine was started for, so a reader
// that gave up (removing itself) and was then re-registered by discovery gets
// a fresh goroutine instead of being mistaken for the old one.
func syncShardReaders(
	ctx context.Context,
	readers map[string]shardReaderState,
	activeShards map[string]context.CancelFunc,
	startedFor map[string]*dynamoDBShardReader,
	start func(shardCtx context.Context, shardID string),
) {
	for shardID, cancelFn := range activeShards {
		if state, exists := readers[shardID]; !exists || startedFor[shardID] != state.reader {
			cancelFn()
			delete(activeShards, shardID)
		}
	}
	for shardID := range startedFor {
		if _, running := activeShards[shardID]; !running {
			delete(startedFor, shardID)
		}
	}
	for shardID, state := range readers {
		if _, running := activeShards[shardID]; running || state.exhausted {
			continue
		}
		shardCtx, shardCancel := context.WithCancel(ctx)
		activeShards[shardID] = shardCancel
		startedFor[shardID] = state.reader
		start(shardCtx, shardID)
	}
}

// countActiveShards counts running readers that have not finished.
func countActiveShards(readers map[string]shardReaderState, activeShards map[string]context.CancelFunc) int64 {
	var n int64
	for shardID := range activeShards {
		if state, exists := readers[shardID]; exists && !state.exhausted {
			n++
		}
	}
	return n
}

// startShardCoordinator spawns goroutines for each shard and manages shard refresh.
func (d *dynamoDBCDCInput) startShardCoordinator(ctx context.Context) {
	var shardWg sync.WaitGroup
	activeShards := make(map[string]context.CancelFunc)
	defer func() {
		// Cancel the incremental backfill first: once the readers stop its
		// held page can never release, so waiting on it would hang shutdown.
		if d.backfillCancel != nil {
			d.backfillCancel()
		}
		// Cancel all active shard readers, wait for them to finish, then close channel
		for _, cancelFn := range activeShards {
			cancelFn()
		}
		shardWg.Wait()
		d.msgSenders.Wait()
		close(d.msgChan)
		d.shutSig.TriggerHasStopped()
	}()

	refreshTicker := time.NewTicker(d.shardRefreshInterval())
	defer refreshTicker.Stop()

	cleanupTicker := time.NewTicker(d.shardCleanupInterval())
	defer cleanupTicker.Stop()

	startedFor := map[string]*dynamoDBShardReader{}
	for {
		// Get current shard readers
		d.mu.RLock()
		currentReaders := snapshotShardReaders(d.shardReaders)
		d.mu.RUnlock()

		// Start new shard readers for any new shards
		syncShardReaders(ctx, currentReaders, activeShards, startedFor, func(shardCtx context.Context, shardID string) {
			shardWg.Go(func() {
				d.startShardReader(shardCtx, shardID)
			})
		})

		// Update active shards metric (acquire lock once instead of per-shard)
		d.metrics.shardsActive.Set(countActiveShards(currentReaders, activeShards))

		select {
		case <-ctx.Done():
			return
		case <-d.shardRefreshCh:
			// Immediate refresh triggered by a shard reader (e.g. TrimmedDataAccessException)
			refreshCtx, refreshCancel := context.WithTimeout(ctx, shardRefreshCycleBudget)
			if err := d.refreshShards(refreshCtx); err != nil && !errors.Is(err, context.Canceled) {
				d.log.Warnf("Failed to refresh shards: %v", err)
			}
			refreshCancel()
		case <-refreshTicker.C:
			// Refresh shards periodically to discover new shards
			refreshCtx, refreshCancel := context.WithTimeout(ctx, shardRefreshCycleBudget)
			if err := d.refreshShards(refreshCtx); err != nil && !errors.Is(err, context.Canceled) {
				d.log.Warnf("Failed to refresh shards: %v", err)
			}
			refreshCancel()
		case <-cleanupTicker.C:
			// Clean up exhausted shards to prevent unbounded map growth
			d.cleanupExhaustedShards(activeShards)
		}
	}
}

// periodicTableDiscovery periodically rediscovers tables and initializes new ones
func (d *dynamoDBCDCInput) periodicTableDiscovery(ctx context.Context) {
	ticker := time.NewTicker(d.conf.tableDiscoveryInterval)
	defer ticker.Stop()

	d.log.Infof("Starting periodic table discovery every %v", d.conf.tableDiscoveryInterval)

	for {
		select {
		case <-ctx.Done():
			d.log.Info("Stopping periodic table discovery")
			return
		case <-ticker.C:
			tables, err := d.discoverTables(ctx)
			if err != nil {
				d.log.Errorf("Failed to discover tables: %v", err)
				continue
			}

			// Initialize any new tables
			for _, tableName := range tables {
				isNew, err := d.initializeTableStream(ctx, tableName)
				if err != nil {
					d.log.Errorf("Failed to initialize new table stream for %s: %v", tableName, err)
					continue
				}

				// Only start a coordinator for newly discovered tables
				if !isNew {
					continue
				}

				d.mu.RLock()
				ts, exists := d.tableStreams[tableName]
				d.mu.RUnlock()

				if exists && ts != nil {
					d.startDiscoveredTable(ctx, tableName, ts)
				}
			}
		}
	}
}

// startDiscoveredTable starts streaming a table found by periodic discovery.
// In incremental mode its backfill is prepared before its coordinator
// starts, as at connect, and the table is queued only if it needs one.
func (d *dynamoDBCDCInput) startDiscoveredTable(ctx context.Context, tableName string, ts *tableStream) {
	needBackfill := d.backfills != nil && d.prepareOrRetryTableBackfill(ctx, ctx, tableName, ts)
	d.startTableCoordinator(tableName, ts)
	if needBackfill {
		d.backfills.Push(tableName)
	}
}

// newShardInitBackoff returns the backoff between retries of a table
// coordinator's first shard refresh, capped at the shard refresh interval.
func (d *dynamoDBCDCInput) newShardInitBackoff() backoff.BackOff {
	maxWait := d.shardRefreshInterval()
	eb := backoff.NewExponentialBackOff()
	eb.InitialInterval = min(time.Second, maxWait)
	eb.MaxInterval = maxWait
	eb.MaxElapsedTime = 0 // Never give up
	return eb
}

// initTableShards runs a table coordinator's first shard refresh, retrying
// with boff until it succeeds or ctx ends: giving up would leave the table
// unread until restart (and, in incremental mode, its backfill holding every
// page). It reports false only when ctx ended.
func (d *dynamoDBCDCInput) initTableShards(ctx context.Context, tableName string, ts *tableStream, boff backoff.BackOff) bool {
	for {
		err := d.refreshTableShards(ctx, tableName, ts)
		if err == nil {
			return true
		}
		if ctx.Err() != nil {
			return false
		}
		wait := boff.NextBackOff()
		if wait == backoff.Stop {
			wait = d.shardRefreshInterval()
		}
		d.log.Errorf("Failed to initialize shards for table %s, retrying in %s: %v", tableName, wait, err)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}

// startTableStreamCoordinator manages shard readers for a specific table stream
func (d *dynamoDBCDCInput) startTableStreamCoordinator(ctx context.Context, tableName string, ts *tableStream) {
	d.log.Infof("Starting coordinator for table stream: %s", tableName)
	defer d.log.Infof("Stopped coordinator for table stream: %s", tableName)

	// Initialize shards for this table (skip if already done by connectMultipleTables).
	ts.mu.RLock()
	hasShards := len(ts.shardReaders) > 0
	ts.mu.RUnlock()

	if !hasShards && !d.initTableShards(ctx, tableName, ts, d.newShardInitBackoff()) {
		return
	}

	// Track running shard readers for this table
	var readerWg sync.WaitGroup
	activeShards := make(map[string]context.CancelFunc)
	defer func() {
		// Cancel all active shard readers on shutdown and wait for them to
		// exit. The multi-table watcher closes d.msgChan once all coordinators
		// have returned, so returning while a reader is still blocked on a
		// msgChan send would panic with a send on a closed channel.
		for _, cancelFn := range activeShards {
			cancelFn()
		}
		readerWg.Wait()
	}()

	refreshTicker := time.NewTicker(d.shardRefreshInterval())
	defer refreshTicker.Stop()

	cleanupTicker := time.NewTicker(d.shardCleanupInterval())
	defer cleanupTicker.Stop()

	startedFor := map[string]*dynamoDBShardReader{}
	defer func() {
		// A stopped table no longer contributes to the shards_active gauge.
		ts.activeShards.Store(0)
		d.updateActiveShardsMetric()
	}()
	for {
		// Start new shard readers for any new shards
		ts.mu.RLock()
		currentReaders := snapshotShardReaders(ts.shardReaders)
		ts.mu.RUnlock()
		syncShardReaders(ctx, currentReaders, activeShards, startedFor, func(shardCtx context.Context, shardID string) {
			readerWg.Go(func() {
				d.startTableShardReader(shardCtx, tableName, ts, shardID)
			})
		})

		// Update active shards metric: each table publishes its own count and
		// the gauge reports the sum across tables, so one table's coordinator
		// cannot overwrite another's.
		ts.activeShards.Store(countActiveShards(currentReaders, activeShards))
		d.updateActiveShardsMetric()

		select {
		case <-ctx.Done():
			return
		case <-ts.shardRefreshCh:
			// Immediate refresh triggered by a shard reader (e.g. TrimmedDataAccessException)
			refreshCtx, refreshCancel := context.WithTimeout(ctx, shardRefreshCycleBudget)
			if err := d.refreshTableShards(refreshCtx, tableName, ts); err != nil && !errors.Is(err, context.Canceled) {
				d.log.Warnf("Failed to refresh shards for table %s: %v", tableName, err)
			}
			refreshCancel()
		case <-refreshTicker.C:
			// Refresh shards periodically to discover new shards
			refreshCtx, refreshCancel := context.WithTimeout(ctx, shardRefreshCycleBudget)
			if err := d.refreshTableShards(refreshCtx, tableName, ts); err != nil && !errors.Is(err, context.Canceled) {
				d.log.Warnf("Failed to refresh shards for table %s: %v", tableName, err)
			}
			refreshCancel()
		case <-cleanupTicker.C:
			// Clean up exhausted shards
			d.cleanupTableExhaustedShards(tableName, ts, activeShards)
		}
	}
}

// refreshTableShards refreshes shard information for a specific table
func (d *dynamoDBCDCInput) refreshTableShards(ctx context.Context, tableName string, ts *tableStream) error {
	shards, err := describeStreamAllShards(ctx, d.streamsClient, &ts.streamArn)
	if err != nil {
		return err
	}

	ts.mu.Lock()
	pruned := pruneCompletedShards(ts.completedShards, shards)
	ts.mu.Unlock()
	forgetShards(ts.recordBatcher, pruned)

	newShards := d.prepareNewShards(ctx, ts.checkpointer, &ts.streamArn, shards, func(shardID string) shardStatus {
		ts.mu.RLock()
		defer ts.mu.RUnlock()
		return lookupShard(ts.shardReaders, ts.completedShards, shardID)
	}, &ts.parentFailures, " (table "+tableName+")", ts.honorStartFrom.Load())

	// Add all new shard readers
	if len(newShards) > 0 {
		// A reader that falls back to TRIM_HORIZON checkpoints past the
		// trimmed gap, after which a pending prepare's probe no longer sees
		// the stale checkpoint: record it first so the prepare still resets.
		for _, s := range newShards {
			if s.trimmed {
				d.backfillRetries.markTrimmed(tableName)
			}
		}
		ts.mu.Lock()
		for _, s := range newShards {
			if lookupShard(ts.shardReaders, ts.completedShards, s.shardID).known {
				continue
			}
			if s.completed {
				markShardCompleted(ts.shardReaders, &ts.completedShards, s.shardID)
				continue
			}
			ts.shardReaders[s.shardID] = &dynamoDBShardReader{
				shardID:        s.shardID,
				iterator:       s.iterator,
				failoverCutoff: s.cutoff,
			}
		}
		shardCount := len(ts.shardReaders)
		ts.mu.Unlock()

		d.log.Infof("Table %s: tracking %d shards", tableName, shardCount)
		d.updateTotalShardsMetric()

		// The first discovery to commit shards has positioned the fresh
		// pipeline; anything discovered from here on (including retries of
		// shards that failed to prepare above) starts at TRIM_HORIZON -
		// at-least-once delivery takes precedence over start_from: latest. A
		// cycle that committed nothing keeps the flag so start_from still
		// applies once discovery first succeeds.
		ts.honorStartFrom.Store(false)
	}

	if inc := ts.incremental; inc != nil {
		ts.mu.RLock()
		for id := range ts.shardReaders {
			inc.Register(id)
		}
		// A shard the checkpoint store already marks completed gets no
		// reader but is still listed: count it as exhausted, or the tracker
		// would never settle.
		for id := range ts.completedShards {
			inc.Exhausted(id)
		}
		ts.mu.RUnlock()
		described := make([]string, 0, len(shards))
		for _, s := range shards {
			described = append(described, aws.ToString(s.ShardId))
		}
		inc.RefreshDone(described)
	}

	return nil
}

func (ts *tableStream) getShardIterator(shardID string) (iterator *string, closed bool) {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	return readerIterator(ts.shardReaders, shardID)
}

func (d *dynamoDBCDCInput) getShardIterator(shardID string) (iterator *string, closed bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return readerIterator(d.shardReaders, shardID)
}

// readerIterator returns the iterator of shardID's reader, nil when the reader
// is gone or exhausted. closed reports a registered, non-exhausted reader
// holding a nil iterator: GetShardIterator returns no iterator for a closed
// shard with nothing left to read, so the shard is at its end and must be
// completed rather than abandoned. The caller holds the lock guarding readers.
func readerIterator(readers map[string]*dynamoDBShardReader, shardID string) (iterator *string, closed bool) {
	reader, exists := readers[shardID]
	if !exists || reader.exhausted {
		return nil, false
	}
	return reader.iterator, reader.iterator == nil
}

// lastRecordSequenceNumber returns the sequence number of the final record in a
// GetRecords response, or "" if the slice is empty or the field is unset.
// Records are returned in stream order, so this is the furthest position the
// shard iterator has advanced past and the point to resume from after an
// iterator refresh.
func lastRecordSequenceNumber(records []types.Record) string {
	if len(records) == 0 {
		return ""
	}
	last := records[len(records)-1]
	if last.Dynamodb != nil && last.Dynamodb.SequenceNumber != nil {
		return *last.Dynamodb.SequenceNumber
	}
	return ""
}

// initialIteratorType decides where a shard with no checkpoint state starts.
// start_from is honored only while honorStartFrom is true — the first shard
// discovery of a pipeline with no prior checkpoint state. Shards discovered
// on later refresh cycles (or after a restart with existing state) are stream
// rotation children: starting them at LATEST would silently skip their
// backlog.
func initialIteratorType(startFrom string, honorStartFrom bool) types.ShardIteratorType {
	if startFrom == "latest" && honorStartFrom {
		return types.ShardIteratorTypeLatest
	}
	return types.ShardIteratorTypeTrimHorizon
}

// resolveResumeIterator decides which iterator type and sequence number to use
// when re-acquiring an iterator after the previous one expired. It prefers the
// last sequence number actually read from the shard (resuming exactly where a
// healthy iterator would be, so no records are skipped or re-read beyond the
// pipeline's normal at-least-once guarantee), then the persisted checkpoint,
// and otherwise the trim horizon. LATEST is never used here: the shard was
// already positioned when its previous iterator was acquired, so re-acquiring
// LATEST would silently skip everything published since — including the whole
// backlog of a TRIM_HORIZON-positioned rotation child that expired before its
// first read.
func resolveResumeIterator(lastSeq, checkpoint string) (types.ShardIteratorType, *string) {
	switch {
	case lastSeq != "":
		return types.ShardIteratorTypeAfterSequenceNumber, &lastSeq
	case checkpoint != "":
		return types.ShardIteratorTypeAfterSequenceNumber, &checkpoint
	default:
		return types.ShardIteratorTypeTrimHorizon, nil
	}
}

// refreshExpiredIterator obtains a fresh shard iterator after the previous one
// expired, resuming from the most precise position available so the pipeline
// self-recovers without a restart and without a data gap. See
// isExpiredIteratorError and resolveResumeIterator.
func (d *dynamoDBCDCInput) refreshExpiredIterator(ctx context.Context, cp *Checkpointer, streamArn, shardID, lastSeq string) (*string, error) {
	// Only consult the checkpoint store when nothing has been read yet; when we
	// have a last-read sequence it is the most precise resume point and avoids
	// failing recovery on a transient checkpoint-read error.
	var checkpoint string
	if lastSeq == "" {
		var err error
		if checkpoint, err = cp.Get(ctx, shardID); err != nil {
			return nil, fmt.Errorf("getting checkpoint for shard %s: %w", shardID, err)
		}
	}

	iteratorType, sequenceNumber := resolveResumeIterator(lastSeq, checkpoint)

	iter, err := d.acquireShardIterator(ctx, &streamArn, shardID, iteratorType, sequenceNumber)
	if err != nil {
		return nil, fmt.Errorf("getting refreshed iterator for shard %s: %w", shardID, err)
	}
	return iter.ShardIterator, nil
}

// getShardCutoff returns the global-table failover cutoff for a shard (zero if
// none); records at or before it are skipped during failover replay.
func (ts *tableStream) getShardCutoff(shardID string) time.Time {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	if reader, ok := ts.shardReaders[shardID]; ok {
		return reader.failoverCutoff
	}
	return time.Time{}
}

func (d *dynamoDBCDCInput) getShardCutoff(shardID string) time.Time {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if reader, ok := d.shardReaders[shardID]; ok {
		return reader.failoverCutoff
	}
	return time.Time{}
}

// startTableShardReader reads from a single shard for a specific table
func (d *dynamoDBCDCInput) startTableShardReader(ctx context.Context, tableName string, ts *tableStream, shardID string) {
	d.log.Debugf("Starting reader for shard %s (table %s)", shardID, tableName)
	defer d.log.Debugf("Stopped reader for shard %s (table %s)", shardID, tableName)

	inc := ts.incremental

	idleTimer := time.NewTimer(d.conf.pollInterval)
	idleTimer.Stop()
	defer idleTimer.Stop()

	throttleTimer := time.NewTimer(d.conf.throttleBackoff)
	throttleTimer.Stop()
	defer throttleTimer.Stop()

	// Initialize backoff for throttling errors
	boff := backoff.NewExponentialBackOff()
	boff.InitialInterval = 200 * time.Millisecond
	boff.MaxInterval = 2 * time.Second
	boff.MaxElapsedTime = 0 // Never give up

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Reserve tracker budget for this read BEFORE issuing it (see
		// startShardReader): bounds the reader fleet to the global budget and
		// parks a never-settling shard at its own cap without starving the
		// rest.
		reserve := d.conf.batchSize
		for !ts.recordBatcher.TryReserve(shardID, reserve) {
			d.log.Debugf("Throttling shard %s (table %s) due to too many in-flight messages", shardID, tableName)
			throttleTimer.Reset(d.conf.throttleBackoff)
			select {
			case <-ctx.Done():
				return
			case <-throttleTimer.C:
			}
		}

		// Get current reader state
		iterator, closed := ts.getShardIterator(shardID)
		if iterator == nil {
			ts.recordBatcher.Release(shardID, reserve)
			if closed {
				d.completeTableShard(tableName, ts, shardID)
			}
			return
		}

		// Read records from the shard
		pollStart := time.Now()
		getRecords, err := d.streamsClient.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{
			ShardIterator: iterator,
			Limit:         aws.Int32(int32(d.conf.batchSize)),
		})
		if err != nil {
			ts.recordBatcher.Release(shardID, reserve)
			if isThrottlingError(err) {
				wait := boff.NextBackOff()
				d.log.Debugf("Throttled on shard %s (table %s), backing off for %v", shardID, tableName, wait)
				if err := smithytime.SleepWithContext(ctx, wait); err != nil {
					return
				}
				continue
			}
			if isTrimmedDataAccessError(err) {
				d.log.Warnf("Shard %s (table %s) trimmed, attempting iterator refresh", shardID, tableName)
				iterRes, iterErr := d.acquireShardIterator(ctx, &ts.streamArn, shardID, types.ShardIteratorTypeTrimHorizon, nil)
				if iterErr == nil {
					ts.mu.Lock()
					if reader, ok := ts.shardReaders[shardID]; ok {
						reader.iterator = iterRes.ShardIterator
					}
					ts.mu.Unlock()
					continue
				}
				if isIteratorThrottlingError(iterErr) {
					wait := boff.NextBackOff()
					d.log.Debugf("Throttled refreshing trimmed iterator on shard %s (table %s), backing off for %v", shardID, tableName, wait)
					if err := smithytime.SleepWithContext(ctx, wait); err != nil {
						return
					}
					continue
				}
				// Iterator refresh failed: drop the reader and let discovery
				// re-register the shard from its checkpoint if it is still
				// listed (a gone shard is not).
				d.log.Warnf("Shard %s (table %s) iterator refresh failed, handing it back to shard discovery: %v", shardID, tableName, iterErr)
				ts.releaseShardReader(shardID)
				return
			}
			if isExpiredIteratorError(err) {
				d.log.Warnf("Shard %s (table %s) iterator expired, refreshing from last position", shardID, tableName)
				ts.mu.RLock()
				var lastSeq string
				if reader, ok := ts.shardReaders[shardID]; ok {
					lastSeq = reader.lastSequenceNumber
				}
				ts.mu.RUnlock()

				newIter, refreshErr := d.refreshExpiredIterator(ctx, ts.checkpointer, ts.streamArn, shardID, lastSeq)
				if refreshErr != nil {
					// The stream or shard no longer exists, so the refresh can
					// never succeed: hand the shard back to discovery, mirroring
					// the trimmed-data refresh-failure branch above.
					if isStreamsResourceNotFoundError(refreshErr) {
						d.log.Warnf("Shard %s (table %s) no longer exists, handing it back to shard discovery: %v", shardID, tableName, refreshErr)
						ts.releaseShardReader(shardID)
						return
					}
					// Refreshing can fail transiently (e.g. throttling or a
					// network blip). Wait poll_interval and let the loop retry
					// the refresh rather than spinning, until it succeeds or the
					// reader is cancelled. No data is lost: the resume position
					// is recomputed from the checkpoint on each attempt.
					d.log.Errorf("Failed to refresh expired iterator for shard %s (table %s), retrying in %v: %v", shardID, tableName, d.conf.pollInterval, refreshErr)
					idleTimer.Reset(d.conf.pollInterval)
					select {
					case <-ctx.Done():
						return
					case <-idleTimer.C:
					}
					continue
				}
				ts.mu.Lock()
				if reader, ok := ts.shardReaders[shardID]; ok {
					reader.iterator = newIter
				}
				ts.mu.Unlock()
				continue
			}
			d.log.Errorf("Failed to get records from shard %s (table %s): %v", shardID, tableName, err)
			idleTimer.Reset(d.conf.pollInterval)
			select {
			case <-ctx.Done():
				return
			case <-idleTimer.C:
			}
			continue
		}

		// Success - reset backoff
		boff.Reset()

		// Update iterator. A nil NextShardIterator means the shard is closed
		// and this page is its last: its records are still delivered below
		// before the shard is marked completed.
		shardClosed := false
		ts.mu.Lock()
		if reader, ok := ts.shardReaders[shardID]; ok {
			reader.iterator = getRecords.NextShardIterator
			shardClosed = reader.iterator == nil
			if seq := lastRecordSequenceNumber(getRecords.Records); seq != "" {
				reader.lastSequenceNumber = seq
			}
		}
		ts.mu.Unlock()

		if len(getRecords.Records) == 0 {
			ts.recordBatcher.Release(shardID, reserve)
			if shardClosed {
				d.completeTableShard(tableName, ts, shardID)
				return
			}
			// No records available: wait before polling again
			inc.ObserveIdle(shardID, pollStart)
			idleTimer.Reset(d.conf.pollInterval)
			select {
			case <-ctx.Done():
				return
			case <-idleTimer.C:
			}
			continue
		}

		// Convert records to messages
		var dedupeBuffer *snapshotSequenceBuffer
		if ts.snapshot != nil {
			dedupeBuffer = ts.snapshot.seqBuffer
		}
		failoverCutoff := ts.getShardCutoff(shardID)
		batch := convertTableRecordsToBatch(getRecords.Records, tableName, shardID, dedupeBuffer, failoverCutoff, d.metrics.failoverSkipped)
		if len(batch) == 0 {
			ts.recordBatcher.Release(shardID, reserve)
			if shardClosed {
				d.completeTableShard(tableName, ts, shardID)
				return
			}
			continue
		}

		// Track messages in batcher (consumes len(batch) of the reservation;
		// return the surplus from records filtered out during conversion).
		// Settlement goes through the returned handle: wrappers between this
		// input and the pipeline (auto_replay_nacks) rewrite the batch
		// slice's message pointers, so the batch itself cannot identify the
		// tracked state afterwards.
		tb := ts.recordBatcher.AddMessages(batch, shardID)
		ts.recordBatcher.Release(shardID, reserve-len(batch))

		// Create ack function. Settling never touches the checkpoint store:
		// the batcher's persister writes the shard's progress on its own.
		recordBatcher := ts.recordBatcher
		batchLen := len(batch)
		ackFunc := func(_ context.Context, err error) error {
			d.ackMu.RLock()
			defer d.ackMu.RUnlock()

			if d.closed {
				d.log.Warn("Received ack after close, dropping")
				if err == nil {
					recordBatcher.RemoveBatch(tb)
				}
				return nil
			}

			if err != nil {
				d.log.Warnf("Batch nacked from shard %s (table %s): %v", shardID, tableName, err)
				recordBatcher.RemoveBatch(tb)
				return err
			}

			if ackErr := recordBatcher.AckBatch(tb); ackErr != nil {
				d.log.Errorf("Failed to acknowledge batch from shard %s (table %s): %v", shardID, tableName, ackErr)
				return ackErr
			}
			d.log.Debugf("Acknowledged %d messages from shard %s (table %s)", batchLen, shardID, tableName)
			return nil
		}

		// Incremental snapshot: drop held snapshot items these records
		// supersede before the records can be enqueued (spec, Safety rule).
		// Records skipped by the failover replay are never enqueued, so they
		// must not drop the snapshot item either.
		if n := inc.TouchRecords(failoverKeptRecords(getRecords.Records, failoverCutoff)); n > 0 {
			d.metrics.snapshotWindowDropped.Incr(int64(n))
		}

		// Signal table: act on control signals before the batch can be
		// enqueued and acked, so a request is never lost to a crash. This
		// sits after AddMessages because the ctx-cancelled send below
		// untracks from exactly that state; a cancel while retrying a
		// checkpoint write leaves the batch unsent and undoes it the same
		// way, so the signal is read again.
		if ts.isSignalTable && !d.handleSignalRecords(ctx, getRecords.Records) {
			recordBatcher.RemoveBatch(tb)
			return
		}

		// Send to channel
		select {
		case <-ctx.Done():
			// The batch was never dispatched: untrack it or its messages
			// would pin the tracker budget forever.
			recordBatcher.RemoveBatch(tb)
			return
		case d.msgChan <- asyncMessage{msg: batch, ackFn: ackFunc}:
			d.log.Debugf("Sent batch of %d records from shard %s (table %s)", batchLen, shardID, tableName)
			inc.ObserveRecords(shardID, getRecords.Records)
		}
		if shardClosed {
			d.completeTableShard(tableName, ts, shardID)
			return
		}
	}
}

// completeTableShard hands a multi-table shard read to the end of its closed
// shard to the batcher, then marks it exhausted and completed (see
// markShardCompleted) and wakes the coordinator so child shards held back
// behind it start right away. The batcher's persister writes the completion
// marker later, once the shard's last batch is acknowledged (see
// RecordBatcher.CloseShard), on its own context, so the cleanup ticker
// cancelling this reader's context cannot fail it.
//
// Children are therefore released before the parent's marker is durable. A
// crash before the marker lands re-reads the parent from its last
// checkpoint after the children's newer records were delivered, so those
// duplicates arrive out of per-key order. Nothing is lost. Holding the
// children until the batcher no longer tracks the parent closes the window
// and is tracked separately; do not move markShardCompleted after a
// synchronous write here, the persister is the only checkpoint writer.
func (d *dynamoDBCDCInput) completeTableShard(tableName string, ts *tableStream, shardID string) {
	ts.recordBatcher.CloseShard(shardID)

	ts.mu.Lock()
	markShardCompleted(ts.shardReaders, &ts.completedShards, shardID)
	ts.incremental.Exhausted(shardID)
	ts.mu.Unlock()
	d.log.Infof("Shard %s (table %s) exhausted", shardID, tableName)
	signalShardRefresh(ts.shardRefreshCh)
}

// signalShardRefresh asks a coordinator for an immediate shard refresh
// without blocking (a pending signal already covers this one).
func signalShardRefresh(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// shouldSkipFailoverRecord reports whether a record was already processed in the
// prior region during a global-table failover replay and may be skipped.
//
// The cutoff is the minimum ApproximateCreationTime across the prior region's
// checkpoints. DynamoDB Streams ApproximateCreationDateTime is second-granular,
// so records can share the cutoff second; on the shard whose checkpoint defines
// the cutoff, records in that same second that followed the checkpointed
// position were never processed in the prior region. Skipping only records
// strictly before the cutoff replays that boundary second (acceptable
// duplicates) rather than dropping it, preserving at-least-once delivery.
func shouldSkipFailoverRecord(record types.Record, failoverCutoff time.Time) bool {
	if failoverCutoff.IsZero() || record.Dynamodb == nil || record.Dynamodb.ApproximateCreationDateTime == nil {
		return false
	}
	return record.Dynamodb.ApproximateCreationDateTime.Before(failoverCutoff)
}

// failoverKeptRecords returns the records shouldSkipFailoverRecord keeps.
func failoverKeptRecords(records []types.Record, failoverCutoff time.Time) []types.Record {
	if failoverCutoff.IsZero() {
		return records
	}
	kept := make([]types.Record, 0, len(records))
	for _, r := range records {
		if !shouldSkipFailoverRecord(r, failoverCutoff) {
			kept = append(kept, r)
		}
	}
	return kept
}

// convertTableRecordsToBatch converts DynamoDB Stream records to Benthos messages for a specific table
func convertTableRecordsToBatch(records []types.Record, tableName, shardID string, dedupeBuffer *snapshotSequenceBuffer, failoverCutoff time.Time, failoverSkipped *service.MetricCounter) service.MessageBatch {
	batch := make(service.MessageBatch, 0, len(records))

	for _, record := range records {
		// Global-table failover: skip records already processed in the prior region.
		if shouldSkipFailoverRecord(record, failoverCutoff) {
			if failoverSkipped != nil {
				failoverSkipped.Incr(1)
			}
			continue
		}

		// CDC deduplication: skip records already seen in snapshot
		if dedupeBuffer != nil && record.Dynamodb != nil && record.Dynamodb.ApproximateCreationDateTime != nil {
			keyStr := buildItemKeyFromStream(record.Dynamodb.Keys)
			if keyStr != "" && dedupeBuffer.ShouldSkipCDCEvent(keyStr, *record.Dynamodb.ApproximateCreationDateTime) {
				continue
			}
		}

		msg := service.NewMessage(nil)

		// Structure similar to Kinesis format for consistency
		recordData := map[string]any{
			"tableName":    tableName,
			"eventID":      aws.ToString(record.EventID),
			"eventName":    string(record.EventName),
			"eventVersion": aws.ToString(record.EventVersion),
			"eventSource":  aws.ToString(record.EventSource),
			"awsRegion":    aws.ToString(record.AwsRegion),
		}

		var sequenceNumber string
		if record.Dynamodb != nil {
			dynamoData := map[string]any{
				"sequenceNumber": aws.ToString(record.Dynamodb.SequenceNumber),
				"streamViewType": string(record.Dynamodb.StreamViewType),
			}

			if record.Dynamodb.Keys != nil {
				dynamoData["keys"] = convertAttributeMap(record.Dynamodb.Keys)
			}
			if record.Dynamodb.NewImage != nil {
				dynamoData["newImage"] = convertAttributeMap(record.Dynamodb.NewImage)
			}
			if record.Dynamodb.OldImage != nil {
				dynamoData["oldImage"] = convertAttributeMap(record.Dynamodb.OldImage)
			}
			if record.Dynamodb.SizeBytes != nil {
				dynamoData["sizeBytes"] = *record.Dynamodb.SizeBytes
			}

			recordData["dynamodb"] = dynamoData
			sequenceNumber = aws.ToString(record.Dynamodb.SequenceNumber)
		}

		msg.SetStructured(recordData)

		// Set metadata
		msg.MetaSetMut("dynamodb_shard_id", shardID)
		msg.MetaSetMut("dynamodb_sequence_number", sequenceNumber)
		if record.Dynamodb != nil && record.Dynamodb.ApproximateCreationDateTime != nil {
			msg.MetaSetMut("dynamodb_approximate_creation_time", record.Dynamodb.ApproximateCreationDateTime.Format(time.RFC3339Nano))
		}
		msg.MetaSetMut("dynamodb_event_name", string(record.EventName))
		msg.MetaSetMut("dynamodb_table", tableName)

		batch = append(batch, msg)
	}

	return batch
}

// flushCheckpoint writes everything a batcher's persister had not persisted
// when it stopped: unpersisted frontiers and pending shard completions.
// Returns true if any write failed.
func (d *dynamoDBCDCInput) flushCheckpoint(ctx context.Context, batcher *RecordBatcher, label string) bool {
	if batcher == nil {
		return false
	}
	d.log.Debugf("Flushing pending checkpoints for %s on close", label)
	if err := batcher.Flush(ctx); err != nil {
		d.log.Errorf("Failed to flush checkpoints for %s: %v", label, err)
		if ctx.Err() != nil {
			// The batcher counts only writes the store refused; checkpoints
			// left unwritten because Close ran out of time count here.
			d.metrics.checkpointFailures.Incr(1)
		}
		return true
	}
	return false
}

// startBackgroundWorker launches a goroutine with proper panic recovery,
// shutdown signaling, and waitgroup tracking. Use this for all background goroutines.
func (d *dynamoDBCDCInput) startBackgroundWorker(name string, fn func(context.Context)) {
	workerCtx, workerCancel := d.shutSig.SoftStopCtx(context.Background())
	d.backgroundWorkers.Add(1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				d.log.Errorf("Background worker %s panicked: %v", name, r)
			}
			d.backgroundWorkers.Done()
		}()
		defer workerCancel()
		fn(workerCtx)
	}()
}

// startSingleTableCoordinator launches the single-table shard coordinator
// and the checkpoint persister of d.recordBatcher. It is the single-table
// counterpart of startTableCoordinator and the only place that persister
// starts: callers reach it once the connection attempt can no longer fail,
// so an attempt that fails (and is retried by Benthos) leaves no worker
// behind. The persister stops with the other workers at soft stop; Close
// then flushes whatever it had not written yet.
func (d *dynamoDBCDCInput) startSingleTableCoordinator() {
	d.startBackgroundWorker("checkpoint persister", d.recordBatcher.Run)
	d.startBackgroundWorker("shard coordinator", d.startShardCoordinator)
}

// startTableCoordinator launches a table stream coordinator goroutine and
// the table's checkpoint persister.
func (d *dynamoDBCDCInput) startTableCoordinator(tableName string, ts *tableStream) {
	d.startBackgroundWorker("checkpoint persister for table "+tableName, ts.recordBatcher.Run)
	d.startBackgroundWorker(
		"coordinator for table "+tableName,
		func(ctx context.Context) {
			// Deferred so a panic, recovered by startBackgroundWorker, still
			// releases a backfill waiting on this table.
			if ts.coordinatorDone != nil {
				defer close(ts.coordinatorDone)
			}
			d.startTableStreamCoordinator(ctx, tableName, ts)
		},
	)
}

// updateTotalShardsMetric aggregates shard counts across all table streams and
// updates the shardsTracked gauge. This prevents multi-table mode from overwriting
// the gauge with a single table's count.
func (d *dynamoDBCDCInput) updateTotalShardsMetric() {
	d.mu.RLock()
	defer d.mu.RUnlock()

	var total int64
	for _, ts := range d.tableStreams {
		ts.mu.RLock()
		total += int64(len(ts.shardReaders))
		ts.mu.RUnlock()
	}
	// Also include single-table mode shards
	total += int64(len(d.shardReaders))
	d.metrics.shardsTracked.Set(total)
}

// totalActiveShards sums the running shard readers published by every table
// coordinator.
func (d *dynamoDBCDCInput) totalActiveShards() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var total int64
	for _, ts := range d.tableStreams {
		total += ts.activeShards.Load()
	}
	return total
}

// updateActiveShardsMetric sets the shards_active gauge to the total across
// table streams, mirroring updateTotalShardsMetric for shards_tracked.
func (d *dynamoDBCDCInput) updateActiveShardsMetric() {
	d.metrics.shardsActive.Set(d.totalActiveShards())
}

// cleanupTableExhaustedShards removes exhausted shards for a specific table
func (d *dynamoDBCDCInput) cleanupTableExhaustedShards(tableName string, ts *tableStream, activeShards map[string]context.CancelFunc) {
	ts.mu.Lock()

	var cleaned []string
	for shardID, reader := range ts.shardReaders {
		if reader.exhausted {
			if cancelFn, isActive := activeShards[shardID]; isActive {
				cancelFn()
				delete(activeShards, shardID)
			}
			delete(ts.shardReaders, shardID)
			cleaned = append(cleaned, shardID)
		}
	}

	ts.mu.Unlock()

	if len(cleaned) > 0 {
		d.log.Infof("Table %s: cleaned up %d exhausted shards: %v", tableName, len(cleaned), cleaned)
		d.updateTotalShardsMetric()
	}
}

// cleanupExhaustedShards removes exhausted shards from tracking to prevent unbounded map growth.
// This is called periodically by the shard coordinator.
func (d *dynamoDBCDCInput) cleanupExhaustedShards(activeShards map[string]context.CancelFunc) {
	d.mu.Lock()
	defer d.mu.Unlock()

	var cleaned []string
	for shardID, reader := range d.shardReaders {
		// Only remove shards that are both exhausted and no longer active
		if reader.exhausted {
			if cancelFn, isActive := activeShards[shardID]; isActive {
				// Cancel the goroutine for this shard
				cancelFn()
				delete(activeShards, shardID)
			}
			delete(d.shardReaders, shardID)
			cleaned = append(cleaned, shardID)
		}
	}

	if len(cleaned) > 0 {
		d.log.Infof("Cleaned up %d exhausted shards: %v", len(cleaned), cleaned)
		d.metrics.shardsTracked.Set(int64(len(d.shardReaders)))
	}
}

// completeShard hands a single-table shard read to the end of its closed shard
// to the batcher, then marks it exhausted and completed. As in
// completeTableShard, child shards are released before the parent's
// completion marker is durable, so a crash in between redelivers parent
// records out of per-key order (no loss).
func (d *dynamoDBCDCInput) completeShard(shardID string) {
	d.recordBatcher.CloseShard(shardID)

	d.mu.Lock()
	markShardCompleted(d.shardReaders, &d.completedShards, shardID)
	d.incremental.Exhausted(shardID)
	d.mu.Unlock()
	d.log.Infof("Shard %s exhausted", shardID)
	signalShardRefresh(d.shardRefreshCh)
}

// releaseShardReader is called by a single-table reader giving up on its
// shard: it unregisters the reader and asks the coordinator for an immediate
// refresh. Marking the reader exhausted instead would keep the shard known to
// discovery until the next cleanup tick, stalling a still-listed shard for up
// to shardCleanupInterval after a transient error; unregistered, the refresh
// re-registers it from its checkpoint right away, while a shard that is truly
// gone is no longer listed and stays dropped. In incremental mode the shard
// is also dropped from the shard progress tracker, so a gone shard cannot hold
// snapshot pages back, and a re-registered one starts over from its
// checkpoint.
func (d *dynamoDBCDCInput) releaseShardReader(shardID string) {
	d.mu.Lock()
	delete(d.shardReaders, shardID)
	d.incremental.Release(shardID)
	d.mu.Unlock()
	signalShardRefresh(d.shardRefreshCh)
}

// releaseShardReader is the multi-table form of
// dynamoDBCDCInput.releaseShardReader.
func (ts *tableStream) releaseShardReader(shardID string) {
	ts.mu.Lock()
	delete(ts.shardReaders, shardID)
	ts.incremental.Release(shardID)
	ts.mu.Unlock()
	signalShardRefresh(ts.shardRefreshCh)
}

// startShardReader continuously reads from a single shard and sends batches to the channel
func (d *dynamoDBCDCInput) startShardReader(ctx context.Context, shardID string) {
	d.log.Debugf("Starting reader for shard %s", shardID)
	defer d.log.Debugf("Stopped reader for shard %s", shardID)

	inc := d.incremental

	idleTimer := time.NewTimer(d.conf.pollInterval)
	idleTimer.Stop()
	defer idleTimer.Stop()

	throttleTimer := time.NewTimer(d.conf.throttleBackoff)
	throttleTimer.Stop()
	defer throttleTimer.Stop()

	// Initialize backoff for throttling errors
	boff := backoff.NewExponentialBackOff()
	boff.InitialInterval = 200 * time.Millisecond
	boff.MaxInterval = 2 * time.Second
	boff.MaxElapsedTime = 0 // Never give up

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		// Reserve tracker budget for this read BEFORE issuing it: reserving
		// up front bounds the whole fleet of readers to the global budget
		// (no first-wave overshoot), and the per-shard cap parks a shard
		// whose batches never settle downstream without starving the rest.
		reserve := d.conf.batchSize
		for !d.recordBatcher.TryReserve(shardID, reserve) {
			d.log.Debugf("Throttling shard %s due to too many in-flight messages", shardID)
			throttleTimer.Reset(d.conf.throttleBackoff)
			select {
			case <-ctx.Done():
				return
			case <-throttleTimer.C:
			}
		}

		// Get current reader state
		iterator, closed := d.getShardIterator(shardID)
		if iterator == nil {
			d.recordBatcher.Release(shardID, reserve)
			if closed {
				d.completeShard(shardID)
			}
			return
		}

		// Read records from the shard (I/O operation - no lock held)
		pollStart := time.Now()
		getRecords, err := d.streamsClient.GetRecords(ctx, &dynamodbstreams.GetRecordsInput{
			ShardIterator: iterator,
			Limit:         aws.Int32(int32(d.conf.batchSize)),
		})
		if err != nil {
			d.recordBatcher.Release(shardID, reserve)
			if isThrottlingError(err) {
				wait := boff.NextBackOff()
				d.log.Debugf("Throttled on shard %s, backing off for %v", shardID, wait)
				if err := smithytime.SleepWithContext(ctx, wait); err != nil {
					return
				}
				continue
			}
			if isTrimmedDataAccessError(err) {
				d.log.Warnf("Shard %s trimmed, attempting iterator refresh", shardID)
				iterRes, iterErr := d.acquireShardIterator(ctx, d.streamArn, shardID, types.ShardIteratorTypeTrimHorizon, nil)
				if iterErr == nil {
					d.mu.Lock()
					if reader, ok := d.shardReaders[shardID]; ok {
						reader.iterator = iterRes.ShardIterator
					}
					d.mu.Unlock()
					continue
				}
				if isIteratorThrottlingError(iterErr) {
					wait := boff.NextBackOff()
					d.log.Debugf("Throttled refreshing trimmed iterator on shard %s, backing off for %v", shardID, wait)
					if err := smithytime.SleepWithContext(ctx, wait); err != nil {
						return
					}
					continue
				}
				// Iterator refresh failed: drop the reader and let discovery
				// re-register the shard from its checkpoint if it is still
				// listed (a gone shard is not).
				d.log.Warnf("Shard %s iterator refresh failed, handing it back to shard discovery: %v", shardID, iterErr)
				d.releaseShardReader(shardID)
				return
			}
			if isExpiredIteratorError(err) {
				d.log.Warnf("Shard %s iterator expired, refreshing from last position", shardID)
				d.mu.RLock()
				var lastSeq string
				if reader, ok := d.shardReaders[shardID]; ok {
					lastSeq = reader.lastSequenceNumber
				}
				d.mu.RUnlock()

				newIter, refreshErr := d.refreshExpiredIterator(ctx, d.checkpointer, aws.ToString(d.streamArn), shardID, lastSeq)
				if refreshErr != nil {
					// The stream or shard no longer exists, so the refresh can
					// never succeed: hand the shard back to discovery, mirroring
					// the trimmed-data refresh-failure branch above.
					if isStreamsResourceNotFoundError(refreshErr) {
						d.log.Warnf("Shard %s no longer exists, handing it back to shard discovery: %v", shardID, refreshErr)
						d.releaseShardReader(shardID)
						return
					}
					// Refreshing can fail transiently (e.g. throttling or a
					// network blip). Wait poll_interval and let the loop retry
					// the refresh rather than spinning, until it succeeds or the
					// reader is cancelled. No data is lost: the resume position
					// is recomputed from the checkpoint on each attempt.
					d.log.Errorf("Failed to refresh expired iterator for shard %s, retrying in %v: %v", shardID, d.conf.pollInterval, refreshErr)
					idleTimer.Reset(d.conf.pollInterval)
					select {
					case <-ctx.Done():
						return
					case <-idleTimer.C:
					}
					continue
				}
				d.mu.Lock()
				if reader, ok := d.shardReaders[shardID]; ok {
					reader.iterator = newIter
				}
				d.mu.Unlock()
				continue
			}
			d.log.Errorf("Failed to get records from shard %s: %v", shardID, err)
			idleTimer.Reset(d.conf.pollInterval)
			select {
			case <-ctx.Done():
				return
			case <-idleTimer.C:
			}
			continue
		}

		// Success - reset backoff
		boff.Reset()

		// Update iterator. A nil NextShardIterator means the shard is closed
		// and this page is its last: its records are still delivered below
		// before the shard is marked completed.
		shardClosed := false
		d.mu.Lock()
		if reader, ok := d.shardReaders[shardID]; ok {
			reader.iterator = getRecords.NextShardIterator
			shardClosed = reader.iterator == nil
			if seq := lastRecordSequenceNumber(getRecords.Records); seq != "" {
				reader.lastSequenceNumber = seq
			}
		}
		d.mu.Unlock()

		if len(getRecords.Records) == 0 {
			d.recordBatcher.Release(shardID, reserve)
			if shardClosed {
				d.completeShard(shardID)
				return
			}
			// No records available: wait before polling again
			inc.ObserveIdle(shardID, pollStart)
			idleTimer.Reset(d.conf.pollInterval)
			select {
			case <-ctx.Done():
				return
			case <-idleTimer.C:
			}
			continue
		}

		// Convert records to messages
		failoverCutoff := d.getShardCutoff(shardID)
		batch := d.convertRecordsToBatch(getRecords.Records, shardID, failoverCutoff)
		if len(batch) == 0 {
			d.recordBatcher.Release(shardID, reserve)
			if shardClosed {
				d.completeShard(shardID)
				return
			}
			continue
		}

		// Track messages in batcher (consumes len(batch) of the reservation;
		// return the surplus from records filtered out during conversion).
		// Settlement goes through the returned handle: wrappers between this
		// input and the pipeline (auto_replay_nacks) rewrite the batch
		// slice's message pointers, so the batch itself cannot identify the
		// tracked state afterwards.
		tb := d.recordBatcher.AddMessages(batch, shardID)
		d.recordBatcher.Release(shardID, reserve-len(batch))

		// Create ack function. Settling never touches the checkpoint store:
		// the batcher's persister writes the shard's progress on its own.
		recordBatcher := d.recordBatcher
		batchLen := len(batch)
		ackFunc := func(_ context.Context, err error) error {
			d.ackMu.RLock()
			defer d.ackMu.RUnlock()

			// Check if already closed
			if d.closed {
				d.log.Warn("Received ack after close, dropping")
				if err == nil {
					recordBatcher.RemoveBatch(tb)
				}
				return nil
			}

			if err != nil {
				d.log.Warnf("Batch nacked from shard %s: %v", shardID, err)
				recordBatcher.RemoveBatch(tb)
				return err // Propagate nack error
			}

			if ackErr := recordBatcher.AckBatch(tb); ackErr != nil {
				d.log.Errorf("Failed to acknowledge batch from shard %s: %v", shardID, ackErr)
				return ackErr
			}
			d.log.Debugf("Acknowledged %d messages from shard %s", batchLen, shardID)
			return nil
		}

		// Incremental snapshot: drop held snapshot items these records
		// supersede before the records can be enqueued (spec, Safety rule).
		// Records skipped by the failover replay are never enqueued, so they
		// must not drop the snapshot item either.
		if n := inc.TouchRecords(failoverKeptRecords(getRecords.Records, failoverCutoff)); n > 0 {
			d.metrics.snapshotWindowDropped.Incr(int64(n))
		}

		// Send to channel
		select {
		case <-ctx.Done():
			// The batch was never dispatched: untrack it or its messages
			// would pin the tracker budget forever.
			recordBatcher.RemoveBatch(tb)
			return
		case d.msgChan <- asyncMessage{msg: batch, ackFn: ackFunc}:
			d.log.Debugf("Sent batch of %d records from shard %s", batchLen, shardID)
			inc.ObserveRecords(shardID, getRecords.Records)
		}
		if shardClosed {
			d.completeShard(shardID)
			return
		}
	}
}

// handleSnapshotBatch processes a batch of items from the snapshot scan.
// keySchema is the table's primary key, copied into each record's
// dynamodb.keys so READ records carry the same keys object as stream events.
// lastKey is the scan position after this batch; it is registered with the
// segment's ordered ack tracker and persisted only once acknowledged.
func (d *dynamoDBCDCInput) handleSnapshotBatch(ctx context.Context, items []map[string]dynamodbtypes.AttributeValue, segment int, tableName string, keySchema []dynamodbtypes.KeySchemaElement, lastKey map[string]dynamodbtypes.AttributeValue, tracker *snapshotAckTracker, ackGate *sync.WaitGroup) error {
	if len(items) == 0 {
		return nil
	}

	// Read immutable fields once before loop (not once per item)
	d.mu.RLock()
	buffer := d.snapshot.seqBuffer
	dedupeStart := d.snapshot.startTime.Add(-snapshotDedupeClockSkewMargin)
	d.mu.RUnlock()

	batch := make(service.MessageBatch, 0, len(items))

	for _, item := range items {
		msg := service.NewMessage(nil)

		// Structure the snapshot record similar to CDC events
		recordData := map[string]any{
			"tableName": tableName,
			"eventName": "READ", // Distinguish snapshot reads from CDC events
		}

		// Add the full item as newImage (similar to CDC INSERT events)
		dynamoData := map[string]any{
			"newImage": convertDynamoDBAttributeMap(item),
		}
		if keys := snapshotItemKeys(item, keySchema); keys != nil {
			dynamoData["keys"] = keys
		}
		if buffer != nil {
			keyStr := buildItemKeyString(item, keySchema)
			if keyStr != "" {
				// Record this item in the snapshot buffer (with timestamp as sequence for deduplication)
				buffer.RecordSnapshotItem(keyStr, dedupeStart)
			}
		}

		recordData["dynamodb"] = dynamoData
		msg.SetStructured(recordData)

		// Set metadata - note these are different from CDC events
		msg.MetaSetMut("dynamodb_event_name", "READ")
		msg.MetaSetMut("dynamodb_table", tableName)
		msg.MetaSetMut("dynamodb_snapshot_segment", strconv.Itoa(segment))

		batch = append(batch, msg)
	}

	// Update metrics
	d.snapshot.recordsRead.Add(int64(len(batch)))
	d.metrics.snapshotRecordsRead.Incr(int64(len(batch)))

	// Check and report buffer overflow (only once - buffer already read at function start)
	if buffer != nil && buffer.IsOverflow() && buffer.overflowReported.CompareAndSwap(false, true) {
		d.metrics.snapshotBufferOverflow.Incr(1)
		d.log.Warn("Snapshot deduplication buffer overflowed - duplicates may occur during CDC overlap")
	}

	// Register with the segment's ordered ack tracker: the scan position is
	// only persisted once this batch (and everything before it) is acked.
	resolve := tracker.TrackBatch(segment, lastKey, len(batch))

	// Track the pending ack in the snapshot completion gate.
	ackGate.Add(1)

	ackFunc := func(ackCtx context.Context, _ error) error {
		defer ackGate.Done()
		d.ackMu.RLock()
		defer d.ackMu.RUnlock()

		if d.closed {
			d.log.Debug("Received snapshot ack after close, dropping")
			return nil
		}

		// The ack error is deliberately ignored: nacks are replayed by
		// auto_replay_nacks (the default), and disabling that is a documented
		// opt-in to DROP rejected messages, so the segment's checkpoint must
		// advance past them rather than pin the tracker.
		if ackErr := tracker.Ack(ackCtx, segment, len(batch), resolve); ackErr != nil {
			d.metrics.checkpointFailures.Incr(1)
			d.log.Errorf("Failed to checkpoint snapshot segment %d after ack: %v", segment, ackErr)
			return ackErr
		}
		return nil
	}

	// Send to channel (with backpressure handling)
	select {
	case <-ctx.Done():
		ackGate.Done() // Undo the Add(1) above
		return ctx.Err()
	case d.msgChan <- asyncMessage{msg: batch, ackFn: ackFunc}:
		d.log.Debugf("Sent snapshot batch of %d records from segment %d", len(batch), segment)
		return nil
	}
}

// snapshotItemKeys returns the primary key attributes of a scanned item,
// shaped like a stream record's dynamodb.keys. It returns nil when the key
// schema is unknown or the item lacks a key attribute.
func snapshotItemKeys(item map[string]dynamodbtypes.AttributeValue, keySchema []dynamodbtypes.KeySchemaElement) map[string]any {
	if len(keySchema) == 0 {
		return nil
	}
	keys := make(map[string]any, len(keySchema))
	for _, keyElem := range keySchema {
		name := aws.ToString(keyElem.AttributeName)
		v, exists := item[name]
		if !exists {
			return nil
		}
		keys[name] = convertDynamoDBAttributeValue(v)
	}
	return keys
}

// buildItemKeyString creates a string representation of an item's primary key for deduplication.
// Uses the table's actual key schema to extract primary key attributes reliably.
// Keys are sorted alphabetically to match buildItemKeyFromStream ordering.
func buildItemKeyString(item map[string]dynamodbtypes.AttributeValue, keySchema []dynamodbtypes.KeySchemaElement) string {
	if len(keySchema) == 0 {
		return ""
	}

	// Extract and sort key names alphabetically to match buildItemKeyFromStream ordering.
	names := make([]string, 0, len(keySchema))
	for _, keyElem := range keySchema {
		names = append(names, aws.ToString(keyElem.AttributeName))
	}
	sort.Strings(names)

	var sb strings.Builder
	sb.Grow(64) // Pre-allocate reasonable capacity

	for i, keyName := range names {
		v, ok := item[keyName]
		if !ok {
			// Item missing a key attribute - can't build reliable key
			return ""
		}
		if i > 0 {
			sb.WriteByte(';')
		}
		sb.WriteString(keyName)
		sb.WriteByte('=')
		writeAttributeValueString(&sb, v)
	}

	return sb.String()
}

// writeAttributeValueString writes an attribute value to a strings.Builder efficiently
func writeAttributeValueString(sb *strings.Builder, attr dynamodbtypes.AttributeValue) {
	switch v := attr.(type) {
	case *dynamodbtypes.AttributeValueMemberS:
		sb.WriteString(v.Value)
	case *dynamodbtypes.AttributeValueMemberN:
		sb.WriteString(v.Value)
	case *dynamodbtypes.AttributeValueMemberBOOL:
		if v.Value {
			sb.WriteString("true")
		} else {
			sb.WriteString("false")
		}
	case *dynamodbtypes.AttributeValueMemberB:
		sb.WriteString("<binary>")
	default:
		// For complex types, use fmt.Sprintf (rare case)
		fmt.Fprintf(sb, "%v", convertDynamoDBAttributeValue(attr))
	}
}

// buildItemKeyFromStream creates a key string from stream record keys for deduplication.
// Uses sorted key names for consistent ordering (stream record keys are a map, unlike
// buildItemKeyString which uses ordered KeySchemaElement slice).
func buildItemKeyFromStream(keys map[string]types.AttributeValue) string {
	if len(keys) == 0 {
		return ""
	}

	// Sort key names for consistent ordering
	names := make([]string, 0, len(keys))
	for name := range keys {
		names = append(names, name)
	}
	sort.Strings(names)

	var sb strings.Builder
	sb.Grow(64)

	for i, name := range names {
		if i > 0 {
			sb.WriteByte(';')
		}
		sb.WriteString(name)
		sb.WriteByte('=')
		writeStreamAttributeValueString(&sb, keys[name])
	}

	return sb.String()
}

// writeStreamAttributeValueString writes a stream attribute value to a strings.Builder.
// Mirrors writeAttributeValueString but for dynamodbstreams types.
func writeStreamAttributeValueString(sb *strings.Builder, attr types.AttributeValue) {
	switch v := attr.(type) {
	case *types.AttributeValueMemberS:
		sb.WriteString(v.Value)
	case *types.AttributeValueMemberN:
		sb.WriteString(v.Value)
	case *types.AttributeValueMemberBOOL:
		if v.Value {
			sb.WriteString("true")
		} else {
			sb.WriteString("false")
		}
	case *types.AttributeValueMemberB:
		sb.WriteString("<binary>")
	default:
		fmt.Fprintf(sb, "%v", convertAttributeValue(attr))
	}
}

// convertRecordsToBatch converts DynamoDB Stream records to Benthos messages
func (d *dynamoDBCDCInput) convertRecordsToBatch(records []types.Record, shardID string, failoverCutoff time.Time) service.MessageBatch {
	batch := make(service.MessageBatch, 0, len(records))

	tableName := d.resolvedTable

	// Get dedup buffer if snapshot deduplication is active
	var dedupeBuffer *snapshotSequenceBuffer
	if d.snapshot != nil {
		dedupeBuffer = d.snapshot.seqBuffer
	}

	for _, record := range records {
		// Global-table failover: skip records already processed in the prior region.
		if shouldSkipFailoverRecord(record, failoverCutoff) {
			if d.metrics.failoverSkipped != nil {
				d.metrics.failoverSkipped.Incr(1)
			}
			continue
		}

		// CDC deduplication: skip records already seen in snapshot
		if dedupeBuffer != nil && record.Dynamodb != nil && record.Dynamodb.ApproximateCreationDateTime != nil {
			keyStr := buildItemKeyFromStream(record.Dynamodb.Keys)
			if keyStr != "" && dedupeBuffer.ShouldSkipCDCEvent(keyStr, *record.Dynamodb.ApproximateCreationDateTime) {
				continue
			}
		}

		msg := service.NewMessage(nil)

		// Structure similar to Kinesis format for consistency
		recordData := map[string]any{
			"tableName":    tableName,
			"eventID":      aws.ToString(record.EventID),
			"eventName":    string(record.EventName),
			"eventVersion": aws.ToString(record.EventVersion),
			"eventSource":  aws.ToString(record.EventSource),
			"awsRegion":    aws.ToString(record.AwsRegion),
		}

		var sequenceNumber string
		if record.Dynamodb != nil {
			dynamoData := map[string]any{
				"sequenceNumber": aws.ToString(record.Dynamodb.SequenceNumber),
				"streamViewType": string(record.Dynamodb.StreamViewType),
			}

			if record.Dynamodb.Keys != nil {
				dynamoData["keys"] = convertAttributeMap(record.Dynamodb.Keys)
			}
			if record.Dynamodb.NewImage != nil {
				dynamoData["newImage"] = convertAttributeMap(record.Dynamodb.NewImage)
			}
			if record.Dynamodb.OldImage != nil {
				dynamoData["oldImage"] = convertAttributeMap(record.Dynamodb.OldImage)
			}
			if record.Dynamodb.SizeBytes != nil {
				dynamoData["sizeBytes"] = *record.Dynamodb.SizeBytes
			}

			recordData["dynamodb"] = dynamoData
			sequenceNumber = aws.ToString(record.Dynamodb.SequenceNumber)
		}

		msg.SetStructured(recordData)

		// Set metadata
		msg.MetaSetMut("dynamodb_shard_id", shardID)
		msg.MetaSetMut("dynamodb_sequence_number", sequenceNumber)
		if record.Dynamodb != nil && record.Dynamodb.ApproximateCreationDateTime != nil {
			msg.MetaSetMut("dynamodb_approximate_creation_time", record.Dynamodb.ApproximateCreationDateTime.Format(time.RFC3339Nano))
		}
		msg.MetaSetMut("dynamodb_event_name", string(record.EventName))
		msg.MetaSetMut("dynamodb_table", tableName)

		batch = append(batch, msg)
	}

	return batch
}

func (d *dynamoDBCDCInput) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	// msgChan and shutSig are immutable after Connect(), no lock needed
	if d.msgChan == nil || d.shutSig == nil {
		return nil, nil, service.ErrNotConnected
	}

	// Check if snapshot failed and propagate the error. A failed incremental
	// backfill is not fatal: the table keeps streaming and the backfill is
	// retried in-process with backoff.
	if d.snapshot != nil && d.conf.snapshot.mode != snapshotModeIncremental && d.snapshot.state.Load() == snapshotStateFailed {
		if d.snapshot.err != nil {
			return nil, nil, d.snapshot.err
		}
		tableName := d.resolvedTable
		return nil, nil, fmt.Errorf("snapshot scan failed for table %s", tableName)
	}

	select {
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-d.shutSig.SoftStopChan():
		if d.conf.snapshot.mode == snapshotModeOnly {
			// Drain any remaining messages before signaling end of input
			select {
			case am, open := <-d.msgChan:
				if open {
					return am.msg, am.ackFn, nil
				}
			default:
			}
			return nil, nil, service.ErrEndOfInput
		}
		return nil, nil, service.ErrNotConnected
	case <-d.shutSig.HasStoppedChan():
		return nil, nil, service.ErrNotConnected
	case am, open := <-d.msgChan:
		if !open {
			return nil, nil, service.ErrNotConnected
		}
		return am.msg, am.ackFn, nil
	}
}

func (d *dynamoDBCDCInput) Close(ctx context.Context) error {
	// Wait for the ack functions that are running, then drop all later acks.
	// Do not wait for the other acks, because they can never come: Benthos
	// drops a batch at shutdown without its ack when the batch did not get
	// into the pipeline, and the batches that stay in msgChan are never
	// delivered. Their records are not checkpointed, so a restart that resumes
	// from a checkpoint reads them again.
	d.ackMu.Lock()
	d.closed = true
	d.ackMu.Unlock()

	// Trigger graceful shutdown (shutSig is immutable after Connect())
	d.log.Debug("Initiating graceful shutdown")
	d.shutSig.TriggerSoftStop()

	// Wait for background goroutines to stop
	select {
	case <-d.shutSig.HasStoppedChan():
		d.log.Debug("Background goroutines stopped")
	case <-time.After(defaultShutdownTimeout):
		d.log.Warn("Timeout waiting for background goroutines to stop")
		// Trigger hard stop if graceful shutdown times out
		d.shutSig.TriggerHardStop()
	}

	// Wait for all tracked background workers to finish
	d.log.Debug("Waiting for background workers")
	workersDone := make(chan struct{})
	go func() {
		d.backgroundWorkers.Wait()
		close(workersDone)
	}()

	select {
	case <-workersDone:
		d.log.Debug("All background workers stopped")
	case <-time.After(defaultShutdownTimeout):
		d.log.Warn("Timeout waiting for background workers")
	}

	// Flush single-table mode checkpoints (fields immutable after Connect())
	d.flushCheckpoint(ctx, d.recordBatcher, "single-table")

	// Flush multi-table mode checkpoints
	d.mu.RLock()
	tableStreamsCopy := make(map[string]*tableStream, len(d.tableStreams))
	maps.Copy(tableStreamsCopy, d.tableStreams)
	d.mu.RUnlock()

	for tableName, ts := range tableStreamsCopy {
		d.flushCheckpoint(ctx, ts.recordBatcher, "table "+tableName)
	}

	// Clear references to help GC. Keep msgChan and shutSig: ReadBatch reads
	// them without a lock, and the Benthos auto-retry wrapper can call
	// ReadBatch from its own goroutine while Close runs. After Close, the
	// soft stop signal makes ReadBatch return ErrNotConnected.
	d.mu.Lock()
	d.dynamoClient = nil
	d.streamsClient = nil
	d.shardReaders = nil
	d.keySchema = nil
	d.checkpointer = nil
	d.recordBatcher = nil
	d.tableStreams = nil
	if d.snapshot != nil {
		d.snapshot.seqBuffer = nil
		d.snapshot.scanner = nil
	}
	d.mu.Unlock()

	return nil
}

// Helper to convert DynamoDB attribute values to Go types
// Pre-sizes the result map to reduce rehashing during growth
func convertAttributeMap(attrs map[string]types.AttributeValue) map[string]any {
	// Pre-allocate with exact capacity to avoid rehashing
	result := make(map[string]any, len(attrs))
	for k, v := range attrs {
		result[k] = convertAttributeValue(v)
	}
	return result
}

func convertAttributeValue(attr types.AttributeValue) any {
	switch v := attr.(type) {
	case *types.AttributeValueMemberS:
		return v.Value
	case *types.AttributeValueMemberN:
		return v.Value
	case *types.AttributeValueMemberB:
		return v.Value
	case *types.AttributeValueMemberSS:
		return v.Value
	case *types.AttributeValueMemberNS:
		return v.Value
	case *types.AttributeValueMemberBS:
		return v.Value
	case *types.AttributeValueMemberM:
		return convertAttributeMap(v.Value)
	case *types.AttributeValueMemberL:
		list := make([]any, len(v.Value))
		for i, item := range v.Value {
			list[i] = convertAttributeValue(item)
		}
		return list
	case *types.AttributeValueMemberNULL:
		return nil
	case *types.AttributeValueMemberBOOL:
		return v.Value
	default:
		return nil
	}
}

// convertDynamoDBAttributeMap converts DynamoDB table attribute values to Go types (for snapshot)
func convertDynamoDBAttributeMap(attrs map[string]dynamodbtypes.AttributeValue) map[string]any {
	// Pre-allocate with exact capacity to avoid rehashing
	result := make(map[string]any, len(attrs))
	for k, v := range attrs {
		result[k] = convertDynamoDBAttributeValue(v)
	}
	return result
}

// convertDynamoDBAttributeValue converts a single DynamoDB table attribute value to Go type (for snapshot)
func convertDynamoDBAttributeValue(attr dynamodbtypes.AttributeValue) any {
	switch v := attr.(type) {
	case *dynamodbtypes.AttributeValueMemberS:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberN:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberB:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberSS:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberNS:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberBS:
		return v.Value
	case *dynamodbtypes.AttributeValueMemberM:
		return convertDynamoDBAttributeMap(v.Value)
	case *dynamodbtypes.AttributeValueMemberL:
		list := make([]any, len(v.Value))
		for i, item := range v.Value {
			list[i] = convertDynamoDBAttributeValue(item)
		}
		return list
	case *dynamodbtypes.AttributeValueMemberNULL:
		return nil
	case *dynamodbtypes.AttributeValueMemberBOOL:
		return v.Value
	default:
		return nil
	}
}
