// Copyright 2024 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Jeffail/checkpoint"
	"github.com/Jeffail/shutdown"
	"github.com/Masterminds/semver"
	"github.com/dustin/go-humanize"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/redpanda-data/benthos/v4/public/bloblang"
	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/asyncroutine"
	"github.com/redpanda-data/connect/v4/internal/impl/mongodb"
	"github.com/redpanda-data/connect/v4/internal/license"
	"github.com/redpanda-data/connect/v4/internal/replication"
	"github.com/redpanda-data/connect/v4/internal/replication/credit"
	"github.com/redpanda-data/connect/v4/internal/replication/incrementalsnapshot"
)

// awsSessionDurationSnapshotNote extends the shared MongoDB `session_duration`
// description with the part that only applies to this input: `stream_snapshot`
// has no checkpoint, so a credential expiry part-way through costs the whole
// snapshot, while an incremental snapshot continues from its last acknowledged
// chunk. The other MongoDB components have no snapshot phase, which is why
// this is passed in rather than living on the shared field.
//
// The shared half already recommends the ambient credential chain for
// long-running pipelines, so this note states only the snapshot-specific
// reasoning and does not repeat the recommendation.
const awsSessionDurationSnapshotNote = "When using role assumption with this input, credentials are freshly resolved after the initial snapshot completes, so the streaming phase starts with a full session. With `stream_snapshot`, the snapshot itself must still complete within a single session duration: snapshot progress is not checkpointed, so a credential expiry mid-snapshot restarts the snapshot from scratch after reconnecting. With `incremental_snapshot.enabled`, snapshot progress is checkpointed, so a credential expiry does not restart the snapshot: after reconnecting, the input continues from the last acknowledged chunk. Once the snapshot completes and is fully acknowledged, its position is checkpointed, so later restarts resume the stream without re-running the snapshot."

const (
	fieldClientURL              = "url"
	fieldClientDatabase         = "database"
	fieldClientUsername         = "username"
	fieldClientPassword         = "password"
	fieldClientAppName          = "app_name"
	fieldCollections            = "collections"
	fieldStreamScope            = "stream_scope"
	fieldStreamSnapshot         = "stream_snapshot"
	fieldSnapshotParallelism    = "snapshot_parallelism"
	fieldBucketSharding         = "snapshot_auto_bucket_sharding"
	fieldCheckpointKey          = "checkpoint_key"
	fieldCheckpointCache        = "checkpoint_cache"
	fieldCheckpointInterval     = "checkpoint_interval"
	fieldCheckpointLimit        = "checkpoint_limit"
	fieldCheckpointWriteTimeout = "checkpoint_write_timeout"
	fieldOnUnresumablePosition  = "on_unresumable_position"
	fieldReadBatchSize          = "read_batch_size"
	fieldReadMaxWait            = "read_max_wait"
	fieldDocumentMode           = "document_mode"
	fieldJSONMarshalMode        = "json_marshal_mode"
	fieldIncSnapshot            = "incremental_snapshot"
	fieldIncSnapshotEnabled     = "enabled"
	fieldIncSnapshotChunkSize   = "chunk_size"
	fieldIncSnapshotKey         = "checkpoint_cache_key"
	fieldIncSnapshotRetryCool   = "retry_cooldown"
	fieldSignalCollection       = "signal_collection_name"

	// defaultIncSnapshotChunkSize is half the default checkpoint_limit, so a
	// released chunk can be in flight alongside streamed changes or the next
	// chunk: a batch larger than the free capacity waits until nothing else
	// is in flight.
	defaultIncSnapshotChunkSize = 500
	// defaultIncSnapshotRetryCooldown holds the backfill off after a chunk
	// read failed retryably, so an election or a dropped connection is not
	// retried on every streamed change.
	defaultIncSnapshotRetryCooldown = 5 * time.Second
	// incSnapshotKeySuffix derives the default progress key from
	// checkpoint_key, so two inputs can only share progress by already sharing
	// a stream position.
	incSnapshotKeySuffix = "_incremental_snapshot"

	marshalModeCanonical string = "canonical"
	marshalModeRelaxed   string = "relaxed"

	// MongoDB server error codes that mean a change stream's resume position can
	// never be resumed from again, no matter how many times it is retried.
	//
	// The first three are exactly the server's own NonResumableChangeStreamError
	// category (error_codes.yml): codeChangeStreamHistoryLost is reported when the
	// position has aged out of the oplog window, codeChangeStreamFatalError when
	// the stream hit a condition it can never continue past, and
	// codeShardRemovedError when a shard the position spans has left the cluster.
	// The latter two are covered because the server groups them with history loss,
	// not because a reproduction exists for either: they are rare, deployment
	// shaped (464 is sharded-only), and treating them as anything but position
	// fatal would wedge the input for exactly as long as the operator left it.
	//
	// The last two are not in that category: codeInvalidResumeToken is reported
	// when the server considers the token itself invalid, and
	// codeKeyStringFormatError when the token's keystring payload cannot even be
	// decoded. Both name one specific token rather than the stream's history, so
	// they are phase-gated below.
	codeChangeStreamHistoryLost = 286
	codeChangeStreamFatalError  = 280
	codeShardRemovedError       = 464
	codeInvalidResumeToken      = 260
	codeKeyStringFormatError    = 50811

	// keyStringFormatErrorMessage narrows codeKeyStringFormatError, which is a
	// generic Location code, to the keystring decode failure a malformed resume
	// token produces.
	keyStringFormatErrorMessage = "KeyString format error"

	// onUnresumablePositionFail preserves an unresumable checkpoint and stops the
	// input; onUnresumablePositionReset clears it and restarts streaming from the
	// current oplog position, skipping whatever happened in between. Only consulted
	// when there is no snapshot to recover with.
	onUnresumablePositionFail  = "fail"
	onUnresumablePositionReset = "reset"

	// maxConsecutiveUnresumableRecoveries bounds how many consecutive unresumable
	// positions the input tolerates without the stream ever advancing in between:
	// the first two clear the checkpoint and re-run the snapshot, and the third
	// consecutive failure refuses instead.
	//
	// Why three: one recovery is an ordinary response to a transient anomaly (a
	// brief oplog spike, a long-running restart), so refusing on the first would
	// turn a self-healing situation into a page. A third dead position with no
	// intervening stream progress is no longer an anomaly - it is the livelock
	// where the snapshot takes longer than the oplog window, so the position
	// checkpointed when it finishes has already aged out, and the input re-snapshots
	// forever while delivering the same rows behind a warning. Checkpointing
	// progress *within* the snapshot is the durable fix and is left as follow-up;
	// until then the input stops loudly rather than churning quietly.
	maxConsecutiveUnresumableRecoveries = 3

	// changeStreamCloseMargin is how long closing a change stream may take on
	// top of read_max_wait. A merged stream lets its current polls end, which
	// can each take read_max_wait, and then kills the cursors. If the close
	// times out first, the merge interrupts the polls instead.
	changeStreamCloseMargin = 5 * time.Second

	// driverDefaultMaxPoolSize is the maxPoolSize of the driver when the URL
	// does not set one.
	driverDefaultMaxPoolSize = 100
	// poolHeadroom is the pooled connections that stream_scope: collection
	// keeps for the other commands of the input, such as schema reads.
	poolHeadroom = 10
)

// errOpeningChangeStream marks failures that came from opening the change
// stream, i.e. from the server rejecting the position the input asked to resume
// from. It distinguishes those from mid-stream failures, where the position the
// server complains about is one the driver holds internally rather than the one
// loaded from the checkpoint cache.
var errOpeningChangeStream = errors.New("error opening change stream")

// isUnresumableTokenError reports whether err proves the position stored in the
// checkpoint cache is permanently unusable, as opposed to a transient failure or
// a failure that implicates some other position.
//
// The asymmetry of the two mistakes sets how conservative this has to be:
// misclassifying a transient error costs a re-run snapshot and therefore
// duplicates, while failing to spot a genuinely dead position wedges the input
// forever. Only provably dead positions may qualify, so classification is by
// specific server error code and never by message text alone or by error
// category - network blips, timeouts, elections and authentication failures all
// surface as something other than a ServerError, or as a code not listed here.
//
// The phase matters for two of the five codes:
//
//   - The server's NonResumableChangeStreamError category - ChangeStreamHistoryLost,
//     ChangeStreamFatalError and ShardRemovedError - is position-fatal by the
//     server's own taxonomy: no position in this stream's history can be resumed
//     from once one of these is reported, so the cached position is gone too
//     whichever phase reported it. ChangeStreamHistoryLost illustrates why: the
//     oplog is a capped FIFO, so every position at or before the lost one is
//     equally gone. These therefore clear regardless of phase.
//   - InvalidResumeToken and the KeyString decode failure are not in that
//     category; they say a specific token was malformed. Only when they come from
//     opening the stream is that token provably the cached one; mid-stream they
//     implicate the driver's in-memory token, and clearing a cached position that
//     may be perfectly good would cost a needless re-snapshot.
//
// mongo.ServerError covers both paths these arrive through: the server's
// rejection of the aggregate that opens the stream (a mongo.CommandError, which
// implements ServerError) and a mid-stream stream.Err(). errors.As and errors.Is
// walk wrapped errors, so callers may classify before or after adding context.
func isUnresumableTokenError(err error) bool {
	var se mongo.ServerError
	if !errors.As(err, &se) {
		return false
	}
	// The NonResumableChangeStreamError category, which is phase-independent.
	for _, code := range [...]int{
		codeChangeStreamHistoryLost,
		codeChangeStreamFatalError,
		codeShardRemovedError,
	} {
		if se.HasErrorCode(code) {
			return true
		}
	}
	if !errors.Is(err, errOpeningChangeStream) {
		return false
	}
	// The 50811 code is a generic "Location" code shared by unrelated keystring
	// failures, so it is only accepted together with the message that identifies
	// a resume token decode (HasErrorCodeWithMessage is a substring match).
	return se.HasErrorCode(codeInvalidResumeToken) ||
		se.HasErrorCodeWithMessage(codeKeyStringFormatError, keyStringFormatErrorMessage)
}

func spec() *service.ConfigSpec {
	return service.NewConfigSpec().
		Version("4.48.0").
		Summary(`Streams changes from a MongoDB replica set.`).
		Description(`Read from a MongoDB replica set using https://www.mongodb.com/docs/manual/changeStreams/[change streams^]. It's only possible to watch for changes when using a sharded MongoDB or a MongoDB cluster running as a replica set. Use <<collections,`+"`collections`"+`>> to choose which collections in the database to stream changes from.

If a stored resume position can no longer be resumed (for example it has aged out of the oplog), the input clears its checkpoint and re-runs the snapshot rather than retrying a dead position. After `+strconv.Itoa(maxConsecutiveUnresumableRecoveries-1)+` such recoveries in a row without the change stream ever advancing in between - which usually means the snapshot is taking longer than the oplog window - the next failure keeps the checkpoint and the input fails on every reconnect with an actionable error instead of re-snapshotting forever; after addressing the cause, restart the pipeline (or delete the checkpoint cache entry) to resume recovery.

With neither `+"`stream_snapshot`"+` nor `+"`incremental_snapshot.enabled`"+` set, there is no snapshot to re-run, so recovery would have to skip the changes between the lost position and now. The input refuses to do that silently: by default it fails with an error on every reconnect and preserves the checkpoint, and skipping the gap has to be opted into with `+"`on_unresumable_position: reset`"+`.

By default MongoDB does not propagate changes in all cases. In order to capture all changes (including deletes) in a MongoDB cluster one needs to enable pre and post image saving and the <<collections,collections>> also need to enable saving these pre and post images. For more information see https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images[MongoDB documentation^] and the <<document_mode,`+"`document_mode`"+`>> options.

== Snapshot and streaming modes

When `+"`stream_snapshot`"+` is `+"`true`"+` and `+"`checkpoint_cache`"+` holds no stream position, this input records the current change stream position, reads all documents in the selected collections using `+"`snapshot_parallelism`"+` connections, and then streams the changes made since the recorded position. Snapshot progress is not checkpointed, so if the pipeline restarts before the snapshot completes, the snapshot runs again from the start. Once the snapshot completes and is acknowledged, its position is stored in `+"`checkpoint_cache`"+`, so later restarts resume the stream without another snapshot.

When `+"`snapshot_parallelism`"+` is greater than `+"`1`"+`, this input reads the snapshot in parallel by splitting each collection into chunks with the `+"`splitVector`"+` command. In environments where `+"`splitVector`"+` is not available, such as MongoDB Atlas, set <<snapshot_auto_bucket_sharding,`+"`snapshot_auto_bucket_sharding`"+`>> to `+"`true`"+` to compute the chunks with the `+"`$bucketAuto`"+` aggregation stage instead.

When `+"`stream_snapshot`"+` is `+"`false`"+` and no position is stored, this input starts streaming from the latest position in the https://www.mongodb.com/docs/manual/core/replica-set-oplog/[operations log (oplog)^]. In both modes, a restart resumes streaming from the position stored in `+"`checkpoint_cache`"+`.

[[incremental-snapshots]]
== Incremental snapshots

With `+"`incremental_snapshot.enabled: true`"+` the snapshot no longer holds back streaming. This is mutually exclusive with `+"`stream_snapshot`"+`: both read the same documents, so enabling both would deliver everything twice. On a first start the input streams changes immediately and reads every collection in `+"`incremental_snapshot.chunk_size`"+` chunks, in `+"`_id`"+` order, between them. Each chunk is released once the change stream has caught up with the moment it was read, and any document the stream changed meanwhile is dropped from the chunk, so a document is never emitted older than a change already streamed for it. Chunks are read from the primary whatever the read preference in `+"`url`"+`, which still applies to the change stream: a lagging secondary could return documents older than changes already streamed. Progress is stored in `+"`checkpoint_cache`"+` under `+"`incremental_snapshot.checkpoint_cache_key`"+`, so a restart, for example after a credential expiry, continues from the last acknowledged chunk rather than starting over. The progress is written again with every stream position, so a cache with a TTL expires both together.

A collection added to `+"`collections`"+` is read on the next start, while the others carry on streaming. Turning on `+"`incremental_snapshot.enabled`"+` in a pipeline that already has a stream position stored, whether it ran with `+"`stream_snapshot`"+` or without it, reads nothing: with a stored position and no stored snapshot progress, every collection counts as read. To backfill such a pipeline, set `+"`signal_collection_name`"+` and send a `+"`"+replication.SnapshotSignalType+"`"+` signal. A `+"`"+replication.SnapshotSignalType+"`"+` <<signals,signal>> reads a collection on request, in every snapshot mode: the same chunked read also serves pipelines running with `+"`stream_snapshot`"+` or with no snapshot at all.

Documents from a chunk have the operation set to "read" and the operation time of the chunk read. Collections are read one at a time, so `+"`snapshot_parallelism`"+` and `+"`snapshot_auto_bucket_sharding`"+` do not apply. Chunks are bounded by index ranges rather than comparisons, so a collection whose `+"`_id`"+` values mix BSON types is read in full.

A document can be delivered twice, once streamed and once in a chunk: when it is inserted after streaming starts and before its chunk is read. Treat documents as idempotent upserts keyed by `+"`_id`"+`, as is standard CDC practice. With `+"`document_mode: partial_update`"+`, an update streamed while its document is buffered replaces the chunk's full document with the update description alone, so a consumer that has not seen the document before receives only the delta; prefer `+"`update_lookup`"+` or `+"`pre_and_post_images`"+` with incremental snapshots. On sharded collections documents are matched on `+"`_id`"+` alone. MongoDB does not enforce a unique `+"`_id`"+` across shards unless `+"`_id`"+` is the shard key, so make sure your application keeps it unique. Otherwise the snapshot can skip documents that share an `+"`_id`"+`.

A chunk can only be released once the change stream has passed the moment it was read. On a busy deployment that happens almost at once, and on a quiet replica set the input releases several chunks per poll. A quiet sharded cluster is slower: its change stream only advances as far as its least active shard, which moves on with its periodic no-op write, every 10 seconds by default (the shards' `+"`periodicNoopIntervalSecs`"+`). Expect about one chunk per interval there, and raise `+"`incremental_snapshot.chunk_size`"+` to compensate, with `+"`checkpoint_limit`"+` raised to at least twice that.

Progress is reported through metrics: `+"`"+metricIncSnapshotRemaining+"`"+` counts the collections still to read, `+"`"+metricIncSnapshotDocuments+"`"+` and `+"`"+metricIncSnapshotChunks+"`"+` count what has been released per collection, and `+"`"+metricIncSnapshotDeferred+"`"+` counts chunk reads deferred after a transient failure. The start and end of each collection's read are logged at info level.

[[signals]]
== Signals

When `+"`signal_collection_name`"+` is set, documents inserted into that collection control the input while it runs. Each signal has a `+"`type`"+` and a `+"`data`"+` field, which may be an embedded document or a JSON string:

- `+"`"+replication.LogSignalType+"`"+`: logs `+"`data.message`"+` at info level, for example `+"`{\"type\": \""+replication.LogSignalType+"\", \"data\": {\"message\": \"hello\"}}`"+`.
- `+"`"+replication.SnapshotSignalType+"`"+`: reads the named collections incrementally, alongside streaming, for example `+"`{\"type\": \""+replication.SnapshotSignalType+"\", \"data\": {\"collections\": [\"orders\"]}}`"+` (`+"`tables`"+` is accepted as an alias of `+"`collections`"+`). Each named collection must also be in `+"`collections`"+`, because the input only watches those for changes. If a signal names any other collection, the input skips the whole signal and logs an error. A collection already read is read again, which makes the signal a way to re-read a collection on demand; one still queued or being read is not queued twice.
+
The read works the same in every snapshot mode. It does not need `+"`incremental_snapshot.enabled`"+`: with `+"`stream_snapshot`"+`, or with no snapshot at all, the named collections are read in `+"`incremental_snapshot.chunk_size`"+` chunks between change events, exactly as described under <<incremental-snapshots,incremental snapshots>>, and the same `+"`retry_cooldown`"+` and duplicate-delivery notes apply. Nothing is read until a signal asks for it, a collection added to `+"`collections`"+` later included: only `+"`incremental_snapshot.enabled`"+` reads one on the next start. Progress is stored under `+"`incremental_snapshot.checkpoint_cache_key`"+` alongside the stream position, so a restart continues a requested read from the last acknowledged chunk rather than losing the request.

Malformed signals and unknown types are logged and skipped. Updates and deletes in the signal collection are ignored.

Signal inserts are emitted as regular messages (`+"`operation=insert`"+`, `+"`collection=<signal_collection_name>`"+`), the same as `+"`postgres_cdc`"+` and `+"`aws_dynamodb_cdc`"+` emit their signals. To keep them out of the output, filter on the `+"`collection`"+` metadata field:

`+"```yaml"+`
pipeline:
  processors:
    - mapping: |
        root = if @collection == "rpcn_signals" { deleted() } else { this }
`+"```"+`

== Scaling

With the default `+"`stream_scope: database`"+`, all configured collections are consumed through a single database-level change stream. The collection list is a server-side filter on that one stream, not a set of independent streams. Because a change stream is one totally-ordered cursor over the replica set's oplog, throughput does not increase with additional collections, and CPU beyond roughly two cores is not used. This is a property of MongoDB change streams rather than of this input. To scale beyond the single-stream ceiling, shard the cluster: a change stream against a sharded cluster merges parallel per-shard cursors on the server side.

With `+"`stream_scope: collection`"+`, each collection has its own change stream. Use this scope only when the user cannot have privileges on the whole database. Each stream reads the whole oplog on the server, also the writes to the other collections. So server CPU, and the time to catch up after downtime, grow with each collection. Up to about 10 collections, the extra load on the server is small. From about 100 collections, the streams use an order of magnitude more server CPU than `+"`stream_scope: database`"+`. For that many collections, prefer `+"`stream_scope: database`"+`.

The input orders the events of all collections, so change events can wait for up to `+"`"+fieldReadMaxWait+"`"+` before they are emitted. With many collections, most events wait that long. Memory also grows with each collection. While one collection holds the others back, the input keeps up to `+"`"+fieldReadBatchSize+"`"+` events, plus `+strconv.Itoa(credit.ReserveSize)+` for each stream. On a catch-up, the cursor of each stream can also keep one batch of up to `+"`"+fieldReadBatchSize+"`"+` documents. Lower `+"`"+fieldReadBatchSize+"`"+` when you watch many collections.

The input opens one stream for each collection, and one for `+"`"+fieldSignalCollection+"`"+` when it is set. The server holds one connection and one cursor for each stream, so check its connection and open file limits. The input sizes its connection pool for this. If the URL sets `+"`maxPoolSize`"+`, keep it at or above the number of streams plus `+"`"+fieldSnapshotParallelism+"`"+` plus `+strconv.Itoa(poolHeadroom)+`. Below that, change events are delayed, and the input logs a warning.

Size the oplog for consumer lag: a change stream resumes from a position in the oplog, so if this input falls behind, or is stopped, for longer than the oplog retains data, the resume position is lost and the stream is invalidated. Ensure the oplog window comfortably exceeds the longest expected lag or downtime under peak write load.

== Metadata

Each message emitted by this plugin has the following metadata:

- `+"`operation`"+`: Either `+"`insert`"+`, `+"`replace`"+`, `+"`delete`"+`, or `+"`update`"+` for changes streamed. Documents from a snapshot have the operation set to `+"`read`"+`.
- `+"`collection`"+`: The collection the document was written to.
- `+"`operation_time`"+`: The oplog time for when this operation occurred.
- `+"`schema`"+`: The collection schema in benthos common schema format (set as immutable metadata). Extracted from the collection's `+"`$jsonSchema`"+` validator if available, otherwise inferred from the first document seen. Not present on messages where no schema could be determined (for example, deletes without pre-images when no prior schema is cached).

== Schema Detection

Schema metadata is discovered using a two-tier strategy:

1. *$jsonSchema validators* are preferred and queried at startup for each watched collection. When a validator exists, the schema provides accurate type information and required/optional field classification.
2. When no validator exists, schema is *inferred from the first document* received per collection. All fields are marked optional.

*Change detection:* when a document's top-level field set differs from the cached schema, the schema is re-inferred from that document. This applies to both validator-sourced and inference-sourced schemas.

*Limitations:* type changes within existing fields and structural changes inside nested subdocuments are not detected automatically. Restart the input to force a full schema refresh.

*Fields with null values, unknown BSON types, or mixed-type arrays* are mapped to the `+"`Any`"+` schema type. The `+"`parquet_encode`"+` processor does not support `+"`Any`"+` and will error if it encounters one. Add an upstream processor (for example, `+"`mapping`"+`) to convert or remove these fields before `+"`parquet_encode`"+`.

*Schema stability:* MongoDB collections may contain documents with varying field sets. When this occurs, the schema updates on each structural change, which can cause frequent schema version bumps in schema registries with compatibility modes. For schema registry targets, configuring a `+"`$jsonSchema`"+` validator on the collection is strongly recommended.
    `).
		Fields(
			service.NewStringField(fieldClientURL).
				Description("The URL of the target MongoDB server.").
				Example("mongodb://localhost:27017"),
			service.NewStringField(fieldClientDatabase).
				Description("The name of the MongoDB database to stream changes from."),
			service.NewStringField(fieldClientUsername).
				Description(mongodb.ClientUsernameDescription).
				Default(""),
			service.NewStringField(fieldClientPassword).
				Description(mongodb.ClientPasswordDescription).
				Default("").
				Secret(),
			mongodb.AWSIAMAuthField(awsSessionDurationSnapshotNote),
			tlsField(),
			service.NewStringListField(fieldCollections).
				Description("A list of collections to stream changes from. Specify each collection name as a separate item."),
			service.NewStringAnnotatedEnumField(fieldStreamScope, map[string]string{
				streamScopeDatabase:   "This scope opens one change stream on the database and filters it to the collections in `" + fieldCollections + "`. The user needs `find` and `changeStream` on all the non-system collections of the database.",
				streamScopeCollection: "This scope opens one change stream per collection and merges them in the order a database-level stream returns them. The user needs `find` and `changeStream` only on the collections in `" + fieldCollections + "`, plus on the collection named in `" + fieldSignalCollection + "` when one is set. It is not supported on a sharded cluster. Server CPU and latency grow with the number of collections. See <<scaling,scaling>>.",
			}).
				Description("The level the change streams are opened at, which sets the privileges the user needs. In both scopes, `listCollections` on the database lets the input read schemas and, for `incremental_snapshot`, primary keys. Without it, schemas are inferred from the documents, and an incremental snapshot fails. `collStats` and `splitVector` on the collections let a snapshot with `"+fieldSnapshotParallelism+"` above 1 split a collection into chunks. Without them, the snapshot reads each collection in one scan. Both scopes emit the same change events in the same order. They can split them into different message batches. A pipeline can change the scope and keep its `"+fieldCheckpointCache+"` position.").
				ShortDescription("Open one change stream on the database, or one per collection with fewer privileges.").
				Default(streamScopeDatabase).
				Version("4.122.0").
				Advanced(),
			service.NewStringField(fieldCheckpointKey).
				Description("The key identifier used to store the stream's resume position in `checkpoint_cache`. If you have multiple `mongodb_cdc` inputs sharing the same cache, you can provide an alternative key.").
				Default("mongodb_cdc_checkpoint"),
			service.NewStringField(fieldCheckpointCache).
				Description("Specify a xref:components:caches/about.adoc[`cache` resource] to store the oplog position for the most recent data update streamed to Redpanda Connect. After a restart, Redpanda Connect can continue processing changes from this position, avoiding the need to reprocess all collection updates."),
			service.NewDurationField(fieldCheckpointInterval).
				Description("The interval between writing checkpoints to the cache.").
				Default("5s"),
			service.NewIntField(fieldCheckpointLimit).
				Description("The maximum number of in-flight messages emitted from this input. Increasing this limit enables parallel processing, and batching at the output level. To preserve at-least-once guarantees, the stream's resume position is only checkpointed once all messages before it are delivered.").
				ShortDescription("The maximum number of messages that can be in flight at a given time.").
				Default(1000),
			service.NewDurationField(fieldCheckpointWriteTimeout).
				Description("Bounds the checkpoint writes that run outside the normal read loop - storing the position a completed snapshot reached, and clearing a position that can no longer be resumed from - so that a shutdown racing either of them is not extended indefinitely by a slow cache. Raise this for slow remote caches (for example `redis` or `dynamodb`), where losing the post-snapshot write costs a full re-snapshot on the next start.").Version("4.106.0").
				ShortDescription("Bounds the detached checkpoint writes so a slow cache cannot extend shutdown indefinitely.").
				Default(defaultCheckpointWriteTimeout.String()).
				Advanced(),
			service.NewStringEnumField(fieldOnUnresumablePosition, onUnresumablePositionFail, onUnresumablePositionReset).
				Description("What to do when the stored stream position can no longer be resumed from (for example it has aged out of the oplog) and no snapshot is enabled, so there is no snapshot to recover with: `fail` stops the input with an error, preserving the checkpoint for inspection; `reset` clears the checkpoint and restarts streaming from the current oplog position, skipping the changes between the lost position and now. When `stream_snapshot` or `incremental_snapshot.enabled` is enabled this field has no effect: recovery re-runs the snapshot. This recovers the current state of every document, but not the deletes between the lost position and now.").Version("4.106.0").
				ShortDescription("What to do when the stored position is unresumable and there is no snapshot to recover with.").
				Default(onUnresumablePositionFail).
				Advanced(),
			service.NewIntField(fieldReadBatchSize).
				Description("The number of documents to fetch in each message batch from MongoDB. With `"+fieldStreamScope+": "+streamScopeCollection+"`, it must be at least 1.").
				Default(1000),
			service.NewDurationField(fieldReadMaxWait).
				Description("The maximum duration MongoDB waits to accumulate `read_batch_size` documents on a change stream before returning the batch to Redpanda Connect.").
				ShortDescription("Maximum time MongoDB waits to fill read_batch_size on the change stream before returning.").
				Default("1s"),
			service.NewBoolField(fieldStreamSnapshot).
				Description("When set to `true`, this input streams a snapshot of all existing data in the source collections before streaming data changes. Mutually exclusive with `"+fieldIncSnapshot+"."+fieldIncSnapshotEnabled+"`, which reads them alongside the changes instead.").
				Default(false),
			service.NewIntField(fieldSnapshotParallelism).
				Description(`Specifies the number of connections to use when reading the initial snapshot from one or more collections. Increase this number to enable parallel processing of the snapshot. This limit applies to all collections together, so with the value `+"`"+`1`+"`"+` the input reads the collections one at a time.

This feature uses the `+"`"+`splitVector`+"`"+` command to split snapshot data into chunks for more efficient processing. If the server refuses `+"`"+`splitVector`+"`"+`, as MongoDB Atlas does, the input logs a warning and reads that collection with one sequential scan. To read in parallel on these servers, set `+"`"+`snapshot_auto_bucket_sharding`+"`"+` to `+"`"+`true`+"`"+`.

This field is only applicable when `+"`"+`stream_snapshot`+"`"+` is set to `+"`"+`true`+"`"+`.`).
				Default(1).
				LintRule(`match {
  this < 1 => ["field snapshot_parallelism must be greater or equal to 1."],
}`),
			service.NewBoolField(fieldBucketSharding).
				Description(`If set to `+"`"+`true`+"`"+`, uses the https://www.mongodb.com/docs/manual/reference/operator/aggregation/bucketAuto/[`+"`"+`$bucketAuto`+"`"+`^] aggregation stage instead of the default `+"`"+`splitVector`+"`"+` command to split the snapshot data into chunks for processing. This allows parallel collection reading in environments where privileged access to the MongoDB cluster is not allowed, such as MongoDB Atlas, where the `+"`"+`splitVector`+"`"+` command is not available. To enable parallel processing in these environments:

- Set this field to `+"`"+`true`+"`"+`.
- Set `+"`"+`stream_snapshot`+"`"+` to `+"`"+`true`+"`"+`.
- Increase `+"`"+`snapshot_parallelism`+"`"+` to a value greater than `+"`"+`1`+"`"+`.`).
				ShortDescription("Use $bucketAuto rather than splitVector to determine parallel snapshot chunks, avoiding privileged access.").
				Default(false).
				Advanced(),
			service.NewObjectField(fieldIncSnapshot,
				service.NewBoolField(fieldIncSnapshotEnabled).
					Description("Streams changes from the start and reads the collections in `"+fieldIncSnapshotChunkSize+"` chunks, in `_id` order, alongside them. Each chunk is released once the change stream has caught up with the moment it was read, and progress is stored in `"+fieldCheckpointCache+"`, so a restart continues from the last acknowledged chunk. Unlike `"+fieldStreamSnapshot+"` this needs no up-front snapshot phase and does not delay streaming. The two are mutually exclusive: both read the same documents, so enabling both would deliver everything twice.").
					ShortDescription("Read the collections in chunks, alongside change streaming.").
					Default(false),
				service.NewIntField(fieldIncSnapshotChunkSize).
					Description("The number of documents read per chunk. A released chunk is in flight as a whole, so the input fails to start if this value exceeds `"+fieldCheckpointLimit+"`. Keep it well below that limit to leave room for streamed changes and the next chunk alongside it.").
					Default(defaultIncSnapshotChunkSize).
					LintRule(`match {
  this < 1 => ["field chunk_size must be greater or equal to 1."],
}`),
				service.NewStringField(fieldIncSnapshotKey).
					Description("The key used to store the incremental snapshot's progress in `"+fieldCheckpointCache+"`, alongside the stream position. Defaults to `"+fieldCheckpointKey+"` with `"+incSnapshotKeySuffix+"` appended, so inputs with distinct `"+fieldCheckpointKey+"` values never share progress.\n\nIf you delete the stored progress, or change this key, while a stream position is stored, a restart treats every collection as read. To read a collection again, send a `"+replication.SnapshotSignalType+"` signal. Unlike `postgres_cdc`, a new key does not cause a new read. The reads a signal requests store their progress here too, whether or not `"+fieldIncSnapshotEnabled+"` is set. While `"+fieldIncSnapshotEnabled+"` is `false` and no `"+fieldSignalCollection+"` is set, nothing keeps the progress current, so the input discards what is left under this key and enabling either later never resumes a read the stream has long since moved past.").
					ShortDescription("The cache key storing the incremental snapshot's progress. Defaults to one derived from "+fieldCheckpointKey+".").
					Default(""),
				service.NewDurationField(fieldIncSnapshotRetryCool).
					Description("How long the snapshot waits before retrying a chunk read that failed transiently, for example during a replica set election or after a dropped connection. Change events keep streaming meanwhile. Setting it to `0s` retries on the next streamed change.").
					Default(defaultIncSnapshotRetryCooldown.String()),
			).
				Description("Configures chunked snapshotting that runs alongside change streaming. With `"+fieldIncSnapshotEnabled+"` every collection is read this way on the first start; the other settings also govern the reads a `"+replication.SnapshotSignalType+"` signal requests through `"+fieldSignalCollection+"`, which work in every snapshot mode.").
				Version("4.116.0").
				Advanced(),
			service.NewStringField(fieldSignalCollection).
				Description("A collection in `"+fieldClientDatabase+"` to watch for signals, documents that control the input while it runs. Each signal has a `type` and a `data` field: `"+replication.LogSignalType+"` logs `data.message`, and `"+replication.SnapshotSignalType+"` reads the collections named in `data.collections` in `"+fieldIncSnapshot+"."+fieldIncSnapshotChunkSize+"` chunks alongside streaming, for example `{\"type\": \""+replication.SnapshotSignalType+"\", \"data\": {\"collections\": [\"orders\"]}}`, in every snapshot mode: `"+fieldIncSnapshot+"."+fieldIncSnapshotEnabled+"` is not required. Signal inserts are also emitted as regular messages with the `collection` metadata set to this collection, so filter them out downstream if they are not wanted. The input fails to start if this collection is also listed in `"+fieldCollections+"`.").
				ShortDescription("A collection watched for signal documents that control the input at runtime.").
				Optional().
				Version("4.116.0"),
			service.NewStringAnnotatedEnumField(fieldDocumentMode, map[string]string{
				"update_lookup":       "In this mode insert, replace and update operations have the full document emitted and deletes only have the _id field populated. Documents updates lookup the full document. This corresponds to the updateLookup option, see the https://www.mongodb.com/docs/manual/changeStreams/#std-label-change-streams-updateLookup[MongoDB documentation^] for more information.",
				"pre_and_post_images": "Uses pre and post image collection to emit the full documents for update and delete operations. To use and configure this mode see the setup steps in the https://www.mongodb.com/docs/manual/changeStreams/#change-streams-with-document-pre--and-post-images[MongoDB documentation^].",
				"partial_update": `In this mode update operations only have a description of the update operation, which follows the following schema:
      {
        "_id": <document_id>,
        "operations": [
          # type == set means that the value was updated like so:
          # root.foo."bar.baz" = "world"
          {"path": ["foo", "bar.baz"], "type": "set", "value":"world"},
          # type == unset means that the value was deleted like so:
          # root.qux = deleted()
          {"path": ["qux"], "type": "unset", "value": null},
          # type == truncatedArray means that the array at that path was truncated to value number of elements
          # root.array = this.array.slice(2)
          {"path": ["array"], "type": "truncatedArray", "value": 2}
        ]
      }
      `,
			}).
				Description("The mode in which MongoDB emits document changes to Redpanda Connect, specifically updates and deletes.").
				Default("update_lookup").
				Advanced(),
			service.NewStringAnnotatedEnumField(fieldJSONMarshalMode, map[string]string{
				marshalModeCanonical: "A string format that emphasizes type preservation at the expense of readability and interoperability. " +
					"That is, conversion from canonical to BSON will generally preserve type information except in certain specific cases. ",
				marshalModeRelaxed: "A string format that emphasizes readability and interoperability at the expense of type preservation." +
					"That is, conversion from relaxed format to BSON can lose type information.",
			}).
				Description("Controls the format used to convert a message from BSON to JSON when it is received by Redpanda Connect. In both modes, `Decimal128` values are emitted as plain decimal strings, such as `\"19.90\"`, not as `$numberDecimal` objects. `NaN` and `Infinity` values keep the object form, such as `{\"$numberDecimal\": \"NaN\"}`.").
				Default(marshalModeCanonical).
				Advanced(),
			service.NewStringField(fieldClientAppName).
				Description("The client application name.").
				Default("benthos").
				Advanced(),
			service.NewAutoRetryNacksToggleField(),
		)
}

func init() {
	service.MustRegisterBatchInput("mongodb_cdc", spec(), newMongoCDC)
}

func newMongoCDC(conf *service.ParsedConfig, res *service.Resources) (i service.BatchInput, err error) {
	if err := license.CheckRunningEnterprise(res); err != nil {
		return nil, err
	}
	cdc := &mongoCDC{
		readChan:          make(chan mongoBatch),
		errorChan:         make(chan error, 1),
		logger:            res.Logger(),
		metrics:           res.Metrics(),
		collectionSchemas: make(map[string]*cachedSchema),
	}
	// Before the url is parsed, which opens any tlsCAFile it names, so that a
	// url with TLS options reports the conflict with the tls block.
	if cdc.tlsConf, err = tlsConfigFromParsed(conf); err != nil {
		return
	}
	if cdc.cc, err = mongodb.ClientConfigFromParsed(conf, res.Logger()); err != nil {
		return
	}
	if cdc.collections, err = conf.FieldStringList(fieldCollections); err != nil {
		return
	}
	if len(cdc.collections) == 0 {
		return nil, errors.New("at least one collection must be specified")
	}
	// Remove duplicates. In the collection scope, a duplicate opens a second
	// stream on the collection. In both scopes, the snapshot reads it twice.
	seen := make(map[string]bool, len(cdc.collections))
	cdc.collections = slices.DeleteFunc(cdc.collections, func(c string) bool {
		dup := seen[c]
		seen[c] = true
		return dup
	})
	var streamScope string
	if streamScope, err = conf.FieldString(fieldStreamScope); err != nil {
		return
	}
	cdc.collectionScope = streamScope == streamScopeCollection
	var snapshotEnabled bool
	if snapshotEnabled, err = conf.FieldBool(fieldStreamSnapshot); err != nil {
		return
	}
	if snapshotEnabled {
		if cdc.snapshotParallelism, err = conf.FieldInt(fieldSnapshotParallelism); err != nil {
			return
		}
		cdc.snapshotSemaphore = semaphore.NewWeighted(int64(cdc.snapshotParallelism))
	}
	if cdc.useAutoBucketSnapshots, err = conf.FieldBool(fieldBucketSharding); err != nil {
		return
	}
	if cdc.readBatchSize, err = conf.FieldInt(fieldReadBatchSize); err != nil {
		return
	}
	// The merge trusts an empty batch to show that the stream read the
	// oplog to its end. With a batchSize of 0, the first batch after a
	// resume is sent without a read.
	if cdc.collectionScope && cdc.readBatchSize < 1 {
		return nil, fmt.Errorf("field %s must be greater or equal to 1 with %s: %s", fieldReadBatchSize, fieldStreamScope, streamScopeCollection)
	}
	if cdc.streamMaxWait, err = conf.FieldDuration(fieldReadMaxWait); err != nil {
		return
	}
	var documentMode string
	if documentMode, err = conf.FieldString(fieldDocumentMode); err != nil {
		return
	}
	switch documentMode {
	case "update_lookup":
		cdc.docMode = documentModeUpdateLookup
	case "pre_and_post_images":
		cdc.docMode = documentModePreAndPostImage
	case "partial_update":
		cdc.docMode = documentModePartialUpdate
	default:
		return nil, fmt.Errorf("unknown document_mode value: %s", documentMode)
	}
	marshalMode, err := conf.FieldString(fieldJSONMarshalMode)
	if err != nil {
		return nil, err
	}
	cdc.marshalCanonical = marshalMode == marshalModeCanonical
	var cacheKey, cacheName string
	var checkpointInterval time.Duration
	if cacheName, err = conf.FieldString(fieldCheckpointCache); err != nil {
		return
	}
	if !res.HasCache(cacheName) {
		return nil, fmt.Errorf("unknown `%s` %s", fieldCheckpointCache, cacheName)
	}
	if cacheKey, err = conf.FieldString(fieldCheckpointKey); err != nil {
		return
	}
	if checkpointInterval, err = conf.FieldDuration(fieldCheckpointInterval); err != nil {
		return
	}
	cdc.position = &positionStore{
		logger: res.Logger(),
		tokens: &checkpointCache{cacheEntry{
			resources: res,
			cacheName: cacheName,
			cacheKey:  cacheKey,
		}},
	}
	if checkpointInterval.Seconds() > 0 {
		cdc.position.deferWrites = true
		cdc.checkpointFlusher = asyncroutine.NewPeriodicWithContext(checkpointInterval, func(ctx context.Context) {
			if err := cdc.position.flush(ctx); err != nil {
				res.Logger().Warnf("unable to store checkpoints in cache: %v", err)
			}
		})
	}

	if cdc.checkpointLimit, err = conf.FieldInt(fieldCheckpointLimit); err != nil {
		return
	}
	if cdc.position.writeTimeout, err = conf.FieldDuration(fieldCheckpointWriteTimeout); err != nil {
		return
	}
	if cdc.position.writeTimeout <= 0 {
		// These writes run on a context detached from the read loop's, so a
		// non-positive bound would not mean "unbounded" but "already expired",
		// silently dropping the post-snapshot checkpoint and the unresumable clear.
		return nil, fmt.Errorf("field %s must be greater than zero", fieldCheckpointWriteTimeout)
	}
	if cdc.onUnresumablePosition, err = conf.FieldString(fieldOnUnresumablePosition); err != nil {
		return
	}
	if err = cdc.parseIncrementalSnapshot(conf, snapshotEnabled, cacheName); err != nil {
		return
	}

	return service.AutoRetryNacksBatchedToggled(conf, cdc)
}

// parseIncrementalSnapshot reads incremental_snapshot and the signal
// collection.
func (m *mongoCDC) parseIncrementalSnapshot(conf *service.ParsedConfig, snapshotEnabled bool, cacheName string) error {
	inc := conf.Namespace(fieldIncSnapshot)
	enabled, err := inc.FieldBool(fieldIncSnapshotEnabled)
	if err != nil {
		return err
	}
	if conf.Contains(fieldSignalCollection) {
		if m.signalCollection, err = conf.FieldString(fieldSignalCollection); err != nil {
			return err
		}
		if slices.Contains(m.collections, m.signalCollection) {
			return fmt.Errorf("field %s must not name one of the streamed collections: its inserts are read as signals", fieldSignalCollection)
		}
	}
	key, err := inc.FieldString(fieldIncSnapshotKey)
	if err != nil {
		return err
	}
	if key == "" {
		key = m.position.tokens.cacheKey + incSnapshotKeySuffix
	}
	if key == m.position.tokens.cacheKey {
		return fmt.Errorf("field %s.%s must differ from %s: the stream position and the snapshot progress are stored separately", fieldIncSnapshot, fieldIncSnapshotKey, fieldCheckpointKey)
	}
	// Needed when disabled too, to discard stale progress.
	m.position.progress = &incStateCache{cacheEntry{resources: m.position.tokens.resources, cacheName: cacheName, cacheKey: key}}

	if enabled {
		if snapshotEnabled {
			return fmt.Errorf("%s and %s.%s are mutually exclusive snapshot modes, only one can be enabled", fieldStreamSnapshot, fieldIncSnapshot, fieldIncSnapshotEnabled)
		}
		m.incremental = true
	}
	if !m.readsIncrementally() {
		return nil
	}
	// The chunk settings govern every incremental read: the first-start read
	// of every collection with enabled, and the reads a snapshot-execute
	// signal requests in any mode.
	if m.incChunkSize, err = inc.FieldInt(fieldIncSnapshotChunkSize); err != nil {
		return err
	}
	if m.incChunkSize < 1 {
		return fmt.Errorf("field %s.%s must be greater or equal to 1", fieldIncSnapshot, fieldIncSnapshotChunkSize)
	}
	if m.incChunkSize > m.checkpointLimit {
		// A chunk is tracked as one batch, and a batch larger than the free
		// capacity waits for everything in flight to be acknowledged, so
		// every chunk would stall streaming until the pipeline drained.
		return fmt.Errorf("field %s.%s (%d) must not exceed %s (%d): a chunk is in flight as a whole, so a larger one stalls streaming until every message before it is acknowledged; raise %s with it", fieldIncSnapshot, fieldIncSnapshotChunkSize, m.incChunkSize, fieldCheckpointLimit, m.checkpointLimit, fieldCheckpointLimit)
	}
	if m.incRetryCooldown, err = inc.FieldDuration(fieldIncSnapshotRetryCool); err != nil {
		return err
	}
	if m.incRetryCooldown < 0 {
		return fmt.Errorf("field %s.%s must not be negative", fieldIncSnapshot, fieldIncSnapshotRetryCool)
	}
	return nil
}

// readsSnapshot reports whether a snapshot, blocking (stream_snapshot) or
// incremental, reads existing documents: only then can a lost or uncertain
// stream position be recovered without skipping changes.
func (m *mongoCDC) readsSnapshot() bool {
	return m.snapshotParallelism > 0 || m.incremental
}

// readsIncrementally reports whether each connection runs an incremental
// snapshot: with incremental_snapshot.enabled it reads every collection on
// the first start, and with a signal collection it reads the collections
// snapshot-execute signals name, in whichever snapshot mode. Only then is
// the progress under incremental_snapshot.checkpoint_cache_key kept current.
func (m *mongoCDC) readsIncrementally() bool {
	return m.incremental || m.signalCollection != ""
}

type mongoBatch struct {
	documents service.MessageBatch
	ackFn     service.AckFunc
}

type documentMode int

const (
	documentModePreAndPostImage documentMode = iota
	documentModeUpdateLookup
	documentModePartialUpdate
)

type mongoCDC struct {
	cc *mongodb.ClientConfig
	// tlsConf is the tls block, or nil when it is disabled.
	tlsConf *tls.Config
	// client and db are established lazily on Connect so that any credentials
	// are resolved fresh on every (re)connection attempt.
	client      *mongo.Client
	db          *mongo.Database
	collections []string
	// collectionScope is set by stream_scope: collection. The input then
	// merges one change stream per collection instead of opening one on the
	// database, sizes its connection pool for those streams, and refuses a
	// sharded cluster.
	collectionScope bool
	// poolWarning logs once that maxPoolSize is too small for
	// collectionScope. Each reconnect can build a new client.
	poolWarning sync.Once
	logger      *service.Logger
	metrics     *service.Metrics

	shutsig   *shutdown.Signaller
	readChan  chan mongoBatch
	errorChan chan error

	readBatchSize    int
	streamMaxWait    time.Duration
	docMode          documentMode
	marshalCanonical bool

	snapshotParallelism    int // if > 0 then enabled
	snapshotSemaphore      *semaphore.Weighted
	useAutoBucketSnapshots bool

	// position holds the stream position that the next start resumes from,
	// and the incremental snapshot progress that belongs to it.
	position              *positionStore
	checkpointFlusher     *asyncroutine.Periodic
	checkpointLimit       int
	onUnresumablePosition string

	collectionSchemas   map[string]*cachedSchema
	collectionSchemasMu sync.RWMutex

	// incremental is incremental_snapshot.enabled. It excludes
	// stream_snapshot, so snapshotParallelism is 0 with it; use
	// readsSnapshot to ask whether either kind of snapshot is configured.
	// The chunk settings are parsed whenever readsIncrementally holds, so a
	// signal collection carries them without incremental being set.
	incremental      bool
	incChunkSize     int
	incRetryCooldown time.Duration
	signalCollection string
}

// streamPosition is what a tracked batch checkpoints once it and everything
// before it is acknowledged: the stream's resume token, and with incremental
// snapshots the coordinator's progress at the time the batch was tracked.
type streamPosition struct {
	token    bson.Raw
	incState []byte
}

// positionStore holds the position that the input resumes from: the resume
// token of the change stream, and the incremental snapshot progress that
// belongs to it. The read loop, the acknowledgements and the end of the
// snapshot record a position in it, and it writes that position to the
// checkpoint cache.
//
// It keeps two rules for every writer:
//
//   - The cache gets the progress before the token: refer to storeLocked.
//   - A position from a superseded epoch is dropped: refer to epoch.
type positionStore struct {
	logger *service.Logger
	// tokens and progress are the two entries in the checkpoint cache.
	// newMongoCDC always sets progress. A test can leave it nil, and then
	// no progress is stored.
	tokens   *checkpointCache
	progress *incStateCache
	// deferWrites is set when a periodic flusher writes the position, which
	// is when checkpoint_interval is above zero. commitPosition then only
	// records the position.
	deferWrites bool
	// writeTimeout is checkpoint_write_timeout. It bounds the writes that
	// run on a context detached from the caller's: the post-snapshot store
	// and clear.
	writeTimeout time.Duration

	// mu guards every field below. It is held during the cache writes too,
	// so the cache gets the positions in the order they were recorded.
	mu sync.Mutex
	// token is the position to store next. It is nil when there is none.
	token bson.Raw
	// storedToken is the token that the cache last accepted. flush uses it
	// to not write the same token twice. It is not derivable from token:
	// with deferWrites, token moves with each ack and the cache does not.
	storedToken bson.Raw
	// epoch identifies the generation of positions that token belongs to.
	//
	// The epoch exists because acks outlive the goroutine that produced them: the
	// framework can resolve a batch at any later moment, including after the
	// stored position has been abandoned (a reconnect loading a different
	// checkpoint, or the recovery clearing an unresumable one). Writing such a
	// token back would resurrect a position the input has deliberately moved off
	// - fatal for ChangeStreamHistoryLost, where every token at or before the
	// lost position is equally gone. Each ack captures the epoch it was created
	// under and is discarded if the epoch has since moved on.
	epoch uint64
	// recoveries counts how many times in a row an unresumable position has
	// been cleared without the change stream advancing afterwards.
	recoveries int
	// incState is the snapshot progress to store with token, and
	// storedIncState what the cache last accepted. incState is nil while
	// there is nothing new to store.
	incState       []byte
	storedIncState []byte
}

// commitPosition records pos as the position to store next. Without a
// periodic flusher nothing else stores it, so commitPosition then also writes
// it to the cache. A nil incState leaves the recorded progress as it was.
//
// epoch is the checkpoint generation the caller captured when its token was
// produced. A token from a superseded generation is dropped silently: it is not
// an error, just a late ack for a position the input no longer intends to resume
// from.
//
// Accepting a live-generation token here is also what resets the consecutive
// unresumable-recovery counter, and this is the only place that may reset it.
// Every caller is in the streaming phase - the post-batch token from the poll
// loop, or a streamed batch's ack - so acceptance proves the change stream opened
// and advanced past whatever position the last recovery landed on, which is
// exactly the livelock's absence. Snapshot completion deliberately does not
// qualify: it goes through storeSnapshotCheckpoint, not through here, because
// resetting on it would defeat the breaker entirely - every pass of the
// re-snapshot loop completes a snapshot, so the count could never reach its
// limit. The reset is not conditional on the cache write below succeeding: a
// failed write costs a re-run, but the stream still advanced, which is the thing
// being counted.
func (p *positionStore) commitPosition(ctx context.Context, epoch uint64, pos streamPosition) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch != p.epoch {
		return nil
	}
	p.recoveries = 0
	p.token = pos.token
	if pos.incState != nil {
		p.incState = pos.incState
	}
	if p.deferWrites {
		return nil
	}
	return p.storeLocked(ctx, true)
}

// flush writes the position to the cache when its token changed since the
// last write. It writes changed progress also without a token change. The
// periodic flusher of checkpoint_interval calls it.
func (p *positionStore) flush(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.storeLocked(ctx, false)
}

// save writes the position to the cache, changed or not. It is the last write
// of a connection.
func (p *positionStore) save(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.storeLocked(ctx, true)
}

// storeLocked writes the position to the cache: the progress, then the token.
// Each write of the position goes through it, so that order holds for all of
// them. rewrite also writes a token that the cache already holds.
func (p *positionStore) storeLocked(ctx context.Context, rewrite bool) error {
	writeToken := p.token != nil && (rewrite || !bytes.Equal(p.token, p.storedToken))
	// The progress goes first. A token stored ahead of its progress could
	// checkpoint past a snapshot-execute signal whose request the stored
	// progress does not yet hold, losing it for good. The reverse order only
	// costs a re-read chunk or a replayed change.
	//
	// Unchanged progress is written again with each token, so a
	// checkpoint_cache with a TTL expires both together. Otherwise the
	// token, kept fresh by every write, could outlive the progress: the next
	// start would count every collection as read, skipping those a stalled
	// backfill had not reached, and reading none that was added to
	// collections since.
	if p.progress != nil && p.incState != nil && (writeToken || !bytes.Equal(p.incState, p.storedIncState)) {
		if err := p.progress.Store(ctx, p.incState); err != nil {
			return fmt.Errorf("storing incremental snapshot progress: %w", err)
		}
		p.storedIncState = p.incState
	}
	if !writeToken {
		return nil
	}
	if err := p.tokens.Store(ctx, p.token); err != nil {
		return err
	}
	p.storedToken = p.token
	return nil
}

// beginTokenEpoch abandons every position currently in flight and installs
// token as the position this generation starts from, returning the new epoch.
// Callers pass the token they intend to resume from, or nil to start with no
// position at all. A token must be the one the cache holds: flush does not
// write it again until it changes.
func (p *positionStore) beginTokenEpoch(token bson.Raw) uint64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.beginTokenEpochLocked(token)
}

// beginTokenEpochLocked is beginTokenEpoch for callers already holding mu,
// letting them compose the epoch bump with other state changes in one
// critical section.
func (p *positionStore) beginTokenEpochLocked(token bson.Raw) uint64 {
	p.token = token
	// The cache can have changed outside the store, for example by the delete
	// of a corrupt checkpoint in Connect.
	p.storedToken = token
	p.incState = nil
	// A start can remove the progress entry, so the first progress of each
	// generation is always written.
	p.storedIncState = nil
	p.epoch++
	return p.epoch
}

// beginRecoveryEpoch counts one more clear of an unresumable position and
// opens a new epoch with no position. It returns the count, and false when
// the count is at maxConsecutiveUnresumableRecoveries: the epoch is then not
// opened, and the caller must keep the stored position.
func (p *positionStore) beginRecoveryEpoch() (recoveries int, ok bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.recoveries++
	if p.recoveries >= maxConsecutiveUnresumableRecoveries {
		// Pinned at the limit so a wedged input's counter cannot grow without
		// bound across reconnects. Only proven stream progress clears it, in
		// commitPosition.
		p.recoveries = maxConsecutiveUnresumableRecoveries
		return p.recoveries, false
	}
	// Open the new epoch inside the same critical section as the counter
	// increment: a live-epoch ack landing between the two would reset the
	// breaker without genuine progress. After the bump every in-flight ack is
	// stale and is dropped instead.
	p.beginTokenEpochLocked(nil)
	return p.recoveries, true
}

// clear deletes the stored position and its progress, so that the next start
// finds no position. A delete that fails gives only a warning: the input is
// already failing over, and a checkpoint left behind self-heals on the next
// failure rather than changing what this run reports.
//
// The deletes run on a detached, bounded context rather than ctx: the
// caller's ctx is cancelled on every shutdown path, and a shutdown racing the
// failure would otherwise leave the dead checkpoint in place, wedging the
// input for one more start. Nothing here is on the happy path, so the bounded
// wait cannot slow an ordinary shutdown.
func (p *positionStore) clear(ctx context.Context) {
	p.mu.Lock()
	defer p.mu.Unlock()
	// The timeout starts after the lock, so a slow flush that holds the lock
	// does not use up the time of the deletes.
	deleteCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.writeTimeout)
	defer cancel()
	// The cache does not hold it after the delete, so flush must write the
	// same token again.
	p.storedToken = nil
	if err := p.tokens.Delete(deleteCtx); err != nil {
		p.logger.Warnf("unable to clear the unresumable checkpoint: %v", err)
	}
	if p.progress != nil {
		// Housekeeping only: with no stream position stored the next start
		// ignores any progress and reads every collection again.
		if err := p.progress.Delete(deleteCtx); err != nil {
			p.logger.Warnf("unable to clear the incremental snapshot progress: %v", err)
		}
	}
}

type cachedSchema struct {
	schema any      // serialised Common Schema (from ToAny())
	keys   []string // sorted top-level field names for key-set fingerprinting
}

// clientOptions configures every client this input builds: the initial
// connection and the post-snapshot credential refresh. One function for both
// keeps them from drifting. In stream_scope: collection, it also sizes the
// connection pool.
func (m *mongoCDC) clientOptions(o *options.ClientOptions) {
	bsonOpts := clientBSONOptions
	o.SetBSONOptions(&bsonOpts)
	if m.tlsConf != nil {
		o.SetTLSConfig(m.tlsConf)
	}
	if !m.collectionScope {
		return
	}
	// Each change stream holds a pooled connection while it waits for
	// changes: one for each collection, and one for the signal collection
	// when it is set. The snapshot readers and poolHeadroom need more. So the
	// driver default of 100 stalls the merge from about 90 collections.
	streams := len(m.collections)
	if m.signalCollection != "" {
		streams++
	}
	need := uint64(streams + m.snapshotParallelism + poolHeadroom)
	switch {
	case o.MaxPoolSize == nil:
		o.SetMaxPoolSize(max(need, driverDefaultMaxPoolSize))
	case *o.MaxPoolSize == 0:
		// No limit.
	case *o.MaxPoolSize < need:
		// A maxPoolSize in the URL wins. The streams then queue for
		// connections, which shows only as latency, so warn.
		m.poolWarning.Do(func() {
			m.logger.Warnf("maxPoolSize %d is below the %d connections that `%s: %s` needs for %d collections, so change events will be delayed", *o.MaxPoolSize, need, fieldStreamScope, streamScopeCollection, len(m.collections))
		})
	}
}

func (m *mongoCDC) Connect(ctx context.Context) error {
	if m.shutsig != nil {
		m.shutsig.TriggerSoftStop()
		select {
		case <-m.shutsig.HasStoppedChan():
		case <-ctx.Done():
			return ctx.Err()
		}
		m.shutsig = nil
		select {
		case err := <-m.errorChan:
			// ReadBatch's select may have taken the goroutine-stopped case
			// instead of this error, so log it here: otherwise the reason the
			// previous connection died is lost.
			m.logger.Warnf("Reconnecting after stream failure: %v", err)
		default:
		}
	}
	// Reset schema cache on reconnect so stale schemas from a previous
	// connection don't persist if collections were changed in between.
	m.collectionSchemasMu.Lock()
	m.collectionSchemas = make(map[string]*cachedSchema)
	m.collectionSchemasMu.Unlock()
	if m.client != nil {
		if m.cc.AssumesRole() {
			_ = m.client.Disconnect(ctx)
			m.client = nil
		} else if err := m.client.Ping(ctx, nil); err != nil {
			_ = m.client.Disconnect(ctx)
			m.client = nil
		}
	}
	if m.client == nil {
		client, db, err := m.cc.Connect(ctx, m.clientOptions)
		if err != nil {
			return fmt.Errorf("unable to connect to mongo: %w", err)
		}
		m.client, m.db = client, db
	}
	if err := m.client.Ping(ctx, nil); err != nil {
		return fmt.Errorf("unable to ping mongodb: %w", err)
	}
	r := m.db.RunCommand(ctx, bson.M{"buildInfo": 1})
	if r.Err() != nil {
		return fmt.Errorf("failure to determine mongodb version: %w", r.Err())
	}
	var buildInfo bson.M
	if err := r.Decode(&buildInfo); err != nil {
		return fmt.Errorf("failure to decode mongodb version: %w", r.Err())
	}
	versionStr, ok := buildInfo["version"].(string)
	if !ok {
		return errors.New("unable to determine mongodb version")
	}
	version, err := semver.NewVersion(versionStr)
	if err != nil {
		return fmt.Errorf("unable to parse mongodb version: %w", err)
	}
	if version.Major() < 4 {
		return fmt.Errorf("`mongodc_cdc` requires MongoDB version 4 or higher - current version: %v", version.String())
	}
	resumeToken, err := m.position.tokens.Load(ctx)
	if err != nil {
		if !errors.Is(err, errCorruptCheckpoint) {
			return fmt.Errorf("unable to load checkpoints from cache: %w", err)
		}
		// Undecodable bytes cannot become decodable on a retry, so retrying the
		// load would wedge the input exactly as an unresumable token used to. A
		// corrupt entry is an unresumable position by another route, so it goes
		// through the same policy: without a snapshot to re-run, clearing it
		// silently skips every change since the stored position, which the
		// operator must opt into; and repeated clears without stream progress
		// trip the same breaker rather than churning forever.
		plan, recoveries := m.planUnresumableRecovery()
		switch plan {
		case unresumableRecoveryRefuseGap:
			return fmt.Errorf("the stored checkpoint cannot be decoded and neither `stream_snapshot` nor `incremental_snapshot.enabled` is enabled, so clearing it would restart streaming from the current oplog position and silently skip every change since the stored position; set `on_unresumable_position: reset` to opt into skipping them, or repair or delete the checkpoint cache entry: %w", err)
		case unresumableRecoveryRefuseChurn:
			return fmt.Errorf("the stored checkpoint cannot be decoded and has been cleared %d times in a row without the change stream ever advancing in between; refusing to clear it again - repair or delete the checkpoint cache entry, then restart the pipeline: %w", recoveries, err)
		}
		m.logger.Warnf("Stored checkpoint is corrupt, clearing it to start over: %v", err)
		if derr := m.position.tokens.Delete(ctx); derr != nil {
			return fmt.Errorf("unable to clear the corrupt checkpoint: %w", derr)
		}
		resumeToken = nil
	}
	var incResume *incrementalsnapshot.State
	if m.readsIncrementally() {
		if incResume, resumeToken, err = m.loadIncSnapshotState(ctx, resumeToken); err != nil {
			return err
		}
	} else if err := m.discardIncSnapshotProgress(ctx); err != nil {
		return err
	}
	// Open this connection's checkpoint generation, abandoning any token still in
	// flight from a previous one: those belong to a position this connection is
	// not resuming from, and the loaded checkpoint is the only start position that
	// counts now. resumeToken is used locally from here on, since acks can
	// advance the store's token once the stream is running.
	tokenEpoch := m.position.beginTokenEpoch(resumeToken)
	// Set the stream start when starting fresh to be the current oplog end time.
	r = m.db.RunCommand(ctx, bson.M{"hello": 1})
	if r.Err() != nil {
		return fmt.Errorf("unable to determine replication info (is your mongodb instance running as a replication set?): %w", r.Err())
	}
	var helloReply bson.M
	if err := r.Decode(&helloReply); err != nil {
		return fmt.Errorf("unable to decode replication info: %w", err)
	}
	// Through mongos, the post-batch token of an empty poll is the lowest
	// position of the shards, not an oplog entry the stream read:
	// https://github.com/mongodb/mongo/blob/5393ef6c933e57093d11f704e611195301a967dd/src/mongo/s/query/async_results_merger.cpp#L263-L278
	// A shard can still hold an event at that cluster time, so the merge
	// could release the events of other collections before it.
	if m.collectionScope && helloReply["msg"] == "isdbgrid" {
		return fmt.Errorf("`%s: %s` does not support a sharded cluster (mongos), use `%s: %s`", fieldStreamScope, streamScopeCollection, fieldStreamScope, streamScopeDatabase)
	}
	ts, hasTS := bsonGetPath(helloReply, "lastWrite", "majorityOpTime", "ts").(bson.Timestamp)
	// Capture the current change stream position as a resume token when a
	// snapshot is about to run, because only a token can be persisted to the
	// checkpoint cache once that snapshot completes - the oplog timestamp
	// cannot. Sharded clusters (mongos) report no oplog timestamp at all, so
	// there the token is fetched regardless as the only usable start position.
	// Otherwise the oplog timestamp positions the stream as before, and nothing
	// needs a token: without a snapshot there is nothing to checkpoint early,
	// and when a checkpoint already exists the stream resumes from it.
	var initialResumeToken bson.Raw = nil
	if resumeToken == nil && (m.readsSnapshot() || !hasTS) {
		token, err := m.getCurrentResumeToken(ctx)
		switch {
		case err == nil:
			initialResumeToken = token
		case !hasTS:
			return fmt.Errorf("unable to compute stream start position: %w (%s)", err, helloReply.String())
		default:
			// Replica sets before 4.0.7 may not report a post-batch resume
			// token. The oplog timestamp still positions this run, but there is
			// nothing storable, so the post-snapshot checkpoint is skipped and
			// a failure re-runs the snapshot as before.
			m.logger.Debugf("unable to capture a pre-snapshot resume token, a completed snapshot will not be checkpointed: %v", err)
		}
	}
	// snapshotTime is the operation_time of the blocking snapshot reads. Without an oplog time (always on mongos),
	// it is the cluster time of the token that the stream starts from, so it is not zero.
	snapshotTime := ts
	blockingSnapshot := m.snapshotParallelism > 0 && !m.incremental
	if !hasTS && initialResumeToken != nil && blockingSnapshot {
		if tokenTS, err := resumeTokenTimestamp(initialResumeToken); err != nil {
			// A Warn, not an error: only the operation_time of the snapshot reads depends on it.
			m.logger.Warnf("Unable to read the stream start from its resume token, so snapshot reads have a zero operation_time: %v", err)
		} else {
			snapshotTime = tokenTS
		}
	}
	// Tier 1: pre-fetch $jsonSchema validators for all watched collections
	// during Connect() so the stream goroutine is not delayed.
	for _, coll := range m.collections {
		s, keys, err := fetchCollectionSchema(ctx, m.db, coll)
		if err != nil {
			m.logger.Warnf("Failed to fetch $jsonSchema for collection %s: %v", coll, err)
			continue
		}
		if s != nil {
			m.collectionSchemasMu.Lock()
			m.collectionSchemas[coll] = &cachedSchema{schema: s, keys: keys}
			m.collectionSchemasMu.Unlock()
		}
	}

	// start is the resume token the change stream opens from: the checkpoint
	// token, else the token captured above. Nil starts the stream at the
	// operation after the majority committed oplog time (ts).
	// Read the local resumeToken, not the one in m.position: acks advance
	// that one while the stream runs.
	start := resumeToken
	if start == nil {
		start = initialResumeToken
	}

	var incRun *incSnapshotRun
	if m.readsIncrementally() {
		// Without incremental_snapshot.enabled, incResume marks every
		// collection read, so the run queues nothing until a signal asks: on
		// a first start the blocking snapshot, if any, covers the collections.
		if incRun, err = newIncSnapshotRun(m.db, m.collections, m.incChunkSize, m.incRetryCooldown, incResume, m.logger, m.metrics); err != nil {
			return fmt.Errorf("unable to set up the incremental snapshot: %w", err)
		}
		// The chunk reads must see every write the stream skips: refer to
		// incSnapshotDeps.Prepare. Without a token the stream starts after
		// the majority optime, so it skips no write a majority read misses.
		if start != nil {
			at, err := resumeTokenTimestamp(start)
			if err != nil {
				// A Warn, not an error: a token format this code cannot read would then stop the input on each
				// connect. Without the wait, a chunk can miss a write that the stream also skips.
				m.logger.Warnf("Unable to read the stream start from its resume token, so the incremental snapshot does not wait for the majority snapshot to reach it. A chunk can miss a write that is not majority committed yet: %v", err)
			} else {
				incRun.deps.streamStart = at
			}
		}
	}

	shutsig := shutdown.NewSignaller()
	m.shutsig = shutsig
	go func() {
		// Defers run LIFO: TriggerHasStopped must be registered first so it
		// fires only after the flusher has fully stopped — Connect's reconnect
		// path waits on HasStoppedChan and then calls Start() on the same
		// Periodic, which is unsynchronized and must never overlap a Stop()
		// still in flight (an overlapped Start no-ops, leaving the flusher
		// dead for the new connection).
		defer shutsig.TriggerHasStopped()
		ctx, cancel := shutsig.SoftStopCtx(context.Background())
		defer cancel()
		if m.checkpointFlusher != nil {
			m.checkpointFlusher.Start()
			defer m.checkpointFlusher.Stop()
		}

		opts := options.ChangeStream().
			SetBatchSize(int32(m.readBatchSize)).
			SetMaxAwaitTime(m.streamMaxWait)
		switch m.docMode {
		case documentModePreAndPostImage:
			opts = opts.SetFullDocument(options.Required)
			if version.Major() >= 6 {
				opts = opts.SetFullDocumentBeforeChange(options.Required)
			}
		case documentModeUpdateLookup:
			opts = opts.SetFullDocument(options.UpdateLookup)
		case documentModePartialUpdate:
			if version.Compare(semver.MustParse("6.1.0")) >= 0 {
				opts = opts.SetShowExpandedEvents(true)
			}
		}
		var from streamStart
		if start != nil {
			// This used to carry a TODO about the resume token being invalidated by a
			// collection drop or rename. Measured against a mongo:7 replica set, that
			// does not happen to the stream this input opens: the watch is
			// database-level (m.db.Watch below), and a database-level stream is not
			// invalidated by a collection being dropped or renamed - the change
			// arrives as an ordinary `drop`/`rename` event, which the event switch
			// skips, and the stream carries on. Resuming from a token captured before
			// either operation is accepted by the server and simply replays it.
			// Dropping the whole database does end the stream, but the `invalidate`
			// event is filtered out by the ns.coll $match, so the cursor just closes
			// and the next connection resumes from the last position, again
			// successfully. See TestIntegrationMongoCDCCollectionDropAndRename.
			// With stream_scope: collection, collectionChangeStream reopens a
			// stream that a drop or rename invalidates.
			from.after = start
		} else {
			// If there are no writes between snapshot and streaming, we want to skip the last
			// document that will be read in the snapshot.
			nextTS := nextTimestamp(ts)
			from.at = &nextTS
		}
		cp := checkpoint.NewCapped[streamPosition](int64(m.checkpointLimit))
		if resumeToken == nil && !m.incremental {
			g, gctx := errgroup.WithContext(ctx)
			for _, name := range m.collections {
				coll := m.db.Collection(name)
				g.Go(func() error { return m.readSnapshot(gctx, coll, snapshotTime, cp) })
			}
			if err := g.Wait(); err != nil {
				select {
				case m.errorChan <- fmt.Errorf("error reading MongoDB snapshot: %w", err):
				default:
				}
				return
			}
			// CONTRIBUTING §5.4.1: checkpoint as soon as the snapshot completes
			// rather than waiting for the first streamed message, so that a
			// restart resumes the stream instead of re-running the snapshot.
			if !m.position.storeSnapshotCheckpoint(ctx, tokenEpoch, cp, initialResumeToken) {
				return
			}
			if m.snapshotParallelism > 0 && m.cc.AssumesRole() {
				// The snapshot can run for a large fraction (or all) of the STS
				// session duration, since progress within the snapshot is not
				// checkpointed. Rebuild the client here so the change-stream
				// phase starts with freshly resolved credentials rather than a
				// session that may have already expired or be about to.
				m.logger.Debugf("Snapshot complete, refreshing IAM credentials before streaming")
				_ = m.client.Disconnect(ctx)
				client, db, err := m.cc.Connect(ctx, m.clientOptions)
				if err != nil {
					select {
					case m.errorChan <- fmt.Errorf("error refreshing MongoDB credentials after snapshot: %w", err):
					default:
					}
					return
				}
				m.client, m.db = client, db
				// With stream_snapshot and a signal collection the run was
				// built over the client just disconnected: point its chunk
				// reads at the new one. Safe here, as the run is only used
				// on this goroutine.
				if incRun != nil {
					incRun.deps.db = db
				}
			}
		}
		if err := m.watchStream(ctx, tokenEpoch, cp, opts, from, incRun); err != nil {
			if isUnresumableTokenError(err) {
				m.recoverFromUnresumablePosition(ctx, err)
			}
			select {
			case m.errorChan <- fmt.Errorf("error watching MongoDB change stream: %w", err):
			default:
			}
		}
		func() {
			// Save the resume token before the background fiber finishes.
			ctx, cancel := shutsig.HardStopCtx(context.Background())
			defer cancel()
			if err := m.position.save(ctx); err != nil {
				m.logger.Warnf("unable to store checkpoint before stopping `mongodb_cdc`: %v", err)
			}
		}()
	}()
	return nil
}

// defaultCheckpointWriteTimeout is the default for checkpoint_write_timeout,
// which bounds the checkpoint writes that run on a detached context - the
// post-snapshot store and the unresumable-checkpoint clear - mirroring the
// bounded terminal save: a shutdown that raced either of them should not be
// extended indefinitely by a slow cache.
const defaultCheckpointWriteTimeout = 10 * time.Second

// snapshotAckPollInterval is how often the post-snapshot checkpoint waits for
// the snapshot batches still in flight to be acknowledged.
const snapshotAckPollInterval = 100 * time.Millisecond

// pendingTracker reports how many tracked batches are yet to be resolved. It is
// satisfied by *checkpoint.Capped.
type pendingTracker interface {
	Pending() int64
}

// storeSnapshotCheckpoint waits for every snapshot batch tracked by cp to be
// resolved downstream and then persists the pre-snapshot stream position. It
// returns false only when ctx was cancelled while acks were still outstanding
// (the caller should then stop, whether or not there was a token to store). A
// cancellation that arrives after the final ack does not discard the checkpoint:
// the snapshot completed, and persisting it is exactly what lets the next start
// resume the stream instead of re-running it.
//
// Contract: only call this after the snapshot errgroup returned nil, which
// guarantees every tracked batch was delivered to the framework (all
// resolve-without-delivery paths return errors).
//
// The ack gate is a correctness requirement, not an optimisation, and it runs
// whether or not there is a token to store - it guards two distinct invariants:
//
//   - Persisting the pre-snapshot position while part of the snapshot is still
//     in flight would let a restart load the checkpoint, skip the snapshot
//     entirely, and silently lose the undelivered tail. Re-running the snapshot
//     is the safe failure mode.
//   - The streaming phase tracks its batches in the same cp as the snapshot, so
//     starting it while snapshot slots are unresolved lets a stream batch resolve
//     ahead of an earlier snapshot batch. The checkpointer's resolve then copies
//     the stream payload onto the preceding node (`newNode.prev.payload =
//     newNode.payload`), so the snapshot slot inherits the stream token; when it
//     later resolves as the head its ack is handed a token it never tracked and
//     trips its own "unexpected resume token for snapshot batch" guard - a
//     spurious error, plus the commit that token should have produced is lost.
//     The wait keeps the two phases from ever sharing cp concurrently, which is
//     why a nil token skips only the store below and never this gate.
//
// Waiting here is safe because every snapshot batch has already been handed to
// the framework and their acks arrive independently of this goroutine; if they
// never arrive the pipeline is already wedged, and shutdown still exits through
// the ctx case.
//
// token is nil when no resume token could be captured for this run, in which
// case nothing is stored and behaviour degrades to re-running the snapshot after
// a failure - never to a checkpoint that cannot be resumed from.
//
// epoch is the checkpoint generation this snapshot belongs to. Waiting for acks
// can take arbitrarily long, so the generation may be superseded in the meantime;
// the position is then no longer the one to resume from and is not stored.
func (p *positionStore) storeSnapshotCheckpoint(ctx context.Context, epoch uint64, cp pendingTracker, token bson.Raw) bool {
	// Pending() == 0 genuinely means "every snapshot batch was acked" here:
	// this method only runs after g.Wait() returned nil, and every path that
	// resolves a slot without delivering its batch (the send select's
	// cancellation branches) returns a non-nil error, making the gate
	// unreachable. So a completed count may be trusted even when ctx has been
	// cancelled in the meantime; only outstanding acks at cancellation force
	// giving up, in which case the snapshot re-runs (the safe failure mode).
	for cp.Pending() > 0 {
		select {
		case <-ctx.Done():
			if cp.Pending() > 0 {
				return false
			}
		case <-time.After(snapshotAckPollInterval):
		}
	}
	if token == nil {
		// Nothing storable for this run, but the gate above still had to be
		// passed before streaming may begin.
		return true
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if epoch != p.epoch {
		// The generation moved on while acks were outstanding, so this position is
		// no longer the one to resume from. Returning true still lets the caller
		// continue to the streaming phase; it is the connection's failure handling,
		// not this write, that decides what happens next.
		return true
	}
	p.token = token
	// The write uses a detached context so a shutdown arriving after the last
	// ack still persists the completed snapshot. No progress is recorded in
	// this generation yet, so only the token is written.
	storeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), p.writeTimeout)
	defer cancel()
	if err := p.storeLocked(storeCtx, true); err != nil {
		// A failed write only means the snapshot may run again, so warn and
		// carry on as every other checkpoint store in this file does.
		p.logger.Warnf("unable to store post-snapshot checkpoint in cache: %v", err)
	}
	return true
}

// unresumableRecoveryPlan is what recovery decided to do about a stream position
// the server proved permanently dead.
type unresumableRecoveryPlan int

const (
	// unresumableRecoveryClear drops the checkpoint so the next Connect starts over.
	unresumableRecoveryClear unresumableRecoveryPlan = iota
	// unresumableRecoveryRefuseGap keeps the checkpoint because clearing it would
	// silently skip every change since the lost position and the operator has not
	// opted into that.
	unresumableRecoveryRefuseGap
	// unresumableRecoveryRefuseChurn keeps the checkpoint because clearing it has
	// stopped producing progress: the snapshot is outliving the oplog window.
	unresumableRecoveryRefuseChurn
)

// planUnresumableRecovery decides what to do about a dead position and, when the
// answer is to clear it, opens a new token epoch. With a snapshot to re-run,
// m.position also counts the recovery, and refuses at its limit. It returns
// the plan and the consecutive-recovery count it was decided on.
//
// The gap refusal is checked before the counter so that a configuration which
// never clears cannot accumulate a count at all: the two refusals are different
// failures and should not be able to report each other's reason.
func (m *mongoCDC) planUnresumableRecovery() (unresumableRecoveryPlan, int) {
	if !m.readsSnapshot() {
		if m.onUnresumablePosition == onUnresumablePositionFail {
			return unresumableRecoveryRefuseGap, 0
		}
		// `reset` promises the checkpoint is always cleared, and the churn
		// breaker counts snapshot re-runs - a livelock that cannot exist when
		// no snapshot runs - so the counter does not apply here.
		m.position.beginTokenEpoch(nil)
		return unresumableRecoveryClear, 0
	}
	recoveries, ok := m.position.beginRecoveryEpoch()
	if !ok {
		return unresumableRecoveryRefuseChurn, recoveries
	}
	return unresumableRecoveryClear, recoveries
}

// Distinct sentinels for the two refusals, so ReadBatch surfaces a reason the
// operator can act on rather than the generic stream failure.
var (
	errUnresumableGapRefused   = errors.New("the stored stream position can no longer be resumed from and `stream_snapshot` is disabled, so recovering would skip every change since that position; set `on_unresumable_position: reset` to opt into skipping them, or enable `stream_snapshot` so recovery can re-run the snapshot instead")
	errUnresumableChurnRefused = errors.New("the stored stream position has aged out of the oplog repeatedly without the change stream ever advancing, so re-running the snapshot is not making progress")
)

// recoverFromUnresumablePosition responds to a stream position that `cause`
// proved to be permanently dead. Ordinarily it drops the position so the next
// Connect starts over instead of retrying the same one forever, but there are two
// situations where starting over is the wrong answer and it refuses, leaving the
// checkpoint in place so the input fails on this and every later reconnect. A
// loud, explained stop is better than either silent data loss or invisible churn.
//
// What "starting over" costs depends on the configuration:
//
//   - With stream_snapshot enabled the snapshot re-runs, which is at-least-once:
//     it can duplicate rows already delivered, but it cannot lose any. This is the
//     ordinary path - unless it has already happened
//     maxConsecutiveUnresumableRecoveries times with no stream progress in
//     between, which means the snapshot is outliving the oplog window and each
//     re-run is only setting up the next failure.
//   - With stream_snapshot disabled there is no snapshot to re-run, so streaming
//     would restart from the current oplog position and every change between the
//     lost position and now would be skipped. Nothing between the two was
//     recoverable by any means once the position died, but the gap is still a gap,
//     so on_unresumable_position decides: `fail` (the default) keeps the
//     checkpoint and stops, `reset` opts into the skip.
//
// Opening a new epoch (rather than just nil-ing the token) is what makes a clear
// stick. Acks outlive the goroutine that produced them, and every token tracked
// by this connection is at or before the dead position - fatally so for
// ChangeStreamHistoryLost, where the oplog's capped FIFO has discarded that whole
// prefix - so a late ack writing one back would restore an equally dead
// checkpoint. The epoch bump invalidates all of them at once, and covers the
// direct cache write an ack performs when checkpoint_interval is 0.
func (m *mongoCDC) recoverFromUnresumablePosition(ctx context.Context, cause error) {
	plan, recoveries := m.planUnresumableRecovery()
	if plan != unresumableRecoveryClear {
		var err error
		switch plan {
		case unresumableRecoveryRefuseGap:
			m.logger.Errorf("Change stream position is no longer resumable and `stream_snapshot` is disabled, so there is no snapshot to recover with. Clearing the checkpoint would restart streaming from the current oplog position and silently skip every change since the lost position, so it is being kept for inspection and the input will fail until this is resolved. To opt into skipping those changes set `on_unresumable_position: reset`; to recover without losing anything enable `stream_snapshot`: %v", cause)
			err = fmt.Errorf("%w: %w", errUnresumableGapRefused, cause)
		case unresumableRecoveryRefuseChurn:
			m.logger.Errorf("Change stream position has aged out of the oplog %d times in a row without the change stream ever advancing in between, which means the snapshot is very likely taking longer than the oplog window: each re-run only produces another position that is already dead. Refusing to clear the checkpoint again - it is kept in place so the input stops churning, and it will now fail on every reconnect. Remediation: grow the oplog window (`replSetResizeOplog`), or shorten the snapshot by narrowing `collections`, raising `snapshot_parallelism` or tuning `read_batch_size`, or - when using `aws` role assumption - make sure `session_duration` covers the whole snapshot. Then restart the pipeline (this refusal is remembered per process) or delete the checkpoint cache entry to trigger recovery immediately: %v", recoveries, cause)
			err = fmt.Errorf("%w (%d consecutive recoveries): %w", errUnresumableChurnRefused, recoveries, cause)
		}
		// The buffer holds one error and the caller sends the generic stream failure
		// straight after this returns, so seeding it here is what puts the
		// actionable reason in front of the operator.
		select {
		case m.errorChan <- err:
		default:
		}
		return
	}
	if !m.readsSnapshot() {
		m.logger.Warnf("Change stream position is no longer resumable and no snapshot is enabled; clearing the checkpoint and restarting from the current oplog position — changes since the lost position will be skipped: %v", cause)
	} else {
		m.logger.Warnf("Change stream position is no longer resumable, clearing the checkpoint to re-run the snapshot: %v", cause)
	}
	// The epoch was already opened atomically with the counter increment in
	// planUnresumableRecovery, so every ack in flight at decision time is
	// already stale here.
	m.position.clear(ctx)
}

// discardIncSnapshotProgress removes progress an earlier incremental run left
// behind. Without a run (neither incremental_snapshot.enabled nor a signal
// collection) nothing keeps it current while the stream position moves on, so
// a later switch back would otherwise resume a read against a position it no
// longer belongs to.
func (m *mongoCDC) discardIncSnapshotProgress(ctx context.Context) error {
	if m.position.progress == nil {
		return nil
	}
	b, err := m.position.progress.get(ctx)
	if err != nil {
		return fmt.Errorf("unable to check for incremental snapshot progress: %w", err)
	}
	if b == nil {
		return nil
	}
	m.logger.Infof("Discarding the incremental snapshot progress stored under %s: only %s.%s: true or %s keeps it current", m.position.progress.cacheKey, fieldIncSnapshot, fieldIncSnapshotEnabled, fieldSignalCollection)
	if err := m.position.progress.Delete(ctx); err != nil {
		return fmt.Errorf("unable to discard incremental snapshot progress: %w", err)
	}
	return nil
}

// loadIncSnapshotState returns the snapshot progress to resume, alongside the
// stream position to resume it with.
//
// Progress is only meaningful against the stream position it was recorded
// with. Without a position the stream starts afresh and any stored progress
// is removed: with incremental_snapshot.enabled every collection is read
// again, and otherwise every collection counts as read, since the blocking
// snapshot (if any) covers them, and only a signal queues one. A position
// without progress is a pipeline that ran before incremental reads were
// enabled, with or without stream_snapshot, so every configured collection
// is marked done; a signal reads one again.
//
// Without incremental_snapshot.enabled a collection the progress does not
// know, one added to collections since it was stored, is marked read too:
// only a signal reads in that mode, and the run would otherwise queue it.
//
// Undecodable progress is cleared and the stream resumes from its position,
// which loses nothing: with incremental_snapshot.enabled every configured
// collection is read again, and otherwise every collection counts as read,
// so a read a signal had requested is dropped rather than widened to every
// collection. The token is kept: clearing it would restart the stream from
// now, skipping every delete since the stored position, which no re-read can
// recover. Repeated clears trip the same breaker as a corrupt checkpoint.
func (m *mongoCDC) loadIncSnapshotState(ctx context.Context, resumeToken bson.Raw) (*incrementalsnapshot.State, bson.Raw, error) {
	if resumeToken == nil {
		// Stale progress must not survive to pair with the position this
		// start stores: the post-snapshot checkpoint writes the token on its
		// own, so a crash right after it would otherwise resume a read that
		// belongs to a position long gone.
		stale, err := m.position.progress.get(ctx)
		if err != nil {
			return nil, nil, fmt.Errorf("unable to check for incremental snapshot progress: %w", err)
		}
		if stale != nil {
			m.logger.Infof("Discarding the incremental snapshot progress stored under %s: there is no stream position it belongs to", m.position.progress.cacheKey)
			if err := m.position.progress.Delete(ctx); err != nil {
				return nil, nil, fmt.Errorf("unable to discard incremental snapshot progress: %w", err)
			}
		}
		if m.incremental {
			return nil, nil, nil
		}
		return m.collectionsReadState(), nil, nil
	}

	state, err := m.position.progress.Load(ctx)
	if errors.Is(err, errCorruptCheckpoint) {
		if plan, recoveries := m.planUnresumableRecovery(); plan == unresumableRecoveryRefuseChurn {
			return nil, nil, fmt.Errorf("the stored incremental snapshot progress cannot be decoded and has been cleared %d times in a row without the change stream ever advancing in between; refusing to clear it again - repair or delete the checkpoint cache entries, then restart the pipeline: %w", recoveries, err)
		}
		if m.incremental {
			m.logger.Warnf("Stored incremental snapshot progress is corrupt, clearing it to read every collection again while the stream resumes: %v", err)
		} else {
			m.logger.Warnf("Stored incremental snapshot progress is corrupt, clearing it while the stream resumes; a read a signal requested is dropped and must be requested again: %v", err)
		}
		if derr := m.position.progress.Delete(ctx); derr != nil {
			return nil, nil, fmt.Errorf("unable to clear the corrupt incremental snapshot progress: %w", derr)
		}
		if m.incremental {
			// No progress with a position queues every configured collection.
			return nil, resumeToken, nil
		}
		return m.collectionsReadState(), resumeToken, nil
	}
	if err != nil {
		return nil, nil, fmt.Errorf("unable to load incremental snapshot progress from cache: %w", err)
	}
	if state == nil {
		m.logger.Infof("Resuming a stream with no incremental snapshot progress, treating every configured collection as already read")
		state = m.collectionsReadState()
	}
	if !m.incremental {
		m.markUnknownCollectionsRead(state)
	}
	return state, resumeToken, nil
}

// markUnknownCollectionsRead adds every configured collection the progress
// does not cover to its read set, so the run does not queue it. One queued or
// being read is left alone: that is a read a signal requested.
//
// Only for runs without incremental_snapshot.enabled, where nothing is read
// until a signal asks: with it, a collection added to collections since the
// progress was stored is meant to be read on the next start.
func (m *mongoCDC) markUnknownCollectionsRead(state *incrementalsnapshot.State) {
	var added []string
	for _, c := range m.collections {
		table := incrementalsnapshot.TableID{Schema: m.db.Name(), Table: c}
		if slices.Contains(state.Tables, table) || slices.Contains(state.RemainingTables, table) {
			continue
		}
		if state.CurrentTable != nil && *state.CurrentTable == table {
			continue
		}
		state.Tables = append(state.Tables, table)
		added = append(added, c)
	}
	if len(added) > 0 {
		m.logger.Infof("Treating collections %v, which the stored incremental snapshot progress does not cover, as already read: only a %s signal reads a collection without %s.%s", added, replication.SnapshotSignalType, fieldIncSnapshot, fieldIncSnapshotEnabled)
	}
}

// collectionsReadState is the progress of a run that has every configured
// collection read and nothing queued, so only a signal makes it read one.
func (m *mongoCDC) collectionsReadState() *incrementalsnapshot.State {
	state := &incrementalsnapshot.State{Version: incrementalsnapshot.CurrentStateVersion}
	for _, c := range m.collections {
		state.Tables = append(state.Tables, incrementalsnapshot.TableID{Schema: m.db.Name(), Table: c})
	}
	return state
}

func (m *mongoCDC) readSnapshot(
	ctx context.Context,
	coll *mongo.Collection,
	snapshotTime bson.Timestamp,
	cp *checkpoint.Capped[streamPosition],
) (err error) {
	if m.snapshotParallelism == 0 {
		return nil
	}
	if m.snapshotParallelism > 1 {
		return m.readParallelSnapshot(ctx, coll, snapshotTime, cp)
	} else {
		return m.readSnapshotRange(ctx, coll, snapshotTime, cp, bson.MinKey{}, bson.MaxKey{})
	}
}

func getCollectionSize(ctx context.Context, collection *mongo.Collection) (int64, error) {
	cmd := bson.M{"collStats": collection.Name()}
	var result bson.M
	if err := collection.Database().RunCommand(ctx, cmd).Decode(&result); err != nil {
		return 0, fmt.Errorf("error estimating collection size: %w", err)
	}
	size, err := bloblang.ValueAsInt64(result["size"])
	if err != nil {
		return 0, fmt.Errorf("unable to extract collection size: %w", err)
	}
	return size, nil
}

func (m *mongoCDC) getParallelRanges(ctx context.Context, coll *mongo.Collection) ([][2]any, error) {
	if m.useAutoBucketSnapshots {
		return m.autoBuckets(ctx, coll)
	}
	return m.computeSplitPoints(ctx, coll)
}

func (m *mongoCDC) computeSplitPoints(ctx context.Context, coll *mongo.Collection) ([][2]any, error) {
	size, err := getCollectionSize(ctx, coll)
	if err != nil {
		return nil, err
	}
	chunkSize := max(int(size)/m.snapshotParallelism, 16*humanize.MiByte)
	command := bson.D{
		{Key: "splitVector", Value: fmt.Sprintf("%s.%s", m.db.Name(), coll.Name())},
		{Key: "keyPattern", Value: bson.D{{Key: "_id", Value: 1}}},
		{Key: "min", Value: bson.D{{Key: "_id", Value: bson.MinKey{}}}},
		{Key: "max", Value: bson.D{{Key: "_id", Value: bson.MaxKey{}}}},
		{Key: "maxChunkSizeBytes", Value: chunkSize},
	}
	var result bson.M
	if err := m.db.RunCommand(ctx, command).Decode(&result); err != nil {
		return nil, err
	}
	splitKeys, ok := result["splitKeys"].(bson.A)
	if !ok {
		return nil, fmt.Errorf("unexpected splitVector result format: %s", result.String())
	}
	var prev any = bson.MinKey{}
	ranges := [][2]any{}
	for i := range splitKeys {
		v, ok := splitKeys[i].(bson.M)
		if !ok {
			return nil, fmt.Errorf("unexpected splitVector range result format: %s", result.String())
		}
		id := v["_id"]
		ranges = append(ranges, [2]any{prev, id})
		prev = id
	}
	ranges = append(ranges, [2]any{prev, bson.MaxKey{}})
	return ranges, nil
}

func (m *mongoCDC) autoBuckets(ctx context.Context, coll *mongo.Collection) ([][2]any, error) {
	pipeline := mongo.Pipeline{
		bson.D{{
			Key: "$bucketAuto",
			Value: bson.D{
				{Key: "groupBy", Value: "$_id"},
				{Key: "buckets", Value: m.snapshotParallelism},
			},
		}},
	}
	opts := options.Aggregate().SetAllowDiskUse(true)
	cursor, err := coll.Aggregate(ctx, pipeline, opts)
	if err != nil {
		return nil, fmt.Errorf("unable to compute buckets: %w", err)
	}
	ranges := [][2]any{}
	for cursor.Next(ctx) {
		var bucket bson.M
		if err := cursor.Decode(&bucket); err != nil {
			return nil, fmt.Errorf("unable to extract bucket: %w", err)
		}

		ranges = append(ranges, [2]any{
			bsonGetPath(bucket, "_id", "min"),
			bsonGetPath(bucket, "_id", "max"),
		})
	}
	if err := cursor.Err(); err != nil {
		return nil, fmt.Errorf("unable to read buckets results: %w", err)
	}
	if len(ranges) == 0 {
		return [][2]any{{bson.MinKey{}, bson.MaxKey{}}}, nil
	}
	ranges[0][0] = bson.MinKey{}
	ranges[len(ranges)-1][1] = bson.MaxKey{}
	return ranges, nil
}

func (m *mongoCDC) readParallelSnapshot(
	ctx context.Context,
	coll *mongo.Collection,
	snapshotTime bson.Timestamp,
	cp *checkpoint.Capped[streamPosition],
) error {
	begin := time.Now()
	ranges, err := m.getParallelRanges(ctx, coll)
	if err != nil {
		m.logger.Warnf("unable to determine split points for queries over %s, falling back to sequential scan due to: %v", coll.Name(), err)
		return m.readSnapshotRange(ctx, coll, snapshotTime, cp, bson.MinKey{}, bson.MaxKey{})
	}
	m.logger.Debugf("determined collection split points in %v", time.Since(begin))
	g, ctx := errgroup.WithContext(ctx)
	for _, r := range ranges {
		minKey := r[0]
		maxKey := r[1]
		g.Go(func() error {
			return m.readSnapshotRange(ctx, coll, snapshotTime, cp, minKey, maxKey)
		})
	}
	return g.Wait()
}

func (m *mongoCDC) readSnapshotRange(
	ctx context.Context,
	coll *mongo.Collection,
	snapshotTime bson.Timestamp,
	cp *checkpoint.Capped[streamPosition],
	start, end any,
) error {
	if err := m.snapshotSemaphore.Acquire(ctx, 1); err != nil {
		return err
	}
	defer m.snapshotSemaphore.Release(1)
	cursor, err := coll.Find(ctx, bson.D{
		{
			Key: "_id",
			Value: bson.D{
				{Key: "$gte", Value: start},
				{Key: "$lt", Value: end},
			},
		},
	}, options.Find().SetBatchSize(int32(m.readBatchSize)))
	if err != nil {
		return fmt.Errorf("reading snapshot: %w", err)
	}
	cursor.SetBatchSize(int32(m.readBatchSize))
	defer cursor.Close(ctx)
	var mb service.MessageBatch
	for cursor.Next(ctx) {
		var doc bson.M
		if err := cursor.Decode(&doc); err != nil {
			return fmt.Errorf("unable to decode document: %w", err)
		}
		msg, err := m.newMongoDBCDCMessage(doc, "read", coll.Name(), snapshotTime, false)
		if err != nil {
			return fmt.Errorf("unable to create message from document: %w", err)
		}
		mb = append(mb, msg)
		if cursor.RemainingBatchLength() == 0 {
			resolve, err := cp.Track(ctx, streamPosition{}, int64(len(mb)))
			if err != nil {
				return fmt.Errorf("unable to create batch: %w", err)
			}
			// The error argument is ignored on purpose: with
			// `auto_replay_nacks: false` a nacked snapshot batch resolves its
			// slot by design (the documented opt-in to dropping failed
			// batches), which also lets the post-snapshot checkpoint proceed.
			// The drop scope is that batch, per the framework contract.
			b := mongoBatch{mb, func(context.Context, error) error {
				pos := resolve()
				if pos != nil && pos.token != nil {
					return fmt.Errorf("unexpected resume token for snapshot batch: %s", pos.token.String())
				}
				return nil
			}}
			select {
			case m.readChan <- b:
			case <-ctx.Done():
				// Fail the snapshot rather than resolving the slot of a batch
				// nobody received: a resolved slot would let the post-snapshot
				// checkpoint be written for a snapshot that was never fully
				// delivered, and a restart would then skip it.
				return ctx.Err()
			case <-m.shutsig.SoftStopChan():
				_ = b.ackFn(ctx, nil)
				return context.Canceled
			}
			mb = nil
		}
	}
	if err := cursor.Err(); err != nil {
		return fmt.Errorf("reading snapshot: %w", err)
	}
	return nil
}

// getCurrentResumeToken opens a short-lived change stream over the watched
// collections and returns a resume token for the current end of the stream:
// either the post-batch resume token of an empty poll, or the token of an event
// the poll happened to deliver. This works on any deployment that supports
// change streams: sharded clusters, where it is the only available start
// position, and replica sets, where servers report a post-batch resume token
// from 4.0.7 onwards. Older servers return no token and this returns an error.
func (m *mongoCDC) getCurrentResumeToken(ctx context.Context) (bson.Raw, error) {
	stream, err := m.openChangeStream(
		ctx,
		"",
		options.ChangeStream().
			SetBatchSize(int32(0)).
			SetMaxAwaitTime(0*time.Millisecond),
		streamStart{},
	)
	if err != nil {
		return nil, err
	}
	defer func() {
		// Don't leave the server-side cursor dangling: this stream is only used
		// to read a position, the streaming phase opens its own.
		_ = stream.Close(ctx)
	}()
	if stream.TryNext(ctx) {
		// A batchSize of 0 only empties the *first* batch: TryNext still issues
		// one getMore, which the server answers with its default batch size, so
		// a collection being written to can hand us an event here. The driver's
		// cached token is now that event's _id, and resuming after it never
		// delivers the event itself - this short-lived stream is discarded.
		//
		// With a snapshot about to run that is fine: adopting the token makes
		// the event pre-snapshot data by definition, and the snapshot scan -
		// which only starts once this call returns, and reads the collection's
		// current state rather than an as-of-`ts` view - captures its effect,
		// so at-least-once holds. Without a snapshot nothing covers the event,
		// so returning its token would silently skip a change; error instead,
		// which the sharded no-snapshot caller turns into a retried Connect
		// failure - loud and recoverable rather than silently lossy.
		if !m.readsSnapshot() {
			return nil, errors.New("unable to determine start position prior to streaming: the change stream returned an event while capturing the start position and no snapshot is configured to cover it; retrying, or enable `stream_snapshot` or `incremental_snapshot.enabled` to make first starts robust on busy clusters")
		}
		m.logger.Debugf("change stream returned an event while capturing the start position, adopting its resume token as the pre-snapshot position")
	}
	if rt := stream.ResumeToken(); rt != nil {
		// The driver hands back a token aliasing the cursor's batch buffer, so
		// copy it before the stream is closed.
		return bson.Raw(slices.Clone([]byte(rt))), nil
	}
	return nil, errors.New("unable to determine start position prior to snapshot phase")
}

// watchStream opens the change stream at from, reads it with readFromStream
// until that returns, then closes it.
func (m *mongoCDC) watchStream(ctx context.Context, epoch uint64, cp *checkpoint.Capped[streamPosition], opts *options.ChangeStreamOptionsBuilder, from streamStart, run *incSnapshotRun) error {
	stream, err := m.openChangeStream(ctx, m.signalCollection, opts, from)
	if err != nil {
		// Tagged with errOpeningChangeStream so the recovery classifier can tell
		// a rejected start position from a mid-stream failure. The sentinel's
		// text is the message prefix this has always carried.
		return fmt.Errorf("%w: %w", errOpeningChangeStream, err)
	}
	defer func() {
		// A merged stream polls its collections until it is closed, and each
		// stream holds a server-side cursor. ctx can already be done here.
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), m.streamMaxWait+changeStreamCloseMargin)
		defer cancel()
		if err := stream.Close(closeCtx); err != nil {
			m.logger.Debugf("Unable to close the change stream: %v", err)
		}
	}()
	return m.readFromStream(ctx, stream, epoch, cp, run)
}

// readFromStream streams changes until the stream fails or ctx ends. epoch is the
// checkpoint generation every position it records belongs to; it is captured once
// for the whole run rather than per batch, because the generation can only change
// in Connect (before this is called) or in the unresumable-token recovery (after
// it returns), so every token this run produces shares one generation. Acks
// carrying it can still be resolved much later, which is exactly when the check
// earns its keep.
//
// run is the connection's incremental snapshot, nil when there is none. Its
// chunks are emitted from this goroutine, between change events, into the same
// tracker, so acknowledgements resolve in stream order.
//
// stream is open, and the caller closes it. A test passes a stream that needs
// no server.
func (m *mongoCDC) readFromStream(ctx context.Context, stream inputStream, epoch uint64, cp *checkpoint.Capped[streamPosition], run *incSnapshotRun) error {
	if run != nil {
		// After the stream opens, so nothing the first chunk read misses can
		// predate the stream's start.
		if err := run.start(ctx); err != nil {
			return fmt.Errorf("starting incremental snapshot: %w", err)
		}
	}

	// currentState is the snapshot progress to checkpoint with a batch tracked
	// now.
	currentState := func() ([]byte, error) {
		if run == nil {
			return nil, nil
		}
		return run.state()
	}
	// send tracks batch at pos and hands it downstream, reporting whether it
	// was received.
	send := func(batch service.MessageBatch, pos streamPosition) error {
		resolve, err := cp.Track(ctx, pos, int64(len(batch)))
		if err != nil {
			return err
		}
		// Nacks resolve like acks: they are replayed by auto_replay_nacks
		// (the default), and disabling that is a documented opt-in to DROP
		// rejected messages, so the checkpoint must advance past them
		// rather than pin the shared tracker (which would block cp.Track
		// at checkpoint_limit and stall the input permanently) - the same
		// contract the snapshot ack path follows.
		ackFn := func(ctx context.Context, ackErr error) error {
			if ackErr != nil {
				m.logger.Warnf("Advancing past a batch rejected downstream: auto_replay_nacks is disabled, so the rejected messages are dropped by contract: %v", ackErr)
			}
			pos := resolve()
			if pos == nil || pos.token == nil {
				return nil
			}
			// This can run long after the stream died, so the epoch decides
			// whether the position is still one the input wants to resume from.
			return m.position.commitPosition(ctx, epoch, *pos)
		}
		select {
		case m.readChan <- mongoBatch{batch, ackFn}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-m.shutsig.SoftStopChan():
			return context.Canceled
		}
	}
	// The driver's token aliases its batch buffer, and a tracked one outlives
	// the batch.
	token := func() bson.Raw { return bson.Raw(slices.Clone([]byte(stream.ResumeToken()))) }

	var mb service.MessageBatch
	// preState is the progress before the latest advance, which is what the
	// stream changes buffered so far may checkpoint. A released chunk moves the
	// coordinator's progress past itself before emit runs, so changes tracked
	// ahead of the chunk carrying that progress could checkpoint it unread.
	var preState []byte
	emit := func(rows []incrementalsnapshot.Row) error {
		if len(mb) > 0 {
			if err := send(mb, streamPosition{token: token(), incState: preState}); err != nil {
				return err
			}
			mb = nil
		}
		if len(rows) == 0 {
			// A queue change: the progress rides on the next tracked batch or
			// heartbeat checkpoint, both of which read it fresh.
			return nil
		}
		state, err := run.state()
		if err != nil {
			return err
		}
		chunk := make(service.MessageBatch, 0, len(rows))
		for _, row := range rows {
			msg, err := m.newMongoDBCDCMessage(bson.M(row.Data), "read", row.Table.Table, run.lastHigh, false)
			if err != nil {
				return fmt.Errorf("unable to create message from snapshot document: %w", err)
			}
			chunk = append(chunk, msg)
		}
		return send(chunk, streamPosition{token: token(), incState: state})
	}
	advance := func(pos bson.Timestamp) error {
		if run == nil {
			return nil
		}
		var err error
		if preState, err = run.state(); err != nil {
			return err
		}
		return run.advance(ctx, pos, emit)
	}

	var loopErr error
	// You'd think that this would be the same as just calling stream.Next(ctx), but surprise! It's not
	// They do something funky where they apply another timeout they probably shouldn't be applying,
	// so work around that by doing the polling loop for the next record ourselves.
	next := func() bool {
		for {
			if stream.TryNext(ctx) {
				return true
			}
			if stream.Err() != nil || stream.Closed() {
				return false
			}
			if run != nil {
				// An empty poll's token is the stream's position, which is
				// what lets a quiet collection's chunks be released.
				if ts, err := stream.IdlePosition(); err != nil {
					m.logger.Debugf("Unable to read a position from the post-batch resume token, the incremental snapshot waits for the next change: %v", err)
				} else if err := advance(ts); err != nil {
					loopErr = err
					return false
				}
			}
			// If we have no pending batches, then we can accept this resume token as the new checkpoint, this
			// is important to advance our oplog position while the collections we're streaming don't have changes.
			// If there are batches in flight, then we just drop the resume token - we can pick up it back up
			// next time after we poll for changes.
			if cp.Pending() == 0 {
				state, err := currentState()
				if err != nil {
					loopErr = err
					return false
				}
				if err := m.position.commitPosition(ctx, epoch, streamPosition{token: token(), incState: state}); err != nil {
					m.logger.Warnf("unable to store checkpoint in cache: %v", err)
				}
			}
		}
	}
	// afterEvent advances the snapshot past the change at ct and hands the
	// batch downstream once the driver's batch is consumed.
	afterEvent := func(ct bson.Timestamp) error {
		// A change only proves the stream is through the tick before it: the
		// rest of its transaction shares ct.
		if err := advance(prevTimestamp(ct)); err != nil {
			return err
		}
		if stream.RemainingBatchLength() > 0 || len(mb) == 0 {
			return nil
		}
		state, err := currentState()
		if err != nil {
			return err
		}
		if err := send(mb, streamPosition{token: token(), incState: state}); err != nil {
			return err
		}
		mb = nil
		return nil
	}
	for next() {
		var data bson.M
		if err := decodeChangeEvent(stream.Current(), &data); err != nil {
			return fmt.Errorf("unable to decode document: %w", err)
		}
		opType, ok := data["operationType"].(string)
		if !ok {
			return fmt.Errorf("unable to extract operation type from change string, got: %s", data)
		}
		if coll, _ := bsonGetPath(data, "ns", "coll").(string); m.signalCollection != "" && coll == m.signalCollection {
			// Only an insert is a signal, and it is then emitted like any other
			// insert, as postgres_cdc and aws_dynamodb_cdc do. An update or
			// delete of a signal document requests nothing and is dropped.
			if opType != "insert" {
				ct, ok := data["clusterTime"].(bson.Timestamp)
				if !ok {
					return fmt.Errorf("unable to extract optime from change stream, got: %T", data["clusterTime"])
				}
				if err := afterEvent(ct); err != nil {
					return err
				}
				continue
			}
			m.handleSignal(stream.Current(), run)
		}
		var doc any
		var keyOnly bool // true when doc is documentKey-only or synthetic partial update
		switch opType {
		case "update":
			if m.docMode == documentModePartialUpdate {
				key, ok := data["documentKey"].(bson.M)
				if !ok {
					return fmt.Errorf("missing document key in update, got: %s", data)
				}
				desc, ok := data["updateDescription"].(bson.M)
				if !ok {
					return fmt.Errorf("missing description in update, got: %s", data)
				}
				paths, _ := desc["disambiguatedPaths"].(bson.M)
				if paths == nil {
					paths = bson.M{}
				}
				normalizePath := func(path string) any {
					if unambiguous, ok := paths[path]; ok {
						return unambiguous
					} else {
						return strings.Split(path, ".")
					}
				}
				ops := bson.A{}
				updates, ok := desc["updatedFields"].(bson.M)
				if !ok {
					return fmt.Errorf("unexpected updatedFields in update operation: %s", data)
				}
				for k, v := range updates {
					ops = append(ops, bson.M{
						"path":  normalizePath(k),
						"type":  "set",
						"value": v,
					})
				}
				removals, ok := desc["removedFields"].(bson.A)
				if !ok {
					return fmt.Errorf("unexpected removedFields in update operation: %s", data)
				}
				for _, path := range removals {
					path, ok := path.(string)
					if !ok {
						return fmt.Errorf("unexpected removedFields element in update operation: %s", data)
					}
					ops = append(ops, bson.M{
						"path":  normalizePath(path),
						"type":  "unset",
						"value": nil,
					})
				}
				truncs, ok := desc["truncatedArrays"].(bson.A)
				if !ok {
					return fmt.Errorf("unexpected truncatedArrays in update operation: %s", data)
				}
				for _, truncated := range truncs {
					truncated, ok := truncated.(bson.M)
					if !ok {
						return fmt.Errorf("unexpected truncatedArrays element in update operation: %s", data)
					}
					path, ok := truncated["field"].(string)
					if !ok {
						return fmt.Errorf("unexpected truncatedArrays field in update operation: %s", data)
					}
					ops = append(ops, bson.M{
						"path":  normalizePath(path),
						"type":  "truncatedArray",
						"value": truncated["newSize"],
					})
				}
				key["operations"] = ops
				doc = key
				keyOnly = true // synthetic structure, don't infer schema from it
				break
			}
			fallthrough
		case "insert", "replace":
			afterDoc, afterOk := data["fullDocument"]
			if !afterOk {
				return fmt.Errorf("%s event did not have fullDocument", opType)
			}
			if afterDoc == nil {
				// In update_lookup mode, fullDocument is null when the document
				// is deleted before the post-update lookup completes. Fall back
				// to documentKey so we still emit the event.
				if opType == "update" {
					doc = data["documentKey"]
					keyOnly = true
					break
				}
				return fmt.Errorf("%s event had null fullDocument", opType)
			}
			doc = afterDoc
		case "delete":
			doc = data["fullDocumentBeforeChange"]
			if doc == nil {
				// this is when pre images are not available
				doc = data["documentKey"]
				keyOnly = true
			}
		case "invalidate":
			return errors.New("watch stream invalidated")
		default:
			// Otherwise skip the other kinds of events, but still finish the
			// driver batch: one ending on a skipped event would otherwise
			// leave the changes before it unsent, and the next empty poll
			// would checkpoint the post-batch token past them.
			// A missing clusterTime leaves the zero value, which advance
			// ignores: positions never move backwards.
			ct, _ := data["clusterTime"].(bson.Timestamp)
			if err := afterEvent(ct); err != nil {
				return err
			}
			continue
		}
		coll, ok := bsonGetPath(data, "ns", "coll").(string)
		if !ok {
			return fmt.Errorf("unable to extract collection from change stream, got: %s", data)
		}
		optime, ok := data["clusterTime"].(bson.Timestamp)
		if !ok {
			return fmt.Errorf("unable to extract optime from change stream, got: %T", data["clusterTime"])
		}
		msg, err := m.newMongoDBCDCMessage(doc, opType, coll, optime, keyOnly)
		if err != nil {
			return fmt.Errorf("unable to create message from change stream event: %w", err)
		}
		if run != nil {
			// Before the advance below, which may release the chunk: a
			// buffered copy of this document is older than this change.
			if err := run.streamedChange(coll, stream.Current().Lookup("documentKey", "_id")); err != nil {
				return fmt.Errorf("unable to read the document key of a change: %w", err)
			}
		}
		mb = append(mb, msg)
		if err := afterEvent(optime); err != nil {
			return err
		}
	}
	if loopErr != nil {
		return loopErr
	}
	return stream.Err()
}

// newMongoDBCDCMessage creates a service.Message from a BSON document with
// appropriate metadata. When keyOnly is true the document represents only a
// documentKey (e.g. a delete without pre-images) or a synthetic partial-update
// structure — schema inference is skipped and only the cached schema (if any)
// is attached.
func (m *mongoCDC) newMongoDBCDCMessage(doc any, operationType, collectionName string, opTime bson.Timestamp, keyOnly bool) (msg *service.Message, err error) {
	var b []byte
	if doc != nil {
		// Replace Decimal128 values with canonical decimal strings so the
		// emitted body matches the schema.BigDecimal value contract.
		doc = normaliseDecimal128(doc)
		b, err = bson.MarshalExtJSON(doc, m.marshalCanonical, false)
		if err != nil {
			return nil, fmt.Errorf("error marshalling bson to json: %w", err)
		}
	} else {
		b = []byte("null")
	}
	msg = service.NewMessage(b)
	msg.MetaSetMut("operation", operationType)
	msg.MetaSetMut("collection", collectionName)
	// BSON has a special timestamp type for internal MongoDB use and is not associated with the regular Date type.
	// This internal timestamp type is a 64 bit value where:
	// the most significant 32 bits are a time_t value (seconds since the Unix epoch)
	// the least significant 32 bits are an incrementing ordinal for operations within a given second.
	// This is the JSON format for a timestamp, but the normalize serialization stuff doesn't support writing
	// one at the top level.
	msg.MetaSetMut("operation_time", fmt.Sprintf(`{"$timestamp":{"t":%d,"i":%d}}`, opTime.T, opTime.I))

	// Attach schema metadata.
	if docM, ok := doc.(bson.M); ok {
		var s any
		if keyOnly {
			s = m.getCachedSchema(collectionName)
		} else {
			s = m.getOrInferCollectionSchema(collectionName, docM)
		}
		if s != nil {
			msg.MetaSetImmut("schema", service.ImmutableAny{V: s})
		}
	}
	return msg, nil
}

// getOrInferCollectionSchema returns the cached schema if the document's key
// set matches, or infers a new schema and updates the cache.
func (m *mongoCDC) getOrInferCollectionSchema(collectionName string, doc bson.M) any {
	docKeys := sortedMapKeys(doc)

	m.collectionSchemasMu.Lock()
	defer m.collectionSchemasMu.Unlock()

	if cached, ok := m.collectionSchemas[collectionName]; ok && slices.Equal(cached.keys, docKeys) {
		return cached.schema
	}

	// Cache miss or key-set mismatch — (re-)infer.
	s, keys := inferSchemaFromDocument(collectionName, doc)
	m.collectionSchemas[collectionName] = &cachedSchema{schema: s, keys: keys}
	return s
}

// getCachedSchema returns the cached schema for a collection without inference.
// Used for keyOnly documents (deletes with documentKey, partial updates).
func (m *mongoCDC) getCachedSchema(collectionName string) any {
	m.collectionSchemasMu.RLock()
	defer m.collectionSchemasMu.RUnlock()
	if cached, ok := m.collectionSchemas[collectionName]; ok {
		return cached.schema
	}
	return nil
}

func (m *mongoCDC) ReadBatch(ctx context.Context) (service.MessageBatch, service.AckFunc, error) {
	select {
	case mb := <-m.readChan:
		return mb.documents, mb.ackFn, nil
	case <-ctx.Done():
		return nil, nil, ctx.Err()
	case <-m.shutsig.HasStoppedChan():
		return nil, nil, service.ErrNotConnected
	case err := <-m.errorChan:
		return nil, nil, err
	}
}

func (m *mongoCDC) Close(ctx context.Context) error {
	// The disconnect must outlive the shutdown deadline, otherwise an expired
	// ctx makes the driver skip its endSessions handshake.
	disconnectCtx := context.WithoutCancel(ctx)
	defer func() {
		if m.client != nil {
			_ = m.client.Disconnect(disconnectCtx)
			m.client, m.db = nil, nil
		}
	}()
	if m.shutsig == nil {
		return nil
	}
	m.shutsig.TriggerSoftStop()
	ctx, cancel := m.shutsig.HasStoppedCtx(ctx)
	defer cancel()
	<-ctx.Done()
	m.shutsig.TriggerHardStop()
	<-m.shutsig.HasStoppedChan()
	return ctx.Err()
}
