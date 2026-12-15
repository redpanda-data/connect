// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	"github.com/apache/iceberg-go/catalog/rest"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"

	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/asyncroutine"
)

// CurrentIcebergVersion is the version of iceberg we use when writing.
// TODO(iceberg): When iceberg-go supports v3, add a config knob on moving to v3.
// For now we assume everything works with at least v2
const CurrentIcebergVersion = 2

// commitIDProp is a namespaced idempotency token written into a mutation
// commit's snapshot summary. iceberg-go copies any custom key in the snapshot
// props into the committed snapshot's Summary.Properties (snapshot_producers.go
// summary() does maps.Copy(summaryProps, props)), and Summary marshals/unmarshals
// through the catalog, so the token survives a table reload. On a retry after an
// ambiguous catalog response (ErrCommitStateUnknown) the committer can then look
// for the token in a reloaded snapshot: if present, the prior attempt actually
// landed server-side, so the retry returns success instead of applying the
// mutation a second time. This makes copy-on-write (Overwrite/Delete) and
// merge-on-read (RowDelta) commits safe to retry on an unknown state.
const commitIDProp = "redpanda-connect.commit-id"

// CommitInput holds data files and the schema ID they were written with.
//
// Files are inserted (appended) data files. DeleteFiles are equality-delete
// files produced for upsert/delete operations (ContentType EntryContentEqDeletes
// with EqualityFieldIDs set). When DeleteFiles is empty the commit is a pure
// append and takes the optimised AddDataFiles fast path; otherwise the changes
// are applied atomically through a RowDelta.
type CommitInput struct {
	Files       []iceberg.DataFile
	DeleteFiles []iceberg.DataFile
	SchemaID    int
}

// OverwriteInput describes a copy-on-write mutation applied as one atomic
// snapshot. Filter selects the existing rows to remove. NewReader, when
// non-nil, is a factory that builds the rows to (re)write; it is a factory
// rather than a reader because array.RecordReader is consumed once and the
// commit stage may run more than once on retry. A nil NewReader is a
// delete-only mutation (no rows written).
type OverwriteInput struct {
	Filter    iceberg.BooleanExpression
	NewReader func() (array.RecordReader, error)
	SchemaID  int
}

// CommitConfig holds configuration for the committer.
type CommitConfig struct {
	ManifestMergeEnabled bool
	// MaxSnapshotAge is commit.max_snapshot_age. Zero, the default, disables
	// expiry: the field was inert before 4.119.0, so a non-zero default would
	// start removing history from every table on upgrade, and would run
	// iceberg-go's expiry walk (quadratic in the retained snapshot count) under
	// the commit lock on tables whose operators never asked for it.
	MaxSnapshotAge time.Duration
	MaxRetries     int
	// MaintenanceInterval bounds how often the table-maintenance pass (snapshot
	// expiry and the manifest-merge property, see table_maintenance.go) may
	// run for a table: at most once per interval, after a data commit. The
	// commit.maintenance_interval field; zero or negative means
	// defaultMaintenanceInterval.
	MaintenanceInterval time.Duration
	// SkipFormatUpgrade leaves the table at its existing format version instead
	// of upgrading to v2. Set for copy-on-write, which only ever writes plain
	// data files (no v2 delete files) and so works on a v1 table — avoiding an
	// unnecessary, irreversible v1->v2 upgrade. Merge-on-read/append leave this
	// false: their equality-delete path requires v2.
	SkipFormatUpgrade bool
	// DisableCleanupOnFailure turns off every post-failed-commit file cleanup
	// this output performs (see mayRemoveWritten). It is the negation of
	// the positively-named `commit.cleanup_on_failure` config field so that the
	// Go zero value keeps cleanup ENABLED — the safe, default behaviour — for
	// every caller that constructs a CommitConfig literal.
	//
	// It exists purely as an incident escape hatch: disabling cleanup can only
	// ever leak storage (orphaned files that Iceberg orphan-file maintenance
	// reclaims), never corrupt a table, so it is always safe to flip.
	DisableCleanupOnFailure bool
	// TableProperties is the table_properties field: the table properties
	// that the output sets: a table it creates gets every key, and an
	// existing table gets the keys it does not have (stageTableProperties).
	// Nil when the field is unset. No key has the redpanda-connect. prefix or
	// is a key that iceberg-go reserves, because startup rejects them.
	TableProperties iceberg.Properties
	// ProhibitedKeys, when non-nil, is the shared set of catalog-prohibited
	// property keys the committer's stripper reads and learns into. The
	// router owns one per tableEntry so keys learned from one committer's
	// rejection persist across writer recreation (writeWithRetry closes the
	// writer on every failure) instead of costing a rejected commit per
	// generation. Nil gets a fresh, private set.
	ProhibitedKeys *prohibitedKeySet
	// Maintenance, when non-nil, is the per-table maintenance record shared
	// across committer generations (see tableMaintenanceState). Owned by the
	// router per tableEntry for the same reason as ProhibitedKeys: the pass
	// interval and the once-per-table warnings must outlive writer
	// recreation. Nil gets a fresh, private record.
	Maintenance *tableMaintenanceState
}

// minSnapshotAge is the floor for a non-zero commit.max_snapshot_age, held by
// the field's lint rule and by parseCommitConfig. Below it, another writer's
// expiry can remove a snapshot this output has not yet confirmed landed (an
// ambiguous commit is confirmed by finding its token on reload), and the rows
// would be written again.
const minSnapshotAge = time.Minute

// StaleSchemaError is returned when data was written with a schema
// that no longer matches the table's current schema.
type StaleSchemaError struct {
	WriterSchemaID  int
	CurrentSchemaID int
}

func (e *StaleSchemaError) Error() string {
	return fmt.Sprintf("stale schema: data written with schema %d but table is at schema %d",
		e.WriterSchemaID, e.CurrentSchemaID)
}

// landedState is the verdict of commitLocked on whether a commit landed in
// the table. The committer reads it to decide whether it may delete the
// files that the commit wrote. The zero value is landedUnknown, so a path
// that does not set the verdict keeps the files and never deletes them.
type landedState int

const (
	// landedUnknown: an attempt may have landed, or may still land.
	landedUnknown landedState = iota
	// landedNo: commitLocked proved that no attempt landed or can still
	// land, so nothing in the table references the files the commit wrote.
	landedNo
	// landedYes: the commit landed.
	landedYes
)

// commitResult is what commitLocked tells its callers next to the error.
type commitResult struct {
	// retried is true when more than one attempt ran, so stage may have
	// written data files that the final snapshot does not reference.
	retried bool
	// landed is the verdict on the commit. It is landedYes if and only if
	// the error is nil.
	landed landedState
}

// committer batches data file commits for a single table.
// Commits are serialized - only one commit at a time per committer.
type committer struct {
	table       *table.Table
	cfg         CommitConfig
	reloadTable func(ctx context.Context) (*table.Table, error)
	batcher     *asyncroutine.Batcher[CommitInput, struct{}]
	// stripper wraps the table's catalog at the commit boundary so that
	// property keys a catalog rejects as prohibited (learned from the
	// rejection error in commitLocked) are filtered from later attempts. It
	// is installed unconditionally and is a pass-through until a key is
	// learned. Every table the committer retains (initial, reloaded, and
	// post-commit — the latter inherits the binding from its transaction) is
	// bound to it; see NewCommitter for the rebinding choke points.
	stripper *propertyStrippingCatalog
	// writes records every data-file path written through this committer's
	// table handles (their filesystem factory is wrapped by
	// rebindTableRecording, at the same choke points as the stripper). It is
	// what makes copy-on-write orphan cleanup safe under concurrent writers:
	// cleanup only ever considers paths this committer itself authored, so
	// another process's written-but-uncommitted files are untouchable by
	// construction. Scoped per commitOverwrite call via reset-on-entry, which
	// commitMu makes race-free.
	writes *writeRecorder
	// commitMu serializes all commits and guards c.table. The batcher's
	// doCommit and the direct commitRowDelta path both take it.
	commitMu        sync.Mutex
	upgradeWarnOnce sync.Once
	// maint is the per-table maintenance record (pass interval, once-per-table
	// warnings), shared across committer generations via
	// CommitConfig.Maintenance.
	maint   *tableMaintenanceState
	metrics *opMetrics
	logger  *service.Logger
}

// NewCommitter creates a new committer for a specific table. cat must be the
// catalog tbl was loaded from (the table.CatalogIO its commits go to); the
// committer rebinds tbl — and every table reloadTable returns — onto a
// wrapper of cat so prohibited property keys can be stripped at the commit
// boundary (see propertyStrippingCatalog), and onto a recording filesystem so
// copy-on-write orphan cleanup knows exactly which data files this committer
// wrote (see writeRecorder).
func NewCommitter(tbl *table.Table, cat table.CatalogIO, cfg CommitConfig, reloadTable func(ctx context.Context) (*table.Table, error), logger *service.Logger) (*committer, error) {
	if cat == nil {
		return nil, errors.New("creating committer: catalog must not be nil")
	}
	// commitLocked dereferences reloadTable on every failure branch, so a nil
	// one would panic mid-commit rather than fail construction; reject it here
	// with a clear error. The production caller (Router.createWriter) always
	// supplies one.
	if reloadTable == nil {
		return nil, errors.New("creating committer: reloadTable must not be nil")
	}
	// Defensively clamp MaxRetries to at least 1: commitLocked makes at most
	// cfg.MaxRetries attempts, so a zero or negative value would never run a
	// single attempt and return a "committing transaction after 0 attempts"
	// error wrapping a nil cause. Config lint rejects it at startup (config.go),
	// but callers constructing a committer directly get the same safety here.
	if cfg.MaxRetries < 1 {
		cfg.MaxRetries = 1
	}
	// Callers that build a CommitConfig directly (parseCommitConfig fills the
	// field from the config) may leave MaintenanceInterval zero, which means
	// the default.
	if cfg.MaintenanceInterval <= 0 {
		cfg.MaintenanceInterval = defaultMaintenanceInterval
	}
	stripper := newPropertyStrippingCatalog(cat, cfg.ProhibitedKeys)
	writes := newWriteRecorder()
	maint := cfg.Maintenance
	if maint == nil {
		maint = newTableMaintenanceState()
	}
	c := &committer{
		table:    rebindTableRecording(tbl, stripper, writes),
		cfg:      cfg,
		stripper: stripper,
		writes:   writes,
		maint:    maint,
		logger:   logger,
	}
	// Single choke point for reloaded tables: every table handle the
	// committer adopts after a reload is rebound onto the stripper and the
	// write recorder, so retried commits keep flowing through the
	// prohibited-key filter and keep recording the data files they write.
	// (Post-commit tables inherit both bindings from their transaction.)
	c.reloadTable = func(ctx context.Context) (*table.Table, error) {
		fresh, err := reloadTable(ctx)
		if err != nil {
			return nil, err
		}
		return rebindTableRecording(fresh, stripper, writes), nil
	}

	batcher, err := asyncroutine.NewBatcher(100, c.doCommit)
	if err != nil {
		return nil, fmt.Errorf("creating batcher: %w", err)
	}
	c.batcher = batcher

	return c, nil
}

// Commit submits files for commit and waits for the result. Pure appends are
// batched for throughput. Commits that carry equality-delete files are applied
// as their own snapshot (never coalesced with other commits): merge-on-read
// equality deletes only remove rows from earlier snapshots, so merging two
// keyed batches into a single snapshot would leave same-key duplicates.
func (c *committer) Commit(ctx context.Context, input CommitInput) error {
	if len(input.DeleteFiles) > 0 {
		return c.commitOrRemove(ctx, slices.Concat(input.Files, input.DeleteFiles), func() (landedState, error) {
			return c.commitRowDeltaLocked(ctx, input)
		})
	}
	_, err := c.batcher.Submit(ctx, input)
	if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		// The batcher runs commits on its own background context, so Submit
		// returning the CALLER's context error does not stop the request:
		// still queued or mid-flight, it may yet commit these files. For the
		// caller that is an ambiguous outcome exactly like a lost commit
		// response, so mark it with the unknown-state sentinel. The sentinel
		// is for the caller's retry and log only. Never gate a deletion on
		// it: doCommit removes the files when the commit fails and
		// commitLocked proves that no attempt landed.
		return fmt.Errorf("%w: %w", rest.ErrCommitStateUnknown, err)
	}
	return err
}

// doCommit processes a batch of append-only commit inputs (the batcher path).
func (c *committer) doCommit(ctx context.Context, inputs []CommitInput) ([]struct{}, error) {
	// Collect the files of every input before the schema check, so that a
	// stale input also removes the files of the inputs after it.
	var allFiles []iceberg.DataFile
	for _, input := range inputs {
		allFiles = append(allFiles, input.Files...)
	}
	if err := c.commitOrRemove(ctx, allFiles, func() (landedState, error) {
		return c.doCommitLocked(ctx, inputs, allFiles)
	}); err != nil {
		return nil, err
	}
	return make([]struct{}, len(inputs)), nil
}

// doCommitLocked commits allFiles, the data files of inputs, as one append
// snapshot. Callers must hold c.commitMu.
func (c *committer) doCommitLocked(ctx context.Context, inputs []CommitInput, allFiles []iceberg.DataFile) (landedState, error) {
	currentSchemaID := c.currentSchemaID()
	for _, input := range inputs {
		if input.SchemaID != currentSchemaID {
			return landedNo, &StaleSchemaError{WriterSchemaID: input.SchemaID, CurrentSchemaID: currentSchemaID}
		}
	}

	// The append path carries BOTH idempotency mechanisms across a reload:
	// dropAlreadyCommitted (keyed on file paths) prunes files a lost-but-landed
	// attempt already committed, and the commit-id token short-circuits the
	// retry entirely when the landed snapshot is visible. The token is what
	// survives an external rewriter: if compaction rewrites our landed files
	// away between the landing and our reload, the path-keyed check can no
	// longer see them — but the token in the (historical) snapshot summary
	// still proves the batch landed, so the retry returns success instead of
	// re-adding the files and duplicating rows.
	commitID := uuid.NewString()
	// Save the metadata from before the first attempt, because a retry reloads
	// c.table. dropAlreadyCommitted uses it to find the manifests that existed
	// before this commit started.
	startMeta := c.table.Metadata()
	res, err := c.commitLocked(ctx, commitID, true, func(txn *table.Transaction, props iceberg.Properties, reloaded bool) error {
		files := allFiles
		if reloaded {
			// A prior attempt can land server-side yet report failure (a lost
			// or ambiguous response). The reload then already references those
			// files, so re-adding them with the duplicate check disabled would
			// register the same path in two snapshots and produce conflicting
			// sequence numbers for downstream readers. Drop any file the
			// reloaded table already has; if all are present the previous
			// attempt succeeded and AddDataFiles + Commit become a no-op.
			remaining, err := c.dropAlreadyCommitted(ctx, allFiles, startMeta)
			if err != nil {
				return err
			}
			files = remaining
		}
		// WithoutDuplicateCheck: writer.Write stamps each path with a fresh uuid,
		// so iceberg-go's default O(snapshot) manifest collision scan is wasted
		// work on the commit hot path (T6692). On a reloaded retry we run the
		// targeted dropAlreadyCommitted check above instead.
		return txn.AddDataFiles(ctx, files, props,
			table.WithoutAutoNameMapping(),
			table.WithoutDuplicateCheck(),
		)
	})
	c.maintainAfterCommitLocked(ctx, err)
	if err != nil {
		return res.landed, err
	}
	c.logger.Debugf("Committed %d data files", len(allFiles))
	return res.landed, nil
}

// commitRowDeltaLocked applies a single input's inserts and equality deletes
// as one atomic snapshot, outside the batcher so it is never coalesced with
// another keyed commit. Callers must hold c.commitMu.
func (c *committer) commitRowDeltaLocked(ctx context.Context, input CommitInput) (landedState, error) {
	currentSchemaID := c.currentSchemaID()
	if input.SchemaID != currentSchemaID {
		return landedNo, &StaleSchemaError{WriterSchemaID: input.SchemaID, CurrentSchemaID: currentSchemaID}
	}
	// A stable commit-id, generated once before the retry loop, makes this
	// merge-on-read commit idempotent across a reload: commitLocked stamps it into
	// the snapshot summary and, on a retry after a failed or ambiguous
	// (ErrCommitStateUnknown) response, detects a prior attempt that actually
	// landed by finding the id in a reloaded snapshot — returning success instead
	// of applying the RowDelta (and its equality deletes) a second time. That is
	// why retryOnUnknownState is safe to enable here.
	commitID := uuid.NewString()
	res, err := c.commitLocked(ctx, commitID, true, func(txn *table.Transaction, props iceberg.Properties, _ bool) error {
		// RowDelta derives the snapshot operation automatically
		// (append/delete/overwrite).
		rd := txn.NewRowDelta(props)
		if len(input.Files) > 0 {
			rd.AddRows(input.Files...)
		}
		rd.AddDeletes(input.DeleteFiles...)
		return rd.Commit(ctx)
	})
	c.maintainAfterCommitLocked(ctx, err)
	if err != nil {
		return res.landed, err
	}
	c.logger.Debugf("Committed row delta: %d data files, %d delete files", len(input.Files), len(input.DeleteFiles))
	return res.landed, nil
}

// commitOverwrite applies a copy-on-write mutation as one atomic snapshot,
// outside the batcher so it is never coalesced with another commit. When
// input.NewReader is nil it is a delete-only mutation (txn.Delete); otherwise
// it is an overwrite that deletes the rows matching input.Filter and appends
// the reader's rows in a single snapshot (txn.Overwrite). Both produce only
// plain data files — no equality- or positional-delete files — so the result
// is readable by engine-backed catalogs (Snowflake, Databricks Unity Catalog).
func (c *committer) commitOverwrite(ctx context.Context, input OverwriteInput) error {
	c.commitMu.Lock()
	defer c.commitMu.Unlock()

	currentSchemaID := c.currentSchemaID()
	if input.SchemaID != currentSchemaID {
		return &StaleSchemaError{WriterSchemaID: input.SchemaID, CurrentSchemaID: currentSchemaID}
	}

	// Copy-on-write writes its rewritten and new data files to storage before the
	// catalog commit (inside txn.Overwrite/Delete), and — unlike the writer-
	// authored append/row-delta paths — we are never handed their paths.
	// commitLocked re-runs the stage (and so re-writes fresh parquet) on EACH
	// attempt, so even a commit that ultimately succeeds can leave earlier
	// attempts' files behind. The committer's table handles write through a
	// recording filesystem (rebindTableRecording), so every data file this call's
	// stage attempts write is captured in c.writes; reset it now so the set is
	// scoped to exactly this call (commitMu, held here, serializes every commit
	// through this committer, so nothing else records concurrently).
	c.writes.reset()

	// The snapshot current at entry bounds the post-commit orphan scan: only
	// snapshots landed after this marker can reference the files this call
	// writes (paths are uuid-stamped), and among them may be our OWN
	// landed-but-superseded attempt, whose files must survive cleanup even
	// when an external rewriter has already replaced the current snapshot.
	startSnapshotID := int64(-1)
	if snap := c.table.CurrentSnapshot(); snap != nil {
		startSnapshotID = snap.SnapshotID
	}

	// A stable commit-id, generated once before the retry loop, makes this
	// copy-on-write commit idempotent across a reload: commitLocked stamps it into
	// the snapshot summary and, on a retry after a failed or ambiguous
	// (ErrCommitStateUnknown) response, detects a prior attempt that actually
	// landed by finding the id in a reloaded snapshot — returning success instead
	// of re-applying the overwrite. That is why retryOnUnknownState is safe to
	// enable here.
	commitID := uuid.NewString()
	res, err := c.commitLocked(ctx, commitID, true, func(txn *table.Transaction, props iceberg.Properties, _ bool) error {
		// txn.Delete branches on the table's write.delete.mode; the library
		// default is already copy-on-write, but set it explicitly for safety so
		// the delete-only path can never fall into merge-on-read. txn.Overwrite
		// is always copy-on-write regardless of the property.
		//
		// An EXPLICIT conflicting value is an error, never a silent override:
		// the property is table-level state other engines' delete jobs read,
		// so overriding a deliberate merge-on-read setting would flip their
		// materialisation behind the operator's back — while honouring it
		// would make the delete-only path write delete files, breaking the
		// zero-delete-file guarantee this strategy exists for. Only the
		// property-absent case is stamped.
		switch mode := c.table.Properties()[table.WriteDeleteModeKey]; mode {
		case table.WriteModeCopyOnWrite:
			// Already pinned; nothing to stage.
		case "":
			if err := txn.SetProperties(iceberg.Properties{table.WriteDeleteModeKey: table.WriteModeCopyOnWrite}); err != nil {
				return fmt.Errorf("setting %s: %w", table.WriteDeleteModeKey, err)
			}
		default:
			return fmt.Errorf(
				"table property %s is explicitly set to %q, which conflicts with merge_strategy: copy-on-write; "+
					"the connector will not silently override a table-level setting other engines read — "+
					"unset the property (or set it to %q) to use copy-on-write, or switch this output to merge_strategy: merge-on-read",
				table.WriteDeleteModeKey, mode, table.WriteModeCopyOnWrite)
		}
		if input.NewReader == nil {
			return txn.Delete(ctx, input.Filter, props)
		}
		rdr, err := input.NewReader()
		if err != nil {
			return err
		}
		defer rdr.Release()
		return txn.Overwrite(ctx, rdr, props, table.WithOverwriteFilter(input.Filter))
	})

	// Authorship-tracked orphan cleanup runs after commitLocked resolves.
	// commitLocked re-runs the stage on every retry, and each stage attempt
	// writes a fresh set of parquet files, so a clean-conflict-then-success
	// sequence lands the winning snapshot's files but leaves the earlier
	// attempt's files orphaned — running cleanup only on error (as we used to)
	// would leak them.
	//
	// The candidate set is exactly the files THIS call recorded writing (see
	// c.writes above), never a listing of the data directory: a concurrent
	// committer's written-but-not-yet-committed files are absent from our
	// recorded set, so they are untouchable by construction — no matter how the
	// commits interleave. A recorded file is deleted only if it is also absent
	// from every snapshot landed since this call began (referencedCandidatePaths),
	// which protects
	// the landed attempt's files on a retried success. Safety argument in one
	// line: authored-by-us AND not-referenced ⇒ orphan of a losing attempt.
	//
	// Two further guards:
	//   - mayRemoveWritten: no sweep when the verdict is landedUnknown or
	//     `commit.cleanup_on_failure: false` is set.
	//   - On SUCCESS we only clean when the commit was retried: a first-attempt
	//     success wrote exactly the files it committed, so there is nothing to
	//     reclaim and the reference scan is skipped.
	//
	// Cleanup is best-effort: failures are logged, never returned. It also
	// fails closed: if the reference scan cannot be completed, cleanup deletes
	// nothing at all (see cleanupOrphanedOverwriteFiles).
	if written := c.writes.snapshot(); len(written) > 0 && (res.landed != landedYes || res.retried) &&
		c.mayRemoveWritten(res.landed, len(written)) {
		c.cleanupOrphanedOverwriteFiles(ctx, written, startSnapshotID)
	}
	// After the orphan sweep, so the sweep's reference scan runs against
	// exactly the table the data commit produced.
	c.maintainAfterCommitLocked(ctx, err)
	if err != nil {
		return err
	}
	c.logger.Debugf("Committed copy-on-write mutation (delete-only=%t)", input.NewReader == nil)
	return nil
}

// mayRemoveWritten is the one policy check for every deletion of files that
// a failed or retried commit wrote: the files that callers give to Commit and
// the copy-on-write orphan sweep. It refuses when the verdict is
// landedUnknown, because a snapshot that lands later can reference the files,
// and when `commit.cleanup_on_failure: false` is set. Refused files are left
// for Iceberg orphan-file maintenance. It is a veto only: a true result does
// not say which files the table does not reference. The caller picks those.
// It logs why it refuses; n is the file count for that log line.
func (c *committer) mayRemoveWritten(landed landedState, n int) bool {
	if c.cfg.DisableCleanupOnFailure {
		c.logger.Debugf("Skipping cleanup of %d written files: %s is disabled; leaving them for Iceberg orphan-file maintenance", n, ioFieldCleanupOnFailure)
		return false
	}
	if landed == landedUnknown {
		c.logger.Warnf("Skipping cleanup of %d written files: the commit outcome is ambiguous and a landed snapshot may reference them; leaving them for Iceberg orphan-file maintenance", n)
		return false
	}
	return true
}

// commitOrRemove runs commit with c.commitMu held. files are the files that
// the caller of Commit wrote for this commit. When commit returns landedNo,
// nothing in the table references them, so commitOrRemove removes them after
// it releases the lock.
func (c *committer) commitOrRemove(ctx context.Context, files []iceberg.DataFile, commit func() (landedState, error)) error {
	tbl, landed, err := func() (*table.Table, landedState, error) {
		c.commitMu.Lock()
		defer c.commitMu.Unlock()
		landed, err := commit()
		// The next commit replaces c.table, so read it under the lock.
		return c.table, landed, err
	}()
	if landed == landedNo && len(files) > 0 && c.mayRemoveWritten(landed, len(files)) {
		removeUncommittedFiles(ctx, tbl, files, c.logger)
	}
	return err
}

// removeUncommittedFiles removes files, which no snapshot of tbl references,
// from the storage of tbl. Removal is best-effort: failures are logged at
// debug.
func removeUncommittedFiles(ctx context.Context, tbl *table.Table, files []iceberg.DataFile, logger *service.Logger) {
	fsys, err := tbl.FS(ctx)
	if err != nil {
		logger.Debugf("Skipping cleanup of uncommitted files: could not obtain table filesystem: %v", err)
		return
	}
	paths := make([]string, len(files))
	for i, f := range files {
		paths[i] = f.FilePath()
	}
	removeFiles(fsys, paths, func(path string, rmErr error) {
		if rmErr != nil {
			logger.Debugf("Failed to clean up uncommitted file %q: %v", path, rmErr)
		}
	})
}

// removeFiles removes paths from fsys, up to removeConcurrency at a time, and
// calls report with the result of each removal. A failed commit can leave
// thousands of files, and serial round trips to object storage would stall
// the write path. The bound keeps the burst polite to object-store rate
// limits.
func removeFiles(fsys iceio.IO, paths []string, report func(path string, err error)) {
	const removeConcurrency = 8
	var wg errgroup.Group
	wg.SetLimit(removeConcurrency)
	for _, p := range paths {
		wg.Go(func() error {
			report(p, fsys.Remove(p))
			return nil
		})
	}
	_ = wg.Wait()
}

// cleanupOrphanedOverwriteFiles removes the data files a copy-on-write commit
// left orphaned: those in `written` — the paths THIS committer's stage attempts
// recorded writing (see writeRecorder) — that are not referenced by c.table's
// current snapshot. It runs after the commit resolves whether it succeeded or
// failed: a retried commit re-writes files on each attempt, so even a
// successful commit can leave an earlier attempt's files behind. Because the
// candidate set is authored-by-us by construction (never a directory listing),
// a concurrent committer's in-flight files can never be deleted here; the
// reference check against the current snapshot is the remaining guard that
// keeps the landed attempt's files safe on a retried success. Best-effort —
// errors are logged, not returned. The caller must have established that the
// commit did not terminate in an ambiguous (possibly-landed) state, since
// deleting a possibly-committed file would corrupt the table.
//
// Cleanup fails closed: if the reference scan cannot be completed
// (referencedCandidatePaths errors), it deletes NOTHING and leaves every
// recorded file for Iceberg orphan-file maintenance. An incomplete scan
// cannot tell a losing attempt's orphan from a file the landed snapshot
// references — on a retried success both attempts' files are in `written`,
// and treating a still-referenced file as an orphan would delete data the
// committed snapshot depends on. Deleting nothing is always safe; deleting on
// an incomplete scan is not.
func (c *committer) cleanupOrphanedOverwriteFiles(ctx context.Context, written map[string]struct{}, sinceSnapshotID int64) {
	fsys, err := c.table.FS(ctx)
	if err != nil {
		c.logger.Warnf("Skipping copy-on-write orphan cleanup: could not resolve the table filesystem; leaving %d recorded files for Iceberg orphan-file maintenance: %v", len(written), err)
		return
	}
	referenced, err := c.referencedCandidatePaths(ctx, written, sinceSnapshotID)
	if err != nil {
		c.logger.Warnf("Skipping copy-on-write orphan cleanup: could not verify which files committed snapshots reference; leaving %d recorded files for Iceberg orphan-file maintenance: %v", len(written), err)
		return
	}
	// This sweep runs under commitMu on the write path, so a slow sweep
	// stalls the batch ack and every queued commit for the table.
	var orphans []string
	for p := range written {
		if _, ref := referenced[p]; !ref {
			orphans = append(orphans, p)
		}
	}
	removeFiles(fsys, orphans, func(path string, rmErr error) {
		if rmErr != nil {
			c.logger.Warnf("Failed to remove orphaned copy-on-write file %s: %v", path, rmErr)
		} else {
			c.logger.Debugf("Removed orphaned copy-on-write file %s", path)
		}
	})
}

// referencedCandidatePaths returns the subset of candidates referenced by any
// snapshot committed SINCE the given start marker (the snapshot that was
// current when the commit call began; -1 when the table had none), the current
// snapshot included. Used to guard orphan cleanup:
//
//   - Scanning snapshots-since-start rather than only the current snapshot
//     protects a file our own landed-but-superseded attempt committed: an
//     external rewriter (compaction, another copy-on-write writer) can replace
//     the current snapshot within the retry window, removing our landed files
//     from it while its historical snapshot still references them.
//   - Candidate paths are uuid-stamped at write time, so snapshots from BEFORE
//     the start marker cannot reference them — scanning those would be pure
//     waste. When nothing landed since the start marker, no manifest is read
//     at all.
//   - Only candidate membership is recorded (never the full path set of the
//     table), so memory is O(candidates) regardless of table size, and the
//     scan stops early once every candidate is accounted for.
//
// It fails closed: every failure to read a snapshot's manifests is propagated
// rather than accumulated past — a partial result would make cleanup mistake a
// still-referenced file for an orphan and delete data a committed snapshot
// depends on.
func (c *committer) referencedCandidatePaths(ctx context.Context, candidates map[string]struct{}, sinceSnapshotID int64) (map[string]struct{}, error) {
	refs := make(map[string]struct{}, len(candidates))
	if len(candidates) == 0 {
		return refs, nil
	}
	// Snapshots() is oldest-first; walk backward and stop at the start marker,
	// mirroring committedSnapshotHasID.
	var scan []table.Snapshot
	for _, s := range slices.Backward(c.table.Metadata().Snapshots()) {
		if s.SnapshotID == sinceSnapshotID {
			break
		}
		scan = append(scan, s)
	}
	if len(scan) == 0 {
		return refs, nil
	}
	fsys, err := c.table.FS(ctx)
	if err != nil {
		return nil, fmt.Errorf("resolving table filesystem: %w", err)
	}
	for _, snap := range scan {
		manifests, err := snap.Manifests(fsys)
		if err != nil {
			return nil, fmt.Errorf("loading snapshot %d manifests: %w", snap.SnapshotID, err)
		}
		for _, m := range manifests {
			for entry, err := range m.Entries(fsys, true) {
				if err != nil {
					return nil, fmt.Errorf("reading manifest entries: %w", err)
				}
				p := entry.DataFile().FilePath()
				if _, ok := candidates[p]; !ok {
					continue
				}
				refs[p] = struct{}{}
				if len(refs) == len(candidates) {
					return refs, nil
				}
			}
		}
	}
	return refs, nil
}

// commitLocked stages a transaction via stage and commits it. After a failed
// attempt it reloads the table, and it tries again on a conflict, or on an
// ambiguous error when retryOnUnknownState is set. The stage callback's
// reloaded argument is true once the table was reloaded, so stage can skip
// files that a landed attempt already committed.
//
// Every attempt stamps commitID into the snapshot summary (commitIDProp).
// After a failed send, a reloaded snapshot that carries it means an attempt
// landed, and commitLocked returns success instead of applying the commit
// again. retryOnUnknownState is safe only when stage is idempotent across a
// reload. Every path passes a commitID, and the append path also drops files
// that the reloaded snapshot references (dropAlreadyCommitted).
//
// The result says whether more than one attempt ran and whether the commit
// landed (see commitResult). The landed verdict is landedNo only when
// commitLocked can prove that no attempt landed or can still land (see the
// defer below). Callers delete written files only on landedNo. An error
// return with any other verdict carries rest.ErrCommitStateUnknown.
//
// Callers must hold c.commitMu.
func (c *committer) commitLocked(ctx context.Context, commitID string, retryOnUnknownState bool, stage func(txn *table.Transaction, props iceberg.Properties, reloaded bool) error) (res commitResult, err error) {
	// A failed commit is definitive, so callers may delete the files it
	// wrote, only when neither of these is set:
	//   - ambiguousErr: an attempt got no definitive rejection
	//     (isDefinitiveCommitRejection), for example a 5xx or a transport
	//     failure. That attempt may have landed, or may still land while the
	//     catalog finishes it, so nothing clears this.
	//   - uncheckedErr: the reload after the last failed send failed. A
	//     definitive error proves only that its own request did not apply. An
	//     earlier send of the same commit can have landed, for example when a
	//     proxy re-sent the POST after the first send applied, and the re-sent
	//     request got the error. A reload after that error shows any attempt
	//     that landed before it, because the token scan covers every snapshot
	//     since startSnapshotID. So a successful reload clears this, and a
	//     failed reload sets it. Two failed reloads are special:
	//       - catalog.ErrNoSuchTable clears it. The table is gone, so no live
	//         snapshot can reference the files.
	//       - Any other failure, a 403 for example, sets it, because it shows
	//         nothing about the earlier send. When the commit and the reload
	//         both fail every time, for example because the principal lost
	//         access, each retry of the batch leaves its files for orphan-file
	//         maintenance.
	// The defer fills in res, so every return below passes res as it is. It
	// sets the landed verdict of every sent commit. It also joins
	// the set marker into an error that does not carry the sentinel yet, and
	// the commit metrics record the final error.
	var ambiguousErr, uncheckedErr error
	attempt := 0
	defer func() {
		res.retried = attempt > 1
		unknown := cmp.Or(ambiguousErr, uncheckedErr)
		switch {
		case err == nil:
			res.landed = landedYes
		case errors.Is(err, rest.ErrCommitStateUnknown):
			// No marker is set, but a library error from stage wraps the
			// sentinel. Keep the files on that doubt: the cost is a leak.
			res.landed = landedUnknown
		case unknown != nil:
			res.landed = landedUnknown
			err = errors.Join(err, unknown)
		default:
			res.landed = landedNo
		}
		c.metrics.recordCommit(err)
	}()

	// props are the snapshot summary properties. Table-level settings such as
	// commit.manifest-merge.enabled do not belong here: iceberg-go reads them
	// from table metadata, so maintainLocked sets them after a landed commit.
	props := iceberg.Properties{}
	if commitID != "" {
		props[commitIDProp] = commitID
	}

	// Any snapshot that our commit created is newer than this one, so the
	// token scan stops here.
	var startSnapshotID int64 = -1
	if snap := c.table.CurrentSnapshot(); snap != nil {
		startSnapshotID = snap.SnapshotID
	}

	var commitErr error
	// budget is cfg.MaxRetries plus one per learn-and-strip retry.
	budget := c.cfg.MaxRetries
	reloaded := false
	for attempt < budget {
		attempt++
		txn := c.table.NewTransaction()
		if !c.cfg.SkipFormatUpgrade && c.table.Metadata().Version() < CurrentIcebergVersion {
			c.upgradeWarnOnce.Do(func() {
				c.logger.Warnf("Upgrading iceberg table to format version %d to support row-level deletes; this change is irreversible", CurrentIcebergVersion)
			})
			if err := txn.UpgradeFormatVersion(CurrentIcebergVersion); err != nil {
				return res, fmt.Errorf("upgrading version: %w", &stageError{err: err})
			}
		}
		if err := stage(txn, props, reloaded); err != nil {
			// stageError keeps stage failures apart from catalog rejections in
			// the commit metrics: staging also reads and writes manifests in
			// object storage, and that can fail for a short time.
			return res, &stageError{err: err}
		}
		tbl, err := txn.Commit(ctx)
		if err == nil {
			c.table = tbl
			return res, nil
		}

		ambiguous := !isDefinitiveCommitRejection(err)
		fatal := false
		if ambiguous {
			// Put the error on the sentinel, so every errors.Is check of the
			// callers sees the whole ambiguous class, not only the errors that
			// the catalog already wrapped in it.
			if !errors.Is(err, rest.ErrCommitStateUnknown) {
				err = fmt.Errorf("%w: %w", rest.ErrCommitStateUnknown, err)
			}
			ambiguousErr = err
		} else if retry, fatalErr := c.noteProhibitedKeys(attempt, err); fatalErr != nil {
			// The catalog prohibits a reserved key, which the connector cannot
			// strip.
			err, fatal = fatalErr, true
		} else if retry {
			// The Databricks Unity Catalog rejects a commit whose table
			// properties carry a key that it prohibits, and names the key in
			// the 400. The stripper now drops that key, so try again at once.
			// This needs no reload: every send of the old body gets the same
			// 400, so it cannot have landed. The extra budget lets the
			// stripped commit run even with max_retries: 1. It cannot loop:
			// a retry comes only for a key that the commit sent and that was
			// not stripped yet.
			commitErr = err
			budget++
			continue
		}

		// Reload after every failed send: the next attempt needs fresh
		// metadata, and the token shows an attempt that landed.
		if fresh, reloadErr := c.reloadTable(ctx); errors.Is(reloadErr, catalog.ErrNoSuchTable) {
			c.logger.Warnf("Table is gone after commit attempt %d: %v", attempt, reloadErr)
			uncheckedErr = nil
		} else if reloadErr != nil {
			c.logger.Warnf("Failed to reload table after commit attempt %d: %v", attempt, reloadErr)
			uncheckedErr = fmt.Errorf("%w: reloading the table to look for a landed attempt: %w", rest.ErrCommitStateUnknown, reloadErr)
		} else {
			c.table, reloaded, uncheckedErr = fresh, true, nil
			if commitID != "" && c.committedSnapshotHasID(commitID, startSnapshotID) {
				c.logger.Debugf("Commit %s already landed (found in the table reloaded after attempt %d); treating it as success", commitID, attempt)
				return res, nil
			}
		}

		// Retry a clean conflict: table.ErrCommitFailed, which the 409 and
		// iceberg-go's conflict validators wrap. Retry an ambiguous error only
		// when stage is idempotent across a reload.
		if !fatal && (errors.Is(err, table.ErrCommitFailed) || (retryOnUnknownState && ambiguous)) {
			c.logger.Warnf("Commit attempt %d failed: %v", attempt, err)
			commitErr = err
			continue
		}
		return res, fmt.Errorf("committing transaction: %w", err)
	}
	return res, fmt.Errorf("committing transaction after %d attempts: %w", attempt, commitErr)
}

// isDefinitiveCommitRejection reports whether a txn.Commit error is a
// definitive server-side verdict that the commit did NOT apply. Only such
// errors may skip commitLocked's ambiguity marker: the destructive follow-up
// work gated on the landed verdict (see mayRemoveWritten) requires proof of
// non-application, and absence of proof of application is not that.
//
// The allowlist mirrors iceberg-go's rest catalog error mapping (catalog/rest
// handleNon200 plus updateTable's per-status overrides):
//   - table.ErrCommitFailed — the clean-conflict verdict. It covers
//     rest.ErrCommitFailed (a 409, which wraps it) and the client-side
//     conflict-validation sentinels, all of which mean the commit was
//     rejected without applying.
//   - table.ErrCommitDiverged: iceberg-go's client-side refresh-and-replay
//     (commit.retry.num-retries > 0) gives it only after a 409, when the
//     refreshed metadata no longer has the base snapshot (or a data file to
//     rewrite) on the branch. It ends the replay before the next CommitTable
//     call, so the replay sent nothing; the 409 before it is the verdict on
//     the request that was sent. It deliberately does not wrap
//     ErrCommitFailed, hence its own entry.
//   - rest.ErrBadRequest (400), catalog.ErrNoSuchTable (404, updateTable's
//     override), rest.ErrUnauthorized (401), rest.ErrForbidden (403) and
//     rest.ErrAuthorizationExpired (419) — 4xx verdicts: the server evaluated
//     the request and refused it. 400 notably includes engine catalogs'
//     prohibited-property rejections, whose learn-strip-retry flow depends on
//     the rejection being definitive.
//
// Axiom worth stating plainly: classifying a 409 as definitive assumes a
// catalog never APPLIES a commit and then reports it as a conflict. The retry
// machinery deliberately does not share that assumption — the in-loop
// commit-id check treats a landed-but-reported-failed commit as success on
// reload (see the commitLandThenFail test outcome) — because for DEDUPE the
// cost of being wrong is a duplicate, cheap insurance. For CLEANUP the cost
// of the same wrongness would be deleting a landed snapshot's files, so this
// classification leans on the REST spec instead: a spec-compliant catalog's
// 409 is evaluated-and-refused, nothing applied.
//   - A prohibited-keys rejection recognised by text
//     (parseProhibitedPropertyKeys) — that text is only ever authored by a
//     catalog that evaluated and refused the request (in the wild it arrives
//     as the 400 above; test doubles and non-REST wrappers may surface the
//     bare message). The explicit ambiguous-class check below keeps a 5xx
//     body that happens to mention prohibited keys out of this clause.
//
// Everything else is NOT definitive: the rest catalog's explicit ambiguity
// classes (ErrCommitStateUnknown for 500/502/503/504, ErrServerError /
// ErrServiceUnavailable for other 5xx), raw transport failures (url.Error,
// net.Error timeouts, context deadlines, io.EOF, connection resets), and any
// unrecognised error. Notably, bare rest.ErrRESTError is excluded even though
// a 422 maps to it: it is also the wrapper for undecodable error responses of
// any status, so it cannot prove non-application.
//
// A definitive verdict covers only the request it answers. An earlier send
// of the same commit can still have landed: a proxy re-sends a POST whose
// first send applied, and the re-sent request gets a 409 (then
// ErrCommitDiverged if iceberg-go replays), or a 401, 403 or 419 when the
// credentials expired in between. So commitLocked does not trust the verdict
// alone. After each failed send it reloads and looks for the commit-id
// token, and if no reload succeeds after the last failed send, it returns an
// unknown-state error (see uncheckedErr in commitLocked). The residual shape is
// a reload that does not show a landed commit yet (stale reads behind a
// cache or a replica): the token scan misses it, and cleanup can remove a
// landed file. That is accepted, and worth remembering if a catalog is ever
// caught serving stale metadata after a commit.
func isDefinitiveCommitRejection(err error) bool {
	if err == nil {
		return false
	}
	// Ambiguous classes first: these may have applied server-side, whatever
	// else the error chain or message carries.
	if errors.Is(err, rest.ErrCommitStateUnknown) ||
		errors.Is(err, rest.ErrServerError) ||
		errors.Is(err, rest.ErrServiceUnavailable) {
		return false
	}
	if errors.Is(err, table.ErrCommitFailed) ||
		errors.Is(err, table.ErrCommitDiverged) ||
		errors.Is(err, rest.ErrBadRequest) ||
		errors.Is(err, rest.ErrUnauthorized) ||
		errors.Is(err, rest.ErrForbidden) ||
		errors.Is(err, rest.ErrAuthorizationExpired) ||
		errors.Is(err, catalog.ErrNoSuchTable) {
		return true
	}
	return len(parseProhibitedPropertyKeys(err)) > 0
}

// stageError marks an error that commitLocked got before it sent the
// commit: from the stage callback or from the format version upgrade. The
// catalog never saw the commit. It keeps the text and the error chain of the
// error it wraps, so error messages and callers' errors.Is checks do not
// change.
type stageError struct{ err error }

func (e *stageError) Error() string { return e.err.Error() }

func (e *stageError) Unwrap() error { return e.err }

// commitOutcomeLabel maps the error that commitLocked returned to the outcome
// label of iceberg_commits_total. The labels are error classes, not HTTP
// status codes: the catalog client maps each status to a sentinel error and
// drops the code. For the REST catalog the classes follow the response codes
// that the Iceberg REST spec defines for a table commit (updateTable):
// https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/open-api/rest-catalog-open-api.yaml#L1122
// TestCommitOutcomeLabelFollowsRESTSpec checks the mapping per status code.
func commitOutcomeLabel(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, rest.ErrCommitStateUnknown):
		// The commit may have landed, or may still land. The spec says "the
		// commit state is unknown" for 500, 502 and 504, and that a 503
		// "could have been partially processed". iceberg-go maps these four
		// codes to this sentinel, as the Java reference client does:
		// https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/rest/ErrorHandlers.java#L119-L135
		// commitLocked also adds this sentinel to other 5xx codes and to
		// transport failures (see isDefinitiveCommitRejection), because
		// nothing proves that those did not land. It adds it also when no
		// reload succeeded after the last failed send, because only a reload
		// can show that an earlier send landed.
		//
		// This case comes first. Once one attempt was ambiguous, commitLocked
		// joins this sentinel into the error it returns, even when a later
		// attempt failed with a 409 or a 400. The possible landing wins.
		return "unknown_state"
	case errors.As(err, new(*stageError)):
		// Staging failed, so the catalog never saw the commit and the spec
		// does not apply. The cause can be transient (a manifest read or
		// write in object storage) or lasting (a config that does not fit
		// the table). This case comes before conflict and rejected, because
		// a stage error can wrap their sentinels without a catalog response.
		return "stage_failed"
	case errors.Is(err, table.ErrCommitFailed):
		// The last attempt lost to a concurrent writer, and nothing landed.
		// The spec defines 409 as CommitFailedException: "one or more
		// requirements failed. The client may retry." iceberg-go wraps this
		// sentinel in its 409 error and in its client-side conflict checks
		// (ErrConflictingDataFiles and the others). commitLocked always
		// retries this class, so a call ends here only when its retry budget
		// is used up.
		return "conflict"
	case isDefinitiveCommitRejection(err):
		// The catalog refused the commit. Nothing landed, and the same error
		// usually comes back until an operator acts. This covers the 4xx
		// codes of the spec (400, 401, 403, 404, 419) and
		// table.ErrCommitDiverged, which does not wrap table.ErrCommitFailed
		// and is not retried. It is the same allowlist that commitLocked uses
		// to tell a definitive error from an ambiguous one, so every error
		// that txn.Commit returns ends in this case or in an earlier one.
		return "rejected"
	default:
		// No catalog verdict: the error did not come from txn.Commit, so the
		// commit was never sent. stageError marks the known steps; this case
		// also covers a step that forgets the marker, for example a context
		// check added before the commit.
		return "stage_failed"
	}
}

// noteProhibitedKeys inspects a failed commit's error for a catalog
// prohibited-table-property rejection and updates the stripper accordingly.
// It returns retry=true when at least one new (non-reserved) key was learned —
// the caller should re-stage, letting the stripper filter the keys on the next
// commit. Only keys the failed commit actually sent (in its set-properties
// updates, tracked by the stripper) can be learned: a named key we never sent
// cannot be the cause of THIS rejection,
// so learning it would let arbitrary error text poison the strip set — it is
// logged at debug and skipped instead. It returns a non-nil fatalErr when the
// catalog named a key under reservedTablePropertyPrefix (matched
// case-insensitively): those keys carry connector semantics (the commit-id
// idempotency token, the timestamp-encoding pin) that stripping would
// silently break, so the commit must fail loudly instead. Both zero values
// mean the error is not a prohibited-keys rejection — or it names only keys
// that are already being stripped or were never sent, in which case retrying
// would loop futilely — and the caller's standard error handling applies.
func (c *committer) noteProhibitedKeys(attempt int, err error) (retry bool, fatalErr error) {
	learned, fatalErr := c.learnProhibitedKeys(err)
	if fatalErr != nil || len(learned) == 0 {
		return false, fatalErr
	}
	// One-time warning per key: learnProhibitedKeys only reports a key the
	// first time it is learned.
	for _, k := range learned {
		c.logger.Warnf("Catalog prohibits table property %q; stripping it from commits — safe because our data files carry Iceberg field IDs, so the property only duplicates optional metadata (e.g. the name-mapping fallback for ID-less files) that readers of this table never need", k)
	}
	c.logger.Warnf("Commit attempt %d rejected for prohibited table properties %v; retrying with them stripped", attempt, learned)
	return true, nil
}

// learnProhibitedKeys is the learning half of noteProhibitedKeys, shared with
// the maintenance pass (which does not retry, it just stops staging the
// key, and logs its own warning). It returns the keys newly learned from
// err, or fatalErr when the catalog named a reserved key.
func (c *committer) learnProhibitedKeys(err error) (learned []string, fatalErr error) {
	keys := parseProhibitedPropertyKeys(err)
	if len(keys) == 0 {
		return nil, nil
	}
	var reserved []string
	for _, k := range keys {
		switch {
		case hasReservedPrefix(k):
			reserved = append(reserved, k)
		case !c.stripper.sentPropertyKey(k):
			c.logger.Debugf("Catalog rejection named prohibited table property %q, which this commit never set; not learning it", k)
		case c.stripper.addProhibitedKey(k):
			learned = append(learned, k)
		}
	}
	if len(reserved) > 0 {
		return nil, fmt.Errorf(
			"catalog prohibits table properties %v, which this connector depends on (%s* keys pin semantics such as the table's timestamp encoding) and refuses to strip: %w",
			reserved, reservedTablePropertyPrefix, err)
	}
	return learned, nil
}

// dropAlreadyCommitted returns the subset of files whose paths are not already
// referenced by the current snapshot of c.table, which the caller must have just
// reloaded. It exists because commit retries re-add the same DataFile objects
// (identical paths) after a reload: if a prior attempt actually landed
// server-side but reported failure, the reloaded snapshot already contains those
// files, and re-adding them with AddDataFiles' duplicate check disabled would
// register the same path in two snapshots (the "conflicting sequence numbers"
// corruption). It runs only on the retry path, keeping the first-attempt hot
// path free of the duplicate scan.
//
// startMeta is the table metadata from before the first attempt. The scan reads
// only the manifests added since then (see manifestsAddedSince), so the retry
// cost depends on the commits made since the start, not on the table size
// (CON-650).
func (c *committer) dropAlreadyCommitted(ctx context.Context, files []iceberg.DataFile, startMeta table.Metadata) ([]iceberg.DataFile, error) {
	manifests, fs, err := c.manifestsAddedSince(ctx, startMeta)
	if err != nil {
		return nil, fmt.Errorf("loading manifests for duplicate check: %w", err)
	}
	if len(manifests) == 0 {
		return files, nil
	}

	committed, err := committedPaths(manifests, fs, files)
	if err != nil {
		return nil, err
	}
	if len(committed) == 0 {
		return files, nil
	}

	remaining := make([]iceberg.DataFile, 0, len(files)-len(committed))
	for _, f := range files {
		if _, ok := committed[f.FilePath()]; ok {
			c.logger.Warnf("Skipping re-add of data file already committed by a prior attempt: %s", f.FilePath())
			continue
		}
		remaining = append(remaining, f)
	}
	return remaining, nil
}

func committedPaths(manifests []iceberg.ManifestFile, fs iceio.IO, files []iceberg.DataFile) (map[string]struct{}, error) {
	// Match against our candidate paths only, so the lookup set stays O(files)
	// regardless of table size.
	want := make(map[string]struct{}, len(files))
	for _, f := range files {
		want[f.FilePath()] = struct{}{}
	}
	committed := make(map[string]struct{}, len(files))
	for _, m := range manifests {
		for entry, err := range m.Entries(fs, true) {
			if err != nil {
				return nil, fmt.Errorf("reading manifest entries for duplicate check: %w", err)
			}
			path := entry.DataFile().FilePath()
			if _, ok := want[path]; !ok {
				continue
			}
			committed[path] = struct{}{}
			if len(committed) == len(want) {
				return committed, nil // every candidate is already present.
			}
		}
	}
	return committed, nil
}

// manifestsAddedSince returns the current snapshot's data manifests added
// since start and the table filesystem to read them. It is only useful after a
// reload of c.table. Any live data file committed after start is in these
// manifests: a merge or manifest rewrite after start writes the moved entries
// to a new manifest.
func (c *committer) manifestsAddedSince(ctx context.Context, start table.Metadata) ([]iceberg.ManifestFile, iceio.IO, error) {
	snap := c.table.CurrentSnapshot()
	if snap == nil || start.SnapshotByID(snap.SnapshotID) != nil {
		return nil, nil, nil
	}

	fs, err := c.table.FS(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("resolving table filesystem: %w", err)
	}
	all, err := snap.Manifests(fs)
	if err != nil {
		return nil, nil, err
	}

	isNew := newManifestPredicate(start)
	var added []iceberg.ManifestFile
	for _, m := range all {
		if m.ManifestContent() == iceberg.ManifestContentData && isNew(m) {
			added = append(added, m)
		}
	}
	return added, fs, nil
}

// newManifestPredicate returns a function that reports whether a manifest was
// added since start.
func newManifestPredicate(start table.Metadata) func(iceberg.ManifestFile) bool {
	if start.Version() >= 2 {
		// Format version 2+ tracks sequence numbers. Snapshot expiry removes old
		// snapshots from metadata but keeps their manifests and preserves
		// sequence numbers.
		startSeq := start.LastSequenceNumber()
		return func(m iceberg.ManifestFile) bool {
			return m.SequenceNum() > startSeq
		}
	}

	// Format version 1 sets every manifest's sequence number to 0, so fall back
	// to snapshot IDs. Build the set once instead of a SnapshotByID call for
	// each manifest, because SnapshotByID can rebuild its index on each call.
	// After snapshot expiry, manifests from expired snapshots also pass this
	// check.
	priorSnapshots := make(map[int64]struct{}, len(start.Snapshots()))
	for _, s := range start.Snapshots() {
		priorSnapshots[s.SnapshotID] = struct{}{}
	}
	return func(m iceberg.ManifestFile) bool {
		_, existed := priorSnapshots[m.SnapshotID()]
		return !existed
	}
}

// committedSnapshotHasID reports whether any snapshot in c.table's current
// metadata carries commitID under commitIDProp in its summary. The caller must
// have just reloaded c.table. It backs the mutation paths' idempotent retry: a
// commit that failed or returned an ambiguous state may still have landed
// server-side, and finding our (UUID) commit-id in a reloaded snapshot proves it
// did — so the retry returns success instead of applying the mutation twice.
//
// Snapshots are scanned newest-first (Metadata().Snapshots() is oldest-first, so
// we walk it in reverse) because a just-landed commit is the most recent. The
// scan stops once it reaches stopAtSnapshotID — the snapshot that was current
// when the commit began — since any snapshot our attempt created is strictly
// newer than that. Snapshot expiry (ours or another writer's) may have removed
// that marker meanwhile; the scan then runs to the oldest snapshot, which only
// costs time. commitIDs are unique per call, so only a snapshot our own attempt
// produced can match.
func (c *committer) committedSnapshotHasID(commitID string, stopAtSnapshotID int64) bool {
	snaps := c.table.Metadata().Snapshots()
	for _, s := range slices.Backward(snaps) {
		if s.SnapshotID == stopAtSnapshotID {
			break
		}
		if s.Summary != nil && s.Summary.Properties[commitIDProp] == commitID {
			return true
		}
	}
	return false
}

// currentSchemaID returns the table's current schema ID.
func (c *committer) currentSchemaID() int {
	return c.table.Schema().ID
}

// Close shuts down the committer and waits for pending commits.
func (c *committer) Close() {
	c.batcher.Close()
}
