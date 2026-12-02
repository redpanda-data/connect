// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"context"
	"fmt"
	"slices"

	"github.com/apache/iceberg-go"
	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"golang.org/x/sync/errgroup"

	"github.com/redpanda-data/benthos/v4/public/service"
)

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
	// A landed commit references files. On landedUnknown, mayRemoveWritten
	// refuses and logs why, so only landedNo removes.
	if landed != landedYes && len(files) > 0 && c.mayRemoveWritten(landed, len(files)) {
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
func (c *committer) cleanupOrphanedOverwriteFiles(ctx context.Context, written map[string]struct{}, start table.Metadata) {
	fsys, err := c.table.FS(ctx)
	if err != nil {
		c.logger.Warnf("Skipping copy-on-write orphan cleanup: could not resolve the table filesystem; leaving %d recorded files for Iceberg orphan-file maintenance: %v", len(written), err)
		return
	}
	referenced, err := c.referencedCandidatePaths(ctx, written, start)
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
// snapshot committed SINCE start (the table metadata when the commit call
// began; nil to scan every snapshot), the current snapshot included. Used to
// guard orphan cleanup:
//
//   - Scanning snapshots-since-start rather than only the current snapshot
//     protects a file our own landed-but-superseded attempt committed: an
//     external rewriter (compaction, another copy-on-write writer) can replace
//     the current snapshot within the retry window, removing our landed files
//     from it while its historical snapshot still references them.
//   - Candidate paths are uuid-stamped at write time, so snapshots from BEFORE
//     start cannot reference them, so scanning those is waste. When nothing
//     landed since start, no manifest is read at all.
//   - For the same reason it skips a manifest added before start (see
//     newManifestPredicate), and it reads each manifest at most once. A walked
//     snapshot inherits most of its manifests, so without this the scan reads
//     about (snapshots since start) x (table manifests) manifests.
//   - Only candidate membership is recorded (never the full path set of the
//     table), so memory is O(candidates) regardless of table size, and the
//     scan stops early once every candidate is accounted for.
//
// It fails closed: every failure to read a snapshot's manifests is propagated
// rather than accumulated past — a partial result would make cleanup mistake a
// still-referenced file for an orphan and delete data a committed snapshot
// depends on.
func (c *committer) referencedCandidatePaths(ctx context.Context, candidates map[string]struct{}, start table.Metadata) (map[string]struct{}, error) {
	refs := make(map[string]struct{}, len(candidates))
	if len(candidates) == 0 {
		return refs, nil
	}
	sinceSnapshotID := int64(-1)
	isNew := func(iceberg.ManifestFile) bool { return true }
	if start != nil {
		if snap := start.CurrentSnapshot(); snap != nil {
			sinceSnapshotID = snap.SnapshotID
		}
		isNew = newManifestPredicate(start)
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
	seen := make(map[string]struct{})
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
			if !isNew(m) {
				continue
			}
			if _, ok := seen[m.FilePath()]; ok {
				continue
			}
			seen[m.FilePath()] = struct{}{}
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
