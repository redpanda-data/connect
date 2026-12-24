// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/redpanda/blob/master/licenses/rcl.md

package iceberg

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog/rest"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestCommitRemovesFilesOfDefinitiveFailure checks the files that a caller
// gives to committer.Commit after the commit fails. A failure that proves no
// attempt landed removes them. An unknown outcome keeps them, because a
// landed snapshot can reference them. commit.cleanup_on_failure: false keeps
// them in all cases. Kept files after an unknown outcome get a warning, so
// an operator knows why they stay in storage.
func TestCommitRemovesFilesOfDefinitiveFailure(t *testing.T) {
	tests := []struct {
		name           string
		rowDelta       bool
		outcomes       []commitOutcome
		disableCleanup bool
		staleSchema    bool
		wantRemoved    bool
		wantWarning    bool
	}{
		{
			name:        "append definitive rejection",
			outcomes:    []commitOutcome{commitBadRequest},
			wantRemoved: true,
		},
		{
			name:        "append unknown outcome",
			outcomes:    []commitOutcome{commitUnknownNoLand, commitUnknownNoLand},
			wantRemoved: false,
			wantWarning: true,
		},
		{
			name:           "append cleanup disabled",
			outcomes:       []commitOutcome{commitBadRequest},
			disableCleanup: true,
			wantRemoved:    false,
		},
		{
			name:        "append stale schema",
			staleSchema: true,
			wantRemoved: true,
		},
		{
			name:        "row delta definitive rejection",
			rowDelta:    true,
			outcomes:    []commitOutcome{commitBadRequest},
			wantRemoved: true,
		},
		{
			name:        "row delta unknown outcome",
			rowDelta:    true,
			outcomes:    []commitOutcome{commitUnknownNoLand, commitUnknownNoLand},
			wantRemoved: false,
			wantWarning: true,
		},
		{
			name:           "row delta cleanup disabled",
			rowDelta:       true,
			outcomes:       []commitOutcome{commitBadRequest},
			disableCleanup: true,
			wantRemoved:    false,
		},
		{
			name:        "row delta stale schema",
			rowDelta:    true,
			staleSchema: true,
			wantRemoved: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			_, mem := newTestTable(t)
			cat := &scriptedCatalog{memCatalog: mem, outcomes: tc.outcomes}
			tbl := cat.snapshot()
			var logs bytes.Buffer
			logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn})))
			c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 2, DisableCleanupOnFailure: tc.disableCleanup},
				func(context.Context) (*table.Table, error) { return cat.snapshot(), nil }, logger)
			require.NoError(t, err)
			defer c.Close()

			require.NoError(t, os.MkdirAll(filepath.Join(tbl.Location(), "data"), 0o755))
			var input CommitInput
			if tc.rowDelta {
				input = morUpsertInput(t, ctx, tbl, 1)
				// morUpsertInput gives a data file that is not on disk.
				require.NoError(t, os.WriteFile(input.Files[0].FilePath(), []byte("data"), 0o644))
			} else {
				input = newAppendInput(t, tbl)
			}
			if tc.staleSchema {
				input.SchemaID++
			}
			require.Equal(t, 1+len(input.DeleteFiles), countParquetFiles(t, tbl.Location()))

			require.Error(t, c.Commit(ctx, input))

			if tc.wantRemoved {
				assert.Zero(t, countParquetFiles(t, tbl.Location()), "the failed commit's files must be removed")
			} else {
				assert.Equal(t, 1+len(input.DeleteFiles), countParquetFiles(t, tbl.Location()), "the failed commit's files must stay")
			}
			const warning = "the commit outcome is ambiguous"
			if tc.wantWarning {
				assert.Contains(t, logs.String(), warning)
			} else {
				assert.NotContains(t, logs.String(), warning)
			}
		})
	}
}

// TestCommitBatchRemovesFilesOfEveryInput checks a batch of appends that one
// stale input fails. The files of every input in the batch are removed, also
// the files of the inputs after the stale one.
func TestCommitBatchRemovesFilesOfEveryInput(t *testing.T) {
	_, mem := newTestTable(t)
	tbl := mem.snapshot()
	c, err := NewCommitter(tbl, mem, CommitConfig{MaxRetries: 2}, reloadFn(mem), service.MockResources().Logger())
	require.NoError(t, err)
	defer c.Close()
	require.NoError(t, os.MkdirAll(filepath.Join(tbl.Location(), "data"), 0o755))

	current := newAppendInput(t, tbl)
	stale := newAppendInput(t, tbl)
	stale.SchemaID++
	after := newAppendInput(t, tbl)
	require.Equal(t, 3, countParquetFiles(t, tbl.Location()))

	_, err = c.doCommit(t.Context(), []CommitInput{current, stale, after})
	require.ErrorAs(t, err, new(*StaleSchemaError))

	assert.Zero(t, countParquetFiles(t, tbl.Location()), "the files of every input in the failed batch must be removed")
}

// TestCommitCancelledAppendFilesFollowOutcome checks an append whose caller
// context ends while the commit is in flight on the batcher. Commit returns
// an unknown outcome to the caller at once. The batch continues, and when it
// ends, the files follow the real outcome: a definitive rejection removes
// them, and a landed commit keeps them.
func TestCommitCancelledAppendFilesFollowOutcome(t *testing.T) {
	tests := []struct {
		name        string
		outcome     commitOutcome
		wantRemoved bool
	}{
		{
			name:        "rejected after cancel",
			outcome:     commitBadRequest,
			wantRemoved: true,
		},
		{
			name:        "landed after cancel",
			outcome:     commitSucceed,
			wantRemoved: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, mem := newTestTable(t)
			cat := newGatedCatalog(&scriptedCatalog{memCatalog: mem, outcomes: []commitOutcome{tc.outcome}})
			tbl := tableBoundTo(mem, cat)
			c, err := NewCommitter(tbl, cat, CommitConfig{MaxRetries: 2},
				func(context.Context) (*table.Table, error) { return tableBoundTo(mem, cat), nil }, service.MockResources().Logger())
			require.NoError(t, err)
			defer c.Close()
			require.NoError(t, os.MkdirAll(filepath.Join(tbl.Location(), "data"), 0o755))

			ctx, cancel := context.WithCancel(t.Context())
			// newAppendInput calls require, so it must run on the test goroutine.
			input := newAppendInput(t, tbl)
			errc := make(chan error, 1)
			go func() { errc <- c.Commit(ctx, input) }()
			<-cat.entered
			cancel()
			require.ErrorIs(t, <-errc, rest.ErrCommitStateUnknown)
			close(cat.release)

			// The batcher runs one batch at a time, so this commit returns
			// only after the first batch, and its cleanup, is done.
			require.NoError(t, c.Commit(t.Context(), newAppendInput(t, tbl)))

			if tc.wantRemoved {
				assert.Equal(t, 1, countParquetFiles(t, tbl.Location()), "the rejected commit's file must be removed")
			} else {
				assert.Equal(t, 2, countParquetFiles(t, tbl.Location()), "the landed commit's file must stay")
			}
		})
	}
}

// newAppendInput writes one placeholder data file under the data directory
// of tbl and returns an append input for it.
func newAppendInput(t *testing.T, tbl *table.Table) CommitInput {
	t.Helper()
	path := filepath.Join(tbl.Location(), "data", fmt.Sprintf("cleanup-%s.parquet", uuid.NewString()))
	require.NoError(t, os.WriteFile(path, []byte("data"), 0o644))
	return CommitInput{
		Files:    []iceberg.DataFile{synthDataFile(t, tbl.Spec(), path)},
		SchemaID: tbl.Schema().ID,
	}
}
