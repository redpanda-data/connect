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
	"os"
	"sync/atomic"
	"testing"

	iceio "github.com/apache/iceberg-go/io"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// TestCleanupReadsOnlyManifestsAddedSinceStart covers the copy-on-write orphan
// cleanup on a table with many manifests. Three snapshots landed after the
// commit call began, and each one adds one manifest. The reference scan must
// read each of these three manifests once. It must not read the manifests that
// the walked snapshots inherit from before the start: on a large table that is
// one full table scan per snapshot, while the commit lock is held. This must
// also hold on both format versions after another writer expires the old
// snapshots.
func TestCleanupReadsOnlyManifestsAddedSinceStart(t *testing.T) {
	tests := []struct {
		name      string
		newTbl    func(testing.TB) (*table.Table, *memCatalog)
		expire    bool
		wantOpens int64
	}{
		{
			name:      "format version 1",
			newTbl:    newTestTableV1,
			expire:    false,
			wantOpens: 3,
		},
		{
			name:      "format version 2",
			newTbl:    newTestTable,
			expire:    false,
			wantOpens: 3,
		},
		{
			name:      "format version 1 after snapshot expiry",
			newTbl:    newTestTableV1,
			expire:    true,
			wantOpens: 3,
		},
		{
			name:      "format version 2 after snapshot expiry",
			newTbl:    newTestTable,
			expire:    true,
			wantOpens: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			tbl, mem := tt.newTbl(t)
			tbl = seedTable(t, ctx, tbl, 50)
			start := tbl.Metadata()
			seedTable(t, ctx, tbl, 3)
			if tt.expire {
				removeAllButCurrentSnapshot(t, mem)
			}

			var opens atomic.Int64
			fsF := func(context.Context) (iceio.IO, error) { return manifestCountingIO{opens: &opens}, nil }
			load := func(context.Context) (*table.Table, error) {
				return table.New(mem.ident, mem.meta, mem.metadataLocation, fsF, mem), nil
			}
			cur, err := load(ctx)
			require.NoError(t, err)
			c, err := NewCommitter(cur, mem, CommitConfig{MaxRetries: 3, SkipFormatUpgrade: true}, load,
				service.MockResources().Logger())
			require.NoError(t, err)
			t.Cleanup(c.Close)

			// No snapshot references the orphan, so the scan cannot stop early.
			require.NoError(t, os.MkdirAll(mem.location+"/data", 0o755))
			orphan := fmt.Sprintf("%s/data/orphan-%s.parquet", mem.location, uuid.New())
			require.NoError(t, os.WriteFile(orphan, []byte("orphan"), 0o644))

			opens.Store(0)
			c.cleanupOrphanedOverwriteFiles(ctx, map[string]struct{}{orphan: {}}, start)

			assert.Equal(t, tt.wantOpens, opens.Load())
			_, statErr := os.Stat(orphan)
			assert.True(t, os.IsNotExist(statErr), "a recorded file that no snapshot references must be removed")
		})
	}
}
