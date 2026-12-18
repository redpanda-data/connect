// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"bytes"
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func TestProcessRedoEventWithInMemoryCache(t *testing.T) {
	t.Run("single transaction commit", func(t *testing.T) {
		cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txACommit = uint64(1000)
		)

		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))

		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})

		require.NoError(t, err)
		require.Len(t, pub.messages, 1)
		assert.Equal(t, replication.SCN(txACommit-1), pub.messages[0].CheckpointSCN)
	})

	// When transaction A commits while transaction B is still open, the checkpoint
	// must not advance past B's start SCN - 1. If it did, a restart would begin
	// mining at A's commit SCN and miss B's already-seen DML events — silently
	// losing B's changes when its COMMIT is later encountered.
	t.Run("concurrent transactions commit", func(t *testing.T) {
		cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txBStart  = uint64(910)
			txACommit = uint64(1000)
			txBCommit = uint64(1050)
		)

		// Seed both transactions. B remains open when A commits.
		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		require.NoError(t, cache.StartTransaction(t.Context(), "txB", txBStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txB", txBStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))

		// Commit tranaction A, transaction B still open.
		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 1, "A's commit must publish its events")

		msg := "while B is open, CheckpointSCN must be held back to B.startSCN-1 to avoid skipping transaction B on restart"
		assert.Equal(t, replication.SCN(txBStart-1), pub.messages[0].CheckpointSCN, msg)

		// Commit B — no open transactions remain.
		err = lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txBCommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txB",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 2, "B's commit must publish its events")

		msg = "with no remaining open transactions, CheckpointSCN must be one below B's commit SCN"
		assert.Equal(t, replication.SCN(txBCommit-1), pub.messages[1].CheckpointSCN, msg)
	})

	// A transaction that receives OpStart but no DML events holds the
	// checkpoint below its START until it ends, because LogMiner may have
	// withheld a row of it.
	t.Run("recent open transaction with no events holds back checkpoint", func(t *testing.T) {
		cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txBStart  = uint64(910) // starts but never gets DML events
			txACommit = uint64(1000)
		)

		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		// txB is started but never receives any DML events
		require.NoError(t, cache.StartTransaction(t.Context(), "txB", txBStart))

		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 1, "A's commit must publish its events")

		assert.Equal(t, replication.SCN(txBStart-1), pub.messages[0].CheckpointSCN,
			"txB is open without events, so LogMiner may have withheld a row of it")
	})
}

func TestProcessRedoEventWithConnectCacheResource(t *testing.T) {
	newCacheResource := func(t *testing.T) *ConnectCacheResource {
		t.Helper()
		res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
		cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: 0}
		return NewConnectCacheResource(res, cfg, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
	}

	t.Run("single transaction commit", func(t *testing.T) {
		cache := newCacheResource(t)
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txACommit = uint64(1000)
		)

		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))

		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})

		require.NoError(t, err)
		require.Len(t, pub.messages, 1)
		assert.Equal(t, replication.SCN(txACommit-1), pub.messages[0].CheckpointSCN)
	})

	// When transaction A commits while transaction B is still open, the checkpoint
	// must not advance past B's start SCN - 1, otherwise a restart would skip
	// B's already-seen DML events.
	t.Run("concurrent transactions checkpoint held back to lowest open SCN", func(t *testing.T) {
		cache := newCacheResource(t)
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txBStart  = uint64(910)
			txACommit = uint64(1000)
			txBCommit = uint64(1050)
		)

		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		require.NoError(t, cache.StartTransaction(t.Context(), "txB", txBStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txB", txBStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))

		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 1, "A's commit must publish its events")

		msg := "while B is open, CheckpointSCN must be held back to B.startSCN-1 to avoid skipping transaction B on restart"
		assert.Equal(t, replication.SCN(txBStart-1), pub.messages[0].CheckpointSCN, msg)

		err = lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txBCommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txB",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 2, "B's commit must publish its events")

		msg = "with no remaining open transactions, CheckpointSCN must be one below B's commit SCN"
		assert.Equal(t, replication.SCN(txBCommit-1), pub.messages[1].CheckpointSCN, msg)
	})

	// A transaction that receives OpStart but no DML events holds the
	// checkpoint below its START until it ends, because LogMiner may have
	// withheld a row of it.
	t.Run("recent open transaction with no events holds back checkpoint", func(t *testing.T) {
		cache := newCacheResource(t)
		pub := &publisherStub{}
		lm := newLogMiner(pub, cache)

		const (
			txAStart  = uint64(900)
			txBStart  = uint64(910) // starts but never gets DML events
			txACommit = uint64(1000)
		)

		require.NoError(t, cache.StartTransaction(t.Context(), "txA", txAStart))
		require.NoError(t, cache.AddEvent(t.Context(), "txA", txAStart, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		// txB is started but never receives any DML events
		require.NoError(t, cache.StartTransaction(t.Context(), "txB", txBStart))

		err := lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           txACommit,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		})
		require.NoError(t, err)
		require.Len(t, pub.messages, 1, "A's commit must publish its events")

		assert.Equal(t, replication.SCN(txBStart-1), pub.messages[0].CheckpointSCN,
			"txB is open without events, so LogMiner may have withheld a row of it")
	})
}

func TestSessionManagerFilesChanged(t *testing.T) {
	tests := []struct {
		name        string
		loaded      []*LogFile
		incoming    []*LogFile
		wantChanged bool
	}{
		{
			name:        "no files loaded yet",
			loaded:      nil,
			incoming:    []*LogFile{{FileName: "redo01.log"}},
			wantChanged: true,
		},
		{
			name:        "same files in same order reports unchanged",
			loaded:      []*LogFile{{FileName: "redo01.log"}, {FileName: "redo02.log"}},
			incoming:    []*LogFile{{FileName: "redo01.log"}, {FileName: "redo02.log"}},
			wantChanged: false,
		},
		{
			name:        "more files incoming than loaded",
			loaded:      []*LogFile{{FileName: "redo01.log"}},
			incoming:    []*LogFile{{FileName: "redo01.log"}, {FileName: "redo02.log"}},
			wantChanged: true,
		},
		{
			name:        "fewer files incoming than loaded",
			loaded:      []*LogFile{{FileName: "redo01.log"}, {FileName: "redo02.log"}},
			incoming:    []*LogFile{{FileName: "redo01.log"}},
			wantChanged: true,
		},
		{
			name:        "same count but different filename",
			loaded:      []*LogFile{{FileName: "redo01.log"}},
			incoming:    []*LogFile{{FileName: "redo02.log"}},
			wantChanged: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sm := &SessionManager{loadedFiles: tt.loaded}
			assert.Equal(t, tt.wantChanged, sm.logFilesChanged(tt.incoming))
		})
	}
}

func TestShouldDeferMiningCycle(t *testing.T) {
	tests := []struct {
		name          string
		currentSCN    uint64
		dbSCN         uint64
		minWindowSize int
		shouldDefer   bool
	}{
		{
			name:          "gap smaller than min window defers the cycle",
			currentSCN:    1000,
			dbSCN:         1005,
			minWindowSize: 100,
			shouldDefer:   true,
		},
		{
			name:          "gap equal to min window does not defer",
			currentSCN:    1000,
			dbSCN:         1100,
			minWindowSize: 100,
			shouldDefer:   false,
		},
		{
			name:          "gap larger than min window does not defer",
			currentSCN:    1000,
			dbSCN:         2000,
			minWindowSize: 100,
			shouldDefer:   false,
		},
		{
			name:          "min window of zero disables the guard",
			currentSCN:    1000,
			dbSCN:         1001,
			minWindowSize: 0,
			shouldDefer:   false,
		},
		{
			name:          "scns equal does not defer (existing guard handles this)",
			currentSCN:    1000,
			dbSCN:         1000,
			minWindowSize: 100,
			shouldDefer:   false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := deferMiningCycle(tt.currentSCN, tt.dbSCN, tt.minWindowSize)
			assert.Equal(t, tt.shouldDefer, got)
		})
	}
}

// TestMinedCheckpointSCN regression-tests CON-583: a mining cycle with no rows
// for the monitored tables must still give a checkpoint position.
func TestMinedCheckpointSCN(t *testing.T) {
	tests := []struct {
		name         string
		currentSCN   uint64
		lowWatermark uint64
		want         replication.SCN
	}{
		{
			name:         "no open transaction checkpoints the mined position",
			currentSCN:   1000,
			lowWatermark: math.MaxUint64,
			want:         1000,
		},
		{
			name:         "open transaction below current SCN caps the checkpoint",
			currentSCN:   1000,
			lowWatermark: 900,
			want:         899,
		},
		{
			name:         "open transaction above current SCN does not cap it",
			currentSCN:   1000,
			lowWatermark: 1500,
			want:         1000,
		},
		{
			name:         "low watermark of 1 gives an invalid SCN",
			currentSCN:   1000,
			lowWatermark: 1,
			want:         replication.InvalidSCN,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, minedCheckpointSCN(tt.currentSCN, tt.lowWatermark))
		})
	}
}

// TestCheckpointMinedPositionThrottle verifies that a checkpoint of the mined position is requested at most
// once per checkpointRequestInterval. Each request can write the checkpoint and waits for earlier batches, so
// a request after every mining cycle is too frequent.
func TestCheckpointMinedPositionThrottle(t *testing.T) {
	ctx := t.Context()
	pub := &publisherStub{}
	lm := newLogMiner(pub, NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default())))
	start := time.Unix(1_700_000_000, 0)

	lm.currentSCN = 100
	require.NoError(t, lm.checkpointMinedPosition(ctx, start))
	lm.currentSCN = 200
	require.NoError(t, lm.checkpointMinedPosition(ctx, start.Add(checkpointRequestInterval-time.Second)))
	lm.currentSCN = 300
	require.NoError(t, lm.checkpointMinedPosition(ctx, start.Add(checkpointRequestInterval)))

	assert.Equal(t, []replication.SCN{100, 300}, pub.windows)
}

// TestCheckpointMinedPositionOpenLOBTransaction verifies that an open transaction with only LOB events caps
// the mined checkpoint below its start, and does not stop it. Its first LOB event puts it in the low watermark.
func TestCheckpointMinedPositionOpenLOBTransaction(t *testing.T) {
	ctx := t.Context()
	locator := `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`

	lm, pub, cache := newLOBReplayMiner(t)
	lm.currentSCN = 100
	require.NoError(t, cache.StartTransaction(ctx, "open", 30))
	require.NoError(t, lm.processRedoEvent(ctx, lobEv(31, "open", sqlredo.OpSelectLobLocator, locator)))
	require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(32, "open", "abc", 1)))
	require.NotEmpty(t, lm.lobStates)

	require.NoError(t, lm.checkpointMinedPosition(ctx, time.Now()))
	assert.Equal(t, []replication.SCN{29}, pub.windows)
}

// TestBasicfileOORInferFromLOBOnlyUpdate covers the exact CI failure scenario where:
//   - A BASICFILE DISABLE STORAGE IN ROW LOB column (OOL_COL) has its LOB_WRITE events
//     arrive before any DML event; all are deferred.
//   - Oracle emits a LOB-only UPDATE for a SecureFile column (SECUREFILE_COL) that does
//     NOT include OOL_COL in its SET clause (BASICFILE OOR columns are absent).
//   - There is no INSERT event in the transaction cache.
//   - At COMMIT time, inferLOBLocator must treat OOL_COL as a BASICFILE OOR candidate
//     from the LOB-only UPDATE (absent from SET = BASICFILE OOR, not a disqualifier).
func TestBasicfileOORInferFromLOBOnlyUpdate(t *testing.T) {
	cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = true
	lm.lobColTypes = map[string]string{
		"TESTDB.T.OOL_COL":        "CLOB",
		"TESTDB.T.SECUREFILE_COL": "CLOB",
	}

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txA",
	}))

	// OOL_COL LOB_WRITEs arrive with no DML events in txnCache yet — all deferred.
	for _, write := range []string{
		" buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);",
		" buf_c := 'world';\n  dbms_lob.write(loc_c, 5, 6, buf_c);",
	} {
		require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           101,
			Operation:     sqlredo.OpLobWrite,
			TransactionID: "txA",
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: write, Valid: true},
		}))
	}
	assert.Len(t, lm.pendingLOBWrites["txA"], 2, "OOL_COL LOB_WRITEs should be deferred")

	// Oracle emits a LOB-only UPDATE for SECUREFILE_COL. OOL_COL (BASICFILE OOR) is
	// absent from the SET clause — this is the case that triggered the CI failure.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           102,
		Operation:     sqlredo.OpUpdate,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "SECUREFILE_COL" = 'X' where "ID" = '42'`, Valid: true},
	}))

	// SECUREFILE_COL gets its real data via SELECT_LOB_LOCATOR + LOB_WRITE.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           103,
		Operation:     sqlredo.OpSelectLobLocator,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "SECUREFILE_COL" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
	}))
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           104,
		Operation:     sqlredo.OpLobWrite,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: " buf_c := 'securedata';\n  dbms_lob.write(loc_c, 10, 1, buf_c);", Valid: true},
	}))

	// COMMIT — replay deferred LOB_WRITEs; inferLOBLocator must find OOL_COL as a
	// candidate from the LOB-only UPDATE (absent from SET = BASICFILE OOR, not a skip).
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 200, Operation: sqlredo.OpCommit, TransactionID: "txA",
	}))

	require.Len(t, pub.messages, 1)
	data, ok := pub.messages[0].Data.(map[string]any)
	require.True(t, ok, "Data should be map[string]any")
	assert.Equal(t, "helloworld", data["OOL_COL"], "BASICFILE OOR column should have deferred LOB_WRITEs assembled")
	assert.Equal(t, "securedata", data["SECUREFILE_COL"], "SecureFile column should have its LOB_WRITE data")
	assert.Empty(t, pub.messages[0].RSID, "synthetic LOB-only UPDATE has no redo record of its own, so no rs_id")
	assert.Empty(t, lm.pendingLOBWrites, "no LOB_WRITEs should remain deferred after COMMIT")
}

// TestLOBOnlyUpdateSuppressionIsPerRowNotPerTable verifies that a LOB-only UPDATE is
// only suppressed when ITS OWN row was actually merged into a matching INSERT, not
// merely because some other row in the same table had an INSERT in the transaction.
func TestLOBOnlyUpdateSuppressionIsPerRowNotPerTable(t *testing.T) {
	cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = true
	lm.lobColTypes = map[string]string{"TESTDB.T.DESC": "CLOB"}

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txA",
	}))

	// Row 1: INSERT (LOB column omitted, as Oracle does) followed by its inline
	// LOB-init UPDATE - merges into the INSERT and is suppressed.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           101,
		Operation:     sqlredo.OpInsert,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `insert into "TESTDB"."T" ("ID","NAME") values ('1','foo')`, Valid: true},
	}))
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           102,
		Operation:     sqlredo.OpUpdate,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "DESC" = 'row1 desc' where "ID" = '1'`, Valid: true},
	}))

	// Row 2: a LOB-only UPDATE with no matching INSERT anywhere in the transaction,
	// despite being in the same table as row 1's INSERT.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           103,
		Operation:     sqlredo.OpUpdate,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "DESC" = 'row2 desc' where "ID" = '2'`, Valid: true},
	}))

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 200, Operation: sqlredo.OpCommit, TransactionID: "txA",
	}))

	require.Len(t, pub.messages, 2, "row 1's merged INSERT and row 2's unmerged UPDATE must both be published")

	row1 := pub.messages[0].Data.(map[string]any)
	assert.Equal(t, "row1 desc", row1["DESC"], "row 1's LOB-only UPDATE should be merged into its INSERT")

	row2 := pub.messages[1].Data.(map[string]any)
	assert.Equal(t, "2", row2["ID"], "row 2's unmerged LOB-only UPDATE should be published as-is")
	assert.Equal(t, "row2 desc", row2["DESC"])
}

// TestLOBOnlyUpdateSuppressionFallsBackToTableLevelWhenLOBDisabled verifies that with
// LOBEnabled=false, Oracle's internal LOB-initialisation UPDATEs are still suppressed
// via the table-level check, since no per-row merge is ever attempted in that mode -
// mergedIntoInsert is only populated when LOBEnabled is true, so gating suppression on
// it alone would leave every LOB-init UPDATE unsuppressed and published as a spurious
// extra event whenever LOB support is disabled.
func TestLOBOnlyUpdateSuppressionFallsBackToTableLevelWhenLOBDisabled(t *testing.T) {
	cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = false
	lm.lobColTypes = map[string]string{"TESTDB.T.DESC": "CLOB"}

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txA",
	}))

	// Row 1: INSERT followed by its inline LOB-init UPDATE. No merge is attempted
	// with LOBEnabled=false, but the UPDATE must still be suppressed.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           101,
		Operation:     sqlredo.OpInsert,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `insert into "TESTDB"."T" ("ID","NAME") values ('1','foo')`, Valid: true},
	}))
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           102,
		Operation:     sqlredo.OpUpdate,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "DESC" = 'row1 desc' where "ID" = '1'`, Valid: true},
	}))

	// Row 2: a LOB-only UPDATE with no INSERT of its own, but the table still has row
	// 1's INSERT. The table-level fallback suppresses this too - unlike LOBEnabled=true,
	// there is no per-row merge outcome here that could be lost by suppressing it.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           103,
		Operation:     sqlredo.OpUpdate,
		TransactionID: "txA",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `update "TESTDB"."T" set "DESC" = 'row2 desc' where "ID" = '2'`, Valid: true},
	}))

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 200, Operation: sqlredo.OpCommit, TransactionID: "txA",
	}))

	require.Len(t, pub.messages, 1, "both LOB-only UPDATEs must be suppressed, leaving only row 1's INSERT")

	row1 := pub.messages[0].Data.(map[string]any)
	assert.NotContains(t, row1, "DESC", "LOBEnabled=false must not merge or leak LOB column data")
}

func TestLowWatermarkSCN(t *testing.T) {
	tests := []struct {
		name         string
		excludeTxnID sqlredo.TransactionID
		// dmlTxns gives the start SCN of each open transaction. Each one has one DML event.
		dmlTxns map[sqlredo.TransactionID]uint64
		// lobTxns gives the start SCN of each open transaction that has no DML events
		// and is marked with IncludeInLowWatermark.
		lobTxns map[sqlredo.TransactionID]uint64
		want    uint64
	}{
		{
			name: "no open state",
			want: math.MaxUint64,
		},
		{
			name:    "lowest of DML and LOB transactions",
			dmlTxns: map[sqlredo.TransactionID]uint64{"txB": 900},
			lobTxns: map[sqlredo.TransactionID]uint64{"txC": 800, "txD": 850},
			want:    800,
		},
		{
			name:         "committing transaction is excluded",
			excludeTxnID: "txA",
			dmlTxns:      map[sqlredo.TransactionID]uint64{"txA": 700},
			lobTxns:      map[sqlredo.TransactionID]uint64{"txA": 710, "txB": 900},
			want:         900,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
			for txnID, scn := range tt.dmlTxns {
				require.NoError(t, cache.StartTransaction(t.Context(), txnID, scn))
				require.NoError(t, cache.AddEvent(t.Context(), txnID, scn, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
			}
			for txnID, scn := range tt.lobTxns {
				require.NoError(t, cache.StartTransaction(t.Context(), txnID, scn))
				require.NoError(t, cache.IncludeInLowWatermark(t.Context(), txnID))
			}

			assert.Equal(t, tt.want, cache.LowWatermarkSCN(tt.excludeTxnID))
		})
	}
}

// TestCommitCheckpointStaysBelowOpenLOBTransaction verifies that when A commits
// while LOB-only transaction B is open, A's checkpoint stays below B's START, or
// below B's first LOB event if the START is unknown.
func TestCommitCheckpointStaysBelowOpenLOBTransaction(t *testing.T) {
	tests := []struct {
		name      string
		omitStart bool
		want      replication.SCN
		txBEvents []*sqlredo.RedoEvent
	}{
		{
			name: "SecureFile locator and write",
			want: 99,
			txBEvents: []*sqlredo.RedoEvent{
				{
					SCN:           110,
					Operation:     sqlredo.OpSelectLobLocator,
					TransactionID: "txB",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
				},
				{
					SCN:           111,
					Operation:     sqlredo.OpLobWrite,
					TransactionID: "txB",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
				},
			},
		},
		{
			name: "deferred write only",
			want: 99,
			txBEvents: []*sqlredo.RedoEvent{
				{
					SCN:           110,
					Operation:     sqlredo.OpLobWrite,
					TransactionID: "txB",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
				},
			},
		},
		{
			name:      "START unknown stays below first LOB event",
			omitStart: true,
			want:      109,
			txBEvents: []*sqlredo.RedoEvent{
				{
					SCN:           110,
					Operation:     sqlredo.OpLobWrite,
					TransactionID: "txB",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
			pub := &publisherStub{}
			lm := newLogMiner(pub, cache)
			lm.cfg.LOBEnabled = true
			lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}

			if !tt.omitStart {
				require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
					SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txB",
				}))
			}
			for _, ev := range tt.txBEvents {
				require.NoError(t, lm.processRedoEvent(t.Context(), ev))
			}
			require.NotEmpty(t, len(lm.lobStates)+len(lm.pendingLOBWrites), "txB must hold LOB state")

			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN: 120, Operation: sqlredo.OpStart, TransactionID: "txA",
			}))
			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN:           121,
				Operation:     sqlredo.OpInsert,
				TransactionID: "txA",
				SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
				TableName:     sql.NullString{String: "U", Valid: true},
				SQLRedo:       sql.NullString{String: `insert into "TESTDB"."U" ("ID") values ('1')`, Valid: true},
			}))
			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN: 130, Operation: sqlredo.OpCommit, TransactionID: "txA",
			}))

			require.Len(t, pub.messages, 1)
			assert.Equal(t, tt.want, pub.messages[0].CheckpointSCN, "the checkpoint must stay below the START of txB (or its first LOB event if START is unknown)")
		})
	}
}

// TestLOBTransactionReleasesCheckpointOnEnd verifies that a transaction held by
// IncludeInLowWatermark no longer holds back the checkpoint after it commits or
// rolls back.
func TestLOBTransactionReleasesCheckpointOnEnd(t *testing.T) {
	for _, end := range []sqlredo.Operation{sqlredo.OpRollback, sqlredo.OpCommit} {
		t.Run(end.String(), func(t *testing.T) {
			cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
			lm := newLogMiner(&publisherStub{}, cache)
			lm.cfg.LOBEnabled = true
			lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}

			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txB",
			}))
			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN:           110,
				Operation:     sqlredo.OpLobWrite,
				TransactionID: "txB",
				SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
				TableName:     sql.NullString{String: "T", Valid: true},
				SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
			}))
			require.Equal(t, uint64(100), cache.LowWatermarkSCN(""), "txB must hold the checkpoint")

			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN: 120, Operation: end, TransactionID: "txB",
			}))
			assert.Equal(t, uint64(math.MaxUint64), cache.LowWatermarkSCN(""))
		})
	}
}

// TestLOBOnlyTransactionWithoutStartIsPublished verifies that a transaction with
// only LOB events is published when its START is not mined. This occurs after a
// restart from a checkpoint between the START and the first LOB event.
func TestLOBOnlyTransactionWithoutStartIsPublished(t *testing.T) {
	cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = true
	lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}

	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           110,
		Operation:     sqlredo.OpSelectLobLocator,
		TransactionID: "txB",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
	}))
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN:           111,
		Operation:     sqlredo.OpLobWrite,
		TransactionID: "txB",
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: " buf_c := 'hello';\n  dbms_lob.write(loc_c, 5, 1, buf_c);", Valid: true},
	}))
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 140, Operation: sqlredo.OpCommit, TransactionID: "txB",
	}))

	require.Len(t, pub.messages, 1, "the synthesized UPDATE must be published")
	data, ok := pub.messages[0].Data.(map[string]any)
	require.True(t, ok, "Data should be map[string]any")
	assert.Equal(t, "hello", data["DOC"])
	assert.Equal(t, replication.SCN(139), pub.messages[0].CheckpointSCN)
}

func newLogMiner(pub Publisher, cache TransactionCache) *LogMiner {
	return &LogMiner{
		publisher:        pub,
		txnCache:         cache,
		dmlParser:        sqlredo.NewParser(),
		log:              service.NewLoggerFromSlog(slog.Default()),
		cfg:              NewDefaultConfig(),
		lobStates:        make(map[sqlredo.TransactionID]*sqlredo.TxnLOBState),
		pendingLOBWrites: make(map[sqlredo.TransactionID][]*sqlredo.RedoEvent),
	}
}

type publisherStub struct {
	messages []*replication.MessageEvent
	// windows are the SCNs passed to CheckpointWindow, in call order.
	windows []replication.SCN
}

func (p *publisherStub) Publish(_ context.Context, msg *replication.MessageEvent) error {
	p.messages = append(p.messages, msg)
	return nil
}

func (p *publisherStub) CheckpointWindow(_ context.Context, scn replication.SCN) error {
	p.windows = append(p.windows, scn)
	return nil
}

func (*publisherStub) Close() {}

// TestIncludeInLowWatermark verifies IncludeInLowWatermark on each transaction
// cache implementation. A discarded transaction is one that exceeded the max
// event buffer of 1.
func TestIncludeInLowWatermark(t *testing.T) {
	ctx := t.Context()
	dml := &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}

	caches := map[string]func(maxEvents int) TransactionCache{
		"in memory": func(maxEvents int) TransactionCache {
			return NewInMemoryCache(maxEvents, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
		"connect cache resource": func(maxEvents int) TransactionCache {
			res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
			cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: maxEvents}
			return NewConnectCacheResource(res, cfg, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
	}

	tests := []struct {
		name         string
		maxEvents    int
		excludeTxnID sqlredo.TransactionID
		setup        func(t *testing.T, c TransactionCache)
		want         uint64
	}{
		{
			name: "marked transaction without events is counted at its start SCN",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
			},
			want: 100,
		},
		{
			name: "unmarked transaction without events is not counted",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
			},
			want: math.MaxUint64,
		},
		{
			name: "marking is idempotent",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
			},
			want: 100,
		},
		{
			name: "a later event does not change the start SCN",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
				require.NoError(t, c.AddEvent(ctx, "txA", 150, dml))
			},
			want: 100,
		},
		{
			name: "marking a missing transaction does nothing",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.IncludeInLowWatermark(ctx, "missing"))
			},
			want: math.MaxUint64,
		},
		{
			name:      "marking a discarded transaction does nothing",
			maxEvents: 1,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.AddEvent(ctx, "txA", 101, dml))
				require.NoError(t, c.AddEvent(ctx, "txA", 102, dml))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
			},
			want: math.MaxUint64,
		},
		{
			name:         "excluded transaction is not counted",
			excludeTxnID: "txA",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
				require.NoError(t, c.StartTransaction(ctx, "txB", 200))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txB"))
			},
			want: 200,
		},
		{
			name: "committed transaction is no longer counted",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
				require.NoError(t, c.CommitTransaction(ctx, "txA"))
			},
			want: math.MaxUint64,
		},
		{
			name: "rolled back transaction is no longer counted",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "txA", 100))
				require.NoError(t, c.IncludeInLowWatermark(ctx, "txA"))
				require.NoError(t, c.RollbackTransaction(ctx, "txA"))
			},
			want: math.MaxUint64,
		},
	}
	for cacheName, newCache := range caches {
		for _, test := range tests {
			t.Run(cacheName+"/"+test.name, func(t *testing.T) {
				c := newCache(test.maxEvents)
				test.setup(t, c)
				assert.Equal(t, test.want, c.LowWatermarkSCN(test.excludeTxnID))
			})
		}
	}
}

// RS_ID and SSN must survive both transaction cache kinds. The Connect cache
// resource stores events as JSON, so this also covers cache_resource.go.
func TestProcessRedoEventPropagatesRecordIdentity(t *testing.T) {
	// One transaction with one INSERT that carries a record identity.
	redoEvents := []*sqlredo.RedoEvent{
		{
			SCN:           100,
			Operation:     sqlredo.OpStart,
			TransactionID: "txA",
		},
		{
			SCN:           101,
			Operation:     sqlredo.OpInsert,
			TransactionID: "txA",
			SQLRedo:       sql.NullString{String: `insert into "TESTDB"."T" ("ID") values ('1')`, Valid: true},
			RSID:          sql.NullString{String: "0x000027.00001a33.0010", Valid: true},
			SSN:           sql.NullInt64{Int64: 2, Valid: true},
		},
		{
			SCN:           200,
			Operation:     sqlredo.OpCommit,
			TransactionID: "txA",
		},
	}

	caches := map[string]func() TransactionCache{
		"in-memory cache": func() TransactionCache {
			return NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
		"connect cache resource": func() TransactionCache {
			res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
			cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: 0}
			return NewConnectCacheResource(res, cfg, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
	}

	for name, newCache := range caches {
		t.Run(name, func(t *testing.T) {
			pub := &publisherStub{}
			lm := newLogMiner(pub, newCache())

			for _, ev := range redoEvents {
				require.NoError(t, lm.processRedoEvent(t.Context(), ev))
			}

			require.Len(t, pub.messages, 1)
			assert.Equal(t, "0x000027.00001a33.0010", pub.messages[0].RSID)
			assert.Equal(t, int64(2), pub.messages[0].SSN)
		})
	}
}

// Oracle gives every row of an array DML redo record (a bulk DELETE, for example)
// the same RS_ID and SSN. RowSeq numbers the rows of one record from 0 in redo
// order so that (RS_ID, SSN, RowSeq) identifies one row change. Rows of other
// records, even in the same transaction, start again at 0.
func TestProcessRedoEventNumbersRowsOfSharedRedoRecord(t *testing.T) {
	// --- Arrange ---
	pub := &publisherStub{}
	lm := newLogMiner(pub, NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default())))

	const (
		recA = "0x000027.00001a33.0010"
		recB = "0x000027.00001a34.0010"
	)

	// In an array DML, rows in the same record share RSID and SSN.
	// RowSeq must increment within a record and reset when RSID or SSN changes.
	scenario := []struct {
		description string
		rsID        string
		ssn         int64
		wantRowSeq  int
	}{
		{description: "recA row 0 (first in array DML)", rsID: recA, ssn: 0, wantRowSeq: 0},
		{description: "recA row 1 (increments)", rsID: recA, ssn: 0, wantRowSeq: 1},
		{description: "recA row 2 (increments)", rsID: recA, ssn: 0, wantRowSeq: 2},
		{description: "recB row 0 (new RSID resets)", rsID: recB, ssn: 0, wantRowSeq: 0},
		{description: "recB row 1 (new SSN resets)", rsID: recB, ssn: 1, wantRowSeq: 0},
	}

	// --- Act ---
	// 1. Begin transaction.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txA",
	}))

	// 2. Process DML events.
	for _, step := range scenario {
		require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
			SCN:           101,
			Operation:     sqlredo.OpDelete,
			TransactionID: "txA",
			SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
			TableName:     sql.NullString{String: "T", Valid: true},
			SQLRedo:       sql.NullString{String: `delete from "TESTDB"."T" where "ID" = '1'`, Valid: true},
			RSID:          sql.NullString{String: step.rsID, Valid: true},
			SSN:           sql.NullInt64{Int64: step.ssn, Valid: true},
		}))
	}

	// 3. Commit transaction to flush buffered events to the publisher.
	require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
		SCN: 200, Operation: sqlredo.OpCommit, TransactionID: "txA",
	}))

	// --- Assert ---
	require.Len(t, pub.messages, len(scenario))
	for i, step := range scenario {
		assert.Equal(t, step.wantRowSeq, pub.messages[i].RowSeq, "step %d: %s", i, step.description)
	}
}

func TestRowSeqCounter(t *testing.T) {
	type change struct {
		rsID string
		ssn  int64
	}
	const recA, recB = "0x000027.00001a33.0010", "0x000027.00001a34.0010"

	cases := []struct {
		name    string
		changes []change
		want    []int
	}{
		{
			name:    "single-row records stay at 0",
			changes: []change{{recA, 0}, {recB, 0}},
			want:    []int{0, 0},
		},
		{
			name:    "rows of one array record count up",
			changes: []change{{recA, 0}, {recA, 0}, {recA, 0}},
			want:    []int{0, 1, 2},
		},
		{
			name:    "a new RS_ID restarts the count",
			changes: []change{{recA, 0}, {recA, 0}, {recB, 0}, {recB, 0}},
			want:    []int{0, 1, 0, 1},
		},
		{
			name:    "a new SSN inside the same RS_ID restarts the count",
			changes: []change{{recA, 1}, {recA, 1}, {recA, 2}},
			want:    []int{0, 1, 0},
		},
		{
			name:    "events without RS_ID get 0 and do not disturb the count",
			changes: []change{{"", 0}, {"", 0}, {recA, 0}, {"", 0}, {recA, 0}},
			want:    []int{0, 0, 0, 0, 1},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var c rowSeqCounter
			got := make([]int, 0, len(tc.changes))
			for _, ch := range tc.changes {
				got = append(got, c.next(&sqlredo.DMLEvent{RSID: ch.rsID, SSN: ch.ssn}))
			}
			assert.Equal(t, tc.want, got)
		})
	}
}

// TestQueryLogMinerParallelFetching tests the log miner package's ability
// to process LOB data whilst fetching in the background.
func TestQueryLogMinerParallelFetching(t *testing.T) {
	t.Run("ordering across batches", func(t *testing.T) {
		// Not a multiple of the batch size; CSF pairs straddle batch boundaries.
		total := logMinerReadBatchSize*(logMinerReadAheadBatches+3) + 1
		lm, conn := newRowsMiner(t, &rowsSpec{total: total, csfEvery: 1})

		var got []string
		last, err := lm.queryLogMinerContents(t.Context(), conn, 0, 1<<40, 1, func(_ context.Context, ev *sqlredo.RedoEvent) error {
			got = append(got, ev.SQLRedo.String)
			return nil
		})
		require.NoError(t, err)
		// Row 0 is plain; pairs (1,2)...(total-2,total-1) join, including (499,500)
		// which straddles a batch boundary.
		require.Len(t, got, 1+total/2)
		assert.Equal(t, "r0", got[0])
		assert.Equal(t, "r1-ar2-b", got[1])
		assert.Equal(t, fmt.Sprintf("r%d-ar%d-b", total-2, total-1), got[len(got)-1])
		assert.Equal(t, uint64(total-1), last)
	})

	t.Run("incomplete CSF statement at end of results", func(t *testing.T) {
		// Rows: r0 plain, (r1,r2) joined, r3 is a dangling first fragment.
		lm, conn := newRowsMiner(t, &rowsSpec{total: 4, csfEvery: 1})

		var (
			got  []string
			scns []uint64
		)
		last, err := lm.queryLogMinerContents(t.Context(), conn, 0, 1<<40, 1, func(_ context.Context, ev *sqlredo.RedoEvent) error {
			got = append(got, ev.SQLRedo.String)
			scns = append(scns, ev.SCN)
			return nil
		})
		require.NoError(t, err)
		assert.Equal(t, []string{"r0", "r1-ar2-b", "r3-a"}, got)
		assert.Equal(t, []uint64{1, 2, 4}, scns)
		assert.Equal(t, uint64(4), last)
	})

	t.Run("fetch error mid CSF statement", func(t *testing.T) {
		// Rows 0..3 are scanned; r3 starts a statement that never completes.
		d := &rowsSpec{total: 100, csfEvery: 1, failAt: 4}
		lm, conn := newRowsMiner(t, d)

		var got []string
		last, err := lm.queryLogMinerContents(t.Context(), conn, 0, 1<<40, 1, func(_ context.Context, ev *sqlredo.RedoEvent) error {
			got = append(got, ev.SQLRedo.String)
			return nil
		})
		require.ErrorIs(t, err, errFetch)
		assert.Equal(t, []string{"r0", "r1-ar2-b"}, got, "incomplete statement must be dropped")
		assert.Equal(t, uint64(2), last)
		assert.True(t, d.closed.Load())
	})

	t.Run("process error stops reader", func(t *testing.T) {
		d := &rowsSpec{total: 100000}
		lm, conn := newRowsMiner(t, d)

		boom := errors.New("boom")
		calls := 0
		last, err := lm.queryLogMinerContents(t.Context(), conn, 0, 1<<40, 1, func(context.Context, *sqlredo.RedoEvent) error {
			calls++
			if calls == 10 {
				return boom
			}
			return nil
		})
		require.ErrorIs(t, err, boom)
		assert.Equal(t, uint64(9), last)
		assert.True(t, d.closed.Load(), "rows must be closed before returning")
	})

	t.Run("fetch error unchanged", func(t *testing.T) {
		d := &rowsSpec{total: 100000, failAt: logMinerReadBatchSize + 7}
		lm, conn := newRowsMiner(t, d)

		var n int
		last, err := lm.queryLogMinerContents(t.Context(), conn, 0, 1<<40, 1, func(context.Context, *sqlredo.RedoEvent) error {
			n++
			return nil
		})
		require.ErrorIs(t, err, errFetch)
		assert.Equal(t, logMinerReadBatchSize+7, n, "rows before the failure must all be processed")
		assert.Equal(t, uint64(n), last)
		assert.True(t, d.closed.Load())
	})

	t.Run("context cancel", func(t *testing.T) {
		d := &rowsSpec{total: 1 << 30}
		lm, conn := newRowsMiner(t, d)

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, err := lm.queryLogMinerContents(ctx, conn, 0, 1<<40, 1, func(context.Context, *sqlredo.RedoEvent) error {
			cancel()
			return ctx.Err()
		})
		require.Error(t, err)
		assert.True(t, d.closed.Load())
	})
}

func TestReadLogMinerRowsBatchesByRows(t *testing.T) {
	tests := []struct {
		name      string
		total     int
		fragments int
		want      []int // events per batch
	}{
		{name: "single row statements", total: 1200, fragments: 1, want: []int{500, 500, 200}},
		{name: "4 row statements", total: 2000, fragments: 4, want: []int{125, 125, 125, 125}},
		{name: "4 row statements partial last batch", total: 2200, fragments: 4, want: []int{125, 125, 125, 125, 50}},
		{name: "statement larger than a batch is not split", total: 1200, fragments: 600, want: []int{1, 1}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm, conn := newRowsMiner(t, &rowsSpec{total: test.total, fragments: test.fragments})
			rows, err := conn.QueryContext(t.Context(), "SELECT * FROM V$LOGMNR_CONTENTS")
			require.NoError(t, err)
			defer rows.Close()

			// Large enough that the reader never blocks.
			batches := make(chan []*sqlredo.RedoEvent, test.total)
			require.NoError(t, lm.readLogMinerRows(t.Context(), rows, batches, time.Now(), 0, 1<<40))
			close(batches)

			var (
				sizes []int
				n     int
			)
			for batch := range batches {
				sizes = append(sizes, len(batch))
				for _, ev := range batch {
					var want strings.Builder
					for i := range test.fragments {
						fmt.Fprintf(&want, "r%d,", n*test.fragments+i)
					}
					assert.Equal(t, want.String(), ev.SQLRedo.String)
					assert.Equal(t, uint64(n*test.fragments+1), ev.SCN, "first fragment's SCN")
					n++
				}
			}
			assert.Equal(t, test.want, sizes)
			assert.Equal(t, test.total/test.fragments, n)
		})
	}
}

type rowsSpec struct {
	total     int
	csfEvery  int // when > 0, rows (1,2), (3,4), ... are 2-fragment statements
	fragments int // when > 0, every statement spans this many rows; overrides csfEvery
	failAt    int // Next returns errFetch after this many rows when > 0
	closed    atomic.Bool
}

func newRowsMiner(t *testing.T, d *rowsSpec) (*LogMiner, *sql.Conn) {
	t.Helper()
	conn, fc := newFakeSQLConn(t, nil)
	fc.contentRows = func() driver.Rows { return &genRows{d: d} }

	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	return lm, conn
}

var errFetch = errors.New("fetch failed")

type genRows struct {
	fakeContentRows
	d *rowsSpec
	n int
}

func (r *genRows) Close() error { r.d.closed.Store(true); return nil }

// Row n has SCN n+1. With csfEvery, odd rows start a statement (CSF=1) that the
// following even row completes.
func (r *genRows) Next(dest []driver.Value) error {
	if r.d.failAt > 0 && r.n >= r.d.failAt {
		return errFetch
	}
	if r.n >= r.d.total {
		return io.EOF
	}
	n := r.n
	r.n++
	csf, sqlText, scn := int64(0), fmt.Sprintf("r%d", n), int64(n+1)
	if r.d.fragments > 0 {
		sqlText = fmt.Sprintf("r%d,", n)
		if n%r.d.fragments != r.d.fragments-1 {
			csf = 1
		}
	} else if r.d.csfEvery > 0 && n > 0 {
		if n%2 == 1 {
			csf, sqlText = 1, fmt.Sprintf("r%d-a", n)
		} else {
			sqlText = fmt.Sprintf("r%d-b", n)
		}
	}
	copy(dest, []driver.Value{scn, sqlText, int64(1), "T", "S", time.Now(), []byte("xidxidxi"), nil, csf, "u", nil, nil})
	return nil
}

func TestReadAheadBatches(t *testing.T) {
	for _, tt := range []struct {
		prefetchRows int
		want         int
	}{
		{0, 4},
		{500, 4},
		{1000, 4},
		{2000, 4},
		{2001, 5},
		{10000, 20},
	} {
		t.Run(fmt.Sprint(tt.prefetchRows), func(t *testing.T) {
			assert.Equal(t, tt.want, readAheadBatches(tt.prefetchRows))
		})
	}
}

func TestWallClockIn(t *testing.T) {
	ny, err := time.LoadLocation("America/New_York")
	require.NoError(t, err)

	utc := func(y int, mo time.Month, d, h, mi, s, ns int) time.Time {
		return time.Date(y, mo, d, h, mi, s, ns, time.UTC)
	}

	tests := []struct {
		name string
		in   time.Time
		loc  *time.Location
		want time.Time
	}{
		{
			name: "nil location returns input unchanged",
			in:   utc(2026, 1, 15, 3, 12, 0, 0),
			loc:  nil,
			want: utc(2026, 1, 15, 3, 12, 0, 0),
		},
		{
			name: "zero time returns input unchanged",
			in:   time.Time{},
			loc:  ny,
			want: time.Time{},
		},
		{
			name: "winter wall-clock is EST (UTC-5)",
			in:   utc(2026, 1, 15, 3, 12, 0, 0),
			loc:  ny,
			want: utc(2026, 1, 15, 8, 12, 0, 0),
		},
		{
			name: "summer wall-clock is EDT (UTC-4)",
			in:   utc(2026, 7, 15, 3, 12, 0, 0),
			loc:  ny,
			want: utc(2026, 7, 15, 7, 12, 0, 0),
		},
		{
			name: "fixed offset from the database (UTC-5)",
			in:   utc(2026, 1, 15, 3, 12, 0, 0),
			loc:  time.FixedZone("", -5*3600),
			want: utc(2026, 1, 15, 8, 12, 0, 0),
		},
		{
			name: "fixed half-hour offset (UTC+5:30)",
			in:   utc(2026, 1, 15, 3, 12, 0, 0),
			loc:  time.FixedZone("", 5*3600+30*60),
			want: utc(2026, 1, 14, 21, 42, 0, 0),
		},
		{
			name: "wall fields are used, not the instant, when input is labelled in another zone",
			in:   time.Date(2026, 1, 15, 3, 12, 0, 0, time.FixedZone("minus5", -5*3600)),
			loc:  ny,
			want: utc(2026, 1, 15, 8, 12, 0, 0),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := wallClockIn(test.in, test.loc)
			assert.Equal(t, test.want.UnixMilli(), got.UnixMilli())
		})
	}
}

// newCapMiner builds a miner over the fake database with a single online redo
// file covering every SCN the tests use.
func newCapMiner(t *testing.T, cfg *Config) (*LogMiner, *sql.Conn, *fakeConn) {
	t.Helper()
	files := []*LogFile{{FileName: "a.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100}}
	conn, fc := newFakeSQLConn(t, files)
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	return lm, conn, fc
}

func TestCappedTip(t *testing.T) {
	tests := []struct {
		name        string
		pos         dbPosition
		want        uint64
		errContains string
	}{
		{name: "written redo ahead of current SCN does not cap", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1500, hasWrittenRedo: true}, want: 1000},
		{name: "written-1 equal to current SCN does not cap", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1001, hasWrittenRedo: true}, want: 1000},
		{name: "written redo equal to current SCN caps one below it", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1000, hasWrittenRedo: true}, want: 999},
		{name: "written redo below current SCN caps", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 900, hasWrittenRedo: true}, want: 899},
		{name: "written redo of 1 gives tip 0 without underflow", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1, hasWrittenRedo: true}, want: 0},
		{name: "unknown written redo is an error", pos: dbPosition{currentSCN: 1000}, errContains: "no open redo thread"},
		{name: "unknown written redo with a stale value is an error", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 900}, errContains: "no open redo thread"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm, _, _ := newCapMiner(t, NewDefaultConfig())
			got, err := lm.cappedTip(test.pos)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestCapStallWarnerObserve(t *testing.T) {
	base := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	steps := []struct {
		name      string
		capped    bool
		tip       uint64
		currentSC uint64
		offset    time.Duration
		wantWarn  bool
		wantHeld  time.Duration
		wantSince uint64
	}{
		{"first sight does not warn", true, 100, 500, 0, false, 0, 500},
		{"no warn before one minute", true, 100, 600, capStallWarnAfter - time.Second, false, capStallWarnAfter - time.Second, 500},
		{"warn at one minute when CURRENT_SCN grew", true, 100, 700, capStallWarnAfter, true, capStallWarnAfter, 500},
		{"no repeat right after a warning", true, 100, 800, capStallWarnAfter + time.Second, false, capStallWarnAfter + time.Second, 500},
		{"no repeat before another minute", true, 100, 900, 2*capStallWarnAfter - time.Second, false, 2*capStallWarnAfter - time.Second, 500},
		{"second warn after another minute", true, 100, 1000, 2 * capStallWarnAfter, true, 2 * capStallWarnAfter, 500},
		{"tip change resets", true, 101, 1100, 3 * capStallWarnAfter, false, 0, 1100},
		{"no warn at one minute when CURRENT_SCN did not grow", true, 101, 1100, 4 * capStallWarnAfter, false, capStallWarnAfter, 1100},
		{"warn once CURRENT_SCN grows after a long hold", true, 101, 1101, 4*capStallWarnAfter + time.Second, true, capStallWarnAfter + time.Second, 1100},
		{"uncapped observation resets", false, 0, 1200, 5 * capStallWarnAfter, false, 0, 0},
		{"same tip after reset restarts the clock", true, 101, 1300, 5*capStallWarnAfter + time.Second, false, 0, 1300},
		{"same tip after reset can warn again", true, 101, 1400, 6*capStallWarnAfter + time.Second, true, capStallWarnAfter, 1300},
	}

	var w capStallWarner
	for _, step := range steps {
		warn, held, since := w.observe(step.capped, step.tip, step.currentSC, base.Add(step.offset))
		assert.Equal(t, step.wantWarn, warn, step.name)
		assert.Equal(t, step.wantHeld, held, step.name)
		assert.Equal(t, step.wantSince, since, step.name)
	}
}

func TestCappedTipStallWarning(t *testing.T) {
	newLogged := func(t *testing.T) (*LogMiner, *lockedBuffer) {
		lm, _, _ := newCapMiner(t, NewDefaultConfig())
		buf := &lockedBuffer{}
		lm.log = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
		return lm, buf
	}
	pos := dbPosition{currentSCN: 1000, writtenRedoSCN: 900, hasWrittenRedo: true}

	t.Run("stalled tip logs a warning", func(t *testing.T) {
		lm, buf := newLogged(t)
		lm.capWarner = capStallWarner{tip: 899, since: time.Now().Add(-2 * capStallWarnAfter), sinceSCN: 500}
		tip, err := lm.cappedTip(pos)
		require.NoError(t, err)
		assert.Equal(t, uint64(899), tip)
		assert.Contains(t, buf.String(), "level=WARN")
		assert.Contains(t, buf.String(), "held at SCN 899")
		assert.Contains(t, buf.String(), "from SCN 500 to 1000")
		assert.Contains(t, buf.String(), "written only up to SCN 900")
	})

	t.Run("normal capping logs nothing", func(t *testing.T) {
		lm, buf := newLogged(t)
		for range 5 {
			_, err := lm.cappedTip(pos)
			require.NoError(t, err)
		}
		assert.Empty(t, buf.String())
	})
}

func TestQueryPositionWrittenRedo(t *testing.T) {
	t.Run("reads the written redo SCN", func(t *testing.T) {
		lm, conn, fc := newCapMiner(t, NewDefaultConfig())
		fc.currentSCN, fc.writtenRedoSCN = 5000, 4000
		pos, err := lm.queryPosition(t.Context(), conn)
		require.NoError(t, err)
		assert.Equal(t, dbPosition{currentSCN: 5000, writtenRedoSCN: 4000, hasWrittenRedo: true}, pos)
	})

	t.Run("NULL means unknown", func(t *testing.T) {
		lm, conn, fc := newCapMiner(t, NewDefaultConfig())
		fc.currentSCN, fc.writtenRedoNull = 5000, true
		pos, err := lm.queryPosition(t.Context(), conn)
		require.NoError(t, err)
		assert.False(t, pos.hasWrittenRedo)
	})
}

// redoStore is a scripted redo stream. Rows are returned by the fake
// V$LOGMNR_CONTENTS query only if they are inside the bound range and have
// been written, as LogMiner withholds redo the log writer has not written.
type redoStore struct {
	fc   *fakeConn
	rows []redoStoreRow
	// served counts how many times each row SCN was returned by a contents query.
	served map[uint64]int
}

type redoStoreRow struct {
	scn  uint64
	op   int64
	xid  []byte
	sql  string
	cscn any
}

// addTxn adds a START, an INSERT and a COMMIT at consecutive SCNs from startSCN.
func (s *redoStore) addTxn(xid string, startSCN uint64) {
	insertSCN, commitSCN := startSCN+1, startSCN+2
	s.rows = append(s.rows,
		redoStoreRow{scn: startSCN, op: 6, xid: []byte(xid)},
		redoStoreRow{scn: insertSCN, op: 1, xid: []byte(xid), sql: `insert into "S"."T"("ID") values ('1');`},
		redoStoreRow{scn: commitSCN, op: 7, xid: []byte(xid), cscn: int64(commitSCN)},
	)
}

func newRedoStore(fc *fakeConn) *redoStore {
	s := &redoStore{fc: fc, served: map[uint64]int{}}
	// contentRows is called with fc.mu held, so fc fields can be read directly.
	fc.contentRows = func() driver.Rows {
		call := fc.contentCalls[len(fc.contentCalls)-1]
		lo, hi := uint64(call.args[0].(int64)), uint64(call.args[1].(int64))
		written := fc.writtenRedoSCN
		if written == 0 {
			written = fc.currentSCN + 1
		}
		wall := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		var out [][]driver.Value
		for _, r := range s.rows {
			// Redo is only returned once written: SCN below the written redo SCN.
			if r.scn <= lo || r.scn > hi || r.scn >= written {
				continue
			}
			s.served[r.scn]++
			var sqlText any
			var tbl, owner any
			if r.sql != "" {
				sqlText, tbl, owner = r.sql, "T", "S"
			}
			out = append(out, []driver.Value{int64(r.scn), sqlText, r.op, tbl, owner, wall, r.xid, r.cscn, int64(0), "u", nil, nil})
		}
		return &staticContentRows{rows: out}
	}
	return s
}

// cappedMiner builds a miner for the given window strategy over the fake
// database with every cycle eligible to run (no minimum window).
func cappedMiner(t *testing.T, strategy WindowStrategy) (*LogMiner, *sql.Conn, *fakeConn, *publisherStub) {
	t.Helper()
	cfg := NewDefaultConfig()
	cfg.WindowStrategy = strategy
	// 1 rather than 0: the adaptive window shrinks towards this minimum.
	cfg.MinSCNWindowSize = 1
	lm, conn, fc := newCapMiner(t, cfg)
	pub := &publisherStub{}
	lm.publisher = pub
	return lm, conn, fc, pub
}

func TestMiningCycleWrittenRedoCap(t *testing.T) {
	const start = uint64(100_000)
	for _, strategy := range []WindowStrategy{WindowStrategySCNWindow, WindowStrategyRedoVolume} {
		t.Run(string(strategy), func(t *testing.T) {
			t.Run("tip is capped, then the remainder is mined exactly once", func(t *testing.T) {
				lm, conn, fc, _ := cappedMiner(t, strategy)
				lm.currentSCN = start
				const current, written = uint64(100_500), uint64(100_400)
				fc.currentSCN, fc.writtenRedoSCN = current, written
				capTip := written - 1

				caughtUp, err := lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp, "caught up means the capped tip was reached")
				assert.Equal(t, capTip, lm.currentSCN, "position advances only to the capped tip")
				assert.Equal(t, []any{int64(start), int64(capTip)}, fc.lastContentArgs(t), "contents query upper bind is the capped tip")

				// The log writer catches up.
				fc.writtenRedoSCN = current + 1
				lm.windowSize = lm.cfg.SCNWindowSize // the adaptive window shrank after the uncapped first cycle
				caughtUp, err = lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp)
				assert.Equal(t, current, lm.currentSCN)
				assert.Equal(t, []any{int64(capTip), int64(current)}, fc.lastContentArgs(t), "the range between the cap and the old current SCN is queried next, contiguously")
				assert.Equal(t, 2, fc.contentCallCount())
			})

			t.Run("cycle is skipped when the capped tip is not above the position", func(t *testing.T) {
				for name, written := range map[string]uint64{
					"tip equals position": start + 1,
					"tip below position":  start - 500,
					"written redo of 1":   1,
				} {
					t.Run(name, func(t *testing.T) {
						lm, conn, fc, _ := cappedMiner(t, strategy)
						lm.currentSCN = start
						fc.currentSCN, fc.writtenRedoSCN = start+5000, written

						caughtUp, err := lm.miningCycle(t.Context(), conn)
						require.NoError(t, err)
						assert.True(t, caughtUp)
						assert.Equal(t, start, lm.currentSCN)
						assert.Zero(t, fc.count("START_LOGMNR"), "no session started")
						assert.Zero(t, fc.contentCallCount(), "no contents query")
					})
				}
			})

			t.Run("unknown written redo is an error", func(t *testing.T) {
				lm, conn, fc, _ := cappedMiner(t, strategy)
				fc.currentSCN, fc.writtenRedoNull = 5000, true
				lm.currentSCN = 100

				_, err := lm.miningCycle(t.Context(), conn)
				require.ErrorContains(t, err, "no open redo thread")
				assert.Zero(t, fc.count("START_LOGMNR"))
				assert.Empty(t, fc.contentCalls)
				assert.Equal(t, uint64(100), lm.currentSCN)
			})

			t.Run("a cycle is skipped when the cap makes the gap smaller than the minimum window", func(t *testing.T) {
				lm, conn, fc, _ := cappedMiner(t, strategy)
				lm.cfg.MinSCNWindowSize = 1000
				lm.currentSCN = start
				// Uncapped there are 5000 SCNs to mine; capped only 100.
				fc.currentSCN, fc.writtenRedoSCN = start+5000, start+101

				caughtUp, err := lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp)
				assert.Zero(t, fc.contentCallCount())
				assert.Equal(t, start, lm.currentSCN)
			})
		})
	}
}

// TestMiningCycleWrittenRedoCapDoesNotSkipUnwrittenRows is the regression test
// for the data loss: rows at and just below CURRENT_SCN that the log writer has
// not yet written are not returned by LogMiner. Without the cap the position
// advanced to CURRENT_SCN past them and they were lost for good.
func TestMiningCycleWrittenRedoCapDoesNotSkipUnwrittenRows(t *testing.T) {
	const start = uint64(100_000)
	for _, strategy := range []WindowStrategy{WindowStrategySCNWindow, WindowStrategyRedoVolume} {
		t.Run(string(strategy), func(t *testing.T) {
			lm, conn, fc, pub := cappedMiner(t, strategy)
			lm.currentSCN = start

			const current = uint64(100_500)
			store := newRedoStore(fc)
			store.addTxn("xid00001", 100_100) // written: SCNs 100100-100102
			store.addTxn("xid00002", 100_495) // just below CURRENT_SCN, not written yet: 100495-100497
			store.addTxn("xid00003", 100_498) // commits at CURRENT_SCN, not written yet: 100498-100500

			fc.currentSCN = current
			fc.writtenRedoSCN = 100_450 // LogMiner returns nothing at or above this yet

			_, err := lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
			require.Len(t, pub.messages, 1, "only the written transaction is delivered in the first cycle")
			assert.Equal(t, uint64(100_449), lm.currentSCN)
			for _, r := range store.rows {
				if r.scn >= 100_495 {
					assert.Zero(t, store.served[r.scn], "unwritten row at SCN %d was visible", r.scn)
				}
			}

			// The writer catches up, and later activity moves CURRENT_SCN on.
			fc.currentSCN, fc.writtenRedoSCN = 100_600, 100_601
			lm.windowSize = lm.cfg.SCNWindowSize // the adaptive window shrank after the first cycle
			_, err = lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
			assert.Equal(t, uint64(100_600), lm.currentSCN)
			require.Len(t, pub.messages, 3, "the rows at and just below the old CURRENT_SCN are delivered by the later cycle")

			// Every row was served exactly once: nothing skipped, nothing re-mined.
			for _, r := range store.rows {
				assert.Equal(t, 1, store.served[r.scn], "row at SCN %d", r.scn)
			}
		})
	}
}

func TestWrapThreadViewError(t *testing.T) {
	ora := func(code int) error {
		return fmt.Errorf("fetching: %w", &goora.OracleError{ErrCode: code, ErrMsg: fmt.Sprintf("ORA-%05d: failed", code)})
	}
	tests := []struct {
		name     string
		err      error
		wantHint bool
	}{
		{name: "ORA-00942", err: ora(942), wantHint: true},
		{name: "ORA-01031", err: ora(1031), wantHint: true},
		{name: "other ORA code", err: ora(1555)},
		{name: "non-Oracle error", err: errors.New("connection reset")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := wrapThreadViewError(test.err)
			require.ErrorIs(t, got, test.err)
			if test.wantHint {
				require.ErrorContains(t, got, "GRANT SELECT ON V_$THREAD")
				var oraErr *goora.OracleError
				require.ErrorAs(t, got, &oraErr, "the original error stays reachable")
			} else {
				assert.Equal(t, test.err, got, "unrelated errors pass through unchanged")
				assert.NotContains(t, got.Error(), "V_$THREAD")
			}
		})
	}

	t.Run("nil passes through", func(t *testing.T) {
		assert.NoError(t, wrapThreadViewError(nil))
	})
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// A LOB_WRITE whose doubled quotes the declared length does not explain is
// unescaped on a guess. The write must be logged with its SCN so that a value
// changed this way can be traced.
func TestLOBWriteLengthMismatchIsLogged(t *testing.T) {
	tests := []struct {
		name     string
		write    string
		wantWarn bool
	}{
		{
			name:     "length matches neither reading",
			write:    " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 99, 1, buf_c);",
			wantWarn: true,
		},
		{
			name:  "length matches the unescaped reading",
			write: " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 12, 1, buf_c);",
		},
		{
			name:  "length matches the raw reading",
			write: " buf_c := 'say ''hi'' now';\n  dbms_lob.write(loc_c, 14, 1, buf_c);",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			logs := &logRecorder{}
			cache := NewInMemoryCache(0, service.MockResources().Metrics(), logs.logger())
			lm := newLogMiner(&publisherStub{}, cache)
			lm.log = logs.logger()
			lm.cfg.LOBEnabled = true
			lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}

			events := []*sqlredo.RedoEvent{
				{SCN: 100, Operation: sqlredo.OpStart, TransactionID: "txA"},
				{
					SCN:           103,
					Operation:     sqlredo.OpSelectLobLocator,
					TransactionID: "txA",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`, Valid: true},
				},
				{
					SCN:           104,
					Operation:     sqlredo.OpLobWrite,
					TransactionID: "txA",
					SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
					TableName:     sql.NullString{String: "T", Valid: true},
					SQLRedo:       sql.NullString{String: tc.write, Valid: true},
				},
			}
			for _, ev := range events {
				require.NoError(t, lm.processRedoEvent(t.Context(), ev))
			}

			warnings := logs.lines(slog.LevelWarn, "LOB_WRITE declares")
			if !tc.wantWarn {
				assert.Empty(t, warnings)
				return
			}
			require.Len(t, warnings, 1)
			assert.Contains(t, warnings[0], "scn=104")
			assert.Contains(t, warnings[0], "txn=txA")
			assert.Contains(t, warnings[0], "TESTDB.T")
			assert.Contains(t, warnings[0], "column=DOC")
		})
	}
}

func TestRowCheckpointSCN(t *testing.T) {
	const (
		start  = uint64(900)
		commit = uint64(1000)
	)
	tests := []struct {
		name         string
		lowWatermark uint64
		last         bool
		want         uint64
	}{
		{name: "last row, no other open txn", lowWatermark: math.MaxUint64, last: true, want: commit - 1},
		{name: "non-last row, no other open txn", lowWatermark: math.MaxUint64, last: false, want: start - 1},
		{name: "last row, other txn started before commit", lowWatermark: 950, last: true, want: 949},
		{name: "non-last row, other txn started after this txn start", lowWatermark: 950, last: false, want: start - 1},
		{name: "non-last row, other txn started before this txn start", lowWatermark: 850, last: false, want: 849},
		{name: "last row, low watermark above commit", lowWatermark: commit + 50, last: true, want: commit - 1},
		{name: "last row, low watermark equals commit", lowWatermark: commit, last: true, want: commit - 1},
		{name: "non-last row, low watermark above commit", lowWatermark: commit + 50, last: false, want: start - 1},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, rowCheckpointSCN(commit, start, test.lowWatermark, test.last))
		})
	}
}

// TestCommitCheckpointPerRow regression-tests CON-835: every published row but
// the last carries a checkpoint below the transaction's start SCN.
func TestCommitCheckpointPerRow(t *testing.T) {
	const (
		txStart  = uint64(900)
		txCommit = uint64(1000)
	)
	insert := func() *sqlredo.DMLEvent {
		return &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Schema: "TESTDB", Table: "T", Data: map[string]any{"ID": "1"}}
	}

	tests := []struct {
		name   string
		bStart uint64 // 0 means no other open transaction
		extra  []*sqlredo.DMLEvent
		lob    bool
		want   []replication.SCN
	}{
		{name: "no other open txn", want: []replication.SCN{899, 899, 999}},
		{name: "other txn starts after this txn", bStart: 950, want: []replication.SCN{899, 899, 949}},
		{name: "other txn starts before this txn", bStart: 850, want: []replication.SCN{849, 849, 849}},
		{
			name: "last buffered event is a suppressed LOB-only update",
			lob:  true,
			extra: []*sqlredo.DMLEvent{{
				Operation: sqlredo.OpUpdate, Schema: "TESTDB", Table: "T",
				Data: map[string]any{"DESC": "x"},
			}},
			want: []replication.SCN{899, 899, 999},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
			pub := &publisherStub{}
			lm := newLogMiner(pub, cache)
			if test.lob {
				lm.lobColTypes = map[string]string{"TESTDB.T.DESC": "CLOB"}
			}

			require.NoError(t, cache.StartTransaction(t.Context(), "txA", txStart))
			for range 3 {
				require.NoError(t, cache.AddEvent(t.Context(), "txA", txStart, insert()))
			}
			for _, ev := range test.extra {
				require.NoError(t, cache.AddEvent(t.Context(), "txA", txStart, ev))
			}
			if test.bStart != 0 {
				require.NoError(t, cache.StartTransaction(t.Context(), "txB", test.bStart))
				require.NoError(t, cache.AddEvent(t.Context(), "txB", test.bStart, insert()))
			}

			require.NoError(t, lm.processRedoEvent(t.Context(), &sqlredo.RedoEvent{
				SCN: txCommit, Operation: sqlredo.OpCommit, TransactionID: "txA",
			}))

			var got []replication.SCN
			for _, m := range pub.messages {
				got = append(got, m.CheckpointSCN)
			}
			assert.Equal(t, test.want, got,
				"a restart after acking an early row must re-mine the transaction, so only the last row may checkpoint at or past its start")
		})
	}
}

type crashEvent struct {
	op      string
	scn     uint64
	txn, id string
}

func (e crashEvent) redo() *sqlredo.RedoEvent {
	ev := &sqlredo.RedoEvent{SCN: e.scn, TransactionID: sqlredo.TransactionID(e.txn)}
	switch e.op {
	case "start":
		ev.Operation = sqlredo.OpStart
	case "commit":
		ev.Operation = sqlredo.OpCommit
	case "insert":
		ev.Operation = sqlredo.OpInsert
		ev.SchemaName = sql.NullString{String: "S", Valid: true}
		ev.TableName = sql.NullString{String: "T", Valid: true}
		ev.SQLRedo = sql.NullString{String: fmt.Sprintf(`insert into "S"."T" ("ID") values ('%s')`, e.id), Valid: true}
		ev.RSID = sql.NullString{String: e.id, Valid: true}
	}
	return ev
}

// mine runs events through a fresh LogMiner and returns each published row's
// RSID (the event id) and checkpoint SCN.
func mine(t *testing.T, events []crashEvent) (ids []string, cps []uint64) {
	t.Helper()
	pub := &publisherStub{}
	lm := newLogMiner(pub, NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default())))
	for _, e := range events {
		require.NoError(t, lm.processRedoEvent(t.Context(), e.redo()))
	}
	for _, m := range pub.messages {
		ids = append(ids, m.RSID)
		cps = append(cps, uint64(m.CheckpointSCN))
	}
	return ids, cps
}

// lostAfterRestart simulates a crash after every ack position: the persisted
// checkpoint is that row's SCN and the restart mines only SCN > checkpoint.
// It returns a description of every row that is then never delivered.
func lostAfterRestart(t *testing.T, events []crashEvent) []string {
	t.Helper()
	ids, cps := mine(t, events)
	var lost []string
	for k := range ids {
		var rest []crashEvent
		for _, e := range events {
			if e.scn > cps[k] {
				rest = append(rest, e)
			}
		}
		again, _ := mine(t, rest)
		seen := map[string]bool{}
		for _, id := range ids[:k+1] {
			seen[id] = true
		}
		for _, id := range again {
			seen[id] = true
		}
		for _, id := range ids[k+1:] {
			if !seen[id] {
				lost = append(lost, fmt.Sprintf("ack of rows 0..%d persists SCN %d, then row %s is lost", k, cps[k], id))
			}
		}
	}
	return lost
}

// TestNoRowLostAfterRestart regression-tests CON-835 and CON-836: a crash
// after any acked row must not lose a row on restart, which mines only SCN >
// the persisted checkpoint.
func TestNoRowLostAfterRestart(t *testing.T) {
	tests := []struct {
		name   string
		events []crashEvent
	}{
		{"another transaction's redo at the commit SCN", []crashEvent{
			{"start", 10, "A", ""},
			{"insert", 11, "A", "a1"},
			{"commit", 20, "A", ""},
			{"start", 20, "B", ""},
			{"insert", 20, "B", "b1"},
			{"commit", 30, "B", ""},
		}},
		{"another transaction entirely at the commit SCN", []crashEvent{
			{"start", 10, "A", ""},
			{"insert", 11, "A", "a1"},
			{"commit", 20, "A", ""},
			{"start", 20, "B", ""},
			{"insert", 20, "B", "b1"},
			{"commit", 20, "B", ""},
		}},
		{"batch ends inside a transaction", []crashEvent{
			{"start", 10, "A", ""}, {"insert", 11, "A", "a1"}, {"insert", 12, "A", "a2"}, {"commit", 20, "A", ""},
		}},
		{"interleaved transactions", []crashEvent{
			{"start", 10, "A", ""},
			{"insert", 11, "A", "a1"},
			{"start", 12, "B", ""},
			{"insert", 13, "B", "b1"},
			{"commit", 20, "A", ""},
			{"insert", 21, "B", "b2"},
			{"commit", 30, "B", ""},
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Empty(t, lostAfterRestart(t, test.events))
		})
	}
}
