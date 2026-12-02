// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	_ "github.com/sijms/go-ora/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	tcexec "github.com/testcontainers/testcontainers-go/exec"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	_ "github.com/redpanda-data/benthos/v4/public/components/pure"
	"github.com/redpanda-data/benthos/v4/public/schema"
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/license"
)

func TestIntegrationOracleDBCDCSnapshotAndStreaming(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSnapshotAndStreaming)
}

func testSnapshotAndStreaming(t *testing.T, mode oracledbtest.StreamMode) {
	// multi-tenanted mode, allowing users access to logs across various PDBs
	t.Run("CDB Mode", func(t *testing.T) {
		// SetupCDBTestWithPDB starts Oracle Free, connects to CDB$ROOT for the
		// connector, and returns a FREEPDB1 connection for test data setup.
		cdbConnStr, pdbDB, pdbName := oracledbtest.SetupCDBTestWithPDB(t)

		require.NoError(t, pdbDB.CreatePDBTableWithSupplementalLoggingIfNotExists(t.Context(), pdbDB.Schema+".mtfoo", "CREATE TABLE "+pdbDB.Schema+".mtfoo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, pdbDB.CreatePDBTableWithSupplementalLoggingIfNotExists(t.Context(), pdbDB.Schema2+".mtbar", "CREATE TABLE "+pdbDB.Schema2+".mtbar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

		// Insert 1000 rows into each table for snapshot verification (2000 total).
		want := 2000
		for range 1000 {
			pdbDB.MustExec("INSERT INTO " + pdbDB.Schema + ".mtfoo (id) VALUES (DEFAULT)")
			pdbDB.MustExec("INSERT INTO " + pdbDB.Schema2 + ".mtbar (id) VALUES (DEFAULT)")
		}

		var (
			batch  oracledbtest.Batch
			stream *service.Stream
			err    error
		)
		t.Log("Launching component in CDB mode...")
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + cdbConnStr + `?prefetch_rows=5000
  pdb_name: ` + pdbName + `
  snapshot_mode: snapshot_and_stream
  max_parallel_snapshot_tables: 2
  snapshot_max_batch_size: 10` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + pdbDB.Schema + `.MTFOO", "` + pdbDB.Schema2 + `.MTBAR"]
  batching:
    count: 500`

			var logBuf oracledbtest.SyncBuffer
			logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelDebug}))
			stream = oracledbtest.StartPipelineWithLogger(t, cfg, logger, batch.Consumer(t))

			assert.Eventually(t, func() bool {
				return strings.Contains(logBuf.String(), "Using PREFETCH_ROWS value of 5000 from connection_string")
			}, time.Minute*3, time.Millisecond*500, "expected prefetch rows of 5000")

			t.Log("Verifying snapshot changes from FREEPDB1...")
			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)
		}

		t.Log("Verifying streaming changes from FREEPDB1...")
		{
			want := 2000
			_, err = pdbDB.Exec(`
BEGIN
	FOR i IN 1..1000 LOOP
		INSERT INTO ` + pdbDB.Schema + `.mtfoo (id) VALUES (DEFAULT);
		INSERT INTO ` + pdbDB.Schema2 + `.mtbar (id) VALUES (DEFAULT);
	END LOOP;
	COMMIT;
END;`)
			require.NoError(t, err)

			batch.Reset()

			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)
		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	// single tenant mode
	t.Run("Non-CDB Mode", func(t *testing.T) {
		// Create tables
		connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema2+".bar", "CREATE TABLE "+db.Schema2+".bar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

		// Insert 3000 rows across tables for initial snapshot streaming
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO " + db.Schema + ".foo (id) VALUES (DEFAULT)")
			db.MustExec("INSERT INTO " + db.Schema + ".foo2 (id) VALUES (DEFAULT)")
			db.MustExec("INSERT INTO " + db.Schema2 + ".bar (id) VALUES (DEFAULT)")
		}

		var (
			batch  oracledbtest.Batch
			stream *service.Stream
		)
		t.Log("Launching component...")
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  max_parallel_snapshot_tables: 3
  snapshot_max_batch_size: 10
  prefetch_rows: 2000` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2", "` + db.Schema2 + `.BAR"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]
  batching:
    count: 500`

			var logBuf oracledbtest.SyncBuffer
			logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelDebug}))
			stream = oracledbtest.StartPipelineWithLogger(t, cfg, logger, batch.Consumer(t))

			assert.Eventually(t, func() bool {
				return strings.Contains(logBuf.String(), "Using PREFETCH_ROWS value of 2000 from configuration")
			}, time.Minute*3, time.Millisecond*500, "expected prefetch rows of 5000")

			t.Log("Verifying snapshot changes...")
			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)
		}

		t.Log("Verifying streaming changes...")
		{
			// Insert 3000 rows across tables for initial streaming
			want := 3000
			_, err := db.Exec(`
	BEGIN
		FOR i IN 1..1000 LOOP
			INSERT INTO ` + db.Schema + `.foo (id) VALUES (DEFAULT);
			INSERT INTO ` + db.Schema + `.foo2 (id) VALUES (DEFAULT);
			INSERT INTO ` + db.Schema2 + `.bar (id) VALUES (DEFAULT);
		END LOOP;
		COMMIT;
	END;`)
			require.NoError(t, err)

			batch.Reset()

			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)
		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})
}

func TestIntegrationOracleDBCDCSnapshot(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSnapshot)
}

func testSnapshot(t *testing.T, mode oracledbtest.StreamMode) {
	t.Run("range-based partitioned tables", func(t *testing.T) {
		// Create tables
		connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema2+".bar", "CREATE TABLE "+db.Schema2+".bar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".small", "CREATE TABLE "+db.Schema+".small (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

		// bulk insert snapshot rows. FOO2's statistics are set to a stale 1000 rows and the other
		// tables have none, so planning counts their rows: each large table has enough for 3
		// chunks of 10,000 rows, the small one too few to chunk.
		const (
			rowsPerTable = 30000
			smallRows    = 1000
		)
		tableNames := []string{db.Schema + ".foo", db.Schema + ".foo2", db.Schema2 + ".bar"}
		for _, table := range tableNames {
			db.MustExec("BEGIN FOR i IN 1..:1 LOOP INSERT INTO "+table+" (id) VALUES (DEFAULT); END LOOP; COMMIT; END;", rowsPerTable)
		}
		db.MustExec("BEGIN FOR i IN 1..:1 LOOP INSERT INTO "+db.Schema+".small (id) VALUES (DEFAULT); END LOOP; COMMIT; END;", smallRows)
		db.MustExec("BEGIN DBMS_STATS.SET_TABLE_STATS(ownname => :1, tabname => 'FOO2', numrows => 1000); END;", strings.ToUpper(db.Schema))
		want := rowsPerTable*len(tableNames) + smallRows

		var (
			batch  oracledbtest.MsgBatch
			stream *service.Stream
		)
		t.Log("Launching component...")
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: snapshot_only
  snapshot_max_batch_size: 10
  max_parallel_snapshot_tables: 3` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2", "` + db.Schema2 + `.BAR", "` + db.Schema + `.SMALL"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]`

			var logBuf oracledbtest.SyncBuffer
			stream = oracledbtest.StartPipelineWithLogger(t, cfg, slog.New(slog.NewTextHandler(io.MultiWriter(t.Output(), &logBuf), nil)), batch.Consumer())

			t.Log("Verifying snapshot changes...")
			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)

			t.Log("Verifying every table was split into parallel chunks...")
			assert.Contains(t, logBuf.String(), "Launching snapshot of table '"+db.Schema2+".BAR' split into 3 parallel chunks by interpolating its key range")
			assert.Contains(t, logBuf.String(), "Launching snapshot of table '"+db.Schema+".FOO' split into 3 parallel chunks by interpolating its key range")
			assert.Contains(t, logBuf.String(), "Launching snapshot of table '"+db.Schema+".FOO2' split into 3 parallel chunks by interpolating its key range")
			assert.Contains(t, logBuf.String(), "Launching snapshot of table '"+db.Schema+".SMALL'\"", "Expected the small table to be snapshotted with a full scan")

			msgs := batch.Clone()
			expectedSCN, _ := msgs[0].MetaGetMut("scn")
			expectedCommitTs, _ := msgs[0].MetaGetMut("commit_ts_ms")
			for i, msg := range msgs {
				scn, ok := msg.MetaGet("scn")
				assert.Truef(t, ok, "Expected snapshot message[%d] to have scn metadata", i)
				assert.NotEmptyf(t, scn, "Expected snapshot message[%d] scn metadata to be non-empty", i)
				assert.Equal(t, expectedSCN, scn, "Expected snapshot scn to be identical for all messages but was not")

				commitTs, ok := msg.MetaGet("commit_ts_ms")
				assert.Truef(t, ok, "Expected snapshot message[%d] to have commit_ts_ms metadata", i)
				assert.NotEmptyf(t, commitTs, "Expected snapshot message[%d] commit_ts_ms metadata to be non-empty", i)
				assert.Equal(t, expectedCommitTs, commitTs, "Expected snapshot commit_ts_ms to be identical for all messages but was not")

				username, hasUsername := msg.MetaGet("username")
				assert.Falsef(t, hasUsername, "Expected snapshot message[%d] to have no 'username' metadata, got %q", i, username)

				rsID, hasRSID := msg.MetaGet("rs_id")
				assert.Falsef(t, hasRSID, "Expected snapshot message[%d] to have no 'rs_id' metadata, got %q", i, rsID)
				ssn, hasSSN := msg.MetaGet("ssn")
				assert.Falsef(t, hasSSN, "Expected snapshot message[%d] to have no 'ssn' metadata, got %q", i, ssn)
				rowSeq, hasRowSeq := msg.MetaGet("row_seq")
				assert.Falsef(t, hasRowSeq, "Expected snapshot message[%d] to have no 'row_seq' metadata, got %q", i, rowSeq)
			}
		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("single worker full scan", func(t *testing.T) {
		// Create tables
		connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema2+".bar", "CREATE TABLE "+db.Schema2+".bar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

		// bulk insert snapshot rows
		const rowsPerTable = 5000
		tableNames := []string{db.Schema + ".foo", db.Schema + ".foo2", db.Schema2 + ".bar"}
		for _, table := range tableNames {
			db.MustExec("BEGIN FOR i IN 1..:1 LOOP INSERT INTO "+table+" (id) VALUES (DEFAULT); END LOOP; COMMIT; END;", rowsPerTable)
		}
		want := rowsPerTable * len(tableNames)

		var (
			batch  oracledbtest.MsgBatch
			stream *service.Stream
		)
		t.Log("Launching component...")
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: snapshot_only
  snapshot_max_batch_size: 10
  max_parallel_snapshot_tables: 1` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2", "` + db.Schema2 + `.BAR"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]`

			var logBuf oracledbtest.SyncBuffer
			stream = oracledbtest.StartPipelineWithLogger(t, cfg, slog.New(slog.NewTextHandler(io.MultiWriter(t.Output(), &logBuf), nil)), batch.Consumer())

			t.Log("Verifying snapshot changes...")
			oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)

			t.Log("Verifying every table was read with a single full scan, not split into chunks...")
			for _, table := range tableNames {
				msg := fmt.Sprintf(`msg="Launching snapshot of table '%s'"`, strings.ToUpper(table))
				assert.Containsf(t, logBuf.String(), msg, "Expected table '%s' to be snapshotted with a full scan", table)
			}
			assert.NotContains(t, logBuf.String(), "parallel chunks", "Expected no table to be split into chunks with a single worker")

			msgs := batch.Clone()
			expectedSCN, _ := msgs[0].MetaGetMut("scn")
			expectedCommitTs, _ := msgs[0].MetaGetMut("commit_ts_ms")
			for i, msg := range msgs {
				scn, ok := msg.MetaGet("scn")
				assert.Truef(t, ok, "Expected snapshot message[%d] to have scn metadata", i)
				assert.NotEmptyf(t, scn, "Expected snapshot message[%d] scn metadata to be non-empty", i)
				assert.Equal(t, expectedSCN, scn, "Expected snapshot scn to be identical for all messages but was not")

				commitTs, ok := msg.MetaGet("commit_ts_ms")
				assert.Truef(t, ok, "Expected snapshot message[%d] to have commit_ts_ms metadata", i)
				assert.NotEmptyf(t, commitTs, "Expected snapshot message[%d] commit_ts_ms metadata to be non-empty", i)
				assert.Equal(t, expectedCommitTs, commitTs, "Expected snapshot commit_ts_ms to be identical for all messages but was not")

				username, hasUsername := msg.MetaGet("username")
				assert.Falsef(t, hasUsername, "Expected snapshot message[%d] to have no 'username' metadata, got %q", i, username)

				rsID, hasRSID := msg.MetaGet("rs_id")
				assert.Falsef(t, hasRSID, "Expected snapshot message[%d] to have no 'rs_id' metadata, got %q", i, rsID)
				ssn, hasSSN := msg.MetaGet("ssn")
				assert.Falsef(t, hasSSN, "Expected snapshot message[%d] to have no 'ssn' metadata, got %q", i, ssn)
				rowSeq, hasRowSeq := msg.MetaGet("row_seq")
				assert.Falsef(t, hasRowSeq, "Expected snapshot message[%d] to have no 'row_seq' metadata, got %q", i, rowSeq)
			}
		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})
}

func TestIntegrationOracleDBCDCSnapshotFilters(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSnapshotFilters)
}

func testSnapshotFilters(t *testing.T, mode oracledbtest.StreamMode) {
	// Create tables
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	// Use explicit IDs, not an identity column. The filters below need IDs 1..1000 with no gaps, and an Oracle
	// sequence does not guarantee that: https://docs.oracle.com/en/database/oracle/oracle-database/19/sqlrf/CREATE-SEQUENCE.html
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER PRIMARY KEY, name VARCHAR2(100), excluded_col VARCHAR2(100))"))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER PRIMARY KEY, name VARCHAR2(100), excluded_col VARCHAR2(100))"))

	// Insert 2000 rows across tables for initial snapshot streaming
	want := 1000
	for i := range 1000 {
		db.MustExec("INSERT INTO "+db.Schema+".foo (id, name, excluded_col) VALUES (:1, 'foo_name', 'should_not_appear')", i+1)
		db.MustExec("INSERT INTO "+db.Schema+".foo2 (id, name, excluded_col) VALUES (:1, 'foo2_name', 'should_not_appear')", i+1)
	}

	var (
		batch  oracledbtest.Batch
		stream *service.Stream
	)
	t.Log("Launching component...")
	{
		cfg := `
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_filters:
    ` + strings.ToLower(db.Schema) + `.foo: "SELECT ID, NAME FROM ` + db.Schema + `.FOO WHERE ID > 500"
    ` + db.Schema + `.FOO2: "SELECT ID, NAME FROM ` + db.Schema + `.FOO2 WHERE ID > 500"
  snapshot_max_batch_size: 10
  max_parallel_snapshot_tables: 3` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]`

		stream = oracledbtest.StartPipelineWithLogLevel(t, fmt.Sprintf(cfg, connStr), "DEBUG", batch.Consumer(t))

		t.Log("Verifying snapshot changes...")
		oracledbtest.WaitForCount(t, batch.Count, want, time.Minute*5)

		for _, msg := range batch.Clone() {
			var row map[string]any
			require.NoError(t, json.Unmarshal([]byte(msg), &row))
			assert.Contains(t, row, "NAME", "expected NAME column in snapshot row")
			assert.NotContains(t, row, "EXCLUDED_COL", "expected EXCLUDED_COL to be absent from snapshot row")
		}
	}

	require.NoError(t, stream.StopWithin(time.Second*10))
}

func TestIntegrationOracleDBCDCResumesFromCheckpoint(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testResumesFromCheckpoint)
}

func testResumesFromCheckpoint(t *testing.T, mode oracledbtest.StreamMode) {
	// Create table
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

	var batch oracledbtest.Batch

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO"]
  batching:
    count: 500`

	t.Log("Launching component to stream initial data...")
	{
		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer(t))

		_, err := db.Exec(`
		BEGIN
			FOR i IN 1..1000 LOOP
				INSERT INTO ` + db.Schema + `.foo (id) VALUES (DEFAULT);
			END LOOP;
			COMMIT;
		END;`)
		require.NoError(t, err)

		assert.Eventually(t, func() bool {
			got := batch.Count()
			t.Logf("Found %d of 1000 records...", got)

			return got == 1000
		}, time.Minute*2, time.Millisecond*500)
		require.NoError(t, stream.StopWithin(time.Second*10))
	}

	t.Log("Relaunching component to resume from checkpoint...")
	{
		// Insert more data before restarting
		_, err := db.Exec(`
		BEGIN
			FOR i IN 1..1000 LOOP
				INSERT INTO ` + db.Schema + `.foo (id) VALUES (DEFAULT);
			END LOOP;
			COMMIT;
		END;`)
		require.NoError(t, err)

		// Create new stream for second phase
		streamResume := oracledbtest.StartPipeline(t, cfg, batch.Consumer(t))

		assert.Eventually(t, func() bool {
			got := batch.Count()
			t.Logf("Found %d of 2000 records...", got)

			return got == 2000
		}, time.Minute*2, time.Millisecond*500)

		require.NoError(t, streamResume.StopWithin(time.Second*10))
	}
}

// TestIntegrationOracleDBCDCIdleCheckpoint regression-tests CON-583. The monitored table
// stays quiet while another table commits changes. The saved checkpoint must still move
// forward, or a restart fails with ORA-01291 after the archive logs are purged. It runs
// with each window strategy, because each strategy sizes the mined range in its own way.
func TestIntegrationOracleDBCDCIdleCheckpoint(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	for _, windowStrategy := range []string{"scn_window", "redo_volume"} {
		t.Run(windowStrategy, func(t *testing.T) {
			t.Parallel()

			connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
			tracked := db.Schema + ".idle_tracked"
			untracked := db.Schema + ".idle_untracked"
			require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), tracked,
				"CREATE TABLE "+tracked+" (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))
			db.MustExec("CREATE TABLE " + untracked + " (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)")

			const checkpointKey = "idle_checkpoint_test"
			savedSCN := func() (replication.SCN, error) {
				var raw []byte
				if err := db.QueryRowContext(t.Context(),
					"SELECT cache_val FROM "+db.CheckpointTable()+" WHERE cache_key = :1", checkpointKey,
				).Scan(&raw); err != nil {
					return replication.InvalidSCN, err
				}
				return replication.SCNFromBytes(raw)
			}

			// min_scn_window_size: 0 is required. The 100 commits below can move the SCN by fewer
			// than the default 1000. That skips the mining cycle, so the checkpoint does not reach
			// targetSCN.
			stream := oracledbtest.StartPipelineAndWaitForStreaming(t, `
oracledb_cdc:
  connection_string: `+connStr+`
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  snapshot_mode: none
  logminer:
    window_strategy: `+windowStrategy+`
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["`+strings.ToUpper(tracked)+`"]
  checkpoint_cache_key: `+checkpointKey+`
  batching:
    count: 1`, func(context.Context, service.MessageBatch) error { return nil })
			t.Cleanup(func() { _ = stream.StopWithin(10 * time.Second) })

			t.Log("Given: a first checkpoint from a row on the monitored table")
			db.MustExec("INSERT INTO " + tracked + " (id) VALUES (DEFAULT)")
			require.Eventually(t, func() bool {
				_, err := savedSCN()
				return err == nil
			}, 30*time.Second, 500*time.Millisecond, "no checkpoint saved for the monitored table")

			t.Log("When: 100 commits on the table that is not monitored")
			// The commits move the database SCN forward. The input mines this range but delivers no messages.
			db.MustExec(`
	BEGIN
		FOR i IN 1..100 LOOP
			INSERT INTO ` + untracked + ` (id) VALUES (DEFAULT);
			COMMIT;
		END LOOP;
	END;`)
			var targetSCN replication.SCN
			require.NoError(t, db.QueryRowContext(t.Context(), "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&targetSCN))

			t.Log("Then: the saved checkpoint reaches the target SCN")
			// No new message is delivered, so only the mined position can move the checkpoint.
			assert.EventuallyWithT(t, func(c *assert.CollectT) {
				scn, err := savedSCN()
				require.NoError(c, err)
				assert.GreaterOrEqual(c, scn, targetSCN, "saved checkpoint must reach the database SCN")
			}, 30*time.Second, time.Second, "the mined position is marked about every 10 seconds")
		})
	}
}

// TestIntegrationOracleDBCDCResetlogsSurfacesGuidedError regression-tests a flashback +
// OPEN RESETLOGS bug: GetLogsBySCNRange matched V$ARCHIVED_LOG by SCN overlap alone, so a
// stale prior-incarnation log could take LogMiner's NEW slot and get the current
// incarnation's online redo file rejected with ORA-01287.
//
// Asserts the resumed pipeline never hits ORA-01287, but does hit ORA-01291 with the new
// guidance text.
func TestIntegrationOracleDBCDCResetlogsSurfacesGuidedError(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: this test restarts the instance.

	ctx := t.Context()
	connStr, db, ctr := oracledbtest.SetupTestWithOracleDBVersionAndContainer(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, db.Schema+".resetlogs_probe",
		"CREATE TABLE "+db.Schema+".resetlogs_probe (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note VARCHAR2(64))"))

	// The next test uses the same container. Undo the instance-level changes
	// below (guaranteed restore point, FLASHBACK, recovery area). The new
	// incarnation from OPEN RESETLOGS stays, but it has no effect on the other
	// tests, because they mine forward from the current SCN.
	t.Cleanup(func() {
		script := `echo -e "DROP RESTORE POINT before_reset;\nALTER DATABASE FLASHBACK OFF;\nALTER SYSTEM SET db_recovery_file_dest='' SCOPE=BOTH;\nexit;" | sqlplus -S / as sysdba`
		oracledbtest.MustExecInContainer(t, context.Background(), ctr, script, tcexec.WithUser("oracle"))
	})

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["` + db.Schema + `.RESETLOGS_PROBE"]
  batching:
    count: 10
    period: 500ms`

	var (
		outMu sync.Mutex
		notes []string
	)
	consume := func(_ context.Context, mb service.MessageBatch) error {
		outMu.Lock()
		defer outMu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if err != nil {
				continue
			}
			var row map[string]any
			if err := json.Unmarshal(b, &row); err != nil {
				continue
			}
			if note, ok := row["NOTE"].(string); ok {
				notes = append(notes, note)
			}
		}
		return nil
	}
	countNotes := func(note string) int {
		outMu.Lock()
		defer outMu.Unlock()
		n := 0
		for _, v := range notes {
			if v == note {
				n++
			}
		}
		return n
	}

	const phase1Rows = 20

	t.Log("Launching component to stream pre-incident data...")
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, consume)

	for range phase1Rows {
		db.MustExec("INSERT INTO " + db.Schema + ".resetlogs_probe (note) VALUES ('phase1')")
	}
	db.MustExec("COMMIT")

	require.Eventually(t, func() bool {
		got := countNotes("phase1")
		t.Logf("captured %d/%d phase1 rows...", got, phase1Rows)
		return got == phase1Rows
	}, time.Minute*2, time.Millisecond*500, "pipeline did not capture all phase1 rows before the incident")

	// Keep the pipeline running through the flashback/restore-point/throwaway steps below
	// so its checkpoint stays close to "now" right up to the incident - the condition that
	// makes the pre-reset archived log stale rather than simply out of retention.
	t.Log("Enabling Flashback Database and the Fast Recovery Area...")
	oracledbtest.MustExecInContainer(t, ctx, ctr, "mkdir -p /opt/oracle/oradata/fra && chown -R oracle:oinstall /opt/oracle/oradata/fra")
	db.MustExec("ALTER SYSTEM SET db_recovery_file_dest_size=5G SCOPE=BOTH")
	db.MustExec("ALTER SYSTEM SET db_recovery_file_dest='/opt/oracle/oradata/fra' SCOPE=BOTH")
	db.MustExec("ALTER DATABASE FLASHBACK ON")

	t.Log("Creating a guaranteed restore point and generating changes to be flashed back away...")
	// Requires SYSDBA (ORA-01031 over the "system" connection), so this goes through
	// the SYSDBA SQL*Plus session rather than db.MustExec.
	restorePointOut := oracledbtest.MustExecInContainer(t, ctx, ctr,
		`echo -e "CREATE RESTORE POINT before_reset GUARANTEE FLASHBACK DATABASE;\nexit;" | sqlplus -S / as sysdba`,
		tcexec.WithUser("oracle"))
	require.NotContains(t, restorePointOut, "ORA-", "unexpected Oracle error creating restore point")
	for range 5 {
		db.MustExec("INSERT INTO " + db.Schema + ".resetlogs_probe (note) VALUES ('throwaway')")
	}
	db.MustExec("COMMIT")
	// Generate a stale prior-incarnation archived log before the reset.
	db.MustExec("ALTER SYSTEM SWITCH LOGFILE")
	db.MustExec("ALTER SYSTEM SWITCH LOGFILE")

	// Stop cleanly so the near-current checkpoint SCN is durably persisted for the
	// resumed pipeline below.
	require.NoError(t, stream.StopWithin(time.Second*10))

	t.Log("Performing FLASHBACK DATABASE + OPEN RESETLOGS via a SYSDBA SQL*Plus session...")
	// SHUTDOWN/STARTUP/FLASHBACK/OPEN RESETLOGS can't go over a plain SQL connection -
	// they need an OS-authenticated SYSDBA session; SQL*Plus reconnects automatically
	// across the shutdown/startup within one piped script.
	resetlogsScript := `echo -e "SHUTDOWN IMMEDIATE;\nSTARTUP MOUNT;\nFLASHBACK DATABASE TO RESTORE POINT before_reset;\nALTER DATABASE OPEN RESETLOGS;\nexit;" | sqlplus -S / as sysdba`
	out := oracledbtest.MustExecInContainer(t, ctx, ctr, resetlogsScript, tcexec.WithUser("oracle"))
	require.NotContains(t, out, "ORA-", "unexpected Oracle error during flashback/resetlogs")

	t.Log("Waiting for the database to become reachable again after OPEN RESETLOGS...")
	reachable := assert.Eventually(t, func() bool {
		pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		return db.PingContext(pingCtx) == nil
	}, time.Minute*5, time.Second*3)
	require.True(t, reachable, "database did not become reachable again after OPEN RESETLOGS")

	// Trigger a mining cycle on the relaunched pipeline below; not asserted on delivery,
	// since seamless recovery isn't what this test expects (see doc comment above).
	db.MustExec("INSERT INTO " + db.Schema + ".resetlogs_probe (note) VALUES ('phase2')")
	db.MustExec("COMMIT")

	t.Log("Relaunching component after RESETLOGS to verify it surfaces a guided ORA-01291 error rather than ORA-01287...")

	// stream.Run won't return the error itself: oracledb_cdc's ReadBatch returns
	// service.ErrNotConnected once mining dies, which makes the framework retry Connect()
	// forever rather than propagate. So capture the logged error via a buffered logger
	// instead, then stop the pipeline and confirm stream.Run unblocks cleanly.
	var logBuf oracledbtest.SyncBuffer

	streamBuilder2 := service.NewStreamBuilder()
	streamBuilder2.SetLogger(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelInfo})))
	require.NoError(t, streamBuilder2.AddInputYAML(cfg))
	require.NoError(t, streamBuilder2.AddBatchConsumerFunc(consume))

	stream, err := streamBuilder2.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())

	runErrCh := make(chan error, 1)
	go func() {
		runErrCh <- stream.Run(t.Context())
	}()

	assert.Eventually(t, func() bool {
		return strings.Contains(logBuf.String(), "ORA-01291")
	}, time.Minute*3, time.Millisecond*500, "expected the resumed pipeline to hit ORA-01291 (missing log file) since its checkpoint predates the new incarnation's RESETLOGS_CHANGE#")

	logOutput := logBuf.String()
	assert.NotContains(t, logOutput, "ORA-01287",
		"the GetLogsBySCNRange incarnation fix should prevent ORA-01287 (wrong-incarnation file selection) even though ORA-01291 is still expected")
	assert.Contains(t, logOutput, "flashback and OPEN RESETLOGS",
		"expected the ORA-01291 error to include the clarifying guidance for the resetlogs-checkpoint-gap scenario")

	require.NoError(t, stream.StopWithin(time.Second*10))

	select {
	case runErr := <-runErrCh:
		assert.Truef(t, runErr == nil || errors.Is(runErr, context.Canceled),
			"expected stream.Run to unblock cleanly after StopWithin, got: %v", runErr)
	case <-time.After(time.Second * 15):
		t.Fatal("stream.Run did not return after StopWithin")
	}
}

// TestIntegrationOracleDBCDCSnapshotAckBarrier verifies that a crash during
// the snapshot->streaming handoff (after snapshot rows are emitted but before
// they are acknowledged) does not lose data: because the post-snapshot SCN is
// only persisted once every snapshot batch is acked, the snapshot must re-run
// on restart. See CON-504.
func TestIntegrationOracleDBCDCSnapshotAckBarrier(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSnapshotAckBarrier)
}

func testSnapshotAckBarrier(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".ackbarrier", "CREATE TABLE "+db.Schema+".ackbarrier (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY)"))

	const rowCount = 5
	for range rowCount {
		db.MustExec("INSERT INTO " + db.Schema + ".ackbarrier (id) VALUES (DEFAULT)")
	}
	db.MustExec("COMMIT")

	// batching.count == rowCount forces all snapshot rows into a single output
	// batch, so the run-1 consumer receives them all at once and can then block
	// without acking - reproducing the "emitted but not yet acked" handoff state.
	cfg := fmt.Sprintf(`
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  snapshot_mode: snapshot_and_stream`+mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`)+`
  include: ["`+db.Schema+`.ACKBARRIER"]
  batching:
    count: %d
    period: 1h`, connStr, rowCount)

	// Run 1: receive the snapshot rows but never acknowledge them, then
	// simulate a crash by cancelling the run before the SCN can be persisted.
	t.Log("Launching run 1 (blocked consumer, simulated crash)...")
	received := make(chan struct{}, 1)
	run1Builder := service.NewStreamBuilder()
	require.NoError(t, run1Builder.AddInputYAML(cfg))
	require.NoError(t, run1Builder.SetLoggerYAML(`level: INFO`))
	require.NoError(t, run1Builder.AddBatchConsumerFunc(func(ctx context.Context, _ service.MessageBatch) error {
		select {
		case received <- struct{}{}:
		default:
		}
		// Block without acking until the simulated crash cancels our context.
		<-ctx.Done()
		return ctx.Err()
	}))
	run1, err := run1Builder.Build()
	require.NoError(t, err)
	license.InjectTestService(run1.Resources())

	run1Ctx, crash := context.WithCancel(t.Context())
	run1Done := make(chan struct{})
	go func() {
		defer close(run1Done)
		_ = run1.Run(run1Ctx)
	}()

	select {
	case <-received:
	case <-time.After(5 * time.Minute):
		t.Fatal("snapshot rows were never delivered to the run-1 output")
	}
	// Give the input time to reach the ack barrier (and, in the buggy version,
	// to persist the post-snapshot SCN) before we crash.
	time.Sleep(5 * time.Second)
	crash()
	select {
	case <-run1Done:
	case <-time.After(30 * time.Second):
		t.Fatal("run 1 did not stop after the simulated crash")
	}

	// The barrier must have prevented the post-snapshot SCN from being
	// persisted, since the snapshot rows were never acknowledged. This is the
	// core guarantee: without it a cached SCN would exist here and the
	// snapshot would be skipped on restart, silently losing the un-acked rows.
	var checkpoints int
	require.NoError(t, db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+db.CheckpointTable()).Scan(&checkpoints))
	require.Zero(t, checkpoints, "post-snapshot SCN must not be persisted before snapshot rows are acknowledged")

	// Run 2: restart against the same checkpoint cache. Since run 1 never
	// acked the snapshot, no SCN was cached, so the snapshot re-runs and every
	// row is delivered again.
	t.Log("Launching run 2 (verifying the snapshot re-runs)...")
	var (
		readsMu sync.Mutex
		reads   int
	)
	run2 := oracledbtest.StartPipeline(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
		readsMu.Lock()
		defer readsMu.Unlock()
		for _, msg := range mb {
			if op, _ := msg.MetaGet("operation"); op == "read" {
				reads++
			}
		}
		return nil
	})

	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		readsMu.Lock()
		defer readsMu.Unlock()
		assert.Equal(c, rowCount, reads, "snapshot should have re-run and re-delivered every row after the crash")
	}, 5*time.Minute, 500*time.Millisecond)
	require.NoError(t, run2.StopWithin(time.Second*30))
}

func TestIntegrationOracleDBCDCStreaming(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testStreaming)
}

func testStreaming(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	var (
		err    error
		stream *service.Stream
	)

	mustAssertMetadata := func(t *testing.T, operation string, msgs []*service.Message) {
		t.Helper()
		results := make(map[string][]*service.Message)
		scnByTxn := make(map[string][]string)
		seenTriples := make(map[string]struct{})
		for i, msg := range msgs {
			// assert database_schema metadata
			schema, ok := msg.MetaGet("database_schema")
			require.Truef(t, ok, "message %d missing 'database_schema' metadata", i)

			// assert table_name metadata
			table, ok := msg.MetaGet("table_name")
			require.Truef(t, ok, "message %d missing 'table_name' metadata", i)

			key := fmt.Sprintf("%s.%s", schema, table)
			results[key] = append(results[key], msg)

			// assert operation metadata
			op, ok := msg.MetaGet("operation")
			require.Truef(t, ok, "message %d missing 'operation' metadata", i)
			assert.Equalf(t, operation, op, "message %d: expected operation '%s', got %q", i, operation, op)

			// assert source_ts_ms metadata
			tsStr, ok := msg.MetaGet("source_ts_ms")
			require.Truef(t, ok, "message %d missing 'source_ts_ms' metadata", i)
			tsMs, err := strconv.ParseInt(tsStr, 10, 64)
			require.NoErrorf(t, err, "message %d: source_ts_ms %q is not a valid int64", i, tsStr)
			tsTime := time.UnixMilli(tsMs)
			assert.Truef(t, tsTime.After(time.Now().Add(-5*time.Minute)), "message %d: source_ts_ms %d is too far in the past", i, tsMs)
			assert.Truef(t, tsTime.Before(time.Now().Add(time.Minute)), "message %d: source_ts_ms %d is in the future", i, tsMs)

			// assert commit_ts_ms metadata
			tsStr, ok = msg.MetaGet("commit_ts_ms")
			require.Truef(t, ok, "message %d missing 'commit_ts_ms' metadata", i)
			tsMs, err = strconv.ParseInt(tsStr, 10, 64)
			require.NoErrorf(t, err, "message %d: commit_ts_ms %q is not a valid int64", i, tsStr)
			tsTime = time.UnixMilli(tsMs)
			assert.Truef(t, tsTime.After(time.Now().Add(-5*time.Minute)), "message %d: commit_ts_ms %d is too far in the past", i, tsMs)
			assert.Truef(t, tsTime.Before(time.Now().Add(time.Minute)), "message %d: commit_ts_ms %d is in the future", i, tsMs)

			// assert transaction_id metadata
			txID, ok := msg.MetaGet("transaction_id")
			require.Truef(t, ok, "message %d missing 'transaction_id' metadata", i)
			assert.Regexpf(t, `^\d+\.\d+\.\d+$`, txID, "message %d: transaction_id %q not in USN.SLOT.SEQ format", i, txID)

			// assert username metadata - test DML runs as the SYSTEM user
			username, ok := msg.MetaGet("username")
			require.Truef(t, ok, "message %d missing 'username' metadata", i)
			assert.Equalf(t, "SYSTEM", username, "message %d: expected username 'SYSTEM', got %q", i, username)

			// rs_id, ssn and row_seq come from V$LOGMNR_CONTENTS, so only LogMiner sets them.
			if !mode.IsXStream() {
				// assert rs_id, ssn and row_seq metadata: the triple must identify one row change
				rsID, ok := msg.MetaGet("rs_id")
				require.Truef(t, ok, "message %d missing 'rs_id' metadata", i)
				assert.Regexpf(t, `(?i)^0x[0-9a-f]+\.[0-9a-f]+\.[0-9a-f]+$`, rsID, "message %d: rs_id %q not in thread.block.offset hex format", i, rsID)
				ssn, ok := msg.MetaGet("ssn")
				require.Truef(t, ok, "message %d missing 'ssn' metadata", i)
				assert.Regexpf(t, `^\d+$`, ssn, "message %d: ssn %q is not a non-negative integer", i, ssn)
				rowSeq, ok := msg.MetaGet("row_seq")
				require.Truef(t, ok, "message %d missing 'row_seq' metadata", i)
				assert.Regexpf(t, `^\d+$`, rowSeq, "message %d: row_seq %q is not a non-negative integer", i, rowSeq)
				// Oracle gives every row of an array DELETE redo record (up to 255 rows)
				// the same (rs_id, ssn) with ssn=0. row_seq tells those rows apart, so
				// the triple is unique for every operation. See the rs_id metadata docs.
				triple := rsID + ":" + ssn + ":" + rowSeq
				assert.NotContainsf(t, seenTriples, triple, "message %d: (rs_id, ssn, row_seq) %s already seen, triples must be unique", i, triple)
				seenTriples[triple] = struct{}{}
			}

			scn, ok := msg.MetaGet("scn")
			require.Truef(t, ok, "message %d missing 'scn' metadata", i)
			scnByTxn[txID] = append(scnByTxn[txID], scn)
		}

		// Every row change in a transaction carries the commit SCN, which is why
		// scn alone cannot order rows. rs_id/ssn must be what tells them apart.
		for txID, scns := range scnByTxn {
			for _, scn := range scns[1:] {
				assert.Equalf(t, scns[0], scn, "transaction %s: all rows must share one scn", txID)
			}
		}

		for _, expectedKey := range []string{db.Schema + ".FOO", db.Schema + ".FOO2", db.Schema2 + ".BAR"} {
			assert.Containsf(t, results, expectedKey, "no messages received for table %q", expectedKey)
		}
	}

	t.Run("With internal transaction buffer", func(t *testing.T) {
		msgChan := make(chan *service.Message, 1)

		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema2+".bar", "CREATE TABLE "+db.Schema2+".bar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
    max_session_age: 5s
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2", "` + db.Schema2 + `.BAR"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]
  batching:
    count: 500`

		var logBuf oracledbtest.SyncBuffer

		t.Log("Launching component...")
		{
			streamBuilder := service.NewStreamBuilder()
			streamBuilder.SetLogger(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelDebug})))
			require.NoError(t, streamBuilder.AddInputYAML(cfg))
			require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
				for _, msg := range mb {
					msgChan <- msg
				}
				return nil
			}))

			stream, err = streamBuilder.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			go func() {
				if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
			go func() {
				<-t.Context().Done()
				close(msgChan)
			}()
		}

		oracledbtest.WaitForStreaming(t, &logBuf)

		// insert initial test data
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO " + db.Schema + ".foo (val) VALUES (1)")
			db.MustExec("INSERT INTO " + db.Schema + ".foo2 (val) VALUES (1)")
			db.MustExec("INSERT INTO " + db.Schema2 + ".bar (val) VALUES (1)")
		}

		t.Run("Streaming insert changes...", func(t *testing.T) {
			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "insert", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "1", row["VAL"])
		})

		t.Run("Session is forcibly ended after max_session_age", func(t *testing.T) {
			if mode.IsXStream() {
				t.Skip("max_session_age is a LogMiner setting")
			}
			require.Eventually(t, func() bool {
				return strings.Contains(logBuf.String(), "exceeding max_session_age of 5s")
			}, 30*time.Second, 4*time.Second,
				"expected a LogMiner session-expiry debug log entry within max_session_age (5s)")
		})

		t.Run("Streaming update changes...", func(t *testing.T) {
			db.MustExec("UPDATE " + db.Schema + ".foo SET val = 2")
			db.MustExec("UPDATE " + db.Schema + ".foo2 SET val = 2")
			db.MustExec("UPDATE " + db.Schema2 + ".bar SET val = 2")

			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "update", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "2", row["VAL"])
		})

		t.Run("Streaming delete changes...", func(t *testing.T) {
			db.MustExec("DELETE FROM " + db.Schema + ".foo")
			db.MustExec("DELETE FROM " + db.Schema + ".foo2")
			db.MustExec("DELETE FROM " + db.Schema2 + ".bar")

			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "delete", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "2", row["VAL"])
		})

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("With cache_resource transaction buffer", func(t *testing.T) {
		if mode.IsXStream() {
			t.Skip("transaction_cache is a LogMiner setting")
		}
		msgChan := make(chan *service.Message, 1)

		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo", "CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo2", "CREATE TABLE "+db.Schema+".foo2 (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema2+".bar", "CREATE TABLE "+db.Schema2+".bar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
    transaction_cache: "foocache"`) + `
  include: ["` + db.Schema + `.FOO", "` + db.Schema + `.FOO2", "` + db.Schema2 + `.BAR"]
  exclude: ["` + db.Schema + `.DOESNOTEXIST"]
  batching:
    count: 500`

		cacheConf := `
label: foocache
file:
  directory: ` + t.TempDir()

		var startLogs oracledbtest.SyncBuffer
		t.Log("Launching component...")
		{
			streamBuilder := service.NewStreamBuilder()
			require.NoError(t, streamBuilder.AddInputYAML(cfg))
			require.NoError(t, streamBuilder.AddCacheYAML(cacheConf))
			streamBuilder.SetLogger(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &startLogs), &slog.HandlerOptions{Level: slog.LevelInfo})))

			require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
				for _, msg := range mb {
					msgChan <- msg
				}
				return nil
			}))

			stream, err = streamBuilder.Build()
			require.NoError(t, err)
			license.InjectTestService(stream.Resources())

			go func() {
				if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			}()
			go func() {
				<-t.Context().Done()
				close(msgChan)
			}()
		}

		oracledbtest.WaitForStreaming(t, &startLogs)

		// insert initial test data
		want := 3000
		for range 1000 {
			db.MustExec("INSERT INTO " + db.Schema + ".foo (val) VALUES (1)")
			db.MustExec("INSERT INTO " + db.Schema + ".foo2 (val) VALUES (1)")
			db.MustExec("INSERT INTO " + db.Schema2 + ".bar (val) VALUES (1)")
		}

		t.Run("Streaming insert changes...", func(t *testing.T) {
			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "insert", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "1", row["VAL"])
		})

		t.Run("Streaming update changes...", func(t *testing.T) {
			db.MustExec("UPDATE " + db.Schema + ".foo SET val = 2")
			db.MustExec("UPDATE " + db.Schema + ".foo2 SET val = 2")
			db.MustExec("UPDATE " + db.Schema2 + ".bar SET val = 2")

			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "update", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "2", row["VAL"])
		})

		t.Run("Streaming delete changes...", func(t *testing.T) {
			db.MustExec("DELETE FROM " + db.Schema + ".foo")
			db.MustExec("DELETE FROM " + db.Schema + ".foo2")
			db.MustExec("DELETE FROM " + db.Schema2 + ".bar")

			msgs := oracledbtest.CollectMessages(t, msgChan, want)
			mustAssertMetadata(t, "delete", msgs)

			content, err := msgs[0].AsBytes()
			assert.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(content, &row))
			assert.Len(t, row, 2)
			assert.Contains(t, row, "ID")
			assert.EqualValues(t, "2", row["VAL"])
		})

		require.NoError(t, stream.StopWithin(time.Second*10))
	})
}

func TestIntegrationOracleDBCDCRedoVolumeWindowStrategy(t *testing.T) {
	integration.CheckSkip(t)
	// Parallel: ALTER SYSTEM SWITCH LOGFILE is instance-wide, but a log switch
	// does not disturb the other pipelines. They mine archived logs as well.
	t.Parallel()
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".logcount", "CREATE TABLE "+db.Schema+".logcount (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))

	msgChan := make(chan *service.Message, 1)

	// min_scn_window_size: 0 (mirroring the scn_window-strategy tests in this
	// file) confirms redo_volume mines DML promptly regardless of SCN backlog size.
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none
  logminer:
    window_strategy: redo_volume
    redo_volume_min: 2
    redo_volume_growth_max: 4
    backoff_interval: 1s
    min_scn_window_size: 0
  include: ["` + db.Schema + `.LOGCOUNT"]
  batching:
    count: 10`

	t.Log("Launching component...")
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
		for _, msg := range mb {
			msgChan <- msg
		}
		return nil
	})
	go func() {
		<-t.Context().Done()
		close(msgChan)
	}()

	assertOperation := func(t *testing.T, operation string, msgs []*service.Message) {
		t.Helper()
		for i, msg := range msgs {
			op, ok := msg.MetaGet("operation")
			require.Truef(t, ok, "message %d missing 'operation' metadata", i)
			assert.Equalf(t, operation, op, "message %d: expected operation '%s', got %q", i, operation, op)

			table, ok := msg.MetaGet("table_name")
			require.Truef(t, ok, "message %d missing 'table_name' metadata", i)
			assert.Equalf(t, "LOGCOUNT", table, "message %d: unexpected table_name %q", i, table)
		}
	}

	const want = 5000

	t.Run("Streaming insert changes across a forced log switch", func(t *testing.T) {
		for range want / 2 {
			db.MustExec("INSERT INTO " + db.Schema + ".logcount (val) VALUES (1)")
		}

		// Force a log switch mid-scenario so a later cycle must select across
		// more than one archived log file, not just the open current log.
		db.MustExec("ALTER SYSTEM SWITCH LOGFILE")

		for range want / 2 {
			db.MustExec("INSERT INTO " + db.Schema + ".logcount (val) VALUES (1)")
		}

		msgs := oracledbtest.CollectMessages(t, msgChan, want)
		assertOperation(t, "insert", msgs)

		content, err := msgs[0].AsBytes()
		require.NoError(t, err)
		var row map[string]any
		require.NoError(t, json.Unmarshal(content, &row))
		assert.Contains(t, row, "ID")
		assert.EqualValues(t, "1", row["VAL"])
	})

	t.Run("Streaming update changes", func(t *testing.T) {
		db.MustExec("UPDATE " + db.Schema + ".logcount SET val = 2")

		msgs := oracledbtest.CollectMessages(t, msgChan, want)
		assertOperation(t, "update", msgs)

		content, err := msgs[0].AsBytes()
		require.NoError(t, err)
		var row map[string]any
		require.NoError(t, json.Unmarshal(content, &row))
		assert.EqualValues(t, "2", row["VAL"])
	})

	t.Run("Streaming delete changes across another forced log switch", func(t *testing.T) {
		db.MustExec("ALTER SYSTEM SWITCH LOGFILE")
		db.MustExec("DELETE FROM " + db.Schema + ".logcount")

		msgs := oracledbtest.CollectMessages(t, msgChan, want)
		assertOperation(t, "delete", msgs)
	})

	require.NoError(t, stream.StopWithin(time.Second*10))
}

// consumeWithUsername appends the raw bytes of each message to batch and records
// the "username" metadata and the presence of the "rs_id" metadata by row ID.
// The maps are guarded by the batch lock.
func consumeWithUsername(t *testing.T, batch *oracledbtest.Batch, usernameByID map[string]string, hasUsernameByID, hasRSIDByID map[string]bool) service.MessageBatchHandlerFunc {
	return func(_ context.Context, mb service.MessageBatch) error {
		batch.Lock()
		defer batch.Unlock()
		for _, msg := range mb {
			msgBytes, err := msg.AsBytes()
			assert.NoError(t, err)
			batch.Msgs = append(batch.Msgs, string(msgBytes))

			var parsed struct {
				ID string `json:"ID"`
			}
			if assert.NoError(t, json.Unmarshal(msgBytes, &parsed)) {
				username, hasUser := msg.MetaGet("username")
				usernameByID[parsed.ID] = username
				hasUsernameByID[parsed.ID] = hasUser
				_, hasRSIDByID[parsed.ID] = msg.MetaGet("rs_id")
			}
		}
		return nil
	}
}

// TestIntegrationOracleDBCDCLOBWriteThenDeleteSameTxn is a regression test for
// a nil map panic when one transaction writes a LOB on a row and deletes it.
// It is LogMiner only: it asserts how LogMiner merges LOB writes into the row
// events of a transaction.
func TestIntegrationOracleDBCDCLOBWriteThenDeleteSameTxn(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	table := db.Schema + ".LOBDEL"
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), table,
		`CREATE TABLE `+table+` (id NUMBER PRIMARY KEY, name VARCHAR2(50), doc CLOB)`))

	var batch oracledbtest.MsgBatch
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: snapshot_and_stream
  logminer:
    lob_enabled: true
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["` + table + `"]`
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer())
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})

	operations := func() []string {
		var ops []string
		for _, m := range batch.Clone() {
			op, _ := m.MetaGet("operation")
			ops = append(ops, op)
		}
		return ops
	}

	// The rows must exist before the transactions under test.
	db.MustExec("INSERT INTO "+table+" (id, name, doc) VALUES (1, 'row1', :1)", strings.Repeat("A", 5000))
	db.MustExec("INSERT INTO "+table+" (id, name, doc) VALUES (2, 'row2', :1)", strings.Repeat("A", 5000))

	// Transaction 1: LOB update, then delete.
	tx, err := db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "UPDATE "+table+" SET doc = :1 WHERE id = 1", strings.Repeat("B", 5000))
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "DELETE FROM "+table+" WHERE id = 1")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	// Transaction 2: non-LOB and LOB update, then delete.
	tx, err = db.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "UPDATE "+table+" SET name = 'changed', doc = :1 WHERE id = 2", strings.Repeat("C", 5000))
	require.NoError(t, err)
	_, err = tx.ExecContext(t.Context(), "DELETE FROM "+table+" WHERE id = 2")
	require.NoError(t, err)
	require.NoError(t, tx.Commit())

	// A final insert shows the pipeline survived and marks the last event.
	db.MustExec("INSERT INTO "+table+" (id, name, doc) VALUES (3, 'row3', :1)", strings.Repeat("D", 5000))

	oracledbtest.WaitForCount(t, batch.Count, 6, 2*time.Minute)

	// Transaction 1 emits only its DELETE; transaction 2 its UPDATE and DELETE.
	assert.Equal(t, []string{"insert", "insert", "delete", "update", "delete", "insert"}, operations())

	for _, m := range batch.Clone() {
		op, _ := m.MetaGet("operation")
		if op != "update" && op != "delete" {
			continue
		}
		b, err := m.AsBytes()
		require.NoError(t, err)
		var row map[string]any
		require.NoError(t, json.Unmarshal(b, &row))
		if op == "delete" {
			// Oracle doesn't log LOBs in a DELETE, and none is merged into it.
			assert.Nil(t, row["DOC"])
			continue
		}
		assert.Equal(t, "changed", row["NAME"])
		assert.Equal(t, strings.Repeat("C", 5000), row["DOC"])
	}
}

func TestIntegrationOracleDBCDCLargeObjectColumnsToggle(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testLargeObjectColumnsToggle)
}

func testLargeObjectColumnsToggle(t *testing.T, mode oracledbtest.StreamMode) {
	findMsgByID := func(t *testing.T, msgs []string, id string) string {
		t.Helper()
		for _, m := range msgs {
			var parsed struct {
				ID string `json:"ID"`
			}
			require.NoError(t, json.Unmarshal([]byte(m), &parsed))
			if parsed.ID == id {
				return m
			}
		}
		require.Failf(t, "message not found", "no message with ID %q in batch of %d", id, len(msgs))
		return ""
	}

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	sql := `CREATE TABLE ` + db.Schema + `.lobdisabled (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,varcharcol VARCHAR2(255),inlinelob NCLOB,outoflinelob NCLOB)`
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobdisabled", sql))
	sql = `CREATE TABLE ` + db.Schema + `.lobenabled (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,varcharcol VARCHAR2(255),inlinelob NCLOB,outoflinelob NCLOB)`
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobenabled", sql))

	var (
		inline       = strings.Repeat("A", 50)
		outofline    = strings.Repeat("B", 5000)
		snapshotRows = 50

		stream *service.Stream
	)

	t.Run("lob_enabled=false", func(t *testing.T) {
		for range snapshotRows {
			db.MustExec("INSERT INTO "+db.Schema+".lobdisabled (varcharcol, inlinelob, outoflinelob) VALUES (:1, :2, :3)", "snapshot", inline, outofline)
		}

		var (
			batch           oracledbtest.Batch
			usernameByID    = make(map[string]string)
			hasUsernameByID = make(map[string]bool)
			hasRSIDByID     = make(map[string]bool)
		)
		t.Logf("%s: Launching component...", t.Name())
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: snapshot_and_stream` + mode.Config(t, `
  logminer:
    lob_enabled: false
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBDISABLED"]`
			stream = oracledbtest.StartPipelineWithLogLevel(t, cfg, "WARN", consumeWithUsername(t, &batch, usernameByID, hasUsernameByID, hasRSIDByID))
		}

		t.Logf("%s: assert snapshot...", t.Name())
		{
			var got int
			assert.Eventually(t, func() bool {
				got = batch.Count()
				return got >= snapshotRows
			}, time.Minute*5, time.Second*1)

			require.Truef(t, (got == snapshotRows), "Wanted %d snapshot messages but got %d", snapshotRows, got)
			require.JSONEq(t, `{
		"ID": "1",
		"VARCHARCOL": "snapshot",
		"INLINELOB": null,
		"OUTOFLINELOB": null
		}`, findMsgByID(t, batch.Clone(), "1"), "Failed to assert snapshot LOB columns")

			batch.Lock()
			hasUser := hasUsernameByID["1"]
			hasRSID := hasRSIDByID["1"]
			batch.Unlock()
			assert.Falsef(t, hasUser, "snapshot message should not carry 'username' metadata")
			assert.Falsef(t, hasRSID, "snapshot message should not carry 'rs_id' metadata")
		}

		batch.Reset()

		t.Logf("%s: assert streaming...", t.Name())
		{
			streamingRows := 50
			for range streamingRows {
				db.MustExec("INSERT INTO "+db.Schema+".lobdisabled (varcharcol, inlinelob, outoflinelob) VALUES (:1, :2, :3)", "streaming", inline, outofline)
			}

			var got int
			assert.Eventually(t, func() bool {
				got = batch.Count()
				return got >= streamingRows
			}, time.Minute*5, time.Second*1)

			require.Truef(t, (got == streamingRows), "Wanted %d streaming messages but got %d", streamingRows, got)
			require.JSONEq(t, `{
		"ID": "51",
		"VARCHARCOL": "streaming",
		"INLINELOB": "",
		"OUTOFLINELOB": ""
		}`, batch.Clone()[0], "Failed to assert streaming LOB columns")

			batch.Lock()
			username, hasUser := usernameByID["51"], hasUsernameByID["51"]
			hasRSID := hasRSIDByID["51"]
			batch.Unlock()
			require.Truef(t, hasUser, "streaming message missing 'username' metadata")
			// rs_id comes from V$LOGMNR_CONTENTS, so only LogMiner sets it.
			require.Equalf(t, !mode.IsXStream(), hasRSID, "streaming message 'rs_id' metadata presence")
			assert.Equalf(t, "SYSTEM", username, "expected username 'SYSTEM', got %q", username)
		}

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	// The checkpoint cache table is created lazily during Connect(), so it may
	// not exist if the first subtest failed before the stream was launched.
	_, _ = db.Exec("TRUNCATE TABLE " + db.CheckpointTable())

	t.Run("lob_enabled=true", func(t *testing.T) {
		for range snapshotRows {
			db.MustExec("INSERT INTO "+db.Schema+".lobenabled (varcharcol, inlinelob, outoflinelob) VALUES (:1, :2, :3)", "snapshot", inline, outofline)
		}

		var (
			batch           oracledbtest.Batch
			usernameByID    = make(map[string]string)
			hasUsernameByID = make(map[string]bool)
			hasRSIDByID     = make(map[string]bool)
		)
		t.Logf("%s: Launching component...", t.Name())
		{
			cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_mode: snapshot_and_stream` + mode.Config(t, `
  logminer:
    lob_enabled: true
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBENABLED"]`
			stream = oracledbtest.StartPipeline(t, cfg, consumeWithUsername(t, &batch, usernameByID, hasUsernameByID, hasRSIDByID))
		}

		t.Logf("%s: assert snapshot...", t.Name())
		{
			var got int
			assert.Eventually(t, func() bool {
				got = batch.Count()
				return got >= snapshotRows
			}, time.Minute*5, time.Second*1)

			require.Truef(t, (got == snapshotRows), "Wanted %d snapshot messages but got %d", snapshotRows, got)
			require.JSONEq(t, `{
		"ID": "1",
		"VARCHARCOL": "snapshot",
		"INLINELOB": "`+inline+`",
		"OUTOFLINELOB": "`+outofline+`"
		}`, findMsgByID(t, batch.Clone(), "1"), "Failed to snapshot LOB columns")

			batch.Lock()
			hasUser := hasUsernameByID["1"]
			hasRSID := hasRSIDByID["1"]
			batch.Unlock()
			assert.Falsef(t, hasUser, "snapshot message should not carry 'username' metadata")
			assert.Falsef(t, hasRSID, "snapshot message should not carry 'rs_id' metadata")
		}

		batch.Reset()

		t.Logf("%s: assert streaming...", t.Name())
		{
			streamingRows := 50
			for range streamingRows {
				db.MustExec("INSERT INTO "+db.Schema+".lobenabled (varcharcol, inlinelob, outoflinelob) VALUES (:1, :2, :3)", "streaming", inline, outofline)
			}

			var got int
			assert.Eventually(t, func() bool {
				got = batch.Count()
				return got >= streamingRows
			}, time.Minute*5, time.Second*1)

			require.Truef(t, (got == streamingRows), "Wanted %d streaming messages but got %d", streamingRows, got)
			require.JSONEq(t, `{
		"ID": "51",
		"VARCHARCOL": "streaming",
		"INLINELOB": "`+inline+`",
		"OUTOFLINELOB": "`+outofline+`"
		}`, batch.Clone()[0], "Failed to assert streaming LOB columns")

			batch.Lock()
			username, hasUser := usernameByID["51"], hasUsernameByID["51"]
			hasRSID := hasRSIDByID["51"]
			batch.Unlock()
			require.Truef(t, hasUser, "streaming message missing 'username' metadata")
			// rs_id comes from V$LOGMNR_CONTENTS, so only LogMiner sets it.
			require.Equalf(t, !mode.IsXStream(), hasRSID, "streaming message 'rs_id' metadata presence")
			assert.Equalf(t, "SYSTEM", username, "expected username 'SYSTEM', got %q", username)
		}

		// Stop inside the subtest: leaving this stream running would let its
		// in-flight acks re-write the shared default checkpoint key while
		// later legs run.
		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	// Non-inline LOB fetching: with `lob fetch=stream` (or `post`) in the
	// connection string, go-ora reports LOB columns under their locator type
	// names (OCIClobLocator/OCIBlobLocator) instead of rewriting them to
	// LongVarChar/LongRaw as inline mode does — a different set of driver
	// spellings feeding the snapshot scanner, the schema mapping, and the
	// lob_enabled filter. These legs assert snapshot behaviour only: the
	// LogMiner streaming path reads redo records and is independent of the
	// client's LOB fetch mode, which the inline legs above already cover.
	//
	// Each leg uses its own checkpoint_cache_key: the default key is shared
	// by every oracledb_cdc input against this database, so a stream from an
	// earlier subtest that is still flushing acks could re-write a checkpoint
	// between our TRUNCATE and Connect(), making the leg silently skip the
	// snapshot it exists to assert.
	streamFetchConnStr := connStr + "?lob%20fetch=stream"
	blobPayload := []byte(strings.Repeat("C", 4000))
	lobStreamRows := 5

	runLobStreamLeg := func(t *testing.T, table string, lobEnabled bool, wantRow string) {
		t.Helper()
		sql := `CREATE TABLE ` + table + ` (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,varcharcol VARCHAR2(255),cloblob NCLOB,bloblob BLOB)`
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), table, sql))
		for range lobStreamRows {
			db.MustExec("INSERT INTO "+table+" (varcharcol, cloblob, bloblob) VALUES (:1, :2, :3)", "snapshot", outofline, blobPayload)
		}

		var batch oracledbtest.Batch
		cfg := fmt.Sprintf(`
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  snapshot_mode: snapshot_and_stream
  checkpoint_cache_key: %s`+mode.Config(t, `
  logminer:
    lob_enabled: %t
    min_scn_window_size: 0
    backoff_interval: 1s`, oracledbtest.KeepCheckpointKey())+`
  include: ["%s"]`, streamFetchConnStr, strings.ReplaceAll(table, ".", "_"), lobEnabled, strings.ToUpper(table))
		leg := oracledbtest.StartPipelineWithLogLevel(t, cfg, "WARN", batch.Consumer(t))
		// Cleanup rather than a caller-side StopWithin: a require failure
		// below must not leak a live stream into subsequent legs.
		t.Cleanup(func() {
			if err := leg.StopWithin(time.Second * 10); err != nil {
				t.Errorf("stopping %s stream: %v", table, err)
			}
		})

		var got int
		assert.Eventually(t, func() bool {
			got = batch.Count()
			return got >= lobStreamRows
		}, time.Minute*5, time.Second*1)
		require.Truef(t, (got == lobStreamRows), "Wanted %d snapshot messages but got %d", lobStreamRows, got)
		require.JSONEq(t, wantRow, findMsgByID(t, batch.Clone(), "1"), "Failed to assert snapshot LOB columns under lob fetch=stream")
	}

	t.Run("lob_enabled=false lob-fetch=stream", func(t *testing.T) {
		runLobStreamLeg(t, db.Schema+".lobstreamdisabled", false, `{
		"ID": "1",
		"VARCHARCOL": "snapshot",
		"CLOBLOB": null,
		"BLOBLOB": null
		}`)
	})

	t.Run("lob_enabled=true lob-fetch=stream", func(t *testing.T) {
		runLobStreamLeg(t, db.Schema+".lobstreamenabled", true, `{
		"ID": "1",
		"VARCHARCOL": "snapshot",
		"CLOBLOB": "`+outofline+`",
		"BLOBLOB": "`+base64.StdEncoding.EncodeToString(blobPayload)+`"
		}`)
	})
}

func TestIntegrationOracleDBCDCSnapshotAndStreamingAllTypes(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSnapshotAndStreamingAllTypes)
}

func testSnapshotAndStreamingAllTypes(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	q := `
	CREATE TABLE ` + db.Schema + `.all_data_types (
		-- Numeric Data Types
		tinyint_col       NUMBER(3)      PRIMARY KEY,   -- 0 to 255
		smallint_col      NUMBER(5),                    -- -32,768 to 32,767
		int_col           NUMBER(10),                   -- -2,147,483,648 to 2,147,483,647
		bigint_col        NUMBER(19),                   -- -9e18 to 9e18
		decimal_col       NUMBER(38, 10),               -- arbitrary precision
		numeric_col       NUMBER(20, 5),                -- numeric type
		float_col         BINARY_DOUBLE,                -- double precision
		real_col          BINARY_FLOAT,                 -- single precision

		-- Date and Time Data Types
		date_col          DATE,
		datetime_col      TIMESTAMP(3),                 -- millisecond precision
		datetime2_col     TIMESTAMP(7),                 -- 0001-01-01 through 9999-12-31
		smalldatetime_col TIMESTAMP(0),                 -- minute precision
		time_col          TIMESTAMP(7),
		datetimeoffset_col TIMESTAMP(7) WITH TIME ZONE, -- includes time zone offset

		-- Character Data Types
		char_col          CHAR(10),
		varchar_col       VARCHAR2(255),
		nchar_col         NCHAR(10),                    -- Unicode fixed-length
		nvarchar_col      NVARCHAR2(255),               -- Unicode variable-length

		-- Binary Data Types
		binary_col        RAW(16),
		varbinary_col     RAW(255),

		-- Large Object Data Types
		varcharmax_col    CLOB,
		oolvarcharmax_col CLOB, --out-of-line CLOB (LogMiner stores as a separate segement)
		nvarcharmax_col   NCLOB,
		varbinarymax_col  BLOB,

		-- Other Data Types
		bit_col           NUMBER(1),                    -- Boolean-like (0,1,NULL)
		-- xml_col           XMLTYPE,
		json_col          CLOB,                         -- JSON stored as CLOB
		noleadingzero_col NUMBER,                       -- observe Oracle's non-leading zero decimal handling (0.15 -> .15)
		nullable_num      NUMBER(11,0),                 -- nullable number to verify NULL handling
		nonnullable_num   NUMBER(11,0) NOT NULL         -- NOT NULL
	) LOB(oolvarcharmax_col) STORE AS BASICFILE (DISABLE STORAGE IN ROW NOCACHE LOGGING)`
	err := db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".all_data_types", q)
	require.NoError(t, err)

	// disable supplemental logging before we insert snapshot data
	db.MustDisableSupplementalLogging(t.Context(), db.Schema+".all_data_types")

	query := `
	INSERT INTO ` + db.Schema + `.all_data_types (
		tinyint_col, smallint_col, int_col, bigint_col,
		decimal_col, numeric_col, float_col, real_col,
		date_col, datetime_col, datetime2_col, smalldatetime_col,
		time_col, datetimeoffset_col, char_col, varchar_col,
		nchar_col, nvarchar_col, binary_col, varbinary_col,
		varcharmax_col, oolvarcharmax_col, nvarcharmax_col, varbinarymax_col,
		bit_col, json_col, noleadingzero_col, nullable_num, nonnullable_num
	) VALUES (
		:1, :2, :3, :4,
		:5, :6, :7, :8,
		:9, :10, :11, :12,
		:13, :14, :15, :16,
		:17, :18, :19, :20,
		:21, :22, :23, :24,
		:25, :26, :27, :28, :29
	)`

	t.Log("Inserting min values for testing snapshot data...")
	{
		// insert min
		db.MustExecContext(t.Context(), query,
			0,                    // tinyint min
			-32768,               // smallint min
			-2147483648,          // int min
			-9223372036854775808, // bigint min
			"-9999999999999999999999999999.9999999999",                   // decimal min as string
			"-999999999999999.99999",                                     // numeric min as string
			-1.79e+100,                                                   // float min (safe value to avoid NaN)
			-3.40e+37,                                                    // real min (safe value to avoid NaN)
			time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),                     // date min
			time.Date(1753, 1, 1, 0, 0, 0, 0, time.UTC),                  // datetime min (timestamp)
			time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),                     // datetime2 min (timestamp)
			time.Date(1900, 1, 1, 0, 0, 0, 0, time.UTC),                  // smalldatetime min (timestamp)
			time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),                     // time (stored as timestamp)
			time.Date(1, 1, 1, 0, 0, 0, 0, time.FixedZone("", -14*3600)), // timestamp with time zone

			"AAAAAAAAAA", // char(10)
			"",           // varchar2(255)
			"АААААААААА", // nchar(10)
			"",           // nvarchar2(255)
			[]byte{0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, // raw(16)
			[]byte{0x00}, // raw(255)
			nil,          // clob (varcharmax_col)
			nil,          // clob (oolvarcharmax_col)
			nil,          // nclob (nvarcharmax_col)
			nil,          // blob (varbinarymax_col)
			0,            // bit (number)
			nil,          // json (clob)
			"0.15",       // noleadingzero_col
			nil,          // nullable_num (NULL to verify NULL handling)
			0,            // nonnullable_num
		)
	}

	db.MustEnableSupplementalLogging(t.Context(), db.Schema+".all_data_types")

	var (
		batch  oracledbtest.Batch
		stream *service.Stream
	)
	t.Log("Starting Component...")
	{
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_max_batch_size: 100` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.ALL_DATA_TYPES"]`

		stream = oracledbtest.StartPipelineWithLogLevel(t, cfg, "DEBUG", batch.Consumer(t))

		// Wait for snapshot to complete (should have 1 batch with min values)
		t.Log("Waiting for snapshot to complete...")
		assert.Eventually(t, func() bool {
			got := batch.Count()
			t.Logf("Snapshot progress: %d/1 records", got)

			return got == 1
		}, time.Second*60, time.Millisecond*500)

		require.Len(t, batch.Clone(), 1, "Expected 1 snapshot record")
		t.Logf("Snapshot record received: %s", batch.Clone()[0])
	}

	largeClob := strings.Repeat("A", 5000)
	t.Log("Snapshot record(s) received, inserting max values for testing streaming...")
	{
		// insert max values for streaming
		db.MustExecContext(t.Context(), query,
			255,                 // tinyint max
			32767,               // smallint max
			2147483647,          // int max
			9223372036854775807, // bigint max
			"9999999999999999999999999999.9999999999", // decimal max as string
			"999999999999999.99999",                   // numeric max as string
			1.79e+100,                                 // float max (safe value to avoid NaN)
			3.40e+37,                                  // real max (safe value to avoid NaN)
			time.Date(9999, 12, 31, 0, 0, 0, 0, time.UTC),                               // date max
			time.Date(9999, 12, 31, 23, 59, 59, 997000000, time.UTC),                    // datetime max (timestamp)
			time.Date(9999, 12, 31, 23, 59, 59, 999999900, time.UTC),                    // datetime2 max (timestamp)
			time.Date(2079, 6, 6, 23, 59, 0, 0, time.UTC),                               // smalldatetime max (timestamp)
			time.Date(1, 1, 1, 23, 59, 59, 999999900, time.UTC),                         // time max (stored as timestamp)
			time.Date(9999, 12, 31, 23, 59, 59, 999999900, time.FixedZone("", 14*3600)), // timestamp with time zone max
			"ZZZZZZZZZZ",         // char(10)
			"Max varchar value",  // varchar2(255)
			"ZZZZZZZZZZ",         // nchar(10)
			"Max nvarchar value", // nvarchar2(255)
			make([]byte, 16),     // raw(16) filled with zeros
			make([]byte, 255),    // raw(255) max
			"Max varchar(max)",   // clob (varcharmax_col)
			largeClob,            // clob (oolvarcharmax_col)
			"Max nvarchar(max)",  // nclob (nvarcharmax_col)
			make([]byte, 255),    // blob (varbinarymax_col)
			1,                    // bit max (number)
			`{"max": true}`,      // json (clob)
			"0.15",               // noleadingzero_col
			nil,                  // nullable_num (NULL to verify NULL handling when streaming)
			0,                    // nonnullable_num
		)

		minWant := 2
		t.Log("Waiting for streaming record(s)...")
		assert.Eventually(t, func() bool {
			got := batch.Count()
			t.Logf("Total records received: %d (expecting at least %d)", got, minWant)

			return got >= minWant
		}, time.Second*30, time.Millisecond*500)

		totalRecords := batch.Count()
		require.GreaterOrEqualf(t, totalRecords, minWant, "Expected at least %d records but got %d", minWant, totalRecords)

		// Debug: Log all records to understand what LogMiner is generating
		for i, record := range batch.Clone() {
			t.Logf("Record %d: %s", i, record)
		}
	}

	require.NoError(t, stream.StopWithin(time.Second*10))
	outBatches := batch.Clone()

	t.Log("Verifying values from snapshot...")
	{
		// assert min values from snapshot. NUMBER columns with declared
		// (p, s) emit canonical decimal strings; bare NUMBER emits a
		// natural-scale BigDecimal; NUMBER(p>18, 0) emits Decimal(p, 0).
		// NULL columns appear as JSON null.
		require.JSONEq(t, `{
		"BIGINT_COL": "-9223372036854775808",
		"BINARY_COL": "AAAAAAAAAAAAAAAAAAAAAA==",
		"BIT_COL": 0,
		"CHAR_COL": "AAAAAAAAAA",
		"DATE_COL": "0001-01-01T00:00:00Z",
		"DATETIME2_COL": "0001-01-01T00:00:00Z",
		"DATETIME_COL": "1753-01-01T00:00:00Z",
		"DATETIMEOFFSET_COL": "0001-01-01T00:00:00-14:00",
		"DECIMAL_COL": "-9999999999999999999999999999.9999999999",
		"FLOAT_COL": -1.79e+100,
		"INT_COL": -2147483648,
		"JSON_COL": null,
		"NCHAR_COL": "АААААААААА",
		"NUMERIC_COL": "-999999999999999.99999",
		"NULLABLE_NUM": null,
		"NONNULLABLE_NUM": 0,
		"NVARCHAR_COL": null,
		"NVARCHARMAX_COL": null,
		"REAL_COL": -3.4e+37,
		"SMALLDATETIME_COL": "1900-01-01T00:00:00Z",
		"SMALLINT_COL": -32768,
		"TIME_COL": "0001-01-01T00:00:00Z",
		"TINYINT_COL": 0,
		"VARBINARY_COL": "AA==",
		"VARBINARYMAX_COL": null,
		"VARCHAR_COL": null,
		"OOLVARCHARMAX_COL": null,
		"VARCHARMAX_COL": null,
		"NOLEADINGZERO_COL": "0.15"
		}`, outBatches[0], "Failed to assert min result from snapshot")
	}

	t.Log("Verifying values from streaming...")
	{
		// assert max values from streaming.
		require.JSONEq(t, `{
		"BIGINT_COL": "9223372036854775807",
		"BINARY_COL": "AAAAAAAAAAAAAAAAAAAAAA==",
		"BIT_COL": 1,
		"CHAR_COL": "ZZZZZZZZZZ",
		"DATE_COL": "9999-12-31T00:00:00Z",
		"DATETIME2_COL": "9999-12-31T23:59:59.9999999Z",
		"DATETIME_COL": "9999-12-31T23:59:59.997Z",
		"DATETIMEOFFSET_COL": "9999-12-31T23:59:59.9999999+14:00",
		"DECIMAL_COL": "9999999999999999999999999999.9999999999",
		"FLOAT_COL": 1.79e+100,
		"INT_COL": 2147483647,
		"JSON_COL": "{\"max\": true}",
		"NCHAR_COL": "ZZZZZZZZZZ",
		"NUMERIC_COL": "999999999999999.99999",
		"NULLABLE_NUM": null,
		"NONNULLABLE_NUM": 0,
		"NVARCHAR_COL": "Max nvarchar value",
		"NVARCHARMAX_COL": "Max nvarchar(max)",
		"REAL_COL": 3.3999999e+37,
		"SMALLDATETIME_COL": "2079-06-06T23:59:00Z",
		"SMALLINT_COL": 32767,
		"TIME_COL": "0001-01-01T23:59:59.9999999Z",
		"TINYINT_COL": 255,
		"VARBINARY_COL": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"VARBINARYMAX_COL": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
		"VARCHAR_COL": "Max varchar value",
		"OOLVARCHARMAX_COL": "`+largeClob+`",
		"VARCHARMAX_COL": "Max varchar(max)",
		"NOLEADINGZERO_COL": "0.15"
		}`, outBatches[1], "Failed to assert max result from streaming")
	}
}

func TestIntegrationOracleDBCDCReplicateTableSchema(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testReplicateTableSchema)
}

func testReplicateTableSchema(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	t.Run("Snapshot Schema", func(t *testing.T) {
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_snap",
			"CREATE TABLE "+db.Schema+".schema_snap (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100), created_at DATE, data RAW(16), score BINARY_FLOAT)"))

		db.MustExec("INSERT INTO " + db.Schema + ".schema_snap VALUES (1, 'Alice', SYSDATE, HEXTORAW('DEADBEEF'), 1.5)")
		db.MustExec("INSERT INTO " + db.Schema + ".schema_snap VALUES (2, 'Bob', SYSDATE, HEXTORAW('CAFEBABE'), 2.5)")

		msgChan := make(chan *service.Message, 10)
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_max_batch_size: 10` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_SNAP"]`

		stream := oracledbtest.StartPipelineWithLogLevel(t, cfg, "DEBUG", func(_ context.Context, mb service.MessageBatch) error {
			for _, msg := range mb {
				msgChan <- msg
			}
			return nil
		})
		go func() { <-t.Context().Done(); close(msgChan) }()

		// Collect 2 snapshot messages
		var msgs []*service.Message
		for msg := range msgChan {
			msgs = append(msgs, msg)
			if len(msgs) == 2 {
				break
			}
		}
		require.Len(t, msgs, 2)

		for i, msg := range msgs {
			s := oracledbtest.ExtractSchema(t, msg)
			assert.Equal(t, "SCHEMA_SNAP", s.Name, "msg %d", i)
			assert.Equal(t, schema.Object, s.Type, "msg %d", i)
			require.Len(t, s.Children, 5, "msg %d: expected 5 columns", i)

			id := oracledbtest.ChildByName(t, s, "ID")
			assert.Equal(t, schema.Int64, id.Type, "NUMBER(10) with scale=0 should be Int64")
			assert.True(t, id.Optional)

			name := oracledbtest.ChildByName(t, s, "NAME")
			assert.Equal(t, schema.String, name.Type)

			createdAt := oracledbtest.ChildByName(t, s, "CREATED_AT")
			assert.Equal(t, schema.Timestamp, createdAt.Type)

			data := oracledbtest.ChildByName(t, s, "DATA")
			assert.Equal(t, schema.ByteArray, data.Type)

			score := oracledbtest.ChildByName(t, s, "SCORE")
			assert.Equal(t, schema.Float32, score.Type)

			fp := oracledbtest.ExtractFingerprint(t, msg)
			assert.NotEmpty(t, fp, "msg %d: fingerprint should be present", i)
		}

		// Both snapshot messages should have the same fingerprint
		fp0 := oracledbtest.ExtractFingerprint(t, msgs[0])
		fp1 := oracledbtest.ExtractFingerprint(t, msgs[1])
		assert.Equal(t, fp0, fp1, "snapshot messages should have identical fingerprints")

		require.NoError(t, stream.StopWithin(10*time.Second))
	})

	t.Run("Streaming Insert Schema", func(t *testing.T) {
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_ins",
			"CREATE TABLE "+db.Schema+".schema_ins (id NUMBER(10) PRIMARY KEY, val VARCHAR2(50))"))

		msgChan := make(chan *service.Message, 10)
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_INS"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
			for _, msg := range mb {
				msgChan <- msg
			}
			return nil
		})
		go func() { <-t.Context().Done(); close(msgChan) }()

		db.MustExec("INSERT INTO " + db.Schema + ".schema_ins VALUES (1, 'hello')")
		db.MustExec("INSERT INTO " + db.Schema + ".schema_ins VALUES (2, 'world')")

		var msgs []*service.Message
		for msg := range msgChan {
			msgs = append(msgs, msg)
			if len(msgs) >= 2 {
				break
			}
		}
		require.Len(t, msgs, 2)

		for i, msg := range msgs {
			s := oracledbtest.ExtractSchema(t, msg)
			assert.Equal(t, "SCHEMA_INS", s.Name, "msg %d", i)
			require.Len(t, s.Children, 2, "msg %d", i)
		}

		// Fingerprint should be stable across inserts to the same table
		assert.Equal(t, oracledbtest.ExtractFingerprint(t, msgs[0]), oracledbtest.ExtractFingerprint(t, msgs[1]))

		require.NoError(t, stream.StopWithin(10*time.Second))
	})

	t.Run("Streaming update schema", func(t *testing.T) {
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_upd",
			"CREATE TABLE "+db.Schema+".schema_upd (id NUMBER(10) PRIMARY KEY, a VARCHAR2(50), b VARCHAR2(50), c VARCHAR2(50))"))

		msgChan := make(chan *service.Message, 10)
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_UPD"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
			for _, msg := range mb {
				msgChan <- msg
			}
			return nil
		})
		go func() { <-t.Context().Done(); close(msgChan) }()

		// INSERT a row (all columns), then UPDATE only column B
		db.MustExec("INSERT INTO " + db.Schema + ".schema_upd VALUES (1, 'x', 'y', 'z')")
		db.MustExec("UPDATE " + db.Schema + ".schema_upd SET b = 'updated' WHERE id = 1")

		var msgs []*service.Message
		for msg := range msgChan {
			msgs = append(msgs, msg)
			if len(msgs) >= 2 {
				break
			}
		}
		require.Len(t, msgs, 2)

		// Both INSERT and UPDATE should carry the same full table schema
		insertSchema := oracledbtest.ExtractSchema(t, msgs[0])
		updateSchema := oracledbtest.ExtractSchema(t, msgs[1])

		assert.Equal(t, "SCHEMA_UPD", insertSchema.Name)
		assert.Equal(t, "SCHEMA_UPD", updateSchema.Name)
		require.Len(t, insertSchema.Children, 4, "full table schema should have 4 columns")
		require.Len(t, updateSchema.Children, 4, "UPDATE should carry full table schema, not just SET columns")

		assert.Equal(t, oracledbtest.ExtractFingerprint(t, msgs[0]), oracledbtest.ExtractFingerprint(t, msgs[1]),
			"INSERT and UPDATE on same table should have identical schema fingerprints")

		require.NoError(t, stream.StopWithin(10*time.Second))
	})

	t.Run("Streaming Delete Schema", func(t *testing.T) {
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_del",
			"CREATE TABLE "+db.Schema+".schema_del (id NUMBER(10) PRIMARY KEY, val VARCHAR2(50))"))

		msgChan := make(chan *service.Message, 10)
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_DEL"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
			for _, msg := range mb {
				msgChan <- msg
			}
			return nil
		})
		go func() { <-t.Context().Done(); close(msgChan) }()

		db.MustExec("INSERT INTO " + db.Schema + ".schema_del VALUES (1, 'doomed')")
		db.MustExec("DELETE FROM " + db.Schema + ".schema_del WHERE id = 1")

		var msgs []*service.Message
		for msg := range msgChan {
			msgs = append(msgs, msg)
			if len(msgs) >= 2 {
				break
			}
		}
		require.Len(t, msgs, 2)

		insertSchema := oracledbtest.ExtractSchema(t, msgs[0])
		deleteSchema := oracledbtest.ExtractSchema(t, msgs[1])

		assert.Equal(t, "SCHEMA_DEL", insertSchema.Name)
		assert.Equal(t, "SCHEMA_DEL", deleteSchema.Name)
		require.Len(t, deleteSchema.Children, 2, "DELETE should carry full table schema")

		assert.Equal(t, oracledbtest.ExtractFingerprint(t, msgs[0]), oracledbtest.ExtractFingerprint(t, msgs[1]),
			"INSERT and DELETE on same table should have identical schema fingerprints")

		require.NoError(t, stream.StopWithin(10*time.Second))
	})
}

func TestIntegrationOracleDBCDCSchemaConsistentAcrossPhases(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSchemaConsistentAcrossPhases)
}

func testSchemaConsistentAcrossPhases(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_phases",
		"CREATE TABLE "+db.Schema+".schema_phases (id NUMBER(10) PRIMARY KEY, val VARCHAR2(50))"))

	db.MustExec("INSERT INTO " + db.Schema + ".schema_phases VALUES (1, 'snapshot')")

	var batch oracledbtest.MsgBatch

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_max_batch_size: 10` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_PHASES"]`

	stream := oracledbtest.StartPipeline(t, cfg, batch.Consumer())

	// Wait for snapshot
	assert.Eventually(t, func() bool {
		return batch.Count() >= 1
	}, 2*time.Minute, time.Second)

	snapshotMsg := batch.Clone()[0]
	batch.Reset()

	// Now insert via streaming
	db.MustExec("INSERT INTO " + db.Schema + ".schema_phases VALUES (2, 'streaming')")

	assert.Eventually(t, func() bool {
		return batch.Count() >= 1
	}, 2*time.Minute, time.Second)

	streamingMsg := batch.Clone()[0]

	snapshotFP := oracledbtest.ExtractFingerprint(t, snapshotMsg)
	streamingFP := oracledbtest.ExtractFingerprint(t, streamingMsg)

	assert.NotEmpty(t, snapshotFP)
	assert.NotEmpty(t, streamingFP)
	assert.Equal(t, snapshotFP, streamingFP,
		"snapshot and streaming phases should produce identical schema fingerprints for the same table")

	require.NoError(t, stream.StopWithin(10*time.Second))
}

func TestIntegrationOracleDBCDCSchemaColumnAdded(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSchemaColumnAdded)
}

func testSchemaColumnAdded(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_drift",
		"CREATE TABLE "+db.Schema+".schema_drift (id NUMBER(10) PRIMARY KEY, name VARCHAR2(100))"))

	msgChan := make(chan *service.Message, 10)
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_DRIFT"]`

	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
		for _, msg := range mb {
			msgChan <- msg
		}
		return nil
	})
	go func() { <-t.Context().Done(); close(msgChan) }()

	// INSERT before ALTER — schema has [ID, NAME]
	db.MustExec("INSERT INTO " + db.Schema + ".schema_drift VALUES (1, 'before')")

	msg1 := <-msgChan
	require.NotNil(t, msg1)
	fp1 := oracledbtest.ExtractFingerprint(t, msg1)
	s1 := oracledbtest.ExtractSchema(t, msg1)
	require.Len(t, s1.Children, 2)

	// ALTER TABLE to add a column, then drop and re-enable supplemental logging
	// to cover the new column (ORA-32588 if we just re-add without dropping first)
	db.MustExec("ALTER TABLE " + db.Schema + ".schema_drift ADD (email VARCHAR2(255))")
	db.MustDisableSupplementalLogging(t.Context(), db.Schema+".schema_drift")
	db.MustEnableSupplementalLogging(t.Context(), db.Schema+".schema_drift")

	// INSERT with new column — schema should now have [ID, NAME, EMAIL]
	db.MustExec("INSERT INTO " + db.Schema + ".schema_drift VALUES (2, 'after', 'test@example.com')")

	msg2 := <-msgChan
	require.NotNil(t, msg2)
	fp2 := oracledbtest.ExtractFingerprint(t, msg2)
	s2 := oracledbtest.ExtractSchema(t, msg2)

	require.Len(t, s2.Children, 3, "schema should include the new EMAIL column")
	email := oracledbtest.ChildByName(t, s2, "EMAIL")
	assert.Equal(t, schema.String, email.Type)

	assert.NotEqual(t, fp1, fp2, "fingerprint should change after column addition")

	require.NoError(t, stream.StopWithin(10*time.Second))
}

func TestIntegrationOracleDBCDCMultiTableSchema(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testMultiTableSchema)
}

func testMultiTableSchema(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_t1",
		"CREATE TABLE "+db.Schema+".schema_t1 (id NUMBER(10) PRIMARY KEY, val VARCHAR2(50))"))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_t2",
		"CREATE TABLE "+db.Schema+".schema_t2 (x DATE, y RAW(16), z BINARY_FLOAT)"))

	msgChan := make(chan *service.Message, 10)
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_T1", "` + db.Schema + `.SCHEMA_T2"]`

	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, func(_ context.Context, mb service.MessageBatch) error {
		for _, msg := range mb {
			msgChan <- msg
		}
		return nil
	})
	go func() { <-t.Context().Done(); close(msgChan) }()

	db.MustExec("INSERT INTO " + db.Schema + ".schema_t1 VALUES (1, 'hello')")
	db.MustExec("INSERT INTO " + db.Schema + ".schema_t2 VALUES (SYSDATE, HEXTORAW('DEADBEEFCAFEBABE0000000000000000'), 1.5)")

	// Collect 2 messages (one from each table)
	byTable := map[string]*service.Message{}
	for msg := range msgChan {
		table, _ := msg.MetaGet("table_name")
		byTable[table] = msg
		if len(byTable) == 2 {
			break
		}
	}
	require.Len(t, byTable, 2)

	s1 := oracledbtest.ExtractSchema(t, byTable["SCHEMA_T1"])
	s2 := oracledbtest.ExtractSchema(t, byTable["SCHEMA_T2"])

	assert.Equal(t, "SCHEMA_T1", s1.Name)
	require.Len(t, s1.Children, 2)

	assert.Equal(t, "SCHEMA_T2", s2.Name)
	require.Len(t, s2.Children, 3)

	fp1 := oracledbtest.ExtractFingerprint(t, byTable["SCHEMA_T1"])
	fp2 := oracledbtest.ExtractFingerprint(t, byTable["SCHEMA_T2"])
	assert.NotEqual(t, fp1, fp2, "different tables should have different fingerprints")

	require.NoError(t, stream.StopWithin(10*time.Second))
}

func TestIntegrationOracleDBCDCSchemaDataTypeConsistency(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testSchemaDataTypeConsistency)
}

func testSchemaDataTypeConsistency(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".schema_types",
		`CREATE TABLE `+db.Schema+`.schema_types (
			int_col       NUMBER(10)      PRIMARY KEY,
			bigint_col    NUMBER(18),
			decimal_col   NUMBER(20, 5),
			float_col     BINARY_FLOAT,
			double_col    BINARY_DOUBLE,
			date_col      DATE,
			ts_col        TIMESTAMP,
			tstz_col      TIMESTAMP WITH TIME ZONE,
			char_col      CHAR(10),
			varchar_col   VARCHAR2(100),
			raw_col       RAW(16),
			bit_col       NUMBER(1)
		)`))

	// Disable supplemental logging before snapshot insert
	db.MustDisableSupplementalLogging(t.Context(), db.Schema+".schema_types")

	// Insert row for snapshot
	db.MustExecContext(t.Context(), `INSERT INTO `+db.Schema+`.schema_types VALUES (
		1, 999999999999999999, 12345.67890,
		1.5, 2.5,
		TO_DATE('2020-06-15','YYYY-MM-DD'),
		TO_TIMESTAMP('2020-06-15 10:30:00','YYYY-MM-DD HH24:MI:SS'),
		TO_TIMESTAMP_TZ('2020-06-15 10:30:00 +00:00','YYYY-MM-DD HH24:MI:SS TZH:TZM'),
		'AAAAAAAAAA', 'hello',
		HEXTORAW('DEADBEEFCAFEBABE0000000000000000'),
		1
	)`)

	db.MustEnableSupplementalLogging(t.Context(), db.Schema+".schema_types")

	var batch oracledbtest.MsgBatch

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: true
  snapshot_max_batch_size: 10` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.SCHEMA_TYPES"]`

	stream := oracledbtest.StartPipeline(t, cfg, batch.Consumer())

	// Wait for snapshot message
	t.Log("Waiting for snapshot...")
	assert.Eventually(t, func() bool {
		return batch.Count() >= 1
	}, 2*time.Minute, time.Second)

	snapshotMsg := batch.Clone()[0]
	batch.Reset()

	// Insert same row via DML for streaming
	t.Log("Inserting streaming row...")
	db.MustExecContext(t.Context(), `INSERT INTO `+db.Schema+`.schema_types VALUES (
		2, 999999999999999999, 12345.67890,
		1.5, 2.5,
		TO_DATE('2020-06-15','YYYY-MM-DD'),
		TO_TIMESTAMP('2020-06-15 10:30:00','YYYY-MM-DD HH24:MI:SS'),
		TO_TIMESTAMP_TZ('2020-06-15 10:30:00 +00:00','YYYY-MM-DD HH24:MI:SS TZH:TZM'),
		'AAAAAAAAAA', 'hello',
		HEXTORAW('DEADBEEFCAFEBABE0000000000000000'),
		1
	)`)

	t.Log("Waiting for streaming message...")
	assert.Eventually(t, func() bool {
		return batch.Count() >= 1
	}, 2*time.Minute, time.Second)

	streamingMsg := batch.Clone()[0]

	// Define expected CommonType per column
	expectedTypes := map[string]schema.CommonType{
		"INT_COL":     schema.Int64,
		"BIGINT_COL":  schema.Int64,
		"DECIMAL_COL": schema.Decimal,
		"FLOAT_COL":   schema.Float32,
		"DOUBLE_COL":  schema.Float64,
		"DATE_COL":    schema.Timestamp,
		"TS_COL":      schema.Timestamp,
		"TSTZ_COL":    schema.Timestamp,
		"CHAR_COL":    schema.String,
		"VARCHAR_COL": schema.String,
		"RAW_COL":     schema.ByteArray,
		"BIT_COL":     schema.Int64,
	}

	// Verify schema metadata for both phases
	for phase, msg := range map[string]*service.Message{"snapshot": snapshotMsg, "streaming": streamingMsg} {
		s := oracledbtest.ExtractSchema(t, msg)
		assert.Equal(t, "SCHEMA_TYPES", s.Name, "%s schema name", phase)
		require.Len(t, s.Children, len(expectedTypes), "%s schema child count", phase)

		for colName, wantType := range expectedTypes {
			child := oracledbtest.ChildByName(t, s, colName)
			assert.Equal(t, wantType, child.Type, "%s: column %s type", phase, colName)
			assert.True(t, child.Optional, "%s: column %s should be optional", phase, colName)
		}
	}

	// Verify fingerprints match across phases
	assert.Equal(t, oracledbtest.ExtractFingerprint(t, snapshotMsg), oracledbtest.ExtractFingerprint(t, streamingMsg),
		"schema fingerprints should be identical across snapshot and streaming")

	// Verify data value types are consistent across phases.
	// With streaming value coercion, both snapshot and streaming should produce
	// the same Go types after JSON round-trip.
	snapshotData := make(map[string]any)
	streamingData := make(map[string]any)

	snapshotBytes, err := snapshotMsg.AsBytes()
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(snapshotBytes, &snapshotData))

	streamingBytes, err := streamingMsg.AsBytes()
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(streamingBytes, &streamingData))

	for colName := range expectedTypes {
		snapVal, snapOK := snapshotData[colName]
		streamVal, streamOK := streamingData[colName]

		if !snapOK || !streamOK {
			if !snapOK && !streamOK {
				continue
			}
			t.Errorf("column %s: present in snapshot=%v, streaming=%v", colName, snapOK, streamOK)
			continue
		}

		t.Logf("column %s: snapshot type=%T val=%v, streaming type=%T val=%v", colName, snapVal, snapVal, streamVal, streamVal)

		assert.IsTypef(t, snapVal, streamVal,
			"column %s: snapshot Go type %T != streaming Go type %T", colName, snapVal, streamVal)
	}

	require.NoError(t, stream.StopWithin(10*time.Second))
}

func TestIntegrationOracleDBCDCLOB(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testLOB)
}

func testLOB(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	t.Run("LOB_TRIM handling for SecureFile LOB updates", func(t *testing.T) {
		// Use default storage (SecureFile on Oracle Free 23c) so that Oracle emits
		// the SELECT_LOB_LOCATOR → LOB_WRITE(s) → LOB_TRIM(N) sequence on UPDATE.
		// The LOB_TRIM finalisation step must not discard already-accumulated fragments.
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobtrim",
			`CREATE TABLE `+db.Schema+`.lobtrim (
			id      NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,
			clobcol CLOB
		)`))

		var batch oracledbtest.Batch

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBTRIM"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer(t))

		t.Log("Inserting initial LOB row and waiting CDC event")
		{
			initialClob := strings.Repeat("A", 5000)
			db.MustExec("INSERT INTO "+db.Schema+".lobtrim (clobcol) VALUES (:1)", initialClob)

			assert.Eventually(t, func() bool {
				return batch.Count() >= 1
			}, time.Minute*2, time.Millisecond*500, "timed out waiting for INSERT CDC event")
		}

		t.Log("Updating LOB row and waiting for CDC event")
		{
			// UPDATE the row — Oracle emits SELECT_LOB_LOCATOR → LOB_WRITE(s) → LOB_TRIM.
			// The assembled CLOB value should equal the new content, not the old value.
			updatedClob := strings.Repeat("B", 5000)
			db.MustExec("UPDATE "+db.Schema+".lobtrim SET clobcol = :1 WHERE id = 1", updatedClob)

			assert.Eventually(t, func() bool {
				for _, msg := range batch.Clone() {
					var row map[string]any
					if err := json.Unmarshal([]byte(msg), &row); err != nil {
						continue
					}
					if v, ok := row["CLOBCOL"].(string); ok && v == updatedClob {
						return true
					}
				}
				return false
			}, time.Minute*2, time.Millisecond*500, "expected a CDC event carrying the updated CLOB value after LOB_TRIM handling")
		}
		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("LOB_TRIM handling for BASICFILE LOB updates", func(t *testing.T) {
		// BASICFILE storage emits LOB_TRIM(0) → LOB_WRITE(s) on UPDATE (clear-then-write),
		// whereas SecureFile emits LOB_WRITE(s) → LOB_TRIM(N). The LOB_TRIM(0) must not
		// discard the fragments written after it, and the assembled value should appear in
		// the UPDATE CDC event merged via MergeLOBsIntoDMLEvents.
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobtrimbasic",
			`CREATE TABLE `+db.Schema+`.lobtrimbasic (
			id      NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,
			clobcol CLOB
		) LOB(clobcol) STORE AS BASICFILE`))

		var batch oracledbtest.Batch

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBTRIMBASIC"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer(t))

		t.Log("Inserting initial LOB row and waiting CDC event")
		{
			initialClob := strings.Repeat("A", 5000)
			db.MustExec("INSERT INTO "+db.Schema+".lobtrimbasic (clobcol) VALUES (:1)", initialClob)

			assert.Eventually(t, func() bool {
				return batch.Count() >= 1
			}, time.Minute*2, time.Millisecond*500, "timed out waiting for INSERT CDC event")
		}

		t.Log("Updating LOB row and waiting for CDC event")
		{
			updatedClob := strings.Repeat("B", 5000)
			db.MustExec("UPDATE "+db.Schema+".lobtrimbasic SET clobcol = :1 WHERE id = 1", updatedClob)

			assert.Eventually(t, func() bool {
				for _, msg := range batch.Clone() {
					var row map[string]any
					if err := json.Unmarshal([]byte(msg), &row); err != nil {
						continue
					}
					if v, ok := row["CLOBCOL"].(string); ok && v == updatedClob {
						return true
					}
				}
				return false
			}, time.Minute*2, time.Millisecond*500, "expected a CDC event carrying the updated CLOB value after BASICFILE LOB_TRIM handling")
		}
		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("LOB_TRIM handling for BASICFILE out-of-row LOB updates", func(t *testing.T) {
		// BASICFILE with DISABLE STORAGE IN ROW stores the LOB out-of-row and does not
		// emit SELECT_LOB_LOCATOR. The inferLOBLocator path must create the accumulator
		// from an existing DML event, and the assembled value must appear in the UPDATE.
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobtrimbasicoor",
			`CREATE TABLE `+db.Schema+`.lobtrimbasicoor (
			id      NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY,
			clobcol CLOB
		) LOB(clobcol) STORE AS BASICFILE (DISABLE STORAGE IN ROW NOCACHE)`))

		var batch oracledbtest.Batch

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBTRIMBASICOOR"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer(t))

		t.Log("Inserting initial LOB row and waiting CDC event")
		{
			initialClob := strings.Repeat("A", 5000)
			db.MustExec("INSERT INTO "+db.Schema+".lobtrimbasicoor (clobcol) VALUES (:1)", initialClob)

			assert.Eventually(t, func() bool {
				return batch.Count() >= 1
			}, time.Minute*2, time.Millisecond*500, "timed out waiting for INSERT CDC event")
		}

		t.Log("Updating LOB row and waiting for CDC event")
		{
			updatedClob := strings.Repeat("B", 5000)
			db.MustExec("UPDATE "+db.Schema+".lobtrimbasicoor SET clobcol = :1 WHERE id = 1", updatedClob)

			assert.Eventually(t, func() bool {
				for _, msg := range batch.Clone() {
					var row map[string]any
					if err := json.Unmarshal([]byte(msg), &row); err != nil {
						continue
					}
					if v, ok := row["CLOBCOL"].(string); ok && v == updatedClob {
						return true
					}
				}
				return false
			}, time.Minute*2, time.Millisecond*500, "expected a CDC event carrying the updated CLOB value after BASICFILE out-of-row LOB_TRIM handling")
		}
		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("Filtering excludes unmonitored tables", func(t *testing.T) {
		// Two tables with out-of-line LOB columns. DISABLE STORAGE IN ROW forces Oracle to
		// emit SELECT_LOB_LOCATOR / LOB_WRITE op codes (9/10/11) on every insert — exactly
		// the operation class that was previously unfiltered by the LogMiner SQL query, allowing
		// LOB writes to unmonitored tables to leak into the output.
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobfilter_included",
			`CREATE TABLE `+db.Schema+`.lobfilter_included (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY, data NCLOB) LOB(data) STORE AS BASICFILE (DISABLE STORAGE IN ROW)`))
		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobfilter_excluded",
			`CREATE TABLE `+db.Schema+`.lobfilter_excluded (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY, data NCLOB) LOB(data) STORE AS BASICFILE (DISABLE STORAGE IN ROW)`))

		var batch oracledbtest.Batch

		// Only lobfilter_included is in the include list; lobfilter_excluded must produce no output.
		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBFILTER_INCLUDED"]`

		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer(t))

		lobVal := strings.Repeat("X", 5000)
		for range 5 {
			db.MustExec("INSERT INTO "+db.Schema+".lobfilter_included (data) VALUES (:1)", lobVal)
			db.MustExec("INSERT INTO "+db.Schema+".lobfilter_excluded (data) VALUES (:1)", lobVal)
		}

		// Exactly 5 messages must arrive — those from lobfilter_included only.
		assert.Eventually(t, func() bool {
			return batch.Count() == 5
		}, time.Minute*2, time.Millisecond*500, "timed out waiting for 5 messages from included table")

		// No messages from lobfilter_excluded should leak through.
		assert.Never(t, func() bool {
			return batch.Count() > 5
		}, time.Second*3, time.Millisecond*200, "received unexpected messages from excluded table")

		require.NoError(t, stream.StopWithin(time.Second*10))
	})

	t.Run("Preserves writes across window boundaries", func(t *testing.T) {
		if mode.IsXStream() {
			t.Skip("mining windows are a LogMiner concept")
		}
		const (
			chunks    = 100
			chunkSize = 500
		)
		// Deterministic, non-repeating bytes so truncation or reordering is detectable.
		var (
			want   []byte
			writes strings.Builder
		)
		for i := range chunks {
			chunk := make([]byte, chunkSize)
			for j := range chunk {
				chunk[j] = byte(i*31 + j*7 + i*j)
			}
			want = append(want, chunk...)
			fmt.Fprintf(&writes, "DBMS_LOB.WRITEAPPEND(loc, %d, HEXTORAW('%X')); %s.lobwindow_bump_scn;\n", chunkSize, chunk, db.Schema)
		}

		for _, test := range []struct {
			name string
			pk   string
		}{
			{name: "with primary key", pk: " PRIMARY KEY"},
			{name: "without primary key"},
		} {
			t.Run(test.name, func(t *testing.T) {
				table := db.Schema + ".lobwindow"
				scratch := db.Schema + ".lobscratch"
				if test.pk == "" {
					table += "nopk"
				}
				include := strings.ToUpper(strings.TrimPrefix(table, db.Schema+"."))

				// SECUREFILE with DISABLE STORAGE IN ROW makes every write produce LOB_WRITE redo.
				require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), table,
					`CREATE TABLE `+table+` (id NUMBER`+test.pk+`, note VARCHAR2(20), payload BLOB)
				LOB(payload) STORE AS SECUREFILE (DISABLE STORAGE IN ROW)`))
				// lobwindow_bump_scn commits in its own transaction, advancing the SCN without ending the LOB transaction.
				db.MustExec(`CREATE TABLE ` + scratch + `_` + include + ` (n NUMBER)`)
				db.MustExec(`CREATE OR REPLACE PROCEDURE ` + db.Schema + `.lobwindow_bump_scn IS PRAGMA AUTONOMOUS_TRANSACTION; BEGIN
				INSERT INTO ` + scratch + `_` + include + ` VALUES (1); COMMIT; END;`)
				db.MustExec("INSERT INTO " + table + " (id, note, payload) VALUES (1, 'seed', HEXTORAW('00'))")
				db.MustExec("INSERT INTO " + table + " (id, note, payload) VALUES (2, 'barrier', HEXTORAW('00'))")

				// Own checkpoint table per subtest: a shared one would resume the second pipeline from the first one's SCN.
				// A fixed one-SCN window puts a boundary at every SCN of the transaction, whatever the timing.
				cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.Schema + `.ckpt_` + include + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 1
    min_scn_window_size: 0
    max_scn_window_size: 1
    mining_interval: 10ms
    backoff_interval: 100ms`) + `
  include: ["` + db.Schema + `.` + include + `"]`

				var (
					batch  oracledbtest.Batch
					logBuf oracledbtest.SyncBuffer
				)
				logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelDebug}))
				stream := oracledbtest.StartPipelineWithLogger(t, cfg, logger, batch.Consumer(t))
				oracledbtest.WaitForStreaming(t, &logBuf)

				db.MustExec(`DECLARE loc BLOB; BEGIN
				SELECT payload INTO loc FROM ` + table + ` WHERE id = 1 FOR UPDATE;
				DBMS_LOB.TRIM(loc, 0);
				` + writes.String() + `
				UPDATE ` + table + ` SET note = 'rewritten' WHERE id = 1;
				COMMIT; END;`)
				// Later transaction, so its message arrives after every message of the LOB transaction.
				db.MustExec("UPDATE " + table + " SET note = 'done' WHERE id = 2")

				type row struct {
					ID      json.Number `json:"ID"`
					Payload string      `json:"PAYLOAD"`
				}
				var rows []row
				require.Eventually(t, func() bool {
					for _, m := range batch.Clone() {
						var r row
						if json.Unmarshal([]byte(m), &r) == nil && r.ID == "2" {
							return true
						}
					}
					return false
				}, 5*time.Minute, 500*time.Millisecond, "timed out waiting for the barrier change")
				for _, m := range batch.Clone() {
					var r row
					require.NoError(t, json.Unmarshal([]byte(m), &r))
					if r.ID == "1" {
						rows = append(rows, r)
					}
				}

				// Exactly one message for the row, not an extra UPDATE ... AND ROWID emitted for INTERNAL rows.
				require.Len(t, rows, 1, "expected one message for the rewritten row")
				got, err := base64.StdEncoding.DecodeString(rows[0].Payload)
				require.NoError(t, err)
				assert.Truef(t, bytes.Equal(want, got), "BLOB mismatch: want %d bytes, got %d bytes", len(want), len(got))

				assert.Contains(t, logBuf.String(), "Re-mining", "no mining window boundary fell inside the open LOB transaction")
				require.NoError(t, stream.StopWithin(time.Second*10))
			})
		}
	})
}

// TestIntegrationOracleDBCDCLOBUpdateSurvivesRestart verifies that a LOB update
// is not lost after a restart. Transaction B has only LOB events. Transaction A
// commits while B is open. Then the connector restarts before B commits.
func TestIntegrationOracleDBCDCLOBUpdateSurvivesRestart(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testLOBUpdateSurvivesRestart)
}

func testLOBUpdateSurvivesRestart(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobresume",
		"CREATE TABLE "+db.Schema+".lobresume (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY, clobcol CLOB)"))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".lobresume_other",
		"CREATE TABLE "+db.Schema+".lobresume_other (id NUMBER GENERATED ALWAYS AS IDENTITY (NOCACHE) PRIMARY KEY)"))

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  stream_snapshot: false` + mode.Config(t, `
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.LOBRESUME", "` + db.Schema + `.LOBRESUME_OTHER"]`

	var batch oracledbtest.MsgBatch
	hasMsg := func(match func(*service.Message) bool) bool {
		return slices.ContainsFunc(batch.Clone(), match)
	}
	updatedClob := strings.Repeat("B", 5000)
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer())

	// Insert the LOB row.
	db.MustExec("INSERT INTO "+db.Schema+".lobresume (clobcol) VALUES (:1)", strings.Repeat("A", 5000))
	require.Eventually(t, func() bool { return batch.Count() >= 1 }, time.Minute, 500*time.Millisecond)

	// Update the LOB in transaction B and leave B open. Oracle emits only LOB
	// events for an out-of-row SecureFile update. It emits no DML row.
	conn, err := db.Conn(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	txB, err := conn.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	_, err = txB.ExecContext(t.Context(), "UPDATE "+db.Schema+".lobresume SET clobcol = :1 WHERE id = 1", updatedClob)
	require.NoError(t, err)

	// Commit transaction A. Stop the connector after the checkpoint of A is stored.
	db.MustExec("INSERT INTO " + db.Schema + ".lobresume_other (id) VALUES (DEFAULT)")
	require.Eventually(t, func() bool {
		var val []byte
		if err := db.QueryRowContext(t.Context(), "SELECT cache_val FROM "+db.CheckpointTable()).Scan(&val); err != nil {
			return false
		}
		stored, err := replication.SCNFromBytes(val)
		if err != nil {
			return false
		}
		return hasMsg(func(msg *service.Message) bool {
			table, _ := msg.MetaGet("table_name")
			raw, _ := msg.MetaGet("checkpoint_scn")
			scnA, err := replication.ParseSCN(raw)
			return table == "LOBRESUME_OTHER" && err == nil && stored >= scnA
		})
	}, time.Minute, 500*time.Millisecond, "timed out waiting for the checkpoint of transaction A")
	require.NoError(t, stream.StopWithin(10*time.Second))

	// Commit transaction B while the connector is stopped. Restart and expect the update of B.
	require.NoError(t, txB.Commit())
	batch.Reset()
	stream = oracledbtest.StartPipeline(t, cfg, batch.Consumer())
	t.Cleanup(func() { _ = stream.StopWithin(10 * time.Second) })

	require.Eventually(t, func() bool {
		return hasMsg(func(msg *service.Message) bool {
			b, err := msg.AsBytes()
			return err == nil && bytes.Contains(b, []byte(updatedClob))
		})
	}, time.Minute, 500*time.Millisecond, "the LOB update of transaction B was lost after the restart")
}

// TestIntegrationOracleDBCDCNationalCharset verifies that non-ASCII data in
// NVARCHAR2 columns — which Oracle LogMiner emits as UNISTR('...\XXXX...') in
// SQL_REDO — is decoded to the correct UTF-8 string end-to-end.
func TestIntegrationOracleDBCDCNationalCharset(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testNationalCharset)
}

func testNationalCharset(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	ctx := t.Context()

	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, db.Schema+".natchar",
		"CREATE TABLE "+db.Schema+".natchar (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, nv NVARCHAR2(50))"))

	msgChan := make(chan *service.Message, 64)
	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.NATCHAR"]
  batching:
    count: 1`

	var startLogs oracledbtest.SyncBuffer
	streamBuilder := service.NewStreamBuilder()
	require.NoError(t, streamBuilder.AddInputYAML(cfg))
	streamBuilder.SetLogger(slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &startLogs), &slog.HandlerOptions{Level: slog.LevelInfo})))
	require.NoError(t, streamBuilder.AddBatchConsumerFunc(func(_ context.Context, mb service.MessageBatch) error {
		for _, msg := range mb {
			select {
			case msgChan <- msg:
			default:
			}
		}
		return nil
	}))
	stream, err := streamBuilder.Build()
	require.NoError(t, err)
	license.InjectTestService(stream.Resources())
	go func() { _ = stream.Run(ctx) }()

	oracledbtest.WaitForStreaming(t, &startLogs)
	// café (BMP) and 😀 (U+1F600, requires a UTF-16 surrogate pair).
	db.MustExec("INSERT INTO "+db.Schema+".natchar (nv) VALUES (:1)", "café 😀")

	var got string
	require.Eventually(t, func() bool {
		select {
		case msg := <-msgChan:
			b, err := msg.AsBytes()
			if err != nil {
				return false
			}
			var row map[string]any
			if err := json.Unmarshal(b, &row); err != nil {
				return false
			}
			if v, ok := row["NV"].(string); ok && v != "" {
				got = v
				return true
			}
			return false
		default:
			return false
		}
	}, 30*time.Second, 250*time.Millisecond, "did not receive the NVARCHAR2 change event")

	assert.Equal(t, "café 😀", got, "NVARCHAR2 value should be decoded from UNISTR to correct UTF-8")
	_ = stream.StopWithin(10 * time.Second)
}

// TestIntegrationOracleDBCDCOnlineLogRecycledMidQuery verifies that a query
// failing with ORA-01368, because Oracle reused an online redo log before the
// query reached it, is retried from near where it stopped rather than from the
// start of its window. It pauses the query by blocking the consumer, reuses the
// log, and asserts every row is delivered with only a few redelivered.
func TestIntegrationOracleDBCDCOnlineLogRecycledMidQuery(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: this test restarts the instance.

	ctx := t.Context()
	connStr, db, ctr := oracledbtest.SetupTestWithOracleDBVersionAndContainer(t)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(ctx, db.Schema+".log_recycle",
		"CREATE TABLE "+db.Schema+".log_recycle (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note VARCHAR2(64))"))

	// Without ARCHIVELOG mode a reused online log's redo is gone for good, so
	// there would be nothing for the retry to recover from.
	var logMode string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT LOG_MODE FROM V$DATABASE").Scan(&logMode))
	if logMode != "ARCHIVELOG" {
		t.Log("Enabling ARCHIVELOG mode via a SYSDBA SQL*Plus session...")
		out := oracledbtest.MustExecInContainer(t, ctx, ctr,
			`echo -e "SHUTDOWN IMMEDIATE;\nSTARTUP MOUNT;\nALTER DATABASE ARCHIVELOG;\nALTER DATABASE OPEN;\nexit;" | sqlplus -S / as sysdba`,
			tcexec.WithUser("oracle"))
		require.NotContains(t, out, "ORA-", "unexpected Oracle error enabling ARCHIVELOG mode")
		require.Eventually(t, func() bool {
			pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return db.PingContext(pingCtx) == nil
		}, time.Minute*5, time.Second*3, "database did not become reachable again after enabling ARCHIVELOG mode")
	}

	cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none
  logminer:
    scn_window_size: 1000000
    max_scn_window_size: 1000000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["` + db.Schema + `.LOG_RECYCLE"]
  batching:
    count: 100
    period: 500ms`

	var (
		outMu sync.Mutex
		ids   = map[string]int{} // delivery count per row ID
		total int
	)
	var (
		blockOnce sync.Once
		blocked   = make(chan struct{})
		release   = make(chan struct{})
	)
	gate := false // when true, the consumer blocks on its first batch until release is closed
	consume := func(ctx context.Context, mb service.MessageBatch) error {
		outMu.Lock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			require.NoError(t, err)
			var row map[string]any
			require.NoError(t, json.Unmarshal(b, &row))
			ids[fmt.Sprint(row["ID"])]++
			total++
		}
		shouldBlock := gate
		outMu.Unlock()

		if shouldBlock {
			blockOnce.Do(func() { close(blocked) })
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return nil
	}
	delivered := func() (distinct, all int) {
		outMu.Lock()
		defer outMu.Unlock()
		return len(ids), total
	}

	runStream := func(logOut io.Writer) *service.Stream {
		streamBuilder := service.NewStreamBuilder()
		streamBuilder.SetLogger(slog.New(slog.NewTextHandler(logOut, &slog.HandlerOptions{Level: slog.LevelInfo})))
		require.NoError(t, streamBuilder.AddInputYAML(cfg))
		require.NoError(t, streamBuilder.AddBatchConsumerFunc(consume))

		stream, err := streamBuilder.Build()
		require.NoError(t, err)
		license.InjectTestService(stream.Resources())

		go func() {
			if err := stream.Run(t.Context()); err != nil && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		return stream
	}

	t.Log("Launching component to establish a checkpoint before the test data...")
	var startLogs oracledbtest.SyncBuffer
	stream := runStream(io.MultiWriter(os.Stdout, &startLogs))
	oracledbtest.WaitForStreaming(t, &startLogs)
	db.MustExec("INSERT INTO " + db.Schema + ".log_recycle (note) VALUES ('warmup')")
	db.MustExec("COMMIT")
	require.Eventually(t, func() bool {
		_, all := delivered()
		return all == 1
	}, time.Minute*2, time.Millisecond*500, "warmup row was not delivered")
	require.NoError(t, stream.StopWithin(time.Second*10))

	// Many small transactions in archived redo put a long run of commits
	// between where the blocked query pauses and the online log at the end of
	// the window, so neither the driver's fetch buffer nor LogMiner has
	// reached the online log by the time it is reused.
	const (
		archivedTxns = 200
		rowsPerTxn   = 100
		onlineRows   = 2000
		expectedRows = 1 + archivedTxns*rowsPerTxn + onlineRows
	)
	t.Log("Generating transactions in archived redo...")
	db.MustExec(fmt.Sprintf(`
	BEGIN
		FOR t IN 1..%d LOOP
			FOR i IN 1..%d LOOP
				INSERT INTO `+db.Schema+`.log_recycle (note) VALUES ('archived');
			END LOOP;
			COMMIT;
		END LOOP;
	END;`, archivedTxns, rowsPerTxn))
	db.MustExec("ALTER SYSTEM ARCHIVE LOG CURRENT")

	t.Log("Generating a transaction left in the current online redo log...")
	db.MustExec(fmt.Sprintf(`
	BEGIN
		FOR i IN 1..%d LOOP
			INSERT INTO `+db.Schema+`.log_recycle (note) VALUES ('online');
		END LOOP;
		COMMIT;
	END;`, onlineRows))
	var onlineSeq, groups int64
	require.NoError(t, db.QueryRowContext(ctx, "SELECT SEQUENCE# FROM V$LOG WHERE STATUS = 'CURRENT'").Scan(&onlineSeq))
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM V$LOG").Scan(&groups))

	t.Log("Relaunching component with a consumer that blocks mid-window...")
	outMu.Lock()
	gate = true
	outMu.Unlock()
	var logBuf oracledbtest.SyncBuffer
	stream = runStream(io.MultiWriter(os.Stdout, &logBuf))

	select {
	case <-blocked:
	case <-time.After(time.Minute * 2):
		t.Fatal("consumer never received a batch from the resumed pipeline")
	}
	// Let the mining loop run into the blocked consumer and stop fetching.
	time.Sleep(2 * time.Second)

	t.Logf("Reusing online redo log sequence %d (%d groups) while the query is paused...", onlineSeq, groups)
	for range groups + 1 {
		db.MustExec("ALTER SYSTEM ARCHIVE LOG CURRENT")
		db.MustExec("ALTER SYSTEM CHECKPOINT")
	}
	var stillOnline int
	require.NoError(t, db.QueryRowContext(ctx, "SELECT COUNT(*) FROM V$LOG WHERE SEQUENCE# = :1", onlineSeq).Scan(&stillOnline))
	require.Zero(t, stillOnline, "online log sequence %d must have been reused before the query reaches it", onlineSeq)

	outMu.Lock()
	gate = false
	outMu.Unlock()
	close(release)

	require.Eventually(t, func() bool {
		distinct, all := delivered()
		t.Logf("Delivered %d rows (%d distinct) of %d...", all, distinct, expectedRows)
		return distinct == expectedRows
	}, time.Minute*3, time.Second, "not every row was delivered after the log recycle")

	// The retry re-reads the rows at the SCN the query stopped at, so a few
	// redeliveries are expected. Retrying from the start of the window would
	// redeliver all archivedTxns*rowsPerTxn rows, and may never stop.
	time.Sleep(10 * time.Second)
	distinct, all := delivered()
	assert.Equal(t, expectedRows, distinct)
	assert.LessOrEqual(t, all-distinct, 10*rowsPerTxn, "the retry must resume near where the query stopped, not replay the window")

	require.Contains(t, logBuf.String(), "ORA-01368",
		"the query must hit ORA-01368 for this test to exercise the retry; if it did not, the online log was not reused before the query reached it")
	assert.Contains(t, logBuf.String(), "retrying from SCN")

	require.NoError(t, stream.StopWithin(time.Second*10))
}

// TestIntegrationOracleDBCDCConvertsHostOffset checks LogMiner timestamps on a
// non-UTC host (the shared container runs at Asia/Kolkata, +05:30), and that
// go-ora still labels DATE values UTC, which the conversion relies on.
func TestIntegrationOracleDBCDCConvertsHostOffset(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	oracledbtest.ForEachStreamMode(t, testConvertsHostOffset)
}

func testConvertsHostOffset(t *testing.T, mode oracledbtest.StreamMode) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	t.Run("Converts LogMiner timestamps using the host offset", func(t *testing.T) {
		var dbOffsetSecs int
		require.NoError(t, db.QueryRowContext(t.Context(),
			`SELECT EXTRACT(TIMEZONE_HOUR FROM SYSTIMESTAMP) * 3600 + EXTRACT(TIMEZONE_MINUTE FROM SYSTIMESTAMP) * 60 FROM DUAL`).Scan(&dbOffsetSecs))
		// Fail rather than skip: a UTC host means the container TZ setting was lost
		// and this test (and the non-UTC coverage of the whole suite) is vacuous.
		require.NotZero(t, dbOffsetSecs, "database host clock is UTC; the shared container must run with TZ=%s", oracledbtest.HostTimezone)
		offset := time.Duration(dbOffsetSecs) * time.Second

		require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".foo",
			"CREATE TABLE "+db.Schema+".foo (id NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, val NUMBER)"))

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.CheckpointTable() + `
  snapshot_mode: none` + mode.Config(t, `
  logminer:
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s`) + `
  include: ["` + db.Schema + `.FOO"]
  batching:
    count: 1`

		var logBuf oracledbtest.SyncBuffer
		logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logBuf), &slog.HandlerOptions{Level: slog.LevelInfo}))

		msgChan := make(chan *service.Message, 10)
		stream := oracledbtest.StartPipelineWithLogger(t, cfg, logger, func(_ context.Context, mb service.MessageBatch) error {
			for _, msg := range mb {
				msgChan <- msg
			}
			return nil
		})
		t.Cleanup(func() {
			if err := stream.StopWithin(10 * time.Second); err != nil {
				t.Log(err)
			}
		})

		oracledbtest.WaitForStreaming(t, &logBuf)

		t.Log("Then: the detected database offset is logged")
		wantLog := "Database UTC offset is " + time.Now().In(time.FixedZone("", dbOffsetSecs)).Format("-07:00")
		require.Eventually(t, func() bool {
			return strings.Contains(logBuf.String(), wantLog)
		}, 10*time.Second, 100*time.Millisecond, "expected log %q", wantLog)

		db.MustExec("INSERT INTO " + db.Schema + ".foo (val) VALUES (1)")
		msgs := oracledbtest.CollectMessages(t, msgChan, 1)
		require.Len(t, msgs, 1)

		t.Log("Then: timestamps are close to now, not shifted by the host offset")
		const tolerance = 2 * time.Minute
		now := time.Now()
		for _, key := range []string{"source_ts_ms", "commit_ts_ms"} {
			str, ok := msgs[0].MetaGet(key)
			require.Truef(t, ok, "missing %q metadata", key)
			ms, err := strconv.ParseInt(str, 10, 64)
			require.NoErrorf(t, err, "%s %q is not a valid int64", key, str)
			got := time.UnixMilli(ms)

			assert.WithinDurationf(t, now, got, tolerance, "%s should be close to now", key)
			// Unconverted, the host wall-clock digits labelled UTC land at now+offset.
			assert.Greaterf(t, got.Sub(now.Add(offset)).Abs(), tolerance, "%s must not be close to now+%s (unconverted)", key, offset)
		}
	})

	// Tripwire: go-ora ignores SERVER LOCATION (sijms/go-ora#686). If this fails,
	// add a "SERVER LOCATION=UTC" connection override so DATE/TIMESTAMP values
	// stay UTC-labelled, and check TIMESTAMP WITH LOCAL TIME ZONE handling.
	t.Run("go-ora ignores SERVER LOCATION for DATE and TIMESTAMP", func(t *testing.T) {
		sep := "?"
		if strings.Contains(connStr, "?") {
			sep = "&"
		}
		kolkataDB, err := sql.Open("oracle", connStr+sep+"SERVER%20LOCATION=Asia/Kolkata")
		require.NoError(t, err)
		t.Cleanup(func() { _ = kolkataDB.Close() })

		var gotDate, gotTS time.Time
		require.NoError(t, kolkataDB.QueryRowContext(t.Context(), `SELECT
			TO_DATE('2026-01-15 10:30:00', 'YYYY-MM-DD HH24:MI:SS'),
			TO_TIMESTAMP('2026-01-15 10:30:00.123456', 'YYYY-MM-DD HH24:MI:SS.FF6')
			FROM DUAL`).Scan(&gotDate, &gotTS))

		const msg = "go-ora now applies the server time zone to DATE/TIMESTAMP values (see sijms/go-ora#686). " +
			"Pin the driver to UTC (go-ora option \"SERVER LOCATION=UTC\") in the oracledb_cdc connection string overrides so column values and " +
			"LogMiner timestamps stay UTC-labelled (the host offset conversion assumes that), and check TIMESTAMP WITH LOCAL TIME ZONE handling."

		wantDate := time.Date(2026, 1, 15, 10, 30, 0, 0, time.UTC)
		wantTS := time.Date(2026, 1, 15, 10, 30, 0, 123456000, time.UTC)
		assert.True(t, wantDate.Equal(gotDate), "DATE: got %s, want %s. %s", gotDate, wantDate, msg)
		assert.True(t, wantTS.Equal(gotTS), "TIMESTAMP: got %s, want %s. %s", gotTS, wantTS, msg)
		assert.Equal(t, time.UTC, gotDate.Location(), "DATE location. %s", msg)
		assert.Equal(t, time.UTC, gotTS.Location(), "TIMESTAMP location. %s", msg)
	})
}
