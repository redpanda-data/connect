// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// TestIntegrationOracleDBCDCLOBAllColumnLoggingWarning checks that a LOB
// enabled input warns about a table with key-only supplemental logging, and
// does not warn when ALL COLUMNS logging is on at database level.
func TestIntegrationOracleDBCDCLOBAllColumnLoggingWarning(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: database-level ALL COLUMNS supplemental logging is global
	// to the shared container, and it changes the redo of the parallel tests.
	// Go runs non-parallel tests, with their cleanups, before the parallel tests.

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	ctx := t.Context()

	// startAndCollectLogs starts a LOB enabled input on a key-only table and
	// returns the log output after the input entered its streaming phase. The
	// table warning is logged before that.
	startAndCollectLogs := func(t *testing.T, table string) string {
		t.Helper()
		full := db.Schema + "." + table
		db.MustExecContext(ctx, "CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, clobcol CLOB)")
		db.MustExecContext(ctx, "ALTER TABLE "+full+" ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS")

		cfg := `
oracledb_cdc:
  connection_string: ` + connStr + `
  checkpoint_cache_table_name: ` + db.Schema + `.ckpt_` + table + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["` + full + `"]
  batching:
    count: 10
    period: 200ms`

		var logs oracledbtest.SyncBuffer
		logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logs), &slog.HandlerOptions{Level: slog.LevelInfo}))
		stream := oracledbtest.StartPipelineWithLogger(t, cfg, logger, func(context.Context, service.MessageBatch) error { return nil })
		t.Cleanup(func() {
			if err := stream.StopWithin(10 * time.Second); err != nil {
				t.Log(err)
			}
		})
		oracledbtest.WaitForStreaming(t, &logs)
		return logs.String()
	}
	warning := func(table string) string {
		return "Table '" + strings.ToUpper(db.Schema+"."+table) + "' does not have ALL COLUMNS supplemental logging"
	}

	t.Run("without database level all columns logging", func(t *testing.T) {
		logs := startAndCollectLogs(t, "LOBWARNOFF")
		assert.Contains(t, logs, warning("LOBWARNOFF"))
	})

	t.Run("with database level all columns logging", func(t *testing.T) {
		db.MustExecContext(ctx, "ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
		t.Cleanup(func() {
			_, err := db.ExecContext(context.Background(), "ALTER DATABASE DROP SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
			require.NoError(t, err)
		})

		logs := startAndCollectLogs(t, "LOBWARNON")
		assert.NotContains(t, logs, warning("LOBWARNON"))
	})

	// Not parallel: PDB-level ALL COLUMNS supplemental logging is global to
	// FREEPDB1 of the shared container while it is on, and the cleanup drops it
	// before the parallel tests start. The CDB mode tests that share C##RPCN
	// with this subtest are either parallel or run after it.
	t.Run("with pdb level all columns logging", func(t *testing.T) {
		t.Log("Given: a PDB table with key-only logging, and ALL COLUMNS logging set in the PDB but not in CDB$ROOT")
		cdbConnStr, pdbDB, pdbName := oracledbtest.SetupCDBTestWithPDB(t)
		table := "LOBWARNPDB"
		full := pdbDB.Schema + "." + table
		pdbDB.MustExecContext(ctx, "CREATE TABLE "+full+" (id NUMBER PRIMARY KEY, clobcol CLOB)")
		pdbDB.MustExecContext(ctx, "ALTER TABLE "+full+" ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS")

		// pdbDB is a privileged connection whose session container is FREEPDB1.
		pdbDB.MustExecContext(ctx, "ALTER PLUGGABLE DATABASE ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
		t.Cleanup(func() {
			_, err := pdbDB.ExecContext(context.Background(), "ALTER PLUGGABLE DATABASE DROP SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
			require.NoError(t, err)
		})

		t.Log("When: a LOB enabled input starts with pdb_name set")
		cfg := `
oracledb_cdc:
  connection_string: ` + cdbConnStr + `
  pdb_name: ` + pdbName + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["` + full + `"]
  batching:
    count: 10
    period: 200ms`

		var logs oracledbtest.SyncBuffer
		logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logs), &slog.HandlerOptions{Level: slog.LevelInfo}))
		stream := oracledbtest.StartPipelineWithLogger(t, cfg, logger, func(context.Context, service.MessageBatch) error { return nil })
		t.Cleanup(func() {
			if err := stream.StopWithin(10 * time.Second); err != nil {
				t.Log(err)
			}
		})
		oracledbtest.WaitForStreaming(t, &logs)

		t.Log("Then: the input does not warn about the table")
		assert.NotContains(t, logs.String(), "Table '"+strings.ToUpper(full)+"' does not have ALL COLUMNS supplemental logging")
	})
}
