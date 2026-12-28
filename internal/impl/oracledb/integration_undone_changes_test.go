// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// TestIntegrationOracleDBCDCUndoneChanges covers changes that a committed
// transaction made and then undid, with ROLLBACK TO SAVEPOINT or because the
// statement failed. The redo log holds the change and its undo. Neither was
// committed, so neither must be delivered.
func TestIntegrationOracleDBCDCUndoneChanges(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	var (
		rows = db.Schema + ".UNDOROWS"
		wide = db.Schema + ".UNDOWIDE"
	)
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), rows,
		"CREATE TABLE "+rows+" (id NUMBER PRIMARY KEY, v NUMBER CHECK (v < 100))"))
	// A full row is over one 8 KiB block, and its redo is split over several
	// LogMiner rows.
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), wide,
		"CREATE TABLE "+wide+" (id NUMBER PRIMARY KEY, a VARCHAR2(4000), b VARCHAR2(4000), c VARCHAR2(4000))"))
	const undoToA = "ROLLBACK TO SAVEPOINT a"
	// Each case is one transaction. A statement that starts with "!" must fail.
	// Long values are written as x*4000.
	tests := []struct {
		name  string
		setup []string
		txn   []string
		want  []string
	}{
		{
			name: "insert, to a savepoint",
			txn:  []string{"INSERT INTO $ROWS VALUES (1, 1)", "SAVEPOINT a", "INSERT INTO $ROWS VALUES (2, 1)", undoToA, "INSERT INTO $ROWS VALUES (3, 1)"},
			want: []string{"insert ID=1 V=1", "insert ID=3 V=1"},
		},
		{
			name:  "update, to a savepoint",
			setup: []string{"INSERT INTO $ROWS VALUES (10, 1)"},
			txn:   []string{"UPDATE $ROWS SET v = 2 WHERE id = 10", "SAVEPOINT a", "UPDATE $ROWS SET v = 3 WHERE id = 10", undoToA, "UPDATE $ROWS SET v = 4 WHERE id = 10"},
			want:  []string{"update ID=10 V=2", "update ID=10 V=4"},
		},
		{
			name:  "delete, to a savepoint",
			setup: []string{"INSERT INTO $ROWS VALUES (20, 1)", "INSERT INTO $ROWS VALUES (21, 1)"},
			txn:   []string{"DELETE FROM $ROWS WHERE id = 20", "SAVEPOINT a", "DELETE FROM $ROWS WHERE id = 21", undoToA},
			want:  []string{"delete ID=20 V=1"},
		},
		{
			name: "every change",
			txn:  []string{"SAVEPOINT a", "INSERT INTO $ROWS VALUES (30, 1)", "UPDATE $ROWS SET v = 2 WHERE id = 30", "DELETE FROM $ROWS WHERE id = 30", undoToA},
		},
		{
			name:  "insert, by a duplicate key",
			setup: []string{"INSERT INTO $ROWS VALUES (40, 1)"},
			txn:   []string{"INSERT INTO $ROWS VALUES (41, 1)", "!INSERT INTO $ROWS VALUES (40, 2)", "INSERT INTO $ROWS VALUES (42, 1)"},
			want:  []string{"insert ID=41 V=1", "insert ID=42 V=1"},
		},
		{
			name:  "update of several rows, by a failed check",
			setup: []string{"INSERT INTO $ROWS VALUES (50, 1)", "INSERT INTO $ROWS VALUES (51, 99)"},
			txn:   []string{"UPDATE $ROWS SET v = 5 WHERE id = 50", "!UPDATE $ROWS SET v = v + 1 WHERE id IN (50, 51)", "UPDATE $ROWS SET v = 7 WHERE id = 51"},
			want:  []string{"update ID=50 V=5", "update ID=51 V=7"},
		},
		{
			// The rows of one statement can share one redo record.
			name: "rows of one insert statement",
			txn:  []string{"INSERT INTO $ROWS SELECT 60 + LEVEL, 1 FROM DUAL CONNECT BY LEVEL <= 2", "SAVEPOINT a", "INSERT INTO $ROWS SELECT 63 + LEVEL, 1 FROM DUAL CONNECT BY LEVEL <= 3", undoToA},
			want: []string{"insert ID=61 V=1", "insert ID=62 V=1"},
		},
		{
			// The second row takes the ROW_ID that the first one had.
			name: "insert at the address of an undone insert",
			txn:  []string{"SAVEPOINT a", "INSERT INTO $ROWS VALUES (70, 1)", undoToA, "INSERT INTO $ROWS VALUES (71, 1)", "SAVEPOINT a", "UPDATE $ROWS SET v = 2 WHERE id = 71", undoToA},
			want: []string{"insert ID=71 V=1"},
		},
		{
			name:  "wide rows",
			setup: []string{"INSERT INTO $WIDE VALUES (1, RPAD('x', 4000, 'x'), RPAD('x', 4000, 'x'), RPAD('x', 4000, 'x'))"},
			txn: []string{
				"SAVEPOINT a",
				"INSERT INTO $WIDE VALUES (2, RPAD('y', 4000, 'y'), RPAD('y', 4000, 'y'), RPAD('y', 4000, 'y'))",
				"UPDATE $WIDE SET a = RPAD('z', 4000, 'z'), c = RPAD('z', 4000, 'z') WHERE id = 1",
				"DELETE FROM $WIDE WHERE id = 1",
				undoToA,
				"UPDATE $WIDE SET b = 'kept' WHERE id = 1",
			},
			want: []string{"update A=x*4000 B=kept C=x*4000 ID=1"},
		},
		{
			name:  "wide rows, one column",
			setup: []string{"INSERT INTO $WIDE VALUES (11, RPAD('x', 4000, 'x'), RPAD('x', 4000, 'x'), RPAD('x', 4000, 'x'))"},
			txn: []string{
				"SAVEPOINT a", "UPDATE $WIDE SET a = 'undone' WHERE id = 11", undoToA,
			},
		},
	}
	names := strings.NewReplacer("$ROWS", rows, "$WIDE", wide)
	for _, tc := range tests {
		for _, stmt := range tc.setup {
			db.MustExec(names.Replace(stmt))
		}
	}

	var batch oracledbtest.MsgBatch
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, `
oracledb_cdc:
  connection_string: `+connStr+`
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  snapshot_mode: none
  logminer:
    lob_enabled: true
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["`+rows+`", "`+wide+`"]`, batch.Consumer())
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})

	xids := make([]string, len(tests))
	for i, tc := range tests {
		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		for _, stmt := range tc.txn {
			stmt, mustFail := strings.CutPrefix(names.Replace(stmt), "!")
			_, err := tx.ExecContext(t.Context(), stmt)
			if mustFail {
				require.Errorf(t, err, "%s: %s", tc.name, stmt)
				continue
			}
			require.NoErrorf(t, err, "%s: %s", tc.name, stmt)
		}
		require.NoError(t, tx.QueryRowContext(t.Context(), "SELECT DBMS_TRANSACTION.LOCAL_TRANSACTION_ID FROM DUAL").Scan(&xids[i]))
		require.NoError(t, tx.Commit())
	}

	// The last row shows that every transaction before it was read.
	db.MustExec("INSERT INTO " + rows + " VALUES (999, 1)")
	require.Eventually(t, func() bool {
		return slices.ContainsFunc(batch.Clone(), func(m *service.Message) bool {
			change, err := describeChange(m)
			return err == nil && change == "insert ID=999 V=1"
		})
	}, 2*time.Minute, time.Second)

	byTxn := make(map[string][]string)
	for _, m := range batch.Clone() {
		txn, _ := m.MetaGet("transaction_id")
		change, err := describeChange(m)
		require.NoError(t, err)
		byTxn[txn] = append(byTxn[txn], change)
	}
	for i, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, byTxn[xids[i]])
		})
	}
}

// describeChange prints a delivered change as its operation and its columns by
// name. A value over 100 characters is printed as its first character and its
// length.
func describeChange(m *service.Message) (string, error) {
	b, err := m.AsBytes()
	if err != nil {
		return "", err
	}
	var row map[string]any
	if err := json.Unmarshal(b, &row); err != nil {
		return "", err
	}

	op, _ := m.MetaGet("operation")
	parts := []string{op}
	for _, col := range slices.Sorted(maps.Keys(row)) {
		val := fmt.Sprint(row[col])
		if len(val) > 100 {
			val = fmt.Sprintf("%c*%d", val[0], len(val))
		}
		parts = append(parts, col+"="+val)
	}
	return strings.Join(parts, " "), nil
}
