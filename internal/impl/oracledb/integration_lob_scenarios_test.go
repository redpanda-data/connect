// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"database/sql"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

var updateLOBScenarios = flag.Bool("update", false,
	"rewrite the want sections of testdata/lob/*.txtar from the actual output")

// TestIntegrationOracleDBCDCLOBScenarios runs each testdata/lob/*.txtar file
// against the shared Oracle container, and compares the events that the
// connector publishes to the want section of the file. See
// testdata/lob/README.md for the file format.
//
// Run it with -update to rewrite the want sections.
func TestIntegrationOracleDBCDCLOBScenarios(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	files, err := filepath.Glob(filepath.Join("testdata", "lob", "*.txtar"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "no scenario files in testdata/lob")

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	for si, file := range files {
		base := strings.TrimSuffix(filepath.Base(file), ".txtar")
		t.Run(base, func(t *testing.T) {
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			sc, err := parseLOBScenario(data)
			require.NoError(t, err)

			outputs := map[string]string{}
			for vi, v := range sc.variants {
				t.Run(v.name(), func(t *testing.T) {
					table := lobTableName(si, base, vi)
					got := runLOBScenario(t, connStr, db, sc, v, table)
					outputs[v.name()] = got
					if *updateLOBScenarios {
						return
					}
					want, ok := selectWant(sc.archive, v)
					require.Truef(t, ok, "no want section matches variant %s; run with -update", v.name())
					if !assert.Equal(t, want, got, "events differ from want (-want +got); run with -update to accept") {
						t.Logf("got:\n%s", got)
					}
				})
			}
			if *updateLOBScenarios && !t.Failed() {
				require.NoError(t, os.WriteFile(file, withWantSections(sc.archive, sc.variants, outputs), 0o644))
			}
		})
	}
}

var nonIdent = regexp.MustCompile(`[^A-Z0-9]+`)

// lobTableName returns a table name that is unique per scenario and variant.
// It is at most 25 bytes, so that the marker table name, which adds "_MARK",
// is at most 30. A scenario table with a longer name publishes no events at
// all (see the README).
func lobTableName(scenarioIdx int, base string, variantIdx int) string {
	prefix := fmt.Sprintf("LS%d_%d_", scenarioIdx, variantIdx)
	name := strings.Trim(nonIdent.ReplaceAllString(strings.ToUpper(base), "_"), "_")
	if room := 25 - len(prefix); len(name) > room {
		name = name[:room]
	}
	return prefix + name
}

// runLOBScenario runs one variant of a scenario and returns the published
// events in the want format. It runs setup.sql before the connector starts,
// so the connector does not publish what setup.sql wrote. Then it runs
// txn.sql in one session, and inserts a row into a marker table in another
// session. The marker table is part of the include list, so the connector
// publishes the marker row after the events of txn.sql, which tells this
// function that the output is complete.
func runLOBScenario(t *testing.T, connStr string, db *oracledbtest.TestDB, sc *lobScenario, v lobVariant, table string) string {
	t.Helper()
	ctx := t.Context()
	marker := table + "_MARK"

	setup, err := splitSQL(lobPlaceholders(sc.setup, db.Schema, table, v))
	require.NoError(t, err, "setup.sql")
	setupStmts, err := lobBinds(setup)
	require.NoError(t, err, "setup.sql")
	txn, err := splitSQL(lobPlaceholders(sc.txn, db.Schema, table, v))
	require.NoError(t, err, "txn.sql")
	txnStmts, err := lobBinds(txn)
	require.NoError(t, err, "txn.sql")

	for _, stmt := range setupStmts {
		db.MustExecContext(ctx, stmt.sql, stmt.args...)
	}
	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema+"."+marker+" (id NUMBER PRIMARY KEY)")
	db.MustEnableSupplementalLogging(ctx, db.Schema+"."+table)
	db.MustEnableSupplementalLogging(ctx, db.Schema+"."+marker)

	cfg := fmt.Sprintf(`
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: %s.CK_%s
  stream_snapshot: false
  logminer:
    lob_enabled: %s
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["%s.%s", "%s.%s"]`,
		connStr, db.Schema, table, v.vals[dimLOBEnabled], db.Schema, table, db.Schema, marker)

	var batch oracledbtest.MsgBatch
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer())
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})

	runLOBTxn(t, db.DB, txnStmts)
	db.MustExecContext(ctx, "INSERT INTO "+db.Schema+"."+marker+" VALUES (1)")

	isMarker := func(table string) bool { return strings.EqualFold(table, marker) }
	var (
		mu     sync.Mutex
		events []lobEvent
		seen   bool
		bad    error
	)
	require.Eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		events, seen, bad = nil, false, nil
		for _, m := range batch.Clone() {
			tbl, _ := m.MetaGet("table_name")
			if isMarker(tbl) {
				seen = true
				break
			}
			op, _ := m.MetaGet("operation")
			payload, err := m.AsBytes()
			if err != nil {
				bad = err
				return true
			}
			ev, err := normalizeLOBEvent(op, tbl, payload, table)
			if err != nil {
				bad = err
				return true
			}
			events = append(events, ev)
		}
		return seen
	}, 2*time.Minute, 200*time.Millisecond, "the marker row was not published")
	require.NoError(t, bad)

	out, err := formatLOBEvents(events)
	require.NoError(t, err)
	return out
}

// runLOBTxn runs the statements on one dedicated session. The Oracle driver
// commits after each statement outside a transaction, so this function opens a
// transaction on the first statement, and ends it at a bare COMMIT or
// ROLLBACK. A transaction that is still open at the end is an error.
func runLOBTxn(t *testing.T, db *sql.DB, stmts []lobStmt) {
	t.Helper()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close()

	var tx *sql.Tx
	for _, st := range stmts {
		stmt := st.sql
		switch strings.ToUpper(stmt) {
		case "COMMIT", "ROLLBACK":
			require.NotNilf(t, tx, "txn.sql: %s without a statement before it", stmt)
			if strings.EqualFold(stmt, "COMMIT") {
				require.NoError(t, tx.Commit())
			} else {
				require.NoError(t, tx.Rollback())
			}
			tx = nil
			continue
		}
		if tx == nil {
			tx, err = conn.BeginTx(ctx, nil)
			require.NoError(t, err)
		}
		_, err = tx.ExecContext(ctx, stmt, st.args...)
		if err != nil {
			_ = tx.Rollback()
		}
		require.NoErrorf(t, err, "txn.sql statement: %s", stmt)
	}
	if tx != nil {
		_ = tx.Rollback()
		require.FailNow(t, "txn.sql ends with an open transaction; end it with COMMIT; or ROLLBACK;")
	}
}
