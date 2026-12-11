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
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/tools/txtar"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// The schema suite shares the -update flag of the LOB suite, see
// integration_lob_scenarios_test.go. -update rewrites the want sections of the
// files of whichever suite runs.

// TestIntegrationOracleDBCDCSchemaScenarios runs each testdata/schema/*.txtar
// file against the shared Oracle container. For every variant of the file's
// matrix it records the schema metadata and the row that the connector
// publishes in each phase (snapshot, streaming insert, streaming changes, and
// streaming after a restart), and compares them to the want sections of the
// file. See testdata/schema/README.md for the file format.
//
// Run it with -update to rewrite the want sections.
func TestIntegrationOracleDBCDCSchemaScenarios(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	files, err := filepath.Glob(filepath.Join("testdata", "schema", "*.txtar"))
	require.NoError(t, err)
	require.NotEmpty(t, files, "no scenario files in testdata/schema")

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)

	for si, file := range files {
		base := strings.TrimSuffix(filepath.Base(file), ".txtar")
		t.Run(base, func(t *testing.T) {
			data, err := os.ReadFile(file)
			require.NoError(t, err)
			sc, err := parseSchemaScenario(data)
			require.NoError(t, err)

			// outputs holds, per kind and variant name, the actual sections.
			outputs := map[string]map[string]string{kindSchema: {}, kindValues: {}}
			for vi, v := range sc.variants {
				t.Run(v.name(), func(t *testing.T) {
					table := scenarioTableName("SS", si, base, vi)
					obs := runSchemaScenario(t, connStr, db, sc, v, table)
					sections := kindSections(obs)
					for kind, files := range sections {
						outputs[kind][v.name()] = sectionsText(files)
					}
					checkSchemaScenario(t, sc, v, obs, sections)
				})
			}
			if *updateScenarios && !t.Failed() {
				require.NoError(t, os.WriteFile(file, withSchemaWantSections(sc.archive, sc.variants, outputs), 0o644))
			}
		})
	}
}

// checkSchemaScenario logs every divergence between the phases, requires the
// header to explain it, and compares the actual sections to the golden.
func checkSchemaScenario(t *testing.T, sc *schemaScenario, v scenarioVariant, obs []phaseObs, sections map[string][]txtar.File) {
	t.Helper()

	if diverges(sections) {
		for _, line := range divergenceReport(obs) {
			t.Logf("DIVERGENCE [%s] %s", v.name(), line)
		}
		if !*updateScenarios && !strings.Contains(string(sc.archive.Comment), "# NOTE:") {
			t.Errorf("the phases publish different %s, so the want sections are split by phase, but the header has no # NOTE: that explains it", divergingKinds(sections))
		}
	}
	if *updateScenarios {
		return
	}
	for _, kind := range []string{kindSchema, kindValues} {
		want, ok := wantText(sc.archive, kind, v)
		if !assert.Truef(t, ok, "no want.%s section matches variant %s; run with -update", kind, v.name()) {
			continue
		}
		got := sectionsText(sections[kind])
		if !assert.Equalf(t, want, got, "%s differ from want (-want +got); run with -update to accept", kind) {
			t.Logf("got %s:\n%s", kind, got)
		}
	}
}

// runSchemaScenario runs one variant of a scenario and returns what the
// connector published in each phase.
//
//  1. snapshot: setup.sql creates the table, rows.sql runs with ${ID} = 1, and
//     then the connector starts and snapshots the row.
//  2. insert, and update or delete: once streaming, rows.sql runs with ${ID} = 2
//     and then changes.sql, if there is one, which LogMiner publishes.
//  3. restart: the connector stops and starts again from its checkpoint. It
//     does not snapshot, so it reads the schema from the Oracle catalog instead
//     of the snapshot's column metadata. rows.sql runs with ${ID} = 3.
//
// A marker table, which is part of the include list, tells the function when
// the connector has published everything of a phase.
func runSchemaScenario(t *testing.T, connStr string, db *oracledbtest.TestDB, sc *schemaScenario, v scenarioVariant, table string) []phaseObs {
	t.Helper()
	ctx := t.Context()
	marker := table + "_MARK"

	prep := func(src, label string, id int) []sqlStmt {
		stmts, err := splitSQL(schemaPlaceholders(src, db.Schema, table, id))
		require.NoError(t, err, label)
		out, err := expandBinds(stmts)
		require.NoError(t, err, label)
		return out
	}
	run := func(stmts []sqlStmt) {
		for _, st := range stmts {
			db.MustExecContext(ctx, st.sql, st.args...)
		}
	}

	run(prep(sc.setup, "setup.sql", 0))
	db.MustExecContext(ctx, "CREATE TABLE "+db.Schema+"."+marker+" (id NUMBER PRIMARY KEY)")
	db.MustEnableSupplementalLogging(ctx, db.Schema+"."+table)
	db.MustEnableSupplementalLogging(ctx, db.Schema+"."+marker)

	// Every variant uses the checkpoint table of the test and starts it empty.
	// The connector creates its upsert procedure once per schema, and that
	// procedure writes to the first checkpoint table that the schema had, so a
	// checkpoint table of its own per variant would never be written.
	_, _ = db.ExecContext(ctx, "DELETE FROM "+db.CheckpointTable())

	run(prep(sc.rows, "rows.sql", 1))

	cfg := fmt.Sprintf(`
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: %s
  stream_snapshot: true
  snapshot_max_batch_size: 10
  unbounded_number_handling: %s
  logminer:
    lob_enabled: %s
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["%s.%s", "%s.%s"]`,
		connStr, db.CheckpointTable(), v.vals[dimUnboundedNumber], v.vals[dimLOBEnabled],
		db.Schema, table, db.Schema, marker)

	start := func(batch *oracledbtest.MsgBatch) *service.Stream {
		stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer())
		t.Cleanup(func() {
			if err := stream.StopWithin(10 * time.Second); err != nil {
				t.Log(err)
			}
		})
		return stream
	}

	// First run: the snapshot, then the streamed insert and changes.
	var first oracledbtest.MsgBatch
	stream := start(&first)
	require.Eventually(t, func() bool {
		for _, m := range first.Clone() {
			if op, _ := m.MetaGet("operation"); op == "read" {
				return true
			}
		}
		return false
	}, 2*time.Minute, 200*time.Millisecond, "the snapshot row was not published")

	run(prep(sc.rows, "rows.sql", 2))
	if sc.changes != "" {
		run(prep(sc.changes, "changes.sql", 2))
	}
	db.MustExecContext(ctx, "INSERT INTO "+db.Schema+"."+marker+" VALUES (1)")
	firstMsgs := waitForMarker(t, &first, table, marker, 1)

	// The connector writes its checkpoint when it has acknowledged a batch,
	// which is after the consumer has the messages. Stop it only when the
	// checkpoint is there, or the restart below would take a new snapshot.
	require.Eventually(t, func() bool {
		var n int
		err := db.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+db.CheckpointTable()).Scan(&n)
		return err == nil && n > 0
	}, time.Minute, 200*time.Millisecond, "the connector did not write a checkpoint")
	require.NoError(t, stream.StopWithin(10*time.Second))

	var obs []phaseObs
	opCount := map[string]int{}
	var snapshotCopy phaseObs
	for _, m := range firstMsgs {
		if tbl, _ := m.MetaGet("table_name"); !strings.EqualFold(tbl, table) {
			continue
		}
		op, _ := m.MetaGet("operation")
		name := map[string]string{"read": "snapshot"}[op]
		if name == "" {
			name = op
		}
		opCount[name]++
		o := observe(t, m, name, table, name == "snapshot" || name == "insert")
		if name == "snapshot" && opCount[name] > 1 {
			// A snapshot that fails with the transient ORA-01466 (a table was
			// changed a moment ago, and the runner changes its tables just before the start) runs
			// again from the start, and publishes the rows again. That is
			// at-least-once delivery. Accept the copies, if they are equal.
			require.Equal(t, snapshotCopy.schema, o.schema, "a repeated snapshot event has another schema")
			require.Equal(t, snapshotCopy.values, o.values, "a repeated snapshot event has other values")
			continue
		}
		if name == "snapshot" {
			snapshotCopy = o
		}
		if opCount[name] > 1 {
			o.name += "#" + fmt.Sprint(opCount[name])
		}
		// A row is compared by value in the snapshot and in the insert.
		obs = append(obs, o)
	}
	require.GreaterOrEqual(t, opCount["snapshot"], 1, "the snapshot published no row")
	if opCount["snapshot"] > 1 {
		t.Logf("the snapshot published the row %d times (the snapshot ran again after a transient ORA-01466)", opCount["snapshot"])
	}
	if opCount["insert"] == 0 {
		// The marker row arrived after the insert, so LogMiner had it in the
		// window and the connector did not publish it. Record that.
		t.Logf("no insert event was published for rows.sql with ${ID} = 2")
		obs = append(obs, missingPhase("insert"))
	}

	// Restart: no snapshot, so the schema comes from the catalog.
	var second oracledbtest.MsgBatch
	stream = start(&second)
	run(prep(sc.rows, "rows.sql", 3))
	db.MustExecContext(ctx, "INSERT INTO "+db.Schema+"."+marker+" VALUES (2)")
	secondMsgs := waitForMarker(t, &second, table, marker, 2)
	require.NoError(t, stream.StopWithin(10*time.Second))

	// The connector delivers at least once, so earlier events can come again
	// first. The event of ${ID} = 3 is the last insert before the marker.
	var restart *service.Message
	for _, m := range secondMsgs {
		if tbl, _ := m.MetaGet("table_name"); !strings.EqualFold(tbl, table) {
			continue
		}
		op, _ := m.MetaGet("operation")
		require.NotEqual(t, "read", op, "the restarted connector ran a snapshot, so it did not read the schema from the catalog")
		if op == "insert" {
			restart = m
		}
	}
	if restart == nil {
		t.Logf("no insert event was published after the restart")
		obs = append(obs, missingPhase("restart"))
	} else {
		obs = append(obs, observe(t, restart, "restart", table, true))
	}
	return obs
}

// observe reduces a published message to its phaseObs.
func observe(t *testing.T, m *service.Message, phase, table string, withValues bool) phaseObs {
	t.Helper()
	raw, ok := m.MetaGetMut("schema")
	require.Truef(t, ok, "phase %s: the message carries no schema metadata", phase)
	text, fp, err := renderSchema(raw, table)
	require.NoErrorf(t, err, "phase %s", phase)
	o := phaseObs{name: phase, schema: text, fingerprint: fp}
	if withValues {
		payload, err := m.AsBytes()
		require.NoError(t, err)
		o.values, err = renderValues(payload)
		require.NoErrorf(t, err, "phase %s", phase)
	}
	return o
}

// waitForMarker waits until the connector has published the row n of the
// marker table, and returns the messages up to it.
func waitForMarker(t *testing.T, batch *oracledbtest.MsgBatch, table, marker string, n int) []*service.Message {
	t.Helper()
	var out []*service.Message
	require.Eventuallyf(t, func() bool {
		out = nil
		for _, m := range batch.Clone() {
			tbl, _ := m.MetaGet("table_name")
			if strings.EqualFold(tbl, marker) {
				payload, err := m.AsBytes()
				if err != nil {
					return false
				}
				dec := json.NewDecoder(bytes.NewReader(payload))
				dec.UseNumber()
				var row map[string]any
				if dec.Decode(&row) == nil && fmt.Sprint(row["ID"]) == fmt.Sprint(n) {
					return true
				}
				continue
			}
			out = append(out, m)
		}
		return false
	}, 2*time.Minute, 200*time.Millisecond, "marker row %d of table %s was not published", n, table)
	return out
}
