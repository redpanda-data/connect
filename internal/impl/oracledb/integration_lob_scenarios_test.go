// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/lobscenario"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	// lobScenarioPipelineDir is the directory of the scenario files, which the
	// miner tests in package logminer own.
	lobScenarioPipelineDir = "logminer/testdata/lob_scenarios"
	// lobPipelineStoragesEnv selects the storage variants that the pipeline test
	// runs: a comma separated list of names, or "all", which is the default.
	lobPipelineStoragesEnv = "LOB_SCENARIOS_PIPELINE_STORAGES"
	// lobPipelineParallel is how many connectors run at the same time.
	lobPipelineParallel = 6
)

// TestIntegrationLOBScenariosPipeline runs the scenario files of
// logminer/testdata/lob_scenarios through a real oracledb_cdc input, as an
// application would see them. It is the live counterpart of
// logminer.TestIntegrationLOBScenarios, which drives the miner on the redo
// of the same SQL. For each file and each combination it records (all storage
// variants, unless LOB_SCENARIOS_PIPELINE_STORAGES says otherwise) it creates the
// table, starts a connector that includes it and a marker table, runs steps.sql
// as one transaction, inserts a row into the marker table, and collects what the
// connector publishes until it publishes the marker row. Then it checks that:
//
//   - the messages are the ones the miner replay publishes (messages.<combo>.jsonl,
//     or nolob.<combo>.jsonl with lob_enabled false). What is comparable is the
//     operation and the data of the messages of the table, in order. The
//     connector reads the redo in mining windows and the replay in one pass, and
//     it adds a NULL for each column the redo does not carry, so the NULL columns
//     are left out of the comparison;
//   - the messages deliver the values of want.json, as the miner does: for a
//     combination with a known-bug line, that they do not, so the bugs of the
//     miner are pinned for the connector too;
//   - for a combination that the file also records with lob_enabled false, that
//     the messages carry no LOB value (lob-disabled-known-bug lines say which
//     do).
func TestIntegrationLOBScenariosPipeline(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	storages := os.Getenv(lobPipelineStoragesEnv)
	if storages == "" {
		storages = "all"
	}
	only := strings.Split(os.Getenv("LOB_SCENARIOS_ONLY"), ",")
	limit := make(chan struct{}, lobPipelineParallel)

	for _, sc := range lobscenario.Load(t, lobScenarioPipelineDir) {
		if os.Getenv("LOB_SCENARIOS_ONLY") != "" && !slices.ContainsFunc(only, func(s string) bool { return strings.Contains(sc.Name, s) }) {
			continue
		}
		for _, combo := range sc.Combos {
			if storages != "all" && !slices.Contains(strings.Split(storages, ","), combo.Storage) {
				continue
			}
			modes := []bool{true}
			if slices.Contains(sc.NoLOB, combo) {
				modes = append(modes, false)
			}
			for _, lobEnabled := range modes {
				name := sc.Name + "." + combo.String()
				if !lobEnabled {
					name += ".lob_enabled_false"
				}
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					limit <- struct{}{}
					defer func() { <-limit }()
					runLOBScenarioPipeline(t, sc, combo, lobEnabled)
				})
			}
		}
	}
}

func runLOBScenarioPipeline(t *testing.T, sc *lobscenario.Scenario, combo lobscenario.Combo, lobEnabled bool) {
	t.Helper()
	ctx := t.Context()
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	table := db.Schema + "." + lobscenario.Table
	marker := table + "_MARK"

	for i, stmt := range lobscenario.SQL(t, sc.Setup, db.Schema, combo) {
		_, err := db.ExecContext(ctx, stmt.SQL, stmt.Args...)
		require.NoError(t, err, "setup.sql statement %d: %s", i+1, stmt.SQL)
	}
	db.MustExecContext(ctx, "CREATE TABLE "+marker+" (id NUMBER PRIMARY KEY)")
	db.MustEnableSupplementalLogging(ctx, marker)

	cfg := fmt.Sprintf(`
oracledb_cdc:
  connection_string: %s
  checkpoint_cache_table_name: %s.CKPT
  snapshot_mode: none
  logminer:
    lob_enabled: %t
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["%s", "%s"]`, connStr, db.Schema, lobEnabled, table, marker)

	var batch oracledbtest.MsgBatch
	stream := oracledbtest.StartPipelineAndWaitForStreaming(t, cfg, batch.Consumer())
	t.Cleanup(func() {
		if err := stream.StopWithin(10 * time.Second); err != nil {
			t.Log(err)
		}
	})

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	for i, stmt := range lobscenario.SQL(t, sc.Steps, db.Schema, combo) {
		_, err := tx.ExecContext(ctx, stmt.SQL, stmt.Args...)
		require.NoError(t, err, "steps.sql statement %d: %s", i+1, stmt.SQL)
	}
	require.NoError(t, tx.Commit())
	// The marker commits after the scenario's transaction, so the connector
	// publishes it after the scenario's events.
	db.MustExecContext(ctx, "INSERT INTO "+marker+" VALUES (1)")

	var msgs []*replication.MessageEvent
	require.Eventually(t, func() bool {
		var seen bool
		msgs, seen = nil, false
		for _, m := range batch.Clone() {
			tbl, _ := m.MetaGet("table_name")
			if strings.HasSuffix(strings.ToUpper(tbl), "_MARK") {
				return true
			}
			ev, err := lobPipelineEvent(sc, m)
			if err != nil {
				t.Errorf("message %d: %v", len(msgs)+1, err)
				return true
			}
			msgs = append(msgs, ev)
		}
		return seen
	}, 2*time.Minute, 200*time.Millisecond, "the marker row was not published")

	// What the miner replay publishes for the redo of this scenario is the
	// reference for the messages, and for whether the scenario is a known bug.
	var (
		golden, recorded = sc.Messages[combo]
		bugs             = sc.KnownBug
		problems         []string
	)
	if !lobEnabled {
		golden, recorded = sc.NoLOBMessages[combo]
		bugs = sc.NoLOBKnownBug
	}
	require.True(t, recorded, "the miner replay is not recorded for %s (lob_enabled %t), record the scenario in logminer", combo, lobEnabled)
	// The connector fills a column that the redo does not carry with NULL.
	shaped := lobscenario.ShapeLike(t, msgs, golden)
	if lobEnabled {
		problems = lobscenario.CheckWant(t, sc, combo, shaped)
	} else {
		problems = lobscenario.CheckNoLOB(sc, shaped)
	}

	// The messages are the ones of the miner replay, apart from the NULL columns.
	assert.Equal(t, strings.Split(lobscenario.DropNulls(t, golden), "\n"), strings.Split(lobscenario.DropNulls(t, lobscenario.MessagesGolden(msgs)), "\n"),
		"the connector published other messages than the miner replay of %s (%s, lob_enabled %t) records, %v", sc.Name, combo, lobEnabled, lobscenario.OpsOf(msgs))

	if desc, bug := bugs[combo]; bug {
		assert.NotEmpty(t, problems, "the connector now delivers what the scenario says (lob_enabled %t): the known bug (%s) appears fixed. Remove the known-bug line for %s from %s", lobEnabled, desc, combo, sc.Path)
		return
	}
	assert.Empty(t, problems, "the connector does not deliver what the scenario says (lob_enabled %t)", lobEnabled)
}

// lobPipelineEvent turns a message of the connector into the event the miner
// replay publishes for it: the operation and the data of the row. A BLOB
// column is base64 text in the message.
func lobPipelineEvent(sc *lobscenario.Scenario, m interface {
	MetaGet(string) (string, bool)
	AsBytes() ([]byte, error)
},
) (*replication.MessageEvent, error) {
	op, _ := m.MetaGet("operation")
	payload, err := m.AsBytes()
	if err != nil {
		return nil, err
	}
	var data map[string]any
	if err := json.Unmarshal(payload, &data); err != nil {
		return nil, fmt.Errorf("payload is not a JSON object: %w", err)
	}
	if sc.LOBType == "BLOB" {
		if s, ok := data[sc.LOBColumn].(string); ok {
			raw, err := base64.StdEncoding.DecodeString(s)
			if err != nil {
				return nil, fmt.Errorf("column %s is not base64: %w", sc.LOBColumn, err)
			}
			data[sc.LOBColumn] = raw
		}
	}
	// The connector writes a DATE or TIMESTAMP as RFC 3339 text, and want.json
	// compares times as the miner's time values.
	for k, v := range data {
		if s, ok := v.(string); ok {
			if ts, err := time.Parse(time.RFC3339Nano, s); err == nil && ts.Format(time.RFC3339Nano) == s {
				data[k] = ts
			}
		}
	}
	var opType replication.OpType
	switch op {
	case "insert":
		opType = replication.MessageOperationInsert
	case "update":
		opType = replication.MessageOperationUpdate
	case "delete":
		opType = replication.MessageOperationDelete
	default:
		return nil, fmt.Errorf("unexpected operation %q", op)
	}
	return &replication.MessageEvent{Operation: opType, Data: data}, nil
}
