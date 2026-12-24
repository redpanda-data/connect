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
	"log/slog"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/lobscenario"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// lobScenarioDir is where the scenario files are, relative to this package.
const lobScenarioDir = "testdata/lob_scenarios"

// replayLOBScenario feeds events, the redo of one committed transaction, to a
// miner and returns what it publishes. For allcols the miner is told that the
// table has ALL COLUMNS supplemental logging, as the connector finds out at
// start from the catalog. For keyonly it is not told anything, which makes the
// resolver treat the table as key-only. With lobEnabled false the miner runs as
// with lob_enabled: false, and events must be what its query returns then (see
// lobscenario.WithoutLOBOps).
func replayLOBScenario(t *testing.T, sc *lobscenario.Scenario, events []*sqlredo.RedoEvent, combo lobscenario.Combo, lobEnabled bool) []*replication.MessageEvent {
	t.Helper()
	require.NotEmpty(t, events)
	ctx := t.Context()

	lm, pub, _ := newLOBReplayMiner(t)
	lm.cfg.LOBEnabled = lobEnabled
	var logs bytes.Buffer
	lm.log = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
	lm.lobColTypes = map[string]string{lobscenario.RecordedSchema + "." + lobscenario.Table + "." + sc.LOBColumn: sc.LOBType}
	// The connector detects the logging of the tables only with lob_enabled.
	if lobEnabled && combo.Logging == lobscenario.LoggingAllCols {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		t.Cleanup(func() { _ = db.Close() })
		mock.ExpectQuery(`SELECT ALL_COLUMN FROM DBA_SUPPLEMENTAL_LOGGING`).
			WillReturnRows(sqlmock.NewRows([]string{"c"}).AddRow("YES"))
		lm.SetColumnLogging(replication.DetectColumnLogging(ctx, db,
			[]replication.UserTable{{Schema: lobscenario.RecordedSchema, Name: lobscenario.Table}}, lm.log))
		require.NoError(t, mock.ExpectationsWereMet())
		require.True(t, lm.columnLogging.AllColumns(lobscenario.RecordedSchema, lobscenario.Table))
	}

	for _, ev := range events {
		require.NoError(t, lm.processRedoEvent(ctx, ev))
	}
	// The WHERE clauses of the locators must parse completely, including DATE,
	// TIMESTAMP and quoted VARCHAR2 values.
	assert.NotContains(t, logs.String(), "Partially parsed WHERE clause of LOB locator")
	assert.NotContains(t, logs.String(), "Failed to parse SELECT_LOB_LOCATOR")
	return pub.messages
}
