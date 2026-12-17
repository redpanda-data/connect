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
	"io"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	oracledbtest "github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// lobLocatorRow is a row of the locator test table.
type lobLocatorRow struct {
	id   int
	ts   string // TIMESTAMP literal
	date string // DATE literal
	name string // unescaped VARCHAR2 value
	clob string
}

// plsqlLiteral quotes s as a PL/SQL string literal.
func plsqlLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// lobLocatorEvent is one decoded change event.
type lobLocatorEvent struct {
	op  string
	row map[string]any
}

func lobLocatorEvents(batch *oracledbtest.MsgBatch) []lobLocatorEvent {
	var out []lobLocatorEvent
	for _, msg := range batch.Clone() {
		b, err := msg.AsBytes()
		if err != nil {
			continue
		}
		var row map[string]any
		if err := json.Unmarshal(b, &row); err != nil {
			continue
		}
		op, _ := msg.MetaGet("operation")
		out = append(out, lobLocatorEvent{op: op, row: row})
	}
	return out
}

// lobLocatorFind returns the events with operation op for the given ID.
func lobLocatorFind(events []lobLocatorEvent, op string, id int) []lobLocatorEvent {
	var out []lobLocatorEvent
	for _, ev := range events {
		if ev.op == op && fmt.Sprint(ev.row["ID"]) == fmt.Sprint(id) {
			out = append(out, ev)
		}
	}
	return out
}

// TestIntegrationOracleDBCDCLOBLocatorWhereValues covers the WHERE clause of
// SELECT_LOB_LOCATOR redo rows, which holds TIMESTAMP and DATE values next to
// the key. Large-LOB INSERTs must still merge their LOB data, and an UPDATE
// that Oracle only logs as LOB operations must keep those values.
func TestIntegrationOracleDBCDCLOBLocatorWhereValues(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	table := db.Schema + ".lobloc"
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), table,
		`CREATE TABLE `+table+` (
			id   NUMBER PRIMARY KEY,
			ev_time TIMESTAMP,
			d    DATE,
			name VARCHAR2(200),
			body CLOB
		)`))

	chunk := func(c string) string {
		var b strings.Builder
		for i := range 4000 {
			fmt.Fprintf(&b, "%s%04d", c, i%10000)
		}
		return b.String() // 20,000 characters
	}
	rows := []lobLocatorRow{
		{201, "2026-12-14 17:03:29.734480", "2026-12-14 17:03:29", "plain", chunk("a")},
		{202, "2026-12-14 17:03:29.734481", "2026-12-14 17:03:30", "has rowid in it", chunk("b")},
		{203, "2026-12-15 01:02:03.000001", "2026-12-15 01:02:03", `rowid = 'x'; for update where "ID" = 1`, chunk("c")},
	}

	var logs oracledbtest.SyncBuffer
	logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logs), &slog.HandlerOptions{Level: slog.LevelDebug}))
	var batch oracledbtest.MsgBatch
	stream := oracledbtest.StartPipelineWithLogger(t, `
oracledb_cdc:
  connection_string: `+connStr+`
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  stream_snapshot: false
  logminer:
    lob_enabled: true
    scn_window_size: 20000
    min_scn_window_size: 0
    backoff_interval: 1s
  include: ["`+db.Schema+`.LOBLOC"]`, logger, batch.Consumer())
	t.Cleanup(func() { _ = stream.StopWithin(10 * time.Second) })
	oracledbtest.WaitForStreaming(t, &logs)

	t.Log("Given: rows with a 20,000 character CLOB bound through a PL/SQL variable")
	for _, r := range rows {
		db.MustExec(fmt.Sprintf(`DECLARE v VARCHAR2(32767) := %s; BEGIN
			INSERT INTO %s (id, ev_time, d, name, body)
			VALUES (%d, TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS.FF6'), TO_DATE(%s, 'YYYY-MM-DD HH24:MI:SS'), %s, v);
			COMMIT; END;`,
			plsqlLiteral(r.clob), table, r.id, plsqlLiteral(r.ts), plsqlLiteral(r.date), plsqlLiteral(r.name)))
	}

	t.Log("Then: each INSERT carries its full CLOB and its TIMESTAMP and DATE values")
	require.Eventually(t, func() bool {
		events := lobLocatorEvents(&batch)
		for _, r := range rows {
			if len(lobLocatorFind(events, "insert", r.id)) == 0 {
				return false
			}
		}
		return true
	}, 2*time.Minute, 500*time.Millisecond, "timed out waiting for the INSERT events")

	events := lobLocatorEvents(&batch)
	inserted := map[int]map[string]any{}
	for _, r := range rows {
		found := lobLocatorFind(events, "insert", r.id)
		require.Lenf(t, found, 1, "want exactly one insert for id %d", r.id)
		row := found[0].row
		inserted[r.id] = row
		assert.Equalf(t, r.clob, row["BODY"], "id %d: CLOB of the INSERT", r.id)
		assert.Equalf(t, r.name, row["NAME"], "id %d: NAME of the INSERT", r.id)
		assert.NotNilf(t, row["EV_TIME"], "id %d: EV_TIME of the INSERT", r.id)
		assert.NotNilf(t, row["D"], "id %d: D of the INSERT", r.id)
	}
	assert.Contains(t, inserted[201]["EV_TIME"], "2026-12-14T17:03:29.73448")
	assert.Contains(t, inserted[201]["D"], "2026-12-14T17:03:29")
	assert.NotEqual(t, inserted[201]["EV_TIME"], inserted[202]["EV_TIME"], "rows 201 and 202 differ only in the timestamp")
	for _, id := range []int{201, 202, 203} {
		assert.Emptyf(t, lobLocatorFind(events, "update", id), "id %d: no UPDATE yet", id)
	}

	t.Log("When: only the CLOB of existing rows changes, through a locator, in a separate transaction")
	newClob := map[int]string{
		201: chunk("x"),
		202: chunk("y")[:15000],
		203: chunk("z"),
	}
	for _, r := range rows {
		db.MustExec(fmt.Sprintf(`DECLARE l CLOB; v VARCHAR2(32767) := %s; BEGIN
			SELECT body INTO l FROM %s WHERE id = :1 FOR UPDATE;
			DBMS_LOB.WRITE(l, LENGTH(v), 1, v);
			DBMS_LOB.TRIM(l, LENGTH(v));
			COMMIT; END;`, plsqlLiteral(newClob[r.id]), table), r.id)
	}

	t.Log("Then: the synthesized UPDATE keeps TIMESTAMP, DATE and VARCHAR2 and carries the new CLOB")
	require.Eventually(t, func() bool {
		events := lobLocatorEvents(&batch)
		for _, r := range rows {
			if len(lobLocatorFind(events, "update", r.id)) == 0 {
				return false
			}
		}
		return true
	}, 2*time.Minute, 500*time.Millisecond, "timed out waiting for the UPDATE events")

	events = lobLocatorEvents(&batch)
	for _, r := range rows {
		found := lobLocatorFind(events, "update", r.id)
		require.Lenf(t, found, 1, "want exactly one update for id %d", r.id)
		row := found[0].row
		assert.Equalf(t, newClob[r.id], row["BODY"], "id %d: CLOB of the UPDATE", r.id)
		assert.NotNilf(t, row["EV_TIME"], "id %d: EV_TIME of the UPDATE is null", r.id)
		assert.NotNilf(t, row["D"], "id %d: D of the UPDATE is null", r.id)
		assert.Equalf(t, inserted[r.id]["EV_TIME"], row["EV_TIME"], "id %d: EV_TIME of the UPDATE", r.id)
		assert.Equalf(t, inserted[r.id]["D"], row["D"], "id %d: D of the UPDATE", r.id)
		assert.Equalf(t, r.name, row["NAME"], "id %d: NAME of the UPDATE", r.id)
	}
	assert.Contains(t, logs.String(), "synthesized UPDATE")
	assert.NotContains(t, logs.String(), "Partially parsed WHERE clause of LOB locator")
	assert.NotContains(t, logs.String(), "Failed to parse SELECT_LOB_LOCATOR")
}
