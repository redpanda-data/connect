// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package oracledb_test

import (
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

// TestIntegrationOracleDBCDCLOBLocatorSupplementalLogging checks that the DATE
// and TIMESTAMP values in the WHERE clause of a SELECT_LOB_LOCATOR do not keep
// a LOB from reaching its row, with ALL COLUMNS and with primary-key-only
// supplemental logging. The two modes log different WHERE columns for UPDATE
// and for the locator of the same row.
func TestIntegrationOracleDBCDCLOBLocatorSupplementalLogging(t *testing.T) {
	integration.CheckSkip(t)
	t.Parallel()

	for _, mode := range []struct{ name, table, logging string }{
		{"all columns", "LOBLOGALL", "(ALL) COLUMNS"},
		{"primary key only", "LOBLOGPK", "(PRIMARY KEY) COLUMNS"},
	} {
		t.Run(mode.name, func(t *testing.T) {
			t.Parallel()
			testLOBLocatorSupplementalLogging(t, mode.table, mode.logging)
		})
	}
}

// lobLogRow is the expected final state of a row.
type lobLogRow struct {
	id   int
	ts   string
	date string
	qty  int
	name string
	clob string
}

func lobLogChunk(c string, n int) string {
	var b strings.Builder
	for i := range n / 5 {
		fmt.Fprintf(&b, "%s%04d", c, i%10000)
	}
	return b.String()
}

func testLOBLocatorSupplementalLogging(t *testing.T, tableName, logging string) {
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	ctx := t.Context()
	table := db.Schema + "." + tableName
	db.MustExecContext(ctx, `CREATE TABLE `+table+` (
		id      NUMBER PRIMARY KEY,
		ev_time TIMESTAMP,
		d       DATE,
		qty     NUMBER,
		name    VARCHAR2(200),
		body    CLOB
	)`)
	db.MustExecContext(ctx, "ALTER TABLE "+table+" ADD SUPPLEMENTAL LOG DATA "+logging)

	var logs oracledbtest.SyncBuffer
	logger := slog.New(slog.NewTextHandler(io.MultiWriter(os.Stdout, &logs), &slog.HandlerOptions{Level: slog.LevelDebug}))
	var batch oracledbtest.MsgBatch
	stream := oracledbtest.StartPipelineWithLogger(t, `
oracledb_cdc:
  connection_string: `+connStr+`
  checkpoint_cache_table_name: `+db.CheckpointTable()+`
  snapshot_mode: none
  logminer:
    lob_enabled: true
    window_strategy: redo_volume
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 200ms
  include: ["`+table+`"]
  batching:
    count: 10
    period: 200ms`, logger, batch.Consumer())
	t.Cleanup(func() { _ = stream.StopWithin(10 * time.Second) })
	oracledbtest.WaitForStreaming(t, &logs)

	const (
		ts0, date0 = "2026-12-14 17:03:29.734480", "2026-12-14 17:03:29"
		ts1        = "2026-12-15 08:09:10.111222"
	)
	insertLarge := func(r lobLogRow) {
		db.MustExec(fmt.Sprintf(`DECLARE v VARCHAR2(32767) := %s; BEGIN
			INSERT INTO %s (id, ev_time, d, qty, name, body)
			VALUES (%d, TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS.FF6'), TO_DATE(%s, 'YYYY-MM-DD HH24:MI:SS'), %d, %s, v);
			COMMIT; END;`,
			plsqlLiteral(r.clob), table, r.id, plsqlLiteral(r.ts), plsqlLiteral(r.date), r.qty, plsqlLiteral(r.name)))
	}

	t.Log("Given: rows 1 to 3 inserted with a large CLOB, and row 1 is the large-LOB INSERT scenario")
	want := map[int]*lobLogRow{
		1: {1, ts0, date0, 10, "insert", lobLogChunk("a", 20000)},
		2: {2, ts0, date0, 20, "before", lobLogChunk("b", 20000)},
		3: {3, ts0, date0, 30, "locator", lobLogChunk("c", 20000)},
	}
	for _, id := range []int{1, 2, 3} {
		insertLarge(*want[id])
	}

	t.Log("When: row 2 gets a non-LOB column update and a large LOB write in one statement")
	want[2].qty, want[2].name, want[2].clob = 21, "after", lobLogChunk("B", 20000)
	db.MustExec(fmt.Sprintf(`DECLARE v VARCHAR2(32767) := %s; BEGIN
		UPDATE %s SET qty = 21, name = 'after', body = v WHERE id = 2; COMMIT; END;`, plsqlLiteral(want[2].clob), table))

	t.Log("When: only the CLOB of row 3 changes, through a locator")
	want[3].clob = lobLogChunk("C", 20000)
	db.MustExec(fmt.Sprintf(`DECLARE l CLOB; v VARCHAR2(32767) := %s; BEGIN
		SELECT body INTO l FROM %s WHERE id = 3 FOR UPDATE;
		DBMS_LOB.WRITE(l, LENGTH(v), 1, v); DBMS_LOB.TRIM(l, LENGTH(v)); COMMIT; END;`, plsqlLiteral(want[3].clob), table))

	t.Log("When: row 4 is inserted, its TIMESTAMP updated and its CLOB written through a locator in one transaction")
	want[4] = &lobLogRow{4, ts1, date0, 40, "one txn", lobLogChunk("D", 20000)}
	db.MustExec(fmt.Sprintf(`DECLARE l CLOB; v VARCHAR2(32767) := %s; BEGIN
		INSERT INTO %s (id, ev_time, d, qty, name, body) VALUES (4, TO_TIMESTAMP('2026-12-14 01:02:03.000004', 'YYYY-MM-DD HH24:MI:SS.FF6'), TO_DATE(%s, 'YYYY-MM-DD HH24:MI:SS'), 40, 'one txn', EMPTY_CLOB());
		UPDATE %s SET ev_time = TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS.FF6') WHERE id = 4;
		SELECT body INTO l FROM %s WHERE id = 4 FOR UPDATE;
		DBMS_LOB.WRITE(l, LENGTH(v), 1, v); COMMIT; END;`,
		plsqlLiteral(want[4].clob), table, plsqlLiteral(date0), table, plsqlLiteral(ts1), table))

	t.Log("When: the TIMESTAMP and DATE of row 5 change together with a large LOB write in one statement")
	insertLarge(lobLogRow{5, ts0, date0, 50, "stmt", lobLogChunk("e", 20000)})
	want[5] = &lobLogRow{5, ts1, "2026-12-16 00:00:01", 50, "stmt", lobLogChunk("E", 20000)}
	db.MustExec(fmt.Sprintf(`DECLARE v VARCHAR2(32767) := %s; BEGIN
		UPDATE %s SET ev_time = TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS.FF6'), d = TO_DATE('2026-12-16 00:00:01', 'YYYY-MM-DD HH24:MI:SS'), body = v WHERE id = 5; COMMIT; END;`,
		plsqlLiteral(want[5].clob), table, plsqlLiteral(ts1)))

	t.Log("When: the TIMESTAMP of row 6 changes, then its CLOB through a locator, in one transaction")
	insertLarge(lobLogRow{6, ts0, date0, 60, "two stmts", lobLogChunk("f", 20000)})
	want[6] = &lobLogRow{6, ts1, date0, 60, "two stmts", lobLogChunk("F", 20000)}
	db.MustExec(fmt.Sprintf(`DECLARE l CLOB; v VARCHAR2(32767) := %s; BEGIN
		UPDATE %s SET ev_time = TO_TIMESTAMP(%s, 'YYYY-MM-DD HH24:MI:SS.FF6') WHERE id = 6;
		SELECT body INTO l FROM %s WHERE id = 6 FOR UPDATE;
		DBMS_LOB.WRITE(l, LENGTH(v), 1, v); DBMS_LOB.TRIM(l, LENGTH(v)); COMMIT; END;`,
		plsqlLiteral(want[6].clob), table, plsqlLiteral(ts1), table))

	t.Log("Then: every row is published as expected and its events add up to its final state")
	wantOps := map[int][]string{
		1: {"insert"},
		2: {"insert", "update"},
		3: {"insert", "update"},
		4: {"insert", "update"},
		5: {"insert", "update"},
		6: {"insert", "update"},
	}
	opsOf := func(id int) []string {
		var ops []string
		for _, ev := range lobLocatorEvents(&batch) {
			if fmt.Sprint(ev.row["ID"]) == fmt.Sprint(id) {
				ops = append(ops, ev.op)
			}
		}
		return ops
	}
	require.Eventually(t, func() bool {
		for id, ops := range wantOps {
			if len(opsOf(id)) < len(ops) {
				return false
			}
		}
		return true
	}, 2*time.Minute, 500*time.Millisecond, "timed out waiting for the events")
	time.Sleep(2 * time.Second) // let any extra event arrive

	events := lobLocatorEvents(&batch)
	parseTS := func(s string) time.Time {
		v, err := time.Parse("2006-01-02 15:04:05.999999", s)
		require.NoError(t, err)
		return v
	}
	sameTime := func(want string, got any) bool {
		s, ok := got.(string)
		if !ok {
			return false
		}
		v, err := time.Parse(time.RFC3339Nano, s)
		return err == nil && v.Equal(parseTS(want))
	}
	for id := 1; id <= 6; id++ {
		w := want[id]
		var evs []lobLocatorEvent
		for _, ev := range events {
			if fmt.Sprint(ev.row["ID"]) == fmt.Sprint(id) {
				evs = append(evs, ev)
			}
		}
		assert.Equalf(t, wantOps[id], opsOf(id), "id %d: operations", id)

		// The events of a row add up to its final state. Under primary-key-only
		// logging an UPDATE holds only the columns that the redo names, the
		// others are null.
		final := map[string]any{}
		for _, ev := range evs {
			for k, v := range ev.row {
				if v != nil {
					final[k] = v
				}
			}
		}
		assert.Equalf(t, w.clob, final["BODY"], "id %d: CLOB", id)
		assert.Truef(t, sameTime(w.ts, final["EV_TIME"]), "id %d: EV_TIME %v, want %s", id, final["EV_TIME"], w.ts)
		assert.Truef(t, sameTime(w.date, final["D"]), "id %d: D %v, want %s", id, final["D"], w.date)
		assert.Equalf(t, w.name, final["NAME"], "id %d: NAME", id)
		assert.Equalf(t, fmt.Sprint(w.qty), fmt.Sprint(final["QTY"]), "id %d: QTY", id)

		// A LOB is delivered once, and an UPDATE that holds one is for the
		// row's own change.
		withClob := 0
		for _, ev := range evs {
			if ev.row["BODY"] != nil {
				withClob++
			}
		}
		assert.LessOrEqualf(t, withClob, 2, "id %d: events with a CLOB", id)
	}

	t.Log("Then: the DATE and TIMESTAMP of the row are on the UPDATE of a LOB-only change and of a statement that sets them")
	updateOf := func(id int) map[string]any {
		for _, ev := range lobLocatorFind(events, "update", id) {
			return ev.row
		}
		return nil
	}
	if logging == "(ALL) COLUMNS" {
		for _, id := range []int{2, 3, 5, 6} {
			row := updateOf(id)
			require.NotNilf(t, row, "id %d: UPDATE", id)
			assert.Equalf(t, want[id].clob, row["BODY"], "id %d: CLOB of the UPDATE", id)
			assert.Truef(t, sameTime(want[id].ts, row["EV_TIME"]), "id %d: EV_TIME of the UPDATE is %v, want %s", id, row["EV_TIME"], want[id].ts)
			assert.Truef(t, sameTime(want[id].date, row["D"]), "id %d: D of the UPDATE is %v, want %s", id, row["D"], want[id].date)
			assert.Equalf(t, want[id].name, row["NAME"], "id %d: NAME of the UPDATE", id)
		}
	} else {
		// Row 3 has only its key in the locator, rows 5 and 6 add the columns
		// that their UPDATE sets.
		for _, id := range []int{2, 3, 5, 6} {
			row := updateOf(id)
			require.NotNilf(t, row, "id %d: UPDATE", id)
			assert.Equalf(t, want[id].clob, row["BODY"], "id %d: CLOB of the UPDATE", id)
		}
		for _, id := range []int{5, 6} {
			assert.Truef(t, sameTime(want[id].ts, updateOf(id)["EV_TIME"]), "id %d: EV_TIME of the UPDATE", id)
		}
		assert.Truef(t, sameTime(want[5].date, updateOf(5)["D"]), "id 5: D of the UPDATE")
	}
	assert.NotContains(t, logs.String(), "Partially parsed WHERE clause of LOB locator")
	assert.NotContains(t, logs.String(), "Failed to parse SELECT_LOB_LOCATOR")
}
