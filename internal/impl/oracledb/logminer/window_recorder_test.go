// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// TestRecordWindows writes the recordings of TestWindowEndsDoNotChangeDelivery,
// one for each subtest. It needs Docker, takes some minutes, and runs only on
// request:
//
//	ORACLEDB_RECORD_WINDOWS=1 go test -run '^TestRecordWindows$' ./internal/impl/oracledb/logminer/
//
// The redo of a LOB is not deterministic, so two recordings can differ.
func TestRecordWindows(t *testing.T) {
	if os.Getenv("ORACLEDB_RECORD_WINDOWS") == "" {
		t.Skip("set ORACLEDB_RECORD_WINDOWS=1 to record the sessions of a real Oracle")
	}
	// Not parallel: the changes of another test would add SCNs to the recordings.
	t.Cleanup(func() { assert.NoError(t, oracledbtest.TerminateShared()) })

	const appendDoc = "DECLARE l CLOB; BEGIN SELECT DOC INTO l FROM $.DOCS WHERE ID = 1 FOR UPDATE; DBMS_LOB.WRITEAPPEND(l, 1500, RPAD('%[1]s', 1500, '%[1]s')); END;"

	t.Run("wide_row", func(t *testing.T) {
		r := newWindowRecorder(t)
		// The tablespace of WIDE is full, except for one block.
		var systemFile string
		require.NoError(t, r.QueryRow("SELECT MIN(FILE_NAME) FROM DBA_DATA_FILES WHERE TABLESPACE_NAME = 'SYSTEM'").Scan(&systemFile))
		smallFile := path.Join(path.Dir(systemFile), "small.dbf")
		r.exec("CREATE TABLESPACE SMALL DATAFILE '" + smallFile + "' SIZE 6M AUTOEXTEND OFF UNIFORM SIZE 40K")
		r.capture("WIDE", "(ID NUMBER, A VARCHAR2(3000), B VARCHAR2(3000), C VARCHAR2(3000)) SEGMENT CREATION IMMEDIATE TABLESPACE SMALL")
		r.exec("CREATE TABLE $.FILLER (V NUMBER) SEGMENT CREATION IMMEDIATE TABLESPACE SMALL")
		const untilFull = "DECLARE full EXCEPTION; PRAGMA EXCEPTION_INIT(full, -1653); i NUMBER := 0; BEGIN LOOP i := i - 1; %s; END LOOP; EXCEPTION WHEN full THEN NULL; END;"
		r.exec(fmt.Sprintf(untilFull, "EXECUTE IMMEDIATE 'ALTER TABLE $.FILLER ALLOCATE EXTENT'"))
		r.exec(fmt.Sprintf(untilFull, "INSERT INTO $.WIDE (ID, A, B) VALUES (i, RPAD('x', 3000, 'x'), RPAD('x', 3000, 'x'))"))
		r.exec("DELETE FROM $.WIDE WHERE ID = -1")

		r.record(true, func() {
			// In a RESUMABLE session, a statement that finds its tablespace full
			// waits for space. That gives a SCN between two pieces of the row.
			tx := r.begin()
			tx.exec("ALTER SESSION ENABLE RESUMABLE TIMEOUT 60 NAME 'wide_row'")
			inserted := make(chan error, 1)
			go func() {
				_, err := tx.Exec("INSERT INTO " + r.Schema + ".WIDE VALUES (1, RPAD('a', 3000, 'a'), RPAD('b', 3000, 'b'), RPAD('c', 3000, 'c'))")
				inserted <- err
			}()
			require.Eventually(t, func() bool {
				var n int
				err := r.QueryRow("SELECT COUNT(*) FROM DBA_RESUMABLE WHERE NAME = 'wide_row' AND STATUS = 'SUSPENDED'").Scan(&n)
				return err == nil && n == 1
			}, 30*time.Second, 50*time.Millisecond, "the INSERT did not wait for space")
			r.moveSCN()
			r.exec("ALTER DATABASE DATAFILE '" + smallFile + "' RESIZE 7M")
			require.NoError(t, <-inserted)
			r.moveSCN()
			require.NoError(t, tx.Commit())
		})
	})
	t.Run("plain", func(t *testing.T) {
		r := newWindowRecorder(t)
		r.capturePlainAndDocs()
		r.record(false, func() {
			tx := r.begin()
			tx.exec("INSERT INTO $.PLAIN (ID, V) VALUES (1, 'one')")
			tx.exec("UPDATE $.PLAIN SET N = 10 WHERE ID = 1")
			tx.exec("INSERT INTO $.PLAIN (ID, V) VALUES (2, 'two')")
			tx.exec("DELETE FROM $.PLAIN WHERE ID = 3")
			require.NoError(t, tx.Commit())
		})
	})
	t.Run("lob", func(t *testing.T) {
		r := newWindowRecorder(t)
		r.capturePlainAndDocs()
		r.record(true, func() {
			tx := r.begin()
			tx.exec("INSERT INTO $.DOCS VALUES (1, 'new', EMPTY_CLOB())")
			tx.exec(fmt.Sprintf(appendDoc, "a"))
			tx.exec(fmt.Sprintf(appendDoc, "b"))
			tx.exec("UPDATE $.DOCS SET NOTE = 'changed' WHERE ID = 1")
			require.NoError(t, tx.Commit())
		})
	})
	t.Run("rollback", func(t *testing.T) {
		r := newWindowRecorder(t)
		r.capturePlainAndDocs()
		r.record(true, func() {
			tx := r.begin()
			tx.exec("INSERT INTO $.PLAIN (ID, V) VALUES (1, 'gone')")
			tx.exec("UPDATE $.PLAIN SET V = 'gone' WHERE ID = 3")
			tx.exec("INSERT INTO $.DOCS VALUES (1, 'gone', EMPTY_CLOB())")
			tx.exec(fmt.Sprintf(appendDoc, "a"))
			require.NoError(t, tx.Rollback())
			r.exec("INSERT INTO $.PLAIN (ID, V) VALUES (2, 'kept')")
		})
	})
	t.Run("overlap", func(t *testing.T) {
		r := newWindowRecorder(t)
		r.capturePlainAndDocs()
		r.record(true, func() {
			long, short := r.begin(), r.begin()
			long.exec("INSERT INTO $.DOCS VALUES (1, 'long', EMPTY_CLOB())")
			short.exec("INSERT INTO $.PLAIN (ID, V) VALUES (1, 'short')")
			long.exec(fmt.Sprintf(appendDoc, "a"))
			require.NoError(t, short.Commit())
			r.moveSCN()
			require.NoError(t, long.Commit())
		})
	})
}

// windowRecorder records one workload, in a schema of its own.
type windowRecorder struct {
	*oracledbtest.TestDB
	// captured are the tables that the miner reads.
	captured []replication.UserTable
}

func newWindowRecorder(t *testing.T) *windowRecorder {
	_, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	r := &windowRecorder{TestDB: db}
	r.exec("CREATE TABLE $.OTHER (V NUMBER)")
	r.exec("INSERT INTO $.OTHER VALUES (0)")
	return r
}

// exec runs a statement in a transaction of its own. "$" stands for the schema.
func (r *windowRecorder) exec(query string) {
	r.T.Helper()
	r.MustExec(strings.ReplaceAll(query, "$", r.Schema))
}

// capture creates a table that the miner reads.
func (r *windowRecorder) capture(table, definition string) {
	r.T.Helper()
	name := r.Schema + "." + table
	require.NoError(r.T, r.CreateTableWithSupplementalLoggingIfNotExists(r.T.Context(), name, "CREATE TABLE "+name+" "+definition))
	r.captured = append(r.captured, replication.UserTable{Schema: r.Schema, Name: table})
}

func (r *windowRecorder) capturePlainAndDocs() {
	r.capture("PLAIN", "(ID NUMBER PRIMARY KEY, V VARCHAR2(20), N NUMBER)")
	r.capture("DOCS", "(ID NUMBER PRIMARY KEY, NOTE VARCHAR2(20), DOC CLOB) SEGMENT CREATION IMMEDIATE LOB (DOC) STORE AS SECUREFILE (DISABLE STORAGE IN ROW)")
	r.exec("INSERT INTO $.PLAIN (ID, V) VALUES (3, 'three')")
}

// moveSCN commits a change, so that the next change has a higher SCN.
func (r *windowRecorder) moveSCN() { r.exec("UPDATE $.OTHER SET V = V + 1") }

type recordedTx struct {
	*sql.Tx
	r *windowRecorder
}

func (r *windowRecorder) begin() *recordedTx {
	tx, err := r.BeginTx(r.T.Context(), nil)
	require.NoError(r.T, err)
	r.T.Cleanup(func() { _ = tx.Rollback() })
	return &recordedTx{Tx: tx, r: r}
}

// exec runs a statement and then moves the SCN.
func (tx *recordedTx) exec(query string) {
	tx.r.T.Helper()
	_, err := tx.Exec(strings.ReplaceAll(query, "$", tx.r.Schema))
	require.NoError(tx.r.T, err, query)
	tx.r.moveSCN()
}

func (r *windowRecorder) currentSCN() (scn uint64) {
	require.NoError(r.T, r.QueryRow("SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn))
	return scn
}

func (r *windowRecorder) tableRows() tableRows {
	out := tableRows{}
	for _, table := range r.captured {
		rows, err := r.Query("SELECT JSON_OBJECT(* RETURNING CLOB) FROM " + table.Schema + "." + table.Name)
		require.NoError(r.T, err)
		defer rows.Close()
		for rows.Next() {
			var text string
			require.NoError(r.T, rows.Scan(&text))
			var data map[string]any
			require.NoError(r.T, json.Unmarshal([]byte(text), &data))
			row := compactValues(data)
			out[table.Name+" "+row["ID"]] = row
		}
		require.NoError(r.T, rows.Err())
	}
	return out
}

// record runs the workload and writes its recording. With wantPartial, it fails
// unless a session returned other rows than the full session has in the same
// range. Without such a session, the recording would not test what the workload
// is for.
func (r *windowRecorder) record(wantPartial bool, workload func()) {
	t := r.T
	r.exec("ALTER SYSTEM SWITCH LOGFILE")
	// A change can carry the SCN that was read before it. So move the SCN on
	// both sides of the workload.
	rec := &windowRecording{Before: r.tableRows(), FirstSCN: r.currentSCN(), Sessions: map[uint64][]int{}}
	r.moveSCN()
	workload()
	r.moveSCN()
	rec.LastSCN, rec.After = r.currentSCN(), r.tableRows()
	r.exec("ALTER SYSTEM SWITCH LOGFILE")
	require.NoError(t, r.QueryRow("SELECT BANNER_FULL FROM V$VERSION").Scan(&rec.Oracle))

	partial := r.recordSessions(rec)
	t.Logf("%d SCNs, %d sessions with other changes than the full session, %d distinct answers", rec.LastSCN-rec.FirstSCN, partial, len(rec.Answers))
	if wantPartial {
		require.NotZero(t, partial, "no session withheld or changed a row; record it again")
	}
	data, err := json.Marshal(rec)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(windowRecordingPath(path.Base(t.Name())), append(data, '\n'), 0o644))
}

// recordSessions adds every LogMiner session that starts and ends in the range
// of rec. It returns how many had other changes than the full session has in
// the same range. It also checks selectRows against Oracle in each session.
func (r *windowRecorder) recordSessions(rec *windowRecording) (partial int) {
	t, ctx := r.T, r.T.Context()
	newMiner := func(lob bool) *LogMiner {
		cfg, res := NewDefaultConfig(), service.MockResources()
		cfg.LOBEnabled = lob
		return NewMiner(r.DB, r.captured, &publisherStub{}, cfg, nil, res.Metrics(), res.Logger())
	}
	lm := newMiner(true)
	require.NoError(t, lm.loadLOBColumnTypes(ctx))
	rec.LOBColumns = lm.lobColTypes
	conn, err := r.Conn(ctx)
	require.NoError(t, err)
	defer func() {
		assert.NoError(t, lm.sessionMgr.EndSession(context.WithoutCancel(ctx), conn))
		assert.NoError(t, lm.Close())
		assert.NoError(t, conn.Close())
	}()
	require.NoError(t, replication.ApplyNLSSettings(ctx, conn))

	session := func(start, end uint64) []recordedRow {
		require.NoError(t, lm.prepareLogsAndStartSession(ctx, conn, start, end, nil))
		// The query includes the rows at STARTSCN, so that the recording can
		// also answer a query that starts there.
		return readRecordedRows(t, conn, lm.logMinerQuery, int64(start)-1, int64(end))
	}
	selected := func(rows []recordedRow, query string, args ...any) []recordedRow {
		out, err := selectRows(rows, query, args)
		require.NoError(t, err)
		return out
	}
	// The replay of one transaction, with the LOB operations and without.
	pred, _, ok := replayOf("1.1.1").queryFilter()
	require.True(t, ok)
	var replayQueries []string
	for _, query := range []string{lm.logMinerQuery, newMiner(false).logMinerQuery} {
		replayQueries = append(replayQueries, strings.Replace(query, logMinerRangeClause, logMinerRangeClause+pred, 1))
	}

	full := session(rec.FirstSCN, rec.LastSCN)
	rowIndex, answerIndex := map[string]int{}, map[string]int{}
	for start := rec.FirstSCN; start <= rec.LastSCN; start++ {
		for end := start; end <= rec.LastSCN; end++ {
			rows := session(start, end)
			if len(rows) > 0 {
				args := []any{int64(start), int64(end), int64(start+end) / 2, rows[0].XID}
				for _, query := range replayQueries {
					require.Equal(t, readRecordedRows(t, conn, query, args...), selected(rows, query, args...), "selectRows, against what Oracle selects from the session")
				}
			}
			if !slices.EqualFunc(selected(full, lm.logMinerQuery, int64(start)-1, int64(end)), rows, func(a, b recordedRow) bool {
				return a.Op == b.Op && orNull(a.SQL) == orNull(b.SQL)
			}) {
				partial++
			}
			answer := []int{}
			for _, row := range rows {
				answer = append(answer, indexIn(t, &rec.Rows, rowIndex, row))
			}
			rec.Sessions[start] = append(rec.Sessions[start], indexIn(t, &rec.Answers, answerIndex, answer))
		}
	}
	return partial
}

// indexIn returns the index of v in list, and adds v if it is not there. seen
// has the indexes of the values in list, by their JSON.
func indexIn[T any](t *testing.T, list *[]T, seen map[string]int, v T) int {
	key, err := json.Marshal(v)
	require.NoError(t, err)
	i, exists := seen[string(key)]
	if !exists {
		i = len(*list)
		seen[string(key)], *list = i, append(*list, v)
	}
	return i
}

func readRecordedRows(t *testing.T, conn *sql.Conn, query string, args ...any) (out []recordedRow) {
	t.Helper()
	rows, err := conn.QueryContext(t.Context(), query, args...)
	require.NoError(t, err)
	defer rows.Close()
	for rows.Next() {
		var (
			row recordedRow
			xid []byte
		)
		require.NoError(t, rows.Scan(&row.SCN, &row.SQL, &row.Op, &row.Table, &row.Owner, &row.Time, &xid, &row.CommitSCN, &row.CSF, &row.Username, &row.RSID, &row.SSN))
		row.XID = strings.ToUpper(hex.EncodeToString(xid))
		out = append(out, row)
	}
	require.NoError(t, rows.Err())
	return out
}
