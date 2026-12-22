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
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/oracledbtest"
)

// otRow is one delivered row: its table, its ID and its DOC column.
type otRow struct {
	table string
	id    int64
	doc   string
}

// otRun is one pipeline over the HELD and TICK tables, with what it delivered
// and its DEBUG log.
type otRun struct {
	stream *service.Stream
	logs   *oracledbtest.SyncBuffer

	mu   sync.Mutex
	rows []otRow
}

func (r *otRun) all() []otRow {
	r.mu.Lock()
	defer r.mu.Unlock()
	return slices.Clone(r.rows)
}

// ids returns the IDs delivered for a table, in order.
func (r *otRun) ids(table string) []int64 {
	out := []int64{}
	for _, row := range r.all() {
		if row.table == table {
			out = append(out, row.id)
		}
	}
	return out
}

func (r *otRun) stop(t *testing.T) {
	t.Helper()
	require.NoError(t, r.stream.StopWithin(20*time.Second))
}

var otCycleRe = regexp.MustCompile(`replay cycle: replay=(true|false) .* from_scn=(\d+) position=(\d+) `)

// windowsPast returns how many windows started at a position after scn, and how
// many of those read redo again from scn or before it. A window that LogMiner
// made the connector try again counts once.
func (r *otRun) windowsPast(scn uint64) (windows, reads int) {
	var last uint64
	for _, m := range otCycleRe.FindAllStringSubmatch(r.logs.String(), -1) {
		from, _ := strconv.ParseUint(m[2], 10, 64)
		pos, _ := strconv.ParseUint(m[3], 10, 64)
		if pos <= scn || pos == last {
			continue
		}
		last = pos
		windows++
		if from <= scn {
			reads++
		}
	}
	return windows, reads
}

// waitWindows waits until n more windows were mined.
func (r *otRun) waitWindows(t *testing.T, scn uint64, n int) {
	t.Helper()
	before, _ := r.windowsPast(scn)
	require.Eventually(t, func() bool {
		now, _ := r.windowsPast(scn)
		return now >= before+n
	}, 90*time.Second, 50*time.Millisecond, "%d more windows", n)
}

type otEnv struct {
	db   *oracledbtest.TestDB
	conn string
}

func newOpenTxnEnv(t *testing.T) *otEnv {
	t.Helper()
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	e := &otEnv{db: db, conn: connStr}
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".HELD",
		"CREATE TABLE "+db.Schema+".HELD (ID NUMBER PRIMARY KEY, DOC CLOB) LOB (DOC) STORE AS SECUREFILE (DISABLE STORAGE IN ROW)"))
	require.NoError(t, db.CreateTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".TICK",
		"CREATE TABLE "+db.Schema+".TICK (ID NUMBER PRIMARY KEY, DOC VARCHAR2(10))"))
	db.MustExec("CREATE TABLE " + db.Schema + ".NOT_CAPTURED (ID NUMBER)")
	// The row of an INSERT SELECT of this function is in redo secs before its
	// LOB data is, so LogMiner withholds the row for that time.
	db.MustExec(`CREATE OR REPLACE FUNCTION ` + db.Schema + `.SLOW_CLOB(p_id NUMBER, p_secs NUMBER) RETURN CLOB IS v CLOB;
BEGIN
  DBMS_SESSION.SLEEP(p_secs);
  DBMS_LOB.CREATETEMPORARY(v, TRUE);
  FOR i IN 1..4 LOOP DBMS_LOB.WRITEAPPEND(v, 1000, RPAD(TO_CHAR(p_id), 1000, 'x')); END LOOP;
  RETURN v;
END;`)
	return e
}

func (e *otEnv) start(t *testing.T, ckpt string) *otRun {
	t.Helper()
	r := &otRun{logs: &oracledbtest.SyncBuffer{}}
	cfg := `
oracledb_cdc:
  connection_string: ` + e.conn + `
  checkpoint_cache_table_name: ` + e.db.Schema + `.` + ckpt + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 100ms
  include: ["` + e.db.Schema + `.HELD", "` + e.db.Schema + `.TICK"]
  batching:
    count: 10
    period: 100ms`
	logger := slog.New(slog.NewTextHandler(r.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	r.stream = oracledbtest.StartPipelineWithLogger(t, cfg, logger, func(_ context.Context, mb service.MessageBatch) error {
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, msg := range mb {
			b, err := msg.AsBytes()
			if err != nil {
				return err
			}
			var row map[string]any
			if err := json.Unmarshal(b, &row); err != nil {
				return err
			}
			table, _ := msg.MetaGet("table_name")
			doc, _ := row["DOC"].(string)
			r.rows = append(r.rows, otRow{table: table, id: lvID(row["ID"]), doc: doc})
		}
		return nil
	})
	oracledbtest.WaitForStreaming(t, r.logs)
	return r
}

// startTicks commits one TICK row after another, so that windows have redo to
// read, until the returned function is called. That function returns how many
// rows were committed: their IDs are 1 to n. TICK must be empty.
func (e *otEnv) startTicks(t *testing.T) (stop func() int64) {
	t.Helper()
	done := make(chan struct{})
	var (
		wg sync.WaitGroup
		n  int64
	)
	wg.Go(func() {
		tick := time.NewTicker(20 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-done:
				return
			case <-tick.C:
				if _, err := e.db.ExecContext(context.Background(), "INSERT INTO "+e.db.Schema+".TICK VALUES (:1, 'tick')", n+1); err != nil {
					t.Errorf("writing a tick: %v", err)
					return
				}
				n++
			}
		}
	})
	return sync.OnceValue(func() int64 {
		close(done)
		wg.Wait()
		return n
	})
}

func (e *otEnv) scn(t *testing.T) (scn uint64) {
	t.Helper()
	require.NoError(t, e.db.QueryRowContext(t.Context(), "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn))
	return scn
}

func (e *otEnv) begin(t *testing.T) *sql.Tx {
	t.Helper()
	conn, err := e.db.Conn(t.Context())
	require.NoError(t, err)
	tx, err := conn.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = tx.Rollback()
		_ = conn.Close()
	})
	return tx
}

func otExec(t *testing.T, tx *sql.Tx, q string, args ...any) {
	t.Helper()
	_, err := tx.ExecContext(context.Background(), q, args...)
	require.NoError(t, err, q)
}

func otSeq(n int64) []int64 {
	out := make([]int64, n)
	for i := range out {
		out[i] = int64(i) + 1
	}
	return out
}

// TestIntegrationOracleDBCDCOldOpenTransaction holds a transaction open for many
// windows while another session commits rows. The transaction must be read from
// its START only while it is recent and once more at its COMMIT, not in every
// window. Its rows must arrive once, in order and at the position of its
// COMMIT, and the rows of the other session once and in order too. That holds
// for a row that LogMiner withholds over several windows until its LOB data is
// in redo, for a LOB written piece by piece, and for a transaction with no row
// on a captured table.
//
// It is not parallel. All tests share the redo of one database, so an open
// transaction of another test would change which windows read redo again.
func TestIntegrationOracleDBCDCOldOpenTransaction(t *testing.T) {
	integration.CheckSkip(t)

	const (
		heldWindows = 6
		// The two windows after the START, plus the one at COMMIT. A tick that was
		// not committed when a window ended can add one.
		maxReads = 4
	)
	e := newOpenTxnEnv(t)
	held := e.db.Schema + ".HELD"
	insert := func(t *testing.T, tx *sql.Tx, id int64) {
		otExec(t, tx, "INSERT INTO "+held+" VALUES (:1, NULL)", id)
	}

	tests := []struct {
		name     string
		rollback bool
		// run writes the held transaction. wait lets n windows pass, and is
		// first called after the transaction has started.
		run  func(t *testing.T, tx *sql.Tx, wait func(n int))
		want []int64
	}{
		{
			name: "plain rows",
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				insert(t, tx, 1)
				insert(t, tx, 2)
				wait(heldWindows)
				insert(t, tx, 3)
				wait(2)
				insert(t, tx, 4)
			},
			want: []int64{1, 2, 3, 4},
		},
		{
			name: "rolled back", rollback: true,
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				insert(t, tx, 1)
				wait(heldWindows)
				insert(t, tx, 2)
			},
			want: []int64{},
		},
		{
			name: "idle on a table that is not captured",
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				otExec(t, tx, "INSERT INTO "+e.db.Schema+".NOT_CAPTURED VALUES (1)")
				wait(heldWindows)
			},
			want: []int64{},
		},
		{
			name: "row withheld over several windows",
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				insert(t, tx, 1)
				wait(heldWindows)
				otExec(t, tx, "INSERT INTO "+held+" SELECT 1 + LEVEL, "+e.db.Schema+".SLOW_CLOB(1 + LEVEL, 2) FROM DUAL CONNECT BY LEVEL <= 3")
				insert(t, tx, 5)
				wait(2)
			},
			want: []int64{1, 2, 3, 4, 5},
		},
		{
			name: "the only row is withheld, late in the transaction",
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				otExec(t, tx, "INSERT INTO "+e.db.Schema+".NOT_CAPTURED VALUES (1)")
				wait(heldWindows)
				otExec(t, tx, "INSERT INTO "+held+" SELECT LEVEL, "+e.db.Schema+".SLOW_CLOB(LEVEL, 3) FROM DUAL CONNECT BY LEVEL <= 1")
			},
			want: []int64{1},
		},
		{
			name: "LOB written in pieces over many windows",
			run: func(t *testing.T, tx *sql.Tx, wait func(n int)) {
				otExec(t, tx, "INSERT INTO "+held+" VALUES (1, EMPTY_CLOB())")
				for i := range 5 {
					otExec(t, tx, `DECLARE l CLOB; BEGIN
  SELECT DOC INTO l FROM `+held+` WHERE ID = 1 FOR UPDATE;
  DBMS_LOB.WRITEAPPEND(l, 3000, RPAD(:1, 3000, 'y'));
END;`, strconv.Itoa(i))
					wait(2)
				}
			},
			want: []int64{1},
		},
	}
	for i, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Before the start, or the connector delivers the deletes.
			e.db.MustExec("DELETE FROM " + held)
			e.db.MustExec("DELETE FROM " + e.db.Schema + ".TICK")
			r := e.start(t, fmt.Sprintf("CKPT_%d", i))
			stopTicks := e.startTicks(t)
			defer stopTicks()

			var scn uint64 // just after the START
			tx := e.begin(t)
			test.run(t, tx, func(n int) {
				if scn == 0 {
					scn = e.scn(t)
				}
				r.waitWindows(t, scn, n)
			})
			assert.Empty(t, r.ids("HELD"), "nothing is delivered before the COMMIT")
			if test.rollback {
				require.NoError(t, tx.Rollback())
			} else {
				require.NoError(t, tx.Commit())
			}
			r.waitWindows(t, scn, 3)
			ticks := stopTicks()
			require.EventuallyWithT(t, func(c *assert.CollectT) {
				assert.GreaterOrEqual(c, len(r.ids("TICK")), int(ticks))
				assert.GreaterOrEqual(c, len(r.ids("HELD")), len(test.want))
			}, time.Minute, 100*time.Millisecond)

			windows, reads := r.windowsPast(scn)
			t.Logf("%d windows, %d of them read from the START", windows, reads)
			r.stop(t)
			assert.Equal(t, test.want, r.ids("HELD"), "once and in order")
			assert.Equal(t, otSeq(ticks), r.ids("TICK"), "once and in order")
			assert.GreaterOrEqual(t, windows, heldWindows)
			if !assert.LessOrEqual(t, reads, maxReads) {
				t.Logf("START before SCN %d", scn)
				for line := range strings.SplitSeq(r.logs.String(), "\n") {
					if strings.Contains(line, "replay cycle:") || strings.Contains(line, "re-mining it from its start next") {
						t.Log(line)
					}
				}
			}

			// The rows of the held transaction follow each other.
			rows := r.all()
			first := slices.IndexFunc(rows, func(row otRow) bool { return row.table == "HELD" })
			for j, id := range test.want {
				got := rows[first+j]
				assert.Equal(t, "HELD", got.table)
				var doc sql.NullString
				require.NoError(t, e.db.QueryRowContext(t.Context(), "SELECT DOC FROM "+held+" WHERE ID = :1", id).Scan(&doc))
				assert.Equal(t, doc.String, got.doc, "the LOB of row %d", id)
			}
		})
	}
}

// TestIntegrationOracleDBCDCRestartWithOldOpenTransaction stops the connector
// while a transaction that has been open for many windows is still open. The
// checkpoint must be below its START, so that the next run reads the whole
// transaction, and delivers it once at its COMMIT. Rows that the other session
// committed in the meantime may be delivered again, but none may be missing.
func TestIntegrationOracleDBCDCRestartWithOldOpenTransaction(t *testing.T) {
	integration.CheckSkip(t)

	e := newOpenTxnEnv(t)
	held := e.db.Schema + ".HELD"
	first := e.start(t, "CKPT")
	stopTicks := e.startTicks(t)
	defer stopTicks()

	scn := e.scn(t)
	tx := e.begin(t)
	otExec(t, tx, "INSERT INTO "+held+" VALUES (1, NULL)")
	otExec(t, tx, "INSERT INTO "+held+" SELECT 2, "+e.db.Schema+".SLOW_CLOB(2, 1) FROM DUAL")
	first.waitWindows(t, scn, 10)
	otExec(t, tx, "INSERT INTO "+held+" VALUES (3, NULL)")
	first.waitWindows(t, scn, 2)
	first.stop(t)
	assert.Empty(t, first.ids("HELD"))

	otExec(t, tx, "INSERT INTO "+held+" VALUES (4, NULL)")
	second := e.start(t, "CKPT")
	second.waitWindows(t, e.scn(t), 5)
	otExec(t, tx, "INSERT INTO "+held+" VALUES (5, NULL)")
	assert.Empty(t, second.ids("HELD"))
	require.NoError(t, tx.Commit())
	ticks := stopTicks()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		got := second.ids("TICK")
		assert.True(c, len(got) > 0 && got[len(got)-1] == ticks)
		assert.GreaterOrEqual(c, len(second.ids("HELD")), 5)
	}, time.Minute, 100*time.Millisecond)
	second.stop(t)

	assert.Equal(t, []int64{1, 2, 3, 4, 5}, second.ids("HELD"), "once and in order")
	idx := slices.IndexFunc(second.all(), func(row otRow) bool { return row.table == "HELD" && row.id == 2 })
	assert.Equal(t, strings.Repeat(strings.Replace(strings.Repeat("x", 1000), "x", "2", 1), 4), second.all()[idx].doc)

	seen := map[int64]bool{}
	for _, id := range slices.Concat(first.ids("TICK"), second.ids("TICK")) {
		seen[id] = true
	}
	assert.Len(t, seen, int(ticks), "every other row was delivered")
	assert.True(t, slices.IsSorted(second.ids("TICK")), "in commit order")
}
