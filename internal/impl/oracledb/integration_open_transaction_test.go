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
	"net/url"
	"path"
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

// otRow is one delivered row: its table, its ID, its DOC column, the operation
// and all its columns.
type otRow struct {
	table string
	id    int64
	doc   string
	op    string
	data  map[string]any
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
	// pdb is the pdb_name of the connector. It is empty if the tables are in the
	// root container, where the connector does not use table locks.
	pdb string
	// ckptSchema holds the checkpoint tables. It is in the root container.
	ckptSchema string
}

func newOpenTxnEnv(t *testing.T) *otEnv {
	t.Helper()
	connStr, db := oracledbtest.SetupTestWithOracleDBVersion(t)
	e := &otEnv{db: db, conn: connStr, ckptSchema: db.Schema}
	e.createTables(t, "")
	return e
}

// newOpenTxnPDBEnv is newOpenTxnEnv with the tables in a PDB, where the
// connector skips transactions whose table locks show that they have not
// changed a captured table.
func newOpenTxnPDBEnv(t *testing.T) *otEnv {
	t.Helper()
	connStr, db, pdb := oracledbtest.SetupCDBTestWithPDB(t)
	e := &otEnv{db: db, conn: connStr, pdb: pdb, ckptSchema: "C##RPCN"}
	// The default tablespace of this PDB does not accept SecureFile LOBs.
	e.createTablespace(t, "OPEN_TXN_LOBS", "SIZE 20M REUSE AUTOEXTEND ON")
	e.createTables(t, "TABLESPACE OPEN_TXN_LOBS")
	return e
}

// newOpenTxnPDBUserEnv is newOpenTxnPDBEnv with a connector user that has only
// the privileges it needs. In the root container, V$ views leave out the rows
// of a PDB for such a user, without an error.
func newOpenTxnPDBUserEnv(t *testing.T) *otEnv {
	t.Helper()
	e := newOpenTxnPDBEnv(t)
	root, err := sql.Open("oracle", e.conn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = root.Close() })
	drop := func(ctx context.Context) {
		_, err := root.ExecContext(ctx, "DROP USER IF EXISTS C##OPENTXN CASCADE")
		assert.NoError(t, err)
	}
	drop(t.Context())
	t.Cleanup(func() { drop(context.Background()) })
	for _, q := range []string{
		"CREATE USER C##OPENTXN IDENTIFIED BY opentxn123 CONTAINER=ALL",
		"GRANT CREATE SESSION, SET CONTAINER, LOGMINING, SELECT ANY DICTIONARY, SELECT ANY TABLE TO C##OPENTXN CONTAINER=ALL",
		"GRANT CREATE ANY TABLE, CREATE ANY INDEX, CREATE ANY PROCEDURE, EXECUTE ANY PROCEDURE, INSERT ANY TABLE, UPDATE ANY TABLE TO C##OPENTXN",
		"GRANT EXECUTE_CATALOG_ROLE TO C##OPENTXN", // for DBMS_LOGMNR
	} {
		_, err := root.ExecContext(t.Context(), q)
		require.NoError(t, err, q)
	}
	u, err := url.Parse(e.conn)
	require.NoError(t, err)
	u.User = url.UserPassword("C##OPENTXN", "opentxn123")
	e.conn = u.String()
	return e
}

// createTablespace creates a tablespace for the test and returns the path of
// its data file.
func (e *otEnv) createTablespace(t *testing.T, name, options string) (file string) {
	t.Helper()
	require.NoError(t, e.db.QueryRowContext(t.Context(), "SELECT MIN(FILE_NAME) FROM DBA_DATA_FILES WHERE TABLESPACE_NAME = 'SYSTEM'").Scan(&file))
	file = path.Join(path.Dir(file), strings.ToLower(name)+".dbf")
	// One of an earlier test can only be dropped after its tables, so there is
	// no cleanup at the end of a test.
	e.db.MustExec("DROP TABLESPACE IF EXISTS " + name + " INCLUDING CONTENTS AND DATAFILES")
	e.db.MustExec("CREATE TABLESPACE " + name + " DATAFILE '" + file + "' " + options)
	return file
}

func (e *otEnv) createTables(t *testing.T, lobOptions string) {
	t.Helper()
	db := e.db
	require.NoError(t, db.CreatePDBTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".HELD",
		"CREATE TABLE "+db.Schema+".HELD (ID NUMBER PRIMARY KEY, DOC CLOB) LOB (DOC) STORE AS SECUREFILE ("+lobOptions+" DISABLE STORAGE IN ROW)"))
	require.NoError(t, db.CreatePDBTableWithSupplementalLoggingIfNotExists(t.Context(), db.Schema+".TICK",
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
}

// createWide creates the table WIDE. A row with five long values is larger
// than one block.
func (e *otEnv) createWide(t *testing.T, options string) {
	t.Helper()
	table := e.db.Schema + ".WIDE"
	require.NoError(t, e.db.CreatePDBTableWithSupplementalLoggingIfNotExists(t.Context(), table,
		"CREATE TABLE "+table+" (ID NUMBER, A VARCHAR2(4000), B VARCHAR2(4000), C VARCHAR2(4000), D VARCHAR2(4000), E VARCHAR2(4000)) "+options))
}

func (e *otEnv) start(t *testing.T, ckpt string) *otRun {
	t.Helper()
	return e.startWith(t, ckpt, "HELD", "TICK")
}

func (e *otEnv) startWith(t *testing.T, ckpt string, tables ...string) *otRun {
	t.Helper()
	r := &otRun{logs: &oracledbtest.SyncBuffer{}}
	include := make([]string, len(tables))
	for i, table := range tables {
		include[i] = strconv.Quote(e.db.Schema + "." + table)
	}
	pdbName := ""
	if e.pdb != "" {
		pdbName = "\n  pdb_name: " + e.pdb
	}
	cfg := `
oracledb_cdc:
  connection_string: ` + e.conn + pdbName + `
  checkpoint_cache_table_name: ` + e.ckptSchema + `.` + ckpt + `
  snapshot_mode: none
  logminer:
    lob_enabled: true
    min_scn_window_size: 0
    backoff_interval: 200ms
    mining_interval: 100ms
  include: [` + strings.Join(include, ", ") + `]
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
			op, _ := msg.MetaGet("operation")
			doc, _ := row["DOC"].(string)
			r.rows = append(r.rows, otRow{table: table, id: lvID(row["ID"]), doc: doc, op: op, data: row})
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
func TestIntegrationOracleDBCDCOldOpenTransaction(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: all tests share the redo of one database, so an open
	// transaction of another test would change which windows read redo again.

	t.Run("without table locks", func(t *testing.T) { testOldOpenTransaction(t, newOpenTxnEnv(t)) })
	t.Run("with table locks", func(t *testing.T) { testOldOpenTransaction(t, newOpenTxnPDBEnv(t)) })
}

func testOldOpenTransaction(t *testing.T, e *otEnv) {
	const (
		heldWindows = 6
		// The two windows after the START, plus the one at COMMIT. A tick that was
		// not committed when a window ended can add one.
		maxReads = 4
	)
	held := e.db.Schema + ".HELD"
	insert := func(t *testing.T, tx *sql.Tx, id int64) {
		otExec(t, tx, "INSERT INTO "+held+" VALUES (:1, NULL)", id)
	}

	tests := []struct {
		name     string
		rollback bool
		// maxReadsCleared replaces maxReads if the connector uses table locks. It
		// is 0 for a transaction with a captured change from the start. The locks
		// never clear that one, so the case does not run with them.
		maxReadsCleared int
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
			name: "idle on a table that is not captured", maxReadsCleared: 1,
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
			name: "the only row is withheld, late in the transaction", maxReadsCleared: 3,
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
		maxReads := maxReads
		if e.pdb != "" {
			if maxReads = test.maxReadsCleared; maxReads == 0 {
				continue
			}
		}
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

// TestIntegrationOracleDBCDCOverlappingTransactions opens several transactions
// at once and commits them one after the other, each in a later window. A
// window that stops at such a COMMIT leaves the redo after it to the next one,
// which reads it a second time. That must not happen for every COMMIT.
func TestIntegrationOracleDBCDCOverlappingTransactions(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel, see TestIntegrationOracleDBCDCOldOpenTransaction.
	t.Run("root", func(t *testing.T) { testOverlappingTransactions(t, newOpenTxnEnv(t)) })
	t.Run("pdb", func(t *testing.T) { testOverlappingTransactions(t, newOpenTxnPDBUserEnv(t)) })
}

func testOverlappingTransactions(t *testing.T, e *otEnv) {
	t.Helper()
	const (
		txns     = 5
		maxStops = 1 // Oracle can still show a transaction just after its COMMIT
	)
	r := e.start(t, "CKPT_OVERLAP")
	stopTicks := e.startTicks(t)
	t.Cleanup(func() { stopTicks() })

	open := make([]*sql.Tx, txns)
	for i := range open {
		open[i] = e.begin(t)
		otExec(t, open[i], "INSERT INTO "+e.db.Schema+".HELD VALUES (:1, 'doc')", i+1)
	}
	scn := e.scn(t)
	r.waitWindows(t, scn, 4) // they are not recent anymore
	for _, tx := range open {
		require.NoError(t, tx.Commit())
		r.waitWindows(t, scn, 1)
	}
	ticks := stopTicks()
	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, len(r.ids("TICK")), int(ticks))
		assert.GreaterOrEqual(c, len(r.ids("HELD")), txns)
	}, time.Minute, 100*time.Millisecond)
	r.stop(t)

	assert.Equal(t, otSeq(txns), r.ids("HELD"), "once and in order")
	assert.Equal(t, otSeq(ticks), r.ids("TICK"), "once and in order")
	stops := strings.Count(r.logs.String(), "re-mining it from its start next")
	assert.LessOrEqual(t, stops, maxStops, "windows that stopped at a COMMIT")
}

// TestIntegrationOracleDBCDCRestartWithOldOpenTransaction stops the connector
// while a transaction that has been open for many windows is still open. The
// checkpoint must be below its START, so that the next run reads the whole
// transaction, and delivers it once at its COMMIT. Rows that the other session
// committed in the meantime may be delivered again, but none may be missing.
func TestIntegrationOracleDBCDCRestartWithOldOpenTransaction(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: the long open transaction would hold back the checkpoint of
	// every pipeline in a parallel test.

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
	assert.Equal(t, strings.Repeat("2"+strings.Repeat("x", 999), 4), second.all()[idx].doc)

	seen := map[int64]bool{}
	for _, id := range slices.Concat(first.ids("TICK"), second.ids("TICK")) {
		seen[id] = true
	}
	assert.Len(t, seen, int(ticks), "every other row was delivered")
	assert.True(t, slices.IsSorted(second.ids("TICK")), "in commit order")
}

// TestIntegrationOracleDBCDCWideRowInOldTransaction covers a row that is larger
// than one block, in a table without a LOB column. Oracle writes such a row in
// pieces. A session that ends between two pieces does not return the row, and
// one that starts there returns it without some of its columns. The row must be
// delivered once and with all its columns, also if windows end between its
// pieces while the transaction has been open for many windows.
//
// The pause between two pieces is a resumable statement: it waits when its
// tablespace is full, and continues when the data file grows.
func TestIntegrationOracleDBCDCWideRowInOldTransaction(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: the long open transaction would hold back the checkpoint of
	// every pipeline in a parallel test.

	t.Run("without table locks", func(t *testing.T) { testWideRowInOldTransaction(t, newOpenTxnEnv(t)) })
	// The locks clear the transaction before it inserts the wide rows.
	t.Run("with table locks", func(t *testing.T) { testWideRowInOldTransaction(t, newOpenTxnPDBEnv(t)) })
}

func testWideRowInOldTransaction(t *testing.T, e *otEnv) {
	const (
		wantMidRow  = 2
		maxPauses   = 15
		columnBytes = 3900
	)
	wide := e.db.Schema + ".WIDE"
	sizeKiB := 6144 // Oracle does not accept much less.
	file := e.createTablespace(t, "OPEN_TXN_WIDE", fmt.Sprintf("SIZE %dK REUSE AUTOEXTEND OFF UNIFORM SIZE 40K", sizeKiB))
	e.createWide(t, "TABLESPACE OPEN_TXN_WIDE")
	r := e.startWith(t, "CKPT", "WIDE", "TICK")
	stopTicks := e.startTicks(t)
	defer stopTicks()

	tx := e.begin(t)
	otExec(t, tx, "ALTER SESSION ENABLE RESUMABLE TIMEOUT 300 NAME 'open_txn_wide'")
	var sid int
	require.NoError(t, tx.QueryRowContext(t.Context(), "SELECT SYS_CONTEXT('USERENV', 'SID') FROM DUAL").Scan(&sid))
	count := func(q string, args ...any) (n int) {
		require.NoError(t, e.db.QueryRowContext(t.Context(), q, args...).Scan(&n))
		return n
	}
	// changes grows with each block change of the transaction, so a paused
	// INSERT with more of them than before has written a piece of its row.
	changes := func() int {
		return count("SELECT NVL(MAX(t.USED_UREC), 0) FROM V$SESSION s JOIN V$TRANSACTION t ON t.ADDR = s.TADDR WHERE s.SID = :1", sid)
	}

	otExec(t, tx, "INSERT INTO "+e.db.Schema+".NOT_CAPTURED VALUES (1)")
	scn := e.scn(t)
	r.waitWindows(t, scn, 6)
	var (
		lastID          int64
		pauses, midRow  int
		value           = strings.Repeat("v", columnBytes)
		pausedStatement = "SELECT COUNT(*) FROM DBA_RESUMABLE WHERE NAME = 'open_txn_wide' AND STATUS = 'SUSPENDED'"
	)
	for midRow < wantMidRow && pauses < maxPauses {
		lastID++
		before := changes()
		inserted := make(chan error, 1)
		go func() {
			_, err := tx.ExecContext(context.Background(), "INSERT INTO "+wide+" VALUES (:1, :2, :3, :4, :5, :6)", lastID, value, value, value, value, value)
			inserted <- err
		}()
		for done := false; !done; {
			select {
			case err := <-inserted:
				require.NoError(t, err)
				done = true
			case <-time.After(50 * time.Millisecond):
				if count(pausedStatement) == 0 {
					continue
				}
				pauses++
				if changes() > before {
					midRow++
					r.waitWindows(t, scn, 3)
				}
				sizeKiB += 80
				e.db.MustExec(fmt.Sprintf("ALTER DATABASE DATAFILE '%s' RESIZE %dK", file, sizeKiB))
				require.NoError(t, <-inserted)
				done = true
			}
		}
	}
	require.Equal(t, wantMidRow, midRow, "INSERTs paused between two pieces of a row")
	otExec(t, tx, "ALTER SESSION DISABLE RESUMABLE")
	assert.Empty(t, r.ids("WIDE"), "nothing is delivered before the COMMIT")
	require.NoError(t, tx.Commit())
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, len(r.ids("WIDE")), int(lastID))
	}, time.Minute, 100*time.Millisecond)
	stopTicks()
	r.stop(t)

	t.Logf("%d rows, %d pauses, %d of them between two pieces of a row", lastID, pauses, midRow)
	assert.Equal(t, e.pdb != "", lockCheckClearedRe.MatchString(r.logs.String()), "the locks cleared the transaction")
	assert.Equal(t, otSeq(lastID), r.ids("WIDE"), "once and in order")
	for _, row := range r.all() {
		if row.table != "WIDE" {
			continue
		}
		for _, column := range []string{"A", "B", "C", "D", "E"} {
			complete := row.data[column] == value
			assert.Truef(t, complete, "row %d: column %s is not complete", row.id, column)
		}
	}
}

// TestIntegrationOracleDBCDCSavepointAtWindowEnd covers an open transaction
// that undoes a change of another table with ROLLBACK TO SAVEPOINT just before a
// window ends. A session that starts there returns its next record as a
// ROLLBACK without a sequence number, whatever that record is: a row or the
// COMMIT. The transaction must be delivered in full, whether or not it has
// captured rows from before the undo.
//
// The undo must be at the last SCN of a window, and the next record of the
// transaction must be after it. So several transactions take turns in undoing a
// change, for as long as it takes to mine some windows. The test fails if no
// window ends at an undo.
func TestIntegrationOracleDBCDCSavepointAtWindowEnd(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: its open transactions would hold back the checkpoint of
	// every pipeline in a parallel test.
	const (
		rounds = 5
		txns   = 8
	)

	e := newOpenTxnPDBEnv(t)
	held, other := e.db.Schema+".HELD", e.db.Schema+".NOT_CAPTURED"
	r := e.start(t, "CKPT")
	stopTicks := e.startTicks(t)
	defer stopTicks()
	var (
		want   []int64
		lastID int64
	)
	for range rounds {
		var (
			open [txns]*sql.Tx
			rows [txns][]int64
		)
		insert := func(i int) {
			lastID++
			rows[i] = append(rows[i], lastID)
			otExec(t, open[i], "INSERT INTO "+held+" VALUES (:1, NULL)", lastID)
		}
		for i := range open {
			open[i] = e.begin(t)
			otExec(t, open[i], "INSERT INTO "+other+" VALUES (1)")
			if i%4 == 0 { // Has a captured row from before the undone changes.
				insert(i)
			}
		}
		r.waitWindows(t, 0, 4)
		before, _ := r.windowsPast(0)
		for now := before; now < before+3; now, _ = r.windowsPast(0) {
			for _, tx := range open {
				otExec(t, tx, "SAVEPOINT a")
				otExec(t, tx, "INSERT INTO "+other+" VALUES (2)")
				otExec(t, tx, "ROLLBACK TO SAVEPOINT a")
			}
		}
		for i, tx := range open {
			if i%2 == 0 { // The others have no captured row.
				insert(i)
			}
			require.NoError(t, tx.Commit())
			want = append(want, rows[i]...)
		}
	}
	assert.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.GreaterOrEqual(c, len(r.ids("HELD")), len(want))
	}, 30*time.Second, 100*time.Millisecond)
	stopTicks()
	r.stop(t)
	assert.Equal(t, want, r.ids("HELD"), "once and in order")
	hits := strings.Count(r.logs.String(), "has no sequence number, so open transaction(s)")
	t.Logf("%d rows, %d times a ROLLBACK without a sequence number", len(want), hits)
	assert.Positive(t, hits, "a window ended at an undo")
}
