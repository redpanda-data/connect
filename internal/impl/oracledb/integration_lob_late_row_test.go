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
	"fmt"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/redpanda-data/benthos/v4/public/service/integration"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer"
)

// A row whose LOB redo is written later than its DML record, at SCN s and
// l > s, is withheld by LogMiner until a session ends at or past the end of
// its LOB redo, SCN r. Sessions below are built like the connector's, with
// START_LOGMNR(STARTSCN, ENDSCN) and a V$LOGMNR_CONTENTS query of SCN > P:
//
//	(C1) STARTSCN = P+1, what the connector does, returns the row above P, at
//	     r, for P in [s, r-1].
//	(C0) STARTSCN = P = s does not return it with SCN > P: the session still
//	     includes the record at s, so the row comes back stamped s.
//
// Without LOBs, STARTSCN = P+1 and P return the same rows.
//
// The database runs in a container, started from ORACLEDB_TEST_IMAGE (default
// the Oracle Free lite image). Also: ORACLEDB_TEST_SERVICE (default FREE, XE
// for 11g), ORACLEDB_TEST_PLATFORM (e.g. linux/amd64), ORACLEDB_TEST_PASSWORD.
// oracledbtest is not reused: it assumes a CDB with FREEPDB1.
const (
	lobLateImage = "container-registry.oracle.com/database/free:latest-lite"
	lobLateOwner = "LLRTEST"
)

type lobLateRow struct {
	scn  uint64
	op   int
	redo string
}

var lobLateIDRe = regexp.MustCompile(`(?i)values \('?(\d+)|"ID" = '?(\d+)`)

func lobLateID(redo string) (int, bool) {
	m := lobLateIDRe.FindStringSubmatch(redo)
	if m == nil {
		return 0, false
	}
	id, err := strconv.Atoi(m[1] + m[2])
	return id, err == nil
}

// lobLateSCNs returns the SCNs of the DML rows (operation op) of id.
func lobLateSCNs(rows []lobLateRow, op, id int) []uint64 {
	var out []uint64
	for _, r := range rows {
		if got, ok := lobLateID(r.redo); r.op == op && ok && got == id {
			out = append(out, r.scn)
		}
	}
	return out
}

type lobLateEnv struct {
	db   *sql.DB
	mine *sql.Conn
	tbs  string
	seq  int
}

func lobLateConnect(t *testing.T) *sql.DB {
	t.Helper()
	ctx := t.Context()
	image := cmpOr(os.Getenv("ORACLEDB_TEST_IMAGE"), lobLateImage)
	password := cmpOr(os.Getenv("ORACLEDB_TEST_PASSWORD"), "YourPassword123")
	service := "FREE"
	switch {
	case strings.Contains(image, "oracle-xe"):
		service = "XE"
	case strings.Contains(image, "enterprise"):
		service = "ORCLCDB"
	}
	service = cmpOr(os.Getenv("ORACLEDB_TEST_SERVICE"), service)

	opts := []testcontainers.ContainerCustomizer{
		testcontainers.WithExposedPorts("1521/tcp"),
		testcontainers.WithEnv(map[string]string{"ORACLE_PWD": password, "ORACLE_PASSWORD": password}),
		testcontainers.WithWaitStrategyAndDeadline(15*time.Minute,
			wait.ForLog("DATABASE IS READY TO USE!").WithStartupTimeout(15*time.Minute)),
	}
	if p := os.Getenv("ORACLEDB_TEST_PLATFORM"); p != "" {
		opts = append(opts, testcontainers.WithImagePlatform(p))
	}
	ctr, err := testcontainers.Run(ctx, image, opts...)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)
	host, err := ctr.Host(ctx)
	require.NoError(t, err)
	port, err := ctr.MappedPort(ctx, "1521/tcp")
	require.NoError(t, err)

	db, err := sql.Open("oracle", fmt.Sprintf("oracle://system:%s@%s:%s/%s", password, host, port.Port(), service))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(20)
	var pingErr error
	require.Eventuallyf(t, func() bool { pingErr = db.PingContext(ctx); return pingErr == nil },
		2*time.Minute, 2*time.Second, "pinging the database: %v", pingErr)
	return db
}

func cmpOr(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

// newLobLateEnv enables supplemental logging and creates the schema and the
// functions that sleep and then return a CLOB or a VARCHAR2.
func newLobLateEnv(t *testing.T) *lobLateEnv {
	t.Helper()
	ctx := t.Context()
	e := &lobLateEnv{db: lobLateConnect(t), tbs: "USERS"}
	exec := func(q string) {
		t.Helper()
		_, err := e.db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	exec("ALTER DATABASE ADD SUPPLEMENTAL LOG DATA")

	// SECUREFILE needs an ASSM tablespace.
	var mgmt string
	if err := e.db.QueryRowContext(ctx, "SELECT segment_space_management FROM dba_tablespaces WHERE tablespace_name = 'USERS'").Scan(&mgmt); err != nil || mgmt != "AUTO" {
		var file string
		require.NoError(t, e.db.QueryRowContext(ctx, "SELECT file_name FROM dba_data_files WHERE tablespace_name = 'SYSAUX' AND ROWNUM = 1").Scan(&file))
		e.tbs = "LLR_ASSM"
		exec(fmt.Sprintf("CREATE TABLESPACE LLR_ASSM DATAFILE '%sllr_assm01.dbf' SIZE 100M AUTOEXTEND ON SEGMENT SPACE MANAGEMENT AUTO", file[:strings.LastIndexAny(file, `/\`)+1]))
		t.Cleanup(func() {
			_, _ = e.db.ExecContext(context.Background(), "DROP TABLESPACE LLR_ASSM INCLUDING CONTENTS AND DATAFILES")
		})
	}

	// A local user in a CDB root needs _ORACLE_SCRIPT, which a non-CDB rejects.
	conn, err := e.db.Conn(ctx)
	require.NoError(t, err)
	_, _ = conn.ExecContext(ctx, `ALTER SESSION SET "_ORACLE_SCRIPT"=TRUE`)
	_, err = conn.ExecContext(ctx, "CREATE USER "+lobLateOwner+" IDENTIFIED BY llrtest123")
	require.NoError(t, err)
	_, err = conn.ExecContext(ctx, "GRANT UNLIMITED TABLESPACE TO "+lobLateOwner)
	require.NoError(t, err)
	require.NoError(t, conn.Close())
	exec(fmt.Sprintf("CREATE TABLE %s.TICK (N NUMBER)", lobLateOwner))

	// DBMS_SESSION.SLEEP is new in 18c. 11g XE has neither it nor DBMS_LOCK, so
	// spin on the clock there.
	for _, sleep := range []string{"DBMS_SESSION.SLEEP", lobLateOwner + ".BUSY_SLEEP"} {
		if strings.HasSuffix(sleep, "BUSY_SLEEP") {
			exec(fmt.Sprintf(`CREATE OR REPLACE PROCEDURE %s(p_secs NUMBER) IS t0 TIMESTAMP := SYSTIMESTAMP;
BEGIN
  LOOP
    EXIT WHEN EXTRACT(SECOND FROM (SYSTIMESTAMP - t0)) + 60 * EXTRACT(MINUTE FROM (SYSTIMESTAMP - t0)) >= p_secs;
  END LOOP;
END;`, sleep))
		}
		exec(fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s.SLOW_CLOB(p_id NUMBER, p_secs NUMBER) RETURN CLOB IS v CLOB;
BEGIN
  %s(p_secs);
  DBMS_LOB.CREATETEMPORARY(v, TRUE);
  FOR i IN 1..4 LOOP DBMS_LOB.WRITEAPPEND(v, 1000, RPAD(TO_CHAR(p_id), 1000, 'x')); END LOOP;
  RETURN v;
END;`, lobLateOwner, sleep))
		exec(fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s.SLOW_VC(p_id NUMBER, p_secs NUMBER) RETURN VARCHAR2 IS
BEGIN
  %s(p_secs);
  RETURN RPAD(TO_CHAR(p_id), 3000, 'x');
END;`, lobLateOwner, sleep))
		var nerr int
		require.NoError(t, e.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dba_errors WHERE owner = :1", lobLateOwner).Scan(&nerr))
		if nerr == 0 {
			break
		}
	}

	e.mine, err = e.db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.mine.Close() })
	return e
}

// session runs one LogMiner session over [start, end] like the connector and
// returns the DML and LOB rows of table with SCN > after.
func (e *lobLateEnv) session(ctx context.Context, table string, start, end, after uint64) ([]lobLateRow, error) {
	collector := logminer.NewLogFileCollector()
	defer collector.Close()
	files, err := collector.GetLogsBySCNRange(ctx, e.mine, start, end)
	if err != nil {
		return nil, err
	}
	for i, f := range files {
		opt := "DBMS_LOGMNR.ADDFILE"
		if i == 0 {
			opt = "DBMS_LOGMNR.NEW"
		}
		if _, err := e.mine.ExecContext(ctx, fmt.Sprintf("BEGIN DBMS_LOGMNR.ADD_LOGFILE(LOGFILENAME => :1, OPTIONS => %s); END;", opt), f.FileName); err != nil {
			return nil, fmt.Errorf("adding %s: %w", f.FileName, err)
		}
	}
	if _, err := e.mine.ExecContext(ctx, "BEGIN SYS.DBMS_LOGMNR.START_LOGMNR(STARTSCN => :1, ENDSCN => :2, OPTIONS => DBMS_LOGMNR.NO_ROWID_IN_STMT + DBMS_LOGMNR.DICT_FROM_ONLINE_CATALOG); END;", start, end); err != nil {
		return nil, fmt.Errorf("starting logminer [%d, %d]: %w", start, end, err)
	}
	defer func() {
		_, _ = e.mine.ExecContext(context.Background(), "BEGIN SYS.DBMS_LOGMNR.END_LOGMNR(); END;")
	}()

	rs, err := e.mine.QueryContext(ctx, `SELECT SCN, OPERATION_CODE, SUBSTR(SQL_REDO, 1, 200) FROM V$LOGMNR_CONTENTS
WHERE SCN > :1 AND SCN <= :2 AND OPERATION_CODE IN (1, 3, 9, 10, 11) AND SEG_OWNER = :3 AND TABLE_NAME = :4
ORDER BY SCN, RS_ID, SSN`, after, end, lobLateOwner, table)
	if err != nil {
		return nil, err
	}
	defer rs.Close()
	var rows []lobLateRow
	for rs.Next() {
		var r lobLateRow
		var redo sql.NullString
		if err := rs.Scan(&r.scn, &r.op, &redo); err != nil {
			return nil, err
		}
		r.redo = redo.String
		rows = append(rows, r)
	}
	return rows, rs.Err()
}

type lobLateVariant struct {
	name string
	// ddl is the CREATE TABLE statement: %[1]s is the table, %[2]s the tablespace.
	ddl string
	// seed, if set, is committed before stmt. stmt writes the rows, in an
	// open transaction.
	seed, stmt string
	dmlOp      int // 1 INSERT, 3 UPDATE
	control    bool
}

func lobLateVariants() []lobLateVariant {
	clob := func(kind string) string {
		return `CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, C CLOB) LOB (C) STORE AS ` + kind + ` (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`
	}
	ins := "INSERT INTO %[1]s SELECT LEVEL, " + lobLateOwner + ".SLOW_CLOB(LEVEL, 3) FROM DUAL CONNECT BY LEVEL <= 3"
	return []lobLateVariant{
		{name: "clob-securefile", ddl: clob("SECUREFILE"), stmt: ins, dmlOp: 1},
		{name: "clob-basicfile", ddl: clob("BASICFILE"), stmt: ins, dmlOp: 1},
		{
			// An UPDATE of the LOB alone logs no UPDATE record, so N changes too.
			name: "clob-update",
			ddl:  `CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, N NUMBER, C CLOB) LOB (C) STORE AS SECUREFILE (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`,
			seed: "INSERT INTO %[1]s SELECT LEVEL, 0, TO_CLOB('init') FROM DUAL CONNECT BY LEVEL <= 3",
			stmt: "UPDATE %[1]s SET N = 1, C = " + lobLateOwner + ".SLOW_CLOB(ID, 3)", dmlOp: 3,
		},
		{
			name: "control-varchar2", ddl: `CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, V VARCHAR2(4000)) TABLESPACE %[2]s`,
			stmt: "INSERT INTO %[1]s SELECT LEVEL, " + lobLateOwner + ".SLOW_VC(LEVEL, 3) FROM DUAL CONNECT BY LEVEL <= 3", dmlOp: 1, control: true,
		},
	}
}

// lobLateGap is a key whose DML record is at s and whose LOB redo starts at l.
type lobLateGap struct {
	id   int
	s, l uint64
}

// generate runs the variant's statement in a transaction that stays open,
// while another session commits so the SCN advances during the sleeps. It
// returns the table, the SCN the redo is flushed to, and the keys with s < l.
func (e *lobLateEnv) generate(t *testing.T, v lobLateVariant) (table string, end uint64, gaps []lobLateGap) {
	t.Helper()
	ctx := t.Context()
	e.seq++
	table = fmt.Sprintf("T%d", e.seq)
	full := lobLateOwner + "." + table
	exec := func(q string) {
		t.Helper()
		_, err := e.db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	exec(fmt.Sprintf(v.ddl, full, e.tbs))
	exec("ALTER TABLE " + full + " ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS")
	if v.seed != "" {
		exec(fmt.Sprintf(v.seed, full))
		exec("COMMIT")
	}
	var start uint64
	require.NoError(t, e.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&start))

	// The ticker and the transaction use context.Background(): cancelling a
	// running statement breaks the connection for its next user.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(20 * time.Millisecond):
				_, _ = e.db.ExecContext(context.Background(), fmt.Sprintf("INSERT INTO %s.TICK VALUES (1)", lobLateOwner))
				_, _ = e.db.ExecContext(context.Background(), "COMMIT")
			}
		}
	})
	conn, err := e.db.Conn(ctx)
	require.NoError(t, err)
	tx, err := conn.BeginTx(context.Background(), nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = tx.Rollback()
		_ = conn.Close()
	})
	_, err = tx.ExecContext(context.Background(), fmt.Sprintf(v.stmt, full))
	close(stop)
	wg.Wait()
	require.NoError(t, err)

	// Let the log writer flush; 11g has no V$THREAD.LAST_REDO_CHANGE#.
	time.Sleep(8 * time.Second)
	require.NoError(t, e.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&end))

	rows, err := e.session(ctx, table, start, end, start)
	require.NoError(t, err)
	lob := map[int][]uint64{}
	dml := map[int]uint64{}
	cur := 0
	for _, r := range rows {
		switch id, ok := lobLateID(r.redo); {
		case r.op == v.dmlOp && ok:
			cur = id
			if dml[id] == 0 {
				dml[id] = r.scn
			}
		case r.op == 9 && ok:
			cur = id
			lob[id] = append(lob[id], r.scn)
		case (r.op == 10 || r.op == 11) && cur != 0:
			lob[cur] = append(lob[cur], r.scn)
		}
	}
	for id, s := range dml {
		switch {
		case v.control:
			gaps = append(gaps, lobLateGap{id: id, s: s, l: s + 1})
		case len(lob[id]) > 0 && slices.Min(lob[id]) > s:
			gaps = append(gaps, lobLateGap{id: id, s: s, l: slices.Min(lob[id])})
		}
	}
	slices.SortFunc(gaps, func(a, b lobLateGap) int { return a.id - b.id })
	return table, end, gaps
}

func TestIntegrationOracleDBLogMinerLOBLateRow(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: it starts its own database and relies on the SCN advancing
	// while a statement sleeps.

	e := newLobLateEnv(t)
	for _, v := range lobLateVariants() {
		t.Run(v.name, func(t *testing.T) {
			ctx := t.Context()
			var (
				table string
				end   uint64
				gaps  []lobLateGap
			)
			for range 3 {
				if table, end, gaps = e.generate(t, v); len(gaps) > 0 {
					break
				}
			}
			require.NotEmpty(t, gaps, "no row has a gap between its DML record and its LOB redo")

			if v.control {
				e.compareStartOffByOne(t, table)
				return
			}

			// Take the key with the widest gap.
			g := slices.MaxFunc(gaps, func(a, b lobLateGap) int { return int((a.l - a.s) - (b.l - b.s)) })
			found := func(start, after uint64) []uint64 {
				rows, err := e.session(ctx, table, start, end, after)
				require.NoError(t, err)
				scns := lobLateSCNs(rows, v.dmlOp, g.id)
				t.Cleanup(func() {
					if t.Failed() {
						t.Logf("session [%d, %d], SCN > %d rows: %v", start, end, after, rows)
					}
				})
				return scns
			}

			// r is where the row comes back, from a session past s.
			var r uint64
			for _, scn := range found(g.s+1, g.s) {
				if r == 0 || scn < r {
					r = scn
				}
			}
			require.Greater(t, r, g.l-1, "the row must come back after its LOB redo starts")
			t.Logf("%s key=%d: s=%d l=%d (+%d) r=%d (l%+d)", v.name, g.id, g.s, g.l, g.l-g.s, r, int64(r)-int64(g.l))

			// (C1) the connector's session start.
			for _, p := range []uint64{g.s, g.s + (r-g.s)/2, r - 1} {
				scns := found(p+1, p)
				assert.Truef(t, len(scns) > 0 && slices.Min(scns) > p, "(C1) STARTSCN=P+1 with SCN > P must return the row above P=%d, got %v", p, scns)
			}
			// (C0) STARTSCN = P = s loses it.
			assert.Empty(t, found(g.s, g.s), "(C0) STARTSCN=P=s with SCN > P must not return the row")
		})
	}
}

// compareStartOffByOne checks, on a table without LOBs, that STARTSCN = P+1
// and STARTSCN = P return the same rows with SCN > P, for P around each of
// several rows written by separate commits.
func (e *lobLateEnv) compareStartOffByOne(t *testing.T, table string) {
	t.Helper()
	ctx := t.Context()
	var from, to uint64
	require.NoError(t, e.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&from))
	for i := range 5 {
		for _, q := range []string{
			fmt.Sprintf("INSERT INTO %s.%s VALUES (%d, 'x')", lobLateOwner, table, 100+i),
			"COMMIT",
			fmt.Sprintf("INSERT INTO %s.TICK VALUES (1)", lobLateOwner),
			"COMMIT",
		} {
			_, err := e.db.ExecContext(ctx, q)
			require.NoError(t, err, q)
		}
	}
	time.Sleep(8 * time.Second)
	require.NoError(t, e.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&to))
	rows, err := e.session(ctx, table, from-1, to, from-1)
	require.NoError(t, err)
	nonEmpty := false
	for _, row := range rows {
		for _, p := range []uint64{row.scn - 1, row.scn, row.scn + 1} {
			same, err := e.session(ctx, table, p, to, p)
			require.NoError(t, err)
			past, err := e.session(ctx, table, p+1, to, p)
			require.NoError(t, err)
			nonEmpty = nonEmpty || len(same) > 0
			assert.Equal(t, same, past, "STARTSCN=P and P+1 with SCN > %d", p)
		}
	}
	assert.True(t, nonEmpty, "the comparison proved nothing: no rows")
}
