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

// This file characterises how LogMiner treats the INSERT (or UPDATE) record of
// a row whose out-of-line LOB is written later, at a higher SCN. Let s be the
// SCN of the row's DML record and l the SCN of its first LOB redo record
// (SEL_LOB_LOCATOR / LOB_WRITE), with s < l. The tests mine with raw LogMiner
// sessions, built like the connector's (see logminer/session.go and the
// V$LOGMNR_CONTENTS query in logminer/logminer.go):
//
//	START_LOGMNR(STARTSCN => start, ENDSCN => end,
//	             OPTIONS => NO_ROWID_IN_STMT + DICT_FROM_ONLINE_CATALOG)
//	SELECT ... FROM V$LOGMNR_CONTENTS WHERE SCN > :after AND SCN <= :end
//
// The connector starts a session at STARTSCN = P+1, one past its position P,
// and queries SCN > P (case C1). Cases C0 and C start at P instead.
//
//	(A) withheld:    a session [start <= s, end in [s, l)] does not return the row.
//	(B) original:    a session [start <= s, end >= l] returns the row at s.
//	(C) re-emission: a session with start = P in (s, l) and end >= r returns
//	                 the row at r, after its last LOB redo (r is l to a few
//	                 SCNs above, more for a large LOB). It is still withheld
//	                 while end < r.
//	(C0) hazard:     start = P = s does not return the row with SCN > P, and
//	                 does not re-emit it, so the session must start past P.
//	(C1) connector:  start = P+1 with SCN > P, for P in [s, r-1], returns the
//	                 row at r.
//	(D) loss case:   a session with start < s and query SCN > P, P in [s, l),
//	                 does not return the row (the row is at s <= P).
//
// Environment:
//
//	ORACLEDB_TEST_IMAGE     image to start (default: the Oracle Free lite image)
//	ORACLEDB_TEST_SERVICE   service name (default FREE; XE for oracle-xe images)
//	ORACLEDB_TEST_PLATFORM  e.g. linux/amd64 for amd64-only images
//	ORACLEDB_TEST_PASSWORD  SYSTEM password (default YourPassword123)
//	ORACLEDB_LOB_LATE_DSN   use this already running database instead of
//	                        starting a container, e.g.
//	                        oracle://system:pw@localhost:1521/FREE. It must be
//	                        CDB$ROOT or a non-CDB, and the user must be a DBA.
const (
	lobLateDefaultImage = "container-registry.oracle.com/database/free:latest-lite"
	lobLateOwner        = "LLRTEST"
	lobLateOpSelLOB     = 9
)

// lobLateRow is one V$LOGMNR_CONTENTS row.
type lobLateRow struct {
	scn   uint64
	op    int
	table string
	csf   int
	xid   string
	redo  string
}

func (r lobLateRow) String() string {
	redo := r.redo
	if len(redo) > 100 {
		redo = redo[:100]
	}
	return fmt.Sprintf("scn=%d op=%d table=%s csf=%d xid=%s redo=%q", r.scn, r.op, r.table, r.csf, r.xid, redo)
}

func dumpLobLateRows(rows []lobLateRow) string {
	var sb strings.Builder
	for _, r := range rows {
		sb.WriteString("\n    " + r.String())
	}
	return sb.String()
}

var (
	lobLateIDRe     = regexp.MustCompile(`"ID" = '?(\d+)'?`)
	lobLateInsertRe = regexp.MustCompile(`(?i)values \('?(\d+)`)
)

// lobLateID extracts the primary key from the SQL_REDO of a DML or
// SEL_LOB_LOCATOR row.
func lobLateID(redo string) (int, bool) {
	for _, re := range []*regexp.Regexp{lobLateInsertRe, lobLateIDRe} {
		if m := re.FindStringSubmatch(redo); m != nil {
			id, err := strconv.Atoi(m[1])
			return id, err == nil
		}
	}
	return 0, false
}

type lobLateEnv struct {
	db       *sql.DB
	mine     *sql.Conn // dedicated LogMiner connection
	version  int
	sleepFn  string // DBMS_SESSION.SLEEP or DBMS_LOCK.SLEEP
	tbs      string
	seq      int
	hasXML   bool
	redoCapQ bool // V$THREAD.LAST_REDO_CHANGE# is available
}

func lobLateImageDefaults(image string) (service, password string) {
	service, password = "FREE", os.Getenv("ORACLEDB_TEST_PASSWORD")
	switch {
	case strings.Contains(image, "oracle-xe") && strings.Contains(image, ":11"):
		service = "XE"
	case strings.Contains(image, "oracle-xe"):
		service = "XEPDB1"
	case strings.Contains(image, "enterprise"):
		service = "ORCLCDB"
	}
	if password == "" {
		password = "YourPassword123"
	}
	if s := os.Getenv("ORACLEDB_TEST_SERVICE"); s != "" {
		service = s
	}
	return service, password
}

// lobLateConnect returns a pool on CDB$ROOT (or the non-CDB) of the database
// under test and the image name for logging.
func lobLateConnect(t *testing.T) (*sql.DB, string) {
	t.Helper()
	ctx := t.Context()

	dsn := os.Getenv("ORACLEDB_LOB_LATE_DSN")
	image := os.Getenv("ORACLEDB_TEST_IMAGE")
	if dsn == "" {
		if image == "" {
			image = lobLateDefaultImage
		}
		service, password := lobLateImageDefaults(image)
		opts := []testcontainers.ContainerCustomizer{
			testcontainers.WithExposedPorts("1521/tcp"),
			testcontainers.WithEnv(map[string]string{
				"ORACLE_PWD":      password,
				"ORACLE_PASSWORD": password,
			}),
			testcontainers.WithWaitStrategyAndDeadline(15*time.Minute,
				wait.ForLog("DATABASE IS READY TO USE!").WithStartupTimeout(15*time.Minute),
			),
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
		dsn = fmt.Sprintf("oracle://system:%s@%s:%s/%s", password, host, port.Port(), service)
	} else if image == "" {
		image = "existing database"
	}

	db, err := sql.Open("oracle", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	db.SetMaxOpenConns(20)
	var pingErr error
	require.Eventuallyf(t, func() bool {
		pingErr = db.PingContext(ctx)
		return pingErr == nil
	}, 2*time.Minute, 2*time.Second, "pinging the database: %v", pingErr)
	return db, image
}

func lobLateIgnoreORA(err error, codes ...string) error {
	if err == nil {
		return nil
	}
	for _, c := range codes {
		if strings.Contains(err.Error(), c) {
			return nil
		}
	}
	return err
}

// newLobLateEnv prepares the database: supplemental logging, an ASSM
// tablespace, the owning schema and the slow LOB functions.
func newLobLateEnv(t *testing.T) *lobLateEnv {
	t.Helper()
	ctx := t.Context()
	db, image := lobLateConnect(t)
	e := &lobLateEnv{db: db}

	var versionStr string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT version FROM v$instance").Scan(&versionStr))
	e.version, _ = strconv.Atoi(strings.SplitN(versionStr, ".", 2)[0])
	var banner string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT banner FROM v$version WHERE ROWNUM = 1").Scan(&banner))
	var logMode string
	require.NoError(t, db.QueryRowContext(ctx, "SELECT log_mode FROM v$database").Scan(&logMode))
	t.Logf("Oracle under test: image=%s version=%s log_mode=%s banner=%q", image, versionStr, logMode, banner)

	for _, q := range []string{
		"ALTER DATABASE ADD SUPPLEMENTAL LOG DATA",
		"ALTER DATABASE ADD SUPPLEMENTAL LOG DATA (PRIMARY KEY) COLUMNS",
	} {
		_, err := db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}

	// An ASSM tablespace is required for SECUREFILE LOBs.
	var mgmt string
	err := db.QueryRowContext(ctx, "SELECT segment_space_management FROM dba_tablespaces WHERE tablespace_name = 'USERS'").Scan(&mgmt)
	if err == nil && mgmt == "AUTO" {
		e.tbs = "USERS"
	} else {
		var file string
		require.NoError(t, db.QueryRowContext(ctx, "SELECT file_name FROM dba_data_files WHERE tablespace_name = 'SYSAUX' AND ROWNUM = 1").Scan(&file))
		dir := file[:strings.LastIndexAny(file, `/\`)+1]
		e.tbs = "LLR_ASSM"
		_, err := db.ExecContext(ctx, "DROP TABLESPACE LLR_ASSM INCLUDING CONTENTS AND DATAFILES")
		require.NoError(t, lobLateIgnoreORA(err, "ORA-00959"))
		_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLESPACE LLR_ASSM DATAFILE '%sllr_assm01.dbf' SIZE 100M AUTOEXTEND ON NEXT 50M SEGMENT SPACE MANAGEMENT AUTO", dir))
		require.NoError(t, err, "creating the ASSM tablespace")
		t.Cleanup(func() {
			_, _ = db.ExecContext(context.Background(), "DROP TABLESPACE LLR_ASSM INCLUDING CONTENTS AND DATAFILES")
		})
	}

	// Local users in CDB$ROOT need _ORACLE_SCRIPT. It is a session setting, and
	// non-CDB databases reject it.
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	_, _ = conn.ExecContext(ctx, `ALTER SESSION SET "_ORACLE_SCRIPT"=TRUE`)
	_, err = conn.ExecContext(ctx, "DROP USER "+lobLateOwner+" CASCADE")
	require.NoError(t, lobLateIgnoreORA(err, "ORA-01918"))
	// The user is common (every container gets it), so it names no tablespace
	// that only the root has. The tables name theirs.
	_, err = conn.ExecContext(ctx, fmt.Sprintf("CREATE USER %s IDENTIFIED BY llrtest123", lobLateOwner))
	require.NoError(t, err, "creating the schema")
	_, err = conn.ExecContext(ctx, "GRANT UNLIMITED TABLESPACE TO "+lobLateOwner)
	require.NoError(t, err)
	require.NoError(t, err, "creating the schema")
	require.NoError(t, conn.Close())
	t.Cleanup(func() {
		ctx := context.Background()
		conn, err := db.Conn(ctx)
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = conn.ExecContext(ctx, `ALTER SESSION SET "_ORACLE_SCRIPT"=TRUE`)
		_, _ = conn.ExecContext(ctx, "DROP USER "+lobLateOwner+" CASCADE")
	})

	e.createFunctions(t)

	_, err = db.ExecContext(ctx, fmt.Sprintf("CREATE TABLE %s.TICK (N NUMBER)", lobLateOwner))
	require.NoError(t, err)

	_, err = db.ExecContext(ctx, "SELECT MIN(LAST_REDO_CHANGE#) FROM V$THREAD WHERE STATUS = 'OPEN'")
	e.redoCapQ = err == nil

	e.mine, err = db.Conn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = e.mine.Close() })
	return e
}

// createFunctions creates the functions that sleep, then return a LOB. The
// sleep runs while the INSERT ... SELECT evaluates the row, so other
// sessions commit in between.
func (e *lobLateEnv) createFunctions(t *testing.T) {
	t.Helper()
	ctx := t.Context()

	mk := func(sleep string) []string {
		lob := func(name, ret, typ, write string) string {
			return fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s.%s(p_id NUMBER, p_secs NUMBER, p_kb NUMBER) RETURN %s IS
  v %s;
BEGIN
  %s(p_secs);
  DBMS_LOB.CREATETEMPORARY(v, TRUE);
  FOR i IN 1..p_kb LOOP
    %s
  END LOOP;
  RETURN v;
END;`, lobLateOwner, name, ret, typ, sleep, write)
		}
		return []string{
			lob("SLOW_CLOB", "CLOB", "CLOB", "DBMS_LOB.WRITEAPPEND(v, 1000, RPAD(TO_CHAR(p_id), 1000, 'x'));"),
			lob("SLOW_NCLOB", "NCLOB", "NCLOB", "DBMS_LOB.WRITEAPPEND(v, 1000, TO_NCHAR(RPAD(TO_CHAR(p_id), 1000, 'x')));"),
			lob("SLOW_BLOB", "BLOB", "BLOB", "DBMS_LOB.WRITEAPPEND(v, 500, UTL_RAW.CAST_TO_RAW(RPAD(TO_CHAR(p_id), 500, 'x')));"),
			fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s.SLOW_VC(p_id NUMBER, p_secs NUMBER) RETURN VARCHAR2 IS
BEGIN
  %s(p_secs);
  RETURN RPAD(TO_CHAR(p_id), 3000, 'x');
END;`, lobLateOwner, sleep),
		}
	}

	// DBMS_SESSION.SLEEP is new in 18c. Before that DBMS_LOCK.SLEEP does it, if
	// the schema may use it (11g XE does not allow it).
	// As a last resort, a procedure that spins on the clock.
	for _, sleep := range []string{"DBMS_SESSION.SLEEP", "DBMS_LOCK.SLEEP", lobLateOwner + ".BUSY_SLEEP"} {
		if sleep == "DBMS_LOCK.SLEEP" {
			_, _ = e.db.ExecContext(ctx, "GRANT EXECUTE ON SYS.DBMS_LOCK TO "+lobLateOwner)
		}
		if strings.HasSuffix(sleep, ".BUSY_SLEEP") {
			_, err := e.db.ExecContext(ctx, fmt.Sprintf(`CREATE OR REPLACE PROCEDURE %s(p_secs NUMBER) IS
  t0 TIMESTAMP := SYSTIMESTAMP;
BEGIN
  LOOP
    EXIT WHEN EXTRACT(SECOND FROM (SYSTIMESTAMP - t0)) + 60 * EXTRACT(MINUTE FROM (SYSTIMESTAMP - t0)) >= p_secs;
  END LOOP;
END;`, sleep))
			require.NoError(t, err)
		}
		ok := true
		for _, q := range mk(sleep) {
			if _, err := e.db.ExecContext(ctx, q); err != nil {
				t.Logf("creating a function with %s failed: %v", sleep, err)
				ok = false
				break
			}
		}
		if ok {
			// A function with a compile error is created anyway. Re-creating
			// all of them cleared the errors of the previous attempt.
			var nerr int
			require.NoError(t, e.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM dba_errors WHERE owner = :1", lobLateOwner).Scan(&nerr))
			if nerr > 0 {
				rs, err := e.db.QueryContext(ctx, "SELECT name, line, text FROM dba_errors WHERE owner = :1 ORDER BY name, sequence", lobLateOwner)
				require.NoError(t, err)
				for rs.Next() {
					var name, text string
					var line int
					require.NoError(t, rs.Scan(&name, &line, &text))
					t.Logf("compile error with %s: %s line %d: %s", sleep, name, line, text)
				}
				require.NoError(t, rs.Err())
				require.NoError(t, rs.Close())
				ok = false
			}
		}
		if ok {
			e.sleepFn = sleep
			break
		}
	}
	require.NotEmpty(t, e.sleepFn, "no usable SLEEP procedure")

	// XMLTYPE needs XDB, which some images lack.
	_, err := e.db.ExecContext(ctx, fmt.Sprintf(`CREATE OR REPLACE FUNCTION %s.SLOW_XML(p_id NUMBER, p_secs NUMBER) RETURN XMLTYPE IS
BEGIN
  %s(p_secs);
  RETURN XMLTYPE('<r><v>' || RPAD(TO_CHAR(p_id), 6000, 'x') || '</v></r>');
END;`, lobLateOwner, e.sleepFn))
	e.hasXML = err == nil
	if err != nil {
		t.Logf("XMLTYPE is unavailable: %v", err)
	}
	t.Logf("slow functions use %s, tablespace %s, V$THREAD.LAST_REDO_CHANGE# available: %v", e.sleepFn, e.tbs, e.redoCapQ)
}

func (e *lobLateEnv) currentSCN(ctx context.Context) (uint64, error) {
	var scn uint64
	err := e.db.QueryRowContext(ctx, "SELECT CURRENT_SCN FROM V$DATABASE").Scan(&scn)
	return scn, err
}

// waitRedoFlushed waits until the redo up to scn is in the online logs.
func (e *lobLateEnv) waitRedoFlushed(ctx context.Context, scn uint64) {
	if !e.redoCapQ {
		time.Sleep(8 * time.Second)
		return
	}
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var written uint64
		if err := e.db.QueryRowContext(ctx, "SELECT MIN(LAST_REDO_CHANGE#) FROM V$THREAD WHERE STATUS = 'OPEN'").Scan(&written); err == nil && written > scn {
			return
		}
		time.Sleep(500 * time.Millisecond)
	}
}

// session opens a LogMiner session like the connector does, runs the
// V$LOGMNR_CONTENTS query for one table and ends the session. Rows of
// transaction control are limited to those of xid, so there are none if it is
// empty.
func (e *lobLateEnv) session(ctx context.Context, table, xid string, start, end, after uint64) ([]lobLateRow, error) {
	// A log switch between choosing the files and starting the session can
	// leave a file missing (ORA-01291), as in the connector. Choose again.
	var rows []lobLateRow
	var err error
	for range 5 {
		if rows, err = e.sessionOnce(ctx, table, xid, start, end, after); err == nil || !strings.Contains(err.Error(), "ORA-01291") {
			break
		}
		time.Sleep(2 * time.Second)
	}
	return rows, err
}

func (e *lobLateEnv) sessionOnce(ctx context.Context, table, xid string, start, end, after uint64) ([]lobLateRow, error) {
	collector := logminer.NewLogFileCollector()
	defer collector.Close()
	files, err := collector.GetLogsBySCNRange(ctx, e.mine, start, end)
	if err != nil {
		return nil, err
	}
	if len(files) == 0 {
		return nil, fmt.Errorf("no log files for SCN range [%d, %d]", start, end)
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
		var desc []string
		for _, f := range files {
			desc = append(desc, fmt.Sprintf("%s seq=%d [%d,%d) %s %s", f.FileName, f.Sequence, f.FirstSCN, f.NextSCN, f.Type, f.Status))
		}
		return nil, fmt.Errorf("starting logminer [%d, %d] with files %v: %w", start, end, desc, err)
	}
	defer func() {
		_, _ = e.mine.ExecContext(context.Background(), "BEGIN SYS.DBMS_LOGMNR.END_LOGMNR(); END;")
	}()

	rs, err := e.mine.QueryContext(ctx, `SELECT SCN, OPERATION_CODE, NVL(TABLE_NAME, ' '), NVL(CSF, 0), RAWTOHEX(XID), SUBSTR(SQL_REDO, 1, 400)
FROM V$LOGMNR_CONTENTS
WHERE SCN > :1 AND SCN <= :2
AND (OPERATION_CODE IN (6, 7, 36) OR (OPERATION_CODE IN (1, 2, 3, 9, 10, 11) AND SEG_OWNER = :3 AND TABLE_NAME = :4))
ORDER BY SCN, RS_ID, SSN`, after, end, lobLateOwner, strings.ToUpper(table))
	if err != nil {
		return nil, fmt.Errorf("querying V$LOGMNR_CONTENTS: %w", err)
	}
	defer rs.Close()
	var rows []lobLateRow
	for rs.Next() {
		var r lobLateRow
		var redo sql.NullString
		if err := rs.Scan(&r.scn, &r.op, &r.table, &r.csf, &r.xid, &redo); err != nil {
			return nil, err
		}
		r.redo = redo.String
		if (r.op == 6 || r.op == 7 || r.op == 36) && r.xid != xid {
			continue
		}
		rows = append(rows, r)
	}
	return rows, rs.Err()
}

// lobLateRowInfo describes the DML record of one primary key and its LOB redo.
type lobLateRowInfo struct {
	id      int
	s       uint64   // SCN of the DML record
	lobSCNs []uint64 // SCNs of all LOB redo records of the row
}

// l is the SCN of the first LOB redo record.
func (ri lobLateRowInfo) l() uint64 {
	if len(ri.lobSCNs) == 0 {
		return 0
	}
	return slices.Min(ri.lobSCNs)
}

func (ri lobLateRowInfo) usable() bool { return ri.l() > ri.s && ri.s > 0 }

// lobLateAnalyse extracts the DML record (op) and LOB redo of each primary key
// from the rows of one wide session. LOB_WRITE and LOB_TRIM rows belong to
// the key of the closest preceding DML or SEL_LOB_LOCATOR row.
func lobLateAnalyse(rows []lobLateRow, dmlOp int) map[int]*lobLateRowInfo {
	out := map[int]*lobLateRowInfo{}
	get := func(id int) *lobLateRowInfo {
		if out[id] == nil {
			out[id] = &lobLateRowInfo{id: id}
		}
		return out[id]
	}
	cur := 0
	var prev *lobLateRow
	for i := range rows {
		r := rows[i]
		continuation := prev != nil && prev.csf == 1 && prev.scn == r.scn && prev.op == r.op
		prev = &rows[i]
		if continuation {
			continue
		}
		switch r.op {
		case dmlOp:
			if id, ok := lobLateID(r.redo); ok {
				cur = id
				if ri := get(id); ri.s == 0 {
					ri.s = r.scn
				}
			}
		case lobLateOpSelLOB:
			if id, ok := lobLateID(r.redo); ok {
				cur = id
				get(id).lobSCNs = append(get(id).lobSCNs, r.scn)
			}
		case 10, 11:
			if cur != 0 {
				get(cur).lobSCNs = append(get(cur).lobSCNs, r.scn)
			}
		}
	}
	return out
}

func altNote(alt bool) string {
	if alt {
		return " (alternative: query SCN > start, not > P)"
	}
	return ""
}

// lobLateDML lists the DML records of rows as key@SCN.
func lobLateDML(rows []lobLateRow, op int) string {
	var out []string
	for _, r := range rows {
		if r.op != op {
			continue
		}
		id, _ := lobLateID(r.redo)
		out = append(out, fmt.Sprintf("%d@%d", id, r.scn))
	}
	return "[" + strings.Join(out, " ") + "]"
}

// find returns the DML rows of id in rows, and the SCNs they were returned at.
func lobLateFind(rows []lobLateRow, op, id int) []uint64 {
	var scns []uint64
	for _, r := range rows {
		if r.op != op {
			continue
		}
		if got, ok := lobLateID(r.redo); ok && got == id {
			scns = append(scns, r.scn)
		}
	}
	return scns
}

// lobLateVariant is one table layout and the statement that fills it.
type lobLateVariant struct {
	name string
	// ddl are the CREATE TABLE statements to try, in order. %[1]s is the table
	// and %[2]s the tablespace.
	ddl []string
	// seed is run and committed before the statement, if not empty.
	seed string
	// stmt is the statement that produces the gap. %[1]s is the table.
	stmt string
	// dmlOp is the operation code of the row DML record: 1 INSERT, 3 UPDATE.
	dmlOp int
	// rows is the number of primary keys the statement writes.
	rows int
	// control marks a table with no LOB column.
	control bool
	// noLOBRedoOK marks a column type for which LogMiner may not log any LOB
	// redo. The variant is then skipped, with what LogMiner returned.
	noLOBRedoOK bool
	// both runs the variant with the transaction committed and left open. Other
	// variants run only with it left open, the connector's case.
	both  bool
	needs func(*lobLateEnv) string // returns a skip reason, if any
}

const lobLateRows = 3

func lobLateVariants() []lobLateVariant {
	clobDDL := func(kind string) []string {
		return []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, C CLOB) LOB (C) STORE AS ` + kind + ` (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`}
	}
	ins := func(fn string, kb int) string {
		return fmt.Sprintf("INSERT INTO %%[1]s SELECT LEVEL, %s(LEVEL, 3, %d) FROM DUAL CONNECT BY LEVEL <= %d", fn, kb, lobLateRows)
	}
	return []lobLateVariant{
		{name: "clob-securefile-no-inrow", ddl: clobDDL("SECUREFILE"), stmt: ins("SLOW_CLOB", 4), dmlOp: 1, rows: lobLateRows, both: true},
		{name: "clob-basicfile-no-inrow", ddl: clobDDL("BASICFILE"), stmt: ins("SLOW_CLOB", 4), dmlOp: 1, rows: lobLateRows, both: true},
		{name: "clob-default-storage-8kb", ddl: []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, C CLOB) TABLESPACE %[2]s`}, stmt: ins("SLOW_CLOB", 8), dmlOp: 1, rows: lobLateRows},
		{name: "blob", ddl: []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, B BLOB) LOB (B) STORE AS (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`}, stmt: ins("SLOW_BLOB", 8), dmlOp: 1, rows: lobLateRows},
		{name: "nclob", ddl: []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, C NCLOB) LOB (C) STORE AS (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`}, stmt: ins("SLOW_NCLOB", 4), dmlOp: 1, rows: lobLateRows},
		{
			name: "clob-update",
			// An UPDATE of the LOB column alone logs no UPDATE record, only
			// LOB redo, so the statement also changes N.
			ddl:   []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, N NUMBER, C CLOB) LOB (C) STORE AS SECUREFILE (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`},
			seed:  "INSERT INTO %[1]s SELECT LEVEL, 0, TO_CLOB('init') FROM DUAL CONNECT BY LEVEL <= 3",
			stmt:  "UPDATE %[1]s SET N = 1, C = SLOW_CLOB(ID, 3, 4)",
			dmlOp: 3, rows: lobLateRows,
		},
		{name: "clob-large-single-row", ddl: clobDDL("SECUREFILE"), stmt: "INSERT INTO %[1]s VALUES (1, SLOW_CLOB(1, 3, 3000))", dmlOp: 1, rows: 1},
		{
			name: "xmltype",
			ddl: []string{
				`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, X XMLTYPE) XMLTYPE COLUMN X STORE AS CLOB (DISABLE STORAGE IN ROW TABLESPACE %[2]s)`,
				`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, X XMLTYPE) TABLESPACE %[2]s`,
			},
			stmt: "INSERT INTO %[1]s SELECT LEVEL, SLOW_XML(LEVEL, 3) FROM DUAL CONNECT BY LEVEL <= 3", dmlOp: 1, rows: lobLateRows, noLOBRedoOK: true,
			needs: func(e *lobLateEnv) string {
				if !e.hasXML {
					return "XMLTYPE is not available in this image"
				}
				return ""
			},
		},
		{name: "control-varchar2", ddl: []string{`CREATE TABLE %[1]s (ID NUMBER PRIMARY KEY, V VARCHAR2(4000)) TABLESPACE %[2]s`}, stmt: "INSERT INTO %[1]s SELECT LEVEL, SLOW_VC(LEVEL, 3) FROM DUAL CONNECT BY LEVEL <= 3", dmlOp: 1, rows: lobLateRows, control: true},
	}
}

// TestIntegrationOracleDBLogMinerLOBLateRow establishes, per LOB variant, what
// LogMiner returns for a row whose LOB redo is written after its DML record.
// See the comment at the top of this file for the cases (A) to (D).
func TestIntegrationOracleDBLogMinerLOBLateRow(t *testing.T) {
	integration.CheckSkip(t)
	// Not parallel: the test starts its own database and relies on the SCN
	// advancing while a statement sleeps.

	e := newLobLateEnv(t)
	for _, v := range lobLateVariants() {
		modes := []bool{false}
		if v.both {
			modes = []bool{false, true}
		}
		for _, commit := range modes {
			name := v.name + "-open"
			if commit {
				name = v.name + "-committed"
			}
			t.Run(name, func(t *testing.T) { e.runVariant(t, v, commit, name) })
		}
	}
}

// lobLateGen is the outcome of one generation attempt.
type lobLateGen struct {
	table    string
	start    uint64 // SCN before the statement
	end      uint64 // SCN after the redo was flushed
	xid      string
	wide     []lobLateRow
	rows     map[int]*lobLateRowInfo
	rollback func()
}

func (e *lobLateEnv) generate(t *testing.T, v lobLateVariant, commit bool) (*lobLateGen, error) {
	ctx := t.Context()
	e.seq++
	table := fmt.Sprintf("T%d", e.seq)
	full := lobLateOwner + "." + table

	var createErr error
	for _, ddl := range v.ddl {
		if _, createErr = e.db.ExecContext(ctx, fmt.Sprintf(ddl, full, e.tbs)); createErr == nil {
			break
		}
	}
	if createErr != nil {
		return nil, fmt.Errorf("creating table: %w", createErr)
	}
	if _, err := e.db.ExecContext(ctx, "ALTER TABLE "+full+" ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS"); err != nil {
		return nil, fmt.Errorf("supplemental logging: %w", err)
	}

	// The functions are in the schema of the table.
	qualify := func(s string) string {
		for _, fn := range []string{"SLOW_CLOB", "SLOW_NCLOB", "SLOW_BLOB", "SLOW_VC", "SLOW_XML"} {
			s = strings.ReplaceAll(s, fn+"(", lobLateOwner+"."+fn+"(")
		}
		return s
	}

	if v.seed != "" {
		if _, err := e.db.ExecContext(ctx, fmt.Sprintf(qualify(v.seed), full)); err != nil {
			return nil, fmt.Errorf("seeding: %w", err)
		}
		if _, err := e.db.ExecContext(ctx, "COMMIT"); err != nil {
			return nil, err
		}
	}
	start, err := e.currentSCN(ctx)
	if err != nil {
		return nil, err
	}

	// Ticker: tiny commits on another table, so the SCN advances while the
	// statement runs.
	tickCtx, stopTick := context.WithCancel(ctx)
	var tickWG sync.WaitGroup
	tickWG.Go(func() {
		for tickCtx.Err() == nil {
			// Not tickCtx: cancelling a running statement breaks the connection
			// for its next user.
			_, _ = e.db.ExecContext(context.Background(), fmt.Sprintf("INSERT INTO %s.TICK VALUES (1)", lobLateOwner))
			_, _ = e.db.ExecContext(context.Background(), "COMMIT")
			time.Sleep(20 * time.Millisecond)
		}
	})

	conn, err := e.db.Conn(ctx)
	if err != nil {
		stopTick()
		tickWG.Wait()
		return nil, err
	}
	// The transaction does not use t.Context(): when that is cancelled the
	// driver breaks the connection, and its next user gets ORA-01013.
	txCtx := context.Background()
	tx, err := conn.BeginTx(txCtx, nil)
	if err != nil {
		stopTick()
		tickWG.Wait()
		_ = conn.Close()
		return nil, err
	}
	rollback := func() {
		_ = tx.Rollback()
		_ = conn.Close()
	}
	_, err = tx.ExecContext(txCtx, fmt.Sprintf(qualify(v.stmt), full))
	stopTick()
	tickWG.Wait()
	if err != nil {
		rollback()
		return nil, fmt.Errorf("running the statement: %w", err)
	}
	if commit {
		if err := tx.Commit(); err != nil {
			rollback()
			return nil, err
		}
		rollback = func() { _ = conn.Close() }
	}

	cur, err := e.currentSCN(ctx)
	if err != nil {
		rollback()
		return nil, err
	}
	e.waitRedoFlushed(ctx, cur)

	g := &lobLateGen{table: table, start: start, end: cur, rollback: rollback}
	for range 3 {
		if g.wide, err = e.session(ctx, table, "", start, cur, start); err != nil {
			rollback()
			return nil, err
		}
		g.rows = lobLateAnalyse(g.wide, v.dmlOp)
		complete := len(g.rows) >= v.rows
		for _, ri := range g.rows {
			complete = complete && (v.control || v.noLOBRedoOK || len(ri.lobSCNs) > 0)
		}
		if complete {
			break
		}
		t.Logf("wide session is incomplete (%d keys), waiting for the redo to be flushed", len(g.rows))
		time.Sleep(5 * time.Second)
	}
	for _, r := range g.wide {
		if r.op == v.dmlOp && r.xid != "" {
			g.xid = r.xid
			break
		}
	}
	return g, nil
}

// lobLateTestPoints returns the positions P in [s, l-1] to test: s, the
// midpoint and l-1.
func lobLateTestPoints(s, l uint64) []uint64 {
	ps := []uint64{s}
	if mid := s + (l-s)/2; mid > s && mid < l-1 {
		ps = append(ps, mid)
	}
	if l-1 > s {
		ps = append(ps, l-1)
	}
	return ps
}

func (e *lobLateEnv) runVariant(t *testing.T, v lobLateVariant, commit bool, name string) {
	if v.needs != nil {
		if reason := v.needs(e); reason != "" {
			t.Skip(reason)
		}
	}
	ctx := t.Context()

	var g *lobLateGen
	var usable []*lobLateRowInfo
	for attempt := 1; attempt <= 3; attempt++ {
		var err error
		g, err = e.generate(t, v, commit)
		if err != nil {
			if v.name == "xmltype" || strings.Contains(err.Error(), "ORA-43853") || strings.Contains(err.Error(), "ORA-02236") || strings.Contains(err.Error(), "ORA-00439") {
				t.Skipf("variant not supported by this database: %v", err)
			}
			require.NoError(t, err)
		}
		t.Cleanup(g.rollback)

		usable = usable[:0]
		for _, id := range sortedKeys(g.rows) {
			ri := g.rows[id]
			if (v.control && ri.s > 0) || ri.usable() {
				usable = append(usable, ri)
			}
		}
		if len(usable) > 0 {
			break
		}
		if v.noLOBRedoOK && len(g.rows) >= v.rows {
			noLOB := true
			for _, ri := range g.rows {
				noLOB = noLOB && len(ri.lobSCNs) == 0
			}
			if noLOB {
				t.Skipf("LogMiner logged no LOB redo for %s, only the DML records, so no record can be withheld. Rows:%s", v.name, dumpLobLateRows(g.wide))
			}
		}
		t.Logf("attempt %d: no row has a gap between its DML record and its LOB redo, wide session:%s", attempt, dumpLobLateRows(g.wide))
	}
	require.NotEmptyf(t, usable, "no row with s < l after 3 attempts, so nothing was tested. Wide session rows:%s", dumpLobLateRows(g.wide))

	// Test the first usable row and the one with the widest gap.
	picked := []*lobLateRowInfo{usable[0]}
	widest := usable[0]
	for _, ri := range usable {
		if ri.l()-ri.s > widest.l()-widest.s {
			widest = ri
		}
	}
	if widest != usable[0] {
		picked = append(picked, widest)
	}

	// (B), shared: a session over the whole range returns each row at s.
	bRows, err := e.session(ctx, g.table, g.xid, g.start, g.end, g.start)
	require.NoError(t, err)

	for _, ri := range picked {
		e.characterise(t, v, name, g, ri, bRows)
	}
}

func sortedKeys(m map[int]*lobLateRowInfo) []int {
	keys := make([]int, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func (e *lobLateEnv) characterise(t *testing.T, v lobLateVariant, name string, g *lobLateGen, ri *lobLateRowInfo, bRows []lobLateRow) {
	ctx := t.Context()
	id, s, l := ri.id, ri.s, ri.l()
	if v.control {
		l = s + 1 // there is no LOB redo; any session that ends at or after s covers the row
	}
	lastLOB := uint64(0)
	if len(ri.lobSCNs) > 0 {
		lastLOB = slices.Max(ri.lobSCNs)
	}

	// check records a failed expectation together with the rows behind it.
	check := func(ok bool, rows []lobLateRow, format string, args ...any) {
		t.Helper()
		msg := fmt.Sprintf(format, args...)
		if !assert.True(t, ok, msg) {
			t.Logf("rows of the session behind %q:%s", msg, dumpLobLateRows(rows))
		}
	}

	// (A) withheld: end in [s, l).
	aEnd := l - 1
	if v.control {
		aEnd = s
	}
	aRows, err := e.session(ctx, g.table, g.xid, g.start, aEnd, g.start)
	require.NoError(t, err)
	aScns := lobLateFind(aRows, v.dmlOp, id)
	aStart := false
	for _, r := range aRows {
		aStart = aStart || r.op == 6
	}

	// (B) original SCN.
	bScns := lobLateFind(bRows, v.dmlOp, id)

	// (C) re-emission, with the connector's STARTSCN = P and SCN > P.
	type cRes struct {
		p     uint64 // the position: the session starts at p and queries SCN > p, unless start is set
		start uint64
		end   uint64
		scns  []uint64
		rows  []lobLateRow
	}
	var cs []cRes
	runC := func(p, end uint64) cRes {
		rows, err := e.session(ctx, g.table, g.xid, p, end, p)
		require.NoError(t, err)
		return cRes{p: p, start: p, end: end, scns: lobLateFind(rows, v.dmlOp, id), rows: rows}
	}
	points := lobLateTestPoints(s, l)
	for _, p := range points {
		cs = append(cs, runC(p, g.end))
	}
	// r is the SCN the row is re-emitted at, seen from a session that starts
	// at l-1. Positions in [l, r) are tested too, as the row may still be
	// withheld there, and so are windows that end before r.
	var r uint64
	for _, scn := range cs[len(cs)-1].scns {
		if scn > cs[len(cs)-1].p && (r == 0 || scn < r) {
			r = scn
		}
	}
	var extra []cRes // recorded, not asserted
	if !v.control && r > l {
		mid := points[len(points)/2]
		cs = append(cs, runC(l, g.end))
		if r-1 > l {
			cs = append(cs, runC(r-1, g.end))
		}
		extra = append(extra, runC(mid, l), runC(mid, r-1), runC(mid, r))
	}
	if !v.control {
		// Alternative for P=s: start one SCN earlier, query SCN > s-1.
		rows, err := e.session(ctx, g.table, g.xid, s-1, g.end, s-1)
		require.NoError(t, err)
		extra = append(extra, cRes{p: s, start: s - 1, end: g.end, scns: lobLateFind(rows, v.dmlOp, id), rows: rows})
	}

	// (C1) what the connector does: start one past the position,
	// STARTSCN = P+1, and still query SCN > P.
	var c1 []cRes
	if !v.control {
		c1Points := slices.Clone(points)
		if r > l {
			c1Points = append(c1Points, l, r-1)
		}
		for _, p := range c1Points {
			rows, err := e.session(ctx, g.table, g.xid, p+1, g.end, p)
			require.NoError(t, err)
			c1 = append(c1, cRes{p: p, start: p + 1, end: g.end, scns: lobLateFind(rows, v.dmlOp, id), rows: rows})
		}
	}

	// (D) a session that started before s, with the query predicate SCN > P.
	dP := points[len(points)/2]
	dRows, err := e.session(ctx, g.table, g.xid, s-1, g.end, dP)
	require.NoError(t, err)
	dScns := lobLateFind(dRows, v.dmlOp, id)

	var cSummary []string
	for _, c := range append(slices.Clone(cs), extra...) {
		cSummary = append(cSummary, fmt.Sprintf("start=%d(s%+d,l%+d),end=%d(l%+d):key%d%v all_dml=%s", c.start, int64(c.start)-int64(s), int64(c.start)-int64(l), c.end, int64(c.end)-int64(l), id, c.scns, lobLateDML(c.rows, v.dmlOp))+altNote(c.start != c.p))
	}
	var c1Summary []string
	for _, c := range c1 {
		c1Summary = append(c1Summary, fmt.Sprintf("P=%d(s%+d,l%+d):key%d%v", c.p, int64(c.p)-int64(s), int64(c.p)-int64(l), id, c.scns))
	}
	t.Logf("SUMMARY-C1 %s key=%d connector style, STARTSCN=P+1 and SCN > P: %s", name, id, strings.Join(c1Summary, " "))
	t.Logf("SUMMARY %s key=%d s=%d l=%d r=%d (gap %d) last_lob=%d lob_records=%d | A(end=%d) rows=%v start_row=%v | B=%v | C %s | D(P=%d) rows=%v",
		name, id, s, l, r, l-s, lastLOB, len(ri.lobSCNs), aEnd, aScns, aStart, bScns, strings.Join(cSummary, " "), dP, dScns)

	if v.control {
		e.compareStartOffByOne(t, g)
		check(len(aScns) == 1, aRows, "control: the row must not be withheld by a session that ends at s=%d, got %v", s, aScns)
		check(len(bScns) == 1 && bScns[0] == s, bRows, "control: want the row at s=%d, got %v", s, bScns)
		return
	}
	check(len(aScns) == 0, aRows, "(A) a session ending at %d < l=%d must withhold the row, got %v", aEnd, l, aScns)
	check(len(bScns) == 1 && bScns[0] == s, bRows, "(B) a session ending after l must return the row at s=%d, got %v", s, bScns)
	for _, c := range cs {
		ok := false
		for _, scn := range c.scns {
			ok = ok || scn > c.p
		}
		if c.p == s {
			// (C0) hazard: STARTSCN = P = s returns the row at s, which
			// SCN > P drops, and it is not re-emitted. This is why the
			// connector starts the session at P+1.
			check(!ok, c.rows, "(C0) a session starting at P=s=%d queried with SCN > P is expected to lose the row, got %v", s, c.scns)
			continue
		}
		check(ok, c.rows, "(C) a session starting at P=%d (s%+d, l=%d) with end=%d must return the row at an SCN > P, got %v", c.p, int64(c.p)-int64(s), l, c.end, c.scns)
	}
	for _, c := range c1 {
		ok := false
		for _, scn := range c.scns {
			ok = ok || scn > c.p
		}
		check(ok, c.rows, "(C1) a session starting at P+1=%d (P=%d, s%+d, l=%d) queried with SCN > P must return the row at an SCN > P, got %v", c.start, c.p, int64(c.p)-int64(s), l, c.scns)
	}
	check(len(dScns) == 0, dRows, "(D) a session starting at s-1 queried with SCN > %d is expected to lose the row (it is at s=%d), got %v", dP, s, dScns)
}

// compareStartOffByOne checks, on a table without LOBs, that a session that
// starts at P+1 and queries SCN > P returns exactly the DML rows of a session
// that starts at P and queries SCN > P. The table has several rows written by
// separate commits, and each row SCN s with P in {s-1, s, s+1} is compared.
func (e *lobLateEnv) compareStartOffByOne(t *testing.T, g *lobLateGen) {
	t.Helper()
	ctx := t.Context()
	// Ordinary DML at distinct SCNs: autocommitted single-row inserts, with
	// commits of another table in between.
	table := lobLateOwner + "." + g.table
	from, err := e.currentSCN(ctx)
	require.NoError(t, err)
	for i := range 6 {
		_, err := e.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s VALUES (%d, 'x')", table, 100+i))
		require.NoError(t, err)
		_, err = e.db.ExecContext(ctx, "COMMIT")
		require.NoError(t, err)
		_, err = e.db.ExecContext(ctx, fmt.Sprintf("INSERT INTO %s.TICK VALUES (1)", lobLateOwner))
		require.NoError(t, err)
		_, err = e.db.ExecContext(ctx, "COMMIT")
		require.NoError(t, err)
	}
	to, err := e.currentSCN(ctx)
	require.NoError(t, err)
	e.waitRedoFlushed(ctx, to)
	g.end = to
	wide, err := e.session(ctx, g.table, "", from, to, from)
	require.NoError(t, err)
	var ps []uint64
	ps = append(ps, from)
	for _, r := range wide {
		if r.op == 1 {
			ps = append(ps, r.scn-1, r.scn, r.scn+1)
		}
	}
	slices.Sort(ps)
	ps = slices.Compact(ps)
	nonEmpty := false
	var report []string
	for _, p := range ps {
		same, err := e.session(ctx, g.table, g.xid, p, g.end, p)
		require.NoError(t, err)
		plus, err := e.session(ctx, g.table, g.xid, p+1, g.end, p)
		require.NoError(t, err)
		a, b := lobLateDML(same, 1), lobLateDML(plus, 1)
		nonEmpty = nonEmpty || a != "[]"
		report = append(report, fmt.Sprintf("P=%d: start=P %s start=P+1 %s", p, a, b))
		if !assert.Equal(t, a, b, "control: STARTSCN=P+1 and STARTSCN=P with SCN > %d must return the same rows", p) {
			t.Logf("start=P rows:%s\nstart=P+1 rows:%s", dumpLobLateRows(same), dumpLobLateRows(plus))
		}
	}
	assert.True(t, nonEmpty, "control: no position returned any row, so the comparison proves nothing")
	t.Logf("SUMMARY-CONTROL-OFFBYONE %s", strings.Join(report, " | "))
}
