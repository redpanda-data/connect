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
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// This file holds the fakes the open transaction replay tests share: a log
// recorder, and a scripted LogMiner that miningCycle runs against.

// newMinerWithCache builds a miner over cache without a database, for tests
// that call planLOBReplay and processRedoEvent directly.
func newMinerWithCache(t *testing.T, cache TransactionCache, lobEnabled bool) (*LogMiner, *publisherStub, TransactionCache) {
	t.Helper()
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = lobEnabled
	lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}
	return lm, pub, cache
}

type logRecord struct {
	level slog.Level
	msg   string
}

// logRecorder is a slog handler that keeps every record at any level.
type logRecorder struct {
	mu   sync.Mutex
	recs []logRecord
}

func (*logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.recs = append(l.recs, logRecord{level: r.Level, msg: r.Message})
	return nil
}

func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }
func (l *logRecorder) WithGroup(string) slog.Handler      { return l }

func (l *logRecorder) logger() *service.Logger { return service.NewLoggerFromSlog(slog.New(l)) }

// lines returns the messages at level that contain substr.
func (l *logRecorder) lines(level slog.Level, substr string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []string
	for _, r := range l.recs {
		if r.level == level && strings.Contains(r.msg, substr) {
			out = append(out, r.msg)
		}
	}
	return out
}

// cycleLines returns the per-cycle replay summaries, in order.
func (l *logRecorder) cycleLines() []string { return l.lines(slog.LevelDebug, "replay cycle:") }

// discardWarnings returns the warnings about transactions discarded for their
// age, in order.
func (l *logRecorder) discardWarnings() []string {
	return l.lines(slog.LevelWarn, "It is discarded")
}

// t0 is the redo time of the scripted rows unless a row says otherwise.
var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// Transaction IDs of the scripted redo. They have to be of the form
// USN.SLOT.SEQ, as they travel as RAW(8) XIDs.
const (
	xidT = "1.1.1"
	xidU = "1.1.2"
	xidV = "1.1.3"
	xidW = "1.1.4"
)

// scriptRow is one row of the scripted V$LOGMNR_CONTENTS.
type scriptRow struct {
	scn  uint64
	op   int64
	xid  string
	sql  string
	ts   time.Time
	hide int // the row is served from this contents query on (1 based); 0 serves it always
	// end, if set, is the SCN of the COMMIT or ROLLBACK of the transaction. A
	// query that reaches it is served the row in spite of hide: no redo of the
	// row comes after it, so LogMiner has no reason to withhold it.
	end uint64
	// gone makes the row disappear: it is not served from this contents query
	// on (1 based). 0 serves it always.
	gone int
	// hasRS makes the row carry rs (RS_ID) and ssn (SSN); otherwise both are NULL.
	hasRS bool
	rs    string
	ssn   int64
	// misread makes a query that starts after the START of the transaction get
	// a ROLLBACK with only the undo slot in the XID instead of this row. Oracle
	// does this to the first change after a ROLLBACK TO SAVEPOINT, if the
	// session starts at the SCN of that undo.
	misread bool
}

const (
	opInsertCode   = 1
	opStartCode    = 6
	opCommitCode   = 7
	opRollbackCode = 36
	opLocatorCode  = 9
	opLobWriteCode = 10
)

// defaultRowTime keeps ages tiny unless a test sets the redo time of a row.
func defaultRowTime(scn uint64) time.Time { return t0.Add(time.Duration(scn) * time.Millisecond) }

func rowStart(scn uint64, xid string) scriptRow {
	return scriptRow{scn: scn, op: opStartCode, xid: xid, ts: defaultRowTime(scn)}
}

func rowCommit(scn uint64, xid string) scriptRow {
	return scriptRow{scn: scn, op: opCommitCode, xid: xid, ts: defaultRowTime(scn)}
}

func rowRollback(scn uint64, xid string) scriptRow {
	return scriptRow{scn: scn, op: opRollbackCode, xid: xid, ts: defaultRowTime(scn)}
}

func rowInsert(scn uint64, xid, id string) scriptRow {
	return scriptRow{
		scn: scn, op: opInsertCode, xid: xid, ts: defaultRowTime(scn),
		sql: fmt.Sprintf(`insert into "S"."T"("ID") values ('%s');`, id),
	}
}

func rowLOBInsert(scn uint64, xid string) scriptRow {
	return scriptRow{
		scn: scn, op: opInsertCode, xid: xid, ts: defaultRowTime(scn),
		sql: `insert into "S"."T"("ID","DOC") values ('42',EMPTY_CLOB());`,
	}
}

func rowLocator(scn uint64, xid string) scriptRow {
	return scriptRow{
		scn: scn, op: opLocatorCode, xid: xid, ts: defaultRowTime(scn),
		sql: `declare lob_1 clob; begin select "DOC" into lob_1 from "S"."T" where "ID" = '42';`,
	}
}

func rowLobWrite(scn uint64, xid, data string, offset int) scriptRow {
	return scriptRow{
		scn: scn, op: opLobWriteCode, xid: xid, ts: defaultRowTime(scn),
		sql: fmt.Sprintf(" buf_c := '%s';\n  dbms_lob.write(loc_c, %d, %d, buf_c);", data, len(data), offset),
	}
}

// at sets the redo time of the row, relative to t0.
func (r scriptRow) at(d time.Duration) scriptRow {
	r.ts = t0.Add(d)
	return r
}

// withheldUntil makes LogMiner withhold the row until the nth contents query.
func (r scriptRow) withheldUntil(call int) scriptRow {
	r.hide = call
	return r
}

// of returns row with the end of r, for rows that are withheld up to it.
func (r scriptRow) of(row scriptRow) scriptRow {
	row.end = r.end
	return row
}

// misreadMidway makes the row a ROLLBACK to a query without the START.
func (r scriptRow) misreadMidway() scriptRow {
	r.misread = true
	return r
}

// withRS gives the row an RS_ID and an SSN.
func (r scriptRow) withRS(rs string, ssn int64) scriptRow {
	r.hasRS, r.rs, r.ssn = true, rs, ssn
	return r
}

// vanishingFrom makes LogMiner stop returning the row from the nth contents
// query on.
func (r scriptRow) vanishingFrom(call int) scriptRow {
	r.gone = call
	return r
}

// queryCall is what the scripted LogMiner saw and served for one contents
// query.
type queryCall struct {
	lo, hi    uint64
	filtered  bool
	processed uint64
	served    []scriptRow
}

func (q queryCall) servedSCNs() []uint64 {
	out := make([]uint64, len(q.served))
	for i, r := range q.served {
		out[i] = r.scn
	}
	return out
}

// queryFault makes a contents query fail after serving some rows.
type queryFault struct {
	after int
	err   error
}

// ora01368 is the error LogMiner returns when a redo log was recycled mid-query.
func ora01368() error { return fmt.Errorf("fetching: %w", ora01368Err()) }

func ora01368Err() error {
	return &goora.OracleError{ErrCode: errCodeRedoLogHeaderMismatch, ErrMsg: "ORA-01368: failed"}
}

// cycleRig runs miningCycle against a scripted LogMiner, which serves rows as
// Oracle would: those in (lo, hi] by SCN and, for a filtered replay query,
// only rows above the processed SCN or of the replayed transactions.
type cycleRig struct {
	t    *testing.T
	lm   *LogMiner
	conn *sql.Conn
	fc   *fakeConn
	pub  *publisherStub
	logs *logRecorder

	rows   []scriptRow
	calls  []queryCall
	faults map[int]queryFault
	// slotXIDs serves the ROLLBACK of a transaction with only its undo slot in
	// the XID, as Oracle does, to a query that starts after its START.
	slotXIDs bool
	// checkEvery is the number of SCNs between two lock checks after useLocks.
	// The last one is always at the current SCN. The default is one check for
	// each cycle.
	checkEvery uint64
	// unwritten is how far the current SCN is above the redo that is written,
	// after useLocks.
	unwritten uint64
	lastCheck uint64
	// onQuery runs while the nth contents query is being served, before the
	// rows are processed.
	onQuery func(call int)
}

func (r *cycleRig) script(rows ...scriptRow) {
	r.rows = append(r.rows, rows...)
	slices.SortStableFunc(r.rows, func(a, b scriptRow) int {
		switch {
		case a.scn < b.scn:
			return -1
		case a.scn > b.scn:
			return 1
		}
		return 0
	})
}

// useLocks turns the lock check on, with the locks that the script implies
// just before the SCN of each check. An open transaction locks the captured
// table from its first row on, even if LogMiner withholds the row. It also
// locks another table all the time. undone gives the SCN from which a
// transaction has released its lock on the captured table, as after ROLLBACK
// TO SAVEPOINT.
func (r *cycleRig) useLocks(undone map[string]uint64) {
	r.lm.newLockChecks = func() (checks []lockCheck) {
		now := r.fc.scn()
		if r.checkEvery > 0 && r.lastCheck > 0 {
			for s := r.lastCheck + r.checkEvery; s < now; s += r.checkEvery {
				checks = append(checks, lockCheck{scn: s, clear: r.clearAt(s, undone)})
			}
		}
		r.lastCheck = now
		return append(checks, lockCheck{scn: now, clear: r.clearAt(now, undone)})
	}
}

func (r *cycleRig) clearAt(s uint64, undone map[string]uint64) (cleared []sqlredo.TransactionID) {
	onlyOthers := map[sqlredo.TransactionID]bool{}
	for _, row := range r.rows { // in SCN order
		id := sqlredo.TransactionID(row.xid)
		switch {
		case row.scn >= s:
		case row.op == opStartCode:
			onlyOthers[id] = true
		case row.op == opCommitCode || row.op == opRollbackCode:
			delete(onlyOthers, id)
		default:
			if at, ok := undone[row.xid]; !ok || row.scn > at || s <= at {
				onlyOthers[id] = false
			}
		}
	}
	for id, isClear := range onlyOthers {
		if isClear {
			cleared = append(cleared, id)
		}
	}
	return cleared
}

func (r *cycleRig) fail(call, after int, err error) {
	if r.faults == nil {
		r.faults = make(map[int]queryFault)
	}
	r.faults[call] = queryFault{after: after, err: err}
}

// cycle mines one window with the database at tip. If the window stops before
// the end of a deferred transaction, it runs the next cycle too, as ReadChanges
// does, until a window is complete.
func (r *cycleRig) cycle(tip uint64) error {
	r.t.Helper()
	if r.lm.newLockChecks == nil {
		r.fc.setCurrentSCN(tip)
	} else {
		// The check of this cycle is above the redo that is written.
		r.fc.writtenRedoSCN = tip + 1
		r.fc.setCurrentSCN(tip + 1 + r.unwritten)
	}
	for range 10 {
		// The adaptive window shrinks after an uncapped cycle.
		r.lm.windowSize = r.lm.cfg.SCNWindowSize
		if _, err := r.lm.miningCycle(r.t.Context(), r.conn); err != nil || r.lm.deferral.stopSCN == 0 {
			return err
		}
	}
	return errors.New("the windows keep stopping before a COMMIT")
}

func (r *cycleRig) mustCycle(tip uint64) {
	r.t.Helper()
	require.NoError(r.t, r.cycle(tip))
}

// checkpoint is the SCN the next mined position checkpoint would request.
func (r *cycleRig) checkpoint() uint64 { return minedCheckpointSCNOf(r.lm) }

func (r *cycleRig) serve() driver.Rows {
	// Called by the fake driver with fc.mu held.
	n := len(r.fc.contentCalls)
	call := r.fc.contentCalls[n-1]
	q := queryCall{lo: uint64(call.args[0].(int64)), hi: uint64(call.args[1].(int64))}
	inSet := map[string]bool{}
	if q.filtered = len(call.args) >= 3; q.filtered {
		q.processed = uint64(call.args[2].(int64))
		if r.lm.lobReplay != nil {
			for id := range r.lm.lobReplay.txns {
				inSet[string(id)] = true
			}
		}
	}
	if r.onQuery != nil {
		r.onQuery(n)
	}

	var out [][]driver.Value
	started := map[string]bool{} // the transactions whose START is in the range
	for _, row := range r.rows {
		if row.op == opStartCode && row.scn > q.lo {
			started[row.xid] = true
		}
		if row.scn <= q.lo || row.scn > q.hi || (row.hide > n && (row.end == 0 || q.hi < row.end)) || (row.gone != 0 && n >= row.gone) {
			continue
		}
		if q.filtered && row.scn <= q.processed && !inSet[row.xid] {
			continue
		}
		if !started[row.xid] && (row.misread || r.slotXIDs && row.op == opRollbackCode) {
			row.op, row.sql = opRollbackCode, ""
			row.xid = row.xid[:strings.LastIndex(row.xid, ".")] + unknownXIDSequence
		}
		q.served = append(q.served, row)
		out = append(out, row.driverValues(r.t))
	}
	r.calls = append(r.calls, q)

	rows := &scriptedRows{rows: out, failAfter: -1}
	if f, ok := r.faults[n]; ok {
		rows.failAfter, rows.err = f.after, f.err
	}
	return rows
}

func (r scriptRow) driverValues(t *testing.T) []driver.Value {
	raw, err := sqlredo.TransactionID(r.xid).RawXID()
	require.NoError(t, err)
	var sqlText, table, owner, cscn, rsID, ssn any
	if r.sql != "" {
		sqlText, table, owner = r.sql, "T", "S"
	}
	if r.op == opCommitCode {
		cscn = int64(r.scn)
	}
	if r.hasRS {
		rsID, ssn = r.rs, r.ssn
	}
	return []driver.Value{int64(r.scn), sqlText, r.op, table, owner, r.ts, raw, cscn, int64(0), "u", rsID, ssn}
}

// scriptedRows serves rows, then fails once failAfter rows were served.
type scriptedRows struct {
	fakeContentRows
	rows      [][]driver.Value
	idx       int
	failAfter int
	err       error
}

func (r *scriptedRows) Next(dest []driver.Value) error {
	if r.err != nil && r.idx >= r.failAfter {
		return r.err
	}
	if r.idx >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.idx])
	r.idx++
	return nil
}

// rigOpts is one combination the cycle tests run under.
type rigOpts struct {
	cacheName string
	newCache  func(maxEvents int) TransactionCache
	strategy  WindowStrategy
	lob       bool
	// maxEvents is max_transaction_events of the cache, 0 for no limit.
	maxEvents int
	// metrics, when set, is what the miner registers its metrics on.
	metrics *service.Metrics
	// wrap, when set, wraps the cache the miner runs on.
	wrap func(TransactionCache) TransactionCache
}

func (o rigOpts) name() string {
	return fmt.Sprintf("%s/%s/lob=%t", o.cacheName, o.strategy, o.lob)
}

// rigVariants returns the combinations the cycle tests run under, with LOB
// handling as given (one of each when lobs is empty). Each cache is paired
// with one window strategy, not the full product.
func rigVariants(lobs ...bool) []rigOpts {
	caches := newTestCaches()
	mk := func(cacheName string, strategy WindowStrategy, lob bool) rigOpts {
		return rigOpts{cacheName: cacheName, newCache: caches[cacheName], strategy: strategy, lob: lob}
	}
	if len(lobs) == 0 {
		return []rigOpts{
			mk("in memory", WindowStrategySCNWindow, false),
			mk("connect cache resource", WindowStrategyRedoVolume, true),
		}
	}
	return []rigOpts{
		mk("in memory", WindowStrategySCNWindow, lobs[0]),
		mk("connect cache resource", WindowStrategyRedoVolume, lobs[0]),
	}
}

// rigBase is the mined position the rigs start from.
const rigBase = uint64(1000)

func (o rigOpts) newRig(t *testing.T) *cycleRig {
	t.Helper()
	cfg := NewDefaultConfig()
	cfg.WindowStrategy = o.strategy
	cfg.MinSCNWindowSize = 1
	cfg.LOBEnabled = o.lob
	// The redo log files are 100 bytes each, and the redo_volume budget is one
	// log, so the one current log never caps a window.
	files := []*LogFile{{FileName: "a.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100}}
	conn, fc := newFakeSQLConn(t, files)
	fc.maxRedoBytes = 100
	fc.openThreads = []int{1}
	if o.strategy == WindowStrategyRedoVolume {
		cfg.RedoVolumeMin = 1
		cfg.RedoVolumeGrowthMax = max(1, MinRedoVolumeGrowthCeiling)
	}

	logs := &logRecorder{}
	pub := &publisherStub{}
	cache := o.newCache(o.maxEvents)
	if o.wrap != nil {
		cache = o.wrap(cache)
	}
	metrics := o.metrics
	if metrics == nil {
		metrics = service.MockResources().Metrics()
	}
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, pub, cfg, cache, metrics, logs.logger())
	lm.lobColTypes = map[string]string{"S.T.DOC": "CLOB"}
	lm.currentSCN = rigBase
	t.Cleanup(func() { _ = lm.Close() })

	r := &cycleRig{t: t, lm: lm, conn: conn, fc: fc, pub: pub, logs: logs}
	fc.contentRows = r.serve
	return r
}

// delivered is what a published row carries that a replay must reproduce.
type delivered struct {
	txn        string
	data       map[string]any
	scn        replication.SCN
	checkpoint replication.SCN
	rowSeq     int
	ts         int64
	commitTS   int64
}

func deliveredOf(pub *publisherStub) []delivered {
	out := make([]delivered, len(pub.messages))
	for i, m := range pub.messages {
		data, _ := m.Data.(map[string]any)
		out[i] = delivered{
			txn: m.TransactionID, data: data, scn: m.SCN, checkpoint: m.CheckpointSCN, rowSeq: m.RowSeq,
			ts: m.Timestamp.UnixNano(), commitTS: m.CommitTimestamp.UnixNano(),
		}
	}
	return out
}

// ids returns the ID column of the published rows, in order.
func (r *cycleRig) ids() []any {
	var out []any
	for _, m := range r.pub.messages {
		if d, ok := m.Data.(map[string]any); ok {
			out = append(out, d["ID"])
		}
	}
	return out
}

// ideal runs rows in one window with nothing withheld, which is what a replay
// has to reproduce.
func (o rigOpts) ideal(t *testing.T, tip uint64, rows ...scriptRow) []delivered {
	t.Helper()
	r := o.newRig(t)
	rows = slices.Clone(rows)
	for i := range rows {
		rows[i].hide, rows[i].gone = 0, 0
	}
	r.script(rows...)
	r.mustCycle(tip)
	return deliveredOf(r.pub)
}

func (c *fakeConn) setCurrentSCN(scn uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.currentSCN = scn
}
