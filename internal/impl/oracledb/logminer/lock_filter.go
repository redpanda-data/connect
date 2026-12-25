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
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	goora "github.com/sijms/go-ora/v2/network"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

const (
	// instanceSCNsQuery returns no SCN that can be used for an instance that is
	// not fully open. It is NULL while the instance starts, and 0 if the PDB is
	// not open there.
	instanceSCNsQuery = `SELECT INST_ID, CURRENT_SCN FROM GV$DATABASE`

	// serialTxnsQuery leaves out the transactions of parallel servers. They can
	// change a table without a lock of their own.
	//
	// It is not joined with heldLocksQuery in SQL. Oracle has no statistics on
	// these views and picks a plan that takes seconds from about 30 open
	// transactions on.
	serialTxnsQuery = `SELECT XIDUSN || '.' || XIDSLOT || '.' || XIDSQN, INST_ID FROM GV$TRANSACTION WHERE PTX = 'NO'`
	heldLocksQuery  = `SELECT XIDUSN || '.' || XIDSLOT || '.' || XIDSQN, OBJECT_ID FROM GV$LOCKED_OBJECT`

	// lockedNamesQuery is completed with a list of object IDs.
	lockedNamesQuery = `SELECT OBJECT_ID, OWNER, OBJECT_NAME FROM DBA_OBJECTS WHERE OBJECT_ID IN (`

	// lockScopeQuery returns what decides whether the locks can be trusted.
	// CON_ID is 1 in the root of a container database. The first column counts
	// the global (XA) transactions that can run on more than one instance.
	lockScopeQuery = `SELECT (SELECT COUNT(*) FROM GV$GLOBAL_TRANSACTION WHERE BRANCHES > 1 OR STATE LIKE '%MULTINODE%'), (SELECT DATABASE_ROLE FROM V$DATABASE), SYS_CONTEXT('USERENV', 'CON_ID') FROM DUAL`

	// lockCheckTimeout limits one check. The reader does not wait for it.
	lockCheckTimeout = 10 * time.Second

	// lockCheckInterval is the time between two checks. A check is only of use
	// for a window that starts below its SCN and has the COMMIT of the
	// transaction. Windows end at the redo that is written, which V$THREAD
	// reports about every three seconds, so this must be shorter.
	lockCheckInterval = 500 * time.Millisecond

	// lockCheckRetryInterval is the time to the next check after an error. An
	// error can need a new session, which is expensive for the database.
	lockCheckRetryInterval = 5 * time.Second

	// maxLockChecks is how many checks are kept for a reader that does not take
	// them, for example because the output is blocked.
	maxLockChecks = 1000
)

// lockFilter finds the open transactions that have not changed a captured
// table. It reads their table locks at an interval, on its own connection, so
// it never holds up the reader.
//
// Oracle takes a table lock before the first change of a table, and holds it
// until the transaction ends or the change is undone. A check reads
// CURRENT_SCN = S, and then the locks. If an open transaction has no lock on a
// captured table, each change it made before the check on such a table is
// undone. It makes the others after the check, so their SCN is S or higher.
//
// A transaction is cleared only on evidence: it holds a lock, and each lock is
// on a table that is known and not captured. If a check fails, or its locks
// cannot be trusted (see lockScope), it clears nothing.
//
// On RAC, an instance can be behind the others with its SCN. So S is the lowest
// CURRENT_SCN of all instances, and a transaction is only cleared if its own
// instance returned one. A transaction runs on one instance, apart from
// parallel and some global ones, which are not cleared. This depends on
// something that Oracle does not document: a change that an instance makes
// after it returned its CURRENT_SCN has that SCN or a higher one. If that is
// ever wrong, a window can start above a captured change of a cleared
// transaction. The change is then lost and no error shows it.
type lockFilter struct {
	db       *sql.DB
	pdbName  string
	captured map[replication.UserTable]struct{}
	// disabledQuery returns the captured tables with TABLE_LOCK = 'DISABLED'.
	disabledQuery string
	log           *service.Logger

	mu sync.Mutex
	// done has the checks that the reader has not taken yet.
	done []lockCheck

	// conn is a session in the container of the captured tables. The LogMiner
	// connection is in the root, where the object IDs of a PDB have no name.
	conn *sql.Conn
}

// lockCheck is the result of one check.
type lockCheck struct {
	// scn is the lowest CURRENT_SCN of the instances, read before the locks.
	scn uint64
	// clear has the open transactions that hold a table lock, but none that can
	// be on a captured table.
	clear []sqlredo.TransactionID
}

func newLockFilter(db *sql.DB, pdbName string, tables []replication.UserTable, log *service.Logger) *lockFilter {
	f := &lockFilter{db: db, pdbName: pdbName, captured: make(map[replication.UserTable]struct{}, len(tables)), log: log}
	quote := func(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
	var pairs []string
	for _, t := range tables {
		f.captured[t] = struct{}{}
		pairs = append(pairs, "(OWNER = "+quote(t.Schema)+" AND TABLE_NAME = "+quote(t.Name)+")")
	}
	f.disabledQuery = "SELECT OWNER, TABLE_NAME FROM DBA_TABLES WHERE TABLE_LOCK = 'DISABLED' AND (" + strings.Join(pairs, " OR ") + ")"
	return f
}

// lockScope is what decides whether the locks of a check can be trusted.
type lockScope struct {
	multinode    int // the global transactions that can run on several instances
	role         string
	containerID  int
	lockDisabled []string // the captured tables with TABLE_LOCK = 'DISABLED'
}

// untrusted returns why the locks cannot be used, or nil if they can.
func (s lockScope) untrusted() error {
	switch {
	case s.multinode > 0:
		return errors.New("a global (XA) transaction has more than one branch, so it can run on more than one instance")
	case s.role != "PRIMARY":
		return fmt.Errorf("the role of the database is %s, and only a primary has the locks", s.role)
	case s.containerID == 1:
		return errors.New("the connection is to the root container and pdb_name is not set")
	case len(s.lockDisabled) > 0:
		return errors.New("table locks are disabled for " + strings.Join(s.lockDisabled, ", "))
	}
	return nil
}

// takeLockChecks stores what the new lock checks cleared, for the window that
// is about to start.
func (lm *LogMiner) takeLockChecks() {
	if lm.newLockChecks == nil {
		return
	}
	// The position does not move back, so an older check is of no use anymore.
	maps.DeleteFunc(lm.clearBelow, func(_ sqlredo.TransactionID, below uint64) bool { return below <= lm.currentSCN })
	lm.lockChecks = slices.DeleteFunc(lm.lockChecks, func(check uint64) bool { return check <= lm.currentSCN })
	if lm.clearBelow == nil {
		lm.clearBelow = make(map[sqlredo.TransactionID]uint64)
	}
	for _, c := range lm.newLockChecks() {
		lm.lockChecks = append(lm.lockChecks, c.scn)
		for _, id := range c.clear {
			lm.clearBelow[id] = c.scn
		}
	}
}

// endAtLastCheck returns end, or a lower SCN for a window to end at. If a
// cleared transaction was last seen by a check below end, it can commit before
// the next check. The next window would then have the COMMIT and no check to
// use. So this window ends just below the last check in its range.
//
// It gives up at most half of the window for this, or a reader that lags could
// not catch up. The transaction can then cost a re-read, which is always safe.
func (lm *LogMiner) endAtLastCheck(end uint64) uint64 {
	covered := true
	for id := range lm.clearTransactions(lm.txnCache.OpenTransactions()) {
		covered = covered && lm.clearBelow[id] > end
	}
	if covered {
		return end
	}
	lowest := end - (end-lm.currentSCN)/2 // above the position
	for _, scn := range slices.Backward(lm.lockChecks) {
		if last := scn - 1; last <= end && last >= lowest {
			return last
		}
	}
	return end
}

// clearTransactions returns the open transactions that have no change of a
// captured table below the position, apart from undone ones. One with buffered
// rows or LOB state has something to deliver, whatever its locks say.
//
// The window starts below the SCN of the check that cleared them, so it reads
// every change they made after that check. It starts in the middle of the
// transaction, so LogMiner can return such a change incomplete, or as another
// operation. So it is never delivered. It is only a sign that the transaction
// must be replayed from its START at its COMMIT. deferral.deferRow finds two
// signs: a row of the transaction on a captured table, and a ROLLBACK without
// the sequence number. Without a sign, the transaction ends without a replay.
//
// This depends on something that Oracle does not document: LogMiner returns at
// least one sign for a transaction that changed a captured table, if its
// session starts in the middle of it and reads up to its COMMIT. If that is
// ever wrong, the changes of that transaction are lost and no error shows it.
// The rest does not depend on it: a check that does not clear a transaction
// can only cost a replay.
func (lm *LogMiner) clearTransactions(open map[sqlredo.TransactionID]OpenTransaction) map[sqlredo.TransactionID]struct{} {
	cleared := make(map[sqlredo.TransactionID]struct{})
	for id, txn := range open {
		if lm.clearBelow[id] > lm.currentSCN && !txn.HasEvents && !lm.hasLOBState(id) {
			cleared[id] = struct{}{}
		}
	}
	return cleared
}

// run checks the locks until ctx is done or the user may not read them. A
// grant needs a new session to take effect, so it does not try again.
func (f *lockFilter) run(ctx context.Context) {
	defer f.close()
	var lastReason string // a reason that comes and goes is logged once
	for {
		start := time.Now()
		c, err := f.check(ctx)
		if ctx.Err() != nil {
			return
		}
		next := lockCheckInterval
		if err != nil {
			next = lockCheckRetryInterval
		}
		if err != nil && err.Error() != lastReason {
			lastReason = err.Error()
			f.log.Warnf("Table locks are not used to skip open transactions that have not changed a captured table, so each long one is re-read when it ends. No changes are lost. Reason: %s", lastReason)
		}
		if isMissingGrant(err) {
			return
		}
		if len(c.clear) > 0 {
			f.log.Debugf("lock check: cleared=%d scn=%d duration=%s", len(c.clear), c.scn, time.Since(start))
			f.mu.Lock()
			// The oldest checks are the ones that the reader needs least.
			f.done = append(f.done[max(0, len(f.done)+1-maxLockChecks):], c)
			f.mu.Unlock()
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(next):
		}
	}
}

// take returns the checks made since the last call.
func (f *lockFilter) take() []lockCheck {
	f.mu.Lock()
	defer f.mu.Unlock()
	checks := f.done
	f.done = nil
	return checks
}

func isMissingGrant(err error) bool {
	var oraErr *goora.OracleError
	return errors.As(err, &oraErr) && (oraErr.ErrCode == errCodeTableOrViewMissing || oraErr.ErrCode == errCodeInsufficientPrivileges)
}

// check makes one check. It returns an error, and clears nothing, if the locks
// cannot be read or trusted.
func (f *lockFilter) check(ctx context.Context) (lockCheck, error) {
	ctx, cancel := context.WithTimeout(ctx, lockCheckTimeout)
	defer cancel()

	c, scope, err := f.query(ctx)
	if err != nil {
		f.close()
		if isMissingGrant(err) {
			err = fmt.Errorf("the user may not read a view. Grant SELECT_CATALOG_ROLE, or SELECT on GV_$DATABASE, GV_$TRANSACTION, GV_$LOCKED_OBJECT, GV_$GLOBAL_TRANSACTION, V_$DATABASE, DBA_OBJECTS and DBA_TABLES (with CONTAINER=ALL if pdb_name is set): %w", err)
		}
		return lockCheck{}, err
	}
	if err := scope.untrusted(); err != nil {
		return lockCheck{}, err
	}
	return c, nil
}

func (f *lockFilter) query(ctx context.Context) (c lockCheck, scope lockScope, err error) {
	if err := f.connect(ctx); err != nil {
		return c, scope, err
	}
	scns := make(map[int]uint64) // by instance
	err = f.each(ctx, instanceSCNsQuery, nil, func(rows *sql.Rows) error {
		var (
			instance int
			scn      sql.NullInt64
		)
		err := rows.Scan(&instance, &scn)
		if scn.Int64 > 0 {
			scns[instance] = uint64(scn.Int64)
		}
		return err
	})
	if err != nil {
		return c, scope, fmt.Errorf("querying current SCN: %w", err)
	}
	if len(scns) == 0 {
		return c, scope, errors.New("no instance returned a CURRENT_SCN")
	}
	c.scn = slices.Min(slices.Collect(maps.Values(scns)))

	// Read the scope after the SCN and before the transactions. A global
	// transaction that begins on another instance after this made its changes
	// there after the check. Oracle also has no transaction that changed a table
	// without a lock and is open while the locks are enabled: ALTER TABLE
	// ENABLE TABLE LOCK waits for the end of such transactions.
	if err := f.conn.QueryRowContext(ctx, lockScopeQuery).Scan(&scope.multinode, &scope.role, &scope.containerID); err != nil {
		return c, scope, fmt.Errorf("querying global transactions and database role: %w", err)
	}
	err = f.each(ctx, f.disabledQuery, nil, func(rows *sql.Rows) error {
		var t replication.UserTable
		err := rows.Scan(&t.Schema, &t.Name)
		scope.lockDisabled = append(scope.lockDisabled, t.FullName())
		return err
	})
	if err != nil {
		return c, scope, fmt.Errorf("querying tables without table locks: %w", err)
	}

	// Read the transactions before the locks. A transaction that starts in
	// between has a lock, but is not known to be serial, so it is not cleared.
	serial := make(map[sqlredo.TransactionID]int) // the instance
	err = f.each(ctx, serialTxnsQuery, nil, func(rows *sql.Rows) error {
		var (
			id       string
			instance int
		)
		err := rows.Scan(&id, &instance)
		serial[sqlredo.TransactionID(id)] = instance
		return err
	})
	if err != nil {
		return c, scope, fmt.Errorf("querying open transactions: %w", err)
	}

	locks := make(map[sqlredo.TransactionID][]int64)
	other := make(map[int64]bool) // whether the object is known and not captured
	err = f.each(ctx, heldLocksQuery, nil, func(rows *sql.Rows) error {
		var (
			id     string
			object int64
		)
		err := rows.Scan(&id, &object)
		locks[sqlredo.TransactionID(id)] = append(locks[sqlredo.TransactionID(id)], object)
		other[object] = false
		return err
	})
	if err != nil {
		return c, scope, fmt.Errorf("querying table locks: %w", err)
	}

	// Oracle accepts at most 1000 values in a list.
	for ids := range slices.Chunk(slices.Collect(maps.Keys(other)), 500) {
		var (
			args  = make([]any, len(ids))
			binds = make([]string, len(ids))
		)
		for i, id := range ids {
			args[i], binds[i] = id, fmt.Sprintf(":%d", i+1)
		}
		err = f.each(ctx, lockedNamesQuery+strings.Join(binds, ", ")+")", args, func(rows *sql.Rows) error {
			var (
				object int64
				t      replication.UserTable
			)
			err := rows.Scan(&object, &t.Schema, &t.Name)
			_, captured := f.captured[t]
			other[object] = !captured
			return err
		})
		if err != nil {
			return c, scope, fmt.Errorf("querying names of locked tables: %w", err)
		}
	}

	for id, objects := range locks {
		instance, isSerial := serial[id]
		_, hasSCN := scns[instance]
		if isSerial && hasSCN && !slices.ContainsFunc(objects, func(object int64) bool { return !other[object] }) {
			c.clear = append(c.clear, id)
		}
	}
	return c, scope, nil
}

func (f *lockFilter) connect(ctx context.Context) (err error) {
	if f.conn != nil {
		return nil
	}
	if f.conn, err = f.db.Conn(ctx); err != nil {
		return fmt.Errorf("acquiring connection: %w", err)
	}
	if f.pdbName == "" {
		return nil
	}
	// The name cannot be bound. It is validated with the config.
	if _, err := f.conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+f.pdbName); err != nil {
		return fmt.Errorf("switching session to PDB %s: %w", f.pdbName, err)
	}
	return nil
}

// each runs the query and calls scan for each row.
func (f *lockFilter) each(ctx context.Context, query string, args []any, scan func(*sql.Rows) error) error {
	rows, err := f.conn.QueryContext(ctx, query, args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		if err := scan(rows); err != nil {
			return err
		}
	}
	return rows.Err()
}

// close drops the connection. It is not returned to the pool, because its
// session can be in another container.
func (f *lockFilter) close() {
	if f.conn == nil {
		return
	}
	_ = f.conn.Raw(func(any) error { return driver.ErrBadConn })
	_ = f.conn.Close()
	f.conn = nil
}
