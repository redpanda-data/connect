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
	"time"

	goora "github.com/sijms/go-ora/v2/network"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

const (
	// openTxnsQuery returns the ID of every open transaction, on every
	// instance. It must not leave any out: one that is missing counts as ended.
	openTxnsQuery = `SELECT XIDUSN || '.' || XIDSLOT || '.' || XIDSQN FROM GV$TRANSACTION`

	// openTxnsWait is the longest a window waits for openTxnsQuery, which
	// normally takes about 10 ms. It can take seconds, or fail, when an
	// instance of a cluster goes down.
	openTxnsWait = 500 * time.Millisecond
	// openTxnsTimeout is when openTxnsQuery is cancelled.
	openTxnsTimeout = 10 * time.Second
	// openTxnsRetryInterval is the time to the next query after one that failed
	// or was too slow. It keeps the wait to a small part of the time.
	openTxnsRetryInterval = 5 * time.Second

	// endedTxnMaxWindows limits the re-read of a transaction that has ended to
	// this many times the new redo of the window. It avoids that the new redo
	// is read twice, so for a longer transaction it saves less than a tenth of
	// the re-read. And the re-read is wasted if the transaction rolled back,
	// which GV$TRANSACTION does not tell.
	endedTxnMaxWindows = 10
)

var errOpenTxnsLate = fmt.Errorf("no answer within %s", openTxnsWait)

// endedTxnsFrom returns the lowest START of the old transactions that can have
// their COMMIT in the window from currentSCN to queryEnd, or 0 if there is
// none. The window re-reads from there. Without that, it stops at the COMMIT of
// a deferred transaction, and the next window reads the redo after it again.
// With many transactions open, that happens in almost every window.
//
// dbSCN is a CURRENT_SCN that was read before this call. A transaction that is
// still open now has its COMMIT above it (see openTxn.openAt). So the first
// window that can have the COMMIT ends above that SCN. If the transaction was
// never seen open, nothing tells which window has the COMMIT, so it does not
// count. A reader that is far behind sees only such transactions, and would
// re-read each of them in every window.
//
// A transaction that a lock check cleared does not count either, as long as no
// window saw a sign of a captured change (see clearTransactions). If the sign
// is in the same window as the COMMIT, the window stops there.
//
// The result can only make a window read more redo. If the answer of Oracle is
// wrong, late or missing, the window stops at the COMMIT as described above.
// What is delivered never depends on it.
func (lm *LogMiner) endedTxnsFrom(ctx context.Context, dbSCN, queryEnd uint64) (from uint64) {
	if len(lm.openTxns) == 0 {
		return 0
	}
	open := lm.openTxnReader.read(ctx)
	if open == nil {
		return 0
	}
	maxReRead := endedTxnMaxWindows * (queryEnd - lm.currentSCN)
	txns := lm.txnCache.OpenTransactions()
	cleared := lm.clearTransactions(txns)
	for id, txn := range txns {
		st := lm.openTxns[id]
		if st == nil {
			continue
		}
		if _, isOpen := open[id]; isOpen {
			st.openAt = dbSCN
			continue
		}
		if _, isClear := cleared[id]; isClear && !st.rebuilding {
			continue // it can end without a re-read
		}
		mayEndHere := st.openAt != 0 && st.openAt < queryEnd
		if mayEndHere && txn.StartSCN+maxReRead >= lm.currentSCN && (from == 0 || txn.StartSCN < from) {
			from = txn.StartSCN
		}
	}
	return from
}

// openTxnReader asks Oracle which transactions are open. It never holds up a
// window for longer than openTxnsWait.
type openTxnReader struct {
	query func(ctx context.Context) (map[sqlredo.TransactionID]struct{}, error)
	log   *service.Logger

	// running gets the result of a query that a window did not wait for. It is
	// nil if there is none.
	running chan openTxnsResult
	// retryAt is when the query may run again after a failure.
	retryAt time.Time
	// off is set if the user may not read the view. A grant needs a new
	// session to take effect, so the query does not run again.
	off bool
	// late is set if the last answer did not come within openTxnsWait. One late
	// answer is normal: the first query has to log in, which can take a second.
	late bool
	// warned is set once a failure was logged as a warning. Later ones, which
	// can come every few seconds, are logged at debug level.
	warned bool
}

type openTxnsResult struct {
	open map[sqlredo.TransactionID]struct{}
	err  error
}

// read returns the transactions that are open now, or nil if that is unknown.
func (r *openTxnReader) read(ctx context.Context) map[sqlredo.TransactionID]struct{} {
	if r == nil {
		return nil
	}
	select {
	case res := <-r.running:
		// The answer is for an earlier window, and too old for this one.
		r.running = nil
		r.failed(res.err)
	default:
	}
	if r.off || time.Now().Before(r.retryAt) {
		return nil
	}
	if r.running != nil {
		r.failed(errOpenTxnsLate)
		return nil
	}

	// The driver can wait for the server after ctx ends, so do not rely on it.
	done := make(chan openTxnsResult, 1)
	go func() {
		ctx, cancel := context.WithTimeout(ctx, openTxnsTimeout)
		defer cancel()
		open, err := r.query(ctx)
		done <- openTxnsResult{open: open, err: err}
	}()
	select {
	case res := <-done:
		if ctx.Err() == nil {
			r.late = false
			r.failed(res.err)
		}
		return res.open
	case <-time.After(openTxnsWait):
		r.running = done
		r.failed(errOpenTxnsLate)
	case <-ctx.Done():
	}
	return nil
}

// failed logs err and delays the next query, unless err is nil.
func (r *openTxnReader) failed(err error) {
	if err == nil {
		return
	}
	r.retryAt = time.Now().Add(openTxnsRetryInterval)
	var oraErr *goora.OracleError
	if errors.As(err, &oraErr) && (oraErr.ErrCode == errCodeTableOrViewMissing || oraErr.ErrCode == errCodeInsufficientPrivileges) {
		r.off = true
		err = fmt.Errorf("the user may not read the view. Run GRANT SELECT ON GV_$TRANSACTION TO <user>, or grant SELECT_CATALOG_ROLE (with CONTAINER=ALL if pdb_name is set): %w", err)
	}
	isLate := errors.Is(err, errOpenTxnsLate)
	logf := r.log.Debugf
	if !r.warned && (!isLate || r.late) {
		logf = r.log.Warnf
		r.warned = true
	}
	r.late = isLate
	logf("Cannot read which transactions are open, so redo can be read twice when a long one ends. No changes are lost. Reason: %v", err)
}

// queryOpenTxns runs openTxnsQuery on a connection of the pool. It does not use
// the LogMiner connection, because a query that is cancelled can break it.
//
// If pdbName is set, the query runs in that PDB. In the root container, the
// view leaves out the transactions of a PDB for a user without the
// CONTAINER_DATA attribute, and gives no error.
func queryOpenTxns(ctx context.Context, db *sql.DB, pdbName string) (open map[sqlredo.TransactionID]struct{}, err error) {
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquiring connection: %w", err)
	}
	defer func() {
		resetErr := err
		if resetErr == nil && pdbName != "" {
			_, resetErr = conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = CDB$ROOT")
		}
		if resetErr != nil {
			// Its state is unknown, so do not return it to the pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
		_ = conn.Close()
	}()
	if pdbName != "" {
		// The name cannot be bound. It is validated with the config.
		if _, err := conn.ExecContext(ctx, "ALTER SESSION SET CONTAINER = "+pdbName); err != nil {
			return nil, fmt.Errorf("switching session to PDB %s: %w", pdbName, err)
		}
	}
	rows, err := conn.QueryContext(ctx, openTxnsQuery)
	if err != nil {
		return nil, fmt.Errorf("querying GV$TRANSACTION: %w", err)
	}
	defer rows.Close()
	open = make(map[sqlredo.TransactionID]struct{})
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("scanning GV$TRANSACTION: %w", err)
		}
		open[sqlredo.TransactionID(id)] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reading GV$TRANSACTION: %w", err)
	}
	return open, nil
}
