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
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

type txnSet = map[sqlredo.TransactionID]struct{}

// endedRig is a cycleRig whose database says which transactions are open.
type endedRig struct {
	*cycleRig
	// ahead is how far CURRENT_SCN is above the redo that is written.
	ahead uint64
	// change, when set, changes an answer before the reader gets it.
	change func(open txnSet) (txnSet, error)
	stops  int // the windows that stopped at the COMMIT of a deferred transaction
}

func newEndedRig(t *testing.T, o rigOpts) *endedRig {
	r := &endedRig{cycleRig: o.newRig(t)}
	r.lm.openTxnReader = &openTxnReader{log: r.logs.logger(), query: func(context.Context) (txnSet, error) {
		now := r.fc.redoSCN()
		open := txnSet{}
		for _, row := range r.rows { // in SCN order
			switch id := sqlredo.TransactionID(row.xid); {
			case row.scn > now:
			case row.op == opStartCode:
				open[id] = struct{}{}
			case row.op == opCommitCode || row.op == opRollbackCode:
				delete(open, id)
			}
		}
		if r.change != nil {
			return r.change(open)
		}
		return open, nil
	}}
	return r
}

func (c *fakeConn) redoSCN() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.currentSCN
}

func (c *fakeConn) setRedo(written, current uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writtenRedoSCN, c.currentSCN = written, current
}

// mine runs one miningCycle with redo written up to tip.
func (r *endedRig) mine(tip uint64) {
	r.t.Helper()
	r.fc.setRedo(tip+1, tip+1+r.ahead)
	r.lm.windowSize = r.lm.cfg.SCNWindowSize
	_, err := r.lm.miningCycle(r.t.Context(), r.conn)
	require.NoError(r.t, err)
	if r.lm.deferral.stopSCN != 0 {
		r.stops++
	}
}

// mineTo mines windows of 100 SCNs until the position is last.
func (r *endedRig) mineTo(last uint64) {
	r.t.Helper()
	for tip := r.lm.currentSCN; r.lm.currentSCN < last; {
		if r.lm.currentSCN == tip {
			tip += 100
		}
		r.mine(tip)
	}
}

// TestOverlappingTransactions covers a table that many sessions change at the
// same time, each in a transaction that is open for several windows. A COMMIT
// of an old transaction then falls in almost every window. The window must not
// stop there, because the redo after it is then read a second time.
func TestOverlappingTransactions(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			const windows = 30
			r := newEndedRig(t, o)
			var (
				rows []scriptRow
				want []any
			)
			for i := range 40 {
				start, xid := rigBase+uint64(5+60*i), fmt.Sprintf("3.%d.7", i+1)
				rows = append(rows, rowStart(start, xid), rsRow(start+200, xid, xid), rowCommit(start+350, xid))
				want = append(want, xid)
			}
			r.script(rows...)
			r.mineTo(rigBase + 100*windows)

			assert.Equal(t, want, r.ids())
			assertClean(t, r.cycleRig)
			assert.Zero(t, r.stops, "windows that stopped at a COMMIT")
			assert.Len(t, r.calls, windows, "each window reads its new redo once")
		})
	}
}

// TestReadsOfOldTransaction counts how often the redo of an old transaction is
// read from its START. The window that has its COMMIT must read it, and that
// must be the only read after the two while it is recent. The database cannot
// tell a ROLLBACK from a COMMIT, so the read of a ROLLBACK is wasted. It must
// not happen for a very long transaction.
func TestReadsOfOldTransaction(t *testing.T) {
	const recentReads = 2
	tests := []struct {
		name     string
		start    uint64
		end      uint64
		rollback bool
		ahead    uint64
		reads    int
		stops    int
	}{
		{name: "COMMIT", start: 2010, end: 2450, reads: recentReads + 1},
		{name: "ROLLBACK", start: 2010, end: 2450, rollback: true, reads: recentReads + 1},
		{name: "COMMIT at the limit", start: 1400, end: 2450, reads: recentReads + 1},
		{name: "COMMIT after the limit", start: 1399, end: 2450, reads: recentReads + 1, stops: 1},
		{name: "ROLLBACK after the limit", start: 1399, end: 2450, rollback: true, reads: recentReads},
		// The transaction ends long before the reader reads its end.
		{name: "COMMIT, reader 500 SCNs behind", start: 1610, end: 2450, ahead: 500, reads: recentReads + 1},
		// It ends before the reader has read its START, so nothing tells in
		// which window it ends.
		{name: "COMMIT, reader far behind", start: 2010, end: 2450, ahead: 1000, reads: recentReads + 1, stops: 1},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := newEndedRig(t, o)
				r.ahead = test.ahead
				var want []any
				end := rowRollback(test.end, xidT)
				if !test.rollback {
					end, want = rowCommit(test.end, xidT), []any{"A"}
				}
				r.script(rowStart(test.start, xidT), rsRow(test.start+1, xidT, "A"), end)
				r.mineTo(2900)

				assert.Equal(t, test.reads, r.readsFrom(test.start), "reads from its START")
				assert.Equal(t, test.stops, r.stops, "windows that stopped at its COMMIT")
				assert.Equal(t, want, r.ids())
				assertClean(t, r.cycleRig)
			})
		}
	}
}

// TestWrongAnswersLoseNothing gives the reader answers that are wrong, late or
// missing. The database can leave out the transactions of an instance that
// fails, and a transaction can end at any time after the answer. That can cost
// time, but every committed row must be delivered once and in commit order.
func TestWrongAnswersLoseNothing(t *testing.T) {
	const last = 1500 // the offset of the last row
	run := func(t *testing.T, o rigOpts, seed int64) {
		rng := rand.New(rand.NewSource(seed))
		r := newEndedRig(t, o)
		r.slotXIDs = rng.Intn(2) == 0
		r.ahead = uint64(rng.Intn(3) * 150)

		type plan struct {
			ids    []any
			commit uint64
		}
		var (
			plans []plan
			all   []sqlredo.TransactionID
			used  = map[int]bool{}
		)
		pick := func(n int) int {
			for used[n] {
				n++
			}
			used[n] = true
			return n
		}
		for i := range 30 {
			start := pick(1 + rng.Intn(last-200))
			end := pick(min(start+1+int(rng.ExpFloat64()*300), last))
			xid := fmt.Sprintf("3.%d.7", i+1)
			all = append(all, sqlredo.TransactionID(xid))
			p := plan{commit: rigBase + uint64(end)}
			r.script(rowStart(rigBase+uint64(start), xid))
			at := make([]int, rng.Intn(4))
			for j := range at {
				at[j] = start + rng.Intn(end-start)
			}
			slices.Sort(at)
			for j, a := range at {
				id := fmt.Sprintf("%s/%d", xid, j)
				row := rsRow(rigBase+uint64(a), xid, id)
				if rng.Intn(4) == 0 {
					row = row.withheldUntil(2 + rng.Intn(15))
					row.end = p.commit
				}
				r.script(row)
				p.ids = append(p.ids, id)
			}
			if rng.Intn(6) == 0 {
				r.script(rowRollback(p.commit, xid))
				continue
			}
			r.script(rowCommit(p.commit, xid))
			plans = append(plans, p)
		}

		wrong := []float64{0.1, 0.5, 1}[rng.Intn(3)]
		r.change = func(open txnSet) (txnSet, error) {
			// The reader does not ask again for a while after an error.
			r.lm.openTxnReader.retryAt = time.Time{}
			if rng.Intn(10) == 0 {
				return nil, errors.New("ORA-12805: parallel query server died unexpectedly")
			}
			for _, id := range all {
				if _, isOpen := open[id]; rng.Float64() >= wrong {
					continue
				} else if isOpen {
					delete(open, id)
				} else {
					open[id] = struct{}{}
				}
			}
			return open, nil
		}

		if rng.Intn(2) == 0 {
			// The checks clear a transaction until it changes a captured table.
			r.useLocks(nil)
		}

		const final = rigBase + last + 100
		for tip := rigBase; r.lm.currentSCN < final; {
			if r.lm.currentSCN == tip {
				tip = min(tip+30+uint64(rng.Intn(120)), final)
			}
			r.mine(tip)
		}
		slices.SortFunc(plans, func(a, b plan) int { return int(a.commit) - int(b.commit) })
		var want []any
		for _, p := range plans {
			want = append(want, p.ids...)
		}
		assert.Equal(t, want, r.ids())
		assertClean(t, r.cycleRig)
	}
	for _, o := range allVariants() {
		for seed := range int64(100) {
			t.Run(fmt.Sprintf("%s/seed=%d", o.name(), seed), func(t *testing.T) { run(t, o, seed) })
		}
	}
}

// TestOpenTransactionsQueryFails covers a database that does not answer, as
// when an instance of a cluster fails. No window can wait long for it, and the
// log must say it once and not in every window.
func TestOpenTransactionsQueryFails(t *testing.T) {
	const windows = 100 // one each second
	tests := []struct {
		name  string
		query func(ctx context.Context) (txnSet, error)
		// maxWait is the longest that all windows together can wait.
		maxWait time.Duration
		// maxCalls is how often the query can run.
		maxCalls int64
		wantLog  string
	}{
		{
			name: "error",
			query: func(context.Context) (txnSet, error) {
				return nil, errors.New("ORA-12805: parallel query server died unexpectedly")
			},
			maxCalls: windows / 5,
			wantLog:  "ORA-12805",
		},
		{
			name: "missing grant",
			query: func(context.Context) (txnSet, error) {
				return nil, &goora.OracleError{ErrCode: errCodeTableOrViewMissing, ErrMsg: "ORA-00942: table or view does not exist"}
			},
			maxCalls: 1,
			wantLog:  "GRANT SELECT ON GV_$TRANSACTION",
		},
		{
			name: "slow",
			query: func(context.Context) (txnSet, error) {
				time.Sleep(700 * time.Millisecond)
				return txnSet{}, nil
			},
			maxWait:  windows / 5 * openTxnsWait,
			maxCalls: windows / 5,
			wantLog:  "no answer within",
		},
		{
			name: "hangs until its context ends",
			query: func(ctx context.Context) (txnSet, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			},
			maxWait:  windows / 10 * openTxnsWait,
			maxCalls: windows / 10,
			wantLog:  "no answer within",
		},
		{
			// The driver can wait for the server after its context ends.
			name: "hangs for longer than its context",
			query: func(context.Context) (txnSet, error) {
				time.Sleep(10 * time.Minute)
				return nil, errors.New("read tcp: i/o timeout")
			},
			maxWait:  openTxnsWait,
			maxCalls: 1,
			wantLog:  "no answer within",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var (
					logs   = &logRecorder{}
					calls  atomic.Int64
					waited time.Duration
				)
				reader := &openTxnReader{log: logs.logger(), query: func(ctx context.Context) (txnSet, error) {
					calls.Add(1)
					return test.query(ctx)
				}}
				for range windows {
					before := time.Now()
					assert.Nil(t, reader.read(t.Context()))
					wait := time.Since(before)
					assert.LessOrEqual(t, wait, openTxnsWait, "one window")
					waited += wait
					time.Sleep(time.Second)
				}
				assert.LessOrEqual(t, waited, test.maxWait, "all windows")
				assert.LessOrEqual(t, calls.Load(), test.maxCalls, "queries")
				assert.Positive(t, calls.Load(), "queries")
				warnings := logs.lines(slog.LevelWarn, "")
				require.Len(t, warnings, 1)
				assert.Contains(t, warnings[0], test.wantLog)
				time.Sleep(10 * time.Minute) // let the last query end
			})
		})
	}
}

// TestOpenTransactionsQueryRecovers covers a database that answers again after
// a slow query. The late answer of an old query must not be used, because a
// transaction that it has as open can have ended since.
func TestOpenTransactionsQueryRecovers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var (
			calls atomic.Int64
			logs  = &logRecorder{}
		)
		reader := &openTxnReader{log: logs.logger(), query: func(context.Context) (txnSet, error) {
			if calls.Add(1) == 1 {
				time.Sleep(time.Minute)
				return txnSet{xidT: {}}, nil
			}
			time.Sleep(20 * time.Millisecond)
			return txnSet{xidU: {}}, nil
		}}
		assert.Nil(t, reader.read(t.Context()))
		time.Sleep(2 * time.Minute)
		assert.Equal(t, txnSet{xidU: {}}, reader.read(t.Context()))
		assert.Empty(t, logs.lines(slog.LevelWarn, ""), "one late answer is normal")
	})
}

// TestQueryOpenTransactions checks where the query runs, and that a session
// goes back to the pool only in the root container, where the others start.
func TestQueryOpenTransactions(t *testing.T) {
	const (
		toPDB  = "ALTER SESSION SET CONTAINER = MYPDB"
		toRoot = "ALTER SESSION SET CONTAINER = CDB$ROOT"
	)
	tests := []struct {
		name      string
		pdbName   string
		expect    func(m sqlmock.Sqlmock)
		want      txnSet
		wantErr   string
		wantConns int // left in the pool
	}{
		{
			name: "no PDB",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectQuery(openTxnsQuery).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("1.2.3"))
			},
			want:      txnSet{"1.2.3": {}},
			wantConns: 1,
		},
		{
			name:    "PDB",
			pdbName: "MYPDB",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectExec(toPDB).WillReturnResult(sqlmock.NewResult(0, 0))
				m.ExpectQuery(openTxnsQuery).WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow("1.2.3"))
				m.ExpectExec(toRoot).WillReturnResult(sqlmock.NewResult(0, 0))
			},
			want:      txnSet{"1.2.3": {}},
			wantConns: 1,
		},
		{
			name:    "query fails in the PDB",
			pdbName: "MYPDB",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectExec(toPDB).WillReturnResult(sqlmock.NewResult(0, 0))
				m.ExpectQuery(openTxnsQuery).WillReturnError(errors.New("ORA-12805"))
				m.ExpectClose()
			},
			wantErr: "ORA-12805",
		},
		{
			name:    "session stays in the PDB",
			pdbName: "MYPDB",
			expect: func(m sqlmock.Sqlmock) {
				m.ExpectExec(toPDB).WillReturnResult(sqlmock.NewResult(0, 0))
				m.ExpectQuery(openTxnsQuery).WillReturnRows(sqlmock.NewRows([]string{"id"}))
				m.ExpectExec(toRoot).WillReturnError(errors.New("ORA-03113"))
				m.ExpectClose()
			},
			want: txnSet{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			require.NoError(t, err)
			test.expect(mock)

			got, err := queryOpenTxns(t.Context(), db, test.pdbName)
			if test.wantErr == "" {
				require.NoError(t, err)
			} else {
				require.ErrorContains(t, err, test.wantErr)
			}
			assert.Equal(t, test.want, got)
			assert.Equal(t, test.wantConns, db.Stats().OpenConnections)
			assert.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
