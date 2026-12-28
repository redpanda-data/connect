// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// Tests of transactions that stay open for many windows, run through
// miningCycle against the scripted LogMiner.

// mineThrough mines windows of 100 SCNs until the position is last.
func (r *cycleRig) mineThrough(last uint64) {
	r.t.Helper()
	for r.lm.currentSCN < last {
		tip := r.lm.currentSCN - r.lm.currentSCN%100 + 100
		r.mustCycle(tip)
		require.Equal(r.t, tip, r.lm.currentSCN)
	}
}

// readsFrom counts the contents queries that started just below start.
func (r *cycleRig) readsFrom(start uint64) (n int) {
	for _, q := range r.calls {
		if q.lo == start-1 {
			n++
		}
	}
	return n
}

// TestOldTransactionIsReadOnceAtCommit covers a transaction held open for many
// windows. Reading its redo again in every window makes each window slower
// than the one before, also when the transaction is idle. It must be read from
// its START while it is recent, then not until its COMMIT, which needs one more
// read. A ROLLBACK needs none. The checkpoint stays below its START meanwhile.
func TestOldTransactionIsReadOnceAtCommit(t *testing.T) {
	const (
		windows     = 15
		recentReads = 2 // the windows in which the transaction still counts as recent
	)
	tests := []struct {
		name    string
		lobOnly bool
		rows    []scriptRow
		reads   int
		want    []any
	}{
		{
			name:  "idle, then COMMIT",
			rows:  rowsOf(rowStart(1010, xidT), rowCommit(2550, xidT)),
			reads: recentReads + 1,
		},
		{
			name:  "idle, then ROLLBACK",
			rows:  rowsOf(rowStart(1010, xidT), rowRollback(2550, xidT)),
			reads: recentReads,
		},
		{
			name: "rows in several windows, then COMMIT",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1130, xidT, "B"),
				rsRow(1640, xidT, "C"), rsRow(2540, xidT, "D"), rowCommit(2550, xidT),
			),
			reads: recentReads + 1,
			want:  []any{"A", "B", "C", "D"},
		},
		{
			name: "rows in several windows, then ROLLBACK",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1640, xidT, "C"), rowRollback(2550, xidT),
			),
			reads: recentReads,
		},
		{
			name:    "LOB written over several windows, then COMMIT",
			lobOnly: true,
			rows: rowsOf(
				rowStart(1010, xidT), rowLOBInsert(1550, xidT), rowLocator(1560, xidT),
				rowLobWrite(1590, xidT, "hello", 1), rowLobWrite(1610, xidT, "world", 6), rowCommit(2550, xidT),
			),
			reads: recentReads + 1,
			want:  []any{"42"},
		},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			if test.lobOnly && !o.lob {
				continue
			}
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(test.rows...)
				for i := range windows {
					r.mustCycle(rigBase + uint64(i+1)*100)
					assert.Equal(t, uint64(1009), r.checkpoint(), "after window %d", i+1)
				}
				assert.Empty(t, r.pub.messages)
				assert.Equal(t, recentReads, r.readsFrom(1010), "reads from its START while it is open")

				r.mustCycle(2600)
				assert.Equal(t, test.reads, r.readsFrom(1010), "reads from its START in all")
				assert.Equal(t, test.want, r.ids())
				assert.Equal(t, o.ideal(t, 2600, test.rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	}
}

// TestRecoveredRowsOfOldTransaction checks which rows of an old transaction
// count as recovered. The connector drops its rows until the COMMIT, so such a
// row was not missed. A row that no window returned before was.
func TestRecoveredRowsOfOldTransaction(t *testing.T) {
	tests := []struct {
		name      string
		rows      []scriptRow
		want      []any
		eventless int64
		withRows  int64
	}{
		{
			name: "rows dropped until the COMMIT",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1640, xidT, "B"),
				rsRow(1740, xidT, "C"), rowCommit(2550, xidT),
			),
			want: []any{"A", "B", "C"},
		},
		{
			name: "rows dropped until the COMMIT, none before",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1640, xidT, "A"), rowCommit(2550, xidT)),
			want: []any{"A"},
		},
		{
			name: "row withheld until the read at the COMMIT",
			rows: rowsOf(
				rowStart(1010, xidT), rsRow(1020, xidT, "A"),
				rsRow(1640, xidT, "B").withheldUntil(17), rowCommit(2550, xidT),
			),
			want:     []any{"A", "B"},
			withRows: 1,
		},
		{
			name:      "only row withheld until the read at the COMMIT",
			rows:      rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(17), rowCommit(2550, xidT)),
			want:      []any{"A"},
			eventless: 1,
		},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				o, rec := metricsRig(t, o)
				r := o.newRig(t)
				r.script(test.rows...)
				r.mineThrough(2600)
				assert.Equal(t, test.want, r.ids())
				assert.Equal(t, test.eventless, recoveredCount(rec, recoveredInEventless))
				assert.Equal(t, test.withRows, recoveredCount(rec, recoveredInWithRows))
				assert.Len(t, recoveredLines(r), int(test.eventless+test.withRows))
			})
		}
	}
}

// TestShortTransactionsAreReadInTheNextWindow covers the common case on a busy
// database: a transaction that is open at the end of a window and commits in
// the next one. Its COMMIT must not cost an extra window.
func TestShortTransactionsAreReadInTheNextWindow(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			var want []any
			const windows = 10
			for i := range uint64(windows) {
				xid, id := fmt.Sprintf("3.1.%d", i+1), fmt.Sprintf("s%d", i)
				r.script(rowStart(1080+i*100, xid), rsRow(1090+i*100, xid, id), rowCommit(1120+i*100, xid))
				want = append(want, id)
			}
			for i := range uint64(windows + 1) {
				r.mustCycle(1100 + i*100)
				assert.Len(t, r.calls, int(i)+1, "one contents query per window")
			}
			assert.Equal(t, want, r.ids())
			assertClean(t, r)
		})
	}
}

// TestCommitsInOneWindowShareOneRead covers old transactions that commit in the
// same window, whatever the order of their STARTs. One read from the oldest
// START has the redo of all of them. They are published in commit order.
func TestCommitsInOneWindowShareOneRead(t *testing.T) {
	rows := rowsOf(
		rowStart(1010, xidV), rowStart(1020, xidT), rowStart(1030, xidU),
		rsRow(1040, xidT, "t1"), rsRow(1050, xidU, "u1"), rsRow(1060, xidV, "v1"),
		rsRow(1510, xidT, "t2"), rsRow(1520, xidU, "u2"), rsRow(1530, xidV, "v2"),
		rowCommit(1820, xidT),
		rowStart(1830, xidW), rsRow(1835, xidW, "w"), rowCommit(1840, xidW),
		rowCommit(1850, xidV), rowCommit(1860, xidU),
	)
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			r.mineThrough(1800)
			require.Empty(t, r.pub.messages)
			before := len(r.calls)
			r.mustCycle(1900)
			var reRead int
			for _, q := range r.calls[before:] {
				if q.lo < 1100 {
					reRead++
				}
			}
			assert.Equal(t, 1, reRead)
			assert.Equal(t, []any{"t1", "t2", "w", "v1", "v2", "u1", "u2"}, r.ids())
			// A replay can hold the checkpoint lower than one window would,
			// never higher.
			for i, want := range o.ideal(t, 1900, rows...) {
				got := deliveredOf(r.pub)[i]
				assert.LessOrEqual(t, got.checkpoint, want.checkpoint)
				got.checkpoint = want.checkpoint
				assert.Equal(t, want, got)
			}
			assertClean(t, r)
		})
	}
}

// TestReadAtCommitFails covers a read at COMMIT that does not complete.
// Nothing of the transaction may be published from what is buffered, and no
// later COMMIT may overtake it. The checkpoint must stay below its START, and
// the next attempt must read from the START again and publish everything once.
func TestReadAtCommitFails(t *testing.T) {
	rows := rowsOf(
		rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1540, xidT, "C"),
		rowCommit(1850, xidT),
		rowStart(1860, xidW), rsRow(1870, xidW, "w"), rowCommit(1880, xidW),
	)
	tests := []struct {
		name string
		// served is how many rows of the read at COMMIT are returned before err.
		served int
		err    error
	}{
		{"before any row", 0, errBoom},
		{"after some rows of the transaction", 3, errBoom},
		{"ORA-01368 after some rows of the transaction", 3, ora01368()},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rows...)
				r.mineThrough(1800)
				// The next window stops before the COMMIT, and the one after it is
				// the read at COMMIT.
				r.fail(len(r.calls)+2, test.served, test.err)
				if err := r.cycle(1900); test.err == errBoom {
					require.ErrorIs(t, err, errBoom)
				} else {
					require.NoError(t, err)
				}
				require.Equal(t, uint64(1009), r.calls[len(r.calls)-1].lo, "the read at COMMIT was reached")
				assert.Empty(t, r.pub.messages, "nothing is published by the failed read")
				assert.Equal(t, uint64(1009), r.checkpoint())

				before := len(r.calls)
				r.mustCycle(1900)
				assert.Equal(t, uint64(1009), r.calls[before].lo, "the retry starts at the START")
				assert.Equal(t, []any{"A", "B", "C", "w"}, r.ids())
				assert.Equal(t, o.ideal(t, 1900, rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	}
}

// TestReadAtCommitTimesOut covers a read at COMMIT that takes longer than the
// socket timeout. The same read runs again after a reconnect, so the caller
// must be able to tell it from a database that does not respond, and allow
// more time. The window that reaches the COMMIT does not re-read the
// transaction, so its timeout is not reported that way.
func TestReadAtCommitTimesOut(t *testing.T) {
	timeout := &net.OpError{Op: "read", Net: "tcp", Err: os.ErrDeadlineExceeded}
	tests := []struct {
		name string
		call int // the contents query that times out, from the window with the COMMIT on
		want bool
	}{
		{"window that reaches the COMMIT", 1, false},
		{"read at COMMIT", 2, true},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rowCommit(1850, xidT))...)
				r.mineThrough(1800)
				r.fail(len(r.calls)+test.call, 0, timeout)
				err := r.cycle(1900)
				require.True(t, IsSocketTimeout(err), "got %v", err)
				windowErr, ok := errors.AsType[*WindowTimeoutError](err)
				require.True(t, ok, "got %v", err)
				assert.Equal(t, test.want, windowErr.Replay)
				assert.Equal(t, uint64(1900), windowErr.EndSCN)
			})
		}
	}
}

// TestRowWithheldInOldTransaction covers a row that LogMiner withholds until
// more redo is read. Read from the START, the row has its own SCN. A window
// that starts past the row returns it later with another SCN, so a reader that
// buffers both publishes it twice, and one that uses neither loses it.
func TestRowWithheldInOldTransaction(t *testing.T) {
	const firstLateCall = 7
	rows := rowsOf(
		rowStart(1010, xidT), rsRow(1020, xidT, "A"),
		// The same row, as read from the START and as read by window (1600,1700].
		rsRow(1590, xidT, "B").withheldUntil(firstLateCall+1),
		groupRow(1610, xidT, "B", "rs-moved", 0).vanishingFrom(firstLateCall+1),
		rsRow(1720, xidT, "C"), rowCommit(1950, xidT),
	)
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			r.mineThrough(2000)
			assert.Equal(t, []any{"A", "B", "C"}, r.ids())
			assertClean(t, r)
		})
	}
}

// TestCommitOfOldTransactionInSmallWindow covers a COMMIT close to the tip of a
// quiet database. A window under min_scn_window_size is not mined, but a
// transaction whose COMMIT is known must not wait for more redo.
func TestCommitOfOldTransactionInSmallWindow(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.lm.cfg.MinSCNWindowSize = 50
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rowCommit(1890, xidT))
			r.mineThrough(1800)
			r.mustCycle(1900)
			assert.Equal(t, []any{"A"}, r.ids())
			assertClean(t, r)
		})
	}
}

// TestCommitBeforeMaxTransactionAge covers max_transaction_age and a
// transaction that commits in the window in which it passes the limit. The
// limit applies to transactions that are open at the start of a window, so its
// rows are delivered. One that is still open is discarded.
func TestCommitBeforeMaxTransactionAge(t *testing.T) {
	tests := []struct {
		name     string
		commit   uint64
		want     []any
		discards int
	}{
		{"committed in the window that passes the limit", 1850, []any{"A"}, 0},
		{"still open after that window", 1950, nil, 1},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxTransactionAge = 5 * time.Minute
				r.script(
					rowStart(1010, xidT).at(0), rsRow(1020, xidT, "A").at(0),
					rowStart(1810, xidU).at(6*time.Minute), rowCommit(1820, xidU).at(6*time.Minute),
					rowCommit(test.commit, xidT).at(6*time.Minute),
				)
				r.mineThrough(2000)
				assert.Equal(t, test.want, r.ids())
				assert.Len(t, r.logs.discardWarnings(), test.discards)
				assertClean(t, r)
			})
		}
	}
}

// TestRecentTransactionBehindACommit covers a recent transaction that commits
// after an old one, in a window whose redo spans more than
// max_transaction_age. Its COMMIT is only read by the next window, but it was
// open for less than the limit. So it must be delivered, not discarded.
func TestRecentTransactionBehindACommit(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			r.script(
				rowStart(1010, xidT).at(0), rsRow(1020, xidT, "A").at(0),
				rowStart(1030, xidV).at(0), rsRow(1040, xidV, "v").at(0),
				rowStart(1810, xidU).at(time.Minute), rsRow(1820, xidU, "u").at(time.Minute),
				rowCommit(1850, xidT).at(2*time.Minute),
				rowCommit(1860, xidU).at(3*time.Minute),
				rowCommit(1870, xidV).at(8*time.Minute),
			)
			r.mineThrough(1900)
			assert.Equal(t, []any{"A", "u", "v"}, r.ids())
			assert.Empty(t, r.logs.discardWarnings())
			assertClean(t, r)
		})
	}
}

// TestMaxTransactionAgeRandomised covers max_transaction_age with random
// transactions. Old and recent ones end close together, while the redo time
// moves by minutes, so that many of them end in one window. A transaction that
// commits within the limit must be delivered whole, once and in commit order.
// One that passes the limit can be discarded, but never in part.
func TestMaxTransactionAgeRandomised(t *testing.T) {
	const (
		seeds = 100
		limit = 5 * time.Minute
		busy  = 700 // the offset from rigBase where the transactions start to end
		last  = 900 // the offset of the last row
	)
	type plan struct {
		xid      string
		ids      []any
		commit   uint64
		age      time.Duration
		rollback bool
	}
	tests := []struct {
		name string
		err  error
	}{
		{"no error", nil},
		{"ORA-01368", ora01368()},
	}
	run := func(t *testing.T, o rigOpts, seed int64, fault error) {
		rng := rand.New(rand.NewSource(seed))
		// The redo time stands still until the transactions start to end.
		var clock [last + 1]time.Duration
		for i := busy; i <= last; i++ {
			clock[i] = clock[i-1]
			if rng.Intn(40) == 0 {
				clock[i] += time.Duration(1+rng.Intn(3)) * time.Minute
			}
		}
		used := map[int]bool{}
		// pick returns an unused offset in [lo, hi).
		pick := func(lo, hi int) int {
			for {
				if n := lo + rng.Intn(hi-lo); !used[n] {
					used[n] = true
					return n
				}
			}
		}

		r := o.newRig(t)
		r.lm.cfg.MaxTransactionAge = limit
		r.slotXIDs = rng.Intn(2) == 0
		var plans []plan
		old := 2 + rng.Intn(3)
		for i := range old + 1 + rng.Intn(3) {
			start, end := pick(1, 200), pick(busy, last)
			if i >= old {
				start = pick(busy-50, last-50)
				end = pick(start+1, last+1)
			}
			p := plan{
				xid: fmt.Sprintf("3.%d.7", i+1), commit: rigBase + uint64(end),
				age: clock[end] - clock[start], rollback: rng.Intn(5) == 0,
			}
			r.script(rowStart(rigBase+uint64(start), p.xid).at(clock[start]))
			// The rows can share their SCN with rows of other transactions.
			offsets := make([]int, 1+rng.Intn(3))
			for j := range offsets {
				offsets[j] = start + rng.Intn(end-start)
			}
			slices.Sort(offsets)
			for j, n := range offsets {
				id := fmt.Sprintf("%s/%d", p.xid, j)
				row := rsRow(rigBase+uint64(n), p.xid, id).at(clock[n])
				if rng.Intn(4) == 0 {
					row = row.withheldUntil(2 + rng.Intn(10))
					row.end = p.commit
				}
				r.script(row)
				p.ids = append(p.ids, id)
			}
			endRow := rowCommit(p.commit, p.xid)
			if p.rollback {
				endRow = rowRollback(p.commit, p.xid)
			}
			r.script(endRow.at(clock[end]))
			plans = append(plans, p)
		}
		if fault != nil {
			r.fail(2+rng.Intn(12), rng.Intn(10), fault)
		}

		const final = rigBase + last + 100
		for tip := rigBase; r.lm.currentSCN < final; {
			// A window that fails with ORA-01368 leaves the position where it was.
			if r.lm.currentSCN == tip {
				tip = min(tip+50+uint64(rng.Intn(250)), final)
			}
			r.mustCycle(tip)
		}

		slices.SortFunc(plans, func(a, b plan) int { return int(a.commit) - int(b.commit) })
		got := r.ids()
		var want []any
		for _, p := range plans {
			delivered := slices.ContainsFunc(p.ids, func(id any) bool { return slices.Contains(got, id) })
			if !p.rollback && (p.age <= limit || delivered) {
				want = append(want, p.ids...)
			}
		}
		assert.Equal(t, want, got)
		assertClean(t, r)
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			for seed := range int64(seeds) {
				t.Run(fmt.Sprintf("%s/%s/seed=%d", test.name, o.name(), seed), func(t *testing.T) {
					run(t, o, seed, test.err)
				})
			}
		}
	}
}

// TestLogRecycledAfterACommit covers a window that reads the COMMIT of an old
// transaction and rows after it, and then fails with ORA-01368. The rows after
// the COMMIT are not published yet, so the retry must read them again.
func TestLogRecycledAfterACommit(t *testing.T) {
	rows := rowsOf(
		rowStart(1010, xidT), rsRow(1020, xidT, "A"), rowCommit(1850, xidT),
		rowStart(1860, xidW), rsRow(1870, xidW, "w"), rowCommit(1880, xidW),
	)
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			r.mineThrough(1800)
			r.fail(len(r.calls)+1, 4, ora01368())
			r.mustCycle(1900)
			assert.Equal(t, []any{"A", "w"}, r.ids())
			assert.Equal(t, o.ideal(t, 1900, rows...), deliveredOf(r.pub))
			assertClean(t, r)
		})
	}
}

// TestTransactionsAtTheSCNOfACommit covers a transaction that commits at the
// same SCN as an old transaction. The window stops before that SCN and reads it
// again, so what it already published there must not be published twice.
func TestTransactionsAtTheSCNOfACommit(t *testing.T) {
	rows := rowsOf(
		rowStart(1010, xidT), rsRow(1020, xidT, "A"),
		rowStart(1840, xidU), rsRow(1845, xidU, "u"),
		rowCommit(1850, xidU),
		rowCommit(1850, xidT),
		rowStart(1850, xidV), rsRow(1850, xidV, "v"), rowCommit(1851, xidV),
	)
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			r.mineThrough(1900)
			assert.Equal(t, []any{"u", "A", "v"}, r.ids())
			assertClean(t, r)
		})
	}
}

// TestRollbackWithoutSequence covers a window that has the ROLLBACK of an old
// transaction and not its START. LogMiner then returns the rows of the ROLLBACK
// with only the undo slot in the XID, and 4294967295 as the sequence. The old
// transaction must still end, or it holds the checkpoint until a restart.
//
// Such a ROLLBACK can also be of another transaction, in another container, or
// a change that LogMiner misread. So the old transaction must not be dropped
// because of it.
func TestRollbackWithoutSequence(t *testing.T) {
	const (
		oldTxn    = "7.3.21"
		slotRow   = "7.3.4294967295"
		readAtEnd = 10 // the contents query that reads from the START again
	)
	// The undo of the row of the old transaction, then its ROLLBACK, as read
	// without the START.
	forward := rowsOf(rowInsert(1840, slotRow, "undo"), rowRollback(1850, slotRow))
	tests := []struct {
		name  string
		rows  []scriptRow
		reads int
		want  []any
	}{
		{
			name: "of the old transaction",
			rows: rowsOf(
				rowStart(1010, oldTxn), rsRow(1020, oldTxn, "A"),
				forward[0].vanishingFrom(readAtEnd), forward[1].vanishingFrom(readAtEnd),
				rowRollback(1850, oldTxn).withheldUntil(readAtEnd),
			),
			reads: 3,
			want:  []any{"s"},
		},
		{
			name: "of another transaction",
			rows: rowsOf(
				rowStart(1010, oldTxn), rsRow(1020, oldTxn, "A"), forward[1], rowCommit(2050, oldTxn),
			),
			reads: 4,
			want:  []any{"s", "A"},
		},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(test.rows...)
				r.script(rowStart(1910, xidU), rsRow(1920, xidU, "s"), rowCommit(1930, xidU))
				r.mineThrough(2100)
				assert.Equal(t, test.want, r.ids())
				assert.Equal(t, test.reads, r.readsFrom(1010), "reads from the START")
				assert.Equal(t, uint64(2100), r.checkpoint())
				assertClean(t, r)
			})
		}
	}
}

// TestOldTransactionHoldsCheckpoint checks that transactions that commit while
// an old one is open are published in the meantime, with a checkpoint below the
// START of the old one. A restart from it reads the old transaction again.
func TestOldTransactionHoldsCheckpoint(t *testing.T) {
	rows := []scriptRow{rowStart(1010, xidT), rsRow(1020, xidT, "A"), rowCommit(2050, xidT)}
	for i := range uint64(8) {
		xid := fmt.Sprintf("3.1.%d", i+1)
		rows = append(rows, rowStart(1210+i*100, xid), rsRow(1220+i*100, xid, fmt.Sprintf("s%d", i)), rowCommit(1230+i*100, xid))
	}
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			for tip := uint64(1100); tip <= 2000; tip += 100 {
				r.mustCycle(tip)
				assert.Equal(t, uint64(1009), r.checkpoint(), "tip %d", tip)
			}
			require.Len(t, r.pub.messages, 8)
			for _, m := range r.pub.messages {
				assert.Equal(t, uint64(1009), uint64(m.CheckpointSCN))
			}
			require.Contains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))

			// A new process resumes from the checkpoint and gets the row of T.
			next := o.newRig(t)
			next.script(rows...)
			next.lm.currentSCN = r.checkpoint()
			next.mineThrough(2100)
			ids := next.ids()
			require.Len(t, ids, 9)
			assert.Equal(t, "A", ids[8], "in commit order")
			assertClean(t, next)
		})
	}
}

// TestMisreadRollbackDoesNotEndTransaction covers a session that starts in the
// middle of a transaction, at the SCN of a ROLLBACK TO SAVEPOINT. LogMiner then
// returns the next change as a ROLLBACK without a sequence number in the XID.
// The transaction is still open, so its rows must be delivered at its COMMIT.
func TestMisreadRollbackDoesNotEndTransaction(t *testing.T) {
	tests := []struct {
		name   string
		commit uint64
	}{
		{name: "COMMIT in the same window", commit: 1590},
		{name: "COMMIT in a later window", commit: 1850},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				rows := rowsOf(
					rowStart(1010, xidT), rsRow(1020, xidT, "A"),
					rsRow(1550, xidT, "B").misreadMidway(), rowCommit(test.commit, xidT),
				)
				r.script(rows...)
				r.mineThrough(2000)
				assert.Equal(t, []any{"A", "B"}, r.ids())
				assertClean(t, r)
			})
		}
	}
}
