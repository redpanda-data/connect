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
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// TestClearedTransactionIsNotReRead covers a long transaction on other tables.
// It has nothing to deliver, so it must not cost a re-read or an extra window,
// neither while it is recent nor at its end. It still holds the checkpoint
// below its START, because nothing is known about its next change.
func TestClearedTransactionIsNotReRead(t *testing.T) {
	const slotRow = "1.1.4294967295"
	tests := []struct {
		name  string
		rows  []scriptRow
		reads int
	}{
		{
			name: "COMMIT",
			rows: rowsOf(rowStart(1010, xidT), rowCommit(2550, xidT)),
		},
		{
			name: "ROLLBACK",
			rows: rowsOf(rowStart(1010, xidT), rowRollback(2550, xidT)),
		},
		{
			// Without the sequence number, only a re-read shows that it ended.
			name: "ROLLBACK without sequence",
			rows: rowsOf(
				rowStart(1010, xidT), rowRollback(2550, slotRow).vanishingFrom(17), rowRollback(2550, xidT).withheldUntil(17),
			),
			reads: 1,
		},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.useLocks(nil)
				r.script(test.rows...)
				for i := range uint64(15) {
					r.mustCycle(rigBase + (i+1)*100)
					assert.Equal(t, rigBase+(i+1)*100, r.lm.currentSCN, "one cycle per window")
					assert.Equal(t, uint64(1009), r.checkpoint(), "after window %d", i+1)
				}
				assert.Zero(t, r.readsFrom(1010), "reads from its START while it is open")
				r.mustCycle(2600)
				assert.Equal(t, test.reads, r.readsFrom(1010), "reads from its START in all")
				assert.Len(t, r.calls, 16+test.reads)
				assert.Empty(t, r.pub.messages)
				assertClean(t, r)
			})
		}
	}
}

// TestClearedTransactionThatEnded covers a transaction that GV$TRANSACTION no
// longer has. The window that can have its COMMIT re-reads it at once, but not
// if a lock check cleared it, because it then has nothing to deliver.
func TestClearedTransactionThatEnded(t *testing.T) {
	tests := []struct {
		name  string
		row   uint64 // the SCN of its change of the captured table, or 0
		undo  uint64 // the SCN at which that change is undone, or 0
		reads int
		stops int
		want  []any
	}{
		{name: "no captured change"},
		{name: "captured change in an earlier window", row: 2250, reads: 1, want: []any{"A"}},
		// It is cleared again, but the reader dropped its rows.
		{name: "undone change in an earlier window", row: 2250, undo: 2260, reads: 1, want: []any{"A", "A"}},
		// Nothing shows the change before the window reads it.
		{name: "captured change in the window of the COMMIT", row: 2420, reads: 1, stops: 1, want: []any{"A"}},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := newEndedRig(t, o)
				r.useLocks(map[string]uint64{xidT: test.undo})
				rows := rowsOf(rowStart(2010, xidT))
				if test.row != 0 {
					rows = append(rows, rsRow(test.row, xidT, "A"))
				}
				if test.undo != 0 {
					rows = append(rows, groupRow(test.undo, xidT, "A", "rs-undo", 0))
				}
				r.script(append(rows, rowCommit(2450, xidT))...)
				r.mineTo(2900)

				assert.Equal(t, test.reads, r.readsFrom(2010), "reads from its START")
				assert.Equal(t, test.stops, r.stops, "windows that stopped at its COMMIT")
				assert.Equal(t, test.want, r.ids())
				assertClean(t, r.cycleRig)
			})
		}
	}
}

// TestClearedTransactionThatChangesACapturedTable covers a transaction that is
// cleared in several windows and then changes a captured table. Whatever the
// window that starts in its middle returns, each row must be delivered once,
// as one read from the START would deliver it.
func TestClearedTransactionThatChangesACapturedTable(t *testing.T) {
	const undone = 1530
	tests := []struct {
		name string
		rows []scriptRow
		// undone is the SCN from which the first captured row is undone.
		undone uint64
		want   []any
	}{
		{
			name: "COMMIT in the same window",
			rows: rowsOf(rsRow(1550, xidT, "A"), rsRow(1560, xidT, "B"), rowCommit(1590, xidT)),
			want: []any{"A", "B"},
		},
		{
			name: "COMMIT in the next window",
			rows: rowsOf(rsRow(1550, xidT, "A"), rsRow(1650, xidT, "B"), rowCommit(1690, xidT)),
			want: []any{"A", "B"},
		},
		{
			name: "COMMIT many windows later",
			rows: rowsOf(rsRow(1550, xidT, "A"), rsRow(1850, xidT, "B"), rowCommit(2190, xidT)),
			want: []any{"A", "B"},
		},
		{
			name: "row withheld until the COMMIT",
			rows: rowsOf(scriptRow{end: 1890}.of(rsRow(1590, xidT, "A").withheldUntil(1000)), rowCommit(1890, xidT)),
			want: []any{"A"},
		},
		{
			name: "all rows misread, COMMIT in the same window",
			rows: rowsOf(rsRow(1550, xidT, "A").misreadMidway(), rowCommit(1590, xidT)),
			want: []any{"A"},
		},
		{
			name: "all rows misread, COMMIT in a later window",
			rows: rowsOf(rsRow(1550, xidT, "A").misreadMidway(), rowCommit(1790, xidT)),
			want: []any{"A"},
		},
		{
			name: "COMMIT misread",
			rows: rowsOf(rsRow(1550, xidT, "A"), rowCommit(1790, xidT).misreadMidway()),
			want: []any{"A"},
		},
		{
			name: "two rows, the first misread and the second incomplete",
			rows: rowsOf(
				rsRow(1550, xidT, "A").misreadMidway(),
				rsRow(1560, xidT, "part of B").vanishingFrom(7), rsRow(1560, xidT, "B").withheldUntil(7),
				rowCommit(1590, xidT),
			),
			want: []any{"A", "B"},
		},
		{
			name:   "released its lock after an earlier row",
			rows:   rowsOf(rsRow(1520, xidT, "undone"), groupRow(undone, xidT, "undone", "rs-undo", 0), rsRow(1850, xidT, "A"), rowCommit(1890, xidT)),
			undone: undone,
			want:   []any{"undone", "undone", "A"},
		},
		{
			name: "ROLLBACK",
			rows: rowsOf(rsRow(1550, xidT, "A"), rowRollback(1890, xidT)),
		},
	}
	for _, test := range tests {
		for _, o := range allVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.useLocks(map[string]uint64{xidT: test.undone})
				rows := append(rowsOf(rowStart(1010, xidT)), test.rows...)
				// Another transaction commits after it, and must stay after it.
				rows = append(rows, rowStart(2210, xidU), rsRow(2220, xidU, "last"), rowCommit(2230, xidU))
				r.script(rows...)
				for tip := uint64(1100); tip <= 2300; tip += 100 {
					r.mustCycle(tip)
				}
				assert.Equal(t, append(test.want, "last"), r.ids())
				assertClean(t, r)
			})
		}
	}
}

// TestCheckWithoutAnAnswer covers a transaction that no check clears. It must
// be re-read as if there was no check.
func TestCheckWithoutAnAnswer(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.lm.newLockChecks = func() []lockCheck {
				return []lockCheck{{scn: r.fc.scn(), clear: []sqlredo.TransactionID{xidU}}}
			}
			r.script(rowStart(1010, xidT), rowCommit(1850, xidT))
			for tip := uint64(1100); tip <= 1900; tip += 100 {
				r.mustCycle(tip)
			}
			assert.Equal(t, 3, r.readsFrom(1010), "in two windows while it is recent, and at its COMMIT")
			assertClean(t, r)
		})
	}
}

// TestOldCheckIsNotUsed covers a window that stops part way with ORA-01368, so
// the next one starts above the SCN of the check that cleared a transaction.
// The first window did not return the row the transaction made in between, and
// the second one starts after it. Only a re-read from the START has it.
func TestOldCheckIsNotUsed(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			r.script(
				rowStart(1010, xidT),
				rowStart(1530, xidU), rsRow(1535, xidU, "u"), rowCommit(1540, xidU),
				rowCommit(1590, xidT),
			)
			for tip := uint64(1100); tip <= 1500; tip += 100 {
				r.mustCycle(tip)
			}
			require.Contains(t, r.lm.clearBelow, sqlredo.TransactionID(xidT))
			failing := len(r.calls) + 1
			r.script(rsRow(1520, xidT, "A").withheldUntil(failing + 1))
			r.fail(failing, 3, ora01368())
			r.mustCycle(1600)
			require.Equal(t, uint64(1539), r.lm.currentSCN)
			r.mustCycle(1600)
			assert.Equal(t, []any{"u", "A"}, r.ids())
			assertClean(t, r)
		})
	}
}

// TestCarriedOverReplayIsNotCleared covers a replay that fails after it reset a
// transaction. The retry must replay the transaction again, even if its locks
// clear it by then.
func TestCarriedOverReplayIsNotCleared(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			// The check fails until the replay has failed.
			r.useLocks(nil)
			locks, on := r.lm.newLockChecks, false
			r.lm.newLockChecks = func() []lockCheck {
				if !on {
					return nil
				}
				return locks()
			}
			r.script(rowStart(1010, xidT), rowCommit(1450, xidT))
			r.mustCycle(1100)
			r.fail(2, 0, errBoom)
			require.ErrorIs(t, r.cycle(1200), errBoom)
			require.NotNil(t, r.lm.lobReplay)
			on = true
			r.mustCycle(1200)
			assert.Equal(t, uint64(1009), r.calls[len(r.calls)-1].lo, "the retry starts at the START")
			before := r.readsFrom(1010)
			for tip := uint64(1300); tip <= 1500; tip += 100 {
				r.mustCycle(tip)
			}
			assert.Equal(t, before, r.readsFrom(1010), "cleared after the replay is done")
			assertClean(t, r)
		})
	}
}

// TestCheckAfterRestart covers a reader that resumes from the checkpoint with
// what an earlier one left in a cache resource. The position is below the START
// of every open transaction, so the rows are read again.
func TestCheckAfterRestart(t *testing.T) {
	rows := rowsOf(rowStart(1010, xidT), rsRow(1550, xidT, "A"), rowCommit(1850, xidT))
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			r.script(rows...)
			for tip := uint64(1100); tip <= 1700; tip += 100 {
				r.mustCycle(tip)
			}
			require.Equal(t, uint64(1009), r.checkpoint())

			next := o.newRig(t)
			next.lm.txnCache = r.lm.txnCache
			next.useLocks(nil)
			next.script(rows...)
			next.lm.currentSCN = r.checkpoint()
			for tip := uint64(1800); tip <= 2000; tip += 100 {
				next.mustCycle(tip)
			}
			assert.Equal(t, []any{"A"}, next.ids())
			assertClean(t, next)
		})
	}
}

// TestLockCheckRandomised runs random transactions through random windows with
// the lock check on. Any row can be withheld until the COMMIT, and any row or
// COMMIT can be misread in a window that starts in the middle of its
// transaction. Every committed row must be delivered once, in redo order.
func TestLockCheckRandomised(t *testing.T) {
	const windows = 9
	var cleared int
	for _, o := range allVariants() {
		for seed := int64(1); seed <= 150; seed++ {
			t.Run(fmt.Sprintf("%s/seed=%d", o.name(), seed), func(t *testing.T) {
				rng := rand.New(rand.NewSource(seed))
				scns := rng.Perm(windows*100 - 10)
				want := map[string][]any{}
				var all []scriptRow
				for i := range 2 + rng.Intn(4) {
					// Slot 1 is shared by transactions that follow each other.
					xid := fmt.Sprintf("3.%d.7", i+1)
					sc := slices.Clone(scns[:2+rng.Intn(5)])
					scns = scns[len(sc):]
					slices.Sort(sc)
					for j := range sc {
						sc[j] += int(rigBase) + 1
					}
					end := uint64(sc[len(sc)-1])
					last := rowCommit(end, xid)
					committed := rng.Intn(4) != 0
					if !committed {
						last = rowRollback(end, xid)
					} else if rng.Intn(3) == 0 {
						last = last.misreadMidway()
					}
					all = append(all, rowStart(uint64(sc[0]), xid), last)
					for j, scn := range sc[1 : len(sc)-1] {
						id := fmt.Sprintf("%s/%d", xid, j)
						row := rsRow(uint64(scn), xid, id)
						switch rng.Intn(4) {
						case 0:
							row = scriptRow{end: end}.of(row.withheldUntil(1000))
						case 1:
							row = row.misreadMidway()
						}
						all = append(all, row)
						if committed {
							want[xid] = append(want[xid], id)
						}
					}
				}
				r := o.newRig(t)
				r.slotXIDs = true
				r.useLocks(nil)
				if rng.Intn(2) == 0 {
					r.lm.cfg.PDBName = "TESTPDB"
				}
				if rng.Intn(2) == 0 {
					r.checkEvery = 1 + uint64(rng.Intn(60))
				}
				if rng.Intn(2) == 0 {
					r.unwritten = uint64(rng.Intn(150))
				}
				lags := rng.Intn(2) == 0
				if lags {
					r.lm.cfg.SCNWindowSize = 30 + rng.Intn(150)
				}
				r.script(all...)
				fails := rng.Intn(2) == 0
				if fails {
					r.fail(2+rng.Intn(8), rng.Intn(6), []error{errBoom, ora01368()}[rng.Intn(2)])
				}
				for w := range windows + 1 {
					tip := rigBase + uint64(w+1)*100
					cycles := 3
					switch {
					case w == windows:
						cycles = 40 // enough to catch up in the smallest windows
					case lags:
						cycles = 1
					}
					for range cycles {
						if err := r.cycle(tip); err != nil {
							require.ErrorIs(t, err, errBoom)
						}
					}
					cleared += len(r.lm.deferral.clear)
				}
				require.Equal(t, rigBase+uint64(windows+1)*100, r.lm.currentSCN)
				got := map[string][]any{}
				for _, m := range r.pub.messages {
					id := m.Data.(map[string]any)["ID"]
					// A read that fails after a COMMIT can deliver rows of that
					// transaction again. This has nothing to do with the locks.
					if !fails || !slices.Contains(got[m.TransactionID], id) {
						got[m.TransactionID] = append(got[m.TransactionID], id)
					}
				}
				assert.Equal(t, want, got)
				assertClean(t, r)
				if t.Failed() {
					for _, row := range r.rows {
						t.Logf("scn=%d xid=%s op=%d hide=%d misread=%t sql=%s", row.scn, row.xid, row.op, row.hide, row.misread, row.sql)
					}
				}
			})
		}
	}
	assert.Greater(t, cleared, 100, "the check must be used")
}

// TestClearedTransactionBehindACommit covers a cleared transaction that
// commits after an old one, in the same window. The window stops at the first
// COMMIT, so the second one must wait for the next window and must not move the
// clock. Otherwise the recent transaction between them is discarded.
func TestClearedTransactionBehindACommit(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			r.script(
				rowStart(1010, xidT).at(0), rsRow(1020, xidT, "A").at(0),
				rowStart(1030, xidV).at(0),
				rowStart(1810, xidU).at(time.Minute), rsRow(1820, xidU, "u").at(time.Minute),
				rowCommit(1850, xidT).at(2*time.Minute),
				rowCommit(1860, xidU).at(3*time.Minute),
				rowCommit(1870, xidV).at(8*time.Minute),
			)
			r.mineThrough(1900)
			assert.Equal(t, []any{"A", "u"}, r.ids())
			assert.Empty(t, r.logs.discardWarnings())
			assertClean(t, r)
		})
	}
}

// TestClearTransactions covers what a clean lock check is not enough for: the
// position reached the check, or the reader already holds something of the
// transaction, which it must deliver or rebuild.
func TestClearTransactions(t *testing.T) {
	tests := []struct {
		name  string
		below uint64
		setup func(lm *LogMiner)
		txn   OpenTransaction
		want  bool
	}{
		{name: "check above the position", below: 101, want: true},
		{name: "check at the position", below: 100},
		{name: "no check"},
		{name: "buffered rows", below: 101, txn: OpenTransaction{HasEvents: true}},
		{
			name: "LOB state", below: 101,
			setup: func(lm *LogMiner) { lm.lobStates[xidT] = sqlredo.NewTxnLOBState() },
		},
		{
			name: "LOB_WRITE before its INSERT", below: 101,
			setup: func(lm *LogMiner) { lm.pendingLOBWrites[xidT] = []*sqlredo.RedoEvent{{}} },
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm := newLogMiner(&publisherStub{}, newTestCaches()["in memory"](0))
			lm.currentSCN = 100
			lm.clearBelow = map[sqlredo.TransactionID]uint64{xidT: test.below}
			if test.setup != nil {
				test.setup(lm)
			}
			cleared := lm.clearTransactions(map[sqlredo.TransactionID]OpenTransaction{xidT: test.txn})
			assert.Equal(t, test.want, len(cleared) == 1)
		})
	}
}

// stuckDriver opens connections on which the first query of a lock check does
// not return before release is closed, as on a socket that stopped responding.
type stuckDriver struct {
	conn    *fakeConn
	stuck   chan struct{} // gets a value when a lock check is stuck
	release chan struct{}
}

func (d *stuckDriver) Open(string) (driver.Conn, error) { return &stuckConn{d.conn, d}, nil }

type stuckConn struct {
	*fakeConn
	d *stuckDriver
}

func (c *stuckConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if strings.Contains(query, "CURRENT_SCN") && query != currentSCNQuery {
		c.d.stuck <- struct{}{}
		<-c.d.release
	}
	return c.fakeConn.QueryContext(ctx, query, args)
}

// TestReadChangesDoesNotWaitForLockCheck checks that the reader can stop while
// a lock check waits for the database. The input reconnects only after the
// reader has stopped, so a wait here would add to each reconnect.
func TestReadChangesDoesNotWaitForLockCheck(t *testing.T) {
	d := &stuckDriver{conn: &fakeConn{currentSCN: 100}, stuck: make(chan struct{}, 1), release: make(chan struct{})}
	name := fmt.Sprintf("stuckoracle_%d", fakeDriverSeq.Add(1))
	sql.Register(name, d)
	db, err := sql.Open(name, "")
	require.NoError(t, err)
	t.Cleanup(func() { close(d.release); _ = db.Close() })
	cfg := NewDefaultConfig()
	cfg.MiningBackoffInterval = time.Minute
	lm := NewMiner(db, nil, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), (&logRecorder{}).logger())

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- lm.ReadChanges(ctx, 100) }()
	select {
	case <-d.stuck:
	case <-time.After(5 * time.Second):
		require.Fail(t, "no lock check started")
	}
	cancel()
	select {
	case err := <-errCh:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(5 * time.Second):
		require.Fail(t, "ReadChanges waits for the lock check")
	}
}

// TestClearedTransactionWhileTheReaderLags covers a reader that is behind the
// database, so that its windows end below the last lock check. The transaction
// commits before the check of the window that has the COMMIT, so only the check
// before it saw the transaction. That window must start below it.
//
// This works as long as the database moves by less than half a window between
// two checks. Otherwise the transaction can cost a re-read, which is always safe.
func TestClearedTransactionWhileTheReaderLags(t *testing.T) {
	for _, o := range allVariants() {
		if o.strategy == WindowStrategyRedoVolume {
			continue // The rig has one log, so nothing caps these windows.
		}
		for commit := uint64(1705); commit < 2600; commit += 5 {
			t.Run(fmt.Sprintf("%s/COMMIT at %d", o.name(), commit), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.SCNWindowSize = 210
				r.useLocks(nil)
				r.script(
					rowStart(1010, xidT), rowCommit(commit, xidT),
					rowStart(2202, xidU), rsRow(2211, xidU, "s"), rowCommit(2222, xidU),
				)
				// The reader starts 490 behind the database, and catches up slowly.
				for tip := uint64(1700); tip <= 2700; tip += 100 {
					r.mustCycle(tip)
				}
				for range 3 {
					r.mustCycle(2700)
				}
				assert.Zero(t, r.readsFrom(1010), "reads from its START")
				assert.Equal(t, []any{"s"}, r.ids())
				assert.Equal(t, uint64(2700), r.checkpoint())
				assertClean(t, r)
			})
		}
	}
}

// TestClearedTransactionThatEndsInUnwrittenRedo covers a reader that has read
// all written redo. The database is always some SCNs ahead of that, so the last
// check is above the window. A transaction that commits between the two must
// still be cleared, by one of the checks in the window.
func TestClearedTransactionThatEndsInUnwrittenRedo(t *testing.T) {
	for _, o := range allVariants() {
		for commit := uint64(1405); commit < 2300; commit += 5 {
			t.Run(fmt.Sprintf("%s/COMMIT at %d", o.name(), commit), func(t *testing.T) {
				r := o.newRig(t)
				r.useLocks(nil)
				r.checkEvery, r.unwritten = 17, 40
				r.script(rowStart(1010, xidT), rowCommit(commit, xidT))
				for tip := uint64(1100); tip <= 2400; tip += 100 {
					r.mustCycle(tip)
				}
				r.mustCycle(2401)
				assert.Zero(t, r.readsFrom(1010), "reads from its START")
				assert.Equal(t, uint64(2401), r.checkpoint())
				assertClean(t, r)
			})
		}
	}
}

// TestReaderCatchesUpWithClearedTransactions covers a reader that lags while
// cleared transactions end one after another. Windows end at a lock check for
// them, but must still cover several checks, or the reader never catches up.
func TestReaderCatchesUpWithClearedTransactions(t *testing.T) {
	for _, o := range allVariants() {
		if o.strategy == WindowStrategyRedoVolume {
			continue // The rig has one log, so nothing caps these windows.
		}
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			for i := range uint64(12) {
				xid := fmt.Sprintf("5.%d.1", i+1)
				r.script(rowStart(1010+i, xid), rowCommit(1550+i*100, xid))
			}
			r.lm.cfg.SCNWindowSize = 50
			tip := uint64(1300)
			for ; tip <= 2000; tip += 100 {
				r.mustCycle(tip)
			}
			require.Less(t, r.lm.currentSCN, uint64(1450), "the reader lags")

			r.lm.cfg.SCNWindowSize = 1000
			r.mustCycle(tip)
			assert.GreaterOrEqual(t, r.lm.currentSCN, tip-100, "one window covers all checks but the last")
			r.mustCycle(tip)
			assert.Equal(t, tip, r.lm.currentSCN)
			for range 10 {
				tip += 100
				r.mustCycle(tip)
			}
			assert.Zero(t, r.readsFrom(1010), "reads from the first START")
			assert.Equal(t, tip, r.checkpoint())
			assertClean(t, r)
		})
	}
}

// TestQuietDatabaseMakesProgress covers a database where only CURRENT_SCN
// moves. Windows end below it, and the position and the checkpoint must still
// follow it.
func TestQuietDatabaseMakesProgress(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			for tip := rigBase + 1; tip <= rigBase+5; tip++ {
				r.mustCycle(tip)
				assert.Equal(t, tip, r.checkpoint())
			}
			// Redo that is not written yet caps the window lower than the check.
			r.unwritten = 50
			r.mustCycle(1050)
			assert.Equal(t, uint64(1050), r.checkpoint())
			r.mustCycle(1051)
			assert.Equal(t, uint64(1051), r.checkpoint())
		})
	}
}

// TestWindowThatEndsAtACheckIsCaughtUp covers a reader that has read up to the
// tip, apart from the redo above the last lock check. The database has nothing
// more for it, so it must wait for backoff_interval as without the check.
func TestWindowThatEndsAtACheckIsCaughtUp(t *testing.T) {
	for _, o := range allVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.useLocks(nil)
			r.script(rowStart(1010, xidT))
			r.mustCycle(1100)
			// The only new check is below the tip.
			r.lm.newLockChecks = func() []lockCheck {
				return []lockCheck{{scn: 1190, clear: []sqlredo.TransactionID{xidT}}}
			}
			r.fc.writtenRedoSCN = 1201
			r.fc.setCurrentSCN(1300)
			r.lm.windowSize = r.lm.cfg.SCNWindowSize // as cycle does
			caughtUp, err := r.lm.miningCycle(t.Context(), r.conn)
			require.NoError(t, err)
			assert.Equal(t, uint64(1189), r.lm.currentSCN)
			assert.True(t, caughtUp)
		})
	}
}

// TestEndAtLastCheck covers where a window from 100 to 200 ends, with a
// transaction that the check at SCN below cleared.
func TestEndAtLastCheck(t *testing.T) {
	tests := []struct {
		name   string
		below  uint64
		checks []uint64
		want   uint64
	}{
		{name: "just below the last check in the window", below: 180, checks: []uint64{160, 180}, want: 179},
		{name: "the check just above the window did not clear it", below: 180, checks: []uint64{160, 180, 201}, want: 200},
		{name: "a check above the window cleared it", below: 201, checks: []uint64{180, 201}, want: 200},
		{name: "the window keeps half of its range", below: 150, checks: []uint64{150}, want: 200},
		{name: "a check just above the position", below: 101, checks: []uint64{101}, want: 200},
		{name: "no transaction is clear", checks: []uint64{180}, want: 200},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm := newLogMiner(&publisherStub{}, newTestCaches()["in memory"](0))
			lm.currentSCN = 100
			require.NoError(t, lm.txnCache.StartTransaction(t.Context(), xidT, 50))
			lm.clearBelow = map[sqlredo.TransactionID]uint64{xidT: test.below}
			lm.lockChecks = test.checks
			assert.Equal(t, test.want, lm.endAtLastCheck(200))
		})
	}
}
