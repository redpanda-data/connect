// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"fmt"
	"log/slog"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// This file tests max_eventless_transaction_age beyond TestMaxEventlessTransactionAge:
// what is never forgotten, what a forgotten transaction does later, and where
// the replay and the checkpoint go.

const eventlessLimit = 5 * time.Minute

// clockRows has T start with no row, and U move the newest redo time to ten
// minutes after T started, so T is over eventlessLimit from the second window.
func clockRows() []scriptRow {
	return []scriptRow{
		rowStart(1010, xidT),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
	}
}

// newForgetRig is a rig with max_eventless_transaction_age set and rows
// scripted.
func (o rigOpts) newForgetRig(t *testing.T, rows ...scriptRow) *cycleRig {
	t.Helper()
	r := o.newRig(t)
	r.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
	r.script(rows...)
	return r
}

// requireForgotten checks that nothing of id is left in the reader or the
// cache, and that it is not discarded.
func requireForgotten(t *testing.T, lm *LogMiner, id sqlredo.TransactionID) {
	t.Helper()
	requireNoTransactions(t, lm.txnCache, id)
	assert.NotContains(t, lm.openTxns, id)
	assert.NotContains(t, lm.lobStates, id)
	assert.NotContains(t, lm.pendingLOBWrites, id)
	assert.False(t, lm.txnCache.IsDiscarded(id), "forgotten, not discarded")
	if lm.lobReplay != nil {
		assert.NotContains(t, lm.lobReplay.txns, id)
		assert.NotContains(t, lm.lobReplay.nonLOB, id)
		assert.NotContains(t, lm.lobReplay.rowless, id)
	}
}

// TestForgottenEventlessTransactionEnd checks that a forgotten transaction
// that ends with a COMMIT or ROLLBACK, with and without rows after it was
// forgotten, publishes only what it committed, and leaves nothing behind.
func TestForgottenEventlessTransactionEnd(t *testing.T) {
	tests := []struct {
		name string
		rows []scriptRow
		// wantHeld is the checkpoint while the rows are buffered, 0 for no rows.
		wantHeld uint64
		wantIDs  []any
	}{
		{
			name: "commit with no rows",
			rows: []scriptRow{rowCommit(1350, xidT).at(10 * time.Minute)},
		},
		{
			name: "rollback with no rows",
			rows: []scriptRow{rowRollback(1350, xidT).at(10 * time.Minute)},
		},
		{
			name: "rollback after rows",
			rows: []scriptRow{
				rowInsert(1250, xidT, "a").at(10 * time.Minute), rowInsert(1260, xidT, "b").at(10 * time.Minute),
				rowRollback(1350, xidT).at(10 * time.Minute),
			},
			wantHeld: 1249,
		},
		{
			name: "commit after rows",
			rows: []scriptRow{
				rowInsert(1250, xidT, "a").at(10 * time.Minute), rowInsert(1260, xidT, "b").at(10 * time.Minute),
				rowCommit(1350, xidT).at(10 * time.Minute),
			},
			wantHeld: 1249,
			wantIDs:  []any{"a", "b"},
		},
	}
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newForgetRig(t, append(clockRows(), test.rows...)...)

				r.mustCycle(1100)
				require.Equal(t, uint64(1009), r.checkpoint(), "T is open")
				r.mustCycle(1200)
				requireForgotten(t, r.lm, xidT)
				assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "T does not hold the checkpoint")

				r.mustCycle(1300)
				assert.Empty(t, r.pub.messages, "nothing is delivered before the end")
				if test.wantHeld != 0 {
					assert.Equal(t, test.wantHeld, r.checkpoint(), "T holds the checkpoint from its first row")
					assert.False(t, r.calls[2].filtered, "T is not replayed in the window of its first row")
				} else {
					assert.Equal(t, r.lm.currentSCN, r.checkpoint())
					assert.False(t, r.calls[2].filtered)
					requireForgotten(t, r.lm, xidT)
				}

				r.mustCycle(1400) // the end
				assert.Equal(t, test.wantIDs, r.ids())
				assert.False(t, r.lm.txnCache.IsDiscarded(xidT))
				assertClean(t, r)
			})
		}
	}
}

// TestForgottenEventlessTransactionLeavesNoKeys checks that a durable cache
// holds no key and counts no transaction once a forgotten transaction ended.
func TestForgottenEventlessTransactionLeavesNoKeys(t *testing.T) {
	ends := map[string][]scriptRow{
		"commit, no rows":     {rowCommit(1350, xidT).at(10 * time.Minute)},
		"rollback, no rows":   {rowRollback(1350, xidT).at(10 * time.Minute)},
		"rollback, with rows": {rowInsert(1250, xidT, "a").at(10 * time.Minute), rowRollback(1350, xidT).at(10 * time.Minute)},
		"commit, with rows":   {rowInsert(1250, xidT, "a").at(10 * time.Minute), rowCommit(1350, xidT).at(10 * time.Minute)},
	}
	for name, rows := range ends {
		t.Run(name, func(t *testing.T) {
			env := newFaultEnv(t)
			r := env.rigOpts(0).newForgetRig(t, append(clockRows(), rows...)...)
			r.mustCycle(1100)
			require.Equal(t, int64(1), env.activeGauge())
			require.NotEmpty(t, env.keysOf(xidT))

			r.mustCycle(1200)
			assert.Empty(t, env.keysOf(xidT), "forgetting deletes the stored state")
			assert.Zero(t, env.activeGauge())

			r.mustCycle(1300)
			r.mustCycle(1400)
			assert.Empty(t, env.cache.allKeys())
			assert.Zero(t, env.activeGauge())
			assert.Zero(t, env.eventsGauge())
			assertClean(t, r)
		})
	}
}

// openStartOnly opens id with a START at the given SCN and redo time and no
// row.
func openStartOnly(t *testing.T, lm *LogMiner, id sqlredo.TransactionID, scn uint64, at time.Duration) {
	t.Helper()
	openPlanTxns(t, lm, planTxn{id: id, start: scn, startAt: at})
}

// TestEventlessAgeKeepsTransactions checks that a transaction over
// max_eventless_transaction_age is forgotten only if it is plain and row-less,
// and that the others stay in the cache, are replayed and hold the checkpoint.
func TestEventlessAgeKeepsTransactions(t *testing.T) {
	const id = sqlredo.TransactionID("1.1.1")
	tests := []struct {
		name string
		// setup runs after T's START was mined.
		setup     func(t *testing.T, m *ageMiner)
		forgotten bool
	}{
		{
			name:      "plain row-less transaction",
			forgotten: true,
		},
		{
			name: "buffered events",
			setup: func(t *testing.T, m *ageMiner) {
				require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(ckptInsert(101, id, "a"), 0)))
				require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(ckptInsert(102, id, "b"), 0)))
			},
		},
		{
			// A replay resets a transaction, which leaves it without events
			// until its rows are mined again.
			name: "buffered events that a replay reset removed",
			setup: func(t *testing.T, m *ageMiner) {
				require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(ckptInsert(101, id, "a"), 0)))
				require.NoError(t, m.cache.RollbackTransaction(t.Context(), id))
				require.NoError(t, m.cache.StartTransaction(t.Context(), id, 100))
				require.Contains(t, eventlessOf(m.cache), id, "T is row-less in the cache again")
			},
		},
		{
			name: "LOB state mined from LOB rows",
			setup: func(t *testing.T, m *ageMiner) {
				if !m.lm.cfg.LOBEnabled {
					t.Skip("needs LOB handling")
				}
				require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(lobEv(120, id, sqlredo.OpSelectLobLocator, lobLocatorSQL), 0)))
				require.Contains(t, m.lm.lobStates, id)
			},
		},
		{
			// The cache does not hold it in the low watermark, so only the
			// reader's LOB state keeps it.
			name: "LOB state only",
			setup: func(t *testing.T, m *ageMiner) {
				m.lm.getOrCreateLOBState(id)
				require.Contains(t, m.lm.lobStates, id)
			},
		},
		{
			name: "pending LOB write only",
			setup: func(_ *testing.T, m *ageMiner) {
				m.lm.pendingLOBWrites[id] = []*sqlredo.RedoEvent{lobWriteEv(121, id, "abc", 1)}
			},
		},
		{
			name: "held in the low watermark only",
			setup: func(t *testing.T, m *ageMiner) {
				require.NoError(t, m.cache.IncludeInLowWatermark(t.Context(), id))
				require.Contains(t, m.cache.OpenTransactions(), id)
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
				ctx := t.Context()
				m.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
				openStartOnly(t, m.lm, id, 100, 0)
				if test.setup != nil {
					test.setup(t, m)
				}
				advanceClock(t, m.lm, 10*time.Minute)
				m.lm.currentSCN = 500
				require.Equal(t, uint64(99), minedCheckpointSCNOf(m.lm), "T holds the checkpoint before")

				require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(ctx))
				if test.forgotten {
					requireForgotten(t, m.lm, id)
					assert.Equal(t, uint64(500), minedCheckpointSCNOf(m.lm))
					assert.Len(t, m.logs.lines(slog.LevelDebug, "It is forgotten, not discarded"), 1)
					replay, err := m.lm.planLOBReplay(ctx)
					require.NoError(t, err)
					assert.Nil(t, replay, "nothing to replay")
					return
				}

				assert.Contains(t, m.lm.openTxns, id)
				txn, err := m.cache.GetTransaction(ctx, id)
				require.NoError(t, err)
				assert.NotNil(t, txn, "still in the cache")
				assert.False(t, m.cache.IsDiscarded(id))
				assert.Empty(t, m.logs.lines(slog.LevelDebug, "It is forgotten, not discarded"))
				assert.Equal(t, uint64(99), minedCheckpointSCNOf(m.lm), "T still holds the checkpoint")

				replay, err := m.lm.planLOBReplay(ctx)
				require.NoError(t, err)
				require.NotNil(t, replay)
				assert.Equal(t, ids(id), replay.txns, "T is still replayed")
				assert.Equal(t, uint64(100), replay.fromSCN)
				assert.Contains(t, m.lm.openTxns, id)
				assert.Equal(t, uint64(100), m.lm.lowWatermarkSCN(""))
			})
		})
	}
}

// TestEventlessAgeUnknown checks that a transaction whose age is unknown is
// never forgotten.
func TestEventlessAgeUnknown(t *testing.T) {
	const id = sqlredo.TransactionID("1.1.1")
	tests := []struct {
		name  string
		setup func(t *testing.T, m *ageMiner)
	}{
		{
			// As after a restart with a cache resource: the cache knows the
			// transaction but this process has not mined its START.
			name: "no reader state",
			setup: func(t *testing.T, m *ageMiner) {
				require.NoError(t, m.cache.StartTransaction(t.Context(), id, 100))
			},
		},
		{
			name: "no start time",
			setup: func(t *testing.T, m *ageMiner) {
				openStartOnly(t, m.lm, id, 100, 0)
				m.lm.openTxns[id].startedAt = time.Time{}
			},
		},
		{
			name: "no clock",
			setup: func(t *testing.T, m *ageMiner) {
				openStartOnly(t, m.lm, id, 100, 0)
				m.lm.minedAt = time.Time{}
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
				m.lm.cfg.MaxEventlessTransactionAge = time.Nanosecond
				test.setup(t, m)
				if !m.lm.minedAt.IsZero() || test.name != "no clock" {
					m.lm.advanceMinedAt(t0.Add(time.Hour))
				}
				if test.name == "no clock" {
					require.True(t, m.lm.minedAt.IsZero())
				}

				require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(t.Context()))
				assert.Equal(t, map[sqlredo.TransactionID]uint64{id: 100}, eventlessOf(m.cache), "still tracked")
				assert.False(t, m.cache.IsDiscarded(id))
				assert.Empty(t, m.logs.lines(slog.LevelDebug, "It is forgotten, not discarded"))
			})
		})
	}
}

// TestEventlessAgeLimitIsExclusive checks that a transaction exactly at the
// limit is kept and one nanosecond over is forgotten.
func TestEventlessAgeLimitIsExclusive(t *testing.T) {
	const id = sqlredo.TransactionID("1.1.1")
	for _, over := range []time.Duration{0, time.Nanosecond} {
		t.Run(fmt.Sprintf("over by %s", over), func(t *testing.T) {
			forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
				m.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
				openStartOnly(t, m.lm, id, 100, 0)
				advanceClock(t, m.lm, eventlessLimit+over)
				age, known := m.lm.transactionAge(id)
				require.True(t, known)
				require.Equal(t, eventlessLimit+over, age)

				require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(t.Context()))
				if over == 0 {
					assert.Contains(t, eventlessOf(m.cache), id)
					assert.Contains(t, m.lm.openTxns, id)
				} else {
					requireForgotten(t, m.lm, id)
				}
			})
		})
	}
}

// TestEventlessAgeDisabled checks that a limit of 0 forgets nothing however
// old the transaction is.
func TestEventlessAgeDisabled(t *testing.T) {
	forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
		openStartOnly(t, m.lm, "1.1.1", 100, 0)
		advanceClock(t, m.lm, 1000*time.Hour)
		require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(t.Context()))
		assert.Contains(t, eventlessOf(m.cache), sqlredo.TransactionID("1.1.1"))
	})
}

// TestEventlessAgeForgetsOnlyOverAge checks that with several row-less
// transactions only those over the limit are forgotten, and that the replay
// and the checkpoint follow the oldest one left.
func TestEventlessAgeForgetsOnlyOverAge(t *testing.T) {
	const (
		xidA = "1.1.1" // over the limit
		xidB = "1.1.6" // over the limit
		xidC = "1.1.7" // under it, the oldest left
		xidD = "1.1.8" // under it
	)
	rows := []scriptRow{
		rowStart(1010, xidA).at(0), rowStart(1020, xidB).at(0),
		rowStart(1030, xidC).at(7 * time.Minute), rowStart(1040, xidD).at(9 * time.Minute),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowCommit(1250, xidC).at(10 * time.Minute), rowRollback(1260, xidD).at(10 * time.Minute),
		// A forgotten transaction ends later.
		rowRollback(1270, xidA).at(10 * time.Minute), rowCommit(1280, xidB).at(10 * time.Minute),
	}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newForgetRig(t, rows...)
			r.mustCycle(1100)
			require.Equal(t, uint64(1009), r.checkpoint(), "A is the oldest")

			r.mustCycle(1200)
			requireForgotten(t, r.lm, xidA)
			requireForgotten(t, r.lm, xidB)
			assert.Equal(t, map[sqlredo.TransactionID]uint64{xidC: 1030, xidD: 1040}, eventlessOf(r.lm.txnCache))
			assert.Contains(t, r.lm.openTxns, sqlredo.TransactionID(xidC))
			assert.Contains(t, r.lm.openTxns, sqlredo.TransactionID(xidD))
			assert.Equal(t, uint64(1029), r.checkpoint(), "C holds the checkpoint now")
			q := r.calls[1]
			assert.True(t, q.filtered)
			assert.Equal(t, uint64(1029), q.lo, "the window starts at C, the oldest left")
			assert.Len(t, r.logs.lines(slog.LevelDebug, "It is forgotten, not discarded"), 2)
			assert.Empty(t, r.logs.discardWarnings())

			r.mustCycle(1300) // C commits, D rolls back, A and B end
			assert.Empty(t, r.ids())
			assertClean(t, r)
		})
	}
}

// TestForgottenEventlessTransactionStaysForgotten checks that the replay of
// another transaction, whose range covers the START of a forgotten one, does
// not bring it back, and that the rows it writes later are delivered. With
// many replayed transactions the contents query has no XID filter and the
// reader drops the rows instead.
func TestForgottenEventlessTransactionStaysForgotten(t *testing.T) {
	const (
		xidWithEvents = "1.1.4"
		firstFiller   = 2000
	)
	for _, test := range []struct {
		name     string
		fillers  int
		filtered bool
	}{
		{name: "XID filtered query", fillers: 0, filtered: true},
		{name: "unfiltered query over the filter limit", fillers: maxReplayTxnFilter, filtered: false},
	} {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				// W has an event from before T started and stays open, so every
				// window re-mines from W, which covers T's old START.
				rows := []scriptRow{
					rowStart(1005, xidWithEvents), rowInsert(1006, xidWithEvents, "w"),
				}
				rows = append(rows, clockRows()...)
				var fillerIDs []string
				for i := range test.fillers {
					// Young row-less transactions, which are replayed and not forgotten.
					id := fmt.Sprintf("3.1.%d", i+1)
					fillerIDs = append(fillerIDs, id)
					rows = append(rows,
						rowStart(uint64(firstFiller+i), id).at(9*time.Minute+30*time.Second),
						rowRollback(uint64(4100+i), id).at(10*time.Minute),
					)
				}
				rows = append(rows,
					rowInsert(4000, xidT, "late").at(10*time.Minute),
					rowCommit(4010, xidWithEvents).at(10*time.Minute),
					rowCommit(4050, xidT).at(10*time.Minute),
				)
				r := o.newForgetRig(t, rows...)

				r.mustCycle(3000)
				require.Contains(t, eventlessOf(r.lm.txnCache), sqlredo.TransactionID(xidT))

				// T is forgotten as this window is planned, and the window
				// re-mines from W, below T's START.
				r.mustCycle(3100)
				q := r.calls[1]
				assert.Equal(t, test.filtered, q.filtered)
				assert.Equal(t, uint64(1004), q.lo, "the window starts below T's START")
				if test.filtered {
					assert.NotContains(t, q.servedSCNs(), uint64(1010), "the filter leaves out T's START")
				} else {
					assert.Contains(t, q.servedSCNs(), uint64(1010), "the window returns T's START, and the reader drops it")
				}
				requireForgotten(t, r.lm, xidT)
				eventless := eventlessOf(r.lm.txnCache)
				assert.Len(t, eventless, test.fillers, "only the young transactions are tracked")
				for _, id := range fillerIDs {
					assert.Contains(t, eventless, sqlredo.TransactionID(id))
				}
				assert.Equal(t, uint64(1004), r.checkpoint(), "W holds the checkpoint")

				r.mustCycle(5000)
				assert.Equal(t, []any{"w", "late"}, r.ids())
				assertClean(t, r)
			})
		}
	}
}

// carriedReplay is a replay left over from a failed window, set up on a miner.
func carriedReplay(fromSCN uint64, rowless bool, txns ...sqlredo.TransactionID) *lobReplay {
	r := &lobReplay{
		txns:       make(map[sqlredo.TransactionID]struct{}),
		fromSCN:    fromSCN,
		lobFromSCN: math.MaxUint64,
	}
	for _, id := range txns {
		r.txns[id] = struct{}{}
		r.markNonLOB(id, rowless)
	}
	return r
}

// TestForgetRefreshesCarriedReplay checks that forgetting a transaction of a
// replay left over from a failed window ends it there and raises the replay's
// start to the oldest START that remains.
func TestForgetRefreshesCarriedReplay(t *testing.T) {
	const (
		forgotten = sqlredo.TransactionID("1.1.1")
		other     = sqlredo.TransactionID("1.1.2")
		absent    = sqlredo.TransactionID("1.1.3")
	)
	tests := []struct {
		name string
		// setup runs once T (start 100, redo time 0) is open and the clock is at 10 minutes.
		setup func(t *testing.T, m *ageMiner)
		// carried are the transactions of the replay besides T, which starts at from.
		carried  []sqlredo.TransactionID
		from     uint64
		wantFrom uint64
	}{
		{
			name:     "oldest left is row-less",
			setup:    func(t *testing.T, m *ageMiner) { openStartOnly(t, m.lm, other, 300, 8*time.Minute) },
			carried:  []sqlredo.TransactionID{other},
			from:     100,
			wantFrom: 300,
		},
		{
			name: "oldest left has events",
			setup: func(t *testing.T, m *ageMiner) {
				openPlanTxns(t, m.lm, planTxn{id: other, start: 250, startAt: 8 * time.Minute, events: 1})
			},
			carried:  []sqlredo.TransactionID{other},
			from:     100,
			wantFrom: 250,
		},
		{
			// The replay reset it and its rows are not mined again yet, so only
			// the reader knows where it started.
			name: "oldest left is in the reader only",
			setup: func(_ *testing.T, m *ageMiner) {
				m.lm.openTxns = map[sqlredo.TransactionID]*openTxn{}
				m.lm.txnState(other).startSCN = 260
				m.lm.openTxns[other].startedAt = t0.Add(8 * time.Minute)
				m.lm.openTxns[forgotten] = &openTxn{startSCN: 100, startedAt: t0}
			},
			carried:  []sqlredo.TransactionID{other},
			from:     100,
			wantFrom: 260,
		},
		{
			name: "lowest of several left",
			setup: func(t *testing.T, m *ageMiner) {
				openStartOnly(t, m.lm, other, 400, 8*time.Minute)
				openPlanTxns(t, m.lm, planTxn{id: absent, start: 350, startAt: 8 * time.Minute, events: 1})
			},
			carried:  []sqlredo.TransactionID{other, absent},
			from:     100,
			wantFrom: 350,
		},
		{
			name:     "none left",
			carried:  nil,
			from:     100,
			wantFrom: math.MaxUint64,
		},
		{
			name: "a remaining START is unknown",
			setup: func(t *testing.T, m *ageMiner) {
				openStartOnly(t, m.lm, other, 300, 8*time.Minute)
			},
			// absent is in neither the cache nor the reader.
			carried:  []sqlredo.TransactionID{other, absent},
			from:     100,
			wantFrom: 100,
		},
		{
			name: "never moves down",
			setup: func(t *testing.T, m *ageMiner) {
				openStartOnly(t, m.lm, other, 300, 8*time.Minute)
			},
			carried:  []sqlredo.TransactionID{other},
			from:     350,
			wantFrom: 350,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
				m.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
				if test.name != "oldest left is in the reader only" {
					openStartOnly(t, m.lm, forgotten, 100, 0)
				} else {
					require.NoError(t, m.cache.StartTransaction(t.Context(), forgotten, 100))
				}
				if test.setup != nil {
					test.setup(t, m)
				}
				advanceClock(t, m.lm, 10*time.Minute)
				m.lm.currentSCN = 500
				m.lm.lobReplay = carriedReplay(test.from, true, append([]sqlredo.TransactionID{forgotten}, test.carried...)...)
				m.lm.lobReplay.processedSCN = 500

				require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(t.Context()))
				requireForgotten(t, m.lm, forgotten)
				require.NotNil(t, m.lm.lobReplay)
				assert.Equal(t, ids(test.carried...), m.lm.lobReplay.txns, "the others stay in it")
				assert.Equal(t, test.wantFrom, m.lm.lobReplay.fromSCN)
				for _, id := range test.carried {
					assert.Contains(t, m.lm.lobReplay.nonLOB, id)
					assert.Contains(t, m.lm.lobReplay.rowless, id)
				}
			})
		})
	}

	t.Run("a replay that does not hold it is left alone", func(t *testing.T) {
		forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
			m.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
			openStartOnly(t, m.lm, forgotten, 100, 0)
			openStartOnly(t, m.lm, other, 300, 8*time.Minute)
			advanceClock(t, m.lm, 10*time.Minute)
			m.lm.lobReplay = carriedReplay(50, true, other)

			require.NoError(t, m.lm.forgetOverAgeEventlessTransactions(t.Context()))
			requireForgotten(t, m.lm, forgotten)
			assert.Equal(t, uint64(50), m.lm.lobReplay.fromSCN)
			assert.Equal(t, ids(other), m.lm.lobReplay.txns)
		})
	})
}

// TestForgetDuringFailedWindow checks the carried-over replay end to end: a
// window fails after it mined the transactions, the next cycle forgets one of
// them, and the retry re-mines from the oldest START left.
func TestForgetDuringFailedWindow(t *testing.T) {
	const xidX = "1.1.5"
	tests := []struct {
		name string
		rows []scriptRow
		// after is the number of rows the failing window serves.
		after int
		// wantFrom is the replay start after forgetting.
		wantFrom uint64
		// wantLo is where the retry starts mining.
		wantLo uint64
		// wantReplayed is the transactions the replay left over holds.
		wantReplayed map[sqlredo.TransactionID]struct{}
	}{
		{
			// X stays, and is older than U, which is open too.
			name: "another transaction is left",
			rows: []scriptRow{
				rowStart(1010, xidT).at(0), rowStart(1030, xidX).at(4*time.Minute + 30*time.Second),
				rowStart(1150, xidU).at(8 * time.Minute), rowCommit(1155, xidU).at(8 * time.Minute),
				rowRollback(1160, xidX).at(8 * time.Minute),
				rowInsert(1170, xidT, "late").at(8 * time.Minute), rowCommit(1190, xidT).at(8 * time.Minute),
			},
			after:        3, // T, X, U's START
			wantFrom:     1030,
			wantLo:       1029,
			wantReplayed: ids(xidX),
		},
		{
			name: "none is left",
			rows: []scriptRow{
				rowStart(1010, xidT).at(0),
				rowStart(1150, xidU).at(8 * time.Minute), rowCommit(1155, xidU).at(8 * time.Minute),
				rowInsert(1170, xidT, "late").at(8 * time.Minute), rowCommit(1190, xidT).at(8 * time.Minute),
			},
			after:        2, // T, U's START
			wantFrom:     math.MaxUint64,
			wantLo:       1149, // U, which is not in the left over replay but is open
			wantReplayed: ids(),
		},
	}
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newForgetRig(t, test.rows...)
				r.mustCycle(1100)
				require.Contains(t, eventlessOf(r.lm.txnCache), sqlredo.TransactionID(xidT))

				r.fail(2, test.after, errBoom)
				require.ErrorIs(t, r.cycle(1200), errBoom)
				require.NotNil(t, r.lm.lobReplay, "the failed window is carried over")
				require.Contains(t, r.lm.lobReplay.txns, sqlredo.TransactionID(xidT))
				require.Equal(t, uint64(1010), r.lm.lobReplay.fromSCN)
				require.Contains(t, eventlessOf(r.lm.txnCache), sqlredo.TransactionID(xidT), "T was mined again before the failure")
				require.Equal(t, 8*time.Minute, r.lm.minedAt.Sub(t0))

				// The next cycle forgets T before it plans the retry.
				require.NoError(t, r.lm.forgetOverAgeEventlessTransactions(t.Context()))
				requireForgotten(t, r.lm, xidT)
				require.NotNil(t, r.lm.lobReplay)
				assert.Equal(t, test.wantReplayed, r.lm.lobReplay.txns)
				assert.Equal(t, test.wantFrom, r.lm.lobReplay.fromSCN)

				r.mustCycle(1200)
				q := r.calls[len(r.calls)-1]
				assert.Equal(t, test.wantLo, q.lo, "the retry does not re-read T's START")
				assert.Equal(t, []any{"late"}, r.ids())
				assertClean(t, r)
			})
		}
	}
}

// TestForgetMovesCheckpointPastStart checks that the checkpoint a delivered
// row carries is past the START of a forgotten transaction, which is what stops
// a restart from reading it again; without the option it stays below.
func TestForgetMovesCheckpointPastStart(t *testing.T) {
	rows := append(clockRows(),
		rowStart(1300, xidV).at(10*time.Minute), rowInsert(1310, xidV, "v").at(10*time.Minute), rowCommit(1320, xidV).at(10*time.Minute),
	)
	for _, test := range []struct {
		name    string
		limit   time.Duration
		wantSCN uint64
	}{
		{name: "disabled", limit: 0, wantSCN: 1009},
		{name: "enabled", limit: eventlessLimit, wantSCN: 1320},
	} {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxEventlessTransactionAge = test.limit
				r.script(rows...)
				r.mustCycle(1100)
				r.mustCycle(1200)
				r.mustCycle(1400)
				require.Equal(t, []any{"v"}, r.ids())
				got := deliveredOf(r.pub)
				assert.Equal(t, test.wantSCN, uint64(got[0].checkpoint))
				if test.limit > 0 {
					assert.Greater(t, uint64(got[0].checkpoint), uint64(1010), "past T's START")
					assert.Equal(t, r.lm.currentSCN, r.checkpoint())
				}
			})
		}
	}
}

// TestForgetRestartDoesNotReadForgottenStart checks, over a durable cache,
// that a restart from the reported checkpoint does not mine the START of a
// forgotten transaction, still delivers the rows it writes later once, and that
// without the option the same restart does mine it.
func TestForgetRestartDoesNotReadForgottenStart(t *testing.T) {
	rows := append(clockRows(),
		rowInsert(1250, xidT, "late").at(10*time.Minute), rowCommit(1350, xidT).at(10*time.Minute),
	)
	for _, test := range []struct {
		name      string
		limit     time.Duration
		wantFrom  uint64
		wantSTART bool
	}{
		{name: "disabled", limit: 0, wantFrom: 1009, wantSTART: true},
		{name: "enabled", limit: eventlessLimit, wantFrom: 1200, wantSTART: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			env := newFaultEnv(t)
			before := env.rigOpts(0).newRig(t)
			before.lm.cfg.MaxEventlessTransactionAge = test.limit
			before.script(rows...)
			before.mustCycle(1100)
			before.mustCycle(1200)
			restartFrom := before.checkpoint()
			require.Equal(t, test.wantFrom, restartFrom)
			require.Empty(t, before.pub.messages)

			// A new process over the same stored state.
			after := env.rigOpts(0).newRig(t)
			after.lm.cfg.MaxEventlessTransactionAge = test.limit
			after.script(rows...)
			after.lm.currentSCN = restartFrom
			after.mustCycle(1400)

			assert.Equal(t, test.wantSTART, slices.Contains(after.calls[0].servedSCNs(), 1010), "T's START is mined again only without the option")
			assert.Equal(t, []any{"late"}, after.ids(), "T's row is delivered once")
			assertClean(t, after)
			assert.Empty(t, env.cache.allKeys())
		})
	}
}

// TestForgetOnIdleCycle checks that a transaction is forgotten in a cycle that
// mines nothing, as in a quiet database where the clock moves from a sample,
// so it stops holding the checkpoint without waiting for the next window.
func TestForgetOnIdleCycle(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newForgetRig(t, clockRows()...)
			r.mustCycle(1100)
			require.Equal(t, uint64(1009), r.checkpoint(), "T holds the checkpoint")
			windows := len(r.calls)

			r.mustCycle(1100) // nothing new to mine
			assert.Len(t, r.calls, windows, "nothing was mined")
			requireForgotten(t, r.lm, xidT)
			assert.Equal(t, uint64(1100), r.checkpoint(), "T no longer holds the checkpoint")
		})
	}
}

// TestPlanLOBReplayForgets checks that planning a replay forgets an over-age
// row-less transaction itself, so it is left out of the replay.
func TestPlanLOBReplayForgets(t *testing.T) {
	forEachMiner(t, false, 0, 0, func(t *testing.T, m *ageMiner) {
		m.lm.cfg.MaxEventlessTransactionAge = eventlessLimit
		openStartOnly(t, m.lm, "1.1.1", 100, 0)
		openStartOnly(t, m.lm, "1.1.2", 200, 9*time.Minute)
		advanceClock(t, m.lm, 10*time.Minute)
		m.lm.currentSCN = 500

		replay, err := m.lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, ids("1.1.2"), replay.txns)
		assert.Equal(t, uint64(200), replay.fromSCN)
		requireForgotten(t, m.lm, "1.1.1")
	})
}
