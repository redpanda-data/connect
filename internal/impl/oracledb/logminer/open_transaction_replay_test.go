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
	"fmt"
	"log/slog"
	"math"
	"regexp"
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// Plan-level open transaction replay tests.

// TestReplaySetComposition checks which open transactions planLOBReplay selects
// and where the replay window starts.
func TestReplaySetComposition(t *testing.T) {
	const position = uint64(500)
	tests := []struct {
		name    string
		lobOnly bool
		txns    []planTxn
		clock   time.Duration // newest mined redo time, when set

		wantTxns    map[sqlredo.TransactionID]struct{}
		wantLOB     int
		wantEvents  int
		wantRowless int
		wantFrom    uint64
		wantLOBFrom uint64 // when there is a LOB transaction
	}{
		{
			name:     "transaction with events, whatever its age",
			txns:     []planTxn{{id: "1.1.1", start: 100, events: 2}},
			clock:    24 * time.Hour,
			wantTxns: ids("1.1.1"), wantEvents: 1, wantFrom: 100,
		},
		{
			name:     "transaction without events",
			txns:     []planTxn{{id: "1.1.1", start: 100}},
			wantTxns: ids("1.1.1"), wantRowless: 1, wantFrom: 100,
		},
		{
			name:     "LOB transaction, whatever its age",
			lobOnly:  true,
			txns:     []planTxn{{id: "1.1.1", start: 100, events: 1, lob: true}},
			clock:    24 * time.Hour,
			wantTxns: ids("1.1.1"), wantLOB: 1, wantFrom: 100, wantLOBFrom: 100,
		},
		{
			name:    "mixed set starts at the oldest START",
			lobOnly: true,
			txns: []planTxn{
				{id: "1.1.1", start: 50, events: 1, lob: true},
				{id: "1.1.2", start: 30, events: 1},
				{id: "1.1.3", start: 40},
			},
			wantTxns: ids("1.1.1", "1.1.2", "1.1.3"),
			wantLOB:  1, wantEvents: 1, wantRowless: 1, wantFrom: 30, wantLOBFrom: 50,
		},
		{
			name: "mixed set without LOB handling",
			txns: []planTxn{
				{id: "1.1.2", start: 30, events: 1},
				{id: "1.1.3", start: 40},
			},
			wantTxns:   ids("1.1.2", "1.1.3"),
			wantEvents: 1, wantRowless: 1, wantFrom: 30,
		},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, mode := range lobModes {
			for _, test := range tests {
				if test.lobOnly && !mode.lobEnabled {
					continue
				}
				t.Run(cacheName+"/"+mode.name+"/"+test.name, func(t *testing.T) {
					ctx := t.Context()
					lm, _, cache := newMinerWithCache(t, newCache(0), mode.lobEnabled)
					openPlanTxns(t, lm, test.txns...)
					if test.clock > 0 {
						advanceClock(t, lm, test.clock)
					}
					lm.currentSCN = position

					replay, err := lm.planLOBReplay(ctx)
					require.NoError(t, err)
					require.NotNil(t, replay)
					assert.Equal(t, test.wantTxns, replay.txns)
					assert.Equal(t, test.wantLOB, replay.lobTxnCount())
					assert.Equal(t, test.wantEvents, replay.withEventsCount())
					assert.Len(t, replay.rowless, test.wantRowless)
					assert.Equal(t, test.wantFrom, replay.fromSCN)
					assert.Equal(t, position, replay.processedSCN)
					if test.wantLOB > 0 {
						assert.Equal(t, test.wantLOBFrom, replay.lobFromSCN)
					}
					idStrs := make([]string, 0, len(test.wantTxns))
					for id := range test.wantTxns {
						idStrs = append(idStrs, string(id))
					}
					pred, _, ok := replay.queryFilter()
					require.True(t, ok)
					assert.Equal(t, hexFilter(idStrs...), pred)

					// Selected transactions are reset.
					for _, txn := range test.txns {
						got, err := cache.GetTransaction(ctx, txn.id)
						require.NoError(t, err)
						assert.Nil(t, got, txn.id)
					}
				})
			}
		}
	}
}

// TestOpenTxnStartedAt pins what the age of a transaction is measured from.
func TestOpenTxnStartedAt(t *testing.T) {
	ctx := t.Context()
	newMiner := func(t *testing.T) *LogMiner {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		return lm
	}

	t.Run("first mined row without a START is the age reference", func(t *testing.T) {
		lm := newMiner(t)
		require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(100, "1.1.1", "1"), 6*time.Minute)))
		assert.Equal(t, t0.Add(6*time.Minute), lm.openTxns["1.1.1"].startedAt)
		assert.Equal(t, uint64(100), lm.openTxns["1.1.1"].startSCN)
		advanceClock(t, lm, 10*time.Minute)
		age, known := lm.transactionAge("1.1.1")
		assert.True(t, known)
		assert.Equal(t, 4*time.Minute, age)
	})

	t.Run("START is the age reference, later rows do not move it", func(t *testing.T) {
		lm := newMiner(t)
		require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(100, "1.1.1"), 0)))
		require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(101, "1.1.1", "1"), time.Hour)))
		assert.Equal(t, t0, lm.openTxns["1.1.1"].startedAt)
		age, _ := lm.transactionAge("1.1.1")
		assert.Equal(t, time.Hour, age, "the newest row is the newest mined time")
	})

	t.Run("a first row newer than the newest mined time has age zero", func(t *testing.T) {
		lm := newMiner(t)
		openPlanTxns(t, lm, planTxn{id: "1.1.1", start: 100, events: 1})
		advanceClock(t, lm, -time.Second)
		age, known := lm.transactionAge("1.1.1")
		assert.True(t, known)
		assert.Zero(t, age)
	})

	t.Run("COMMIT and ROLLBACK rows move the newest mined time and age open transactions", func(t *testing.T) {
		lm := newMiner(t)
		openPlanTxns(t, lm, planTxn{id: "1.1.1", start: 100, events: 1})
		require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(200, "1.1.2"), time.Second)))
		require.NoError(t, lm.processRedoEvent(ctx, stamped(commitEv(201, "1.1.2"), time.Hour)))
		assert.Equal(t, t0.Add(time.Hour), lm.minedAt)
		require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(202, "1.1.3"), time.Second)))
		require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptCtl(203, sqlredo.OpRollback, "1.1.3"), 2*time.Hour)))
		// A COMMIT of a transaction this reader never saw start (another PDB).
		require.NoError(t, lm.processRedoEvent(ctx, stamped(commitEv(204, "1.1.4"), 3*time.Hour)))
		assert.Equal(t, t0.Add(3*time.Hour), lm.minedAt)
		assert.Equal(t, 3*time.Hour, lm.oldestTransactionAge())
		assert.Len(t, lm.openTxns, 1, "only the open transaction has state")
		assert.Contains(t, lm.openTxns, sqlredo.TransactionID("1.1.1"))
	})
}

// TestOpenTxnBookkeeping checks the per-transaction state in LogMiner.openTxns.
func TestOpenTxnBookkeeping(t *testing.T) {
	ctx := t.Context()

	for cacheName, newCache := range newTestCaches() {
		t.Run(cacheName+"/entries are removed on commit and rollback", func(t *testing.T) {
			lm, pub, _ := newMinerWithCache(t, newCache(0), true)
			openPlanTxns(t, lm,
				planTxn{id: "1.1.1", start: 10, events: 1},
				planTxn{id: "1.1.2", start: 20, events: 1},
				planTxn{id: "1.1.3", start: 30},
			)
			require.Len(t, lm.openTxns, 3)
			require.NoError(t, lm.processRedoEvent(ctx, commitEv(100, "1.1.1")))
			require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(101, sqlredo.OpRollback, "1.1.2")))
			require.NoError(t, lm.processRedoEvent(ctx, commitEv(102, "1.1.3")))
			assert.Empty(t, lm.openTxns)
			assert.Len(t, pub.messages, 1)
		})

		t.Run(cacheName+"/entries survive the reset of a replayed transaction", func(t *testing.T) {
			lm, _, cache := newMinerWithCache(t, newCache(0), false)
			openPlanTxns(t, lm,
				planTxn{id: "1.1.1", start: 10, startAt: time.Second, events: 1},
				planTxn{id: "1.1.2", start: 20, startAt: 2 * time.Second},
			)
			lm.currentSCN = 100
			replay, err := lm.planLOBReplay(ctx)
			require.NoError(t, err)
			require.NotNil(t, replay)
			for _, id := range []sqlredo.TransactionID{"1.1.1", "1.1.2"} {
				txn, err := cache.GetTransaction(ctx, id)
				require.NoError(t, err)
				require.Nil(t, txn, "reset")
			}
			require.Len(t, lm.openTxns, 2)
			assert.Equal(t, t0.Add(time.Second), lm.openTxns["1.1.1"].startedAt)
			assert.Equal(t, t0.Add(2*time.Second), lm.openTxns["1.1.2"].startedAt, "the row-less transaction keeps its entry")

			feedThroughReplay(t, lm, replay,
				stamped(startEv(10, "1.1.1"), 10*time.Minute), stamped(ckptInsert(11, "1.1.1", "0"), 10*time.Minute),
				stamped(startEv(20, "1.1.2"), 10*time.Minute))
			assert.Equal(t, t0.Add(time.Second), lm.openTxns["1.1.1"].startedAt, "the START of the replay does not restart the age")
			assert.Equal(t, t0.Add(2*time.Second), lm.openTxns["1.1.2"].startedAt, "the START of the replay does not restart the age of a row-less transaction either")
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"1.1.2": 20}, eventlessOf(cache), "it is tracked again once its START is mined")
		})
	}

	t.Run("a transaction the cache does not know is cleaned up too", func(t *testing.T) {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		require.NoError(t, lm.processRedoEvent(ctx, startEv(10, "1.1.1")))
		require.NoError(t, lm.txnCache.RollbackTransaction(ctx, "1.1.1"))
		require.NoError(t, lm.processRedoEvent(ctx, commitEv(20, "1.1.1")))
		// Only a ROLLBACK row, as for a transaction that began before the resume position.
		require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(30, sqlredo.OpRollback, "1.1.2")))
		assert.Empty(t, lm.openTxns)
	})

	t.Run("rows of an ended transaction skipped by a replay do not bring its entry back", func(t *testing.T) {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		openPlanTxns(t, lm, planTxn{id: "1.1.1", start: 10})
		feedThroughReplay(t, lm, nil, startEv(15, "1.1.2"), ckptInsert(16, "1.1.2", "1"), commitEv(17, "1.1.2"))
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		feedThroughReplay(t, lm, replay, startEv(10, "1.1.1"), startEv(15, "1.1.2"), ckptInsert(16, "1.1.2", "1"), commitEv(17, "1.1.2"))
		assert.NotContains(t, lm.openTxns, sqlredo.TransactionID("1.1.2"))
	})

	for cacheName, newCache := range newTestCaches() {
		t.Run(cacheName+"/state does not grow with the number of transactions", func(t *testing.T) {
			lm, _, cache := newMinerWithCache(t, newCache(0), true)
			scn := uint64(1000)
			next := func() uint64 { scn++; return scn }
			for i := range 150 {
				id := sqlredo.TransactionID(fmt.Sprintf("3.1.%d", i+1))
				at := time.Duration(i) * time.Second
				switch i % 5 {
				case 0: // committed with a row
					require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(next(), id), at)))
					require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(next(), id, "1"), at)))
					require.NoError(t, lm.processRedoEvent(ctx, commitEv(next(), id)))
				case 1: // rolled back with a row
					require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(next(), id), at)))
					require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(next(), id, "1"), at)))
					require.NoError(t, lm.processRedoEvent(ctx, ckptCtl(next(), sqlredo.OpRollback, id)))
				case 2: // only touches unmonitored tables
					require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(next(), id), at)))
					require.NoError(t, lm.processRedoEvent(ctx, commitEv(next(), id)))
				case 3: // first row after the resume position, no START
					require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(next(), id, "1"), at)))
					require.NoError(t, lm.processRedoEvent(ctx, commitEv(next(), id)))
				case 4: // replayed in between, then committed
					openPlanTxns(t, lm, planTxn{id: id, start: next(), startAt: at, events: 1})
					lm.currentSCN = scn
					replay, err := lm.planLOBReplay(ctx)
					require.NoError(t, err)
					require.NotNil(t, replay)
					feedThroughReplay(t, lm, replay, startEv(replay.fromSCN, id), ckptInsert(replay.fromSCN+1, id, "1"), commitEv(next(), id))
					lm.lobReplay = nil
				}
				assert.LessOrEqual(t, len(lm.openTxns), 1, "after transaction %d", i)
			}
			assert.Empty(t, lm.openTxns)
			assert.Empty(t, lm.lobStates)
			assert.Empty(t, lm.pendingLOBWrites)
			assert.Empty(t, cache.OpenTransactions())
			assert.Empty(t, eventlessOf(cache))
			assert.Equal(t, uint64(math.MaxUint64), lm.lowWatermarkSCN(""))
		})
	}
}

// TestRowlessAlwaysReplayed checks that a row-less transaction is replayed
// whatever its START is relative to the mined position, however many windows
// it has been open for: LogMiner can withhold a row of it until later redo is
// in the mined range, so it is re-mined from its START until it ends.
func TestRowlessAlwaysReplayed(t *testing.T) {
	const start = uint64(100)
	tests := []struct {
		name       string
		currentSCN uint64
	}{
		{"position at the START", start},
		{"position far beyond the START", start + 10_000},
		{"position below the START after a rewind", start - 50},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, test := range tests {
			for _, advance := range []uint64{0, 10} {
				t.Run(fmt.Sprintf("%s/%s/position advances by %d", cacheName, test.name, advance), func(t *testing.T) {
					lm, _, cache := newMinerWithCache(t, newCache(0), false)
					require.NoError(t, lm.processRedoEvent(t.Context(), startEv(start, "T")))
					lm.currentSCN = test.currentSCN

					// Far more windows than the three it used to be replayed for.
					for window := range 12 {
						lm.currentSCN += advance
						replay, err := lm.planLOBReplay(t.Context())
						require.NoError(t, err, "window %d", window)
						require.NotNil(t, replay, "window %d", window)
						assert.Equal(t, ids("T"), replay.rowless, "window %d", window)
						assert.Equal(t, start, replay.fromSCN, "window %d", window)
						assert.Equal(t, ids("T"), replay.txns, "in the replay set, window %d", window)
						// Only the first replay resets a transaction (its START
						// is fed again below); later windows find it as it was.
						if window == 0 {
							assert.NotContains(t, eventlessOf(cache), sqlredo.TransactionID("T"), "reset for the first replay")
						} else {
							assert.Contains(t, eventlessOf(cache), sqlredo.TransactionID("T"), "still tracked as row-less, window %d", window)
						}

						feedThroughReplay(t, lm, replay, startEv(start, "T"))
						lm.lobReplay = nil
						assert.Equal(t, start, lm.lowWatermarkSCN(""), "window %d", window)
					}
				})
			}
		}
	}
}

// TestRowlessReplayedAtEveryPosition checks that a row-less transaction is
// replayed, and holds the checkpoint at its START, in every window, whether the
// mined position advanced or not.
func TestRowlessReplayedAtEveryPosition(t *testing.T) {
	type step struct {
		open    *planTxn // a transaction opened before the step
		scn     uint64
		nothing bool // no transaction is open, so there is nothing to replay
	}
	advancing := func(from uint64, n int) []step {
		steps := make([]step, n)
		for i := range steps {
			steps[i].scn = from + uint64(i)*100
		}
		return steps
	}
	same := func(scn uint64, n int) []step {
		steps := make([]step, n)
		for i := range steps {
			steps[i].scn = scn
		}
		return steps
	}
	tests := []struct {
		name  string
		empty bool // no transaction is open at first
		steps []step
	}{
		{"cycles at the same position", false, same(500, 15)},
		{"a position that moves back", false, []step{{scn: 500}, {scn: 400}, {scn: 450}, {scn: 501}, {scn: 100}, {scn: 100}}},
		{"advancing cycles", false, advancing(600, 20)},
		{"a miner at position zero", false, same(0, 5)},
		{"advancing cycles, then standing still", false, append(advancing(600, 10), same(1500, 10)...)},
		{"opened while the position stands still", true, []step{{scn: 500, nothing: true}, {open: &planTxn{id: "1.1.1", start: 510}, scn: 500}, {scn: 500}, {scn: 600}, {scn: 600}}},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, test := range tests {
			t.Run(cacheName+"/"+test.name, func(t *testing.T) {
				lm, _, _ := newMinerWithCache(t, newCache(0), false)
				if !test.empty {
					openPlanTxns(t, lm, planTxn{id: "1.1.1", start: 100})
				}
				for i, s := range test.steps {
					if s.open != nil {
						openPlanTxns(t, lm, *s.open)
					}
					lm.currentSCN = s.scn
					replay, err := lm.planLOBReplay(t.Context())
					require.NoError(t, err)
					if s.nothing {
						assert.Nil(t, replay, "step %d: nothing is open", i)
						assert.Equal(t, uint64(math.MaxUint64), lm.lowWatermarkSCN(""), "step %d", i)
						continue
					}
					require.NotNil(t, replay, "step %d", i)
					for id := range replay.txns {
						// A completed window re-mines the START of each transaction.
						feedThroughReplay(t, lm, replay, startEv(lm.openTxns[id].startSCN, id))
					}
					lm.lobReplay = nil
					assert.NotEqual(t, uint64(math.MaxUint64), lm.lowWatermarkSCN(""), "step %d: it holds the checkpoint", i)
				}
			})
		}
	}
}

// TestRowlessHoldsCheckpoint checks that a row-less transaction holds the
// checkpoint, for commits and idle checkpoints, for as long as it is open.
func TestRowlessHoldsCheckpoint(t *testing.T) {
	const (
		txBStart  = uint64(910)
		txACommit = uint64(1000)
	)
	tests := []struct {
		name       string
		currentSCN uint64
	}{
		{"recent", 1000},
		{"far from the position", txBStart + 5000},
		{"position at the START", txBStart},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, test := range tests {
			t.Run(cacheName+"/"+test.name, func(t *testing.T) {
				ctx := t.Context()
				lm, pub, cache := newMinerWithCache(t, newCache(0), false)
				lm.currentSCN = test.currentSCN
				require.NoError(t, cache.StartTransaction(ctx, "txA", 900))
				require.NoError(t, cache.AddEvent(ctx, "txA", 900, testDML))
				require.NoError(t, cache.StartTransaction(ctx, "txB", txBStart))

				require.NoError(t, lm.processRedoEvent(ctx, commitEv(txACommit, "txA")))
				require.Len(t, pub.messages, 1)
				assert.Equal(t, replication.SCN(txBStart-1), pub.messages[0].CheckpointSCN)

				require.NoError(t, lm.checkpointMinedPosition(ctx, time.Now()))
				require.Len(t, pub.windows, 1)
				assert.Equal(t, replication.SCN(txBStart-1), pub.windows[0])

				// Once it ends nothing holds the checkpoint.
				require.NoError(t, lm.processRedoEvent(ctx, commitEv(txACommit+10, "txB")))
				require.NoError(t, lm.checkpointMinedPosition(ctx, time.Now().Add(time.Hour)))
				require.Len(t, pub.windows, 2)
				assert.Equal(t, replication.SCN(test.currentSCN), pub.windows[1])
			})
		}
	}

	t.Run("replay transactions and row-less ones both count, minus the excluded one", func(t *testing.T) {
		ctx := t.Context()
		lm, _, cache := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
		lm.currentSCN = 1000
		lm.lobReplay = &lobReplay{txns: ids("lob"), fromSCN: 700, processedSCN: 1000}
		require.NoError(t, cache.StartTransaction(ctx, "txB", 910))
		assert.Equal(t, uint64(700), lm.lowWatermarkSCN(""))
		assert.Equal(t, uint64(910), lm.lowWatermarkSCN("lob"))
	})
}

// TestStartOnlyCarriedOverReplay checks the replay carried over from a failed
// window.
func TestStartOnlyCarriedOverReplay(t *testing.T) {
	t.Run("a carried row-less transaction that gained LOB state counts as LOB", func(t *testing.T) {
		ctx := t.Context()
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
		lm.currentSCN = 150
		lm.lobReplay = &lobReplay{
			txns: ids("T"), nonLOB: ids("T"), hadNonLOB: true,
			fromSCN: 100, lobFromSCN: math.MaxUint64, processedSCN: 120,
		}
		// The failed window re-mined T's first rows, so it has LOB state now.
		require.NoError(t, lm.processRedoEvent(ctx, startEv(100, "T")))
		require.NoError(t, lm.processRedoEvent(ctx, lobEv(101, "T", sqlredo.OpSelectLobLocator, lobLocatorSQL)))
		require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(102, "T", "abc", 1)))

		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, ids("T"), replay.txns)
		assert.Empty(t, replay.nonLOB, "T has LOB state, so it is no longer start-only")
		assert.Equal(t, 1, replay.lobTxnCount())
		scn, ok := replay.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(100), scn)
		assert.Equal(t, uint64(150), replay.processedSCN)
	})

	t.Run("a rollback failure part way carries row-less transactions over", func(t *testing.T) {
		ctx := t.Context()
		lm, _, inner := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
		cache := &failingRollbackCache{TransactionCache: inner, failID: "t2", fail: true}
		lm.txnCache = cache
		lm.currentSCN = 100
		for id, scn := range map[sqlredo.TransactionID]uint64{"t1": 90, "t2": 80} {
			require.NoError(t, lm.processRedoEvent(ctx, startEv(scn, id)))
		}

		replay, err := lm.planLOBReplay(ctx)
		require.ErrorContains(t, err, "resetting transaction")
		assert.Nil(t, replay)
		require.NotNil(t, lm.lobReplay)
		assert.Len(t, lm.lobReplay.txns, 2)
		assert.Len(t, lm.lobReplay.nonLOB, 2)
		assert.Equal(t, uint64(80), lm.lobReplay.fromSCN)
		assert.Equal(t, uint64(79), minedCheckpointSCNOf(lm))

		cache.fail = false
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Len(t, replay.txns, 2)
		assert.Len(t, replay.nonLOB, 2)
		assert.Equal(t, uint64(80), replay.fromSCN)
	})
}

// TestLOBReplayWarnerWithRowless checks that only LOB transactions drive the
// long-running warning.
func TestLOBReplayWarnerWithRowless(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	rowlessOnly := func(from uint64) *lobReplay {
		return &lobReplay{txns: ids("a"), nonLOB: ids("a"), hadNonLOB: true, fromSCN: from, lobFromSCN: math.MaxUint64}
	}
	mixed := func(from, lobFrom uint64) *lobReplay {
		return &lobReplay{txns: ids("a", "b"), nonLOB: ids("a"), hadNonLOB: true, fromSCN: from, lobFromSCN: lobFrom}
	}
	pureLOB := func(from uint64) *lobReplay {
		return &lobReplay{txns: ids("b"), fromSCN: from, lobFromSCN: from}
	}

	t.Run("sets without LOB transactions never warn and clear earlier tracking", func(t *testing.T) {
		var w lobReplayWarner
		for i, off := range []time.Duration{0, lobReplayWarnAfter, time.Hour} {
			warn, age := w.observe(rowlessOnly(100+uint64(i)), base.Add(off))
			assert.False(t, warn)
			assert.Zero(t, age)
		}
		_, _ = w.observe(pureLOB(100), base)
		_, _ = w.observe(rowlessOnly(100), base.Add(time.Minute))
		warn, age := w.observe(pureLOB(100), base.Add(lobReplayWarnAfter))
		assert.False(t, warn, "the clock restarted")
		assert.Zero(t, age)
	})

	t.Run("a mixed set warns on the LOB start SCN", func(t *testing.T) {
		var w lobReplayWarner
		warn, _ := w.observe(mixed(50, 200), base)
		assert.False(t, warn)
		// The other transaction ends: fromSCN moves but the LOB start does not.
		warn, _ = w.observe(mixed(150, 200), base.Add(lobReplayWarnAfter-time.Second))
		assert.False(t, warn)
		warn, age := w.observe(mixed(200, 200), base.Add(lobReplayWarnAfter))
		assert.True(t, warn)
		assert.Equal(t, lobReplayWarnAfter, age)
	})

	t.Run("warnFromSCN", func(t *testing.T) {
		scn, ok := pureLOB(100).warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(100), scn)
		scn, ok = mixed(50, 200).warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(200), scn)
		_, ok = rowlessOnly(100).warnFromSCN()
		assert.False(t, ok)
	})
}

// Mining-cycle open transaction replay tests.

// The tests in this file run miningCycle against a scripted LogMiner (see
// replayRig), for both transaction caches and both window strategies.

// TestRowlessReplayedEveryWindow checks that a row-less transaction is replayed
// on every window after the one that mined its START, however many there are,
// and holds the checkpoint at its START throughout: LogMiner can withhold a row
// of it until later redo is mined, so it is re-mined until it ends. Cycles at
// a position that did not advance mine nothing, and leave it holding the
// checkpoint.
func TestRowlessReplayedEveryWindow(t *testing.T) {
	const cycles = 15 // far more than the three windows it used to be replayed for
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rowStart(1010, xidT))

			// The low watermark as seen while each contents query is served.
			lowDuring := map[int]uint64{}
			r.onQuery = func(call int) { lowDuring[call] = r.lm.lowWatermarkSCN("") }

			for cycle := 1; cycle <= cycles; cycle++ {
				r.mustCycle(rigBase + uint64(cycle)*100)
				q := r.calls[cycle-1]
				require.Contains(t, r.lm.openTxns, sqlredo.TransactionID(xidT), "cycle %d", cycle)

				if cycle == 1 {
					// This window mined the START. It is not a replay.
					assert.False(t, q.filtered)
					assert.Equal(t, rigBase, q.lo)
					assert.Equal(t, uint64(math.MaxUint64), lowDuring[cycle])
				} else {
					assert.True(t, q.filtered, "cycle %d is a replay", cycle)
					assert.Equal(t, uint64(1009), q.lo, "cycle %d re-reads from the START", cycle)
					assert.Equal(t, rigBase+uint64(cycle-1)*100, q.processed)
					assert.Equal(t, uint64(1010), lowDuring[cycle], "it holds the checkpoint while it is replayed, cycle %d", cycle)
				}
				assert.Equal(t, uint64(1009), r.checkpoint(), "after cycle %d", cycle)

				// A cycle at the same position mines nothing, and changes nothing.
				r.mustCycle(rigBase + uint64(cycle)*100)
				assert.Len(t, r.calls, cycle, "cycle %d: nothing to mine", cycle)
				assert.Equal(t, uint64(1009), r.checkpoint(), "after the idle cycle %d", cycle)
			}

			// It was replayed on every window but the first.
			var replays int
			rowlessReplay := regexp.MustCompile(`replay=true txns=1 lob=0 with_events=0 rowless=1 `)
			for _, line := range r.logs.cycleLines() {
				if rowlessReplay.MatchString(line) {
					replays++
				}
			}
			assert.Equal(t, cycles-1, replays)
			assert.Len(t, r.logs.cycleLines(), cycles, "one line per mined cycle")

			// The transaction is still open and keeps its entry.
			txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
			require.NoError(t, err)
			require.NotNil(t, txn, "the row-less transaction is not rolled back")
			assert.Empty(t, txn.Events)
			assert.Equal(t, map[sqlredo.TransactionID]uint64{xidT: 1010}, eventlessOf(r.lm.txnCache))
		})
	}
}

// TestRowlessReplayAfterFailure checks that a cycle that fails after it planned
// the replay does not lose the row-less transaction: the replay is carried over
// to the retry, the transaction holds the checkpoint meanwhile, and it goes on
// being replayed on the windows that follow, until it commits.
func TestRowlessReplayAfterFailure(t *testing.T) {
	type failure struct {
		name string
		// inject makes the second cycle fail after planning; it returns whether
		// miningCycle reports the error.
		inject    func(r *cycleRig)
		wantError bool
		// queried is whether the failed attempt got as far as the contents query.
		queried bool
	}
	failures := []failure{
		{
			name:      "query fails before any row",
			inject:    func(r *cycleRig) { r.fail(2, 0, errBoom) },
			wantError: true,
			queried:   true,
		},
		{
			name:      "query fails after the START row of the replay",
			inject:    func(r *cycleRig) { r.fail(2, 1, errBoom) },
			wantError: true,
			queried:   true,
		},
		{
			name:    "ORA-01368 mid-query",
			inject:  func(r *cycleRig) { r.fail(2, 1, ora01368()) },
			queried: true,
		},
		{
			name: "ORA-01368 starting the session",
			inject: func(r *cycleRig) {
				starts := 0
				r.fc.execErr = func(query string) error {
					if !regexp.MustCompile(`START_LOGMNR`).MatchString(query) {
						return nil
					}
					if starts++; starts == 1 { // the replay window
						return fmt.Errorf("starting: %w", ora01368Err())
					}
					return nil
				}
			},
		},
	}
	const laterWindows = 12
	for _, o := range rigVariants(false) {
		for _, f := range failures {
			t.Run(o.name()+"/"+f.name, func(t *testing.T) {
				r := o.newRig(t)
				rows := []scriptRow{rowStart(1010, xidT), rowInsert(2900, xidT, "x"), rowCommit(2950, xidT)}
				r.script(rows...)
				r.mustCycle(1100) // mines the START
				f.inject(r)

				err := r.cycle(1200) // plans the replay, then fails
				if f.wantError {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				require.NotNil(t, r.lm.lobReplay, "the replay is kept for the retry")
				assert.Equal(t, ids(xidT), r.lm.lobReplay.rowless, "T is carried over as row-less")
				assert.Equal(t, uint64(1009), r.checkpoint(), "the transaction is out of the cache, the replay holds the checkpoint")

				// The retry replays it again.
				r.mustCycle(1200)
				assert.Nil(t, r.lm.lobReplay)
				assert.Equal(t, uint64(1009), r.checkpoint())
				assert.Equal(t, map[sqlredo.TransactionID]uint64{xidT: 1010}, eventlessOf(r.lm.txnCache), "it is tracked again, its START was re-mined")

				// It is still replayed on every window that follows.
				for window := range laterWindows {
					r.mustCycle(1300 + uint64(window)*100)
					q := r.calls[len(r.calls)-1]
					assert.True(t, q.filtered, "window %d is a replay", window)
					assert.Equal(t, uint64(1009), q.lo, "window %d", window)
					assert.Equal(t, uint64(1009), r.checkpoint(), "window %d", window)
				}

				// Every window was re-read by a query that completed: the window
				// that failed was completed by its retry.
				var completed int
				for _, q := range r.calls {
					if q.filtered {
						completed++
					}
				}
				want := 1 + laterWindows // the retry, and the windows that follow
				if f.queried {
					want++ // the failed attempt also queried
				}
				assert.Equal(t, want, completed)

				// Its row, then its COMMIT, are delivered, once.
				r.mustCycle(3000)
				assert.Equal(t, []any{"x"}, r.ids())
				assert.Equal(t, o.ideal(t, 3000, rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	}
}

// TestRowlessTransactionGetsFirstRow covers a row-less transaction whose first
// row is mined late, soon after its START or long after it. Either way it is
// delivered once and holds the checkpoint at its START.
func TestRowlessTransactionGetsFirstRow(t *testing.T) {
	t.Run("soon after its START", func(t *testing.T) {
		rows := []scriptRow{
			rowStart(1010, xidT),
			rowInsert(1150, xidT, "1"), rowInsert(1250, xidT, "2"), rowCommit(1350, xidT),
		}
		for _, o := range rigVariants() {
			t.Run(o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rows...)
				for cycle, tip := range []uint64{1100, 1200, 1300, 1400} {
					r.mustCycle(tip)
					switch cycle {
					case 0:
						assert.Equal(t, uint64(1009), r.checkpoint(), "held as a row-less transaction")
					case 1: // the first row is mined by the first replay window
						assert.Equal(t, uint64(1009), r.checkpoint(), "held as a transaction with events")
						txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
						require.NoError(t, err)
						require.NotNil(t, txn)
						assert.Len(t, txn.Events, 1)
					case 2:
						assert.Equal(t, uint64(1009), r.checkpoint())
					}
				}
				lines := r.logs.cycleLines()
				require.Len(t, lines, 4)
				assert.Contains(t, lines[1], "txns=1 lob=0 with_events=0 rowless=1 ")
				assert.Contains(t, lines[2], "txns=1 lob=0 with_events=1 rowless=0 ", "it is replayed as a transaction with events")
				assert.Contains(t, lines[3], "txns=1 lob=0 with_events=1 rowless=0 ")
				assert.Equal(t, []any{"1", "2"}, r.ids())
				assert.Equal(t, o.ideal(t, 1400, rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	})

	t.Run("long after its START", func(t *testing.T) {
		const idleWindows = 8 // well past the three it used to be replayed for
		rows := []scriptRow{
			rowStart(1010, xidT),
			rowInsert(1950, xidT, "1"), rowInsert(2050, xidT, "2"), rowCommit(2150, xidT),
		}
		for _, o := range rigVariants() {
			t.Run(o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rows...)
				for i := range idleWindows {
					r.mustCycle(1100 + uint64(i)*100)
					assert.Equal(t, uint64(1009), r.checkpoint(), "idle window %d", i)
					if i > 0 {
						assert.True(t, r.calls[i].filtered, "idle window %d is a replay", i)
					}
				}
				require.Empty(t, r.pub.messages)

				// The first row arrives in a window that is a replay.
				r.mustCycle(2000)
				q := r.calls[idleWindows]
				assert.True(t, q.filtered)
				assert.Equal(t, uint64(1009), q.lo)
				assert.Equal(t, []uint64{1010, 1950}, q.servedSCNs(), "its START and its first row are read")
				txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Len(t, txn.Events, 1)
				assert.Equal(t, uint64(1009), r.checkpoint(), "held as a transaction with events")
				assert.Contains(t, r.logs.cycleLines()[idleWindows], "txns=1 lob=0 with_events=0 rowless=1 from_scn=1009 position=1800 ")

				// From the next window it is replayed as a transaction with events.
				r.mustCycle(2100)
				q = r.calls[idleWindows+1]
				assert.Equal(t, []uint64{1010, 1950, 2050}, q.servedSCNs(), "its START and both rows are read again")
				assert.Contains(t, r.logs.cycleLines()[idleWindows+1], "txns=1 lob=0 with_events=1 rowless=0 from_scn=1009 position=2000 ")
				assert.Empty(t, r.pub.messages)

				r.mustCycle(2200)
				assert.Equal(t, []any{"1", "2"}, r.ids(), "delivered completely and once")
				assert.Equal(t, o.ideal(t, 2200, rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	})
}

// TestRowlessWithheldRowAfterIdleWindows covers the shape this behaviour exists
// for: LogMiner withholds a row of a table with a LOB column until later redo is
// in the mined range. The row of T is at an SCN the reader mined past many
// windows ago, and LogMiner serves it only from a later contents query. It is
// read only if T is still re-mined from its START then, and is delivered at
// COMMIT.
//
// With the old limit of three replay windows for a row-less transaction, T
// stopped being replayed after window four and the checkpoint moved past its
// START. The withheld row was then served below the processed position and
// skipped, so this test fails against it: the COMMIT delivers nothing.
func TestRowlessWithheldRowAfterIdleWindows(t *testing.T) {
	const (
		withheldUntil = 9 // contents query, well past window three
		idleWindows   = 10
	)
	rows := []scriptRow{
		rowStart(1010, xidT),
		rowInsert(1050, xidT, "withheld").withheldUntil(withheldUntil),
		rowStart(1060, xidU), rowInsert(1070, xidU, "other"), rowCommit(1080, xidU),
		rowCommit(1000+(idleWindows+1)*100-50, xidT),
	}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			for i := range idleWindows {
				r.mustCycle(rigBase + uint64(i+1)*100)
				if i+1 < withheldUntil {
					assert.NotContains(t, r.ids(), "withheld", "window %d", i+1)
				}
				assert.Equal(t, uint64(1009), r.checkpoint(), "window %d: T still holds the checkpoint", i+1)
			}
			assert.Equal(t, []any{"other"}, r.ids(), "T's row is not delivered before the COMMIT")
			txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
			require.NoError(t, err)
			require.NotNil(t, txn, "T is open")
			assert.Len(t, txn.Events, 1, "the withheld row was read by the replay of window %d", withheldUntil)

			r.mustCycle(rigBase + (idleWindows+1)*100) // the COMMIT
			assert.Equal(t, []any{"other", "withheld"}, r.ids(), "delivered at COMMIT, once")
			assert.Equal(t, o.ideal(t, rigBase+(idleWindows+1)*100, rows...), deliveredOf(r.pub))
			assertClean(t, r)
		})
	}
}

// TestRowlessEnd checks that a row-less transaction stops being replayed and
// releases the checkpoint when it commits or rolls back, whether or not another
// transaction is still open.
func TestRowlessEnd(t *testing.T) {
	ends := []struct {
		name string
		end  func(scn uint64, xid string) scriptRow
	}{
		{"commit", rowCommit},
		{"rollback", rowRollback},
	}
	const idleWindows = 6
	for _, end := range ends {
		for _, withOther := range []bool{false, true} {
			name := end.name
			if withOther {
				name += " while another transaction with events is open"
			}
			for _, o := range rigVariants() {
				t.Run(name+"/"+o.name(), func(t *testing.T) {
					r := o.newRig(t)
					rows := []scriptRow{rowStart(1010, xidT), end.end(1000+(idleWindows+1)*100-50, xidT)}
					if withOther {
						rows = append(rows, rowStart(1500, xidU), rowInsert(1510, xidU, "u"), rowCommit(1000+(idleWindows+3)*100-50, xidU))
					}
					r.script(rows...)
					for i := range idleWindows {
						r.mustCycle(rigBase + uint64(i+1)*100)
					}
					require.Equal(t, uint64(1009), r.checkpoint(), "T holds the checkpoint")
					replayed := len(r.calls)

					// The window with its end replays it once more, and ends it.
					r.mustCycle(rigBase + (idleWindows+1)*100)
					require.Len(t, r.calls, replayed+1)
					assert.True(t, r.calls[replayed].filtered)
					assert.Empty(t, eventlessOf(r.lm.txnCache), "T is no longer tracked")
					assert.Empty(t, r.pub.messages, "T has nothing to deliver")
					requireNoTransactions(t, r.lm.txnCache, xidT)
					assert.NotContains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))
					if r.lm.lobReplay != nil {
						assert.NotContains(t, r.lm.lobReplay.txns, sqlredo.TransactionID(xidT))
					}

					if withOther {
						// U holds the checkpoint now, not T.
						assert.Equal(t, uint64(1499), r.checkpoint(), "only U holds the checkpoint")
						r.mustCycle(rigBase + (idleWindows+2)*100)
						q := r.calls[len(r.calls)-1]
						assert.Equal(t, uint64(1499), q.lo, "the window starts at U, not at T")
						r.mustCycle(rigBase + (idleWindows+3)*100)
						assert.Equal(t, []any{"u"}, r.ids())
					} else {
						assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "nothing holds the checkpoint")
						assert.Equal(t, uint64(math.MaxUint64), r.lm.lowWatermarkSCN(""))
						assert.Nil(t, r.lm.lobReplay)

						// The next window is an ordinary one.
						r.mustCycle(rigBase + (idleWindows+2)*100)
						q := r.calls[len(r.calls)-1]
						assert.False(t, q.filtered, "T is no longer replayed")
						assert.Equal(t, rigBase+(idleWindows+1)*100, q.lo)
						assert.Equal(t, rigBase+(idleWindows+2)*100, r.checkpoint())
					}
					assertClean(t, r)
				})
			}
		}
	}
}

// TestRowlessAfterRestart covers a row-less transaction whose metadata is in a
// durable cache resource when the process restarts. It is not tracked until its
// START is mined again, which the checkpoint, held below it, makes happen. Then
// it is adopted: it holds the checkpoint and is replayed like any other, and
// its age is that of the START mined by the new process.
func TestRowlessAfterRestart(t *testing.T) {
	rows := []scriptRow{
		rowStart(1010, xidT).at(0),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute), // moves the redo clock
		rowCommit(2500, xidT).at(11 * time.Minute),
	}

	// restart returns a reader over a durable cache that a previous process
	// left with the metadata of T, which had no events.
	restart := func(t *testing.T) *cycleRig {
		t.Helper()
		res, _ := newFlakyCacheResources(t)
		o := rigOpts{
			cacheName: "connect cache resource", strategy: WindowStrategySCNWindow,
			newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
		}
		before := o.newRig(t)
		before.script(rows[:1]...)
		before.mustCycle(1100)
		require.Equal(t, uint64(1009), before.checkpoint())

		r := o.newRig(t)
		r.script(rows...)
		r.lm.currentSCN = 1009 // resumes from the checkpoint
		return r
	}

	t.Run("replayed and held once its START is mined again", func(t *testing.T) {
		r := restart(t)
		assert.Empty(t, eventlessOf(r.lm.txnCache), "not tracked before its START is mined")
		_, known := r.lm.transactionAge(xidT)
		assert.False(t, known, "its age is unknown")

		r.mustCycle(1100)
		assert.Equal(t, map[sqlredo.TransactionID]uint64{xidT: 1010}, eventlessOf(r.lm.txnCache), "adopted from the stored metadata")
		_, known = r.lm.transactionAge(xidT)
		assert.True(t, known, "its START was mined by this process")
		assert.Equal(t, uint64(1009), r.checkpoint())

		for i := range 6 {
			r.mustCycle(1200 + uint64(i)*100)
			q := r.calls[len(r.calls)-1]
			assert.True(t, q.filtered, "window %d is a replay", i)
			assert.Equal(t, uint64(1009), q.lo)
			assert.Equal(t, uint64(1009), r.checkpoint())
		}
		r.mustCycle(2600)
		assert.Empty(t, r.pub.messages)
		assertClean(t, r)
	})

	t.Run("max_transaction_age applies once its START is mined again", func(t *testing.T) {
		r := restart(t)
		r.lm.cfg.MaxTransactionAge = 5 * time.Minute

		r.mustCycle(1100)
		assert.Empty(t, r.logs.discardWarnings(), "it is aged by the next plan")
		r.mustCycle(1200)
		assert.Len(t, r.logs.discardWarnings(), 1)
		assert.False(t, r.calls[1].filtered, "it is discarded, not replayed")
		assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
		requireNoTransactions(t, r.lm.txnCache, xidT)
		assert.Equal(t, r.lm.currentSCN, r.checkpoint())
		r.mustCycle(2600)
		assert.Empty(t, r.pub.messages)
		assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "the COMMIT clears the mark")
		assertClean(t, r)
	})
}

// replayScenario is a script of windows through which a transaction is
// replayed, and what has to come out.
type replayScenario struct {
	name    string
	lobOnly bool
	rows    []scriptRow
	tips    []uint64 // the database SCN at each cycle
	// faults to inject, by contents query number.
	faults map[int]queryFault
	want   []any // the ID column of the published rows, in order
	// check runs extra assertions once all windows are done.
	check func(t *testing.T, r *cycleRig)
}

// TestReplayExactlyOnce checks that a replayed transaction is published once,
// in redo order, with the same output as the redo mined in one window.
func TestReplayExactlyOnce(t *testing.T) {
	scenarios := []replayScenario{
		{
			name: "COMMIT inside the replay window, first row withheld, other transaction in the re-read range",
			rows: []scriptRow{
				rowStart(1005, xidT),
				rowStart(1010, xidU), rowInsert(1020, xidU, "u"), rowCommit(1030, xidU),
				rowInsert(1100, xidT, "1").withheldUntil(2), rowInsert(1120, xidT, "2"), rowCommit(1130, xidT),
			},
			tips: []uint64{1100, 1200},
			want: []any{"u", "1", "2"},
			check: func(t *testing.T, r *cycleRig) {
				q := r.calls[1]
				assert.True(t, q.filtered)
				assert.Equal(t, uint64(1004), q.lo, "the window starts just below the START of the replayed transaction")
				assert.Equal(t, uint64(1200), q.hi)
				assert.Equal(t, uint64(1100), q.processed)
				assert.Equal(t, []uint64{1005, 1100, 1120, 1130}, q.servedSCNs(), "U committed in the re-read range and is not read again")
			},
		},
		{
			name: "ROLLBACK inside the replay window",
			rows: []scriptRow{
				rowStart(1050, xidT), rowInsert(1060, xidT, "1"), rowInsert(1100, xidT, "2").withheldUntil(2),
				rowRollback(1150, xidT),
			},
			tips: []uint64{1100, 1200},
			want: nil,
		},
		{
			name: "row withheld at the window end appears on the replay",
			rows: []scriptRow{
				rowStart(1050, xidT), rowInsert(1060, xidT, "a"), rowInsert(1100, xidT, "b").withheldUntil(2),
				rowCommit(1130, xidT),
			},
			tips: []uint64{1100, 1200},
			want: []any{"a", "b"},
			check: func(t *testing.T, r *cycleRig) {
				assert.Equal(t, []uint64{1050, 1060, 1100, 1130}, r.calls[1].servedSCNs(), "the whole transaction is read again")
			},
		},
		{
			name: "first mined row is not a START",
			rows: []scriptRow{
				rowInsert(1060, xidT, "1"), rowInsert(1100, xidT, "2").withheldUntil(2), rowCommit(1130, xidT),
			},
			tips: []uint64{1100, 1200},
			want: []any{"1", "2"},
			check: func(t *testing.T, r *cycleRig) {
				q := r.calls[1]
				assert.Equal(t, uint64(1059), q.lo, "the window starts at the first row this process mined, there is no START to read")
				assert.Equal(t, []uint64{1060, 1100, 1130}, q.servedSCNs())
			},
		},
		{
			name: "ORA-01368 mid-query after other transactions were processed, then a retry",
			rows: []scriptRow{
				rowStart(1050, xidT), rowInsert(1060, xidT, "1"), rowInsert(1100, xidT, "2").withheldUntil(2),
				rowStart(1105, xidW), rowInsert(1110, xidW, "w"), rowCommit(1115, xidW),
				rowInsert(1120, xidT, "3"), rowCommit(1140, xidT),
			},
			tips: []uint64{1100, 1200, 1200},
			// T START, 1060, 1100, W START, W row, W COMMIT, T 1120 are processed.
			faults: map[int]queryFault{2: {after: 7, err: ora01368()}},
			want:   []any{"w", "1", "2", "3"},
			check: func(t *testing.T, r *cycleRig) {
				retry := r.calls[2]
				assert.Equal(t, uint64(1049), retry.lo, "the retry starts from the START of T again")
				assert.Equal(t, uint64(1119), retry.processed, "the position was moved to just below the last row")
				assert.Equal(t, []uint64{1050, 1060, 1100, 1120, 1140}, retry.servedSCNs(), "W is not read again")
			},
		},
		{
			name: "ORA-01368 after the replayed transaction committed, then a retry",
			rows: []scriptRow{
				rowStart(1050, xidT), rowInsert(1060, xidT, "1"), rowInsert(1100, xidT, "2").withheldUntil(2), rowCommit(1110, xidT),
				rowStart(1120, xidW), rowInsert(1130, xidW, "w"), rowCommit(1140, xidW),
			},
			tips: []uint64{1100, 1200, 1200},
			// T START, 1060, 1100, T COMMIT, W START are processed.
			faults: map[int]queryFault{2: {after: 5, err: ora01368()}},
			want:   []any{"1", "2", "w"},
			check: func(t *testing.T, r *cycleRig) {
				retry := r.calls[2]
				assert.Equal(t, uint64(1119), retry.processed)
				// fromSCN of a carried replay does not move up when T ends, so the
				// retry still starts at T's START.
				assert.Equal(t, uint64(1049), retry.lo)
				assert.Equal(t, []uint64{1120, 1130, 1140}, retry.servedSCNs(), "T is not read again")
			},
		},
		{
			name: "COMMIT withheld at the window end of an old transaction",
			rows: []scriptRow{
				rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
				rowStart(1090, xidU).at(24 * time.Hour), rowCommit(1095, xidU).at(24 * time.Hour),
				rowCommit(1190, xidT).withheldUntil(3),
			},
			tips: []uint64{1100, 1200, 1300},
			want: []any{"1"},
		},
		{
			name:    "START only at the window end, LOB insert and locator withheld",
			lobOnly: true,
			rows: []scriptRow{
				rowStart(1100, xidT), rowLOBInsert(1100, xidT).withheldUntil(2), rowLocator(1100, xidT).withheldUntil(2),
				rowLobWrite(1105, xidT, "hello", 1), rowCommit(1110, xidT),
			},
			tips: []uint64{1100, 1200},
			want: []any{"42"},
			check: func(t *testing.T, r *cycleRig) {
				assert.Equal(t, "hello", r.pub.messages[0].Data.(map[string]any)["DOC"])
			},
		},
		{
			name:    "LOB written across the window boundary",
			lobOnly: true,
			rows: []scriptRow{
				rowStart(1010, xidT), rowLOBInsert(1015, xidT), rowLocator(1020, xidT), rowLobWrite(1030, xidT, "hello", 1),
				rowLobWrite(1110, xidT, "world", 6).withheldUntil(2), rowCommit(1120, xidT),
			},
			tips: []uint64{1100, 1200},
			want: []any{"42"},
			check: func(t *testing.T, r *cycleRig) {
				require.Len(t, r.pub.messages, 1)
				assert.Equal(t, "helloworld", r.pub.messages[0].Data.(map[string]any)["DOC"])
				assert.Contains(t, r.logs.cycleLines()[1], "txns=1 lob=1 with_events=0 rowless=0 ")
			},
		},
	}
	for _, scenario := range scenarios {
		for _, o := range rigVariants() {
			if scenario.lobOnly && !o.lob {
				continue
			}
			t.Run(scenario.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(scenario.rows...)
				r.faults = scenario.faults
				for _, tip := range scenario.tips {
					r.mustCycle(tip)
				}
				assert.Equal(t, scenario.want, r.ids())
				assert.Equal(t, o.ideal(t, scenario.tips[len(scenario.tips)-1], scenario.rows...), deliveredOf(r.pub), "the same rows as without a replay")
				if scenario.check != nil {
					scenario.check(t, r)
				}
				assertClean(t, r)
			})
		}
	}
}

// TestOtherTransactionsDuringReplay checks which rows of other transactions a
// replay processes: those above the processed position, not those below it.
func TestOtherTransactionsDuringReplay(t *testing.T) {
	rows := []scriptRow{
		rowStart(1010, xidT), // row-less, replayed
		rowStart(1020, xidU), rowInsert(1030, xidU, "u"), rowCommit(1040, xidU),
		rowStart(1050, xidW), rowInsert(1060, xidW, "w"), // open at the window end, replayed
		rowStart(1070, xidV), rowInsert(1080, xidV, "v"), rowCommit(1090, xidV),
		// The second window.
		rowCommit(1120, xidW),
		rowStart(1150, "1.1.5"), rowInsert(1160, "1.1.5", "x"), rowCommit(1170, "1.1.5"),
	}
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)
			r.mustCycle(1100)
			assert.Equal(t, []any{"u", "v"}, r.ids())
			r.mustCycle(1200)

			q := r.calls[1]
			assert.Equal(t, []uint64{1010, 1050, 1060, 1120, 1150, 1160, 1170}, q.servedSCNs(),
				"U and V committed below the processed position and are not read, X is above it and is")
			assert.Equal(t, []any{"u", "v", "w", "x"}, r.ids(), "each once")
			assert.Equal(t, o.ideal(t, 1200, rows...), deliveredOf(r.pub))
			// T never gets a row and is still open.
			assert.Equal(t, uint64(1009), r.checkpoint())
			txn, err := r.lm.txnCache.GetTransaction(t.Context(), xidT)
			require.NoError(t, err)
			assert.NotNil(t, txn)
		})
	}
}

// TestReplayUnfilteredQuery checks a replay set too big for an XID IN list:
// the query returns every row of the range and the reader skips the rows of
// transactions that are not replayed. The transactions here are all row-less.
func TestReplayUnfilteredQuery(t *testing.T) {
	tests := []struct {
		name         string
		n            int
		wantFiltered bool
	}{
		{"at the largest filtered set", maxReplayTxnFilter, true},
		{"above the largest filtered set", maxReplayTxnFilter + 1, false},
		{"far above the largest filtered set", 3 * maxReplayTxnFilter, false},
	}
	for _, test := range tests {
		for _, o := range rigVariants(false) {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				n := test.n
				r := o.newRig(t)
				for i := range n {
					r.script(rowStart(1010+uint64(i), sqlredo.TransactionID(fmt.Sprintf("2.1.%d", i+1)).String()))
				}
				r.script(
					rowStart(3600, xidU), rowInsert(3610, xidU, "u"), rowCommit(3620, xidU),
					rowStart(4100, xidW), rowInsert(4110, xidW, "w"), rowCommit(4120, xidW),
					rowStart(5100, xidV), rowInsert(5110, xidV, "v"), rowCommit(5120, xidV),
				)
				r.mustCycle(4000)
				assert.Equal(t, []any{"u"}, r.ids())
				assert.Len(t, r.lm.openTxns, n)

				r.mustCycle(5000)
				q := r.calls[1]
				assert.Equal(t, test.wantFiltered, q.filtered, "an XID filter only up to %d transactions", maxReplayTxnFilter)
				assert.Equal(t, uint64(1009), q.lo)
				if !test.wantFiltered {
					assert.Contains(t, q.servedSCNs(), uint64(3610), "the rows of U are returned")
				} else {
					assert.NotContains(t, q.servedSCNs(), uint64(3610), "the rows of U are not returned")
				}
				assert.Equal(t, []any{"u", "w"}, r.ids(), "U is not delivered again and W is processed once")
				assert.Contains(t, r.logs.cycleLines()[1], fmt.Sprintf("replay=true txns=%d lob=0 with_events=0 rowless=%d from_scn=1009 position=4000 remined_scns=2991", n, n))
				assert.Equal(t, uint64(1009), r.checkpoint(), "every one of them holds the checkpoint")

				// A third window, and the row-less transactions are still replayed.
				r.mustCycle(6000)
				assert.Equal(t, test.wantFiltered, r.calls[2].filtered)
				assert.Equal(t, []any{"u", "w", "v"}, r.ids(), "each once")
				assert.Equal(t, uint64(1009), r.checkpoint())
				assert.Len(t, r.lm.openTxns, n)
			})
		}
	}
}

// TestOldTransactionAcrossWindows checks that an old transaction with events
// is still replayed, holds the checkpoint at its START, and is delivered once.
func TestOldTransactionAcrossWindows(t *testing.T) {
	for _, age := range []time.Duration{5*time.Minute + time.Nanosecond, 24 * time.Hour} {
		rows := []scriptRow{
			rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
			// A transaction that moves the newest mined redo time.
			rowStart(1090, xidU).at(age), rowCommit(1095, xidU).at(age),
			rowInsert(1150, xidT, "2"),
			rowInsert(1250, xidT, "3"), rowCommit(1260, xidT),
		}
		for _, o := range rigVariants() {
			t.Run(age.String()+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rows...)
				r.mustCycle(1100)
				for _, tip := range []uint64{1200, 1300} {
					r.mustCycle(tip)
					if tip == 1200 {
						assert.Equal(t, uint64(1009), r.checkpoint(), "held at its START")
					}
				}
				lines := r.logs.cycleLines()
				require.Len(t, lines, 3)
				assert.Contains(t, lines[1], "replay=true txns=1 lob=0 with_events=1 rowless=0 ")
				assert.Contains(t, lines[2], "replay=true txns=1 lob=0 with_events=1 rowless=0 ")
				assert.True(t, r.calls[1].filtered)
				assert.True(t, r.calls[2].filtered)
				assert.Empty(t, r.logs.discardWarnings())
				assert.Equal(t, []any{"1", "2", "3"}, r.ids(), "delivered completely and once")
				assert.Equal(t, o.ideal(t, 1300, rows...), deliveredOf(r.pub))
				assertClean(t, r)
			})
		}
	}
}

// TestReplayCycleLine checks the per-cycle DEBUG line.
func TestReplayCycleLine(t *testing.T) {
	format := regexp.MustCompile(`^replay cycle: replay=(true|false) txns=\d+ lob=\d+ with_events=\d+ rowless=\d+ from_scn=\d+ position=\d+ remined_scns=\d+$`)

	t.Run("replay and non-replay cycles", func(t *testing.T) {
		rows := []scriptRow{
			rowStart(1010, xidT).at(0), rowLOBInsert(1015, xidT).at(0), rowLocator(1020, xidT).at(0), rowLobWrite(1030, xidT, "x", 1).at(0), // LOB
			rowStart(1020, xidU).at(8 * time.Minute), rowInsert(1025, xidU, "e").at(8 * time.Minute), // with events
			rowStart(1050, xidV).at(0),                                   // row-less
			rowStart(1011, xidW).at(0), rowInsert(1012, xidW, "d").at(0), // with events, old
			rowStart(1090, "1.1.9").at(10 * time.Minute), rowCommit(1095, "1.1.9").at(10 * time.Minute), // moves the newest redo time
		}
		for _, o := range rigVariants(true) {
			t.Run(o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.script(rows...)
				r.mustCycle(1100)
				r.mustCycle(1200)
				r.mustCycle(1300)
				r.mustCycle(1300) // nothing to mine: no line

				lines := r.logs.cycleLines()
				require.Len(t, lines, 3, "one line per mined cycle")
				for _, line := range lines {
					assert.Regexp(t, format, line)
				}
				assert.Equal(t, "replay cycle: replay=false txns=0 lob=0 with_events=0 rowless=0 from_scn=1000 position=1000 remined_scns=0", lines[0])
				assert.Equal(t, "replay cycle: replay=true txns=4 lob=1 with_events=2 rowless=1 from_scn=1009 position=1100 remined_scns=91", lines[1])
				assert.Equal(t, "replay cycle: replay=true txns=4 lob=1 with_events=2 rowless=1 from_scn=1009 position=1200 remined_scns=191", lines[2])
			})
		}
	})

	t.Run("a carried-over retry writes its own line", func(t *testing.T) {
		o := rigVariants(false)[0]
		r := o.newRig(t)
		r.script(rowStart(1010, xidT))
		r.mustCycle(1100)
		r.fail(2, 0, errBoom)
		require.Error(t, r.cycle(1200))
		r.mustCycle(1200)
		lines := r.logs.cycleLines()
		require.Len(t, lines, 3)
		want := "replay cycle: replay=true txns=1 lob=0 with_events=0 rowless=1 from_scn=1009 position=1100 remined_scns=91"
		assert.Equal(t, want, lines[1])
		assert.Equal(t, want, lines[2])
	})
}

// TestRowlessReplayAfterOra01368 checks that ORA-01368, which stops a window
// part way and moves the position, loses no row-less transaction: the one
// that was being replayed is carried over, the one whose START was mined in
// the window that failed is picked up, and both are replayed and hold the
// checkpoint until they end.
func TestRowlessReplayAfterOra01368(t *testing.T) {
	const laterWindows = 12
	for _, o := range rigVariants(false) {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(
				rowStart(1010, xidT),
				rowStart(1150, xidU), // a second row-less transaction, in the window that fails
				rowCommit(3050, xidT), rowRollback(3150, xidU),
			)
			r.mustCycle(1100) // mines T's START

			// The second window plans a replay of T and fails after U's START.
			r.fail(2, 2, ora01368())
			require.NoError(t, r.cycle(1200))
			require.NotNil(t, r.lm.lobReplay, "the replay is kept for the retry")
			assert.Equal(t, uint64(1149), r.lm.currentSCN, "the position moved to just before the last row")
			assert.Equal(t, uint64(1009), r.checkpoint(), "T still holds the checkpoint")
			assert.Contains(t, r.lm.lobReplay.txns, sqlredo.TransactionID(xidT))

			// The retry carries T over, and replays U too.
			r.mustCycle(1300)
			assert.Nil(t, r.lm.lobReplay)
			assert.Equal(t, uint64(1009), r.checkpoint())
			assert.Equal(t, map[sqlredo.TransactionID]uint64{xidT: 1010, xidU: 1150}, eventlessOf(r.lm.txnCache))

			for window := range laterWindows {
				r.mustCycle(1400 + uint64(window)*100)
				q := r.calls[len(r.calls)-1]
				assert.True(t, q.filtered, "window %d", window)
				assert.Equal(t, uint64(1009), q.lo, "window %d", window)
				assert.Equal(t, uint64(1009), r.checkpoint(), "window %d: T holds the checkpoint", window)
				assert.Contains(t, r.logs.cycleLines()[len(r.logs.cycleLines())-1], "txns=2 lob=0 with_events=0 rowless=2 ", "window %d replays both", window)
			}

			// They end, one by one, and release the checkpoint.
			r.mustCycle(3100)
			assert.Equal(t, uint64(1149), r.checkpoint(), "T ended, U holds the checkpoint")
			r.mustCycle(3200)
			assert.Empty(t, r.pub.messages)
			assertClean(t, r)
		})
	}
}

// TestReplayRollbackFailureIsRetried checks that a cache that cannot delete a
// replayed transaction's keys fails the cycle, and the next cycle replays the
// same set with nothing lost or duplicated at the COMMIT.
func TestReplayRollbackFailureIsRetried(t *testing.T) {
	res, fc := newFlakyCacheResources(t)
	o := rigOpts{
		cacheName: "connect cache resource", strategy: WindowStrategySCNWindow,
		newCache: func(int) TransactionCache { return newConnectCacheOver(res) },
	}
	rows := []scriptRow{
		rowStart(1010, xidT), rowInsert(1020, xidT, "1"), rowInsert(1150, xidT, "2"), rowCommit(1160, xidT),
	}
	want := (rigOpts{cacheName: "in memory", newCache: newTestCaches()["in memory"], strategy: WindowStrategySCNWindow}).ideal(t, 1200, rows...)

	r := o.newRig(t)
	r.script(rows...)
	r.mustCycle(1100)
	require.Empty(t, r.pub.messages)

	fc.failDelete = true
	require.ErrorContains(t, r.cycle(1200), "resetting transaction")
	assert.Empty(t, r.pub.messages)
	assert.Equal(t, uint64(1009), r.checkpoint(), "the transaction still holds the checkpoint")

	fc.failDelete = false
	r.mustCycle(1200)
	assert.Equal(t, []any{"1", "2"}, r.ids())
	assert.Equal(t, want, deliveredOf(r.pub), "delivered as without a failure")
	assertClean(t, r)
}

// max_transaction_age and age tests.

// lateRows are rows a discarded transaction goes on writing, by kind.
var lateRows = []struct {
	name string
	mk   func(d time.Duration) *sqlredo.RedoEvent
}{
	{"locator", func(d time.Duration) *sqlredo.RedoEvent {
		return stamped(lobEv(530, "1.1.1", sqlredo.OpSelectLobLocator, lobLocatorSQL), d)
	}},
	{"lob write", func(d time.Duration) *sqlredo.RedoEvent { return stamped(lobWriteEv(531, "1.1.1", "late", 1), d) }},
	{"lob trim", func(d time.Duration) *sqlredo.RedoEvent {
		return stamped(lobEv(532, "1.1.1", sqlredo.OpLobTrim, ""), d)
	}},
	{"dml", func(d time.Duration) *sqlredo.RedoEvent { return stamped(ckptInsert(533, "1.1.1", "late"), d) }},
	{"second start", func(d time.Duration) *sqlredo.RedoEvent { return stamped(startEv(534, "1.1.1"), d) }},
}

func feedLateRows(t *testing.T, m *ageMiner, d time.Duration) {
	t.Helper()
	for _, row := range lateRows {
		require.NoError(t, m.lm.processRedoEvent(t.Context(), row.mk(d)), row.name)
	}
}

// TestMaxTransactionAgeDiscard checks which open transactions are discarded
// when planning the replay, and what the replay is then.
func TestMaxTransactionAgeDiscard(t *testing.T) {
	const position = uint64(500)
	tests := []struct {
		name    string
		maxAge  time.Duration
		lobOnly bool
		txns    []planTxn
		clock   time.Duration // newest mined redo time

		wantDiscarded []sqlredo.TransactionID
		wantReplayed  map[sqlredo.TransactionID]struct{} // nil: no replay
		wantFrom      uint64
	}{
		{
			name: "disabled never discards", maxAge: 0,
			txns:         []planTxn{{id: "1.1.1", start: 100, events: 2}},
			clock:        10 * 24 * time.Hour,
			wantReplayed: ids("1.1.1"), wantFrom: 100,
		},
		{
			name: "over the limit", maxAge: testMaxAge,
			txns:          []planTxn{{id: "1.1.1", start: 100, events: 2}},
			clock:         time.Hour,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
		},
		{
			name: "one nanosecond over the limit", maxAge: testMaxAge,
			txns:          []planTxn{{id: "1.1.1", start: 100, events: 2}},
			clock:         testMaxAge + time.Nanosecond,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
		},
		{
			name: "exactly at the limit is kept", maxAge: testMaxAge,
			txns:         []planTxn{{id: "1.1.1", start: 100, events: 2}},
			clock:        testMaxAge,
			wantReplayed: ids("1.1.1"), wantFrom: 100,
		},
		{
			name: "LOB transaction with events", maxAge: testMaxAge, lobOnly: true,
			txns:          []planTxn{{id: "1.1.1", start: 100, events: 1, lob: true}},
			clock:         time.Hour,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
		},
		{
			name: "LOB transaction without events", maxAge: testMaxAge, lobOnly: true,
			txns:          []planTxn{{id: "1.1.1", start: 100, lob: true}},
			clock:         time.Hour,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
		},
		{
			name: "row-less transaction over the limit", maxAge: testMaxAge,
			txns:          []planTxn{{id: "1.1.1", start: 100}},
			clock:         10 * 24 * time.Hour,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
		},
		{
			name: "row-less transaction exactly at the limit is kept", maxAge: testMaxAge,
			txns:         []planTxn{{id: "1.1.1", start: 100}},
			clock:        testMaxAge,
			wantReplayed: ids("1.1.1"), wantFrom: 100,
		},
		{
			name: "row-less transaction with the age check disabled", maxAge: 0,
			txns:         []planTxn{{id: "1.1.1", start: 100}},
			clock:        10 * 24 * time.Hour,
			wantReplayed: ids("1.1.1"), wantFrom: 100,
		},
		{
			name: "a young row-less transaction older in SCN than the discarded one sets the start", maxAge: testMaxAge,
			txns: []planTxn{
				{id: "1.1.1", start: 30, events: 1}, // old
				{id: "1.1.2", start: 20, startAt: 8 * time.Minute},
				{id: "1.1.3", start: 50, startAt: 9 * time.Minute, events: 1},
			},
			clock:         10 * time.Minute,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1"},
			wantReplayed:  ids("1.1.2", "1.1.3"), wantFrom: 20,
		},
		{
			name: "an old row-less transaction does not set the start of the replay", maxAge: testMaxAge,
			txns: []planTxn{
				{id: "1.1.1", start: 20},            // old, row-less
				{id: "1.1.2", start: 30, events: 1}, // old
				{id: "1.1.3", start: 50, startAt: 9 * time.Minute, events: 1},
			},
			clock:         10 * time.Minute,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1", "1.1.2"},
			wantReplayed:  ids("1.1.3"), wantFrom: 50,
		},
		{
			name: "the replay does not start at the START of a discarded transaction", maxAge: testMaxAge, lobOnly: true,
			txns: []planTxn{
				{id: "1.1.1", start: 30, events: 1},            // old, events
				{id: "1.1.2", start: 40, events: 1, lob: true}, // old, LOB
				{id: "1.1.3", start: 50, startAt: 9 * time.Minute, events: 1},
				{id: "1.1.4", start: 60, startAt: 9 * time.Minute, lob: true, events: 1},
			},
			clock:         10 * time.Minute,
			wantDiscarded: []sqlredo.TransactionID{"1.1.1", "1.1.2"},
			wantReplayed:  ids("1.1.3", "1.1.4"), wantFrom: 50,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forEachAgeMiner(t, test.lobOnly, test.maxAge, func(t *testing.T, m *ageMiner) {
				ctx := t.Context()
				openPlanTxns(t, m.lm, test.txns...)
				advanceClock(t, m.lm, test.clock)
				m.lm.currentSCN = position

				replay, err := m.lm.planLOBReplay(ctx)
				require.NoError(t, err)
				if test.wantReplayed == nil {
					assert.Nil(t, replay)
				} else {
					require.NotNil(t, replay)
					assert.Equal(t, test.wantReplayed, replay.txns)
					assert.Equal(t, test.wantFrom, replay.fromSCN)
				}
				assert.Len(t, m.logs.discardWarnings(), len(test.wantDiscarded), "one warning per discarded transaction")
				for _, id := range test.wantDiscarded {
					requireDiscarded(t, m, id)
				}

				// What the discarded transactions send later is never emitted.
				for i, id := range test.wantDiscarded {
					scn := uint64(1000 + 10*i)
					require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(scn, id, "late"), test.clock)))
					require.NoError(t, m.lm.processRedoEvent(ctx, stamped(commitEv(scn+1, id), test.clock)))
					requireDiscarded(t, m, id)
				}
				assert.Empty(t, m.pub.messages)
			})
		})
	}
}

func TestMaxTransactionAgeWarning(t *testing.T) {
	forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
		openPlanTxns(t, m.lm,
			planTxn{id: "1.1.1", start: 100, events: 1},
			planTxn{id: "1.1.2", start: 110, events: 1},
			planTxn{id: "1.1.3", start: 120, startAt: 59 * time.Minute, events: 1},
		)
		advanceClock(t, m.lm, time.Hour)
		m.lm.currentSCN = 500

		// The transaction that is kept goes on being replayed over several cycles.
		for cycle := range 4 {
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err, "cycle %d", cycle)
			require.NotNil(t, replay)
			assert.Equal(t, ids("1.1.3"), replay.txns)
			feedThroughReplay(t, m.lm, replay, stamped(startEv(120, "1.1.3"), 59*time.Minute), stamped(ckptInsert(121, "1.1.3", "1"), 59*time.Minute))
			m.lm.lobReplay = nil
			m.lm.currentSCN += 100
		}

		assert.Len(t, m.logs.discardWarnings(), 2, "once per discarded transaction, however many cycles")
		w := m.warningFor("1.1.1")
		assert.Contains(t, w, "SCN 100")
		assert.Contains(t, w, "max_transaction_age")
		assert.Contains(t, w, "5m0s")
		assert.NotEmpty(t, m.warningFor("1.1.2"))
		assert.Empty(t, m.warningFor("1.1.3"), "the kept transaction is not named")
	})
}

// TestMaxTransactionAgeCheckpoint checks that a discarded transaction stops
// holding the checkpoint, and the replayed one does not wait for it.
func TestMaxTransactionAgeCheckpoint(t *testing.T) {
	t.Run("only transaction", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 1})
			advanceClock(t, m.lm, time.Hour)
			m.lm.currentSCN = 500
			require.Equal(t, uint64(99), minedCheckpointSCNOf(m.lm), "it holds the checkpoint until it is discarded")

			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			assert.Nil(t, replay)
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""))
			assert.Equal(t, uint64(500), minedCheckpointSCNOf(m.lm), "the checkpoint is the position")
		})
	})

	t.Run("another transaction commits past the discarded one", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm,
				planTxn{id: "1.1.1", start: 100, events: 1},
				planTxn{id: "1.1.2", start: 200, startAt: 9 * time.Minute, events: 1},
			)
			advanceClock(t, m.lm, 10*time.Minute)
			m.lm.currentSCN = 500
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, replay)
			assert.Equal(t, uint64(200), m.lm.lowWatermarkSCN(""), "the replayed transaction holds the checkpoint")

			feedThroughReplay(t, m.lm, replay,
				stamped(startEv(200, "1.1.2"), 9*time.Minute), stamped(ckptInsert(201, "1.1.2", "x"), 9*time.Minute),
				stamped(commitEv(300, "1.1.2"), 10*time.Minute))
			require.Len(t, m.pub.messages, 1)
			assert.EqualValues(t, 300, m.pub.messages[0].CheckpointSCN, "it is not held at the START of the discarded transaction (100)")
		})
	})
}

func TestMaxTransactionAgeUnknownStart(t *testing.T) {
	forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
		ctx := t.Context()
		require.NoError(t, m.lm.processRedoEvent(ctx, startEv(100, "1.1.1")))
		require.NoError(t, m.lm.processRedoEvent(ctx, ckptInsert(101, "1.1.1", "1")))
		require.True(t, m.lm.openTxns["1.1.1"].startedAt.IsZero())
		advanceClock(t, m.lm, 48*time.Hour)
		m.lm.currentSCN = 500
		for range 3 {
			replay, err := m.lm.planLOBReplay(ctx)
			require.NoError(t, err)
			require.NotNil(t, replay)
			assert.Equal(t, ids("1.1.1"), replay.txns)
			feedThroughReplay(t, m.lm, replay, startEv(100, "1.1.1"), ckptInsert(101, "1.1.1", "1"))
			m.lm.lobReplay = nil
		}
		assert.Empty(t, m.logs.discardWarnings())
		// A transaction with an unknown age is not counted by the gauge either.
		assert.Zero(t, m.lm.oldestTransactionAge())
	})
}

// TestMaxTransactionAgeRowlessThenEvents checks that a row-less transaction
// that gets its first row later is aged from its START.
func TestMaxTransactionAgeRowlessThenEvents(t *testing.T) {
	forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
		ctx := t.Context()
		openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100})
		m.lm.currentSCN = 500

		replay, err := m.lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		advanceClock(t, m.lm, 20*time.Minute)
		feedThroughReplay(t, m.lm, replay, stamped(startEv(100, "1.1.1"), 0))
		m.lm.lobReplay = nil
		require.Empty(t, m.logs.discardWarnings(), "no plan has run since the clock moved")

		// Its first row arrives 20 minutes after its START.
		m.lm.currentSCN = 600
		require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(550, "1.1.1", "1"), 20*time.Minute)))
		assert.Equal(t, t0, m.lm.openTxns["1.1.1"].startedAt)

		m.lm.currentSCN = 700
		replay, err = m.lm.planLOBReplay(ctx)
		require.NoError(t, err)
		assert.Nil(t, replay)
		require.Len(t, m.logs.discardWarnings(), 1)
		assert.Contains(t, m.warningFor("1.1.1"), "20m0s", "its age is that of its START")
		requireDiscarded(t, m, "1.1.1")
		assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""))
	})
}

// TestMaxTransactionAgeRowless checks that a row-less transaction is discarded
// when it is over max_transaction_age, like any other open transaction: it
// leaves the replay set, stops holding the checkpoint, its later rows are
// ignored, and the warning is logged once.
func TestMaxTransactionAgeRowless(t *testing.T) {
	const id = sqlredo.TransactionID("1.1.1")
	setup := func(t *testing.T, m *ageMiner) {
		t.Helper()
		openPlanTxns(t, m.lm, planTxn{id: id, start: 100})
		advanceClock(t, m.lm, 10*time.Minute)
		m.lm.currentSCN = 500
		require.Equal(t, uint64(100), m.lm.lowWatermarkSCN(""), "setup: it holds the checkpoint")
		require.Equal(t, 10*time.Minute, m.lm.oldestTransactionAge(), "setup: it is counted")
	}
	discard := func(t *testing.T, m *ageMiner) {
		t.Helper()
		replay, err := m.lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.Nil(t, replay, "nothing is left to replay")
	}

	t.Run("it is discarded and releases the checkpoint", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			setup(t, m)
			discard(t, m)

			require.Len(t, m.logs.discardWarnings(), 1)
			w := m.warningFor(string(id))
			assert.Contains(t, w, "SCN 100")
			assert.Contains(t, w, "10m0s")
			assert.Contains(t, w, "max_transaction_age")
			assert.True(t, m.cache.IsDiscarded(id))
			requireDiscarded(t, m, id)
			assert.Empty(t, eventlessOf(m.cache))
			assert.Nil(t, m.lm.lobReplay)
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""))
			assert.Equal(t, uint64(500), minedCheckpointSCNOf(m.lm), "the checkpoint is the position")
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	t.Run("its later rows are ignored and it is warned about once", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			setup(t, m)
			discard(t, m)

			// A re-mined START and later changes, as a window that re-reads it
			// serves them.
			feedLateRows(t, m, 11*time.Minute)
			advanceClock(t, m.lm, 60*time.Minute)
			for range 3 {
				discard(t, m)
			}
			requireDiscarded(t, m, id)
			assert.Empty(t, eventlessOf(m.cache), "a re-mined START does not track it again")
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""))
			assert.Len(t, m.logs.discardWarnings(), 1, "no second warning")
			assert.Zero(t, m.lm.oldestTransactionAge())

			// Its end clears the mark and emits nothing.
			require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(commitEv(540, id), 12*time.Minute)))
			assert.False(t, m.cache.IsDiscarded(id))
			assert.Empty(t, m.pub.messages)
		})
	})

	t.Run("one that is not over age is kept", func(t *testing.T) {
		forEachAgeMiner(t, false, 10*time.Minute, func(t *testing.T, m *ageMiner) {
			setup(t, m)
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, replay)
			assert.Equal(t, ids(id), replay.rowless)
			assert.Empty(t, m.logs.discardWarnings())
			assert.False(t, m.cache.IsDiscarded(id))
		})
	})
}

// TestMaxTransactionAgeRowlessAcrossWindows runs miningCycle with a row-less
// transaction that goes over max_transaction_age, and checks what is replayed,
// where the checkpoint is, and that its later rows are ignored.
func TestMaxTransactionAgeRowlessAcrossWindows(t *testing.T) {
	// T has no row, and U moves the newest redo time to ten minutes after T
	// started. T then goes on to write, and commits.
	rows := []scriptRow{
		rowStart(1010, xidT).at(0),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowStart(1120, xidT).at(10 * time.Minute), // a re-mined START
		rowInsert(1150, xidT, "late").at(10 * time.Minute),
		rowInsert(1250, xidT, "later").at(10 * time.Minute),
		rowCommit(1350, xidT).at(10 * time.Minute),
	}
	tests := []struct {
		name          string
		maxAge        time.Duration
		wantIDs       []any
		wantReplay    bool // the later windows replay T
		wantDiscarded bool
	}{
		{name: "disabled", maxAge: 0, wantIDs: []any{"late", "later"}, wantReplay: true},
		{name: "over the limit", maxAge: 5 * time.Minute, wantDiscarded: true},
		{name: "at the limit", maxAge: 10 * time.Minute, wantIDs: []any{"late", "later"}, wantReplay: true},
	}
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxTransactionAge = test.maxAge
				r.script(rows...)

				r.mustCycle(1100)
				assert.Equal(t, uint64(1009), r.checkpoint(), "T is open")
				r.mustCycle(1200)
				assert.Equal(t, test.wantReplay, r.calls[1].filtered, "T is replayed unless it is discarded")
				if test.wantDiscarded {
					assert.Len(t, r.logs.discardWarnings(), 1)
					assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "T no longer holds the checkpoint")
					assert.Empty(t, eventlessOf(r.lm.txnCache))
					assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
					assert.Nil(t, r.lm.lobReplay)
					assert.Zero(t, r.lm.oldestTransactionAge())
				} else {
					assert.Empty(t, r.logs.discardWarnings())
					assert.Equal(t, uint64(1009), r.checkpoint())
				}
				r.mustCycle(1300)
				assert.Equal(t, test.wantReplay, r.calls[2].filtered)
				r.mustCycle(1400) // T commits
				assert.Equal(t, test.wantIDs, r.ids())
				assert.Len(t, r.logs.discardWarnings(), map[bool]int{true: 1}[test.wantDiscarded], "at most once")
				if test.wantReplay {
					assert.Equal(t, o.ideal(t, 1400, rows...), deliveredOf(r.pub))
				}
				assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "the COMMIT clears the mark")
				assertClean(t, r)
			})
		}
	}
}

// TestMaxTransactionAgeLaterRowsOfDiscarded checks that later rows of a
// discarded transaction leave no state and do not raise the gauge, and that
// its COMMIT or ROLLBACK clears the discarded mark.
func TestMaxTransactionAgeLaterRowsOfDiscarded(t *testing.T) {
	setup := func(t *testing.T, m *ageMiner) {
		t.Helper()
		openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 1, lob: m.lm.cfg.LOBEnabled})
		advanceClock(t, m.lm, 10*time.Minute)
		m.lm.currentSCN = 500
		replay, err := m.lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.Nil(t, replay)
		require.Len(t, m.logs.discardWarnings(), 1)
		requireDiscarded(t, m, "1.1.1")
		require.True(t, m.cache.IsDiscarded("1.1.1"))
	}
	requireNoState := func(t *testing.T, m *ageMiner) {
		t.Helper()
		requireDiscarded(t, m, "1.1.1")
		assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""), "the checkpoint is not held")
		assert.Empty(t, m.pub.messages)
	}

	for _, row := range lateRows {
		t.Run("a late "+row.name+" leaves no state", func(t *testing.T) {
			forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
				setup(t, m)
				require.NoError(t, m.lm.processRedoEvent(t.Context(), row.mk(11*time.Minute)))
				requireNoState(t, m)
				assert.Equal(t, uint64(500), minedCheckpointSCNOf(m.lm))
			})
		})
	}

	t.Run("it is not replayed or warned about again and the gauge stays zero", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			setup(t, m)
			require.Zero(t, m.lm.oldestTransactionAge())
			feedLateRows(t, m, 11*time.Minute)
			advanceClock(t, m.lm, 60*time.Minute)
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			assert.Nil(t, replay)
			assert.Len(t, m.logs.discardWarnings(), 1, "no second warning")
			requireNoState(t, m)
			assert.Zero(t, m.lm.oldestTransactionAge(), "nothing ages")
		})
	})

	t.Run("the gauge follows another open transaction and redo time still advances", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm,
				planTxn{id: "1.1.1", start: 100, events: 1, lob: m.lm.cfg.LOBEnabled},
				planTxn{id: "1.1.2", start: 300, startAt: 8 * time.Minute, events: 1})
			advanceClock(t, m.lm, 10*time.Minute)
			m.lm.currentSCN = 500
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, replay, "the real transaction is replayed")
			require.NotContains(t, replay.txns, sqlredo.TransactionID("1.1.1"))
			require.Equal(t, 2*time.Minute, m.lm.oldestTransactionAge())

			feedLateRows(t, m, 11*time.Minute)
			requireDiscarded(t, m, "1.1.1")
			assert.Equal(t, 3*time.Minute, m.lm.oldestTransactionAge(), "aged to the discarded transaction's later redo time")
			assert.Equal(t, uint64(300), m.lm.lowWatermarkSCN(""), "the real transaction holds the checkpoint")

			// A skipped row of an older timestamp does not move it back.
			require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(ckptInsert(531, "1.1.1", "y"), 9*time.Minute)))
			assert.Equal(t, t0.Add(11*time.Minute), m.lm.minedAt)

			require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(commitEv(540, "1.1.2"), 12*time.Minute)))
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	for _, end := range []struct {
		name string
		ev   *sqlredo.RedoEvent
	}{
		{"commit", stamped(commitEv(540, "1.1.1"), 12*time.Minute)},
		{"rollback", stamped(ckptCtl(540, sqlredo.OpRollback, "1.1.1"), 12*time.Minute)},
	} {
		t.Run("cleared by "+end.name+" and the ID is a new transaction", func(t *testing.T) {
			forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
				ctx := t.Context()
				setup(t, m)
				feedLateRows(t, m, 11*time.Minute)
				require.NoError(t, m.lm.processRedoEvent(ctx, end.ev))

				requireNoState(t, m)
				assert.False(t, m.cache.IsDiscarded("1.1.1"), "the mark is cleared")

				require.NoError(t, m.lm.processRedoEvent(ctx, stamped(startEv(600, "1.1.1"), 13*time.Minute)))
				require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(601, "1.1.1", "reused"), 13*time.Minute)))
				assert.Equal(t, uint64(600), m.lm.lowWatermarkSCN(""))
				require.NoError(t, m.lm.processRedoEvent(ctx, stamped(commitEv(610, "1.1.1"), 13*time.Minute)))
				require.Len(t, m.pub.messages, 1)
				assert.Equal(t, "reused", m.pub.messages[0].Data.(map[string]any)["ID"])
				assert.Empty(t, m.lm.openTxns)
			})
		})
	}
}

// TestMaxTransactionAgeCarriedOverReplay checks an over-age transaction
// carried over from a failed replay window. The failed attempt reset it out of
// the cache, so it is discarded only once the retry has re-mined it.
func TestMaxTransactionAgeCarriedOverReplay(t *testing.T) {
	twoTxns := func(t *testing.T, m *ageMiner) *lobReplay {
		openPlanTxns(t, m.lm,
			planTxn{id: "1.1.1", start: 100, events: 1},
			planTxn{id: "1.1.2", start: 200, startAt: 3 * time.Minute, events: 1},
		)
		advanceClock(t, m.lm, 4*time.Minute) // both under the limit
		m.lm.currentSCN = 500
		first, err := m.lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.NotNil(t, first)
		return first
	}

	t.Run("reset out of the cache", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			twoTxns(t, m)
			advanceClock(t, m.lm, 7*time.Minute) // the window fails, and 1.1.1 is over age
			retry, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, retry)
			assert.Equal(t, ids("1.1.1", "1.1.2"), retry.txns, "it is carried over, not discarded")
			assert.Equal(t, uint64(100), retry.fromSCN)
			assert.Empty(t, m.logs.discardWarnings())
			assert.Equal(t, uint64(100), m.lm.lowWatermarkSCN(""))

			feedThroughReplay(t, m.lm, retry,
				stamped(startEv(100, "1.1.1"), 0), stamped(ckptInsert(101, "1.1.1", "a"), 0),
				stamped(startEv(200, "1.1.2"), 3*time.Minute), stamped(ckptInsert(201, "1.1.2", "b"), 3*time.Minute))
			m.lm.lobReplay = nil

			m.lm.currentSCN = 600
			next, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, next)
			assert.Equal(t, ids("1.1.2"), next.txns)
			assert.Equal(t, uint64(200), next.fromSCN, "it no longer starts at the discarded START")
			require.Len(t, m.logs.discardWarnings(), 1)
			requireDiscarded(t, m, "1.1.1")
		})
	})

	t.Run("part way re-mined", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			first := twoTxns(t, m)
			feedThroughReplay(t, m.lm, first, stamped(startEv(100, "1.1.1"), 0), stamped(ckptInsert(101, "1.1.1", "a"), 0))
			advanceClock(t, m.lm, 7*time.Minute)

			retry, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, retry)
			requireDiscarded(t, m, "1.1.1")
			require.Len(t, m.logs.discardWarnings(), 1)
			assert.Equal(t, ids("1.1.2"), retry.txns, "the discarded transaction is not re-mined")
			assert.Equal(t, uint64(100), retry.fromSCN, "this window still starts at its START, which only delays the checkpoint")
		})
	})

	t.Run("a row-less transaction reset out of the cache", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100})
			advanceClock(t, m.lm, 4*time.Minute) // under the limit
			m.lm.currentSCN = 500
			first, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, first)
			requireNoTransactions(t, m.cache, "1.1.1") // reset for the replay
			advanceClock(t, m.lm, 7*time.Minute)       // the window fails, and it is over age

			retry, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, retry)
			assert.Equal(t, ids("1.1.1"), retry.txns, "it is carried over, not discarded")
			assert.Equal(t, ids("1.1.1"), retry.rowless, "still as a row-less transaction")
			assert.Empty(t, m.logs.discardWarnings())
			assert.Equal(t, uint64(100), m.lm.lowWatermarkSCN(""), "it holds the checkpoint")
			assert.Equal(t, 7*time.Minute, m.lm.oldestTransactionAge(), "and the gauge counts it")

			// The retry re-mines its START, so it is in the cache again, and the
			// next plan discards it.
			feedThroughReplay(t, m.lm, retry, stamped(startEv(100, "1.1.1"), 0))
			m.lm.lobReplay = nil
			m.lm.currentSCN = 600
			next, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			assert.Nil(t, next)
			require.Len(t, m.logs.discardWarnings(), 1)
			requireDiscarded(t, m, "1.1.1")
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""), "the checkpoint is released")
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	t.Run("only the discarded transaction was carried over", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 1})
			advanceClock(t, m.lm, 4*time.Minute)
			m.lm.currentSCN = 500
			first, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.NotNil(t, first)
			feedThroughReplay(t, m.lm, first, stamped(startEv(100, "1.1.1"), 0), stamped(ckptInsert(101, "1.1.1", "a"), 0))
			advanceClock(t, m.lm, 10*time.Minute)

			retry, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			assert.Nil(t, retry, "nothing is left to replay")
			requireDiscarded(t, m, "1.1.1")
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""), "the replay no longer holds the checkpoint")
		})
	})
}

// TestMaxTransactionEventsThroughReader checks that a transaction discarded by
// max_transaction_events leaves nothing in the reader.
func TestMaxTransactionEventsThroughReader(t *testing.T) {
	ctx := t.Context()
	const id = sqlredo.TransactionID("1.1.1")

	t.Run("a LOB transaction over the limit", func(t *testing.T) {
		forEachMiner(t, true, 0, 2, func(t *testing.T, m *ageMiner) {
			// Another real transaction, for the gauge and the checkpoint.
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(startEv(50, "1.1.2"), 0)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(51, "1.1.2", "other"), 0)))

			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(startEv(100, id), time.Minute)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(101, id, "1"), time.Minute)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(lobEv(102, id, sqlredo.OpSelectLobLocator, lobLocatorSQL), time.Minute)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(lobWriteEv(103, id, "abc", 1), time.Minute)))
			require.Contains(t, m.lm.lobStates, id, "setup: LOB state exists before the limit")
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(104, id, "2"), time.Minute)))
			require.False(t, m.cache.IsDiscarded(id), "at the limit")
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(105, id, "3"), 2*time.Minute)))

			require.True(t, m.cache.IsDiscarded(id))
			requireDiscarded(t, m, id)
			assert.Equal(t, 2*time.Minute, m.lm.oldestTransactionAge(), "only the other transaction is counted")
			assert.Equal(t, uint64(50), m.lm.lowWatermarkSCN(""), "only the other transaction holds the checkpoint")

			feedLateRows(t, m, 3*time.Minute)
			requireDiscarded(t, m, id)
			assert.Equal(t, t0.Add(3*time.Minute), m.lm.minedAt)

			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(commitEv(120, id), 4*time.Minute)))
			assert.Empty(t, m.pub.messages, "nothing is emitted")
			assert.False(t, m.cache.IsDiscarded(id), "the commit clears the mark")
			assert.Equal(t, uint64(50), m.lm.lowWatermarkSCN(""))
		})
	})

	t.Run("a LOB transaction without a START over the limit", func(t *testing.T) {
		forEachMiner(t, true, 0, 1, func(t *testing.T, m *ageMiner) {
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(lobEv(100, id, sqlredo.OpSelectLobLocator, lobLocatorSQL), 0)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(101, id, "1"), 0)))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(102, id, "2"), 0)))
			require.True(t, m.cache.IsDiscarded(id))
			requireDiscarded(t, m, id)
			assert.Equal(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""))
		})
	})

	t.Run("a transaction that was never seen and is not discarded is buffered", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptInsert(530, "7.7.7", "a"), time.Minute)))
			assert.Contains(t, m.lm.openTxns, sqlredo.TransactionID("7.7.7"))
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(commitEv(540, "7.7.7"), time.Minute)))
			require.Len(t, m.pub.messages, 1)
			assert.Equal(t, "a", m.pub.messages[0].Data.(map[string]any)["ID"])
			assert.Empty(t, m.lm.openTxns)
		})
	})
}

// TestOldestAgeGauge checks oracledb_cdc_transactions_oldest_age_seconds.
func TestOldestAgeGauge(t *testing.T) {
	tests := []struct {
		name    string
		lobOnly bool
		txns    []planTxn
		clock   time.Duration
		want    time.Duration
	}{
		{name: "no transactions", clock: time.Hour, want: 0},
		{
			name:  "whole seconds",
			txns:  []planTxn{{id: "1.1.1", start: 100, events: 1}},
			clock: 90*time.Second + 999*time.Millisecond, want: 90*time.Second + 999*time.Millisecond,
		},
		{
			name: "the oldest of several",
			txns: []planTxn{
				{id: "1.1.1", start: 100, startAt: time.Minute, events: 1},
				{id: "1.1.2", start: 110, startAt: 0, events: 1},
				{id: "1.1.3", start: 120, startAt: 2 * time.Minute, events: 1},
			},
			clock: 10 * time.Minute, want: 600 * time.Second,
		},
		{
			name:  "a row-less transaction is counted",
			txns:  []planTxn{{id: "1.1.1", start: 100}},
			clock: 10 * time.Minute, want: 600 * time.Second,
		},
		{
			name:  "a row-less transaction is the oldest",
			txns:  []planTxn{{id: "1.1.1", start: 100}, {id: "1.1.2", start: 110, startAt: 5 * time.Minute, events: 1}},
			clock: 10 * time.Minute, want: 600 * time.Second,
		},
		{
			name:  "a younger row-less transaction does not raise it",
			txns:  []planTxn{{id: "1.1.1", start: 100, startAt: 2 * time.Minute}, {id: "1.1.2", start: 110, startAt: 5 * time.Minute, events: 1}, {id: "1.1.3", start: 120, startAt: 6 * time.Minute}},
			clock: 10 * time.Minute, want: 480 * time.Second,
		},
		{
			name:    "a LOB transaction without events is included",
			lobOnly: true,
			txns:    []planTxn{{id: "1.1.1", start: 100, lob: true}},
			clock:   4 * time.Minute, want: 240 * time.Second,
		},
		{
			name:    "a LOB transaction is the oldest",
			lobOnly: true,
			txns: []planTxn{
				{id: "1.1.1", start: 100, startAt: 0, lob: true, events: 1},
				{id: "1.1.2", start: 110, startAt: time.Minute, events: 1},
			},
			clock: 4 * time.Minute, want: 240 * time.Second,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			forEachAgeMiner(t, test.lobOnly, 0, func(t *testing.T, m *ageMiner) {
				openPlanTxns(t, m.lm, test.txns...)
				advanceClock(t, m.lm, test.clock)
				assert.Equal(t, test.want, m.lm.oldestTransactionAge())
			})
		})
	}

	t.Run("a transaction in a replay and a row-less one are both counted", func(t *testing.T) {
		forEachAgeMiner(t, false, 0, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 1}, planTxn{id: "1.1.2", start: 50, startAt: -time.Hour})
			advanceClock(t, m.lm, 3*time.Minute)
			m.lm.currentSCN = 500
			replay, err := m.lm.planLOBReplay(t.Context())
			require.NoError(t, err)
			require.Len(t, replay.txns, 2)
			requireNoTransactions(t, m.cache, "1.1.1") // reset for the replay
			assert.Equal(t, 63*time.Minute, m.lm.oldestTransactionAge(), "the row-less one started an hour before the clock's start")
			requireNoTransactions(t, m.cache, "1.1.2") // reset for the replay too
		})
	})

	t.Run("a row-less transaction is counted until it ends or is discarded", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			ctx := t.Context()
			openPlanTxns(t, m.lm,
				planTxn{id: "1.1.1", start: 100, startAt: 0},
				planTxn{id: "1.1.2", start: 110, startAt: 3 * time.Minute},
				planTxn{id: "1.1.3", start: 120, startAt: 4 * time.Minute},
			)
			advanceClock(t, m.lm, 4*time.Minute+30*time.Second)
			require.Equal(t, 270*time.Second, m.lm.oldestTransactionAge())

			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(commitEv(200, "1.1.1"), 5*time.Minute)))
			assert.Equal(t, 120*time.Second, m.lm.oldestTransactionAge(), "1.1.2 is the oldest after 1.1.1 commits, the clock is at 5m")
			require.NoError(t, m.lm.processRedoEvent(ctx, stamped(ckptCtl(201, sqlredo.OpRollback, "1.1.2"), 5*time.Minute)))
			assert.Equal(t, 60*time.Second, m.lm.oldestTransactionAge())

			// Discarded: over the limit once the clock moves on.
			advanceClock(t, m.lm, 10*time.Minute)
			require.Equal(t, 6*time.Minute, m.lm.oldestTransactionAge())
			m.lm.currentSCN = 500
			replay, err := m.lm.planLOBReplay(ctx)
			require.NoError(t, err)
			assert.Nil(t, replay)
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	t.Run("follows the oldest as transactions end and after a discard", func(t *testing.T) {
		forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
			ctx := t.Context()
			openPlanTxns(t, m.lm,
				planTxn{id: "1.1.1", start: 100, startAt: 0, events: 1},
				planTxn{id: "1.1.2", start: 110, startAt: 2 * time.Minute, events: 1},
				planTxn{id: "1.1.3", start: 120, startAt: 9 * time.Minute, events: 1},
			)
			advanceClock(t, m.lm, 10*time.Minute)
			require.Equal(t, 600*time.Second, m.lm.oldestTransactionAge())

			m.lm.currentSCN = 500 // 1.1.1 and 1.1.2 are discarded
			_, err := m.lm.planLOBReplay(ctx)
			require.NoError(t, err)
			assert.Equal(t, 60*time.Second, m.lm.oldestTransactionAge(), "the discarded transactions no longer count")

			require.NoError(t, m.lm.processRedoEvent(ctx, commitEv(200, "1.1.3")))
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	t.Run("a LOB-only transaction is in the cache's open set", func(t *testing.T) {
		const id = sqlredo.TransactionID("1.1.1")
		rows := map[string][]*sqlredo.RedoEvent{
			"locator only":      {lobEv(100, id, sqlredo.OpSelectLobLocator, lobLocatorSQL)},
			"lone lob write":    {lobWriteEv(100, id, "abc", 1)},
			"start and locator": {startEv(90, id), lobEv(100, id, sqlredo.OpSelectLobLocator, lobLocatorSQL)},
		}
		for name, evs := range rows {
			t.Run(name, func(t *testing.T) {
				forEachAgeMiner(t, true, 0, func(t *testing.T, m *ageMiner) {
					for _, ev := range evs {
						require.NoError(t, m.lm.processRedoEvent(t.Context(), stamped(ev, 0)))
					}
					advanceClock(t, m.lm, 7*time.Minute)
					assert.Contains(t, m.cache.OpenTransactions(), id)
					assert.NotEqual(t, uint64(math.MaxUint64), m.lm.lowWatermarkSCN(""), "it holds the checkpoint")
					assert.Equal(t, 7*time.Minute, m.lm.oldestTransactionAge())
				})
			})
		}
	})

	t.Run("reader state of a transaction the cache discarded is not counted", func(t *testing.T) {
		forEachAgeMiner(t, true, 0, func(t *testing.T, m *ageMiner) {
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, lob: true})
			advanceClock(t, m.lm, time.Minute)
			require.NoError(t, m.cache.DiscardTransaction(t.Context(), "1.1.1"))
			require.Contains(t, m.lm.lobStates, sqlredo.TransactionID("1.1.1"))
			assert.Zero(t, m.lm.oldestTransactionAge())
		})
	})

	t.Run("a nil gauge is skipped", func(t *testing.T) {
		forEachAgeMiner(t, false, 0, func(t *testing.T, m *ageMiner) {
			m.lm.oldestAgeMetric = nil
			openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 1})
			advanceClock(t, m.lm, time.Minute)
			assert.NotPanics(t, m.lm.updateOldestAgeMetric)
		})
	})
}

// TestMaxTransactionAgeAcrossWindows runs miningCycle with max_transaction_age
// set and checks what is delivered and where the checkpoint is.
func TestMaxTransactionAgeAcrossWindows(t *testing.T) {
	// T is open from the first window on. U moves the newest redo time to ten
	// minutes after T started. T goes on writing in the second window and
	// commits, and V is a transaction that is not affected.
	rows := []scriptRow{
		rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowInsert(1150, xidT, "2"), rowCommit(1160, xidT),
		rowStart(1170, xidV), rowInsert(1180, xidV, "v"), rowCommit(1190, xidV),
	}
	tests := []struct {
		name         string
		maxAge       time.Duration
		wantIDs      []any
		wantReplay   bool // the second window replays T
		wantWarnings int
	}{
		{name: "disabled", maxAge: 0, wantIDs: []any{"1", "2", "v"}, wantReplay: true},
		{name: "over the limit", maxAge: 5 * time.Minute, wantIDs: []any{"v"}, wantWarnings: 1},
		{name: "at the limit", maxAge: 10 * time.Minute, wantIDs: []any{"1", "2", "v"}, wantReplay: true},
	}
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxTransactionAge = test.maxAge
				r.script(rows...)

				r.mustCycle(1100)
				assert.Equal(t, uint64(1009), r.checkpoint(), "T is open")
				r.mustCycle(1200)
				assert.Equal(t, test.wantReplay, r.calls[1].filtered)
				assert.Len(t, r.logs.discardWarnings(), test.wantWarnings)
				assert.Equal(t, test.wantIDs, r.ids())
				if test.wantReplay {
					assert.Equal(t, o.ideal(t, 1200, rows...), deliveredOf(r.pub), "delivered as without a replay")
				}
				assertClean(t, r)
			})
		}
	}
}

// TestMaxTransactionAgeLOBTransactionNeverEnds checks that a discarded LOB
// transaction that never ends leaves nothing behind, even when a later LOB row
// of it arrives.
func TestMaxTransactionAgeLOBTransactionNeverEnds(t *testing.T) {
	rows := []scriptRow{
		rowStart(1010, xidT).at(0), rowLOBInsert(1015, xidT).at(0), rowLocator(1020, xidT).at(0), rowLobWrite(1030, xidT, "hello", 1).at(0),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowLobWrite(1150, xidT, "world", 6).at(11 * time.Minute),
	}
	for _, o := range rigVariants(true) {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			r.script(rows...)
			r.mustCycle(1100)
			assert.Equal(t, uint64(1009), r.checkpoint())
			r.mustCycle(1200)
			r.mustCycle(1300)

			assert.Empty(t, r.pub.messages)
			assert.Len(t, r.logs.discardWarnings(), 1, "once")
			assert.Nil(t, r.lm.lobReplay)
			assert.False(t, r.calls[2].filtered, "it is not replayed")
			assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "and does not hold the checkpoint")
			tid := sqlredo.TransactionID(xidT)
			assert.NotContains(t, r.lm.pendingLOBWrites, tid)
			assert.NotContains(t, r.lm.lobStates, tid)
			assert.NotContains(t, r.lm.openTxns, tid)
			assert.True(t, r.lm.txnCache.IsDiscarded(tid), "the mark stays until its COMMIT or ROLLBACK")
			assert.Zero(t, r.lm.oldestTransactionAge())
		})
	}
}

// TestOldestAgeGaugeInMiningCycle checks that miningCycle keeps the gauge up to
// date, including when it ends early.
func TestOldestAgeGaugeInMiningCycle(t *testing.T) {
	rows := []scriptRow{
		rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0),
		rowStart(1090, xidU).at(2*time.Minute + 500*time.Millisecond), rowCommit(1095, xidU).at(2*time.Minute + 500*time.Millisecond),
		rowCommit(1150, xidT),
	}
	for _, o := range rigVariants(false) {
		t.Run(o.name(), func(t *testing.T) {
			r := o.newRig(t)
			r.script(rows...)

			r.mustCycle(1100)
			assert.Equal(t, 2*time.Minute+500*time.Millisecond, r.lm.oldestTransactionAge(), "T has been open for 2m30s of redo time")
			r.mustCycle(1100) // nothing to mine
			assert.Equal(t, 2*time.Minute+500*time.Millisecond, r.lm.oldestTransactionAge())
			r.mustCycle(1200)
			assert.Zero(t, r.lm.oldestTransactionAge(), "T committed")
		})
	}
}

// TestOldestAgeGaugeRowlessInMiningCycle checks that miningCycle reports a
// row-less transaction in the gauge while it is open, including in the window
// that mined its START, and that the gauge goes back to zero when it ends or
// is discarded.
func TestOldestAgeGaugeRowlessInMiningCycle(t *testing.T) {
	const age = 2*time.Minute + 30*time.Second
	tests := []struct {
		name   string
		end    scriptRow
		maxAge time.Duration
		// ageAfterSecondCycle is the gauge after the cycle that has nothing to
		// mine, which discards a transaction over age, and after the next window.
		ageAfterSecondCycle time.Duration
	}{
		{name: "commit", end: rowCommit(1250, xidT), ageAfterSecondCycle: age},
		{name: "rollback", end: rowRollback(1250, xidT), ageAfterSecondCycle: age},
		{name: "discard", end: rowCommit(1250, xidT), maxAge: time.Minute, ageAfterSecondCycle: 0},
	}
	for _, test := range tests {
		for _, o := range rigVariants(false) {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxTransactionAge = test.maxAge
				r.script(
					rowStart(1010, xidT).at(0),
					rowStart(1090, xidU).at(age), rowCommit(1095, xidU).at(age),
					test.end,
				)

				r.mustCycle(1100)
				assert.Equal(t, age, r.lm.oldestTransactionAge(), "T started in this window and has no row")
				r.mustCycle(1100) // nothing to mine, but it still ages the open transactions
				assert.Equal(t, test.ageAfterSecondCycle, r.lm.oldestTransactionAge())

				r.mustCycle(1200)
				assert.Equal(t, test.ageAfterSecondCycle, r.lm.oldestTransactionAge(), "T is replayed, or discarded")
				r.mustCycle(1300)
				assert.Zero(t, r.lm.oldestTransactionAge(), "T ended")
			})
		}
	}
}

// TestDiscardedTransactionIsNotRememberedAcrossRestart pins that a discard is
// lost on restart: rows of the transaction past the checkpoint are then
// emitted at its COMMIT.
func TestDiscardedTransactionIsNotRememberedAcrossRestart(t *testing.T) {
	forEachAgeMiner(t, false, testMaxAge, func(t *testing.T, m *ageMiner) {
		ctx := t.Context()
		openPlanTxns(t, m.lm, planTxn{id: "1.1.1", start: 100, events: 2})
		advanceClock(t, m.lm, time.Hour)
		m.lm.currentSCN = 500
		replay, err := m.lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.Nil(t, replay)
		require.Equal(t, uint64(500), minedCheckpointSCNOf(m.lm), "the checkpoint went past the START")

		restarted, pub, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		restarted.currentSCN = 500
		require.NoError(t, restarted.processRedoEvent(ctx, stamped(ckptInsert(530, "1.1.1", "after"), time.Hour)))
		require.NoError(t, restarted.processRedoEvent(ctx, stamped(commitEv(540, "1.1.1"), time.Hour)))
		require.Len(t, pub.messages, 1, "a partial transaction: only what is past the checkpoint")
		assert.Equal(t, "after", pub.messages[0].Data.(map[string]any)["ID"])
	})
}

// TestMiningCycleDatabaseClock checks that the database time moves the clock
// once the reader has read the redo up to the SCN read with it, so a
// transaction open in a quiet database is discarded, and that it never does so
// while the reader trails, takes an unknown time or moves the clock back.
func TestMiningCycleDatabaseClock(t *testing.T) {
	tests := []struct {
		name         string
		dbNow        time.Duration // relative to t0
		window       uint64        // SCN window, 0 for the default
		noDBNow      bool          // the database time is unknown
		txnAt        time.Duration // redo time of T
		tips         []uint64      // the tip of each cycle
		wantWarnings int
		wantClock    time.Duration
	}{
		{name: "sample reached in its own cycle, then an idle cycle", dbNow: time.Hour, tips: []uint64{1100, 1100}, wantWarnings: 1, wantClock: time.Hour},
		{name: "sample reached in its own cycle, then a mining cycle", dbNow: time.Hour, tips: []uint64{1100, 1200}, wantWarnings: 1, wantClock: time.Hour},
		{name: "a reader short of the sample does not use it", dbNow: time.Hour, window: 50, tips: []uint64{1200, 1200}},
		{name: "an unknown time takes no sample", noDBNow: true, tips: []uint64{1100, 1100}},
		{name: "never moves the clock back", dbNow: -time.Hour, txnAt: 10 * time.Minute, tips: []uint64{1100, 1100}, wantClock: 10 * time.Minute},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			o := rigVariants()[0]
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			if test.window > 0 {
				r.lm.cfg.SCNWindowSize = int(test.window)
			}
			r.fc.dbNow = t0.Add(test.dbNow)
			if test.noDBNow {
				r.fc.dbNow = time.Time{}
			}
			r.script(rowStart(1010, xidT).at(test.txnAt), rowInsert(1020, xidT, "1").at(test.txnAt))

			for _, tip := range test.tips {
				r.mustCycle(tip)
			}
			assert.Len(t, r.logs.discardWarnings(), test.wantWarnings)
			assert.True(t, r.lm.minedAt.Equal(t0.Add(test.wantClock)), "clock is %s after t0", r.lm.minedAt.Sub(t0))
			if test.wantWarnings > 0 {
				assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
				assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "it no longer holds the checkpoint")
			}
		})
	}
}

// TestMiningCycleDatabaseClockWaitsForUnreadRedo checks that a database time
// does not age transactions while redo from before it is unread, so a COMMIT
// in that redo is delivered rather than the transaction discarded.
func TestMiningCycleDatabaseClockWaitsForUnreadRedo(t *testing.T) {
	newRig := func(t *testing.T, rows ...scriptRow) *cycleRig {
		r := rigVariants()[0].newRig(t)
		r.lm.cfg.MaxTransactionAge = 5 * time.Minute
		r.script(rows...)
		return r
	}
	open := []scriptRow{rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "1").at(0)}

	// The reader is at 1100 and CURRENT_SCN is 1200 at database time +1h, so
	// the transaction is over age at that time and the window is mined rather
	// than deferred. A COMMIT inside it was made before +1h and is delivered.
	t.Run("COMMIT in the deferrable range", func(t *testing.T) {
		r := newRig(t, append(slices.Clone(open), rowCommit(1150, xidT).at(time.Minute))...)
		r.mustCycle(1100)
		r.lm.cfg.MinSCNWindowSize = 1000
		r.fc.dbNow = t0.Add(time.Hour)
		calls := len(r.calls)
		for range 3 {
			r.mustCycle(1200)
			assert.Empty(t, r.logs.discardWarnings())
			assert.False(t, r.lm.txnCache.IsDiscarded(xidT))
		}
		assert.Len(t, r.calls, calls+1, "the window was mined once, not deferred")
		assert.Equal(t, []any{"1"}, r.ids(), "delivered once")
		assert.True(t, r.lm.minedAt.Equal(t0.Add(time.Hour)))
		assertClean(t, r)
	})

	// A COMMIT above the CURRENT_SCN that was read at +1h was made after +1h.
	// The transaction was open past the limit by then, so the discard is right.
	for _, commitAt := range []time.Duration{time.Hour, 2 * time.Hour} {
		t.Run(fmt.Sprintf("COMMIT above CURRENT_SCN made at +%s", commitAt), func(t *testing.T) {
			r := newRig(t, append(slices.Clone(open), rowCommit(1250, xidT).at(commitAt))...)
			r.mustCycle(1100)
			r.lm.cfg.MinSCNWindowSize = 1000
			r.fc.dbNow = t0.Add(time.Hour)
			for range 3 {
				r.mustCycle(1200)
			}
			assert.Len(t, r.logs.discardWarnings(), 1, "open for an hour at +1h, over the limit")
			r.mustCycle(1300) // reads the COMMIT of the discarded transaction
			r.mustCycle(1300)
			assert.Len(t, r.logs.discardWarnings(), 1, "once")
			assert.Empty(t, r.pub.messages, "a discarded transaction is not delivered")
			assertClean(t, r)
		})
	}

	// The tip is capped at 1100 while CURRENT_SCN is 1200, so the reader sits
	// below the sample's SCN, with or without new rows.
	for _, withCommit := range []bool{true, false} {
		name := "capped tip, quiet database"
		if withCommit {
			name = "capped tip, COMMIT above it"
		}
		t.Run(name, func(t *testing.T) {
			rows := open
			if withCommit {
				rows = append(slices.Clone(open), rowCommit(1150, xidT).at(time.Minute))
			}
			r := newRig(t, rows...)
			r.fc.writtenRedoSCN = 1101
			r.mustCycle(1100)
			r.fc.dbNow = t0.Add(time.Hour)
			for range 3 {
				r.mustCycle(1200) // idle: the position is at the capped tip
				assert.True(t, r.lm.minedAt.Equal(t0), "the clock is %s after t0", r.lm.minedAt.Sub(t0))
				assert.Empty(t, r.logs.discardWarnings())
				assert.False(t, r.lm.txnCache.IsDiscarded(xidT))
			}
			r.fc.writtenRedoSCN = 1201
			r.mustCycle(1200)
			r.mustCycle(1200)
			if withCommit {
				assert.Empty(t, r.logs.discardWarnings())
				assert.Equal(t, []any{"1"}, r.ids(), "delivered once")
				assertClean(t, r)
				return
			}
			assert.True(t, r.lm.minedAt.Equal(t0.Add(time.Hour)))
			assert.Len(t, r.logs.discardWarnings(), 1, "the quiet database ages it")
			assert.True(t, r.lm.txnCache.IsDiscarded(xidT))
		})
	}

	t.Run("a trailing reader keeps the oldest sample", func(t *testing.T) {
		r := newRig(t, open...)
		r.lm.cfg.SCNWindowSize = 50
		// The reader is at 1050, 1100, 1150, 1200 after each cycle.
		for i, tip := range []uint64{1200, 1250, 1300, 1350} {
			r.fc.dbNow = t0.Add(time.Duration(i+1) * time.Hour)
			r.mustCycle(tip)
			if i < 3 {
				assert.True(t, r.lm.minedAt.Equal(t0), "cycle %d: the clock is %s after t0", i, r.lm.minedAt.Sub(t0))
			}
		}
		assert.True(t, r.lm.minedAt.Equal(t0.Add(time.Hour)), "the first sample is applied, the clock is %s after t0", r.lm.minedAt.Sub(t0))
		assert.Nil(t, r.lm.clockSample)
		r.mustCycle(1350)
		assert.Len(t, r.logs.discardWarnings(), 1)
	})
}

// TestReadChangesClearsClockSample checks that a sample from an earlier
// connection is not carried over to a new start position.
func TestReadChangesClearsClockSample(t *testing.T) {
	db, fc := newFakeSQLDB(t, nil)
	fc.currentSCN = 100 // caught up, so the cycles only back off
	cfg := NewDefaultConfig()
	cfg.MiningBackoffInterval = time.Minute
	lm := NewMiner(db, nil, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), (&logRecorder{}).logger())
	lm.clockSample = &clockSample{dbNow: t0, scn: 1 << 40}

	ctx, cancel := context.WithCancel(t.Context())
	errCh := make(chan error, 1)
	go func() { errCh <- lm.ReadChanges(ctx, 100) }()
	require.Eventually(t, func() bool { return fc.queryCount(currentSCNQuery) >= 1 }, 5*time.Second, 10*time.Millisecond)
	cancel()
	require.ErrorIs(t, <-errCh, context.Canceled)
	assert.Nil(t, lm.clockSample, "the unknown database time takes no new sample")
}

// TestMaxEventlessTransactionAge checks that a row-less transaction over
// max_eventless_transaction_age is forgotten: it stops being replayed and
// stops holding the checkpoint, it is not discarded, and a row it writes later
// is delivered at COMMIT. Without the option nothing changes.
func TestMaxEventlessTransactionAge(t *testing.T) {
	// T has no row. U moves the newest redo time to ten minutes after T
	// started. T then writes, and commits.
	rows := []scriptRow{
		rowStart(1010, xidT),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowInsert(1250, xidT, "late").at(10 * time.Minute),
		rowCommit(1350, xidT).at(10 * time.Minute),
	}
	tests := []struct {
		name       string
		eventless  time.Duration
		maxAge     time.Duration
		wantForget bool
		// wantDiscard is set when max_transaction_age discards T first.
		wantDiscard bool
		wantIDs     []any
	}{
		{name: "disabled", wantIDs: []any{"late"}},
		{name: "under the limit", eventless: 20 * time.Minute, wantIDs: []any{"late"}},
		{name: "over the limit", eventless: 5 * time.Minute, wantForget: true, wantIDs: []any{"late"}},
		{name: "over both limits", eventless: 5 * time.Minute, maxAge: 5 * time.Minute, wantForget: true, wantIDs: []any{"late"}},
		{name: "max_transaction_age is lower", eventless: 20 * time.Minute, maxAge: 5 * time.Minute, wantDiscard: true},
	}
	for _, test := range tests {
		for _, o := range rigVariants() {
			t.Run(test.name+"/"+o.name(), func(t *testing.T) {
				r := o.newRig(t)
				r.lm.cfg.MaxEventlessTransactionAge = test.eventless
				r.lm.cfg.MaxTransactionAge = test.maxAge
				r.script(rows...)

				r.mustCycle(1100)
				assert.Equal(t, uint64(1009), r.checkpoint(), "T is open")
				r.mustCycle(1200)
				assert.Equal(t, !test.wantForget && !test.wantDiscard, r.calls[1].filtered, "T is replayed unless it is forgotten or discarded")
				if test.wantForget {
					assert.Len(t, r.logs.lines(slog.LevelDebug, "It is forgotten, not discarded"), 1)
					assert.Empty(t, r.logs.discardWarnings())
					assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "T no longer holds the checkpoint")
					assert.Empty(t, eventlessOf(r.lm.txnCache))
					assert.NotContains(t, r.lm.openTxns, sqlredo.TransactionID(xidT))
					assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "T is forgotten, not discarded")
					assert.Nil(t, r.lm.lobReplay)
					assert.Zero(t, r.lm.oldestTransactionAge())
				}

				assert.Equal(t, test.wantDiscard, r.lm.txnCache.IsDiscarded(xidT))

				r.mustCycle(1300) // T writes at 1250
				if test.wantForget {
					assert.Equal(t, uint64(1249), r.checkpoint(), "T holds the checkpoint from its first row")
				}
				r.mustCycle(1400) // T commits
				assert.Equal(t, test.wantIDs, r.ids())
				assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "the COMMIT clears the mark")
				assertClean(t, r)
			})
		}
	}
}
