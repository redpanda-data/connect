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
	"math"
	"strings"
	"testing"
	"time"

	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

func replayOf(txns ...sqlredo.TransactionID) *lobReplay {
	return &lobReplay{txns: ids(txns...)}
}

func numberedXIDs(n int) []sqlredo.TransactionID {
	out := make([]sqlredo.TransactionID, n)
	for i := range out {
		out[i] = sqlredo.TransactionID(fmt.Sprintf("2.1.%d", i+1))
	}
	return out
}

func TestQueryFilterBinds(t *testing.T) {
	tests := []struct {
		n         int
		wantBinds int // 0: unfiltered
	}{
		{1, 1},
		{2, 2},
		{3, 4},
		{4, 4},
		{5, 8},
		{maxReplayTxnFilter, 512},
		{maxReplayTxnFilter + 1, 0},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d transactions", test.n), func(t *testing.T) {
			xids := numberedXIDs(test.n)
			pred, args, ok := replayOf(xids...).queryFilter()
			require.Equal(t, test.wantBinds > 0, ok)
			if !ok {
				assert.Empty(t, pred)
				assert.Empty(t, args)
				return
			}
			require.Len(t, args, test.wantBinds)
			assert.Equal(t, hexFilter(make([]string, test.wantBinds)...), pred, "padded to a power of two")
			// The padding repeats the last XID, and every XID is bound as its raw bytes.
			for _, pad := range args[test.n:] {
				assert.Equal(t, args[test.n-1], pad)
			}
			for _, id := range xids {
				raw, err := id.RawXID()
				require.NoError(t, err)
				assert.Contains(t, args, strings.ToUpper(fmt.Sprintf("%x", raw)))
			}
		})
	}
}

func TestQueryFilterBindValues(t *testing.T) {
	pred, args, ok := replayOf("255.171.4294967295", "1.2.3", "171.255.10").queryFilter()
	require.True(t, ok)
	// Sorted by transaction ID as a string, upper-case hex strings, the last one repeated.
	assert.Equal(t, []any{"0100020003000000", "AB00FF000A000000", "FF00AB00FFFFFFFF", "FF00AB00FFFFFFFF"}, args)
	assert.Equal(t, " AND (SCN > :3 OR XID IN (HEXTORAW(:4), HEXTORAW(:5), HEXTORAW(:6), HEXTORAW(:7)))", pred)

	_, _, ok = replayOf().queryFilter()
	assert.True(t, ok)
	pred, args, _ = replayOf().queryFilter()
	assert.Equal(t, " AND (SCN > :3)", pred, "an empty set filters on the processed SCN only")
	assert.Empty(t, args)
}

func TestQueryFilterTextDependsOnPaddedSizeOnly(t *testing.T) {
	text := func(xids ...sqlredo.TransactionID) string {
		pred, _, ok := replayOf(xids...).queryFilter()
		require.True(t, ok)
		return pred
	}
	assert.Equal(t, text("1.1.1", "1.1.2", "1.1.3"), text("7.7.7", "8.8.8", "9.9.9", "9.9.8"), "3 and 4 pad to 4")
	assert.Equal(t, text(numberedXIDs(5)...), text(numberedXIDs(8)...))
	assert.NotEqual(t, text(numberedXIDs(4)...), text(numberedXIDs(5)...))
}

func TestReplaySkipAboveFilterLimit(t *testing.T) {
	r := replayOf(numberedXIDs(maxReplayTxnFilter + 1)...)
	r.processedSCN = 100
	_, _, ok := r.queryFilter()
	require.False(t, ok)
	assert.False(t, r.skip(ckptInsert(50, "2.1.1", "a")), "replayed transaction, already processed SCN")
	assert.True(t, r.skip(ckptInsert(50, "9.9.9", "a")), "other transaction, already processed SCN")
	assert.False(t, r.skip(ckptInsert(101, "9.9.9", "a")), "other transaction, new SCN")
}

// logRangeCallsFrom counts the log file range queries that start at SCN lo.
func logRangeCallsFrom(fc *fakeConn, lo uint64) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	n := 0
	for _, call := range fc.logRangeCalls {
		if call[0] == int64(lo) {
			n++
		}
	}
	return n
}

func TestLogFileQueriesOfReplayWindow(t *testing.T) {
	const (
		start     = uint64(100_000)
		s1        = uint64(101_500)    // queried end, which is also the session end
		wantFirst = uint64(99_900) - 1 // the START of the open transaction, minus one
	)
	redoFiles := []*LogFile{
		{FileName: "a.log", FirstSCN: 90_000, NextSCN: 100_800, Sequence: 1, Type: "ARCHIVED", Thread: 1, Status: logStatusArchived, SizeBytes: 100},
		{FileName: "b.log", FirstSCN: 100_800, NextSCN: 1 << 40, Sequence: 2, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100},
	}
	strategies := []struct {
		name string
		new  func(t *testing.T) (*LogMiner, *fakeConn, func() error)
		// extra is how many range queries the strategy makes on its own to pick the window.
		extra int
	}{
		{"scn_window", func(t *testing.T) (*LogMiner, *fakeConn, func() error) {
			lm, conn, fc := newSessionEndMiner(t)
			return lm, fc, func() error { _, err := lm.miningCycle(t.Context(), conn); return err }
		}, 0},
		{"redo_volume", func(t *testing.T) (*LogMiner, *fakeConn, func() error) {
			lm, conn, fc := newRedoVolumeMiner(t, 2, func(int) []*LogFile { return redoFiles })
			return lm, fc, func() error { _, err := lm.miningCycle(t.Context(), conn); return err }
		}, 1},
	}
	for _, strategy := range strategies {
		for _, replayed := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/replay=%t queries the log files once for the session", strategy.name, replayed), func(t *testing.T) {
				lm, fc, run := strategy.new(t)
				lm.currentSCN = start
				fc.scnSeq = []uint64{s1}
				// wantLo is where the log files are collected from. A window
				// without a replay starts its session one past the position.
				wantLo, wantStart := start, start+1
				if replayed {
					require.NoError(t, lm.txnCache.StartTransaction(t.Context(), "1.2.3", wantFirst+1))
					wantLo, wantStart = wantFirst, wantFirst
				}
				require.NoError(t, run())
				require.Equal(t, s1, lm.currentSCN)

				assert.Equal(t, []any{int64(wantStart), int64(s1)}, fc.startLogMinerArgs(t), "the session ends at the queried end")
				assert.Equal(t, 1, logRangeCallsFrom(fc, wantLo), "one query from the position to the queried end")
				wantCalls := 1
				if replayed {
					wantCalls += strategy.extra // the replay query follows the strategy's own
				}
				fc.mu.Lock()
				defer fc.mu.Unlock()
				assert.Len(t, fc.logRangeCalls, wantCalls)
				assert.Equal(t, []any{int64(wantLo), int64(s1)}, fc.logRangeCalls[len(fc.logRangeCalls)-1])
			})
		}
	}
}

func TestWarnFromSCN(t *testing.T) {
	const nonLOBStart, lobStart = uint64(100), uint64(300)
	// build opens one transaction with events and no LOB state, and one with
	// LOB state, and plans the replay of both.
	build := func(t *testing.T) (*LogMiner, *lobReplay) {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
		lm.currentSCN = 1000
		openPlanTxns(t, lm,
			planTxn{id: "1.1.1", start: nonLOBStart, events: 1},
			planTxn{id: "1.1.2", start: lobStart, events: 1, lob: true},
		)
		replay, err := lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.NotNil(t, replay)
		return lm, replay
	}

	t.Run("the non-LOB transaction is ignored, also after it ended", func(t *testing.T) {
		lm, replay := build(t)
		scn, ok := replay.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, lobStart, scn)
		assert.Equal(t, nonLOBStart, replay.fromSCN)

		lm.endTxn("1.1.1")
		require.Equal(t, nonLOBStart, replay.fromSCN, "fromSCN does not move up when a transaction ends")
		scn, ok = replay.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, lobStart, scn)

		lm.endTxn("1.1.2")
		_, ok = replay.warnFromSCN()
		assert.False(t, ok, "nothing to warn about after the LOB transaction ended")
	})

	t.Run("a replay that never had a non-LOB transaction uses fromSCN", func(t *testing.T) {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), true)
		lm.currentSCN = 1000
		openPlanTxns(t, lm, planTxn{id: "1.1.2", start: lobStart, events: 1, lob: true})
		replay, err := lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		scn, ok := replay.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, replay.fromSCN, scn)
	})

	t.Run("hadNonLOB is carried over an interrupted replay", func(t *testing.T) {
		lm, first := build(t)
		lm.endTxn("1.1.1") // the window failed after the non-LOB transaction committed
		second, err := lm.planLOBReplay(t.Context())
		require.NoError(t, err)
		require.NotSame(t, first, second)
		assert.True(t, second.hadNonLOB)
		assert.Equal(t, nonLOBStart, second.fromSCN)
		scn, ok := second.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, lobStart, scn, "the LOB start, not fromSCN")
	})
}

// eventlessFixture opens row-less transactions with several START SCNs, and
// one transaction with events. Every row-less transaction counts, however long
// it has been open.
func eventlessFixture(t *testing.T, lm *LogMiner) {
	t.Helper()
	ctx := t.Context()
	for id, scn := range map[sqlredo.TransactionID]uint64{"1.1.1": 100, "1.1.2": 200, "1.1.3": 300, "1.1.4": 400} {
		require.NoError(t, lm.txnCache.StartTransaction(ctx, id, scn))
	}
	require.NoError(t, lm.txnCache.StartTransaction(ctx, "1.1.5", 50))
	require.NoError(t, lm.txnCache.AddEvent(ctx, "1.1.5", 51, testDML))
}

func TestRowlessLowWatermark(t *testing.T) {
	tests := []struct {
		name    string
		exclude sqlredo.TransactionID
		want    uint64 // minRowlessSCN
	}{
		{"nothing excluded", "", 100},
		{"lowest excluded", "1.1.1", 200},
		{"a middle one excluded", "1.1.2", 100},
		{"highest excluded", "1.1.4", 100},
		{"unknown transaction excluded", "9.9.9", 100},
		{"transaction with events excluded", "1.1.5", 100},
	}
	for cacheName, newCache := range newTestCaches() {
		for _, test := range tests {
			t.Run(cacheName+"/"+test.name, func(t *testing.T) {
				lm, _, _ := newMinerWithCache(t, newCache(0), false)
				eventlessFixture(t, lm)

				assert.Equal(t, map[sqlredo.TransactionID]uint64{"1.1.1": 100, "1.1.2": 200, "1.1.3": 300, "1.1.4": 400}, eventlessOf(lm.txnCache), "every row-less transaction is tracked")
				assert.Equal(t, test.want, lm.minRowlessSCN(test.exclude))

				// The lowest of the row-less set and the transaction with events holds the checkpoint.
				wantLow := test.want
				if test.exclude != "1.1.5" {
					wantLow = min(wantLow, 50)
				}
				assert.Equal(t, wantLow, lm.lowWatermarkSCN(test.exclude))
			})
		}

		t.Run(cacheName+"/the last row-less transaction still counts until it ends", func(t *testing.T) {
			lm, _, _ := newMinerWithCache(t, newCache(0), false)
			eventlessFixture(t, lm)
			for _, id := range []sqlredo.TransactionID{"1.1.1", "1.1.2", "1.1.3"} {
				require.NoError(t, lm.txnCache.RollbackTransaction(t.Context(), id))
			}
			assert.Equal(t, uint64(400), lm.minRowlessSCN(""), "the last row-less transaction still counts")
			require.NoError(t, lm.txnCache.RollbackTransaction(t.Context(), "1.1.4"))
			assert.Equal(t, uint64(math.MaxUint64), lm.minRowlessSCN(""), "none left")
		})

		t.Run(cacheName+"/no allocations per call", func(t *testing.T) {
			lm, _, _ := newMinerWithCache(t, newCache(0), false)
			eventlessFixture(t, lm)
			lm.lobReplay = replayOf("1.1.1", "1.1.2")
			lm.lobReplay.fromSCN = 100
			lm.lowWatermarkSCN("1.1.2") // bind the visitor once
			var got uint64
			allocs := testing.AllocsPerRun(100, func() { got = lm.lowWatermarkSCN("1.1.2") })
			assert.Equal(t, uint64(50), got)
			assert.Zero(t, allocs)
		})
	}
}

func TestReplayStartHint(t *testing.T) {
	const position = uint64(1000)
	newMiner := func(t *testing.T) *LogMiner {
		lm, _, _ := newMinerWithCache(t, newTestCaches()["in memory"](0), false)
		lm.currentSCN = position
		return lm
	}

	t.Run("the oldest transaction is named with its SCN and age", func(t *testing.T) {
		lm := newMiner(t)
		openPlanTxns(t, lm,
			planTxn{id: "1.1.2", start: 200, startAt: time.Minute, events: 1},
			planTxn{id: "1.1.1", start: 100, startAt: 0, events: 1},
		)
		advanceClock(t, lm, 3*time.Minute)
		replay, err := lm.planLOBReplay(t.Context())
		require.NoError(t, err)

		hint := lm.replayStartHint(replay, replay.fromSCN-1)
		assert.Contains(t, hint, "the oldest open transaction 1.1.1 started at SCN 100 and has been open for 3m0s of redo time")
		assert.Contains(t, hint, "This window started at SCN 99, before the position 1000")
		assert.Contains(t, hint, "logminer.max_transaction_age")
		assert.NotContains(t, hint, "1.1.2")
	})

	t.Run("without reader state it falls back to the SCN", func(t *testing.T) {
		lm := newMiner(t)
		replay := replayOf("1.1.1")
		replay.fromSCN = 100
		hint := lm.replayStartHint(replay, 99)
		assert.Contains(t, hint, "an open transaction started at SCN 100")
		assert.NotContains(t, hint, "the oldest open transaction")
		assert.Contains(t, hint, "logminer.max_transaction_age")
	})

	t.Run("reader state without a known age names the transaction only", func(t *testing.T) {
		lm := newMiner(t)
		lm.openTxns = map[sqlredo.TransactionID]*openTxn{"1.1.1": {startSCN: 100}}
		replay := replayOf("1.1.1")
		replay.fromSCN = 100
		hint := lm.replayStartHint(replay, 99)
		assert.Contains(t, hint, "the oldest open transaction 1.1.1 started at SCN 100")
		assert.NotContains(t, hint, "redo time")
	})

	t.Run("adds nothing without a replay or when not pulled back", func(t *testing.T) {
		lm := newMiner(t)
		replay := replayOf("1.1.1")
		replay.fromSCN = 100
		assert.Empty(t, lm.replayStartHint(nil, 99), "not a replay window")
		assert.Empty(t, lm.replayStartHint(replay, position), "session starts at the position")
		assert.Empty(t, lm.replayStartHint(replay, position+10), "session starts past the position")
	})
}

func TestMissingLogErrorCarriesReplayHint(t *testing.T) {
	missingLog := func(query string) error {
		if !strings.Contains(query, "START_LOGMNR") {
			return nil
		}
		return fmt.Errorf("starting: %w", &goora.OracleError{ErrCode: errCodeMissingLogFile, ErrMsg: "ORA-01291: missing logfile"})
	}
	const window = 2 * time.Minute

	for _, o := range rigVariants(false) {
		for _, replayWindow := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/replay window=%t", o.name(), replayWindow), func(t *testing.T) {
				r := o.newRig(t)
				if replayWindow {
					r.script(
						rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "t").at(0),
						rowStart(1050, xidU).at(window), rowCommit(1060, xidU).at(window),
					)
				} else {
					r.script(rowStart(1010, xidT), rowInsert(1020, xidT, "t"), rowCommit(1030, xidT))
				}
				r.mustCycle(1100)

				r.fc.execErr = missingLog
				err := r.cycle(2000)
				require.Error(t, err)
				var oraErr *goora.OracleError
				require.ErrorAs(t, err, &oraErr, "the Oracle error is still returned")
				assert.Equal(t, errCodeMissingLogFile, oraErr.ErrCode)
				assert.Equal(t, uint64(1100), r.lm.currentSCN, "the position does not move")
				msg := err.Error()
				assert.Contains(t, msg, "archived redo logs have been purged")
				if !replayWindow {
					assert.NotContains(t, msg, "This window started at SCN")
					assert.NotContains(t, msg, "logminer.max_transaction_age")
					return
				}
				assert.Contains(t, msg, "This window started at SCN 1009, before the position 1100")
				assert.Contains(t, msg, fmt.Sprintf("the oldest open transaction %s started at SCN 1010 and has been open for 2m0s of redo time", xidT))
				assert.Contains(t, msg, "logminer.max_transaction_age")
			})
		}
	}
}
