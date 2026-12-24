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
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
	"github.com/redpanda-data/connect/v4/internal/servicetest"
)

func TestLOBReplayQueryFilter(t *testing.T) {
	tests := []struct {
		name   string
		txns   []sqlredo.TransactionID
		want   string
		wantOK bool
	}{
		{
			name:   "one txn",
			txns:   []sqlredo.TransactionID{"1.2.3"},
			want:   " AND (SCN > :3 OR XID IN (HEXTORAW(:4)))",
			wantOK: true,
		},
		{
			name:   "two txns sorted",
			txns:   []sqlredo.TransactionID{"9.8.7", "10.2.30", "1.2.3"},
			want:   " AND (SCN > :3 OR XID IN (HEXTORAW(:4), HEXTORAW(:5), HEXTORAW(:6), HEXTORAW(:7)))",
			wantOK: true,
		},
		{
			name:   "max values",
			txns:   []sqlredo.TransactionID{"65535.65535.4294967295"},
			want:   " AND (SCN > :3 OR XID IN (HEXTORAW(:4)))",
			wantOK: true,
		},
		{name: "usn beyond uint16", txns: []sqlredo.TransactionID{"4294967295.0.1"}},
		{name: "non-numeric part", txns: []sqlredo.TransactionID{"1.x.3"}},
		{name: "injection attempt", txns: []sqlredo.TransactionID{"1.2.3 OR 1=1"}},
		{name: "negative", txns: []sqlredo.TransactionID{"1.-2.3"}},
		{name: "too few parts", txns: []sqlredo.TransactionID{"1.2"}},
		{name: "too many parts", txns: []sqlredo.TransactionID{"1.2.3.4"}},
		{name: "empty id", txns: []sqlredo.TransactionID{""}},
		{name: "seq out of uint32 range", txns: []sqlredo.TransactionID{"1.2.4294967296"}},
		{name: "one bad among good", txns: []sqlredo.TransactionID{"1.2.3", "bad", "4.5.6"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := &lobReplay{txns: map[sqlredo.TransactionID]struct{}{}}
			for _, id := range test.txns {
				r.txns[id] = struct{}{}
			}
			// Repeat so a map-order dependent result would surface.
			for range 20 {
				pred, _, ok := r.queryFilter()
				assert.Equal(t, test.wantOK, ok)
				assert.Equal(t, test.want, pred)
			}
		})
	}
}

func TestQueryLogMinerContentsLOBReplayFilter(t *testing.T) {
	tests := []struct {
		name     string
		replay   *lobReplay
		wantArgs []any
		wantPred string // empty means the plain query
	}{
		{name: "no replay", wantArgs: []any{int64(10), int64(20)}},
		{
			name: "replay filtered",
			replay: &lobReplay{
				txns:         map[sqlredo.TransactionID]struct{}{"2.1.1": {}, "1.2.3": {}},
				processedSCN: 15,
			},
			wantArgs: []any{int64(10), int64(20), int64(15), "0100020003000000", "0200010001000000"},
			wantPred: " AND (SCN > :3 OR XID IN (HEXTORAW(:4), HEXTORAW(:5)))",
		},
		{
			name: "replay with unparseable id falls back",
			replay: &lobReplay{
				txns:         map[sqlredo.TransactionID]struct{}{"1.2.3": {}, "oops": {}},
				processedSCN: 15,
			},
			wantArgs: []any{int64(10), int64(20)},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			conn, fc := newFakeSQLConn(t, nil)
			lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
			lm.lobReplay = test.replay

			// Two windows, to check the per-window statement is not cached.
			for range 2 {
				_, err := lm.queryLogMinerContents(t.Context(), conn, 10, 20, 1, func(context.Context, *sqlredo.RedoEvent) error { return nil })
				require.NoError(t, err)
			}

			fc.mu.Lock()
			calls := slices.Clone(fc.contentCalls)
			fc.mu.Unlock()
			require.Len(t, calls, 2)

			for _, call := range calls {
				assert.Equal(t, test.wantArgs, call.args)
				if test.wantPred == "" {
					assert.Equal(t, lm.logMinerQuery, call.query)
					assert.NotContains(t, call.query, ":3")
				} else {
					assert.Equal(t, strings.Replace(lm.logMinerQuery, logMinerRangeClause, logMinerRangeClause+test.wantPred, 1), call.query)
					assert.Contains(t, call.query, "SCN > :1 AND SCN <= :2 AND (SCN > :3 OR")
				}
			}

			if test.wantPred == "" {
				assert.Equal(t, 1, fc.prepareCount("V$LOGMNR_CONTENTS"), "plain query is prepared once and cached")
				require.NotNil(t, lm.contentStmt)
				assert.Zero(t, fc.closeCount("V$LOGMNR_CONTENTS"), "cached statement stays open")
			} else {
				assert.Equal(t, 2, fc.prepareCount("V$LOGMNR_CONTENTS"), "one filtered statement per window")
				assert.Equal(t, 2, fc.closeCount("V$LOGMNR_CONTENTS"), "per-window statements are closed")
				assert.Nil(t, lm.contentStmt, "the cached plain statement is untouched")
			}
		})
	}
}

func TestLOBReplaySkip(t *testing.T) {
	r := &lobReplay{
		txns:         map[sqlredo.TransactionID]struct{}{"replayed": {}},
		processedSCN: 100,
	}
	tests := []struct {
		name string
		txn  sqlredo.TransactionID
		scn  uint64
		want bool
	}{
		{name: "other txn below processed", txn: "other", scn: 50, want: true},
		{name: "other txn at processed", txn: "other", scn: 100, want: true},
		{name: "other txn above processed", txn: "other", scn: 101, want: false},
		{name: "replayed txn below processed", txn: "replayed", scn: 50, want: false},
		{name: "replayed txn at processed", txn: "replayed", scn: 100, want: false},
		{name: "replayed txn above processed", txn: "replayed", scn: 101, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.want, r.skip(&sqlredo.RedoEvent{SCN: test.scn, TransactionID: test.txn}))
		})
	}
}

func TestPlanLOBReplay(t *testing.T) {
	ctx := t.Context()
	locator := `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`

	t.Run("nothing open", func(t *testing.T) {
		lm, _, _ := newLOBReplayMiner(t)
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		assert.Nil(t, replay)
	})

	t.Run("open transaction with events and no LOB state is replayed", func(t *testing.T) {
		lm, _, cache := newLOBReplayMiner(t)
		lm.currentSCN = 100
		require.NoError(t, cache.StartTransaction(ctx, "plain", 10))
		require.NoError(t, cache.AddEvent(ctx, "plain", 10, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"plain": {}}, replay.txns)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"plain": {}}, replay.nonLOB)
		assert.Empty(t, replay.rowless)
		assert.Equal(t, 1, replay.withEventsCount())
		assert.Zero(t, replay.lobTxnCount())
		assert.Equal(t, uint64(10), replay.fromSCN)
		assert.Equal(t, uint64(100), replay.processedSCN)
		requireReset(t, cache, "plain", 10)
	})

	t.Run("selects and resets LOB transactions and transactions with events", func(t *testing.T) {
		lm, _, cache := newLOBReplayMiner(t)
		lm.currentSCN = 100
		for id, scn := range map[sqlredo.TransactionID]uint64{"withState": 30, "pendingOnly": 20, "plain": 5} {
			require.NoError(t, cache.StartTransaction(ctx, id, scn))
		}
		require.NoError(t, cache.AddEvent(ctx, "plain", 5, &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}))
		require.NoError(t, lm.processRedoEvent(ctx, lobEv(31, "withState", sqlredo.OpSelectLobLocator, locator)))
		require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(32, "withState", "abc", 1)))
		require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(21, "pendingOnly", "xyz", 1)))
		require.Contains(t, lm.lobStates, sqlredo.TransactionID("withState"))
		require.Contains(t, lm.pendingLOBWrites, sqlredo.TransactionID("pendingOnly"))

		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"withState": {}, "pendingOnly": {}, "plain": {}}, replay.txns)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"plain": {}}, replay.nonLOB, "only plain is not a LOB transaction")
		assert.Equal(t, 2, replay.lobTxnCount())
		assert.Equal(t, uint64(5), replay.fromSCN, "the oldest START of the set")
		assert.Equal(t, uint64(20), replay.lobFromSCN, "the long-running LOB warning tracks the oldest LOB START")
		assert.Equal(t, uint64(100), replay.processedSCN)

		requireReset(t, cache, "withState", 30)
		requireReset(t, cache, "pendingOnly", 20)
		requireReset(t, cache, "plain", 5)
		assert.Empty(t, lm.lobStates)
		assert.Empty(t, lm.pendingLOBWrites)
	})

	t.Run("candidate missing from cache is not selected", func(t *testing.T) {
		lm, _, _ := newLOBReplayMiner(t)
		lm.currentSCN = 100
		lm.pendingLOBWrites["ghost"] = []*sqlredo.RedoEvent{lobWriteEv(21, "ghost", "xyz", 1)}
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		assert.Nil(t, replay)
	})

	t.Run("carried-over replay is kept", func(t *testing.T) {
		lm, _, cache := newLOBReplayMiner(t)
		lm.currentSCN = 150
		lm.lobReplay = &lobReplay{
			txns:         map[sqlredo.TransactionID]struct{}{"carried": {}},
			fromSCN:      10,
			processedSCN: 100,
		}
		// A fresh LOB transaction with a higher start SCN joins the replay.
		require.NoError(t, cache.StartTransaction(ctx, "fresh", 120))
		require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(121, "fresh", "xyz", 1)))

		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"carried": {}, "fresh": {}}, replay.txns)
		assert.Equal(t, uint64(10), replay.fromSCN, "carried-over fromSCN must be kept")
		assert.Equal(t, uint64(150), replay.processedSCN, "max of previous and current SCN")

		lm.lobReplay = replay
		lm.currentSCN = 120
		again, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, again, "carried txns stay without LOB state")
		assert.Equal(t, uint64(150), again.processedSCN)
	})

	t.Run("partial reset failure carries all transactions over", func(t *testing.T) {
		lm, _, inner := newLOBReplayMiner(t)
		cache := &failingResetCache{TransactionCache: inner, failID: "t2", fail: true}
		lm.txnCache = cache
		lm.currentSCN = 100
		for id, scn := range map[sqlredo.TransactionID]uint64{"t1": 30, "t2": 20, "t3": 40} {
			require.NoError(t, cache.StartTransaction(ctx, id, scn))
			require.NoError(t, lm.processRedoEvent(ctx, lobEv(scn+1, id, sqlredo.OpSelectLobLocator, locator)))
			require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(scn+2, id, "abc", 1)))
		}
		want := map[sqlredo.TransactionID]struct{}{"t1": {}, "t2": {}, "t3": {}}

		replay, err := lm.planLOBReplay(ctx)
		require.ErrorContains(t, err, "resetting transaction t2")
		assert.Nil(t, replay)
		require.NotNil(t, lm.lobReplay)
		assert.Equal(t, want, lm.lobReplay.txns)
		assert.Equal(t, uint64(20), lm.lobReplay.fromSCN)

		cache.fail = false
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, want, replay.txns, "txns already reset must be carried over")
		assert.Equal(t, uint64(20), replay.fromSCN)
		assert.Empty(t, lm.lobStates)
		assert.Empty(t, lm.pendingLOBWrites)
	})
}

// TestCheckpointMinedPositionInterruptedLOBReplay regression-tests a checkpoint
// past an open LOB transaction. planLOBReplay takes the replayed transactions out
// of lobStates and pendingLOBWrites, and resets them in txnCache. When ORA-01368 stops the cycle
// before their rows are mined again, miningCycle returns (false, nil) and keeps
// lm.lobReplay set. The checkpoint after that cycle must stay below the start of
// the replay, or a restart skips the early rows of the open transaction.
func TestCheckpointMinedPositionInterruptedLOBReplay(t *testing.T) {
	ctx := t.Context()
	locator := `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`

	lm, pub, cache := newLOBReplayMiner(t)
	lm.currentSCN = 100
	require.NoError(t, cache.StartTransaction(ctx, "open", 30))
	require.NoError(t, lm.processRedoEvent(ctx, lobEv(31, "open", sqlredo.OpSelectLobLocator, locator)))
	require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(32, "open", "abc", 1)))

	replay, err := lm.planLOBReplay(ctx)
	require.NoError(t, err)
	require.NotNil(t, replay)
	require.Equal(t, uint64(30), replay.fromSCN)
	lm.lobReplay = replay

	require.NoError(t, lm.checkpointMinedPosition(ctx, time.Now()))
	assert.Equal(t, []replication.SCN{29}, pub.windows, "checkpoint must stay below the start of the interrupted LOB replay")
}

// TestCommitCheckpointDuringLOBReplay verifies that the commit path keeps the
// checkpoint below the open transactions of a LOB replay, also before their
// rows are mined again. When the oldest replayed transaction ends, the
// checkpoint moves up to the next one.
func TestCommitCheckpointDuringLOBReplay(t *testing.T) {
	ctx := t.Context()
	locator := `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`
	insert := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return lobEv(scn, txn, sqlredo.OpInsert, `insert into "TESTDB"."T" ("ID") values ('7')`)
	}
	commit := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: sqlredo.OpCommit}
	}
	// replayLOBTxns opens a LOB transaction at each start SCN and plans a replay
	// of them at the window boundary SCN 100.
	replayLOBTxns := func(t *testing.T, lm *LogMiner, starts map[sqlredo.TransactionID]uint64) {
		t.Helper()
		for id, scn := range starts {
			require.NoError(t, lm.txnCache.StartTransaction(ctx, id, scn))
			require.NoError(t, lm.processRedoEvent(ctx, lobEv(scn+1, id, sqlredo.OpSelectLobLocator, locator)))
		}
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		lm.lobReplay = replay
	}

	t.Run("other transaction commits before the replayed one is mined again", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		replayLOBTxns(t, lm, map[sqlredo.TransactionID]uint64{"replayed": 30})

		require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{SCN: 110, TransactionID: "txB", Operation: sqlredo.OpStart}))
		require.NoError(t, lm.processRedoEvent(ctx, insert(111, "txB")))
		require.NoError(t, lm.processRedoEvent(ctx, commit(120, "txB")))

		require.Len(t, pub.messages, 1)
		assert.Equal(t, replication.SCN(29), pub.messages[0].CheckpointSCN, "checkpoint must stay below the start of the replayed transaction")
	})

	t.Run("replayed transaction does not hold back its own commit checkpoint", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		replayLOBTxns(t, lm, map[sqlredo.TransactionID]uint64{"txB": 30})

		require.NoError(t, lm.processRedoEvent(ctx, insert(32, "txB")))
		require.NoError(t, lm.processRedoEvent(ctx, commit(120, "txB")))

		require.Len(t, pub.messages, 1)
		assert.Equal(t, replication.SCN(120), pub.messages[0].CheckpointSCN)
	})

	t.Run("checkpoint moves up when the oldest replayed transaction ends", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		replayLOBTxns(t, lm, map[sqlredo.TransactionID]uint64{"txA": 30, "txB": 50})

		require.NoError(t, lm.processRedoEvent(ctx, commit(110, "txA")))
		require.NoError(t, lm.processRedoEvent(ctx, &sqlredo.RedoEvent{SCN: 111, TransactionID: "txC", Operation: sqlredo.OpStart}))
		require.NoError(t, lm.processRedoEvent(ctx, insert(112, "txC")))
		require.NoError(t, lm.processRedoEvent(ctx, commit(120, "txC")))

		require.NotEmpty(t, pub.messages)
		assert.Equal(t, replication.SCN(49), pub.messages[len(pub.messages)-1].CheckpointSCN, "checkpoint must stay below txB only")
	})
}

// TestPlanLOBReplayKeepsTransactionsInCache verifies that planLOBReplay clears
// the events of a replayed transaction but keeps it in txnCache with its start
// SCN. So the low watermark counts the transaction until it commits or rolls
// back, also when no row of it is mined again.
func TestPlanLOBReplayKeepsTransactionsInCache(t *testing.T) {
	ctx := t.Context()
	locator := `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`
	for name, newCache := range newTestCaches() {
		t.Run(name, func(t *testing.T) {
			lm, _, _ := newLOBReplayMiner(t)
			lm.txnCache = newCache(0)
			lm.currentSCN = 100
			require.NoError(t, lm.txnCache.StartTransaction(ctx, "open", 30))
			require.NoError(t, lm.processRedoEvent(ctx, lobEv(31, "open", sqlredo.OpSelectLobLocator, locator)))
			require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(32, "open", "abc", 1)))

			replay, err := lm.planLOBReplay(ctx)
			require.NoError(t, err)
			require.NotNil(t, replay)

			requireReset(t, lm.txnCache, "open", 30)
			assert.Equal(t, uint64(30), lm.txnCache.LowWatermarkSCN(""))
		})
	}
}

func TestLOBReplayWarner(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	scn := func(n uint64) *lobReplay { return &lobReplay{fromSCN: n} }

	steps := []struct {
		name     string
		replay   *lobReplay
		offset   time.Duration
		wantWarn bool
		wantAge  time.Duration
	}{
		{"first sight starts the clock", scn(100), 0, false, 0},
		{"just before threshold", scn(100), lobReplayWarnAfter - time.Second, false, lobReplayWarnAfter - time.Second},
		{"exactly at threshold warns", scn(100), lobReplayWarnAfter, true, lobReplayWarnAfter},
		{"same fromSCN does not warn again", scn(100), lobReplayWarnAfter + time.Minute, false, lobReplayWarnAfter + time.Minute},
		{"different fromSCN resets the clock", scn(200), 10 * time.Minute, false, 0},
		{"new fromSCN not warned before its own threshold", scn(200), 10*time.Minute + lobReplayWarnAfter - time.Second, false, lobReplayWarnAfter - time.Second},
		{"new fromSCN warns after its own threshold", scn(200), 10*time.Minute + lobReplayWarnAfter, true, lobReplayWarnAfter},
		{"nil replay clears tracking", nil, 16 * time.Minute, false, 0},
		{"same fromSCN after nil restarts the clock", scn(200), 17 * time.Minute, false, 0},
		{"same fromSCN after nil can warn again", scn(200), 17*time.Minute + lobReplayWarnAfter, true, lobReplayWarnAfter},
	}

	var w lobReplayWarner
	for _, step := range steps {
		warn, age := w.observe(step.replay, base.Add(step.offset))
		assert.Equal(t, step.wantWarn, warn, step.name)
		assert.Equal(t, step.wantAge, age, step.name)
	}
}

// TestLOBReplayAcrossWindowBoundary emulates miningCycle: a LOB write in
// progress at the window boundary is re-mined from its transaction start while
// already-processed rows of other transactions are skipped.
func TestLOBReplayAcrossWindowBoundary(t *testing.T) {
	ctx := t.Context()
	insert := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return lobEv(scn, txn, sqlredo.OpInsert, `insert into "TESTDB"."T" ("ID") values ('7')`)
	}
	update := func(scn uint64) *sqlredo.RedoEvent {
		return lobEv(scn, "txA", sqlredo.OpUpdate, `update "TESTDB"."T" set "ID" = '42' where "ID" = '42'`)
	}
	locator := func(scn uint64) *sqlredo.RedoEvent {
		return lobEv(scn, "txA", sqlredo.OpSelectLobLocator,
			`declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`)
	}
	start := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: sqlredo.OpStart}
	}
	commit := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: sqlredo.OpCommit}
	}

	window1 := func() []*sqlredo.RedoEvent {
		return []*sqlredo.RedoEvent{
			start(10, "txA"), update(20), locator(20), lobWriteEv(30, "txA", "hello", 1),
			start(40, "txB"), insert(50, "txB"), commit(60, "txB"),
		}
	}
	// Window 2 starts at SCN 9, so it re-mines everything from txA's start.
	window2 := func() []*sqlredo.RedoEvent {
		return append(window1(),
			lobWriteEv(110, "txA", "world", 6), commit(120, "txA"))
	}
	feed := func(lm *LogMiner, replay *lobReplay, evs []*sqlredo.RedoEvent) {
		for _, ev := range evs {
			if replay == nil || !replay.skip(ev) {
				require.NoError(t, lm.processRedoEvent(ctx, ev))
			}
		}
	}
	t.Run("replay assembles the full LOB once", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		feed(lm, nil, window1())
		require.Len(t, pub.messages, 1, "txB is published in window 1")

		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, uint64(10), replay.fromSCN)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"txA": {}}, replay.txns)

		feed(lm, replay, window2())

		var txA, txB int
		for _, m := range pub.messages {
			d, _ := m.Data.(map[string]any)
			if _, ok := d["DOC"]; ok {
				txA++
				assert.Equal(t, "helloworld", d["DOC"])
			} else {
				txB++
			}
		}
		assert.Equal(t, 1, txA, "txA published exactly once")
		assert.Equal(t, 1, txB, "txB published exactly once")
		assert.Len(t, pub.messages, 2)
	})

	t.Run("re-feeding without a reset duplicates output", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		feed(lm, nil, window1())
		// No planLOBReplay and no skip: the sanity baseline the reset protects against.
		feed(lm, nil, window2())

		assert.Greater(t, len(pub.messages), 2, "re-fed rows are published again without the reset and skip")
	})
}

// TestLOBReplayCarriedOverEndedTxns covers a replay that is carried over after
// a failed window (such as ORA-01368): transactions that committed or rolled
// back during the failed window must leave the carried set.
func TestLOBReplayCarriedOverEndedTxns(t *testing.T) {
	ctx := t.Context()
	start := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: sqlredo.OpStart}
	}
	end := func(scn uint64, txn sqlredo.TransactionID, op sqlredo.Operation) *sqlredo.RedoEvent {
		return &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: op}
	}
	update := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return lobEv(scn, txn, sqlredo.OpUpdate, `update "TESTDB"."T" set "ID" = '42' where "ID" = '42'`)
	}
	locator := func(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
		return lobEv(scn, txn, sqlredo.OpSelectLobLocator,
			`declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`)
	}
	// txA and txC both hold open LOB writes at the window boundary.
	window1 := func() []*sqlredo.RedoEvent {
		return []*sqlredo.RedoEvent{
			start(10, "txA"), update(20, "txA"), locator(20, "txA"), lobWriteEv(30, "txA", "hello", 1),
			start(15, "txC"), update(25, "txC"), locator(25, "txC"), lobWriteEv(35, "txC", "foo", 1),
		}
	}
	feed := func(lm *LogMiner, replay *lobReplay, evs []*sqlredo.RedoEvent) {
		for _, ev := range evs {
			if replay == nil || !replay.skip(ev) {
				require.NoError(t, lm.processRedoEvent(ctx, ev))
			}
		}
	}
	countDOC := func(pub *publisherStub, doc string) int {
		var n int
		for _, m := range pub.messages {
			if d, _ := m.Data.(map[string]any); d["DOC"] == doc {
				n++
			}
		}
		return n
	}

	t.Run("committed txn is not replayed again", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		feed(lm, nil, window1())
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Len(t, replay.txns, 2)
		lm.lobReplay = replay

		window2 := append(window1(), lobWriteEv(110, "txA", "world", 6), end(120, "txA", sqlredo.OpCommit))
		feed(lm, replay, window2)
		require.Equal(t, 1, countDOC(pub, "helloworld"))
		assert.NotContains(t, lm.lobReplay.txns, sqlredo.TransactionID("txA"))
		assert.Contains(t, lm.lobReplay.txns, sqlredo.TransactionID("txC"))

		// ORA-01368 after the commit: the replay is kept, currentSCN advanced.
		lm.currentSCN = 119
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"txC": {}}, replay.txns)
		lm.lobReplay = replay

		// Re-mining the same window must not publish txA again.
		feed(lm, replay, window2)
		assert.Equal(t, 1, countDOC(pub, "helloworld"), "txA published exactly once")
	})

	t.Run("committed txn alone leaves no replay", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		feed(lm, nil, window1()[:4])
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		lm.lobReplay = replay
		feed(lm, replay, append(window1()[:4], lobWriteEv(110, "txA", "world", 6), end(120, "txA", sqlredo.OpCommit)))
		require.Equal(t, 1, countDOC(pub, "helloworld"))

		lm.currentSCN = 119
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		assert.Nil(t, replay)
	})

	t.Run("rolled back txn leaves the carried set", func(t *testing.T) {
		lm, pub, _ := newLOBReplayMiner(t)
		feed(lm, nil, window1())
		lm.currentSCN = 100
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		lm.lobReplay = replay

		feed(lm, replay, append(window1(), end(120, "txC", sqlredo.OpRollback)))
		assert.NotContains(t, lm.lobReplay.txns, sqlredo.TransactionID("txC"))
		assert.Contains(t, lm.lobReplay.txns, sqlredo.TransactionID("txA"))

		lm.currentSCN = 119
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"txA": {}}, replay.txns)
		assert.Empty(t, pub.messages)
	})
}

func TestLOBReplayEndNil(t *testing.T) {
	var r *lobReplay
	assert.NotPanics(t, func() { r.end("txA") })
}

func newLOBReplayMiner(t *testing.T) (*LogMiner, *publisherStub, TransactionCache) {
	t.Helper()
	cache := NewInMemoryCache(0, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	pub := &publisherStub{}
	lm := newLogMiner(pub, cache)
	lm.cfg.LOBEnabled = true
	lm.lobColTypes = map[string]string{"TESTDB.T.DOC": "CLOB"}
	return lm, pub, cache
}

func lobEv(scn uint64, txn sqlredo.TransactionID, op sqlredo.Operation, redo string) *sqlredo.RedoEvent {
	ev := &sqlredo.RedoEvent{SCN: scn, TransactionID: txn, Operation: op}
	if redo != "" {
		ev.SchemaName = sql.NullString{String: "TESTDB", Valid: true}
		ev.TableName = sql.NullString{String: "T", Valid: true}
		ev.SQLRedo = sql.NullString{String: redo, Valid: true}
	}
	return ev
}

func lobWriteEv(scn uint64, txn sqlredo.TransactionID, data string, offset int) *sqlredo.RedoEvent {
	return lobEv(scn, txn, sqlredo.OpLobWrite,
		fmt.Sprintf(" buf_c := '%s';\n  dbms_lob.write(loc_c, %d, %d, buf_c);", data, len(data), offset))
}

// failingResetCache fails ResetTransaction for failID while fail is set.
type failingResetCache struct {
	TransactionCache
	failID sqlredo.TransactionID
	fail   bool
}

func (c *failingResetCache) ResetTransaction(ctx context.Context, id sqlredo.TransactionID) error {
	if c.fail && id == c.failID {
		return fmt.Errorf("injected reset failure for %s", id)
	}
	return c.TransactionCache.ResetTransaction(ctx, id)
}

// recoveredRowLine is the debug line a replay writes for a row the first pass
// missed. Measurements count it, so the wording is stable.
const recoveredRowLine = "Re-read recovered a row the first pass missed"

// metricsRig returns the rig options with a metrics recorder wired in.
func metricsRig(t *testing.T, o rigOpts) (rigOpts, *servicetest.MetricsRecorder) {
	t.Helper()
	res, rec := servicetest.NewMetricsResources(t, service.NewEnvironment(), nil)
	o.metrics = res.Metrics()
	return o, rec
}

// recoveredCount reads the recovered rows counter of table S.T for one kind
// of transaction.
func recoveredCount(rec *servicetest.MetricsRecorder, kind string) int64 {
	return rec.Counter(recoveredRowsMetricName, kind, "S.T")
}

func recoveredLines(r *cycleRig) []string {
	return r.logs.lines(slog.LevelDebug, recoveredRowLine)
}

// TestRecoveredRowLog checks that a replay logs a row as recovered only when
// it adds the row at or below its starting position.
func TestRecoveredRowLog(t *testing.T) {
	scenarios := []struct {
		name string
		rows []scriptRow
		tips []uint64
		want []any
		// logged is the expected log lines.
		logged []string
		// eventless and withRows are the expected counter values.
		eventless, withRows int64
	}{
		{
			name: "eventless transaction whose first row is withheld",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction whose first row has no RS_ID",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction whose row is withheld for two windows",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(3), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1200 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction whose first row has no RS_ID and is withheld for two windows",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A").withheldUntil(3), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1200 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 1,
		},
		{
			name: "eventless transaction with two rows withheld",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(2), rsRow(1030, xidT, "B").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 2,
		},
		{
			name: "eventless transaction with two rows without RS_ID withheld",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A").withheldUntil(2), rowInsert(1030, xidT, "B").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1100 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 2,
		},
		{
			name: "eventless transaction with two rows without RS_ID withheld for two windows",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A").withheldUntil(3), rowInsert(1030, xidT, "B").withheldUntil(3), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1020, at or below read position 1200 (transaction had 0 buffered row(s) before this re-read)",
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1200 (transaction had 0 buffered row(s) before this re-read)",
			},
			eventless: 2,
		},
		{
			name: "second row withheld",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(3), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
			logged: []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1200 (transaction had 1 buffered row(s) before this re-read)",
			},
			withRows: 1,
		},
		{
			name: "every re-mined row was buffered",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B"), rsRow(1040, xidT, "C"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "new redo for an eventless transaction",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1150, xidT, "A"), rsRow(1250, xidT, "B"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B"},
		},
		{
			name: "new redo for a merging transaction",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1250, xidT, "B"), rsRow(1350, xidT, "C"), rowCommit(1450, xidT)),
			tips: tipsN(5),
			want: []any{"A", "B", "C"},
		},
		{
			name: "reset with buffered rows",
			rows: rowsOf(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(2), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
		},
		{
			name: "transaction reset in every window",
			rows: rowsOf(rowStart(1010, xidT), rowInsert(1020, xidT, "A"), rowInsert(1030, xidT, "B").withheldUntil(3), rowCommit(1350, xidT)),
			tips: tipsN(4),
			want: []any{"A", "B"},
		},
	}
	for _, sc := range scenarios {
		for _, o := range allVariants() {
			t.Run(sc.name+"/"+o.name(), func(t *testing.T) {
				o, rec := metricsRig(t, o)
				r := o.newRig(t)
				r.script(sc.rows...)
				for _, tip := range sc.tips {
					r.mustCycle(tip)
				}
				assert.Equal(t, sc.want, r.ids())
				assert.Equal(t, sc.logged, recoveredLines(r))
				assert.Equal(t, sc.eventless, recoveredCount(rec, recoveredInEventless))
				assert.Equal(t, sc.withRows, recoveredCount(rec, recoveredInWithRows))
				assertClean(t, r)
			})
		}
	}
}

// TestRecoveredRowLogAfterRestart checks that the rows a restarted reader
// rebuilds are not logged: it re-mines from the checkpoint, so they lie above
// its position.
func TestRecoveredRowLogAfterRestart(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			o, rec := metricsRig(t, o)
			r := o.newRig(t)
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(3), rowCommit(1350, xidT))
			r.mustCycle(1100)
			r.mustCycle(1200)
			require.Empty(t, recoveredLines(r))
			checkpoint := r.checkpoint()
			require.Equal(t, uint64(1009), checkpoint)

			// A new reader over the same cache and metrics, resuming from the
			// checkpoint.
			restarted := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, r.pub, r.lm.cfg, r.lm.txnCache, o.metrics, r.logs.logger())
			restarted.lobColTypes = r.lm.lobColTypes
			restarted.currentSCN = checkpoint
			t.Cleanup(func() { _ = restarted.Close() })
			r.lm = restarted

			r.mustCycle(1300)
			r.mustCycle(1400)
			assert.Equal(t, []any{"A"}, r.ids())
			assert.Empty(t, recoveredLines(r))
			assert.Zero(t, recoveredCount(rec, recoveredInEventless)+recoveredCount(rec, recoveredInWithRows))
		})
	}
}

// TestRecoveredRowLogCarriedOver checks that a replay retried after a failed
// window does not log a recovered row twice.
func TestRecoveredRowLogCarriedOver(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			o, rec := metricsRig(t, o)
			r := o.newRig(t)
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A").withheldUntil(2), rowCommit(1350, xidT))
			// The second contents query fails once it served the START and A.
			r.fail(2, 2, errBoom)
			r.mustCycle(1100)
			require.ErrorIs(t, r.cycle(1200), errBoom)
			for _, tip := range []uint64{1200, 1300, 1400} {
				r.mustCycle(tip)
			}
			assert.Equal(t, []any{"A"}, r.ids())
			assert.Len(t, recoveredLines(r), 1, "the row is logged by the window that recovered it only")
			assert.Equal(t, int64(1), recoveredCount(rec, recoveredInEventless))
			assert.Zero(t, recoveredCount(rec, recoveredInWithRows))
		})
	}
}

// TestRecoveredRowLogRetriedRebuild checks that the retry of a window that
// failed while rebuilding a transaction does not count the rows the first
// pass had seen, and that a later replay still counts a row it recovers.
func TestRecoveredRowLogRetriedRebuild(t *testing.T) {
	for _, o := range rigVariants() {
		t.Run(o.name(), func(t *testing.T) {
			o, rec := metricsRig(t, o)
			r := o.newRig(t)
			r.script(rowStart(1010, xidT), rsRow(1020, xidT, "A"), rsRow(1030, xidT, "B").withheldUntil(4), rowCommit(1350, xidT))
			// The second contents query fails once it served the START,
			// after the replay reset the transaction and before it re-mined A.
			r.fail(2, 1, errBoom)
			r.mustCycle(1100)
			require.ErrorIs(t, r.cycle(1200), errBoom)
			r.mustCycle(1200)
			assert.Empty(t, recoveredLines(r), "A was seen by the first pass")
			for _, tip := range []uint64{1300, 1400} {
				r.mustCycle(tip)
			}
			assert.Equal(t, []any{"A", "B"}, r.ids())
			assert.Equal(t, []string{
				"Re-read recovered a row the first pass missed: transaction 1.1.1, insert on S.T at SCN 1030, at or below read position 1200 (transaction had 1 buffered row(s) before this re-read)",
			}, recoveredLines(r))
			assert.Zero(t, recoveredCount(rec, recoveredInEventless))
			assert.Equal(t, int64(1), recoveredCount(rec, recoveredInWithRows))
		})
	}
}

// TestRecoveredRowLogRollbackFailure checks that a row is counted once when
// resetting its transaction for the replay fails and the window is retried.
func TestRecoveredRowLogRollbackFailure(t *testing.T) {
	tests := []struct {
		name string
		row  scriptRow
		// run fails the reset of the transaction at some point of the replay.
		run func(t *testing.T, r *cycleRig, cache *failingResetCache)
	}{
		{
			name: "reset fails before the row is recovered",
			row:  rsRow(1020, xidT, "A"),
			run: func(t *testing.T, r *cycleRig, cache *failingResetCache) {
				cache.fail = true
				require.ErrorContains(t, r.cycle(1200), "injected reset failure")
				cache.fail = false
			},
		},
		{
			name: "reset fails on the retry of a window that recovered the row",
			// A row with no RS_ID gets its transaction reset in every replay.
			row: rowInsert(1020, xidT, "A"),
			run: func(t *testing.T, r *cycleRig, cache *failingResetCache) {
				// The contents query fails once it served the START and A.
				r.fail(2, 2, errBoom)
				require.ErrorIs(t, r.cycle(1200), errBoom)
				cache.fail = true
				require.ErrorContains(t, r.cycle(1200), "injected reset failure")
				cache.fail = false
			},
		},
	}
	for _, tc := range tests {
		for _, o := range rigVariants() {
			t.Run(tc.name+"/"+o.name(), func(t *testing.T) {
				cache := &failingResetCache{failID: xidT}
				o.wrap = func(inner TransactionCache) TransactionCache {
					cache.TransactionCache = inner
					return cache
				}
				o, rec := metricsRig(t, o)
				r := o.newRig(t)
				r.script(rowStart(1010, xidT), tc.row.withheldUntil(2), rowCommit(1350, xidT))
				r.mustCycle(1100)
				tc.run(t, r, cache)
				for _, tip := range []uint64{1200, 1300, 1400} {
					r.mustCycle(tip)
				}
				assert.Equal(t, []any{"A"}, r.ids())
				assert.Len(t, recoveredLines(r), 1)
				assert.Equal(t, int64(1), recoveredCount(rec, recoveredInEventless))
				assert.Zero(t, recoveredCount(rec, recoveredInWithRows))
			})
		}
	}
}
