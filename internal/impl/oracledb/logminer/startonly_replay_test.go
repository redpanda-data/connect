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
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

var testDML = &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}

func newTestCaches() map[string]func(maxEvents int) TransactionCache {
	return map[string]func(maxEvents int) TransactionCache{
		"in memory": func(maxEvents int) TransactionCache {
			return NewInMemoryCache(maxEvents, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
		"connect cache resource": func(maxEvents int) TransactionCache {
			res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
			cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: maxEvents}
			return NewConnectCacheResource(res, cfg, res.Metrics(), service.NewLoggerFromSlog(slog.Default()))
		},
	}
}

func TestEventlessTransactions(t *testing.T) {
	ctx := t.Context()

	tests := []struct {
		name      string
		maxEvents int
		aboveSCN  uint64
		setup     func(t *testing.T, c TransactionCache)
		want      map[sqlredo.TransactionID]uint64
	}{
		{
			name:     "nothing open",
			aboveSCN: 0,
			want:     map[sqlredo.TransactionID]uint64{},
		},
		{
			name:     "started transactions without events",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.StartTransaction(ctx, "b", 200))
			},
			want: map[sqlredo.TransactionID]uint64{"a": 100, "b": 200},
		},
		{
			name:     "transaction with an event is excluded",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
				require.NoError(t, c.StartTransaction(ctx, "b", 200))
			},
			want: map[sqlredo.TransactionID]uint64{"b": 200},
		},
		{
			name:     "aboveSCN is exclusive",
			aboveSCN: 100,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "below", 99))
				require.NoError(t, c.StartTransaction(ctx, "at", 100))
				require.NoError(t, c.StartTransaction(ctx, "above", 101))
			},
			want: map[sqlredo.TransactionID]uint64{"above": 101},
		},
		{
			name:     "committed transaction is excluded",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.CommitTransaction(ctx, "a"))
			},
			want: map[sqlredo.TransactionID]uint64{},
		},
		{
			name:     "rolled back transaction is excluded",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.RollbackTransaction(ctx, "a"))
			},
			want: map[sqlredo.TransactionID]uint64{},
		},
		{
			name:      "discarded transaction is excluded",
			maxEvents: 1,
			aboveSCN:  0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
				require.NoError(t, c.AddEvent(ctx, "a", 102, testDML)) // exceeds the buffer
				// A re-emitted START must not bring a discarded transaction back.
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
			},
			want: map[sqlredo.TransactionID]uint64{},
		},
		{
			name:     "rolled back then restarted transaction is tracked again at the new SCN",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.RollbackTransaction(ctx, "a"))
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
			},
			want: map[sqlredo.TransactionID]uint64{"a": 100},
		},
		{
			name:     "re-emitted START keeps the original SCN",
			aboveSCN: 0,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.StartTransaction(ctx, "a", 150))
			},
			want: map[sqlredo.TransactionID]uint64{"a": 100},
		},
	}
	for name, newCache := range newTestCaches() {
		for _, test := range tests {
			t.Run(name+"/"+test.name, func(t *testing.T) {
				c := newCache(test.maxEvents)
				if test.setup != nil {
					test.setup(t, c)
				}
				assert.Equal(t, test.want, c.EventlessTransactions(test.aboveSCN))
			})
		}
	}
}

func startOnlyLOBMiner(t *testing.T) (*LogMiner, *publisherStub, TransactionCache) {
	t.Helper()
	return startOnlyMiner(t, true)
}

func startOnlyMiner(t *testing.T, lobEnabled bool) (*LogMiner, *publisherStub, TransactionCache) {
	t.Helper()
	lm, pub, cache := newLOBReplayMiner(t)
	lm.cfg.LOBEnabled = lobEnabled
	return lm, pub, cache
}

// lobModes runs a test with LOB handling enabled and disabled: the start-only
// replay must behave the same in both.
var lobModes = []struct {
	name       string
	lobEnabled bool
}{{"lob enabled", true}, {"lob disabled", false}}

func startEv(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return ckptCtl(scn, sqlredo.OpStart, txn)
}

func commitEv(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return ckptCtl(scn, sqlredo.OpCommit, txn)
}

// feedThroughReplay is what miningCycle does with each mined row.
func feedThroughReplay(t *testing.T, lm *LogMiner, replay *lobReplay, evs ...*sqlredo.RedoEvent) {
	t.Helper()
	for _, ev := range evs {
		if replay != nil && replay.skip(ev) {
			continue
		}
		require.NoError(t, lm.processRedoEvent(t.Context(), ev))
	}
}

const lobLocatorSQL = `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`

func lobInsertEv(scn uint64, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return lobEv(scn, txn, sqlredo.OpInsert, `insert into "TESTDB"."T" ("ID","DOC") values ('42',EMPTY_CLOB())`)
}

// TestStartOnlyReplayRecoversWithheldFirstRow reproduces the bug: LogMiner
// returns the START of T at the window end E but withholds T's first INSERT
// (and SELECT_LOB_LOCATOR with LOBs) at SCN E until the next window, which
// reads SCN > E only.
func TestStartOnlyReplayRecoversWithheldFirstRow(t *testing.T) {
	const E = uint64(100)
	ctx := t.Context()

	// Rows of the other transaction U: fully mined and committed in window 1.
	uRows := func() []*sqlredo.RedoEvent {
		return []*sqlredo.RedoEvent{startEv(E-20, "U"), ckptInsert(E-10, "U", "1"), commitEv(E-5, "U")}
	}
	// What the replay window returns when mined from T's START. The first
	// INSERT (and locator) now carry SCN E, and any LOB data is above E.
	replayWindow := func(lobEnabled bool) []*sqlredo.RedoEvent {
		out := uRows()
		if !lobEnabled {
			return append(out, startEv(E, "T"), ckptInsert(E, "T", "42"), commitEv(E+10, "T"))
		}
		return append(out,
			startEv(E, "T"),
			lobInsertEv(E, "T"),
			lobEv(E, "T", sqlredo.OpSelectLobLocator, lobLocatorSQL),
			lobWriteEv(E+5, "T", "hello", 1),
			commitEv(E+10, "T"),
		)
	}
	docs := func(pub *publisherStub) (n int, vals []any) {
		for _, m := range pub.messages {
			if d, ok := m.Data.(map[string]any); ok && d["ID"] == "42" {
				n++
				vals = append(vals, d["DOC"])
			}
		}
		return n, vals
	}

	for _, mode := range lobModes {
		t.Run(mode.name+": start-only transaction is rolled back, re-mined and published once", func(t *testing.T) {
			lm, pub, cache := startOnlyMiner(t, mode.lobEnabled)
			// Window 1 ends at E and delivers only T's START.
			for _, ev := range append(uRows(), startEv(E, "T")) {
				require.NoError(t, lm.processRedoEvent(ctx, ev))
			}
			require.Len(t, pub.messages, 1, "U is published in window 1")
			lm.currentSCN = E

			replay, err := lm.planLOBReplay(ctx)
			require.NoError(t, err)
			require.NotNil(t, replay)
			assert.Equal(t, map[sqlredo.TransactionID]struct{}{"T": {}}, replay.txns)
			assert.Equal(t, map[sqlredo.TransactionID]struct{}{"T": {}}, replay.startOnly)
			assert.Equal(t, E, replay.fromSCN)
			assert.Equal(t, E, replay.processedSCN)
			assert.Zero(t, replay.lobTxnCount())
			lm.lobReplay = replay

			txn, err := cache.GetTransaction(ctx, "T")
			require.NoError(t, err)
			assert.Nil(t, txn, "T is rolled back from the cache so its START can be applied again")

			// The checkpoint stays below T's START while it is replayed.
			assert.Equal(t, E, lm.lowWatermarkSCN(""))
			assert.Equal(t, E-1, minedCheckpointSCNOf(lm))

			feedThroughReplay(t, lm, replay, replayWindow(mode.lobEnabled)...)

			n, vals := docs(pub)
			require.Equal(t, 1, n, "exactly one insert of the withheld row")
			if mode.lobEnabled {
				assert.Equal(t, []any{"hello"}, vals)
			}
			assert.Len(t, pub.messages, 2, "U is not published again")
			assert.Empty(t, replay.txns, "T leaves the replay at commit")
			assert.Empty(t, replay.startOnly)
		})
	}
}

func TestStartOnlyTransactionWithEventsIsNotReplayedAgain(t *testing.T) {
	for _, mode := range lobModes {
		t.Run(mode.name, func(t *testing.T) {
			testStartOnlyTransactionWithEventsIsNotReplayedAgain(t, mode.lobEnabled)
		})
	}
}

func testStartOnlyTransactionWithEventsIsNotReplayedAgain(t *testing.T, lobEnabled bool) {
	const E = uint64(100)
	ctx := t.Context()
	lm, pub, cache := startOnlyMiner(t, lobEnabled)

	require.NoError(t, lm.processRedoEvent(ctx, startEv(E, "T")))
	lm.currentSCN = E
	replay, err := lm.planLOBReplay(ctx)
	require.NoError(t, err)
	require.NotNil(t, replay)
	require.Contains(t, replay.startOnly, sqlredo.TransactionID("T"))

	// The replay window returns T's START and a plain INSERT, no LOB state.
	feedThroughReplay(t, lm, replay, startEv(E, "T"), ckptInsert(E, "T", "1"))
	lm.lobReplay = nil // the window succeeded

	lm.currentSCN = E + 20
	replay, err = lm.planLOBReplay(ctx)
	require.NoError(t, err)
	assert.Nil(t, replay, "T has events and no LOB state, so it is not rolled back again")
	txn, err := cache.GetTransaction(ctx, "T")
	require.NoError(t, err)
	require.NotNil(t, txn)
	assert.Len(t, txn.Events, 1)
	assert.Empty(t, pub.messages)

	require.NoError(t, lm.processRedoEvent(ctx, commitEv(E+30, "T")))
	require.Len(t, pub.messages, 1, "its event is published once at commit")
	assert.Equal(t, replication.SCN(E+30), pub.messages[0].CheckpointSCN)
}

func TestStartOnlyCandidateRange(t *testing.T) {
	const start = uint64(100)
	tests := []struct {
		name       string
		currentSCN uint64
		wantReplay bool
	}{
		{"current SCN equal to START", start, true},
		{"one SCN inside the range", start + startOnlyReplaySCNs - 1, true},
		{"exactly startOnlyReplaySCNs below currentSCN is out of range", start + startOnlyReplaySCNs, false},
		{"far beyond the range", start + 10*startOnlyReplaySCNs, false},
		{"current SCN smaller than the range size", start - 50, true},
	}
	for _, mode := range lobModes {
		for _, test := range tests {
			t.Run(mode.name+"/"+test.name, func(t *testing.T) {
				lm, _, cache := startOnlyMiner(t, mode.lobEnabled)
				require.NoError(t, lm.processRedoEvent(t.Context(), startEv(start, "T")))
				lm.currentSCN = test.currentSCN

				replay, err := lm.planLOBReplay(t.Context())
				require.NoError(t, err)
				txn, err := cache.GetTransaction(t.Context(), "T")
				require.NoError(t, err)
				if test.wantReplay {
					require.NotNil(t, replay)
					assert.Nil(t, txn)
					return
				}
				assert.Nil(t, replay)
				assert.NotNil(t, txn, "an old eventless transaction stays in the cache")
			})
		}
	}
}

func TestStartOnlyHoldsCheckpoint(t *testing.T) {
	const (
		txBStart  = uint64(910)
		txACommit = uint64(1000)
	)
	tests := []struct {
		name       string
		currentSCN uint64
		wantCommit replication.SCN
		wantIdle   replication.SCN
	}{
		{"recent start-only transaction", 1000, replication.SCN(txBStart - 1), replication.SCN(txBStart - 1)},
		{"eventless transaction beyond the range", txBStart + startOnlyReplaySCNs, replication.SCN(txACommit), replication.SCN(txBStart + startOnlyReplaySCNs)},
	}
	for _, mode := range lobModes {
		for _, test := range tests {
			t.Run(mode.name+"/"+test.name, func(t *testing.T) {
				ctx := t.Context()
				lm, pub, cache := startOnlyMiner(t, mode.lobEnabled)
				lm.currentSCN = test.currentSCN

				require.NoError(t, cache.StartTransaction(ctx, "txA", 900))
				require.NoError(t, cache.AddEvent(ctx, "txA", 900, testDML))
				require.NoError(t, cache.StartTransaction(ctx, "txB", txBStart))

				require.NoError(t, lm.processRedoEvent(ctx, commitEv(txACommit, "txA")))
				require.Len(t, pub.messages, 1)
				assert.Equal(t, test.wantCommit, pub.messages[0].CheckpointSCN)

				require.NoError(t, lm.checkpointMinedPosition(ctx, time.Now()))
				require.Len(t, pub.windows, 1)
				assert.Equal(t, test.wantIdle, pub.windows[0])
			})
		}
	}

	t.Run("excludeTxnID is respected", func(t *testing.T) {
		ctx := t.Context()
		lm, _, cache := startOnlyLOBMiner(t)
		lm.currentSCN = 1000
		require.NoError(t, cache.StartTransaction(ctx, "txB", 910))
		require.NoError(t, cache.StartTransaction(ctx, "txC", 950))

		assert.Equal(t, uint64(910), lm.lowWatermarkSCN(""))
		assert.Equal(t, uint64(950), lm.lowWatermarkSCN("txB"))
		assert.Equal(t, uint64(910), lm.lowWatermarkSCN("txC"))
	})

	t.Run("start-only transaction commits without holding its own checkpoint", func(t *testing.T) {
		ctx := t.Context()
		lm, pub, cache := startOnlyLOBMiner(t)
		lm.currentSCN = 1000
		require.NoError(t, cache.StartTransaction(ctx, "txB", 910))
		require.NoError(t, lm.processRedoEvent(ctx, ckptInsert(920, "txB", "1")))
		require.NoError(t, lm.processRedoEvent(ctx, commitEv(930, "txB")))
		require.Len(t, pub.messages, 1)
		assert.Equal(t, replication.SCN(930), pub.messages[0].CheckpointSCN)
	})

	t.Run("replay txns and start-only both count", func(t *testing.T) {
		ctx := t.Context()
		lm, _, cache := startOnlyLOBMiner(t)
		lm.currentSCN = 1000
		lm.lobReplay = &lobReplay{
			txns:    map[sqlredo.TransactionID]struct{}{"lob": {}},
			fromSCN: 700, processedSCN: 1000,
		}
		require.NoError(t, cache.StartTransaction(ctx, "txB", 910))
		assert.Equal(t, uint64(700), lm.lowWatermarkSCN(""))
		assert.Equal(t, uint64(910), lm.lowWatermarkSCN("lob"))
	})
}

func manyTxns(n int) map[sqlredo.TransactionID]struct{} {
	m := make(map[sqlredo.TransactionID]struct{}, n)
	for i := range n {
		m[sqlredo.TransactionID(fmt.Sprintf("1.2.%d", i+1))] = struct{}{}
	}
	return m
}

func TestLOBReplayQueryFilterLimit(t *testing.T) {
	for _, test := range []struct {
		n      int
		wantOK bool
	}{
		{1, true},
		{maxReplayTxnFilter, true},
		{maxReplayTxnFilter + 1, false},
		{maxReplayTxnFilter * 3, false},
	} {
		t.Run(fmt.Sprintf("%d transactions", test.n), func(t *testing.T) {
			r := &lobReplay{txns: manyTxns(test.n)}
			pred, ok := r.queryFilter()
			assert.Equal(t, test.wantOK, ok)
			if !test.wantOK {
				assert.Empty(t, pred)
			}
		})
	}
}

// TestLOBReplayUnfilteredFallback checks the over-limit set: the query has no
// XID filter and the client side skip does the work.
func TestLOBReplayUnfilteredFallback(t *testing.T) {
	const E = uint64(100)
	ctx := t.Context()

	t.Run("query is not filtered", func(t *testing.T) {
		conn, fc := newFakeSQLConn(t, nil)
		lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
		lm.lobReplay = &lobReplay{txns: manyTxns(maxReplayTxnFilter + 1), processedSCN: 15}

		_, err := lm.queryLogMinerContents(ctx, conn, 10, 20, 1, func(context.Context, *sqlredo.RedoEvent) error { return nil })
		require.NoError(t, err)

		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(10), int64(20)}, fc.contentCalls[0].args)
		assert.Equal(t, lm.logMinerQuery, fc.contentCalls[0].query)
	})

	t.Run("replayed transaction is processed and others are skipped", func(t *testing.T) {
		lm, pub, _ := startOnlyLOBMiner(t)
		uRows := []*sqlredo.RedoEvent{startEv(E-20, "U"), ckptInsert(E-10, "U", "1"), commitEv(E-5, "U")}
		for _, ev := range append(uRows, startEv(E, "T")) {
			require.NoError(t, lm.processRedoEvent(ctx, ev))
		}
		require.Len(t, pub.messages, 1)

		// Pad the cache with eventless transactions so the set is over the limit.
		for i := range maxReplayTxnFilter {
			require.NoError(t, lm.txnCache.StartTransaction(ctx, sqlredo.TransactionID(fmt.Sprintf("9.9.%d", i)), E-1))
		}
		lm.currentSCN = E
		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		require.Greater(t, len(replay.txns), maxReplayTxnFilter)
		_, ok := replay.queryFilter()
		require.False(t, ok)

		window := append(uRows,
			startEv(E, "T"), lobInsertEv(E, "T"),
			lobEv(E, "T", sqlredo.OpSelectLobLocator, lobLocatorSQL),
			lobWriteEv(E+5, "T", "hello", 1), commitEv(E+10, "T"),
			// Another transaction at/below processedSCN must be skipped, above it processed.
			startEv(E-1, "V"), ckptInsert(E-1, "V", "7"), commitEv(E, "V"),
			startEv(E+1, "W"), ckptInsert(E+2, "W", "8"), commitEv(E+3, "W"),
		)
		feedThroughReplay(t, lm, replay, window...)

		var ids []any
		for _, m := range pub.messages {
			ids = append(ids, m.Data.(map[string]any)["ID"])
		}
		assert.Equal(t, []any{"1", "42", "8"}, ids, "U and V are skipped, T and W are processed once")
	})
}

func TestLOBReplayWarnerStartOnly(t *testing.T) {
	base := time.Unix(1_700_000_000, 0)
	ids := func(s ...sqlredo.TransactionID) map[sqlredo.TransactionID]struct{} {
		m := make(map[sqlredo.TransactionID]struct{})
		for _, id := range s {
			m[id] = struct{}{}
		}
		return m
	}
	startOnlyOnly := func(from uint64) *lobReplay {
		return &lobReplay{txns: ids("a"), startOnly: ids("a"), fromSCN: from, lobFromSCN: math.MaxUint64}
	}
	mixed := func(from, lobFrom uint64) *lobReplay {
		return &lobReplay{txns: ids("a", "b"), startOnly: ids("a"), fromSCN: from, lobFromSCN: lobFrom}
	}
	pureLOB := func(from uint64) *lobReplay {
		return &lobReplay{txns: ids("b"), fromSCN: from, lobFromSCN: from}
	}

	t.Run("start-only-only sets never warn", func(t *testing.T) {
		var w lobReplayWarner
		for i, off := range []time.Duration{0, lobReplayWarnAfter, 2 * lobReplayWarnAfter, time.Hour} {
			warn, age := w.observe(startOnlyOnly(100+uint64(i)), base.Add(off))
			assert.False(t, warn)
			assert.Zero(t, age)
		}
	})

	t.Run("start-only-only set clears tracking of an earlier LOB set", func(t *testing.T) {
		var w lobReplayWarner
		_, _ = w.observe(pureLOB(100), base)
		_, _ = w.observe(startOnlyOnly(100), base.Add(time.Minute))
		warn, age := w.observe(pureLOB(100), base.Add(lobReplayWarnAfter))
		assert.False(t, warn, "the clock restarted")
		assert.Zero(t, age)
	})

	t.Run("mixed set warns on the LOB start SCN", func(t *testing.T) {
		var w lobReplayWarner
		warn, _ := w.observe(mixed(50, 200), base)
		assert.False(t, warn)
		// The start-only transaction ages out: fromSCN moves but the LOB start does not.
		warn, _ = w.observe(mixed(150, 200), base.Add(lobReplayWarnAfter-time.Second))
		assert.False(t, warn)
		warn, age := w.observe(mixed(200, 200), base.Add(lobReplayWarnAfter))
		assert.True(t, warn)
		assert.Equal(t, lobReplayWarnAfter, age)
	})

	t.Run("pure LOB set behaves as before", func(t *testing.T) {
		var w lobReplayWarner
		warn, _ := w.observe(pureLOB(100), base)
		assert.False(t, warn)
		warn, age := w.observe(pureLOB(100), base.Add(lobReplayWarnAfter))
		assert.True(t, warn)
		assert.Equal(t, lobReplayWarnAfter, age)
		warn, _ = w.observe(pureLOB(100), base.Add(lobReplayWarnAfter+time.Minute))
		assert.False(t, warn)
	})

	t.Run("warnFromSCN", func(t *testing.T) {
		scn, ok := pureLOB(100).warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(100), scn)
		scn, ok = mixed(50, 200).warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(200), scn)
		_, ok = startOnlyOnly(100).warnFromSCN()
		assert.False(t, ok)
	})
}

func TestStartOnlyCarriedOverReplay(t *testing.T) {
	const E = uint64(100)

	t.Run("failed attempt keeps the start-only transaction", func(t *testing.T) {
		ctx := t.Context()
		lm, pub, cache := startOnlyLOBMiner(t)
		require.NoError(t, lm.processRedoEvent(ctx, startEv(E, "T")))
		lm.currentSCN = E

		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		lm.lobReplay = replay // the window then failed (ORA-01368)

		// T is out of the cache. The checkpoint and the next plan still account for it.
		lm.currentSCN = E + 10
		assert.Equal(t, E-1, minedCheckpointSCNOf(lm))

		again, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, again)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"T": {}}, again.txns)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"T": {}}, again.startOnly)
		assert.Equal(t, E, again.fromSCN)
		assert.Equal(t, E+10, again.processedSCN)
		_, ok := again.warnFromSCN()
		assert.False(t, ok)
		lm.lobReplay = again

		feedThroughReplay(t, lm, again,
			startEv(E, "T"), lobInsertEv(E, "T"),
			lobEv(E, "T", sqlredo.OpSelectLobLocator, lobLocatorSQL),
			lobWriteEv(E+5, "T", "hello", 1), commitEv(E+8, "T"))
		require.Len(t, pub.messages, 1)
		assert.Equal(t, "hello", pub.messages[0].Data.(map[string]any)["DOC"])
		assert.Empty(t, lm.lobReplay.txns)
		txn, err := cache.GetTransaction(ctx, "T")
		require.NoError(t, err)
		assert.Nil(t, txn)
	})

	t.Run("carried start-only transaction that gained LOB state counts as LOB", func(t *testing.T) {
		ctx := t.Context()
		lm, _, _ := startOnlyLOBMiner(t)
		lm.currentSCN = 150
		lm.lobReplay = &lobReplay{
			txns:         map[sqlredo.TransactionID]struct{}{"T": {}},
			startOnly:    map[sqlredo.TransactionID]struct{}{"T": {}},
			fromSCN:      100,
			lobFromSCN:   math.MaxUint64,
			processedSCN: 120,
		}
		// The failed window re-mined T's first rows, so it has LOB state now.
		require.NoError(t, lm.processRedoEvent(ctx, startEv(100, "T")))
		require.NoError(t, lm.processRedoEvent(ctx, lobEv(101, "T", sqlredo.OpSelectLobLocator, lobLocatorSQL)))
		require.NoError(t, lm.processRedoEvent(ctx, lobWriteEv(102, "T", "abc", 1)))
		require.Contains(t, lm.lobStates, sqlredo.TransactionID("T"))

		replay, err := lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Equal(t, map[sqlredo.TransactionID]struct{}{"T": {}}, replay.txns)
		assert.Empty(t, replay.startOnly, "T has LOB state, so it is no longer start-only")
		assert.Equal(t, 1, replay.lobTxnCount())
		scn, ok := replay.warnFromSCN()
		assert.True(t, ok)
		assert.Equal(t, uint64(100), scn)
		assert.Equal(t, uint64(150), replay.processedSCN)
	})

	t.Run("rollback failure part way carries start-only transactions over", func(t *testing.T) {
		ctx := t.Context()
		lm, _, inner := startOnlyLOBMiner(t)
		cache := &failingRollbackCache{TransactionCache: inner, failID: "t2", fail: true}
		lm.txnCache = cache
		lm.currentSCN = E
		for id, scn := range map[sqlredo.TransactionID]uint64{"t1": 90, "t2": 80} {
			require.NoError(t, lm.processRedoEvent(ctx, startEv(scn, id)))
		}

		replay, err := lm.planLOBReplay(ctx)
		require.ErrorContains(t, err, "resetting transaction")
		assert.Nil(t, replay)
		require.NotNil(t, lm.lobReplay)
		assert.Len(t, lm.lobReplay.txns, 2)
		assert.Len(t, lm.lobReplay.startOnly, 2)
		assert.Equal(t, uint64(80), lm.lobReplay.fromSCN)
		assert.Equal(t, uint64(79), minedCheckpointSCNOf(lm))

		cache.fail = false
		replay, err = lm.planLOBReplay(ctx)
		require.NoError(t, err)
		require.NotNil(t, replay)
		assert.Len(t, replay.txns, 2)
		assert.Len(t, replay.startOnly, 2)
		assert.Equal(t, uint64(80), replay.fromSCN)
	})
}

// minedCheckpointSCNOf is the checkpoint checkpointMinedPosition would request.
func minedCheckpointSCNOf(lm *LogMiner) uint64 {
	return uint64(minedCheckpointSCN(lm.currentSCN, lm.lowWatermarkSCN("")))
}

func ckptInsert(scn uint64, txn sqlredo.TransactionID, id string) *sqlredo.RedoEvent {
	return &sqlredo.RedoEvent{
		SCN:           scn,
		Operation:     sqlredo.OpInsert,
		TransactionID: txn,
		SchemaName:    sql.NullString{String: "TESTDB", Valid: true},
		TableName:     sql.NullString{String: "T", Valid: true},
		SQLRedo:       sql.NullString{String: fmt.Sprintf(`insert into "TESTDB"."T" ("ID") values ('%s')`, id), Valid: true},
	}
}

func ckptCtl(scn uint64, op sqlredo.Operation, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return &sqlredo.RedoEvent{SCN: scn, Operation: op, TransactionID: txn}
}
