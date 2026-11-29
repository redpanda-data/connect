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
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func newSessionEndMiner(t *testing.T, delay time.Duration, headroom uint64) (*LogMiner, *sql.Conn, *fakeConn) {
	t.Helper()
	files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1}}
	conn, fc := newFakeSQLConn(t, files)
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	lm.tipSettleDelay = delay
	lm.sessionHeadroom = headroom
	t.Cleanup(func() { _ = lm.Close() })
	return lm, conn, fc
}

func (c *fakeConn) scnReadCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.scnReads
}

// startLogMinerArgs returns the bound args of the last START_LOGMNR call.
func (c *fakeConn) startLogMinerArgs(t *testing.T) []any {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for i := len(c.execCalls) - 1; i >= 0; i-- {
		if strings.Contains(c.execCalls[i].query, "START_LOGMNR") {
			return c.execCalls[i].args
		}
	}
	t.Fatal("no START_LOGMNR call was made")
	return nil
}

func (c *fakeConn) startLogMinerCount() int {
	return c.count("START_LOGMNR")
}

func TestSelectSessionEnd(t *testing.T) {
	const (
		queryEnd = uint64(10_000)
		headroom = uint64(500)
	)

	tests := []struct {
		name         string
		delay        time.Duration
		headroom     uint64
		dbCurrent    uint64   // the CURRENT_SCN the cycle started from
		scnSeq       []uint64 // CURRENT_SCN answers served to the re-read
		want         uint64
		wantRereads  int
		wantWaitedAt time.Duration // minimum elapsed time
	}{
		{
			name:      "both knobs zero at the tip",
			dbCurrent: queryEnd,
			want:      queryEnd,
		},
		{
			name:      "both knobs zero when capped",
			dbCurrent: queryEnd + 5000,
			want:      queryEnd,
		},
		{
			name:      "delay only at the tip returns the re-read SCN",
			delay:     20 * time.Millisecond,
			dbCurrent: queryEnd, scnSeq: []uint64{queryEnd + 37},
			want: queryEnd + 37, wantRereads: 1, wantWaitedAt: 20 * time.Millisecond,
		},
		{
			name:     "tip with both knobs set returns the re-read SCN, not the headroom",
			delay:    20 * time.Millisecond,
			headroom: headroom, dbCurrent: queryEnd, scnSeq: []uint64{queryEnd + 37},
			want: queryEnd + 37, wantRereads: 1, wantWaitedAt: 20 * time.Millisecond,
		},
		{
			name:      "tip where nothing was written during the wait",
			delay:     time.Millisecond,
			dbCurrent: queryEnd, scnSeq: []uint64{queryEnd},
			want: queryEnd, wantRereads: 1,
		},
		{
			name:      "tip where the re-read SCN is lower is defensive",
			delay:     time.Millisecond,
			dbCurrent: queryEnd, scnSeq: []uint64{queryEnd - 10},
			want: queryEnd, wantRereads: 1,
		},
		{
			name:     "capped window adds the headroom",
			delay:    time.Hour, // must not wait
			headroom: headroom, dbCurrent: queryEnd + 5000,
			want: queryEnd + headroom,
		},
		{
			name:     "capped window is bounded by the database SCN",
			delay:    time.Hour,
			headroom: headroom, dbCurrent: queryEnd + 120,
			want: queryEnd + 120,
		},
		{
			name:     "capped window one SCN below the database SCN",
			delay:    time.Hour,
			headroom: headroom, dbCurrent: queryEnd + 1,
			want: queryEnd + 1,
		},
		{
			name:     "headroom only at the tip is the query end",
			headroom: headroom, dbCurrent: queryEnd,
			want: queryEnd,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm, conn, fc := newSessionEndMiner(t, test.delay, test.headroom)
			fc.scnSeq = test.scnSeq

			// A wait on a capped window or with the knobs off would hit this.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			start := time.Now()
			got, err := lm.selectSessionEnd(ctx, conn, queryEnd, test.dbCurrent)
			elapsed := time.Since(start)
			require.NoError(t, err)

			assert.Equal(t, test.want, got)
			assert.Equal(t, test.wantRereads, fc.scnReadCount(), "CURRENT_SCN re-reads")
			assert.Equal(t, test.wantRereads, fc.queryCount(currentSCNQuery))
			if test.wantWaitedAt > 0 {
				assert.GreaterOrEqual(t, elapsed, test.wantWaitedAt)
			} else {
				assert.Less(t, elapsed, 5*time.Second, "must not wait")
			}
		})
	}

	t.Run("context cancelled during the wait", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Hour, headroom)
		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(20*time.Millisecond, cancel)

		start := time.Now()
		_, err := lm.selectSessionEnd(ctx, conn, queryEnd, queryEnd)
		require.ErrorIs(t, err, context.Canceled)
		assert.Less(t, time.Since(start), 5*time.Second, "must return promptly")
		assert.Zero(t, fc.scnReadCount(), "no CURRENT_SCN query after cancellation")
	})

	t.Run("CURRENT_SCN re-read error is returned", func(t *testing.T) {
		lm, conn, _ := newSessionEndMiner(t, time.Millisecond, headroom)
		require.NoError(t, conn.Close())
		_, err := lm.selectSessionEnd(t.Context(), conn, queryEnd, queryEnd)
		require.Error(t, err)
	})
}

func TestMiningCycleSessionEnd(t *testing.T) {
	const (
		start    = uint64(100_000)
		headroom = uint64(500)
	)

	t.Run("tip window queries to S1 and reads the session to S2", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Millisecond, headroom)
		lm.currentSCN = start
		const s1, s2 = uint64(101_500), uint64(101_520)
		fc.scnSeq = []uint64{s1, s2}

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp, "queryEnd reached the CURRENT_SCN seen at the start of the cycle")
		assert.Equal(t, s1, lm.currentSCN, "the mined position advances to the queried end, not the session end")
		assert.Equal(t, 2, fc.scnReadCount())
		assert.Equal(t, []any{int64(start), int64(s2)}, fc.startLogMinerArgs(t), "session ENDSCN is S2")

		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(s1)}, fc.contentCalls[0].args, "contents query is bound to S1")
		require.NotEmpty(t, fc.logRangeCalls)
		assert.Equal(t, []any{int64(start), int64(s2)}, fc.logRangeCalls[len(fc.logRangeCalls)-1], "log files are collected up to S2")
	})

	t.Run("tip window where S2 equals S1", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Millisecond, headroom)
		lm.currentSCN = start
		fc.scnSeq = []uint64{101_500, 101_500}

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp)
		assert.Equal(t, uint64(101_500), lm.currentSCN)
		assert.Equal(t, []any{int64(start), int64(101_500)}, fc.startLogMinerArgs(t))
	})

	t.Run("capped window reads the session headroom past the query end", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Hour, headroom)
		lm.currentSCN = start
		fc.currentSCN = start + uint64(lm.windowSize) + 5000
		wantQueryEnd := start + uint64(lm.windowSize)

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.False(t, caughtUp)
		assert.Equal(t, wantQueryEnd, lm.currentSCN)
		assert.Equal(t, 1, fc.scnReadCount(), "no re-read and no wait for a capped window")
		assert.Equal(t, []any{int64(start), int64(wantQueryEnd + headroom)}, fc.startLogMinerArgs(t))
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(wantQueryEnd)}, fc.contentCalls[0].args)
	})

	t.Run("capped window just below the database SCN is bounded by it", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Hour, headroom)
		lm.currentSCN = start
		wantQueryEnd := start + uint64(lm.windowSize)
		fc.currentSCN = wantQueryEnd + 100

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.False(t, caughtUp, "the capped query end is still below the database SCN")
		assert.Equal(t, wantQueryEnd, lm.currentSCN)
		assert.Equal(t, []any{int64(start), int64(wantQueryEnd + 100)}, fc.startLogMinerArgs(t))
	})

	t.Run("knobs zero keeps the session at the query end", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, 0, 0)
		lm.currentSCN = start
		fc.currentSCN = 101_500

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp)
		assert.Equal(t, 1, fc.scnReadCount())
		assert.Equal(t, []any{int64(start), int64(101_500)}, fc.startLogMinerArgs(t))
	})

	t.Run("deferred and idle cycles neither wait nor re-read", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Hour, headroom)
		lm.currentSCN = start
		fc.currentSCN = start + 10 // below MinSCNWindowSize

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp)
		assert.Equal(t, 1, fc.scnReadCount())
		assert.Zero(t, fc.startLogMinerCount())
		assert.Equal(t, start, lm.currentSCN)
	})

	t.Run("cancel during the tip wait starts no session and keeps the position", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Hour, headroom)
		lm.currentSCN = start
		fc.currentSCN = 101_500

		ctx, cancel := context.WithCancel(t.Context())
		time.AfterFunc(20*time.Millisecond, cancel)
		_, err := lm.miningCycle(ctx, conn)
		require.ErrorIs(t, err, context.Canceled)
		assert.Equal(t, start, lm.currentSCN)
		assert.Zero(t, fc.startLogMinerCount())
		assert.Empty(t, fc.contentCalls)
	})

	t.Run("start-only replay keeps the queried range and reads files to the session end", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t, time.Millisecond, headroom)
		lm.cfg.LOBEnabled = true
		lm.currentSCN = start
		const (
			s1, s2    = uint64(101_500), uint64(101_520)
			txnStart  = uint64(99_900)
			wantFirst = txnStart - 1 // sessionStart = replay.fromSCN - 1
		)
		fc.scnSeq = []uint64{s1, s2}
		require.NoError(t, lm.txnCache.StartTransaction(t.Context(), "1.2.3", txnStart))

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp)
		assert.Equal(t, s1, lm.currentSCN)
		assert.Nil(t, lm.lobReplay, "a successful window clears the replay")
		assert.Equal(t, []any{int64(wantFirst), int64(s2)}, fc.startLogMinerArgs(t), "session starts at the replay start and ends at S2")

		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.NotEmpty(t, fc.logRangeCalls)
		assert.Equal(t, []any{int64(wantFirst), int64(s2)}, fc.logRangeCalls[len(fc.logRangeCalls)-1], "files are collected from the replay start to S2")
		require.Len(t, fc.contentCalls, 1)
		call := fc.contentCalls[0]
		assert.Equal(t, []any{int64(wantFirst), int64(s1), int64(start)}, call.args,
			"contents query covers the replay start to S1, with processedSCN = the mined position before the cycle")
		assert.NotEqual(t, lm.logMinerQuery, call.query, "the replay set is sent as a transaction filter")
	})
}

// newRedoVolumeMiner returns a miner using the redo_volume window strategy
// over the fake database. The online redo logs are 100 bytes each, and the
// per cycle budget is minCount logs.
func newRedoVolumeMiner(t *testing.T, minCount int, headroom uint64, files func(scnReads int) []*LogFile) (*LogMiner, *sql.Conn, *fakeConn) {
	t.Helper()
	conn, fc := newFakeSQLConn(t, nil)
	fc.logFilesFn = files
	fc.filterLogRange = true
	fc.maxRedoBytes = 100
	fc.openThreads = []int{1}
	cfg := NewDefaultConfig()
	cfg.WindowStrategy = WindowStrategyRedoVolume
	cfg.RedoVolumeMin = minCount
	cfg.RedoVolumeGrowthMax = max(minCount, MinRedoVolumeGrowthCeiling)
	cfg.MinSCNWindowSize = 0
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	lm.tipSettleDelay = time.Millisecond
	lm.sessionHeadroom = headroom
	t.Cleanup(func() { _ = lm.Close() })
	return lm, conn, fc
}

func loadedNames(lm *LogMiner) []string {
	var names []string
	for _, f := range lm.sessionMgr.loadedFiles {
		names = append(names, f.FileName)
	}
	return names
}

func TestMiningCycleSessionEndRedoVolume(t *testing.T) {
	const start = uint64(100_000)
	log := func(name string, seq int64, first, next uint64, status string) *LogFile {
		typ := "ONLINE"
		if status == logStatusArchived {
			typ = "ARCHIVED"
		}
		return &LogFile{FileName: name, FirstSCN: first, NextSCN: next, Sequence: seq, Type: typ, Thread: 1, Status: status, SizeBytes: 100}
	}

	t.Run("capped at a log boundary extends the session into the next log", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 1, 500, func(int) []*LogFile {
			return []*LogFile{
				log("a.log", 1, 90_000, 100_800, logStatusArchived),
				log("b.log", 2, 100_800, 101_300, logStatusArchived),
				log("c.log", 3, 101_300, 1<<40, logStatusCurrent),
			}
		})
		lm.currentSCN = start
		fc.currentSCN = 110_000

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		const queryEnd = uint64(100_799) // a.log NextSCN - 1
		assert.False(t, caughtUp)
		assert.True(t, lm.redoVolume.lastCapped)
		assert.Equal(t, queryEnd, lm.currentSCN)
		assert.Equal(t, 1, fc.scnReadCount(), "no wait or CURRENT_SCN re-read for a capped window")
		assert.Equal(t, []any{int64(start), int64(queryEnd + 500)}, fc.startLogMinerArgs(t), "session ends headroom past the boundary")
		assert.Equal(t, []string{"a.log", "b.log"}, loadedNames(lm), "the log after the boundary is added to cover the extension, and no further")
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(queryEnd)}, fc.contentCalls[0].args, "contents query stays at the boundary")
		assert.Equal(t, []any{int64(start), int64(queryEnd + 500)}, fc.logRangeCalls[len(fc.logRangeCalls)-1])
	})

	t.Run("capped with zero headroom mines only the budgeted log", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 1, 0, func(int) []*LogFile {
			return []*LogFile{
				log("a.log", 1, 90_000, 100_800, logStatusArchived),
				log("b.log", 2, 100_800, 101_300, logStatusArchived),
				log("c.log", 3, 101_300, 1<<40, logStatusCurrent),
			}
		})
		lm.currentSCN = start
		fc.currentSCN = 110_000

		_, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.Equal(t, []any{int64(start), int64(100_799)}, fc.startLogMinerArgs(t))
		assert.Equal(t, []string{"a.log"}, loadedNames(lm))
	})

	t.Run("tip window settles, re-reads the SCN and collects a log that appeared", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 2, 500, func(scnReads int) []*LogFile {
			if scnReads < 2 { // before the settle delay ends
				return []*LogFile{
					log("a.log", 1, 90_000, 100_800, logStatusArchived),
					log("b.log", 2, 100_800, 1<<40, logStatusCurrent),
				}
			}
			// b.log switched out while the window settled.
			return []*LogFile{
				log("a.log", 1, 90_000, 100_800, logStatusArchived),
				log("b.log", 2, 100_800, 100_920, logStatusArchived),
				log("c.log", 3, 100_920, 1<<40, logStatusCurrent),
			}
		})
		lm.currentSCN = start
		fc.scnSeq = []uint64{100_900, 100_950}

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp)
		assert.False(t, lm.redoVolume.lastCapped)
		assert.Equal(t, uint64(100_900), lm.currentSCN)
		assert.Equal(t, 2, fc.scnReadCount(), "CURRENT_SCN is re-read after the settle delay")
		assert.Equal(t, []any{int64(start), int64(100_950)}, fc.startLogMinerArgs(t))
		assert.Equal(t, []string{"a.log", "b.log", "c.log"}, loadedNames(lm), "files are re-collected up to the session end")
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(100_900)}, fc.contentCalls[0].args)
	})

	t.Run("tip window with no new log keeps the selected files", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 2, 500, func(int) []*LogFile {
			return []*LogFile{
				log("a.log", 1, 90_000, 100_800, logStatusArchived),
				log("b.log", 2, 100_800, 1<<40, logStatusCurrent),
			}
		})
		lm.currentSCN = start
		fc.scnSeq = []uint64{100_900, 100_950}

		_, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.Equal(t, []string{"a.log", "b.log"}, loadedNames(lm))
		assert.Equal(t, []any{int64(start), int64(100_950)}, fc.startLogMinerArgs(t))
	})
}
