// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"database/sql"
	"log/slog"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

func newSessionEndMiner(t *testing.T) (*LogMiner, *sql.Conn, *fakeConn) {
	t.Helper()
	files := []*LogFile{{FileName: "redo01.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1}}
	conn, fc := newFakeSQLConn(t, files)
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, NewDefaultConfig(), nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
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
	for _, call := range slices.Backward(c.execCalls) {
		if strings.Contains(call.query, "START_LOGMNR") {
			return call.args
		}
	}
	t.Fatal("no START_LOGMNR call was made")
	return nil
}

func (c *fakeConn) startLogMinerCount() int {
	return c.count("START_LOGMNR")
}

func TestMiningCycleSessionEnd(t *testing.T) {
	const start = uint64(100_000)

	t.Run("tip window queries and ends the session at the tip", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.currentSCN = start
		const tip = uint64(101_500)
		fc.currentSCN = tip

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp)
		assert.Equal(t, tip, lm.currentSCN)
		assert.Equal(t, 1, fc.scnReadCount(), "no CURRENT_SCN re-read")
		assert.Equal(t, []any{int64(start + 1), int64(tip)}, fc.startLogMinerArgs(t), "session ENDSCN is the queried end")

		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(tip)}, fc.contentCalls[0].args)
		require.NotEmpty(t, fc.logRangeCalls)
		assert.Equal(t, []any{int64(start), int64(tip)}, fc.logRangeCalls[len(fc.logRangeCalls)-1])
	})

	t.Run("capped window ends the session at the query end", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.currentSCN = start
		fc.currentSCN = start + uint64(lm.windowSize) + 5000
		wantQueryEnd := start + uint64(lm.windowSize)

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.False(t, caughtUp)
		assert.Equal(t, wantQueryEnd, lm.currentSCN)
		assert.Equal(t, []any{int64(start + 1), int64(wantQueryEnd)}, fc.startLogMinerArgs(t))
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(wantQueryEnd)}, fc.contentCalls[0].args)
	})

	t.Run("deferred and idle cycles start no session", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.currentSCN = start
		fc.currentSCN = start + 10 // below MinSCNWindowSize

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)
		assert.True(t, caughtUp)
		assert.Equal(t, 1, fc.scnReadCount())
		assert.Zero(t, fc.startLogMinerCount())
		assert.Equal(t, start, lm.currentSCN)
	})

	t.Run("start-only replay keeps the queried range and ends the session at it", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.cfg.LOBEnabled = true
		lm.currentSCN = start
		const (
			tip       = uint64(101_500)
			txnStart  = uint64(99_900)
			wantFirst = txnStart - 1 // sessionStart = replay.fromSCN - 1
		)
		fc.currentSCN = tip
		require.NoError(t, lm.txnCache.StartTransaction(t.Context(), "1.2.3", txnStart))

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp)
		assert.Equal(t, tip, lm.currentSCN)
		assert.Nil(t, lm.lobReplay, "a successful window clears the replay")
		assert.Equal(t, []any{int64(wantFirst), int64(tip)}, fc.startLogMinerArgs(t))

		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.NotEmpty(t, fc.logRangeCalls)
		assert.Equal(t, []any{int64(wantFirst), int64(tip)}, fc.logRangeCalls[len(fc.logRangeCalls)-1])
		require.Len(t, fc.contentCalls, 1)
		call := fc.contentCalls[0]
		assert.Equal(t, []any{int64(wantFirst), int64(tip), int64(start), "0100020003000000"}, call.args,
			"contents query covers the replay start to the tip, with processedSCN = the mined position before the cycle")
		assert.NotEqual(t, lm.logMinerQuery, call.query, "the replay set is sent as a transaction filter")
	})
}

// newRedoVolumeMiner returns a miner using the redo_volume window strategy
// over the fake database. The online redo logs are 100 bytes each, and the
// per cycle budget is minCount logs.
func newRedoVolumeMiner(t *testing.T, minCount int, files func(scnReads int) []*LogFile) (*LogMiner, *sql.Conn, *fakeConn) {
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

	t.Run("capped at a log boundary ends the session at the boundary", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 1, func(int) []*LogFile {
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
		assert.Equal(t, 1, fc.scnReadCount())
		assert.Equal(t, []any{int64(start + 1), int64(queryEnd)}, fc.startLogMinerArgs(t))
		assert.Equal(t, []string{"a.log"}, loadedNames(lm), "only the budgeted log is mined")
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(queryEnd)}, fc.contentCalls[0].args)
	})

	t.Run("tip window mines every log up to the tip", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 2, func(int) []*LogFile {
			return []*LogFile{
				log("a.log", 1, 90_000, 100_800, logStatusArchived),
				log("b.log", 2, 100_800, 1<<40, logStatusCurrent),
			}
		})
		lm.currentSCN = start
		fc.currentSCN = 100_900

		caughtUp, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.True(t, caughtUp)
		assert.False(t, lm.redoVolume.lastCapped)
		assert.Equal(t, uint64(100_900), lm.currentSCN)
		assert.Equal(t, 1, fc.scnReadCount())
		assert.Equal(t, []any{int64(start + 1), int64(100_900)}, fc.startLogMinerArgs(t))
		assert.Equal(t, []string{"a.log", "b.log"}, loadedNames(lm))
	})
}

func TestMiningCycleSessionStartPastPosition(t *testing.T) {
	const (
		start = uint64(100_000)
		tip   = uint64(101_500)
	)

	t.Run("a window without a replay starts the session past the position and queries from it", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.currentSCN = start
		fc.currentSCN = tip

		_, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.Equal(t, []any{int64(start + 1), int64(tip)}, fc.startLogMinerArgs(t), "STARTSCN is one past the position")
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, []any{int64(start), int64(tip)}, fc.contentCalls[0].args, "the query lower bound stays the position")
		assert.Equal(t, []any{int64(start), int64(tip)}, fc.logRangeCalls[len(fc.logRangeCalls)-1], "log files are selected from the position")
	})

	t.Run("a replay window is unchanged", func(t *testing.T) {
		lm, conn, fc := newSessionEndMiner(t)
		lm.cfg.LOBEnabled = true
		lm.currentSCN = start
		fc.currentSCN = tip
		const txnStart = uint64(99_900)
		require.NoError(t, lm.txnCache.StartTransaction(t.Context(), "1.2.3", txnStart))

		_, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.Equal(t, []any{int64(txnStart - 1), int64(tip)}, fc.startLogMinerArgs(t), "STARTSCN is just before the open transaction")
		fc.mu.Lock()
		defer fc.mu.Unlock()
		require.Len(t, fc.contentCalls, 1)
		assert.Equal(t, int64(txnStart-1), fc.contentCalls[0].args[0], "the query lower bound is the session start")
	})

	t.Run("a window that ends at the position keeps the session start there", func(t *testing.T) {
		lm, conn, fc := newRedoVolumeMiner(t, 1, func(int) []*LogFile {
			return []*LogFile{{FileName: "a.log", FirstSCN: 90_000, NextSCN: start + 1, Sequence: 1, Type: "ARCHIVED", Thread: 1, Status: logStatusArchived, SizeBytes: 100}}
		})
		lm.currentSCN = start
		fc.currentSCN = tip

		// NextSCN-1 == start, so the window ends at the position.
		_, err := lm.miningCycle(t.Context(), conn)
		require.NoError(t, err)

		assert.Equal(t, []any{int64(start), int64(start)}, fc.startLogMinerArgs(t), "STARTSCN never passes ENDSCN")
	})
}
