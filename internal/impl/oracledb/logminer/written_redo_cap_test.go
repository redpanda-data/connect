// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"bytes"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	goora "github.com/sijms/go-ora/v2/network"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/replication"
)

// newCapMiner builds a miner over the fake database with a single online redo
// file covering every SCN the tests use.
func newCapMiner(t *testing.T, cfg *Config) (*LogMiner, *sql.Conn, *fakeConn) {
	t.Helper()
	files := []*LogFile{{FileName: "a.log", FirstSCN: 1, NextSCN: 1 << 40, Sequence: 1, Type: "ONLINE", Thread: 1, Status: logStatusCurrent, SizeBytes: 100}}
	conn, fc := newFakeSQLConn(t, files)
	lm := NewMiner(nil, []replication.UserTable{{Schema: "S", Name: "T"}}, &publisherStub{}, cfg, nil, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
	return lm, conn, fc
}

func TestCappedTip(t *testing.T) {
	tests := []struct {
		name        string
		pos         dbPosition
		want        uint64
		errContains string
	}{
		{name: "written redo ahead of current SCN does not cap", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1500, hasWrittenRedo: true}, want: 1000},
		{name: "written-1 equal to current SCN does not cap", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1001, hasWrittenRedo: true}, want: 1000},
		{name: "written redo equal to current SCN caps one below it", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1000, hasWrittenRedo: true}, want: 999},
		{name: "written redo below current SCN caps", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 900, hasWrittenRedo: true}, want: 899},
		{name: "written redo of 1 gives tip 0 without underflow", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 1, hasWrittenRedo: true}, want: 0},
		{name: "unknown written redo is an error", pos: dbPosition{currentSCN: 1000}, errContains: "no open redo thread"},
		{name: "unknown written redo with a stale value is an error", pos: dbPosition{currentSCN: 1000, writtenRedoSCN: 900}, errContains: "no open redo thread"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			lm, _, _ := newCapMiner(t, NewDefaultConfig())
			got, err := lm.cappedTip(test.pos)
			if test.errContains != "" {
				require.ErrorContains(t, err, test.errContains)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, test.want, got)
		})
	}
}

func TestQueryPositionWrittenRedo(t *testing.T) {
	t.Run("reads the written redo SCN", func(t *testing.T) {
		lm, conn, fc := newCapMiner(t, NewDefaultConfig())
		fc.currentSCN, fc.writtenRedoSCN = 5000, 4000
		pos, err := lm.queryPosition(t.Context(), conn)
		require.NoError(t, err)
		assert.Equal(t, dbPosition{currentSCN: 5000, writtenRedoSCN: 4000, hasWrittenRedo: true}, pos)
	})

	t.Run("NULL means unknown, and the cycle fails rather than mining uncapped", func(t *testing.T) {
		lm, conn, fc := newCapMiner(t, NewDefaultConfig())
		fc.currentSCN, fc.writtenRedoNull = 5000, true
		pos, err := lm.queryPosition(t.Context(), conn)
		require.NoError(t, err)
		assert.False(t, pos.hasWrittenRedo)

		lm.currentSCN = 100
		_, err = lm.miningCycle(t.Context(), conn)
		require.ErrorContains(t, err, "no open redo thread")
		assert.Zero(t, fc.count("START_LOGMNR"))
		assert.Empty(t, fc.contentCalls)
		assert.Equal(t, uint64(100), lm.currentSCN)
	})
}

// redoStore is a scripted redo stream. Rows are returned by the fake
// V$LOGMNR_CONTENTS query only if they are inside the bound range and have
// been written, as LogMiner withholds redo the log writer has not written.
type redoStore struct {
	fc   *fakeConn
	rows []redoStoreRow
	// served counts how many times each row SCN was returned by a contents query.
	served map[uint64]int
}

type redoStoreRow struct {
	scn  uint64
	op   int64
	xid  []byte
	sql  string
	cscn any
}

// addTxn adds a START, an INSERT and a COMMIT at consecutive SCNs from startSCN.
func (s *redoStore) addTxn(xid string, startSCN uint64) {
	insertSCN, commitSCN := startSCN+1, startSCN+2
	s.rows = append(s.rows,
		redoStoreRow{scn: startSCN, op: 6, xid: []byte(xid)},
		redoStoreRow{scn: insertSCN, op: 1, xid: []byte(xid), sql: `insert into "S"."T"("ID") values ('1');`},
		redoStoreRow{scn: commitSCN, op: 7, xid: []byte(xid), cscn: int64(commitSCN)},
	)
}

func newRedoStore(fc *fakeConn) *redoStore {
	s := &redoStore{fc: fc, served: map[uint64]int{}}
	// contentRows is called with fc.mu held, so fc fields can be read directly.
	fc.contentRows = func() driver.Rows {
		call := fc.contentCalls[len(fc.contentCalls)-1]
		lo, hi := uint64(call.args[0].(int64)), uint64(call.args[1].(int64))
		written := fc.writtenRedoSCN
		if written == 0 {
			written = fc.currentSCN + 1
		}
		wall := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		var out [][]driver.Value
		for _, r := range s.rows {
			// Redo is only returned once written: SCN below the written redo SCN.
			if r.scn <= lo || r.scn > hi || r.scn >= written {
				continue
			}
			s.served[r.scn]++
			var sqlText any
			var tbl, owner any
			if r.sql != "" {
				sqlText, tbl, owner = r.sql, "T", "S"
			}
			out = append(out, []driver.Value{int64(r.scn), sqlText, r.op, tbl, owner, wall, r.xid, r.cscn, int64(0), "u", nil, nil})
		}
		return &staticContentRows{rows: out}
	}
	return s
}

func (c *fakeConn) lastContentArgs(t *testing.T) []any {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	require.NotEmpty(t, c.contentCalls)
	return c.contentCalls[len(c.contentCalls)-1].args
}

func (c *fakeConn) contentCallCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.contentCalls)
}

// cappedMiner builds a miner for the given window strategy over the fake
// database with every cycle eligible to run (no minimum window).
func cappedMiner(t *testing.T, strategy WindowStrategy) (*LogMiner, *sql.Conn, *fakeConn, *publisherStub) {
	t.Helper()
	cfg := NewDefaultConfig()
	cfg.WindowStrategy = strategy
	// 1 rather than 0: the adaptive window shrinks towards this minimum.
	cfg.MinSCNWindowSize = 1
	lm, conn, fc := newCapMiner(t, cfg)
	pub := &publisherStub{}
	lm.publisher = pub
	return lm, conn, fc, pub
}

func TestMiningCycleWrittenRedoCap(t *testing.T) {
	const start = uint64(100_000)
	for _, strategy := range []WindowStrategy{WindowStrategySCNWindow, WindowStrategyRedoVolume} {
		t.Run(string(strategy), func(t *testing.T) {
			t.Run("tip is capped, then the remainder is mined exactly once", func(t *testing.T) {
				lm, conn, fc, _ := cappedMiner(t, strategy)
				lm.currentSCN = start
				const current, written = uint64(100_500), uint64(100_400)
				fc.currentSCN, fc.writtenRedoSCN = current, written
				capTip := written - 1

				caughtUp, err := lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp, "caught up means the capped tip was reached")
				assert.Equal(t, capTip, lm.currentSCN, "position advances only to the capped tip")
				assert.Equal(t, []any{int64(start), int64(capTip)}, fc.lastContentArgs(t), "contents query upper bind is the capped tip")

				// The log writer catches up.
				fc.writtenRedoSCN = current + 1
				lm.windowSize = lm.cfg.SCNWindowSize // the adaptive window shrank after the uncapped first cycle
				caughtUp, err = lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp)
				assert.Equal(t, current, lm.currentSCN)
				assert.Equal(t, []any{int64(capTip), int64(current)}, fc.lastContentArgs(t), "the range between the cap and the old current SCN is queried next, contiguously")
				assert.Equal(t, 2, fc.contentCallCount())
			})

			t.Run("cycle is skipped when the capped tip is not above the position", func(t *testing.T) {
				for name, written := range map[string]uint64{
					"tip equals position": start + 1,
					"tip below position":  start - 500,
					"written redo of 1":   1,
				} {
					t.Run(name, func(t *testing.T) {
						lm, conn, fc, _ := cappedMiner(t, strategy)
						lm.currentSCN = start
						fc.currentSCN, fc.writtenRedoSCN = start+5000, written

						caughtUp, err := lm.miningCycle(t.Context(), conn)
						require.NoError(t, err)
						assert.True(t, caughtUp)
						assert.Equal(t, start, lm.currentSCN)
						assert.Zero(t, fc.count("START_LOGMNR"), "no session started")
						assert.Zero(t, fc.contentCallCount(), "no contents query")
					})
				}
			})

			t.Run("a cycle is skipped when the cap makes the gap smaller than the minimum window", func(t *testing.T) {
				lm, conn, fc, _ := cappedMiner(t, strategy)
				lm.cfg.MinSCNWindowSize = 1000
				lm.currentSCN = start
				// Uncapped there are 5000 SCNs to mine; capped only 100.
				fc.currentSCN, fc.writtenRedoSCN = start+5000, start+101

				caughtUp, err := lm.miningCycle(t.Context(), conn)
				require.NoError(t, err)
				assert.True(t, caughtUp)
				assert.Zero(t, fc.contentCallCount())
				assert.Equal(t, start, lm.currentSCN)
			})
		})
	}
}

// TestMiningCycleWrittenRedoCapDoesNotSkipUnwrittenRows is the regression test
// for the data loss: rows at and just below CURRENT_SCN that the log writer has
// not yet written are not returned by LogMiner. Without the cap the position
// advanced to CURRENT_SCN past them and they were lost for good.
func TestMiningCycleWrittenRedoCapDoesNotSkipUnwrittenRows(t *testing.T) {
	const start = uint64(100_000)
	for _, strategy := range []WindowStrategy{WindowStrategySCNWindow, WindowStrategyRedoVolume} {
		t.Run(string(strategy), func(t *testing.T) {
			lm, conn, fc, pub := cappedMiner(t, strategy)
			lm.currentSCN = start

			const current = uint64(100_500)
			store := newRedoStore(fc)
			store.addTxn("xid00001", 100_100) // written: SCNs 100100-100102
			store.addTxn("xid00002", 100_495) // just below CURRENT_SCN, not written yet: 100495-100497
			store.addTxn("xid00003", 100_498) // commits at CURRENT_SCN, not written yet: 100498-100500

			fc.currentSCN = current
			fc.writtenRedoSCN = 100_450 // LogMiner returns nothing at or above this yet

			_, err := lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
			require.Len(t, pub.messages, 1, "only the written transaction is delivered in the first cycle")
			assert.Equal(t, uint64(100_449), lm.currentSCN)
			for _, r := range store.rows {
				if r.scn >= 100_495 {
					assert.Zero(t, store.served[r.scn], "unwritten row at SCN %d was visible", r.scn)
				}
			}

			// The writer catches up, and later activity moves CURRENT_SCN on.
			fc.currentSCN, fc.writtenRedoSCN = 100_600, 100_601
			lm.windowSize = lm.cfg.SCNWindowSize // the adaptive window shrank after the first cycle
			_, err = lm.miningCycle(t.Context(), conn)
			require.NoError(t, err)
			assert.Equal(t, uint64(100_600), lm.currentSCN)
			require.Len(t, pub.messages, 3, "the rows at and just below the old CURRENT_SCN are delivered by the later cycle")

			// Every row was served exactly once: nothing skipped, nothing re-mined.
			for _, r := range store.rows {
				assert.Equal(t, 1, store.served[r.scn], "row at SCN %d", r.scn)
			}
		})
	}
}

func TestWrapThreadViewError(t *testing.T) {
	ora := func(code int) error {
		return fmt.Errorf("fetching: %w", &goora.OracleError{ErrCode: code, ErrMsg: fmt.Sprintf("ORA-%05d: failed", code)})
	}
	tests := []struct {
		name     string
		err      error
		wantHint bool
	}{
		{name: "ORA-00942", err: ora(942), wantHint: true},
		{name: "ORA-01031", err: ora(1031), wantHint: true},
		{name: "other ORA code", err: ora(1555)},
		{name: "non-Oracle error", err: errors.New("connection reset")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := wrapThreadViewError(test.err)
			require.ErrorIs(t, got, test.err)
			if test.wantHint {
				require.ErrorContains(t, got, "GRANT SELECT ON V_$THREAD")
				var oraErr *goora.OracleError
				require.ErrorAs(t, got, &oraErr, "the original error stays reachable")
			} else {
				assert.Equal(t, test.err, got, "unrelated errors pass through unchanged")
				assert.NotContains(t, got.Error(), "V_$THREAD")
			}
		})
	}

	t.Run("nil passes through", func(t *testing.T) {
		assert.NoError(t, wrapThreadViewError(nil))
	})
}

type lockedBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuffer) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuffer) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

func TestMarkWindowMinedLogLevel(t *testing.T) {
	const (
		debugLine = "its START is before the resume position"
		warnLine  = "without having seen its START after the connector had already mined a window"
	)
	caches := []struct {
		name string
		new  func(*testing.T, *service.Logger) TransactionCache
	}{
		{"in_memory", func(_ *testing.T, l *service.Logger) TransactionCache {
			return NewInMemoryCache(0, service.MockResources().Metrics(), l)
		}},
		{"connect_cache_resource", func(_ *testing.T, l *service.Logger) TransactionCache {
			res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
			cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc"}
			return NewConnectCacheResource(res, cfg, res.Metrics(), l)
		}},
	}
	for _, c := range caches {
		t.Run(c.name, func(t *testing.T) {
			buf := &lockedBuffer{}
			logger := service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
			cache := c.new(t, logger)
			ev := &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}

			// Before any window: DEBUG, not WARN.
			require.NoError(t, cache.AddEvent(t.Context(), "txn1", 100, ev))
			out := buf.String()
			assert.Contains(t, out, "level=DEBUG")
			assert.Contains(t, out, debugLine)
			assert.NotContains(t, out, "level=WARN")
			assert.NotContains(t, out, warnLine)

			// After a window: WARN.
			cache.MarkWindowMined()
			require.NoError(t, cache.AddEvent(t.Context(), "txn2", 200, ev))
			out = buf.String()
			assert.Contains(t, out, "level=WARN")
			assert.Contains(t, out, warnLine)
			assert.Contains(t, out, "txn2")

			// A transaction with a START never warns.
			before := len(out)
			require.NoError(t, cache.StartTransaction(t.Context(), "txn3", 300))
			require.NoError(t, cache.AddEvent(t.Context(), "txn3", 301, ev))
			assert.Len(t, buf.String(), before, "no log for a transaction whose START was seen")
		})
	}
}

func TestMiningCycleMarksWindowMined(t *testing.T) {
	lm, conn, fc, _ := cappedMiner(t, WindowStrategySCNWindow)
	buf := &lockedBuffer{}
	lm.log = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	lm.txnCache = NewInMemoryCache(0, service.MockResources().Metrics(), lm.log)
	lm.currentSCN = 100_000
	fc.currentSCN = 100_500

	ev := &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}
	require.NoError(t, lm.txnCache.AddEvent(t.Context(), "before", 1, ev))
	assert.NotContains(t, buf.String(), "level=WARN")

	_, err := lm.miningCycle(t.Context(), conn)
	require.NoError(t, err)

	require.NoError(t, lm.txnCache.AddEvent(t.Context(), "after", 2, ev))
	assert.Contains(t, buf.String(), "level=WARN", "a completed mining cycle switches the log to WARN")
}

func TestCapLogIsRateLimited(t *testing.T) {
	lm, _, _ := newCapMiner(t, NewDefaultConfig())
	buf := &lockedBuffer{}
	lm.log = service.NewLoggerFromSlog(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	pos := dbPosition{currentSCN: 1000, writtenRedoSCN: 900, hasWrittenRedo: true}
	for range 5 {
		_, err := lm.cappedTip(pos)
		require.NoError(t, err)
	}
	assert.Equal(t, 1, strings.Count(buf.String(), "Capping the mining tip to SCN 899"))
	assert.Contains(t, buf.String(), "101 SCNs below the current SCN")
}
