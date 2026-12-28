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
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// Helpers shared by the replay and max_transaction_age tests that call
// planLOBReplay and processRedoEvent directly.

var testDML = &sqlredo.DMLEvent{Operation: sqlredo.OpInsert, Table: "T"}

// errBoom is a query failure that is not ORA-01368.
var errBoom = errors.New("boom")

const lobLocatorSQL = `declare lob_1 clob; begin select "DOC" into lob_1 from "TESTDB"."T" where "ID" = '42';`

// newCachesWithMetrics returns constructors of both transaction caches, with
// their gauges reported to metrics.
func newCachesWithMetrics(metrics *service.Metrics) map[string]func(maxEvents int) TransactionCache {
	return map[string]func(maxEvents int) TransactionCache{
		"in memory": func(maxEvents int) TransactionCache {
			return NewInMemoryCache(maxEvents, metrics, service.NewLoggerFromSlog(slog.Default()))
		},
		"connect cache resource": func(maxEvents int) TransactionCache {
			res := service.MockResources(service.MockResourcesOptAddCache("txn_cache"))
			cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: maxEvents}
			return NewConnectCacheResource(res, cfg, metrics, service.NewLoggerFromSlog(slog.Default()))
		},
	}
}

func newTestCaches() map[string]func(maxEvents int) TransactionCache {
	return newCachesWithMetrics(service.MockResources().Metrics())
}

// lobModes runs a test with LOB handling enabled and disabled.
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

func ckptCtl(scn uint64, op sqlredo.Operation, txn sqlredo.TransactionID) *sqlredo.RedoEvent {
	return &sqlredo.RedoEvent{SCN: scn, Operation: op, TransactionID: txn}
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

// stamped sets the redo time of ev, relative to t0.
func stamped(ev *sqlredo.RedoEvent, d time.Duration) *sqlredo.RedoEvent {
	ev.Timestamp = t0.Add(d)
	return ev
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

// minedCheckpointSCNOf is the checkpoint checkpointMinedPosition would request.
func minedCheckpointSCNOf(lm *LogMiner) uint64 {
	return uint64(minedCheckpointSCN(lm.currentSCN, lm.txnCache.LowWatermarkSCN("")))
}

// planTxn is an open transaction to set up for planLOBReplay.
type planTxn struct {
	id      sqlredo.TransactionID
	start   uint64
	startAt time.Duration // redo time of its first row, relative to t0
	events  int           // DML events
	lob     bool          // has LOB state (needs lob_enabled)
}

// openPlanTxns mines the rows of txns the way a previous window would have.
func openPlanTxns(t *testing.T, lm *LogMiner, txns ...planTxn) {
	t.Helper()
	ctx := t.Context()
	for _, txn := range txns {
		require.NoError(t, lm.processRedoEvent(ctx, stamped(startEv(txn.start, txn.id), txn.startAt)))
		for i := range txn.events {
			require.NoError(t, lm.processRedoEvent(ctx, stamped(ckptInsert(txn.start+1+uint64(i), txn.id, fmt.Sprint(i)), txn.startAt)))
		}
		if txn.lob {
			require.NoError(t, lm.processRedoEvent(ctx, stamped(lobEv(txn.start+20, txn.id, sqlredo.OpSelectLobLocator, lobLocatorSQL), txn.startAt)))
			require.NoError(t, lm.processRedoEvent(ctx, stamped(lobWriteEv(txn.start+21, txn.id, "abc", 1), txn.startAt)))
		}
	}
}

// advanceClock mines a transaction that started and committed at redo time d,
// which moves the newest mined redo time.
func advanceClock(t *testing.T, lm *LogMiner, d time.Duration) {
	t.Helper()
	require.NoError(t, lm.processRedoEvent(t.Context(), stamped(startEv(9, "9.9.9"), d)))
	require.NoError(t, lm.processRedoEvent(t.Context(), stamped(commitEv(10, "9.9.9"), d)))
}

// hexFilter is the predicate for the given replayed transactions: the XIDs are
// bound and the IN list is padded to a power of two.
func hexFilter(ids ...string) string {
	padded := 1
	for padded < len(ids) {
		padded *= 2
	}
	parts := make([]string, padded)
	for i := range parts {
		parts[i] = fmt.Sprintf("HEXTORAW(:%d)", firstXIDBind+i)
	}
	return " AND (SCN > :3 OR XID IN (" + strings.Join(parts, ", ") + "))"
}

func ids(s ...sqlredo.TransactionID) map[sqlredo.TransactionID]struct{} {
	m := make(map[sqlredo.TransactionID]struct{}, len(s))
	for _, id := range s {
		m[id] = struct{}{}
	}
	return m
}

// eventlessOf collects the cache's row-less transactions.
func eventlessOf(cache TransactionCache) map[sqlredo.TransactionID]uint64 {
	return startSCNsOf(cache, false)
}

// withEventsOf collects the start SCNs of the open transactions with events.
func withEventsOf(cache TransactionCache) map[sqlredo.TransactionID]uint64 {
	return startSCNsOf(cache, true)
}

func startSCNsOf(cache TransactionCache, hasEvents bool) map[sqlredo.TransactionID]uint64 {
	res := make(map[sqlredo.TransactionID]uint64)
	for id, txn := range cache.OpenTransactions() {
		if txn.HasEvents == hasEvents {
			res[id] = txn.StartSCN
		}
	}
	return res
}

// assertClean checks that nothing is left behind once every transaction ended.
func assertClean(t *testing.T, r *cycleRig) {
	t.Helper()
	assert.Nil(t, r.lm.lobReplay, "no replay is left open")
	assert.Empty(t, r.lm.openTxns)
	assert.Empty(t, r.lm.lobStates)
	assert.Empty(t, r.lm.pendingLOBWrites)
	assert.Empty(t, r.lm.txnCache.OpenTransactions())
	assert.Equal(t, r.lm.currentSCN, r.checkpoint(), "nothing holds the checkpoint")
}

// ageMiner is a miner over a cache with the log observable.
type ageMiner struct {
	lm    *LogMiner
	cache TransactionCache
	pub   *publisherStub
	logs  *logRecorder
}

const testMaxAge = 5 * time.Minute

// forEachMiner runs fn for both caches and, unless lobOnly, with LOB handling
// on and off, with max_transaction_age and max_transaction_events as given.
func forEachMiner(t *testing.T, lobOnly bool, maxAge time.Duration, maxEvents int, fn func(t *testing.T, m *ageMiner)) {
	t.Helper()
	for _, cacheName := range []string{"in memory", "connect cache resource"} {
		for _, mode := range lobModes {
			if lobOnly && !mode.lobEnabled {
				continue
			}
			t.Run(cacheName+"/"+mode.name, func(t *testing.T) {
				cache := newTestCaches()[cacheName](maxEvents)
				lm, pub, _ := newMinerWithCache(t, cache, mode.lobEnabled)
				logs := &logRecorder{}
				lm.log = logs.logger()
				lm.cfg.MaxTransactionAge = maxAge
				fn(t, &ageMiner{lm: lm, cache: cache, pub: pub, logs: logs})
			})
		}
	}
}

// forEachAgeMiner is forEachMiner with no event limit.
func forEachAgeMiner(t *testing.T, lobOnly bool, maxAge time.Duration, fn func(t *testing.T, m *ageMiner)) {
	t.Helper()
	forEachMiner(t, lobOnly, maxAge, 0, fn)
}

// requireNoTransactions checks that the cache reports nothing of id as open.
func requireNoTransactions(t *testing.T, cache TransactionCache, id sqlredo.TransactionID) {
	t.Helper()
	txn, err := cache.GetTransaction(t.Context(), id)
	require.NoError(t, err)
	assert.Nil(t, txn, "GetTransaction")
	assert.NotContains(t, cache.OpenTransactions(), id)
}

// requireReset checks that a replay reset the transaction: it has no events, but
// it is still open at its start SCN.
func requireReset(t *testing.T, cache TransactionCache, id sqlredo.TransactionID, start uint64) {
	t.Helper()
	txn, err := cache.GetTransaction(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, txn, id)
	assert.Equal(t, start, txn.SCN, id)
	assert.Empty(t, txn.Events, id)
	assert.Equal(t, OpenTransaction{StartSCN: start}, cache.OpenTransactions()[id], id)
}

// requireDiscarded checks that nothing of the transaction is left in the
// reader or the cache.
func requireDiscarded(t *testing.T, m *ageMiner, id sqlredo.TransactionID) {
	t.Helper()
	requireNoTransactions(t, m.cache, id)
	assert.NotContains(t, m.lm.openTxns, id)
	assert.NotContains(t, m.lm.lobStates, id)
	assert.NotContains(t, m.lm.pendingLOBWrites, id)
	if m.lm.lobReplay != nil {
		assert.NotContains(t, m.lm.lobReplay.txns, id)
	}
}

// warningFor returns the discard warning that names id.
func (m *ageMiner) warningFor(id string) string {
	for _, w := range m.logs.discardWarnings() {
		if strings.Contains(w, id) {
			return w
		}
	}
	return ""
}
