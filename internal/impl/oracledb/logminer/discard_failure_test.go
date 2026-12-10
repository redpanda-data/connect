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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// This file tests what happens when deleting the keys of a discarded
// transaction fails in a cache resource: the discard must not take effect, and
// must be retried, so the buffered events are never published at COMMIT.

// faultCache is a service.Cache whose Get, Set and Delete can be made to fail
// for chosen keys a chosen number of times.
type faultCache struct {
	mu     sync.Mutex
	items  map[string][]byte
	faults map[string]int // "op:key" to the failures left, negative for always

	// missingDeleteErr, if set, is what Delete returns for a key that does not
	// exist instead of service.ErrKeyNotFound, as the file, gcp_cloud_storage
	// and couchbase caches do. Get still returns service.ErrKeyNotFound.
	missingDeleteErr error
}

func (c *faultCache) fail(op, key string, times int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.faults[op+":"+key] = times
}

func (c *faultCache) failDelete(key string, times int) { c.fail("delete", key, times) }
func (c *faultCache) failGet(key string, times int)    { c.fail("get", key, times) }

// hit consumes one failure of the operation on key, if there is one.
func (c *faultCache) hit(op, key string) error {
	k := op + ":" + key
	left, ok := c.faults[k]
	if !ok || left == 0 {
		return nil
	}
	if left > 0 {
		c.faults[k] = left - 1
	}
	return fmt.Errorf("%w: %s %s", errBoom, op, key)
}

func (c *faultCache) Get(_ context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.hit("get", key); err != nil {
		return nil, err
	}
	if v, ok := c.items[key]; ok {
		return v, nil
	}
	return nil, service.ErrKeyNotFound
}

func (c *faultCache) Set(_ context.Context, key string, value []byte, _ *time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.hit("set", key); err != nil {
		return err
	}
	c.items[key] = value
	return nil
}

func (c *faultCache) Add(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	return c.Set(ctx, key, value, ttl)
}

func (c *faultCache) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.hit("delete", key); err != nil {
		return err
	}
	if _, ok := c.items[key]; !ok {
		if c.missingDeleteErr != nil {
			return c.missingDeleteErr
		}
		return service.ErrKeyNotFound
	}
	delete(c.items, key)
	return nil
}

func (*faultCache) Close(context.Context) error { return nil }

func (c *faultCache) has(key string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.items[key]
	return ok
}

func (c *faultCache) allKeys() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	keys := make([]string, 0, len(c.items))
	for k := range c.items {
		keys = append(keys, k)
	}
	return keys
}

// gaugeLog records the net value of each gauge. The benthos gauge wrapper
// builds a fresh gauge per Incr or Decr, so what the exporter is told is the
// delta of each call; the net value is their sum.
type gaugeLog struct {
	mu  sync.Mutex
	net map[string]int64
}

type gaugeLogGauge struct {
	log  *gaugeLog
	name string
}

func (g gaugeLogGauge) Set(v int64) {
	g.log.add(g.name, v)
}

func (l *gaugeLog) add(name string, v int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.net[name] += v
}

func (*gaugeLog) NewCounterCtor(string, ...string) service.MetricsExporterCounterCtor {
	return func(...string) service.MetricsExporterCounter { return nopCounter{} }
}

func (*gaugeLog) NewTimerCtor(string, ...string) service.MetricsExporterTimerCtor {
	return func(...string) service.MetricsExporterTimer { return nopTimer{} }
}

func (l *gaugeLog) NewGaugeCtor(name string, _ ...string) service.MetricsExporterGaugeCtor {
	return func(...string) service.MetricsExporterGauge { return gaugeLogGauge{log: l, name: name} }
}

func (*gaugeLog) Close(context.Context) error { return nil }

func (l *gaugeLog) value(name string) int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.net[name]
}

type nopCounter struct{}

func (nopCounter) Incr(int64) {}

type nopTimer struct{}

func (nopTimer) Timing(int64) {}

// faultEnv is resources whose "txn_cache" is a faultCache and whose gauges are
// readable.
type faultEnv struct {
	res    *service.Resources
	cache  *faultCache
	gauges *gaugeLog
	logs   *logRecorder // what the cache resource logs
}

func newFaultEnv(t *testing.T) *faultEnv {
	t.Helper()
	fc := &faultCache{items: map[string][]byte{}, faults: map[string]int{}}
	gl := &gaugeLog{net: map[string]int64{}}
	env := service.NewEnvironment()
	require.NoError(t, env.RegisterCache("fault", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Cache, error) {
		return fc, nil
	}))
	require.NoError(t, env.RegisterMetricsExporter("gaugelog", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
		return gl, nil
	}))
	sb := env.NewStreamBuilder()
	require.NoError(t, sb.AddCacheYAML("label: txn_cache\nfault: {}"))
	require.NoError(t, sb.SetMetricsYAML("gaugelog: {}"))
	stream, err := sb.Build()
	require.NoError(t, err)

	// The gauge reading relies on how the exporter is called. Check it.
	probe := stream.Resources().Metrics().NewGauge("probe")
	probe.Incr(3)
	probe.Decr(1)
	require.Equal(t, int64(2), gl.value("probe"), "the gauge log must add up Incr and Decr")

	return &faultEnv{res: stream.Resources(), cache: fc, gauges: gl, logs: &logRecorder{}}
}

func (e *faultEnv) newCache(maxEvents int) *ConnectCacheResource {
	cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc", MaxEvents: maxEvents}
	return NewConnectCacheResource(e.res, cfg, e.res.Metrics(), e.logs.logger())
}

func (e *faultEnv) activeGauge() int64 { return e.gauges.value("oracledb_cdc_transactions_active") }
func (e *faultEnv) eventsGauge() int64 {
	return e.gauges.value("oracledb_cdc_transactions_events_inflight")
}

// keysOf returns the keys the cache holds for the transaction.
func (e *faultEnv) keysOf(id sqlredo.TransactionID) []string {
	var out []string
	for _, k := range e.cache.allKeys() {
		if strings.HasSuffix(k, ":meta:"+string(id)) || strings.Contains(k, ":evt:"+string(id)+":") {
			out = append(out, k)
		}
	}
	return out
}

// rigOpts is the cycle rig over a cache resource with the given event limit.
func (e *faultEnv) rigOpts(maxEvents int) rigOpts {
	return rigOpts{
		cacheName: "connect cache resource",
		strategy:  WindowStrategySCNWindow,
		newCache:  func(int) TransactionCache { return e.newCache(maxEvents) },
	}
}

// cacheState is what a failed discard must leave as it was.
type cacheState struct {
	open      map[sqlredo.TransactionID]uint64
	low       uint64
	eventless map[sqlredo.TransactionID]uint64
	active    int64
	events    int64
	keys      int
}

func (e *faultEnv) snapshot(c TransactionCache) cacheState {
	return cacheState{
		open:      c.OpenTransactions(),
		low:       c.LowWatermarkSCN(""),
		eventless: eventlessOf(c),
		active:    e.activeGauge(),
		events:    e.eventsGauge(),
		keys:      len(e.cache.allKeys()),
	}
}

func metaKeyOf(c *ConnectCacheResource, id sqlredo.TransactionID) string { return c.toMetaKey(id) }

// failTarget names a key to fail on, by position in a transaction's keys.
type failTarget struct {
	name string
	key  func(c *ConnectCacheResource, id sqlredo.TransactionID) string
}

func evtTarget(name string, i int) failTarget {
	return failTarget{name, func(c *ConnectCacheResource, id sqlredo.TransactionID) string { return c.toEventKey(id, i) }}
}

var metaTarget = failTarget{"metadata key", metaKeyOf}

// openForDiscard sets up transaction a with three events at SCN 100, b with one
// event and e without events.
func openForDiscard(t *testing.T, c *ConnectCacheResource) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, c.StartTransaction(ctx, "a", 100))
	for i := range 3 {
		require.NoError(t, c.AddEvent(ctx, "a", 101+uint64(i), testDML))
	}
	require.NoError(t, c.StartTransaction(ctx, "b", 200))
	require.NoError(t, c.AddEvent(ctx, "b", 201, testDML))
	require.NoError(t, c.StartTransaction(ctx, "e", 300))
}

func TestConnectCacheDiscardDeleteFailure(t *testing.T) {
	targets := []failTarget{evtTarget("first event key", 0), evtTarget("middle event key", 1), metaTarget}
	for _, target := range targets {
		for _, failures := range []int{1, 3} {
			t.Run(fmt.Sprintf("%s fails %d times", target.name, failures), func(t *testing.T) {
				ctx := t.Context()
				env := newFaultEnv(t)
				c := env.newCache(0)
				openForDiscard(t, c)
				before := env.snapshot(c)
				require.Equal(t, int64(3), before.active)
				require.Equal(t, int64(4), before.events)
				env.cache.failDelete(target.key(c, "a"), failures)

				for range failures {
					require.ErrorContains(t, c.DiscardTransaction(ctx, "a"), "discarding transaction a")
					assert.False(t, c.IsDiscarded("a"))
					assert.Equal(t, before.open, c.OpenTransactions())
					assert.Equal(t, before.low, c.LowWatermarkSCN(""))
					assert.Equal(t, before.eventless, eventlessOf(c))
					assert.Equal(t, before.active, env.activeGauge())
					assert.Equal(t, before.events, env.eventsGauge())
				}

				require.NoError(t, c.DiscardTransaction(ctx, "a"))
				assert.True(t, c.IsDiscarded("a"))
				assert.Empty(t, env.keysOf("a"), "every key of a is deleted")
				assert.Len(t, env.cache.allKeys(), 3, "the keys of b and e remain: 1 event, 2 metadata")
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 200}, c.OpenTransactions())
				assert.Equal(t, uint64(200), c.LowWatermarkSCN(""))
				assert.Equal(t, before.eventless, eventlessOf(c))
				assert.Equal(t, before.active-1, env.activeGauge(), "the gauges move once")
				assert.Equal(t, before.events-3, env.eventsGauge())

				// A repeated discard moves nothing.
				require.NoError(t, c.DiscardTransaction(ctx, "a"))
				assert.Equal(t, before.active-1, env.activeGauge())
				assert.Equal(t, before.events-3, env.eventsGauge())
			})
		}
	}
}

func TestConnectCacheEventLimitDiscardFailure(t *testing.T) {
	const limit = 2
	targets := []failTarget{
		evtTarget("first event key", 0), evtTarget("middle event key", 1),
		evtTarget("the key just written", limit), metaTarget,
	}
	setup := func(t *testing.T, env *faultEnv) *ConnectCacheResource {
		ctx := t.Context()
		c := env.newCache(limit)
		require.NoError(t, c.StartTransaction(ctx, "b", 200))
		require.NoError(t, c.AddEvent(ctx, "b", 201, testDML))
		require.NoError(t, c.StartTransaction(ctx, "a", 100))
		for i := range limit {
			require.NoError(t, c.AddEvent(ctx, "a", 101+uint64(i), testDML))
		}
		require.False(t, c.IsDiscarded("a"), "at the limit")
		return c
	}
	warnings := func(env *faultEnv) []string { return env.logs.lines(slog.LevelWarn, "exceeded max event buffer") }

	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			ctx := t.Context()
			env := newFaultEnv(t)
			c := setup(t, env)
			before := env.snapshot(c)
			env.cache.failDelete(target.key(c, "a"), 1)

			err := c.AddEvent(ctx, "a", 150, testDML)
			require.ErrorContains(t, err, "discarding transaction a over the event limit")
			assert.False(t, c.IsDiscarded("a"))
			assert.Equal(t, before.open, c.OpenTransactions())
			assert.Equal(t, before.low, c.LowWatermarkSCN(""))
			assert.Equal(t, before.eventless, eventlessOf(c))
			assert.Equal(t, before.active, env.activeGauge())
			assert.Equal(t, before.events, env.eventsGauge())
			assert.Empty(t, warnings(env), "nothing is logged as discarded yet")
			if target.name != "metadata key" {
				assert.True(t, env.cache.has(c.toEventKey("a", limit)), "the event key written by the failing call is there until the retry")
			}

			// The retry hits the limit again and discards.
			require.NoError(t, c.AddEvent(ctx, "a", 150, testDML))
			assert.True(t, c.IsDiscarded("a"))
			assert.Empty(t, env.keysOf("a"), "no key is leaked, including the one the failing call wrote")
			assert.Equal(t, before.active-1, env.activeGauge())
			assert.Equal(t, before.events-limit, env.eventsGauge())
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 200}, c.OpenTransactions())
			assert.Len(t, warnings(env), 1, "logged once, after it succeeded")
		})
	}

	t.Run("a rollback after the failure, then a rebuild that hits the limit again", func(t *testing.T) {
		ctx := t.Context()
		env := newFaultEnv(t)
		c := setup(t, env)
		env.cache.failDelete(c.toEventKey("a", 0), 1)
		require.Error(t, c.AddEvent(ctx, "a", 150, testDML))

		// What a replay reset does.
		require.NoError(t, c.RollbackTransaction(ctx, "a"))
		assert.Equal(t, int64(1), env.activeGauge(), "only b is counted")
		assert.Equal(t, int64(1), env.eventsGauge())

		require.NoError(t, c.StartTransaction(ctx, "a", 100))
		for i := range limit + 1 {
			require.NoError(t, c.AddEvent(ctx, "a", 101+uint64(i), testDML))
		}
		assert.True(t, c.IsDiscarded("a"))
		assert.Empty(t, env.keysOf("a"))
		assert.Equal(t, int64(1), env.activeGauge())
		assert.Equal(t, int64(1), env.eventsGauge())
		assert.Len(t, warnings(env), 1)
	})
}

// TestConnectCacheAgeDiscardAfterFailedEventLimitDiscard checks that no key is
// left behind when a failed event limit discard is followed by a discard for
// max_transaction_age (which runs before the replay reset in the next cycle).
//
// The failing AddEvent has written event key N, but the metadata still counts N
// events, so a discard that follows deletes keys 0..N-1 and the metadata, and
// event key N stays in the cache with nothing pointing at it.
func TestConnectCacheAgeDiscardAfterFailedEventLimitDiscard(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	c := env.newCache(2)
	require.NoError(t, c.StartTransaction(ctx, "a", 100))
	require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
	require.NoError(t, c.AddEvent(ctx, "a", 102, testDML))

	env.cache.failDelete(c.toEventKey("a", 0), 1)
	require.Error(t, c.AddEvent(ctx, "a", 103, testDML))

	require.NoError(t, c.DiscardTransaction(ctx, "a"))
	assert.Empty(t, env.keysOf("a"), "no key of a is left in the cache")
}

func TestConnectCacheDiscardNotInCache(t *testing.T) {
	t.Run("unknown transaction, with and without a delete failure", func(t *testing.T) {
		for _, withFault := range []bool{false, true} {
			t.Run(fmt.Sprintf("fault=%t", withFault), func(t *testing.T) {
				ctx := t.Context()
				env := newFaultEnv(t)
				c := env.newCache(0)
				openForDiscard(t, c)
				before := env.snapshot(c)
				if withFault {
					env.cache.failDelete(c.toMetaKey("zz"), -1)
				}

				require.NoError(t, c.DiscardTransaction(ctx, "zz"))
				assert.True(t, c.IsDiscarded("zz"), "its later rows are ignored")
				assert.Equal(t, before, env.snapshot(c))
				assert.Empty(t, env.keysOf("zz"))
			})
		}
	})

	t.Run("row-less transaction", func(t *testing.T) {
		for _, withFault := range []bool{false, true} {
			t.Run(fmt.Sprintf("fault=%t", withFault), func(t *testing.T) {
				ctx := t.Context()
				env := newFaultEnv(t)
				c := env.newCache(0)
				openForDiscard(t, c)
				before := env.snapshot(c)
				require.Equal(t, map[sqlredo.TransactionID]uint64{"e": 300}, before.eventless)
				if withFault {
					env.cache.failDelete(c.toMetaKey("e"), 1)
					require.ErrorContains(t, c.DiscardTransaction(ctx, "e"), "discarding transaction e")
					assert.False(t, c.IsDiscarded("e"))
					assert.Equal(t, before, env.snapshot(c))
				}

				require.NoError(t, c.DiscardTransaction(ctx, "e"))
				assert.True(t, c.IsDiscarded("e"))
				assert.Empty(t, env.keysOf("e"))
				assert.Empty(t, eventlessOf(c))
				assert.Equal(t, before.active-1, env.activeGauge())
				assert.Equal(t, before.events, env.eventsGauge(), "it had no events")
				assert.Equal(t, before.open, c.OpenTransactions())
			})
		}
	})
}

func TestConnectCacheDiscardReadFailure(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	c := env.newCache(0)
	openForDiscard(t, c)
	before := env.snapshot(c)
	env.cache.failGet(c.toMetaKey("a"), 2)

	for range 2 {
		require.ErrorContains(t, c.DiscardTransaction(ctx, "a"), "reading metadata for discarding transaction a")
		assert.False(t, c.IsDiscarded("a"))
		assert.Equal(t, before, env.snapshot(c))
	}
	require.NoError(t, c.DiscardTransaction(ctx, "a"))
	assert.True(t, c.IsDiscarded("a"))
	assert.Empty(t, env.keysOf("a"))
	assert.Equal(t, before.active-1, env.activeGauge())
	assert.Equal(t, before.events-3, env.eventsGauge())
}

// Reader level.

// xidZ is a transaction of the scripted redo beside the ones replay_rig_test.go has.
const xidZ = "1.1.5"

// ageRows has T mine three events, a clock-moving U ten minutes later, and then
// T write a fourth event and commit, and V be a transaction that is unaffected.
// With max_transaction_age of five minutes T is discarded in the second window.
func ageRows() []scriptRow {
	return []scriptRow{
		rowStart(1010, xidT).at(0), rowInsert(1020, xidT, "t1").at(0), rowInsert(1030, xidT, "t2").at(0), rowInsert(1040, xidT, "t3").at(0),
		rowStart(1090, xidU).at(10 * time.Minute), rowCommit(1095, xidU).at(10 * time.Minute),
		rowInsert(1150, xidT, "t4"), rowCommit(1160, xidT),
		rowStart(1170, xidV), rowInsert(1180, xidV, "v"), rowCommit(1190, xidV),
	}
}

// eventRows has X commit before T starts, T go over the event limit (of two)
// with V open across that point and Z committing inside T's span, and Y commit
// after. A failed window is retried from the start of T, so X is not mined
// again but Z is.
func eventRows() []scriptRow {
	return []scriptRow{
		rowStart(1005, xidW), rowInsert(1006, xidW, "x"), rowCommit(1008, xidW),
		rowStart(1010, xidT), rowStart(1015, xidV),
		rowStart(1017, xidZ), rowInsert(1018, xidZ, "z"), rowCommit(1019, xidZ),
		rowInsert(1020, xidT, "t1"), rowInsert(1025, xidV, "v"), rowInsert(1030, xidT, "t2"),
		rowInsert(1040, xidT, "t3"), rowInsert(1045, xidT, "t4"),
		rowCommit(1050, xidV), rowCommit(1060, xidT),
		rowStart(1070, xidU), rowInsert(1080, xidU, "y"), rowCommit(1090, xidU),
	}
}

func countOf(ids []any, want string) int {
	n := 0
	for _, id := range ids {
		if id == want {
			n++
		}
	}
	return n
}

func requireNoTransactionIDs(t *testing.T, ids []any, prefix string) {
	t.Helper()
	for _, id := range ids {
		require.False(t, strings.HasPrefix(fmt.Sprint(id), prefix), "published %v of a discarded transaction (all: %v)", id, ids)
	}
}

func TestMaxTransactionAgeDiscardFailureIsRetried(t *testing.T) {
	for _, target := range []failTarget{evtTarget("first event key", 0), metaTarget} {
		t.Run(target.name, func(t *testing.T) {
			env := newFaultEnv(t)
			r := env.rigOpts(0).newRig(t)
			r.lm.cfg.MaxTransactionAge = 5 * time.Minute
			r.script(ageRows()...)
			cache := r.lm.txnCache.(*ConnectCacheResource)

			r.mustCycle(1100)
			require.Equal(t, uint64(1009), r.checkpoint(), "T is open")
			require.Equal(t, int64(1), env.activeGauge())
			require.Equal(t, int64(3), env.eventsGauge())

			env.cache.failDelete(target.key(cache, xidT), 1)
			require.ErrorContains(t, r.cycle(1200), "discarding transaction "+xidT)
			assert.Empty(t, r.logs.discardWarnings(), "not logged as discarded yet")
			assert.Empty(t, r.pub.messages)
			assert.Equal(t, uint64(1009), r.checkpoint(), "T still holds the checkpoint")
			assert.False(t, cache.IsDiscarded(xidT))
			assert.Contains(t, cache.OpenTransactions(), sqlredo.TransactionID(xidT))
			assert.Equal(t, int64(1), env.activeGauge())
			assert.Equal(t, int64(3), env.eventsGauge())

			r.mustCycle(1200)
			assert.Len(t, r.logs.discardWarnings(), 1, "logged once, after the discard")
			assert.Equal(t, []any{"v"}, r.ids(), "nothing of T is published")
			assertClean(t, r)
			assert.False(t, cache.IsDiscarded(xidT), "the COMMIT cleared the mark")
			assert.Empty(t, env.cache.allKeys())
			assert.Zero(t, env.activeGauge())
			assert.Zero(t, env.eventsGauge())
		})
	}
}

func TestMaxTransactionEventsDiscardFailureIsRetried(t *testing.T) {
	for _, target := range []failTarget{evtTarget("first event key", 0), evtTarget("the key just written", 2), metaTarget} {
		t.Run(target.name, func(t *testing.T) {
			env := newFaultEnv(t)
			r := env.rigOpts(2).newRig(t)
			r.script(eventRows()...)
			cache := r.lm.txnCache.(*ConnectCacheResource)
			warnings := func() []string { return env.logs.lines(slog.LevelWarn, "exceeded max event buffer") }

			env.cache.failDelete(target.key(cache, xidT), 1)
			require.ErrorContains(t, r.cycle(1200), "over the event limit")
			assert.Empty(t, warnings(), "not logged as discarded yet")
			assert.Equal(t, []any{"x", "z"}, r.ids(), "X and Z committed before the failing row")
			assert.False(t, cache.IsDiscarded(xidT))
			assert.Equal(t, rigBase-0, r.lm.currentSCN, "the window is not advanced")

			r.mustCycle(1200)
			assert.Len(t, warnings(), 1, "logged once, after the discard")
			// The retry re-mines from the start of T, so X is not delivered
			// again but Z, which committed inside that span, is: the window's
			// checkpoint never advanced, so this is a redelivery. V and Y,
			// which committed after the failing row, are delivered once, and T
			// not at all.
			assert.Equal(t, []any{"x", "z", "z", "v", "y"}, r.ids())
			assertClean(t, r)
			assert.Empty(t, env.cache.allKeys())
			assert.Zero(t, env.activeGauge())
			assert.Zero(t, env.eventsGauge())
		})
	}
}

// TestDiscardFailureNeverPublishesBufferedEvents is the failure that was
// reported: the delete failed, the discard was logged and applied in memory
// anyway, and the events that survived were published at COMMIT (or, when part
// of the keys were deleted, the COMMIT failed on every retry).
func TestDiscardFailureNeverPublishesBufferedEvents(t *testing.T) {
	type scenario struct {
		name      string
		maxEvents int
		maxAge    time.Duration
		rows      []scriptRow
		firstTip  uint64 // a cycle that must succeed first, or 0
		targets   []failTarget
	}
	scenarios := []scenario{
		{
			name: "max_transaction_age", maxAge: 5 * time.Minute, rows: ageRows(), firstTip: 1100,
			targets: []failTarget{evtTarget("first event key", 0), evtTarget("middle event key", 1), metaTarget},
		},
		{
			name: "max_transaction_events", maxEvents: 2, rows: eventRows(),
			targets: []failTarget{evtTarget("first event key", 0), evtTarget("middle event key", 1), evtTarget("the key just written", 2), metaTarget},
		},
	}
	for _, s := range scenarios {
		for _, target := range s.targets {
			for _, failures := range []int{1, 4} {
				t.Run(fmt.Sprintf("%s/%s/fails %d times", s.name, target.name, failures), func(t *testing.T) {
					env := newFaultEnv(t)
					r := env.rigOpts(s.maxEvents).newRig(t)
					r.lm.cfg.MaxTransactionAge = s.maxAge
					r.script(s.rows...)
					cache := r.lm.txnCache.(*ConnectCacheResource)
					if s.firstTip != 0 {
						r.mustCycle(s.firstTip)
					}
					env.cache.failDelete(target.key(cache, xidT), failures)

					var failed int
					for range 12 {
						err := r.cycle(1200)
						requireNoTransactionIDs(t, r.ids(), "t")
						if err == nil {
							break
						}
						failed++
						assert.NotContains(t, err.Error(), "not found", "the reader is not stuck on a half-deleted transaction")
					}
					require.Positive(t, failed, "the fault must have been hit")
					require.LessOrEqual(t, failed, 8, "the retries end")

					ids := r.ids()
					requireNoTransactionIDs(t, ids, "t")
					assert.Equal(t, 1, countOf(ids, "v"))
					if s.maxEvents > 0 {
						assert.Equal(t, 1, countOf(ids, "y"))
					}
					assertClean(t, r)
					assert.Empty(t, env.cache.allKeys())
					assert.Zero(t, env.activeGauge())
					assert.Zero(t, env.eventsGauge())
				})
			}
		}
	}
}

// TestDiscardInMemoryNeverFails checks that the in memory cache, which does no
// I/O, discards in the same scenarios without an error and that COMMIT
// publishes nothing of the discarded transaction.
func TestDiscardInMemoryNeverFails(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name      string
		maxEvents int
		maxAge    time.Duration
		rows      []scriptRow
		firstTip  uint64
	}{
		{name: "max_transaction_age", maxAge: 5 * time.Minute, rows: ageRows(), firstTip: 1100},
		{name: "max_transaction_events", maxEvents: 2, rows: eventRows()},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			o := rigOpts{
				cacheName: "in memory", strategy: WindowStrategySCNWindow,
				newCache: func(int) TransactionCache {
					return NewInMemoryCache(test.maxEvents, service.MockResources().Metrics(), service.NewLoggerFromSlog(slog.Default()))
				},
			}
			r := o.newRig(t)
			r.lm.cfg.MaxTransactionAge = test.maxAge
			r.script(test.rows...)
			if test.firstTip != 0 {
				r.mustCycle(test.firstTip)
			}
			r.mustCycle(1200)

			requireNoTransactionIDs(t, r.ids(), "t")
			assert.Equal(t, 1, countOf(r.ids(), "v"))
			assert.False(t, r.lm.txnCache.IsDiscarded(xidT), "the COMMIT cleared the mark")
			assertClean(t, r)
			require.NoError(t, r.lm.txnCache.DiscardTransaction(ctx, xidT), "discarding never errors")
			require.NoError(t, r.lm.txnCache.DiscardTransaction(ctx, "9.9.9"), "nor does discarding an unknown transaction")
		})
	}
}

// commitCounter counts the commits that reach the cache.
type commitCounter struct {
	TransactionCache
	commits []sqlredo.TransactionID
}

func (c *commitCounter) CommitTransaction(ctx context.Context, id sqlredo.TransactionID) error {
	c.commits = append(c.commits, id)
	return c.TransactionCache.CommitTransaction(ctx, id)
}

// markDiscarded sets the mark the way a discard does, but leaves the buffered
// events in the cache, a state the cache does not reach itself.
func markDiscarded(t *testing.T, cache TransactionCache, id sqlredo.TransactionID) {
	t.Helper()
	switch c := cache.(type) {
	case *InMemoryCache:
		c.discardedTxns[id] = struct{}{}
	case *ConnectCacheResource:
		c.discarded[id] = struct{}{}
	default:
		t.Fatalf("unexpected cache %T", cache)
	}
}

type commitOutcome struct {
	published  int
	commits    []sqlredo.TransactionID
	discarded  bool
	lowWater   uint64
	checkpoint uint64
	open       map[sqlredo.TransactionID]uint64
	openTxns   int
	lobStates  int
	pending    int
}

// TestCommitOfDiscardedTransactionWithCacheEntry checks that a COMMIT does not
// publish a transaction the cache reports as discarded even when the cache
// still returns it, and ends it as it does a discarded one without an entry.
func TestCommitOfDiscardedTransactionWithCacheEntry(t *testing.T) {
	run := func(t *testing.T, cacheName string, lob, forced bool) commitOutcome {
		inner := newTestCaches()[cacheName](0)
		cache := &commitCounter{TransactionCache: inner}
		lm, pub, _ := newMinerWithCache(t, cache, lob)
		openPlanTxns(t, lm,
			planTxn{id: "1.1.1", start: 100, events: 2, lob: lob},
			planTxn{id: "1.1.2", start: 300, events: 1})
		if lob {
			lm.pendingLOBWrites["1.1.1"] = []*sqlredo.RedoEvent{lobWriteEv(150, "1.1.1", "x", 1)}
		}
		if forced {
			markDiscarded(t, inner, "1.1.1")
			txn, err := cache.GetTransaction(t.Context(), "1.1.1")
			require.NoError(t, err)
			require.NotNil(t, txn, "setup: the cache still returns the discarded transaction")
		} else {
			require.NoError(t, cache.DiscardTransaction(t.Context(), "1.1.1"))
			lm.dropTxnState("1.1.1")
		}
		cache.commits = nil
		require.True(t, cache.IsDiscarded("1.1.1"))

		lm.currentSCN = 400
		require.NoError(t, lm.processRedoEvent(t.Context(), stamped(commitEv(400, "1.1.1"), time.Minute)))
		return commitOutcome{
			published: len(pub.messages), commits: cache.commits, discarded: cache.IsDiscarded("1.1.1"),
			lowWater: lm.lowWatermarkSCN(""), checkpoint: minedCheckpointSCNOf(lm), open: cache.OpenTransactions(),
			openTxns: len(lm.openTxns), lobStates: len(lm.lobStates), pending: len(lm.pendingLOBWrites),
		}
	}
	for _, cacheName := range []string{"in memory", "connect cache resource"} {
		for _, mode := range lobModes {
			t.Run(cacheName+"/"+mode.name, func(t *testing.T) {
				got := run(t, cacheName, mode.lobEnabled, true)
				want := run(t, cacheName, mode.lobEnabled, false)
				assert.Zero(t, got.published, "nothing is published")
				assert.Equal(t, []sqlredo.TransactionID{"1.1.1"}, got.commits, "CommitTransaction ran once")
				assert.False(t, got.discarded, "the mark is cleared")
				assert.Equal(t, 1, got.openTxns, "only the other transaction is open in the reader")
				assert.Zero(t, got.lobStates, "LOB state is cleaned")
				assert.Zero(t, got.pending, "deferred LOB writes are cleaned")
				assert.Equal(t, uint64(300), got.lowWater, "the other transaction holds the checkpoint")
				assert.Equal(t, want, got, "same as a COMMIT of a discarded transaction without an entry")
			})
		}
	}
}
