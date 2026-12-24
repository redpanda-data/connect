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
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/pure" // for the stream builder's defaults
	"github.com/redpanda-data/benthos/v4/public/service"
	"github.com/redpanda-data/connect/v4/internal/impl/oracledb/logminer/sqlredo"
)

// forEachCache runs fn against a fresh cache of each implementation.
func forEachCache(t *testing.T, maxEvents int, fn func(t *testing.T, cache TransactionCache)) {
	t.Helper()
	for _, name := range []string{"in memory", "connect cache resource"} {
		t.Run(name, func(t *testing.T) {
			fn(t, newTestCaches()[name](maxEvents))
		})
	}
}

func TestEventlessTransactions(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name      string
		maxEvents int
		setup     func(t *testing.T, c TransactionCache)
		want      map[sqlredo.TransactionID]uint64
	}{
		{name: "nothing open", want: map[sqlredo.TransactionID]uint64{}},
		{
			name: "started transactions without events, the one with an event excluded",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.StartTransaction(ctx, "b", 200))
				require.NoError(t, c.StartTransaction(ctx, "c", 300))
				require.NoError(t, c.AddEvent(ctx, "c", 301, testDML))
			},
			want: map[sqlredo.TransactionID]uint64{"a": 100, "b": 200},
		},
		{
			name: "committed and rolled back transactions are excluded",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.CommitTransaction(ctx, "a"))
				require.NoError(t, c.StartTransaction(ctx, "b", 100))
				require.NoError(t, c.RollbackTransaction(ctx, "b"))
			},
			want: map[sqlredo.TransactionID]uint64{},
		},
		{
			name:      "a discarded transaction is excluded and a re-emitted START does not bring it back",
			maxEvents: 1,
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
				require.NoError(t, c.AddEvent(ctx, "a", 102, testDML)) // exceeds the limit
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
			},
			want: map[sqlredo.TransactionID]uint64{},
		},
		{
			name: "rolled back then restarted is tracked again, a re-emitted START keeps the SCN",
			setup: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.RollbackTransaction(ctx, "a"))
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
				assert.Equal(t, test.want, eventlessOf(c))
			})
		}
	}
}

func TestDiscardTransaction(t *testing.T) {
	ctx := t.Context()

	t.Run("transaction with events leaves the others and later rows are ignored", func(t *testing.T) {
		forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.NoError(t, cache.AddEvent(ctx, "a", 11, testDML))
			require.NoError(t, cache.AddEvent(ctx, "a", 12, testDML))
			require.NoError(t, cache.StartTransaction(ctx, "b", 20))
			require.NoError(t, cache.AddEvent(ctx, "b", 21, testDML))
			assert.False(t, cache.IsDiscarded("a"))

			require.NoError(t, cache.DiscardTransaction(ctx, "a"))
			require.NoError(t, cache.DiscardTransaction(ctx, "a")) // idempotent

			assert.True(t, cache.IsDiscarded("a"))
			assert.False(t, cache.IsDiscarded("b"))
			requireNoTransactions(t, cache, "a")
			assert.Equal(t, uint64(20), cache.LowWatermarkSCN(""), "it no longer holds the checkpoint")
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 20}, withEventsOf(cache))
			b, err := cache.GetTransaction(ctx, "b")
			require.NoError(t, err)
			require.NotNil(t, b)
			assert.Len(t, b.Events, 1)

			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.NoError(t, cache.AddEvent(ctx, "a", 13, testDML))
			require.NoError(t, cache.ResetTransaction(ctx, "a"))
			requireNoTransactions(t, cache, "a")
			assert.Equal(t, uint64(20), cache.LowWatermarkSCN(""))
		})
	})

	t.Run("transaction without events no longer holds the checkpoint", func(t *testing.T) {
		forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.Equal(t, uint64(10), cache.LowWatermarkSCN(""))

			require.NoError(t, cache.DiscardTransaction(ctx, "a"))

			requireNoTransactions(t, cache, "a")
			assert.Equal(t, uint64(math.MaxUint64), cache.LowWatermarkSCN(""))
		})
	})

	t.Run("unknown transaction is ignored from then on ", func(t *testing.T) {
		forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.StartTransaction(ctx, "b", 20))
			require.NoError(t, cache.AddEvent(ctx, "b", 21, testDML))

			require.NoError(t, cache.DiscardTransaction(ctx, "unknown"))
			require.NoError(t, cache.StartTransaction(ctx, "unknown", 30))
			require.NoError(t, cache.AddEvent(ctx, "unknown", 31, testDML))

			requireNoTransactions(t, cache, "unknown")
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"b": 20}, withEventsOf(cache))
		})
	})

	for _, end := range []struct {
		name string
		fn   func(TransactionCache) error
	}{
		{"commit", func(c TransactionCache) error { return c.CommitTransaction(ctx, "a") }},
		{"rollback", func(c TransactionCache) error { return c.RollbackTransaction(ctx, "a") }},
	} {
		t.Run(end.name+" clears the discarded mark so the ID is a new transaction", func(t *testing.T) {
			forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
				require.NoError(t, cache.StartTransaction(ctx, "a", 10))
				require.NoError(t, cache.AddEvent(ctx, "a", 11, testDML))
				require.NoError(t, cache.DiscardTransaction(ctx, "a"))
				require.NoError(t, end.fn(cache))
				assert.False(t, cache.IsDiscarded("a"))

				require.NoError(t, cache.StartTransaction(ctx, "a", 50))
				require.NoError(t, cache.AddEvent(ctx, "a", 51, testDML))
				txn, err := cache.GetTransaction(ctx, "a")
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Equal(t, uint64(50), txn.SCN)
				assert.Len(t, txn.Events, 1)
			})
		})
	}

	t.Run("a transaction unknown to the cache that was discarded is cleared on commit", func(t *testing.T) {
		forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.DiscardTransaction(ctx, "a"))
			require.NoError(t, cache.CommitTransaction(ctx, "a"))
			require.NoError(t, cache.StartTransaction(ctx, "a", 50))
			txn, err := cache.GetTransaction(ctx, "a")
			require.NoError(t, err)
			require.NotNil(t, txn)
		})
	})

	t.Run("a reset by a replay is not a discard", func(t *testing.T) {
		forEachCache(t, 0, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.NoError(t, cache.AddEvent(ctx, "a", 11, testDML))
			require.NoError(t, cache.RollbackTransaction(ctx, "a"))
			assert.False(t, cache.IsDiscarded("a"))
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.NoError(t, cache.AddEvent(ctx, "a", 11, testDML))
			txn, err := cache.GetTransaction(ctx, "a")
			require.NoError(t, err)
			require.NotNil(t, txn)
			assert.Len(t, txn.Events, 1)
		})
	})
}

// TestMaxTransactionEventsDiscard checks that the event limit discards through
// the shared discard.
func TestMaxTransactionEventsDiscard(t *testing.T) {
	ctx := t.Context()

	t.Run("exceeding the limit discards the transaction until its end", func(t *testing.T) {
		forEachCache(t, 2, func(t *testing.T, cache TransactionCache) {
			require.NoError(t, cache.StartTransaction(ctx, "other", 5))
			require.NoError(t, cache.AddEvent(ctx, "other", 6, testDML))
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			require.NoError(t, cache.AddEvent(ctx, "a", 11, testDML))
			require.NoError(t, cache.AddEvent(ctx, "a", 12, testDML))
			assert.False(t, cache.IsDiscarded("a"), "at the limit it is kept")

			require.NoError(t, cache.AddEvent(ctx, "a", 13, testDML))

			assert.True(t, cache.IsDiscarded("a"))
			requireNoTransactions(t, cache, "a")
			assert.Equal(t, uint64(5), cache.LowWatermarkSCN(""))

			require.NoError(t, cache.AddEvent(ctx, "a", 14, testDML))
			require.NoError(t, cache.StartTransaction(ctx, "a", 10))
			requireNoTransactions(t, cache, "a")

			require.NoError(t, cache.CommitTransaction(ctx, "a"))
			assert.False(t, cache.IsDiscarded("a"))
			require.NoError(t, cache.StartTransaction(ctx, "a", 60))
			txn, err := cache.GetTransaction(ctx, "a")
			require.NoError(t, err)
			require.NotNil(t, txn)
		})
	})
}

// flakyCache is a service.Cache whose Delete can be made to fail.
type flakyCache struct {
	mu         sync.Mutex
	items      map[string][]byte
	failDelete bool
}

func (c *flakyCache) Get(_ context.Context, key string) ([]byte, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.items[key]; ok {
		return v, nil
	}
	return nil, service.ErrKeyNotFound
}

func (c *flakyCache) Set(_ context.Context, key string, value []byte, _ *time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.items[key] = value
	return nil
}

func (c *flakyCache) Add(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	return c.Set(ctx, key, value, ttl)
}

func (c *flakyCache) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failDelete {
		return errBoom
	}
	if _, ok := c.items[key]; !ok {
		return service.ErrKeyNotFound
	}
	delete(c.items, key)
	return nil
}

func (*flakyCache) Close(context.Context) error { return nil }

func (c *flakyCache) keyCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// newFlakyCacheResources returns resources whose "txn_cache" is a flakyCache.
func newFlakyCacheResources(t *testing.T) (*service.Resources, *flakyCache) {
	t.Helper()
	fc := &flakyCache{items: map[string][]byte{}}
	env := service.NewEnvironment()
	require.NoError(t, env.RegisterCache("flaky", service.NewConfigSpec(), func(*service.ParsedConfig, *service.Resources) (service.Cache, error) {
		return fc, nil
	}))
	sb := env.NewStreamBuilder()
	require.NoError(t, sb.AddCacheYAML("label: txn_cache\nflaky: {}"))
	stream, err := sb.Build()
	require.NoError(t, err)
	return stream.Resources(), fc
}

// newConnectCacheOver builds a cache resource over the shared cache, as a
// restarted process would.
func newConnectCacheOver(res *service.Resources) *ConnectCacheResource {
	cfg := TransactionCacheConfig{CacheName: "txn_cache", CacheKey: "oracledb_cdc"}
	return NewConnectCacheResource(res, cfg, service.MockResources().Metrics(), service.MockResources().Logger())
}

// TestConnectCacheRestartAdoption checks what a START finds in a durable cache
// left by a previous process.
func TestConnectCacheRestartAdoption(t *testing.T) {
	ctx := t.Context()
	tests := []struct {
		name           string
		prior          func(t *testing.T, c TransactionCache)
		discardFirst   bool // the restarted process discards it before the START
		wantEventles   map[sqlredo.TransactionID]uint64
		wantWithEvents map[sqlredo.TransactionID]uint64
	}{
		{
			name:           "no events is replayed from its stored SCN, once",
			prior:          func(t *testing.T, c TransactionCache) { require.NoError(t, c.StartTransaction(ctx, "a", 100)) },
			wantEventles:   map[sqlredo.TransactionID]uint64{"a": 100},
			wantWithEvents: map[sqlredo.TransactionID]uint64{},
		},
		{
			name: "with events is open, not eventless",
			prior: func(t *testing.T, c TransactionCache) {
				require.NoError(t, c.StartTransaction(ctx, "a", 100))
				require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
			},
			wantEventles:   map[sqlredo.TransactionID]uint64{},
			wantWithEvents: map[sqlredo.TransactionID]uint64{"a": 100},
		},
		{
			name:           "discarded is not adopted",
			prior:          func(t *testing.T, c TransactionCache) { require.NoError(t, c.StartTransaction(ctx, "a", 100)) },
			discardFirst:   true,
			wantEventles:   map[sqlredo.TransactionID]uint64{},
			wantWithEvents: map[sqlredo.TransactionID]uint64{},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			res, _ := newFlakyCacheResources(t)
			test.prior(t, newConnectCacheOver(res))

			restarted := newConnectCacheOver(res)
			if test.discardFirst {
				require.NoError(t, restarted.DiscardTransaction(ctx, "a"))
			}
			require.NoError(t, restarted.StartTransaction(ctx, "a", 150))
			require.NoError(t, restarted.StartTransaction(ctx, "a", 160)) // a repeated START
			assert.Equal(t, test.wantEventles, eventlessOf(restarted))
			assert.Equal(t, test.wantWithEvents, withEventsOf(restarted))

			if len(test.wantEventles) > 0 {
				require.NoError(t, restarted.AddEvent(ctx, "a", 101, testDML))
				assert.Empty(t, eventlessOf(restarted), "the first event ends it")
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"a": 100}, withEventsOf(restarted))
			}
		})
	}
}

// TestConnectCacheResetFailure checks that a reset that fails leaves the
// transaction and the gauges as they were, and that a retry clears every event.
func TestConnectCacheResetFailure(t *testing.T) {
	targets := []failTarget{evtTarget("first event key", 0), evtTarget("last event key", 2)}
	for _, target := range targets {
		t.Run(target.name, func(t *testing.T) {
			ctx := t.Context()
			env := newFaultEnv(t)
			c := env.newCache(0)
			openForDiscard(t, c)
			before := env.snapshot(c)
			env.cache.failDelete(target.key(c, "a"), 1)

			require.ErrorContains(t, c.ResetTransaction(ctx, "a"), "resetting transaction a")
			after := env.snapshot(c)
			after.keys = before.keys // the keys before the failed one are gone
			assert.Equal(t, before, after)

			require.NoError(t, c.ResetTransaction(ctx, "a"))
			assert.Equal(t, []string{c.toMetaKey("a")}, env.keysOf("a"), "only the metadata is left")
			assert.Equal(t, map[sqlredo.TransactionID]uint64{"a": 100, "e": 300}, eventlessOf(c))
			assert.Equal(t, before.low, c.LowWatermarkSCN(""), "it still holds the checkpoint")
			assert.Equal(t, before.active, env.activeGauge(), "it is still open")
			assert.Equal(t, before.events-3, env.eventsGauge())
		})
	}
}

// TestConnectCacheResetExpiredMetadata checks that a transaction whose metadata
// expired in the cache still holds the checkpoint after a reset. If the window
// then fails before its START is mined again, nothing else would.
func TestConnectCacheResetExpiredMetadata(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	c := env.newCache(0)
	openForDiscard(t, c)
	require.NoError(t, env.cache.Delete(ctx, c.toMetaKey("a")))

	require.NoError(t, c.ResetTransaction(ctx, "a"))
	assert.Contains(t, c.OpenTransactions(), sqlredo.TransactionID("a"))
	assert.Equal(t, uint64(100), c.LowWatermarkSCN(""))
}

// TestInMemoryCacheResetGauges checks that a reset only removes the events from
// the gauges, because the transaction is still open.
func TestInMemoryCacheResetGauges(t *testing.T) {
	ctx := t.Context()
	env := newFaultEnv(t)
	c := NewInMemoryCache(0, env.res.Metrics(), env.logs.logger())
	require.NoError(t, c.StartTransaction(ctx, "a", 100))
	require.NoError(t, c.AddEvent(ctx, "a", 101, testDML))
	require.NoError(t, c.AddEvent(ctx, "a", 102, testDML))

	require.NoError(t, c.ResetTransaction(ctx, "a"))
	assert.Equal(t, int64(1), env.activeGauge())
	assert.Zero(t, env.eventsGauge())
}

// TestConnectCacheDeleteFailure checks that a rollback reports a failed delete
// and leaves the transaction as it was for a retry, while commit does not.
func TestConnectCacheDeleteFailure(t *testing.T) {
	ctx := t.Context()
	setup := func(t *testing.T, events int) (*ConnectCacheResource, *flakyCache) {
		res, fc := newFlakyCacheResources(t)
		c := newConnectCacheOver(res)
		require.NoError(t, c.StartTransaction(ctx, "a", 100))
		for i := range events {
			require.NoError(t, c.AddEvent(ctx, "a", 101+uint64(i), testDML))
		}
		fc.failDelete = true
		return c, fc
	}

	for _, events := range []int{0, 2} {
		t.Run("rollback fails and a retry clears it", func(t *testing.T) {
			c, fc := setup(t, events)
			keys := fc.keyCount()

			require.ErrorContains(t, c.RollbackTransaction(ctx, "a"), "deleting keys for rolling back transaction a")
			assert.Equal(t, keys, fc.keyCount(), "metadata is kept")
			if events > 0 {
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"a": 100}, withEventsOf(c))
				txn, err := c.GetTransaction(ctx, "a")
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Len(t, txn.Events, events)
			} else {
				assert.Equal(t, map[sqlredo.TransactionID]uint64{"a": 100}, eventlessOf(c))
			}

			fc.failDelete = false
			require.NoError(t, c.RollbackTransaction(ctx, "a"))
			assert.Zero(t, fc.keyCount())
			requireNoTransactions(t, c, "a")
		})
	}

	t.Run("a missing key is not a failure", func(t *testing.T) {
		c, fc := setup(t, 2)
		fc.failDelete = false
		fc.mu.Lock()
		delete(fc.items, c.toEventKey("a", 0))
		fc.mu.Unlock()
		require.NoError(t, c.RollbackTransaction(ctx, "a"))
		assert.Zero(t, fc.keyCount())
	})

	t.Run("commit only logs it", func(t *testing.T) {
		c, _ := setup(t, 1)
		require.NoError(t, c.CommitTransaction(ctx, "a"))
	})
}
