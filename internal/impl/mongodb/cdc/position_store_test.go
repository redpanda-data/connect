// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/redpanda-data/benthos/v4/public/service"
)

// testCheckpointCache is the name of the cache resource that
// newTestPositionStore stores the position in.
const testCheckpointCache = "checkpoints"

// newTestPositionStore returns a store over a memory cache, with the token
// under "key" and the progress under its default key. It writes through, as
// with checkpoint_interval: 0.
func newTestPositionStore(t *testing.T) *positionStore {
	t.Helper()
	res := service.MockResources(service.MockResourcesOptAddCache(testCheckpointCache))
	return &positionStore{
		logger:       res.Logger(),
		tokens:       &checkpointCache{cacheEntry{resources: res, cacheName: testCheckpointCache, cacheKey: "key"}},
		progress:     &incStateCache{cacheEntry{resources: res, cacheName: testCheckpointCache, cacheKey: "key" + incSnapshotKeySuffix}},
		writeTimeout: defaultCheckpointWriteTimeout,
	}
}

// currentToken reads the token to store next under the lock that guards it.
func (p *positionStore) currentToken() bson.Raw {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.token
}

// recoveryCount reads the consecutive unresumable-recovery count under the
// lock that guards it.
func (p *positionStore) recoveryCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.recoveries
}

func testToken(t *testing.T, data string) bson.Raw {
	t.Helper()
	raw, err := bson.Marshal(bson.M{"_data": data})
	require.NoError(t, err)
	return bson.Raw(raw)
}

func storedTokenOf(t *testing.T, p *positionStore) bson.Raw {
	t.Helper()
	token, err := p.tokens.Load(t.Context())
	require.NoError(t, err)
	return token
}

func storedProgressOf(t *testing.T, p *positionStore) []byte {
	t.Helper()
	b, err := p.progress.get(t.Context())
	require.NoError(t, err)
	return b
}

// TestPositionStoreFlush covers the periodic write of checkpoint_interval,
// which commitPosition leaves the cache to.
func TestPositionStoreFlush(t *testing.T) {
	pending := []byte(`{"version":1,"remaining_tables":[{"schema":"db","table":"foo"}]}`)
	finished := []byte(`{"version":1,"tables":[{"schema":"db","table":"foo"}]}`)
	newStore := func(t *testing.T) (*positionStore, uint64) {
		t.Helper()
		p := newTestPositionStore(t)
		p.deferWrites = true
		return p, p.beginTokenEpoch(nil)
	}

	t.Run("stores the position that commitPosition recorded", func(t *testing.T) {
		p, epoch := newStore(t)
		token := testToken(t, "a")
		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token, incState: pending}))
		require.Nil(t, storedTokenOf(t, p), "the flush owns the write")

		require.NoError(t, p.flush(t.Context()))
		assert.Equal(t, token, storedTokenOf(t, p))
		assert.JSONEq(t, string(pending), string(storedProgressOf(t, p)))
	})

	t.Run("keeps the token back when the progress write fails", func(t *testing.T) {
		p, epoch := newStore(t)
		token := testToken(t, "a")
		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token, incState: pending}))

		p.progress.cacheName = "missing" // every progress write fails
		require.ErrorContains(t, p.flush(t.Context()), "storing incremental snapshot progress")
		assert.Nil(t, storedTokenOf(t, p), "the token must not be stored ahead of its progress")

		p.progress.cacheName = testCheckpointCache
		require.NoError(t, p.flush(t.Context()))
		assert.Equal(t, token, storedTokenOf(t, p))
	})

	t.Run("does not write an unchanged token again", func(t *testing.T) {
		p, epoch := newStore(t)
		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: testToken(t, "a"), incState: pending}))
		require.NoError(t, p.flush(t.Context()))
		require.NoError(t, p.tokens.Delete(t.Context()))
		require.NoError(t, p.progress.Delete(t.Context()))

		require.NoError(t, p.flush(t.Context()))
		assert.Nil(t, storedTokenOf(t, p))
		assert.Nil(t, storedProgressOf(t, p), "unchanged progress is written only with a token")

		next := testToken(t, "b")
		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: next}))
		require.NoError(t, p.flush(t.Context()))
		assert.Equal(t, next, storedTokenOf(t, p))
		assert.JSONEq(t, string(pending), string(storedProgressOf(t, p)), "a token write refreshes unchanged progress")
	})

	t.Run("stores changed progress without a token change", func(t *testing.T) {
		p, epoch := newStore(t)
		token := testToken(t, "a")
		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token, incState: pending}))
		require.NoError(t, p.flush(t.Context()))

		require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token, incState: finished}))
		require.NoError(t, p.flush(t.Context()))
		assert.JSONEq(t, string(finished), string(storedProgressOf(t, p)))
	})

	t.Run("writes nothing without a token", func(t *testing.T) {
		p, _ := newStore(t)
		require.NoError(t, p.flush(t.Context()))
		assert.Nil(t, storedTokenOf(t, p))
	})
}

// TestPositionStoreSave covers the last write of a connection. It must write
// an unchanged position again: a failed flush leaves the cache behind, and a
// checkpoint_cache with a TTL must see the token and the progress together.
func TestPositionStoreSave(t *testing.T) {
	progress := []byte(`{"version":1}`)

	t.Run("writes an unchanged position again", func(t *testing.T) {
		p := newTestPositionStore(t)
		p.deferWrites = true
		token := testToken(t, "a")
		require.NoError(t, p.commitPosition(t.Context(), p.beginTokenEpoch(nil), streamPosition{token: token, incState: progress}))
		require.NoError(t, p.flush(t.Context()))
		require.NoError(t, p.tokens.Delete(t.Context()))
		require.NoError(t, p.progress.Delete(t.Context()))

		require.NoError(t, p.save(t.Context()))
		assert.Equal(t, token, storedTokenOf(t, p))
		assert.JSONEq(t, string(progress), string(storedProgressOf(t, p)))
	})

	t.Run("keeps the token back when the progress write fails", func(t *testing.T) {
		p := newTestPositionStore(t)
		p.deferWrites = true
		require.NoError(t, p.commitPosition(t.Context(), p.beginTokenEpoch(nil), streamPosition{token: testToken(t, "a"), incState: progress}))

		p.progress.cacheName = "missing"
		require.ErrorContains(t, p.save(t.Context()), "storing incremental snapshot progress")
		assert.Nil(t, storedTokenOf(t, p))
	})

	t.Run("writes nothing without a token", func(t *testing.T) {
		p := newTestPositionStore(t)
		p.beginTokenEpoch(nil)
		require.NoError(t, p.save(t.Context()))
		assert.Nil(t, storedTokenOf(t, p))
	})
}

// TestPositionStoreClear pins that a cleared position is written again when
// the stream returns to the same token.
func TestPositionStoreClear(t *testing.T) {
	p := newTestPositionStore(t)
	p.deferWrites = true
	token := testToken(t, "a")
	require.NoError(t, p.commitPosition(t.Context(), p.beginTokenEpoch(nil), streamPosition{token: token, incState: []byte(`{"version":1}`)}))
	require.NoError(t, p.flush(t.Context()))

	// The caller's context is done on each shutdown path, and the clear must
	// still reach the cache.
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	epoch := p.beginTokenEpoch(nil)
	p.clear(ctx)
	require.Nil(t, storedTokenOf(t, p))
	require.Nil(t, storedProgressOf(t, p))

	require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token}))
	require.NoError(t, p.flush(t.Context()))
	assert.Equal(t, token, storedTokenOf(t, p))
}

// TestPositionStoreClearWaitsForTheLockOutsideItsTimeout pins that time spent
// waiting for a slow flush does not shorten the deletes of clear.
func TestPositionStoreClearWaitsForTheLockOutsideItsTimeout(t *testing.T) {
	p := newTestPositionStore(t)
	p.tokens.resources = newContextCacheResources(t)
	p.progress = nil
	p.writeTimeout = 20 * time.Millisecond
	require.NoError(t, p.commitPosition(t.Context(), p.beginTokenEpoch(nil), streamPosition{token: testToken(t, "a")}))

	// A flush in a slow cache write holds the lock longer than writeTimeout.
	p.mu.Lock()
	go func() {
		time.Sleep(100 * time.Millisecond)
		p.mu.Unlock()
	}()
	p.clear(t.Context())
	assert.Nil(t, storedTokenOf(t, p))
}

// TestPositionStoreWritesTheLoadedTokenAgainAfterADelete pins that a token
// deleted from the cache outside the store is written again when the stream
// commits it.
func TestPositionStoreWritesTheLoadedTokenAgainAfterADelete(t *testing.T) {
	p := newTestPositionStore(t)
	p.deferWrites = true
	token := testToken(t, "a")
	require.NoError(t, p.commitPosition(t.Context(), p.beginTokenEpoch(nil), streamPosition{token: token}))
	require.NoError(t, p.flush(t.Context()))
	require.Equal(t, token, storedTokenOf(t, p))

	// Connect deletes a corrupt checkpoint and starts with no position.
	require.NoError(t, p.tokens.Delete(t.Context()))
	epoch := p.beginTokenEpoch(nil)

	require.NoError(t, p.commitPosition(t.Context(), epoch, streamPosition{token: token}))
	require.NoError(t, p.flush(t.Context()))
	assert.Equal(t, token, storedTokenOf(t, p))
}

// contextCache is a memory cache that fails a call whose ctx is done, as a
// remote cache does. The mock cache ignores ctx.
type contextCache struct {
	mu     sync.Mutex
	values map[string][]byte
}

func (c *contextCache) Get(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.values[key]
	if !ok {
		return nil, service.ErrKeyNotFound
	}
	return v, nil
}

func (c *contextCache) Set(ctx context.Context, key string, value []byte, _ *time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.values[key] = value
	return nil
}

func (c *contextCache) Add(ctx context.Context, key string, value []byte, ttl *time.Duration) error {
	return c.Set(ctx, key, value, ttl)
}

func (c *contextCache) Delete(ctx context.Context, key string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.values, key)
	return nil
}

func (*contextCache) Close(context.Context) error { return nil }

// newContextCacheResources returns resources with a contextCache named
// testCheckpointCache.
func newContextCacheResources(t *testing.T) *service.Resources {
	t.Helper()
	env := service.NewEmptyEnvironment()
	require.NoError(t, env.RegisterCache("context_memory", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Resources) (service.Cache, error) {
			return &contextCache{values: map[string][]byte{}}, nil
		}))
	// The resource builder defaults to the "none" metrics and tracer, which
	// live in plugin packages this test binary does not import.
	require.NoError(t, env.RegisterMetricsExporter("recording", service.NewConfigSpec(),
		func(*service.ParsedConfig, *service.Logger) (service.MetricsExporter, error) {
			return &recordingMetrics{values: map[string]int64{}}, nil
		}))
	require.NoError(t, env.RegisterOtelTracerProvider("none", service.NewConfigSpec(),
		func(*service.ParsedConfig) (trace.TracerProvider, error) { return noop.NewTracerProvider(), nil }))
	builder := env.NewResourceBuilder()
	require.NoError(t, builder.SetMetricsYAML("recording: {}"))
	require.NoError(t, builder.AddCacheYAML("label: "+testCheckpointCache+"\ncontext_memory: {}"))
	res, closeFn, err := builder.Build()
	require.NoError(t, err)
	t.Cleanup(func() { _ = closeFn(context.Background()) })
	return res
}
