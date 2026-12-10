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
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// This file tests ConnectCacheResource over the benthos file cache, whose
// Delete of a missing key returns the raw filesystem error (an *fs.PathError
// wrapping fs.ErrNotExist) rather than service.ErrKeyNotFound. Deleting a
// transaction always tries one key past the last event, which usually does not
// exist, so that error must be treated as a missing key.

// newFileCacheResources returns resources whose "txn_cache" is a file cache in
// a temporary directory, and that directory.
func newFileCacheResources(t *testing.T) (*service.Resources, string) {
	t.Helper()
	dir := t.TempDir()
	sb := service.NewStreamBuilder()
	require.NoError(t, sb.AddCacheYAML(fmt.Sprintf("label: txn_cache\nfile:\n  directory: %q\n", dir)))
	stream, err := sb.Build()
	require.NoError(t, err)
	return stream.Resources(), dir
}

func requireDirEmpty(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Empty(t, names, "keys left behind in the cache")
}

func TestConnectCacheFileCacheMissingKey(t *testing.T) {
	ctx := t.Context()

	// Sanity check that the file cache behaves as the tests below assume.
	t.Run("file cache reports a missing key as a filesystem error", func(t *testing.T) {
		res, _ := newFileCacheResources(t)
		var delErr error
		require.NoError(t, res.AccessCache(ctx, "txn_cache", func(c service.Cache) {
			delErr = c.Delete(ctx, "nope")
		}))
		require.Error(t, delErr)
		assert.NotErrorIs(t, delErr, service.ErrKeyNotFound)
		assert.ErrorIs(t, delErr, os.ErrNotExist)
	})

	for _, events := range []int{0, 1, 3} {
		open := func(t *testing.T) (*ConnectCacheResource, string) {
			t.Helper()
			res, dir := newFileCacheResources(t)
			cache := newConnectCacheOver(res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			for i := range events {
				require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
			}
			return cache, dir
		}

		t.Run(fmt.Sprintf("commit with %d events", events), func(t *testing.T) {
			res, dir := newFileCacheResources(t)
			cache := newConnectCacheOver(res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			for i := range events {
				require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
			}
			txn, err := cache.GetTransaction(ctx, "txn")
			require.NoError(t, err)
			require.NotNil(t, txn)
			assert.Len(t, txn.Events, events)

			// CommitTransaction only logs a failed delete, so the empty
			// directory is what shows the delete worked.
			require.NoError(t, cache.CommitTransaction(ctx, "txn"))
			requireDirEmpty(t, dir)
		})

		t.Run(fmt.Sprintf("rollback with %d events", events), func(t *testing.T) {
			cache, dir := open(t)
			require.NoError(t, cache.RollbackTransaction(ctx, "txn"))
			requireDirEmpty(t, dir)
			assert.Empty(t, cache.OpenTransactions())
		})

		t.Run(fmt.Sprintf("discard with %d events", events), func(t *testing.T) {
			cache, dir := open(t)
			require.NoError(t, cache.DiscardTransaction(ctx, "txn"))
			assert.True(t, cache.IsDiscarded("txn"))
			requireDirEmpty(t, dir)
			assert.Empty(t, cache.OpenTransactions())
		})
	}
}

// TestConnectCacheDeleteErrorNotMissingKey checks that a Delete error that is
// not a missing key (a permission error, say) is still reported.
func TestConnectCacheDeleteErrorNotMissingKey(t *testing.T) {
	ctx := t.Context()

	for _, events := range []int{0, 2} {
		setup := func(t *testing.T) (*ConnectCacheResource, *faultCache) {
			t.Helper()
			env := newFaultEnv(t)
			cache := newConnectCacheOver(env.res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			for i := range events {
				require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
			}
			env.cache.failDelete(cache.toEventKey("txn", 0), -1)
			return cache, env.cache
		}

		t.Run(fmt.Sprintf("rollback with %d events", events), func(t *testing.T) {
			cache, _ := setup(t)
			require.ErrorIs(t, cache.RollbackTransaction(ctx, "txn"), errBoom)
		})

		t.Run(fmt.Sprintf("discard with %d events", events), func(t *testing.T) {
			cache, _ := setup(t)
			require.ErrorIs(t, cache.DiscardTransaction(ctx, "txn"), errBoom)
			assert.False(t, cache.IsDiscarded("txn"))
		})
	}
}
