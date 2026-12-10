// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package logminer

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	_ "github.com/redpanda-data/benthos/v4/public/components/io"
	"github.com/redpanda-data/benthos/v4/public/service"
)

// This file tests ConnectCacheResource over caches whose Delete of a missing
// key returns something other than service.ErrKeyNotFound: the benthos file
// cache (an *fs.PathError wrapping fs.ErrNotExist) and a cache that returns an
// arbitrary error, as gcp_cloud_storage and couchbase do with their client's
// error. Deleting a transaction always tries one key past the last event, which
// usually does not exist, so a failed Delete must be confirmed with a Get.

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

// errNoSuchObject stands in for a backend's own not-found error: it is not
// service.ErrKeyNotFound and not fs.ErrNotExist.
var errNoSuchObject = errors.New("backend: no such object")

// cacheKind is a cache implementation to run the transaction tests over.
type cacheKind struct {
	name string
	// newEnv returns the resources, the keys left in the cache and, for the
	// cache that supports it, the fault cache.
	newEnv func(t *testing.T) (res *service.Resources, left func() []string, fc *faultCache)
}

func cacheKinds() []cacheKind {
	return []cacheKind{
		{
			name: "file cache",
			newEnv: func(t *testing.T) (*service.Resources, func() []string, *faultCache) {
				res, dir := newFileCacheResources(t)
				return res, func() []string {
					entries, err := os.ReadDir(dir)
					require.NoError(t, err)
					names := make([]string, 0, len(entries))
					for _, e := range entries {
						names = append(names, e.Name())
					}
					return names
				}, nil
			},
		},
		{
			name: "arbitrary missing key error",
			newEnv: func(t *testing.T) (*service.Resources, func() []string, *faultCache) {
				env := newFaultEnv(t)
				env.cache.missingDeleteErr = errNoSuchObject
				return env.res, env.cache.allKeys, env.cache
			},
		},
	}
}

func TestConnectCacheMissingKey(t *testing.T) {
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

	for _, kind := range cacheKinds() {
		for _, events := range []int{0, 1, 3} {
			open := func(t *testing.T) (*ConnectCacheResource, func() []string) {
				t.Helper()
				res, left, _ := kind.newEnv(t)
				cache := newConnectCacheOver(res)
				require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
				for i := range events {
					require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
				}
				require.Len(t, left(), events+1, "the transaction should hold an event key per event and a metadata key")
				return cache, left
			}

			t.Run(fmt.Sprintf("%s commit with %d events", kind.name, events), func(t *testing.T) {
				cache, left := open(t)
				txn, err := cache.GetTransaction(ctx, "txn")
				require.NoError(t, err)
				require.NotNil(t, txn)
				assert.Len(t, txn.Events, events)

				// CommitTransaction only logs a failed delete, so the empty
				// cache is what shows the delete worked, the metadata key
				// included.
				require.NoError(t, cache.CommitTransaction(ctx, "txn"))
				assert.Empty(t, left(), "keys left behind in the cache")
			})

			t.Run(fmt.Sprintf("%s rollback with %d events", kind.name, events), func(t *testing.T) {
				cache, left := open(t)
				require.NoError(t, cache.RollbackTransaction(ctx, "txn"))
				assert.Empty(t, left(), "keys left behind in the cache")
				assert.Empty(t, cache.OpenTransactions())
			})

			t.Run(fmt.Sprintf("%s discard with %d events", kind.name, events), func(t *testing.T) {
				cache, left := open(t)
				require.NoError(t, cache.DiscardTransaction(ctx, "txn"))
				assert.True(t, cache.IsDiscarded("txn"))
				assert.Empty(t, left(), "keys left behind in the cache")
				assert.Empty(t, cache.OpenTransactions())
			})
		}
	}
}

// TestConnectCacheDeleteErrorNotMissingKey checks that a Delete error on a key
// that is not missing (a permission error, say) is still reported, even when
// the cache reports an arbitrary error for a missing key.
func TestConnectCacheDeleteErrorNotMissingKey(t *testing.T) {
	ctx := t.Context()

	type target struct {
		name   string
		events int
		key    func(c *ConnectCacheResource) string
	}
	targets := []target{
		{"metadata key with 0 events", 0, func(c *ConnectCacheResource) string { return c.toMetaKey("txn") }},
		{"metadata key with 2 events", 2, func(c *ConnectCacheResource) string { return c.toMetaKey("txn") }},
		{"first event key with 2 events", 2, func(c *ConnectCacheResource) string { return c.toEventKey("txn", 0) }},
		{"last event key with 2 events", 2, func(c *ConnectCacheResource) string { return c.toEventKey("txn", 1) }},
	}

	for _, tg := range targets {
		setup := func(t *testing.T) (*ConnectCacheResource, *faultCache) {
			t.Helper()
			env := newFaultEnv(t)
			env.cache.missingDeleteErr = errNoSuchObject
			cache := newConnectCacheOver(env.res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			for i := range tg.events {
				require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
			}
			key := tg.key(cache)
			require.True(t, env.cache.has(key), "the key to fail must exist")
			env.cache.failDelete(key, -1)
			return cache, env.cache
		}

		t.Run("rollback, "+tg.name, func(t *testing.T) {
			cache, _ := setup(t)
			err := cache.RollbackTransaction(ctx, "txn")
			require.ErrorIs(t, err, errBoom)
			assert.NotErrorIs(t, err, errNoSuchObject)
		})

		t.Run("discard, "+tg.name, func(t *testing.T) {
			cache, _ := setup(t)
			require.ErrorIs(t, cache.DiscardTransaction(ctx, "txn"), errBoom)
			assert.False(t, cache.IsDiscarded("txn"))
		})

		t.Run("commit, "+tg.name, func(t *testing.T) {
			cache, fc := setup(t)
			require.NoError(t, cache.CommitTransaction(ctx, "txn"))
			assert.NotEmpty(t, fc.allKeys(), "the failed key should be left, not lost")
		})
	}
}

// TestConnectCacheDeleteAndGetBothFail checks that when Delete fails for a key
// that does not exist and the confirming Get fails with something other than
// not found, the Delete error is the one reported.
func TestConnectCacheDeleteAndGetBothFail(t *testing.T) {
	ctx := t.Context()

	for _, missingErr := range []error{nil, errNoSuchObject} {
		name := "service.ErrKeyNotFound"
		if missingErr != nil {
			name = "arbitrary error"
		}
		// With no events the event key 0 was never written, so Delete of it
		// can only fail with an injected error. Make the Delete error an
		// arbitrary one that Get's error differs from.
		setup := func(t *testing.T) *ConnectCacheResource {
			t.Helper()
			env := newFaultEnv(t)
			env.cache.missingDeleteErr = missingErr
			cache := newConnectCacheOver(env.res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			key := cache.toEventKey("txn", 0)
			require.False(t, env.cache.has(key))
			env.cache.failDelete(key, -1)
			env.cache.failGet(key, -1)
			return cache
		}

		for _, op := range []string{"rollback", "discard"} {
			t.Run(fmt.Sprintf("%s, missing delete error %s", op, name), func(t *testing.T) {
				cache := setup(t)
				var err error
				if op == "rollback" {
					err = cache.RollbackTransaction(ctx, "txn")
				} else {
					err = cache.DiscardTransaction(ctx, "txn")
					assert.False(t, cache.IsDiscarded("txn"))
				}
				require.ErrorIs(t, err, errBoom)
				assert.True(t, strings.Contains(err.Error(), ": delete "), "want the Delete error, got %v", err)
				assert.NotContains(t, err.Error(), ": get ")
			})
		}
	}
}

// TestConnectCacheRetryAfterPartialDelete checks that a delete that fails
// partway (some event keys gone, the rest not) leaves the transaction for a
// retry that finishes the job, even though the keys the first attempt deleted
// now report an arbitrary error on Delete.
func TestConnectCacheRetryAfterPartialDelete(t *testing.T) {
	ctx := t.Context()
	const events = 3

	for _, op := range []string{"commit", "rollback", "discard"} {
		t.Run(op, func(t *testing.T) {
			env := newFaultEnv(t)
			env.cache.missingDeleteErr = errNoSuchObject
			cache := newConnectCacheOver(env.res)
			require.NoError(t, cache.StartTransaction(ctx, "txn", 10))
			for i := range events {
				require.NoError(t, cache.AddEvent(ctx, "txn", uint64(11+i), testDML))
			}

			run := func() error {
				switch op {
				case "commit":
					return cache.CommitTransaction(ctx, "txn")
				case "rollback":
					return cache.RollbackTransaction(ctx, "txn")
				default:
					return cache.DiscardTransaction(ctx, "txn")
				}
			}

			// Event key 0 goes, then event key 1 fails for real.
			failing := cache.toEventKey("txn", 1)
			env.cache.failDelete(failing, 1)
			err := run()
			if op == "commit" {
				require.NoError(t, err, "commit only logs a failed delete")
			} else {
				require.ErrorIs(t, err, errBoom)
				assert.False(t, cache.IsDiscarded("txn"))
			}
			assert.False(t, env.cache.has(cache.toEventKey("txn", 0)))
			assert.True(t, env.cache.has(failing))
			assert.True(t, env.cache.has(cache.toEventKey("txn", 2)))
			assert.True(t, env.cache.has(cache.toMetaKey("txn")))

			// The failure is gone: the retry finishes.
			require.NoError(t, run())
			assert.Empty(t, env.cache.allKeys(), "keys left behind in the cache")
			if op == "discard" {
				assert.True(t, cache.IsDiscarded("txn"))
			}
		})
	}
}
