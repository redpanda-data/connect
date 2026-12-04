// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acquireNow reports whether acquire takes a credit for sub-stream i without
// a wait. If acquire blocks, it stops it. Call it in a synctest bubble.
func acquireNow(t *testing.T, c mergeCredits, i int) bool {
	t.Helper()
	stop := make(chan struct{})
	var took, returned bool
	go func() {
		took = c.acquire(i, stop)
		returned = true
	}()
	synctest.Wait()
	if !returned {
		close(stop)
		synctest.Wait()
		require.True(t, returned, "acquire did not return after stop")
		require.False(t, took, "acquire took a credit after stop")
	}
	return took
}

func TestMergeCreditsSubStreamGetsPoolThenReserve(t *testing.T) {
	// A sub-stream can take the whole pool, then its own reserve, and no
	// more.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(2, 3)
		for range 3 + 3 {
			require.True(t, acquireNow(t, c, 0))
		}
		assert.False(t, acquireNow(t, c, 0))
	})
}

func TestMergeCreditsIdleSubStreamGetsCreditWhenPoolIsFull(t *testing.T) {
	// The sub-stream that holds the merge back has no credit out. It must get
	// one when the others hold the whole pool, or the merge deadlocks.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(3, 4)
		for range 4 {
			require.True(t, acquireNow(t, c, 0))
		}
		for range 4 {
			require.True(t, acquireNow(t, c, 1))
		}
		assert.True(t, acquireNow(t, c, 2))
	})
}

func TestMergeCreditsTakesPoolBeforeReserve(t *testing.T) {
	// While the pool has a free credit, a sub-stream leaves its reserve free,
	// so that the reserve is there when the sub-stream holds the merge back.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(2, 2)
		// Sub-stream 0 takes one credit, from the pool.
		require.True(t, acquireNow(t, c, 0))
		// Sub-stream 1 takes the last pool credit, then its reserve.
		for range 1 + 2 {
			require.True(t, acquireNow(t, c, 1))
		}
		assert.False(t, acquireNow(t, c, 1))
		// Sub-stream 0 still has its whole reserve.
		for range 2 {
			require.True(t, acquireNow(t, c, 0))
		}
		assert.False(t, acquireNow(t, c, 0))
	})
}

func TestMergeCreditsReleaseFreesReserveFirst(t *testing.T) {
	// A sub-stream with no credit out must have its whole reserve free, also
	// after it used the reserve.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(2, 2)
		// Sub-stream 0 takes the pool and one credit of its reserve.
		for range 3 {
			require.True(t, acquireNow(t, c, 0))
		}
		// It gives back two: the reserve credit, then one of the pool. So it
		// keeps one pool credit, and sub-stream 1 gets the other one and its
		// reserve.
		c.release(0)
		c.release(0)
		for range 1 + 2 {
			require.True(t, acquireNow(t, c, 1))
		}
		assert.False(t, acquireNow(t, c, 1))
	})
}

func TestMergeCreditsReleaseAllFreesAll(t *testing.T) {
	// After a sub-stream gives back every credit, the pool and its reserve
	// are as new.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(1, 2)
		for range 4 {
			require.True(t, acquireNow(t, c, 0))
		}
		for range 4 {
			c.release(0)
		}
		for range 4 {
			require.True(t, acquireNow(t, c, 0))
		}
		assert.False(t, acquireNow(t, c, 0))
	})
}

func TestMergeCreditsReserveIsAtMostMaxPending(t *testing.T) {
	// With a pool smaller than subStreamReserve, the reserve has the size of
	// the pool.
	synctest.Test(t, func(t *testing.T) {
		c := newMergeCredits(1, 1)
		require.True(t, acquireNow(t, c, 0))
		require.True(t, acquireNow(t, c, 0))
		assert.False(t, acquireNow(t, c, 0))
	})
}
