// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package credit

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// acquireNow returns the credit that Acquire takes for source i without a
// wait, or nil. If Acquire blocks, it stops it. Call it in a synctest
// bubble.
func acquireNow(t *testing.T, c Pool, i int) *Credit {
	t.Helper()
	stop := make(chan struct{})
	var credit *Credit
	var took, returned bool
	go func() {
		credit, took = c.Acquire(i, stop)
		returned = true
	}()
	synctest.Wait()
	if !returned {
		close(stop)
		synctest.Wait()
		require.True(t, returned, "Acquire did not return after stop")
		require.False(t, took, "Acquire took a credit after stop")
	}
	require.Equal(t, took, credit != nil, "Acquire returned a credit only with true")
	return credit
}

func TestPoolSourceGetsPoolThenReserve(t *testing.T) {
	// A source can take the whole pool, then its own reserve, and no
	// more.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(2, 3)
		for range 3 + 3 {
			require.NotNil(t, acquireNow(t, c, 0))
		}
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

func TestPoolIdleSourceGetsCreditWhenPoolIsFull(t *testing.T) {
	// A source with no credit out must get one, also when the others hold
	// the whole pool.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(3, 4)
		for range 4 {
			require.NotNil(t, acquireNow(t, c, 0))
		}
		for range 4 {
			require.NotNil(t, acquireNow(t, c, 1))
		}
		assert.NotNil(t, acquireNow(t, c, 2))
	})
}

func TestPoolTakesPoolBeforeReserve(t *testing.T) {
	// While the pool has a free credit, a source leaves its reserve free,
	// so that the reserve is there when the pool is full.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(2, 2)
		// Source 0 takes one credit, from the pool.
		require.NotNil(t, acquireNow(t, c, 0))
		// Source 1 takes the last pool credit, then its reserve.
		for range 1 + 2 {
			require.NotNil(t, acquireNow(t, c, 1))
		}
		assert.Nil(t, acquireNow(t, c, 1))
		// Source 0 still has its whole reserve.
		for range 2 {
			require.NotNil(t, acquireNow(t, c, 0))
		}
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

func TestPoolReleaseFreesReserveFirst(t *testing.T) {
	// A source with no credit out must have its whole reserve free, also
	// after it used the reserve.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(2, 2)
		// Source 0 takes the pool and one credit of its reserve.
		var credits []*Credit
		for range 3 {
			credits = append(credits, acquireNow(t, c, 0))
			require.NotNil(t, credits[len(credits)-1])
		}
		// It gives back two, the first two it took: the credits are alike,
		// so the reserve credit goes back first, then one of the pool. So it
		// keeps one pool credit, and source 1 gets the other one and its
		// reserve.
		credits[0].Release()
		credits[1].Release()
		for range 1 + 2 {
			require.NotNil(t, acquireNow(t, c, 1))
		}
		assert.Nil(t, acquireNow(t, c, 1))
	})
}

func TestPoolReleaseAllFreesAll(t *testing.T) {
	// After a source gives back every credit, the pool and its reserve
	// are as new.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(1, 2)
		var credits []*Credit
		for range 4 {
			credits = append(credits, acquireNow(t, c, 0))
			require.NotNil(t, credits[len(credits)-1])
		}
		for _, credit := range credits {
			credit.Release()
		}
		require.Zero(t, c.Out())
		for range 4 {
			require.NotNil(t, acquireNow(t, c, 0))
		}
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

func TestPoolReserveIsAtMostMaxPending(t *testing.T) {
	// With a pool smaller than ReserveSize, the reserve has the size of
	// the pool.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(1, 1)
		require.NotNil(t, acquireNow(t, c, 0))
		require.NotNil(t, acquireNow(t, c, 0))
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

func TestPoolAcquireWithStopClosedTakesNothing(t *testing.T) {
	// With stop closed, Acquire takes no credit, also when one is free.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(1, 1)
		stop := make(chan struct{})
		close(stop)
		credit, took := c.Acquire(0, stop)
		assert.False(t, took)
		assert.Nil(t, credit)
		assert.Zero(t, c.Out())
	})
}

func TestPoolSecondReleaseDoesNothing(t *testing.T) {
	// A credit goes back once. A second Release of it must not free a
	// credit that is still out, of this source or of another.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(2, 1)
		first := acquireNow(t, c, 0)           // The pool.
		require.NotNil(t, acquireNow(t, c, 0)) // The reserve of 0.
		require.NotNil(t, acquireNow(t, c, 1)) // The reserve of 1.

		first.Release()
		first.Release()
		assert.Equal(t, 2, c.Out())
		// One credit is free, in the reserve of 0, as a release frees the
		// reserve first. The pool and the reserve of 1 stay full.
		assert.Nil(t, acquireNow(t, c, 1))
		require.NotNil(t, acquireNow(t, c, 0))
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

func TestPoolMaxPendingBelowOneActsAsOne(t *testing.T) {
	// With no credit, Acquire would block forever.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(1, 0)
		require.NotNil(t, acquireNow(t, c, 0))
		require.NotNil(t, acquireNow(t, c, 0))
		assert.Nil(t, acquireNow(t, c, 0))
	})
}

// acquireLater starts an Acquire for source i that must wait. The returned
// function reports whether it has returned, and with what. Call it in a
// synctest bubble.
func acquireLater(t *testing.T, c Pool, i int) (result func() (returned, took bool)) {
	t.Helper()
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	var took, returned bool
	go func() {
		_, took = c.Acquire(i, stop)
		returned = true
	}()
	synctest.Wait()
	require.False(t, returned, "Acquire did not wait")
	return func() (bool, bool) {
		synctest.Wait()
		return returned, took
	}
}

func TestPoolWaitingSourceGetsItsReleasedReserve(t *testing.T) {
	// A source that waits gets the credit it gives back.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(1, 1)
		first := acquireNow(t, c, 0)
		require.NotNil(t, first)
		require.NotNil(t, acquireNow(t, c, 0))
		result := acquireLater(t, c, 0)

		first.Release()
		returned, took := result()
		assert.True(t, returned)
		assert.True(t, took)
	})
}

func TestPoolWaitingSourceGetsCreditFreedInPool(t *testing.T) {
	// A source with a full reserve waits for the pool. A release of another
	// source frees that source's reserve first, whichever credit it gives
	// back, so only the next release frees the pool.
	synctest.Test(t, func(t *testing.T) {
		c := NewPool(2, 1)
		fromPool := acquireNow(t, c, 0)
		fromReserve := acquireNow(t, c, 0)
		require.NotNil(t, fromPool)
		require.NotNil(t, fromReserve)
		require.NotNil(t, acquireNow(t, c, 1)) // The reserve of 1.
		result := acquireLater(t, c, 1)

		fromPool.Release()
		returned, _ := result()
		require.False(t, returned, "a credit of the reserve of 0 went to 1")

		fromReserve.Release()
		returned, took := result()
		assert.True(t, returned)
		assert.True(t, took)
	})
}
