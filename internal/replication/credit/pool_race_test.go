// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

package credit

import (
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPoolConcurrentUse uses a Pool the way a merge does: one goroutine per
// source takes credits and hands over work, and one consumer gives the
// credits back in a random order. Run it with -race. It checks that the
// work in flight stays in the bound, and that every credit comes back.
func TestPoolConcurrentUse(t *testing.T) {
	const (
		sources    = 4
		maxPending = 3
		perSource  = 2000
	)
	p := NewPool(sources, maxPending)
	bound := maxPending + sources*min(ReserveSize, maxPending)

	work := make(chan *Credit, sources)
	stop := make(chan struct{})
	var inFlight, maxSeen atomic.Int64

	var producers sync.WaitGroup
	for i := range sources {
		producers.Go(func() {
			for range perSource {
				credit, ok := p.Acquire(i, stop)
				if !ok {
					return
				}
				n := inFlight.Add(1)
				for {
					m := maxSeen.Load()
					if n <= m || maxSeen.CompareAndSwap(m, n) {
						break
					}
				}
				work <- credit
			}
		})
	}
	go func() {
		producers.Wait()
		close(work)
	}()

	// A bug in the credits shows as a hang, so fail fast instead.
	deadline := time.AfterFunc(10*time.Second, func() {
		panic("TestPoolConcurrentUse: no progress after 10s, a credit is lost or a call blocks")
	})
	defer deadline.Stop()

	// The consumer holds some work, and gives back one item at random, as
	// a merge does when it holds events back for the order.
	var held []*Credit
	release := func(k int) {
		inFlight.Add(-1)
		held[k].Release()
		held = append(held[:k], held[k+1:]...)
	}
	// When no work is ready, the producers may wait for the credits it
	// holds, so it gives one back.
	for open := true; open; {
		select {
		case credit, ok := <-work:
			if !ok {
				open = false
				break
			}
			held = append(held, credit)
			if rand.IntN(3) == 0 {
				release(rand.IntN(len(held)))
			}
		default:
			if len(held) > 0 {
				release(rand.IntN(len(held)))
				continue
			}
			credit, ok := <-work
			if !ok {
				open = false
				break
			}
			held = append(held, credit)
		}
	}
	for len(held) > 0 {
		release(0)
	}

	require.LessOrEqual(t, maxSeen.Load(), int64(bound))
	assert.Zero(t, p.Out())
	assert.Empty(t, p.pool)
	for i := range sources {
		assert.Emptyf(t, p.reserve[i], "reserve %d", i)
	}
}
