// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/blob/main/licenses/rcl.md

// Package credit limits how much work a set of sources has in flight at
// once, with a pool that the sources share and a small reserve for each.
package credit

import "sync/atomic"

// ReserveSize is the most credits that only one source can use, on top of
// the shared pool. The reserve of a source is min(ReserveSize, maxPending)
// credits, so a Pool for n sources has at most
// maxPending + n*min(ReserveSize, maxPending) credits out.
//
// The guarantee in the Pool doc needs a reserve of only 1. But with 1, a
// source that holds a merge back while the pool is full hands over one
// unit at a time: it waits for the consumer to finish each unit before it
// takes the next. With 10, it can hand over a small batch. Each source then
// costs up to 10 units of memory.
const ReserveSize = 10

// Pool limits how much work a fixed set of sources has in flight at once.
// A merge that reads ahead from many sources uses it to bound its memory.
// A source takes a credit before it hands over one unit of work, and the
// consumer gives it back when it is done with that work.
//
// All sources share a pool of maxPending credits, so that a busy source
// can use all of it while the others are idle. With one budget per source
// instead, memory would grow with each source, and an even split would
// shrink the batches of a busy one.
//
// Each source also has a small reserve that only it can use, so a source
// with no credit out can always take one, also when the others hold the
// whole pool.
//
// A merge that returns work in order needs this. Say source A is busy and
// source B is quiet:
//
//   - The merge holds the work of A until B shows that it is past it.
//   - For that, B must hand over one more unit of work, with a credit.
//   - Without a reserve, A can hold every credit, and nothing moves.
//
// B has no work in the merge, so it has no credit out, and its reserve is
// free for that unit.
//
// A Pool is a small value. Copies share the same credits.
type Pool struct {
	pool chan struct{}
	// reserve[i] holds the credits source i took from its reserve.
	reserve []chan struct{}
}

// Credit is one credit that a source took from a Pool. Its holder gives it
// back with Release.
//
// A credit is a value, and not only a count per source, so that a caller
// cannot give back a credit it does not hold: a wrong count would break the
// memory bound and the guarantee of the reserve, with no error.
type Credit struct {
	pool   Pool
	source int
	// released is true once the credit went back, so that a second Release
	// does not free a credit that is still out.
	released atomic.Bool
}

// NewPool returns a Pool for n sources, numbered 0 to n-1, that share
// maxPending credits. Each source also has a reserve of
// min(10, maxPending) credits. A maxPending below 1 counts as 1, because
// with no credit, Acquire would block forever.
func NewPool(n, maxPending int) Pool {
	maxPending = max(maxPending, 1)
	p := Pool{
		pool:    make(chan struct{}, maxPending),
		reserve: make([]chan struct{}, n),
	}
	for i := range p.reserve {
		p.reserve[i] = make(chan struct{}, min(ReserveSize, maxPending))
	}
	return p
}

// Acquire takes a credit for source i. It returns false, with no credit
// taken, if stop is closed before it gets one.
//
// The caller closes stop when it no longer wants a credit, for example when
// the consumer shuts down. A consumer that stops gives back no more
// credits, so without stop, a source that waits for one would wait forever.
//
// Acquire works in this order:
//
//  1. If stop is closed, it takes nothing.
//  2. If the pool has a free credit, it takes it.
//  3. Else it waits for a credit of the pool or of the reserve of i,
//     whichever frees first, or for stop.
func (p Pool) Acquire(i int, stop <-chan struct{}) (*Credit, bool) {
	credit := &Credit{pool: p, source: i}
	// Once stop is closed, take nothing, also when a credit is free. The
	// next two steps cannot make sure of that: the first does not look at
	// stop, and when stop and a credit are both ready, the second picks one
	// of them at random.
	select {
	case <-stop:
		return nil, false
	default:
	}
	// The pool before the reserve, so that the reserve stays free for when
	// the pool is full.
	select {
	case p.pool <- struct{}{}:
		return credit, true
	default:
	}
	select {
	case p.pool <- struct{}{}:
		return credit, true
	case p.reserve[i] <- struct{}{}:
		return credit, true
	case <-stop:
		return nil, false
	}
}

// Release gives the credit back, to the reserve of its source first. A
// second call does nothing.
func (c *Credit) Release() {
	if !c.released.CompareAndSwap(false, true) {
		return
	}
	// The credits of a source are alike, so a credit from the reserve can
	// stand for one from the pool. Freeing the reserve first keeps the
	// guarantee: when a source has no credit out, its reserve is empty.
	select {
	case <-c.pool.reserve[c.source]:
	default:
		<-c.pool.pool
	}
}

// Out returns the number of credits out, from the pool and all reserves.
// It is for tests that check that every credit came back.
func (p Pool) Out() int {
	n := len(p.pool)
	for _, r := range p.reserve {
		n += len(r)
	}
	return n
}
