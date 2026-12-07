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

import (
	"fmt"
	"sync/atomic"
)

// ReserveSize is the most credits that only one source can use, on top of
// the shared pool. The reserve of a source is min(ReserveSize, maxPending)
// credits, so a Pool for n sources has at most
// maxPending + n*min(ReserveSize, maxPending) credits out.
//
// The guarantee in the Pool doc needs only 1. With 1, the source that holds
// a merge back while the pool is full hands over its work in lockstep with
// the consumer: it can take its next credit only after the consumer is done
// with the last one. 10 lets it hand over a small batch, at a memory cost
// of 10 units for each source.
const ReserveSize = 10

// Pool limits how much work a fixed set of sources has in flight at once.
// A merge that reads ahead from many sources uses it to bound its memory.
// A source takes a credit before it hands over one unit of work, and gives
// it back when the consumer is done with that work.
//
// All sources share a pool of maxPending credits, so that a busy source
// can use all of it while the others are idle. With one budget per source
// instead, memory would grow with each source, and an even split would
// shrink the batches of a busy one.
//
// Each source also has a reserve that only it can use. So a source with no
// credit out can always take one, also when the others hold the whole
// pool. A merge that must wait for the slowest source needs this: without
// it, the busy sources could hold every credit while the merge waits for
// work from a source that cannot hand it over.
//
// A Pool is a small value. Copies share the same credits.
type Pool struct {
	pool chan struct{}
	// reserve[i] holds the credits source i took from its reserve.
	reserve []chan struct{}
	// out[i] is the number of credits source i has out. The channels do
	// not give it: a credit in the pool does not say which source took it.
	// Release needs it to detect a call with no credit out, which would
	// otherwise free a credit of another source, or block forever.
	out []atomic.Int64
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
		out:     make([]atomic.Int64, n),
	}
	for i := range p.reserve {
		p.reserve[i] = make(chan struct{}, min(ReserveSize, maxPending))
	}
	return p
}

// Acquire takes a credit for source i, from the pool if one is free, so
// that the reserve stays free for when the pool is full. It returns false,
// with no credit taken, if stop is closed before it gets one.
func (p Pool) Acquire(i int, stop <-chan struct{}) bool {
	// Check stop first: a select picks a ready case at random, so with stop
	// closed and a credit free, the result would be random.
	select {
	case <-stop:
		return false
	default:
	}
	select {
	case p.pool <- struct{}{}:
		p.out[i].Add(1)
		return true
	default:
	}
	select {
	case p.pool <- struct{}{}:
	case p.reserve[i] <- struct{}{}:
	case <-stop:
		return false
	}
	p.out[i].Add(1)
	return true
}

// Release gives back a credit of source i, to its reserve first. It panics
// if source i has no credit out, like Release of x/sync/semaphore: that is
// a bug in the caller, and the credit counts would then be wrong.
//
// The panic is a choice. An error would let the caller go on with wrong
// counts: the memory bound and the guarantee of the reserve then no longer
// hold, which can deadlock the merge with no error. So each credit must
// have exactly one Release, and a caller with more than one path to it must
// make sure that only one runs.
func (p Pool) Release(i int) {
	if p.out[i].Add(-1) < 0 {
		p.out[i].Add(1)
		panic(fmt.Sprintf("credit: Release of source %d with no credit out", i))
	}
	// The credits are alike, so a credit from the reserve can stand for one
	// from the pool. Freeing the reserve first keeps the guarantee: when
	// source i has no credit out, its reserve is empty.
	select {
	case <-p.reserve[i]:
	default:
		<-p.pool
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
