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

// reserveSize is the number of credits that only one source can use.
const reserveSize = 10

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
}

// NewPool returns a Pool for n sources, numbered 0 to n-1, that share
// maxPending credits. Each source also has a reserve of
// min(10, maxPending) credits.
func NewPool(n, maxPending int) Pool {
	p := Pool{
		pool:    make(chan struct{}, maxPending),
		reserve: make([]chan struct{}, n),
	}
	for i := range p.reserve {
		p.reserve[i] = make(chan struct{}, min(reserveSize, maxPending))
	}
	return p
}

// Acquire takes a credit for source i, from the pool if one is free, so
// that the reserve stays free for when the pool is full. It returns false
// if stop closes first.
func (p Pool) Acquire(i int, stop <-chan struct{}) bool {
	select {
	case p.pool <- struct{}{}:
		return true
	default:
	}
	select {
	case p.pool <- struct{}{}:
	case p.reserve[i] <- struct{}{}:
	case <-stop:
		return false
	}
	return true
}

// Release gives back a credit of source i, to its reserve first.
func (p Pool) Release(i int) {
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
